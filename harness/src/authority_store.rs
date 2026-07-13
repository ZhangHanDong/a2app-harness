#![allow(dead_code)] // The Task 4 foundation is wired into ingress/runtime startup in Tasks 5-6.

use std::collections::BTreeMap;
use std::env;
use std::fmt;
use std::fs::{self, File, OpenOptions};
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};

use fs2::FileExt;
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use shared::cfp_lite::{
    AcceptedIngress, BoundReviewDecisionV1, BoundReviewProposalV1, EffectiveDecision,
    ExecutionBook, ExecutionBookSnapshotV1, ExecutionOutcome, ExecutionTransition, ExecutorKind,
    GateBindingSnapshotV1, GateBindingV1, GateProfile, IngressOutcome, IngressState,
    IngressStateSnapshotV1, IngressTerminalFact, PersistentReviewChain,
    PersistentReviewChainSnapshotV1, PersistentReviewEvent, PersistentReviewOutcome, Principal,
    ProtocolError, ProtocolErrorCode, REVIEW_LIFETIME_MS, RUNTIME_REDUCER_VERSION, RawIngressItem,
    RejectedIngressFact, ReviewStatus, RuntimeEvent, RuntimeEventBodyV2, RuntimeProjection,
    RuntimeProjectionSnapshotV2, Scope, canonical_json, plan_ingress, stable_execution_id,
};
use uuid::Uuid;

use crate::capability::{CommandIntent, GateDisposition, GatePlan};

const AUTHORITY_SCHEMA_VERSION: u32 = 3;
const AUTHORITY_LOCK_FILE: &str = "authority.lock";
const AUTHORITY_WAL_FILE: &str = "authority.wal";
const AUTHORITY_SNAPSHOT_FILE: &str = "authority.snapshot";
const AUTHORITY_SNAPSHOT_TEMP_FILE: &str = "authority.snapshot.tmp";
const WAL_MAGIC: &[u8; 8] = b"A2AWAL01";
const WAL_COMMIT_MARKER: &[u8; 8] = b"A2COMMIT";
const WAL_FIXED_BYTES: usize = WAL_MAGIC.len() + 8 + 32 + WAL_COMMIT_MARKER.len();
const MAX_WAL_PAYLOAD_BYTES: usize = 16 * 1024 * 1024;
const GENESIS_PREVIOUS_HASH: &str =
    "0000000000000000000000000000000000000000000000000000000000000000";
pub(crate) const LOCAL_REVIEW_PRINCIPAL_ID: &str = "transport:makepad-host-review:local";

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum AuthorityStoreErrorCode {
    InvalidPath,
    Locked,
    Io,
    CorruptWal,
    CorruptSnapshot,
    UnsupportedVersion,
    Fenced,
    Poisoned,
    NoOp,
    InvalidCandidate,
    Indeterminate,
    ProfileDowngrade,
}

#[derive(Debug)]
pub(crate) struct AuthorityStoreError {
    code: AuthorityStoreErrorCode,
    field: Option<&'static str>,
    message: String,
}

impl AuthorityStoreError {
    pub(crate) fn code(&self) -> AuthorityStoreErrorCode {
        self.code
    }

    fn new(
        code: AuthorityStoreErrorCode,
        field: Option<&'static str>,
        message: impl Into<String>,
    ) -> Self {
        Self {
            code,
            field,
            message: message.into(),
        }
    }

    fn io(field: &'static str, error: std::io::Error) -> Self {
        Self::new(AuthorityStoreErrorCode::Io, Some(field), error.to_string())
    }

    pub(crate) fn policy_regate(message: impl Into<String>) -> Self {
        Self::new(
            AuthorityStoreErrorCode::InvalidCandidate,
            Some("activation.regate"),
            message,
        )
    }
}

impl fmt::Display for AuthorityStoreError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self.field {
            Some(field) => write!(
                formatter,
                "authority store {:?} at {field}: {}",
                self.code, self.message
            ),
            None => write!(
                formatter,
                "authority store {:?}: {}",
                self.code, self.message
            ),
        }
    }
}

impl std::error::Error for AuthorityStoreError {}

#[derive(Debug)]
pub(crate) enum AuthorityIngressError {
    Protocol(ProtocolError),
    Encode(crate::ingress::EncodeError),
    Store(AuthorityStoreError),
}

impl fmt::Display for AuthorityIngressError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Protocol(error) => write!(
                formatter,
                "ingress protocol error {:?} at {:?}",
                error.code, error.field
            ),
            Self::Encode(error) => error.fmt(formatter),
            Self::Store(error) => error.fmt(formatter),
        }
    }
}

impl std::error::Error for AuthorityIngressError {}

#[derive(Clone, Debug, PartialEq)]
pub(crate) struct IngressCommitResult {
    pub(crate) outcomes: Vec<IngressOutcome>,
    pub(crate) committed: bool,
    pub(crate) appended_event_ids: Vec<String>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct WriterFence {
    pub(crate) store_id: String,
    pub(crate) writer_epoch: String,
    pub(crate) expected_generation: u64,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub(crate) struct PiOutboxEntry {
    pub(crate) delivery_id: String,
    pub(crate) event_id: String,
    pub(crate) execution_id: Option<String>,
    pub(crate) source_event_id: Option<String>,
    pub(crate) body: String,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
enum PiOutboxOp {
    Enqueue(PiOutboxEntry),
    Remove { delivery_id: String },
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub(crate) struct PolicyActivation {
    pub profile: GateProfile,
    pub manifest_hash: String,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct ReviewProposalContext {
    pub(crate) expected_reviewer: Principal,
    pub(crate) proposed_at_ms: u64,
}

#[derive(Clone, Debug, PartialEq)]
pub(crate) struct GatedIngressCommit {
    pub outcomes: Vec<IngressOutcome>,
    pub appended_events: Vec<RuntimeEvent>,
    pub execution_ids: Vec<String>,
}

#[derive(Clone, Debug, PartialEq)]
pub(crate) struct ReviewCommitResult {
    pub(crate) outcomes: Vec<IngressOutcome>,
    pub(crate) committed: bool,
    pub(crate) appended_events: Vec<RuntimeEvent>,
    pub(crate) execution_ids: Vec<String>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub(crate) struct AuthorityState {
    pub(crate) store_id: String,
    pub(crate) generation: u64,
    pub(crate) ingress_state: IngressStateSnapshotV1,
    pub(crate) runtime_events: Vec<RuntimeEvent>,
    pub(crate) event_index: BTreeMap<String, u64>,
    pub(crate) ack_cursors: BTreeMap<String, BTreeMap<String, u64>>,
    pub(crate) review_ingress_state: IngressStateSnapshotV1,
    pub(crate) review_ack_cursors: BTreeMap<String, BTreeMap<String, u64>>,
    pub(crate) review_chain: PersistentReviewChainSnapshotV1,
    pub(crate) pi_outbox: Vec<PiOutboxEntry>,
    pub(crate) policy_activation: Option<PolicyActivation>,
    pub(crate) profile_watermark: Option<GateProfile>,
    pub(crate) parked_bindings: Vec<GateBindingSnapshotV1>,
    pub(crate) parked_source_index: BTreeMap<String, usize>,
    pub(crate) execution_book: ExecutionBookSnapshotV1,
    pub(crate) execution_index: BTreeMap<String, usize>,
    pub(crate) source_execution_index: BTreeMap<String, String>,
    pub(crate) projection: RuntimeProjectionSnapshotV2,
}

impl AuthorityState {
    fn empty(store_id: String) -> Self {
        Self {
            store_id,
            generation: 0,
            ingress_state: IngressState::default().to_snapshot(),
            runtime_events: Vec::new(),
            event_index: BTreeMap::new(),
            ack_cursors: BTreeMap::new(),
            review_ingress_state: IngressState::default().to_snapshot(),
            review_ack_cursors: BTreeMap::new(),
            review_chain: PersistentReviewChain::new().to_snapshot(),
            pi_outbox: Vec::new(),
            policy_activation: None,
            profile_watermark: None,
            parked_bindings: Vec::new(),
            parked_source_index: BTreeMap::new(),
            execution_book: ExecutionBook::new().to_snapshot(),
            execution_index: BTreeMap::new(),
            source_execution_index: BTreeMap::new(),
            projection: RuntimeProjection::default().to_snapshot(),
        }
    }

    fn head_log_seq(&self) -> u64 {
        self.projection.head_log_seq
    }
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
struct AuthorityCommitV2 {
    schema_version: u32,
    reducer_version: u32,
    store_id: String,
    generation: u64,
    writer_epoch: String,
    previous_commit_hash: String,
    state_hash_before: String,
    state_hash_after: String,
    ingress_state_after: IngressStateSnapshotV1,
    appended_events: Vec<RuntimeEvent>,
    durable_ack_cursors_after: BTreeMap<String, BTreeMap<String, u64>>,
    review_ingress_state_after: IngressStateSnapshotV1,
    review_ack_cursors_after: BTreeMap<String, BTreeMap<String, u64>>,
    review_chain_after: PersistentReviewChainSnapshotV1,
    pi_outbox_ops: Vec<PiOutboxOp>,
    policy_activation_after: Option<PolicyActivation>,
    profile_watermark_after: Option<GateProfile>,
    parked_bindings_after: Vec<GateBindingSnapshotV1>,
    parked_source_index_after: BTreeMap<String, usize>,
    execution_book_after: ExecutionBookSnapshotV1,
    execution_index_after: BTreeMap<String, usize>,
    source_execution_index_after: BTreeMap<String, String>,
    head_log_seq: u64,
    projection_after: RuntimeProjectionSnapshotV2,
}

#[derive(Clone, Debug)]
struct AuthorityCommitCandidate {
    ingress_state_after: IngressStateSnapshotV1,
    appended_events: Vec<RuntimeEvent>,
    durable_ack_cursors_after: BTreeMap<String, BTreeMap<String, u64>>,
    review_ingress_state_after: IngressStateSnapshotV1,
    review_ack_cursors_after: BTreeMap<String, BTreeMap<String, u64>>,
    review_chain_after: PersistentReviewChainSnapshotV1,
    pi_outbox_ops: Vec<PiOutboxOp>,
    policy_activation_after: Option<PolicyActivation>,
    profile_watermark_after: Option<GateProfile>,
    parked_bindings_after: Vec<GateBindingSnapshotV1>,
    execution_book_after: ExecutionBookSnapshotV1,
}

impl AuthorityCommitCandidate {
    fn unchanged(state: &AuthorityState) -> Self {
        Self {
            ingress_state_after: state.ingress_state.clone(),
            appended_events: Vec::new(),
            durable_ack_cursors_after: state.ack_cursors.clone(),
            review_ingress_state_after: state.review_ingress_state.clone(),
            review_ack_cursors_after: state.review_ack_cursors.clone(),
            review_chain_after: state.review_chain.clone(),
            pi_outbox_ops: Vec::new(),
            policy_activation_after: state.policy_activation.clone(),
            profile_watermark_after: state.profile_watermark,
            parked_bindings_after: state.parked_bindings.clone(),
            execution_book_after: state.execution_book.clone(),
        }
    }
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
struct AuthoritySnapshotV2 {
    schema_version: u32,
    reducer_version: u32,
    store_id: String,
    generation: u64,
    head_log_seq: u64,
    head_commit_hash: String,
    wal_offset: u64,
    state: AuthorityState,
    checksum: String,
}

#[derive(Debug)]
struct ParsedFrame {
    commit: AuthorityCommitV2,
    commit_hash: String,
    end_offset: u64,
}

struct RecoveryResult {
    state: AuthorityState,
    head_commit_hash: String,
    wal_offset: u64,
    semantic_replay_generations: Vec<u64>,
}

struct ValidatedSnapshot {
    state: AuthorityState,
    projection: RuntimeProjection,
    frame_index: usize,
}

#[cfg(test)]
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum TestIoFault {
    Encode,
    PrefixWrite,
    PrefixPartialWrite,
    PrepareSync,
    PrepareSyncRollbackSync,
    MarkerPartialWrite,
    MarkerSync,
}

#[derive(Debug)]
pub(crate) struct AuthorityStore {
    directory: PathBuf,
    lock_file: File,
    wal_file: File,
    state: AuthorityState,
    head_commit_hash: String,
    wal_offset: u64,
    writer_epoch: String,
    poisoned: bool,
    #[cfg(test)]
    io_trace: Vec<&'static str>,
    #[cfg(test)]
    io_fault: Option<TestIoFault>,
    #[cfg(test)]
    semantic_replay_generations: Vec<u64>,
}

impl AuthorityStore {
    pub(crate) fn resolve_directory_from_env() -> Result<PathBuf, AuthorityStoreError> {
        if let Some(explicit) = env::var_os("A2APP_AUTHORITY_DIR") {
            if explicit.is_empty() {
                return Err(AuthorityStoreError::new(
                    AuthorityStoreErrorCode::InvalidPath,
                    Some("A2APP_AUTHORITY_DIR"),
                    "explicit authority directory is empty",
                ));
            }
            return Ok(PathBuf::from(explicit));
        }
        let home = env::var_os("HOME")
            .filter(|value| !value.is_empty())
            .ok_or_else(|| {
                AuthorityStoreError::new(
                    AuthorityStoreErrorCode::InvalidPath,
                    Some("HOME"),
                    "HOME is required when A2APP_AUTHORITY_DIR is unset",
                )
            })?;
        Ok(PathBuf::from(home).join(".a2app-harness/authority"))
    }

    pub(crate) fn open_from_env() -> Result<Self, AuthorityStoreError> {
        Self::open(Self::resolve_directory_from_env()?)
    }

    pub(crate) fn open(directory: impl AsRef<Path>) -> Result<Self, AuthorityStoreError> {
        let directory = directory.as_ref().to_path_buf();
        if directory.as_os_str().is_empty() {
            return Err(AuthorityStoreError::new(
                AuthorityStoreErrorCode::InvalidPath,
                Some("directory"),
                "authority directory is empty",
            ));
        }
        fs::create_dir_all(&directory)
            .map_err(|error| AuthorityStoreError::io("directory", error))?;

        let lock_file = OpenOptions::new()
            .create(true)
            .read(true)
            .write(true)
            .open(directory.join(AUTHORITY_LOCK_FILE))
            .map_err(|error| AuthorityStoreError::io("authority.lock", error))?;
        lock_file.try_lock_exclusive().map_err(|error| {
            let code = if error.kind() == std::io::ErrorKind::WouldBlock {
                AuthorityStoreErrorCode::Locked
            } else {
                AuthorityStoreErrorCode::Io
            };
            AuthorityStoreError::new(code, Some("authority.lock"), error.to_string())
        })?;

        let wal_path = directory.join(AUTHORITY_WAL_FILE);
        if directory.join(AUTHORITY_SNAPSHOT_FILE).exists() && !wal_path.exists() {
            return Err(corrupt_snapshot(
                "snapshot.wal",
                "authority snapshot exists without its WAL",
            ));
        }
        let mut wal_file = OpenOptions::new()
            .create(true)
            .read(true)
            .write(true)
            .open(&wal_path)
            .map_err(|error| AuthorityStoreError::io("authority.wal", error))?;
        let writer_epoch = Uuid::new_v4().to_string();
        let wal_len = wal_file
            .metadata()
            .map_err(|error| AuthorityStoreError::io("authority.wal.metadata", error))?
            .len();

        if wal_len == 0 {
            if directory.join(AUTHORITY_SNAPSHOT_FILE).exists() {
                return Err(corrupt_snapshot(
                    "snapshot.wal",
                    "authority snapshot exists with an empty WAL",
                ));
            }
            let store_id = Uuid::new_v4().to_string();
            let state = AuthorityState::empty(store_id.clone());
            let mut store = Self {
                directory,
                lock_file,
                wal_file,
                state: state.clone(),
                head_commit_hash: GENESIS_PREVIOUS_HASH.to_owned(),
                wal_offset: 0,
                writer_epoch,
                poisoned: false,
                #[cfg(test)]
                io_trace: Vec::new(),
                #[cfg(test)]
                io_fault: None,
                #[cfg(test)]
                semantic_replay_generations: Vec::new(),
            };
            let commit = AuthorityCommitV2 {
                schema_version: AUTHORITY_SCHEMA_VERSION,
                reducer_version: RUNTIME_REDUCER_VERSION,
                store_id,
                generation: 0,
                writer_epoch: store.writer_epoch.clone(),
                previous_commit_hash: GENESIS_PREVIOUS_HASH.to_owned(),
                state_hash_before: GENESIS_PREVIOUS_HASH.to_owned(),
                state_hash_after: hash_serialized(&state)?,
                ingress_state_after: state.ingress_state.clone(),
                appended_events: Vec::new(),
                durable_ack_cursors_after: BTreeMap::new(),
                review_ingress_state_after: state.review_ingress_state.clone(),
                review_ack_cursors_after: BTreeMap::new(),
                review_chain_after: state.review_chain.clone(),
                pi_outbox_ops: Vec::new(),
                policy_activation_after: None,
                profile_watermark_after: None,
                parked_bindings_after: Vec::new(),
                parked_source_index_after: BTreeMap::new(),
                execution_book_after: state.execution_book.clone(),
                execution_index_after: BTreeMap::new(),
                source_execution_index_after: BTreeMap::new(),
                head_log_seq: 0,
                projection_after: state.projection.clone(),
            };
            let (commit_hash, wal_offset) = store.append_frame(&commit)?;
            store.head_commit_hash = commit_hash;
            store.wal_offset = wal_offset;
            store.trace("memory_install");
            sync_directory(&store.directory)?;
            store.trace("directory_sync");
            return Ok(store);
        }

        let frames = parse_and_repair_wal(&mut wal_file)?;
        validate_frame_chain(&frames)?;
        let recovered = recover_authority_state(&directory, &frames)?;
        Ok(Self {
            directory,
            lock_file,
            wal_file,
            state: recovered.state,
            head_commit_hash: recovered.head_commit_hash,
            wal_offset: recovered.wal_offset,
            writer_epoch,
            poisoned: false,
            #[cfg(test)]
            io_trace: Vec::new(),
            #[cfg(test)]
            io_fault: None,
            #[cfg(test)]
            semantic_replay_generations: recovered.semantic_replay_generations,
        })
    }

    pub(crate) fn state(&self) -> &AuthorityState {
        &self.state
    }

    pub(crate) fn authority_head(&self) -> shared::AuthorityHead {
        shared::AuthorityHead {
            store_generation: self.state.generation,
            head_log_seq: self.state.head_log_seq(),
            reducer_version: RUNTIME_REDUCER_VERSION,
            head_commit_hash: self.head_commit_hash.clone(),
            projection_hash: self.state.projection.projection_hash.clone(),
        }
    }

    pub(crate) fn fence(&self) -> WriterFence {
        WriterFence {
            store_id: self.state.store_id.clone(),
            writer_epoch: self.writer_epoch.clone(),
            expected_generation: self.state.generation,
        }
    }

    pub(crate) fn activate_policy(
        &mut self,
        fence: &WriterFence,
        activation: PolicyActivation,
        regate: impl Fn(&GateBindingV1) -> Result<GatePlan, AuthorityStoreError>,
    ) -> Result<&AuthorityState, AuthorityStoreError> {
        self.activate_policy_inner(fence, activation, None, regate)
    }

    pub(crate) fn activate_policy_with_review(
        &mut self,
        fence: &WriterFence,
        activation: PolicyActivation,
        review_context: ReviewProposalContext,
        regate: impl Fn(&GateBindingV1) -> Result<GatePlan, AuthorityStoreError>,
    ) -> Result<&AuthorityState, AuthorityStoreError> {
        self.activate_policy_inner(fence, activation, Some(&review_context), regate)
    }

    fn activate_policy_inner(
        &mut self,
        fence: &WriterFence,
        activation: PolicyActivation,
        review_context: Option<&ReviewProposalContext>,
        regate: impl Fn(&GateBindingV1) -> Result<GatePlan, AuthorityStoreError>,
    ) -> Result<&AuthorityState, AuthorityStoreError> {
        self.validate_fence(fence)?;
        validate_policy_activation(&activation)?;
        if self.state.profile_watermark == Some(GateProfile::Enforce)
            && activation.profile != GateProfile::Enforce
        {
            return Err(AuthorityStoreError::new(
                AuthorityStoreErrorCode::ProfileDowngrade,
                Some("activation.profile"),
                "an enforce watermark cannot be downgraded",
            ));
        }
        if self.state.policy_activation.as_ref() == Some(&activation) {
            return Ok(&self.state);
        }

        let previous_activation = self.state.policy_activation.as_ref();
        let manifest_changed = previous_activation
            .is_some_and(|previous| previous.manifest_hash != activation.manifest_hash);
        let mut candidate = AuthorityCommitCandidate::unchanged(&self.state);
        candidate.policy_activation_after = Some(activation.clone());
        candidate.profile_watermark_after = Some(highest_profile(
            self.state.profile_watermark,
            activation.profile,
        ));

        if manifest_changed {
            let mut book = ExecutionBook::try_from_snapshot(self.state.execution_book.clone())
                .map_err(|_| invalid_candidate("state.execution_book", "invalid execution book"))?;
            let mut review_chain =
                PersistentReviewChain::try_from_snapshot(self.state.review_chain.clone())
                    .map_err(|_| invalid_candidate("state.review_chain", "invalid review chain"))?;
            let mut parked_after = Vec::new();
            let mut appended_events = Vec::new();
            let mut last_log_seq = self.state.head_log_seq();
            let mut parent_event_id = self
                .state
                .runtime_events
                .last()
                .map(|event| event.event_id.clone());

            for snapshot in &self.state.parked_bindings {
                let context = review_context.ok_or_else(|| {
                    invalid_candidate(
                        "activation.review_context",
                        "manifest re-gate of an active review requires authoritative time",
                    )
                })?;
                let old_binding =
                    GateBindingV1::try_from_snapshot(snapshot.clone()).map_err(|_| {
                        invalid_candidate("state.parked_bindings", "invalid parked binding")
                    })?;
                let active_review_id = review_chain
                    .active_review_id()
                    .ok_or_else(|| {
                        invalid_candidate("activation.review", "parked binding has no review")
                    })?
                    .to_owned();
                let (withdrawn_chain, withdrawn_outcome) = review_chain
                    .apply(PersistentReviewEvent::Withdraw {
                        review_id: active_review_id.clone(),
                        intent_hash: old_binding.intent_hash().to_owned(),
                        manifest_hash: old_binding.manifest_hash().to_owned(),
                        observed_at_ms: context.proposed_at_ms,
                    })
                    .map_err(|_| {
                        invalid_candidate("activation.review", "review withdrawal failed")
                    })?;
                let PersistentReviewOutcome::Withdrawn { review_id } = withdrawn_outcome else {
                    return Err(invalid_candidate(
                        "activation.review",
                        "manifest re-gate did not withdraw the review",
                    ));
                };
                let withdrawn_record = withdrawn_chain
                    .records()
                    .iter()
                    .find(|record| record.review_id() == review_id)
                    .ok_or_else(|| {
                        invalid_candidate("activation.review", "withdrawn review is missing")
                    })?;
                let withdrawn = RuntimeEvent::review_withdrawn(
                    next_log_seq(last_log_seq)?,
                    derived_event_id(
                        "review-withdrawn",
                        &[
                            withdrawn_record.review_id(),
                            &context.proposed_at_ms.to_string(),
                        ],
                    ),
                    withdrawn_record,
                    context.proposed_at_ms,
                    parent_event_id.clone(),
                )
                .map_err(|_| {
                    invalid_candidate(
                        "runtime.review_withdrawn",
                        "invalid manifest withdrawal event",
                    )
                })?;
                last_log_seq = withdrawn.log_seq;
                parent_event_id = Some(withdrawn.event_id.clone());
                appended_events.push(withdrawn);
                review_chain = withdrawn_chain;

                let plan = regate(&old_binding)?;
                let (binding, disposition) = persisted_gate_plan(plan)?;
                validate_regated_binding(&old_binding, &binding, &activation)?;
                append_capability_event(
                    &mut appended_events,
                    &mut last_log_seq,
                    &mut parent_event_id,
                    &binding,
                )?;
                match disposition {
                    GateDisposition::Park => {
                        let expires_at_ms = context
                            .proposed_at_ms
                            .checked_add(REVIEW_LIFETIME_MS)
                            .ok_or_else(|| {
                                invalid_candidate("activation.review", "review lifetime overflows")
                            })?;
                        let proposal = BoundReviewProposalV1::try_new(
                            binding.clone(),
                            context.expected_reviewer.clone(),
                            context.proposed_at_ms,
                            expires_at_ms,
                        )
                        .map_err(|_| {
                            invalid_candidate(
                                "activation.review",
                                "regated review proposal is invalid",
                            )
                        })?;
                        let (proposed_chain, outcome) = review_chain
                            .apply(PersistentReviewEvent::Propose { proposal })
                            .map_err(|_| {
                                invalid_candidate(
                                    "activation.review",
                                    "regated review proposal failed",
                                )
                            })?;
                        let PersistentReviewOutcome::Proposed { review_id, .. } = outcome else {
                            return Err(invalid_candidate(
                                "activation.review",
                                "regated proposal produced an invalid outcome",
                            ));
                        };
                        let proposed_record = proposed_chain
                            .records()
                            .iter()
                            .find(|record| record.review_id() == review_id)
                            .ok_or_else(|| {
                                invalid_candidate(
                                    "activation.review",
                                    "regated proposal record is missing",
                                )
                            })?;
                        let proposed = RuntimeEvent::review_proposed(
                            next_log_seq(last_log_seq)?,
                            derived_event_id("review-proposed", &[proposed_record.review_id()]),
                            proposed_record,
                            parent_event_id.clone(),
                        )
                        .map_err(|_| {
                            invalid_candidate(
                                "runtime.review_proposed",
                                "invalid regated review event",
                            )
                        })?;
                        last_log_seq = proposed.log_seq;
                        parent_event_id = Some(proposed.event_id.clone());
                        appended_events.push(proposed);
                        review_chain = proposed_chain;
                        parked_after.push(binding.to_snapshot());
                    }
                    GateDisposition::Query
                    | GateDisposition::Dispatch
                    | GateDisposition::DispatchCompatibility => {
                        validate_disposition(&binding, disposition)?;
                        let (next_book, outcome) = book
                            .apply(ExecutionTransition::Request {
                                binding: binding.clone(),
                            })
                            .map_err(|_| {
                                invalid_candidate(
                                    "regate.execution",
                                    "regated execution request is invalid",
                                )
                            })?;
                        book = next_book;
                        append_execution_event(
                            &mut appended_events,
                            &mut last_log_seq,
                            &mut parent_event_id,
                            &book,
                            &outcome,
                        )?;
                    }
                    GateDisposition::Refuse => validate_disposition(&binding, disposition)?,
                }
            }
            candidate.appended_events = appended_events;
            candidate.parked_bindings_after = parked_after;
            candidate.review_chain_after = review_chain.to_snapshot();
            candidate.execution_book_after = book.to_snapshot();
        }

        self.commit_candidate(fence, candidate)
    }

    pub(crate) fn commit_gated_ingress(
        &mut self,
        fence: &WriterFence,
        principal: Principal,
        raw: RawIngressItem,
        plan: impl Fn(&AcceptedIngress) -> Result<GatePlan, AuthorityStoreError>,
    ) -> Result<GatedIngressCommit, AuthorityStoreError> {
        self.commit_gated_ingress_inner(fence, principal, raw, None, plan)
    }

    pub(crate) fn commit_gated_ingress_with_review(
        &mut self,
        fence: &WriterFence,
        principal: Principal,
        raw: RawIngressItem,
        review_context: ReviewProposalContext,
        plan: impl Fn(&AcceptedIngress) -> Result<GatePlan, AuthorityStoreError>,
    ) -> Result<GatedIngressCommit, AuthorityStoreError> {
        self.commit_gated_ingress_inner(fence, principal, raw, Some(&review_context), plan)
    }

    fn commit_gated_ingress_inner(
        &mut self,
        fence: &WriterFence,
        principal: Principal,
        raw: RawIngressItem,
        review_context: Option<&ReviewProposalContext>,
        plan: impl Fn(&AcceptedIngress) -> Result<GatePlan, AuthorityStoreError>,
    ) -> Result<GatedIngressCommit, AuthorityStoreError> {
        self.validate_fence(fence)?;
        let ingress = IngressState::try_from_snapshot(self.state.ingress_state.clone())
            .map_err(|_| invalid_candidate("state.ingress_state", "invalid ingress state"))?;
        let transition = plan_ingress(&ingress, principal, raw)
            .map_err(|_| invalid_candidate("ingress", "ingress planning failed"))?;

        if transition.outcomes.iter().all(|outcome| {
            matches!(
                outcome,
                IngressOutcome::Duplicate { .. } | IngressOutcome::Conflict { .. }
            )
        }) {
            if !transition.terminal_facts.is_empty()
                || transition.next_state.to_snapshot() != self.state.ingress_state
            {
                return Err(invalid_candidate(
                    "ingress.no_op",
                    "duplicate/conflict transition attempted mutation",
                ));
            }
            return Ok(GatedIngressCommit {
                outcomes: transition.outcomes,
                appended_events: Vec::new(),
                execution_ids: Vec::new(),
            });
        }

        enum PlannedAccepted {
            Gate(GatePlan),
            Reject {
                code: ProtocolErrorCode,
                field: Option<String>,
            },
        }

        let mut planned = Vec::new();
        for fact in &transition.terminal_facts {
            if let IngressTerminalFact::Accepted(accepted) = fact {
                let gate_plan = plan(accepted)?;
                planned.push(match gate_plan {
                    GatePlan::RejectBeforeAuthority { code, field } => {
                        PlannedAccepted::Reject { code, field }
                    }
                    gate_plan => PlannedAccepted::Gate(gate_plan),
                });
            }
        }

        let mut candidate = AuthorityCommitCandidate::unchanged(&self.state);
        candidate.ingress_state_after = transition.next_state.to_snapshot();
        candidate.durable_ack_cursors_after =
            ack_cursors_from_ingress(&candidate.ingress_state_after);
        let mut book = ExecutionBook::try_from_snapshot(self.state.execution_book.clone())
            .map_err(|_| invalid_candidate("state.execution_book", "invalid execution book"))?;
        let mut parked = self.state.parked_bindings.clone();
        let mut review_chain = PersistentReviewChain::try_from_snapshot(
            self.state.review_chain.clone(),
        )
        .map_err(|_| invalid_candidate("state.review_chain", "invalid persistent review chain"))?;
        let mut appended_events = Vec::new();
        let mut pi_outbox_ops = Vec::new();
        let mut execution_ids = Vec::new();
        let mut accepted_plans = planned.into_iter();
        let mut last_log_seq = self.state.head_log_seq();
        let mut parent_event_id = self
            .state
            .runtime_events
            .last()
            .map(|event| event.event_id.clone());

        for fact in &transition.terminal_facts {
            match fact {
                IngressTerminalFact::Rejected(rejected) => {
                    let event = RuntimeEvent::interaction_rejected(
                        next_log_seq(last_log_seq)?,
                        rejected,
                        parent_event_id.clone(),
                    )
                    .map_err(|_| {
                        invalid_candidate(
                            "runtime.interaction_rejected",
                            "invalid rejected interaction event",
                        )
                    })?;
                    last_log_seq = event.log_seq;
                    parent_event_id = Some(event.event_id.clone());
                    appended_events.push(event);
                }
                IngressTerminalFact::Accepted(accepted) => {
                    let gate_plan = accepted_plans.next().expect("accepted plan count matches");
                    let gate_plan = match gate_plan {
                        PlannedAccepted::Gate(gate_plan) => gate_plan,
                        PlannedAccepted::Reject { code, field } => {
                            let rejected = capability_rejection_fact(
                                &candidate.ingress_state_after,
                                accepted,
                                code,
                                field,
                            )?;
                            let event = RuntimeEvent::interaction_rejected(
                                next_log_seq(last_log_seq)?,
                                &rejected,
                                parent_event_id.clone(),
                            )
                            .map_err(|_| {
                                invalid_candidate(
                                    "runtime.interaction_rejected",
                                    "invalid capability rejection event",
                                )
                            })?;
                            last_log_seq = event.log_seq;
                            parent_event_id = Some(event.event_id.clone());
                            appended_events.push(event);
                            continue;
                        }
                    };
                    let interaction = RuntimeEvent::interaction_proposed(
                        next_log_seq(last_log_seq)?,
                        accepted,
                        parent_event_id.clone(),
                    )
                    .map_err(|_| {
                        invalid_candidate(
                            "runtime.interaction_proposed",
                            "invalid accepted interaction event",
                        )
                    })?;
                    last_log_seq = interaction.log_seq;
                    parent_event_id = Some(interaction.event_id.clone());
                    appended_events.push(interaction.clone());

                    let (binding, disposition) = persisted_gate_plan(gate_plan)?;
                    validate_ingress_binding(accepted, &binding)?;
                    let execution_id = append_initial_gate(
                        &mut appended_events,
                        &mut last_log_seq,
                        &mut parent_event_id,
                        &mut parked,
                        &mut review_chain,
                        &mut book,
                        binding.clone(),
                        disposition,
                        self.state.policy_activation.as_ref(),
                        review_context,
                    )?;
                    if let Some(execution_id) = execution_id {
                        if compatibility_pi_delivery(&binding) {
                            let body = crate::ingress::encode_interaction_proposed(accepted)
                                .map_err(|_| {
                                    invalid_candidate(
                                        "pi_outbox.body",
                                        "compatibility body encoding failed",
                                    )
                                })?;
                            pi_outbox_ops.push(PiOutboxOp::Enqueue(PiOutboxEntry {
                                delivery_id: interaction.event_id.clone(),
                                event_id: interaction.event_id.clone(),
                                execution_id: Some(execution_id.clone()),
                                source_event_id: Some(binding.source_event_id().to_owned()),
                                body,
                            }));
                        }
                        execution_ids.push(execution_id);
                    }
                }
            }
        }
        debug_assert!(accepted_plans.next().is_none());
        candidate.appended_events = appended_events.clone();
        candidate.pi_outbox_ops = pi_outbox_ops;
        candidate.parked_bindings_after = parked;
        candidate.review_chain_after = review_chain.to_snapshot();
        candidate.execution_book_after = book.to_snapshot();
        self.commit_candidate(fence, candidate)?;
        Ok(GatedIngressCommit {
            outcomes: transition.outcomes,
            appended_events,
            execution_ids,
        })
    }

    pub(crate) fn commit_gated_command(
        &mut self,
        fence: &WriterFence,
        command: CommandIntent,
        plan: GatePlan,
    ) -> Result<String, AuthorityStoreError> {
        self.commit_gated_command_inner(fence, command, plan, None)
    }

    pub(crate) fn commit_gated_command_with_review(
        &mut self,
        fence: &WriterFence,
        command: CommandIntent,
        plan: GatePlan,
        review_context: ReviewProposalContext,
    ) -> Result<String, AuthorityStoreError> {
        self.commit_gated_command_inner(fence, command, plan, Some(&review_context))
    }

    fn commit_gated_command_inner(
        &mut self,
        fence: &WriterFence,
        command: CommandIntent,
        plan: GatePlan,
        review_context: Option<&ReviewProposalContext>,
    ) -> Result<String, AuthorityStoreError> {
        self.validate_fence(fence)?;
        let expected_execution_id =
            stable_execution_id(&command.source_event_id, command.intent.intent_hash())
                .map_err(|_| invalid_candidate("command", "invalid command identity"))?;
        if let Some(existing) = self.state.projection.commands.get(&command.source_event_id) {
            if existing.action == command.intent.action()
                && existing.intent_hash == command.intent.intent_hash()
                && existing.principal_id == command.principal.id
                && existing.scope_app_id == command.app_id
            {
                return Ok(expected_execution_id);
            }
            return Err(invalid_candidate(
                "command.source_event_id",
                "source event is already bound to another command",
            ));
        }
        if matches!(plan, GatePlan::RejectBeforeAuthority { .. }) {
            return Err(invalid_candidate(
                "gate.plan",
                "gate rejected command before authority",
            ));
        }
        let (binding, disposition) = persisted_gate_plan(plan)?;
        validate_command_binding(&command, &binding)?;
        let mut candidate = AuthorityCommitCandidate::unchanged(&self.state);
        let mut events = Vec::new();
        let mut parked = self.state.parked_bindings.clone();
        let mut review_chain = PersistentReviewChain::try_from_snapshot(
            self.state.review_chain.clone(),
        )
        .map_err(|_| invalid_candidate("state.review_chain", "invalid persistent review chain"))?;
        let mut book = ExecutionBook::try_from_snapshot(self.state.execution_book.clone())
            .map_err(|_| invalid_candidate("state.execution_book", "invalid execution book"))?;
        let mut last_log_seq = self.state.head_log_seq();
        let mut parent_event_id = self
            .state
            .runtime_events
            .last()
            .map(|event| event.event_id.clone());
        let outcome_execution_id = append_initial_gate(
            &mut events,
            &mut last_log_seq,
            &mut parent_event_id,
            &mut parked,
            &mut review_chain,
            &mut book,
            binding,
            disposition,
            self.state.policy_activation.as_ref(),
            review_context,
        )?;
        candidate.appended_events = events;
        candidate.parked_bindings_after = parked;
        candidate.review_chain_after = review_chain.to_snapshot();
        candidate.execution_book_after = book.to_snapshot();
        self.commit_candidate(fence, candidate)?;
        Ok(outcome_execution_id.unwrap_or(expected_execution_id))
    }

    pub(crate) fn commit_review_response(
        &mut self,
        fence: &WriterFence,
        reviewer: Principal,
        raw: RawIngressItem,
        observed_at_ms: u64,
    ) -> Result<ReviewCommitResult, AuthorityStoreError> {
        self.validate_fence(fence)?;
        let ingress = IngressState::try_from_snapshot(self.state.review_ingress_state.clone())
            .map_err(|_| {
                invalid_candidate("state.review_ingress_state", "invalid review ingress state")
            })?;
        let transition = plan_ingress(&ingress, reviewer.clone(), raw)
            .map_err(|_| invalid_candidate("review.ingress", "review ingress planning failed"))?;
        if transition.outcomes.iter().all(|outcome| {
            matches!(
                outcome,
                IngressOutcome::Duplicate { .. } | IngressOutcome::Conflict { .. }
            )
        }) {
            return Ok(ReviewCommitResult {
                outcomes: transition.outcomes,
                committed: false,
                appended_events: Vec::new(),
                execution_ids: Vec::new(),
            });
        }

        let mut candidate = AuthorityCommitCandidate::unchanged(&self.state);
        candidate.review_ingress_state_after = transition.next_state.to_snapshot();
        candidate.review_ack_cursors_after =
            ack_cursors_from_ingress(&candidate.review_ingress_state_after);
        let mut chain =
            PersistentReviewChain::try_from_snapshot(self.state.review_chain.clone())
                .map_err(|_| invalid_candidate("state.review_chain", "invalid review chain"))?;
        let mut book = ExecutionBook::try_from_snapshot(self.state.execution_book.clone())
            .map_err(|_| invalid_candidate("state.execution_book", "invalid execution book"))?;
        let mut parked = self.state.parked_bindings.clone();
        let mut appended_events = Vec::new();
        let mut execution_ids = Vec::new();
        let mut last_log_seq = self.state.head_log_seq();
        let mut parent_event_id = self
            .state
            .runtime_events
            .last()
            .map(|event| event.event_id.clone());

        for fact in &transition.terminal_facts {
            let IngressTerminalFact::Accepted(accepted) = fact else {
                let IngressTerminalFact::Rejected(rejected) = fact else {
                    unreachable!("review ingress terminal fact is exhaustive")
                };
                // Bind the diagnostic to the current authority subject while
                // persisting only the response ID and a stable redacted code.
                append_ignored_review_decision(
                    &mut appended_events,
                    &mut last_log_seq,
                    &mut parent_event_id,
                    &chain,
                    None,
                    &rejected.ingress_id,
                    observed_at_ms,
                    "invalid_review_ingress",
                )?;
                continue;
            };
            let response_id = accepted.item().ingress_id().to_owned();
            let parsed = parse_review_response(accepted);
            let parsed = match parsed {
                Ok(parsed) => parsed,
                Err(code) => {
                    append_ignored_review_decision(
                        &mut appended_events,
                        &mut last_log_seq,
                        &mut parent_event_id,
                        &chain,
                        None,
                        &response_id,
                        observed_at_ms,
                        code,
                    )?;
                    continue;
                }
            };
            let decision = BoundReviewDecisionV1::try_new(
                parsed.review_id.clone(),
                parsed.intent_hash.clone(),
                parsed.manifest_hash.clone(),
                reviewer.clone(),
                Scope {
                    app_id: accepted.item().app_id().to_owned(),
                },
                observed_at_ms,
            );
            let decision = match decision {
                Ok(decision) => decision,
                Err(_) => {
                    append_ignored_review_decision(
                        &mut appended_events,
                        &mut last_log_seq,
                        &mut parent_event_id,
                        &chain,
                        Some(&parsed.review_id),
                        &response_id,
                        observed_at_ms,
                        "invalid_review_binding",
                    )?;
                    continue;
                }
            };
            let review_event = match parsed.action {
                ReviewResponseAction::Approve => PersistentReviewEvent::Approve {
                    decision: decision.clone(),
                },
                ReviewResponseAction::Reject => PersistentReviewEvent::Reject {
                    decision: decision.clone(),
                },
                ReviewResponseAction::Defer => PersistentReviewEvent::Defer {
                    decision: decision.clone(),
                },
            };
            let (next_chain, outcome) = match chain.apply(review_event) {
                Ok(result) => result,
                Err(_) => {
                    append_ignored_review_decision(
                        &mut appended_events,
                        &mut last_log_seq,
                        &mut parent_event_id,
                        &chain,
                        Some(&parsed.review_id),
                        &response_id,
                        observed_at_ms,
                        "invalid_review_transition",
                    )?;
                    continue;
                }
            };
            let record = next_chain
                .records()
                .iter()
                .find(|record| record.review_id() == parsed.review_id)
                .ok_or_else(|| {
                    invalid_candidate("review.outcome", "review outcome record is missing")
                })?;

            match outcome {
                PersistentReviewOutcome::Approved { review_id, binding } => {
                    let reviewed = binding.authorize_review(&review_id).map_err(|_| {
                        invalid_candidate("review.approve", "review authorization failed")
                    })?;
                    let (next_book, execution_outcome) = book
                        .apply(ExecutionTransition::Request { binding: reviewed })
                        .map_err(|_| {
                            invalid_candidate(
                                "review.execution",
                                "approved review execution request failed",
                            )
                        })?;
                    book = next_book;
                    let execution_id = execution_outcome_id(&execution_outcome).to_owned();
                    let approved = RuntimeEvent::review_approved(
                        next_log_seq(last_log_seq)?,
                        derived_event_id("review-approved", &[&response_id]),
                        response_id.clone(),
                        record,
                        &decision,
                        &execution_id,
                        parent_event_id.clone(),
                    )
                    .map_err(|_| {
                        invalid_candidate("runtime.review_approved", "invalid approved event")
                    })?;
                    last_log_seq = approved.log_seq;
                    parent_event_id = Some(approved.event_id.clone());
                    appended_events.push(approved);
                    append_execution_event(
                        &mut appended_events,
                        &mut last_log_seq,
                        &mut parent_event_id,
                        &book,
                        &execution_outcome,
                    )?;
                    remove_parked_binding(&mut parked, binding.source_event_id())?;
                    execution_ids.push(execution_id);
                }
                PersistentReviewOutcome::Rejected { .. } => {
                    let rejected = RuntimeEvent::review_rejected(
                        next_log_seq(last_log_seq)?,
                        derived_event_id("review-rejected", &[&response_id]),
                        response_id,
                        record,
                        &decision,
                        parent_event_id.clone(),
                    )
                    .map_err(|_| {
                        invalid_candidate("runtime.review_rejected", "invalid rejected event")
                    })?;
                    last_log_seq = rejected.log_seq;
                    parent_event_id = Some(rejected.event_id.clone());
                    appended_events.push(rejected);
                    remove_parked_binding(
                        &mut parked,
                        record.proposal().binding().source_event_id(),
                    )?;
                }
                PersistentReviewOutcome::Deferred { .. } => {
                    let deferred = RuntimeEvent::review_deferred(
                        next_log_seq(last_log_seq)?,
                        derived_event_id("review-deferred", &[&response_id]),
                        response_id,
                        record,
                        &decision,
                        parent_event_id.clone(),
                    )
                    .map_err(|_| {
                        invalid_candidate("runtime.review_deferred", "invalid deferred event")
                    })?;
                    last_log_seq = deferred.log_seq;
                    parent_event_id = Some(deferred.event_id.clone());
                    appended_events.push(deferred);
                }
                _ => {
                    return Err(invalid_candidate(
                        "review.outcome",
                        "wire review produced a system-only outcome",
                    ));
                }
            }
            chain = next_chain;
        }

        candidate.appended_events = appended_events.clone();
        candidate.review_chain_after = chain.to_snapshot();
        candidate.parked_bindings_after = parked;
        candidate.execution_book_after = book.to_snapshot();
        self.commit_candidate(fence, candidate)?;
        Ok(ReviewCommitResult {
            outcomes: transition.outcomes,
            committed: true,
            appended_events,
            execution_ids,
        })
    }

    pub(crate) fn commit_due_review_expiries(
        &mut self,
        fence: &WriterFence,
        observed_at_ms: u64,
    ) -> Result<bool, AuthorityStoreError> {
        self.validate_fence(fence)?;
        let chain = PersistentReviewChain::try_from_snapshot(self.state.review_chain.clone())
            .map_err(|_| invalid_candidate("state.review_chain", "invalid review chain"))?;
        let Some(active_review_id) = chain.active_review_id() else {
            return Ok(false);
        };
        let record = chain
            .records()
            .iter()
            .find(|record| record.review_id() == active_review_id)
            .ok_or_else(|| invalid_candidate("review.expiry", "active review is missing"))?;
        if observed_at_ms < record.proposal().expires_at_ms() {
            return Ok(false);
        }
        let binding = record.proposal().binding();
        let (next_chain, outcome) = chain
            .apply(PersistentReviewEvent::Expire {
                review_id: active_review_id.to_owned(),
                intent_hash: binding.intent_hash().to_owned(),
                manifest_hash: binding.manifest_hash().to_owned(),
                observed_at_ms,
            })
            .map_err(|_| invalid_candidate("review.expiry", "invalid expiry transition"))?;
        let PersistentReviewOutcome::Expired { review_id } = outcome else {
            return Err(invalid_candidate(
                "review.expiry",
                "expiry did not produce an expired outcome",
            ));
        };
        let expired_record = next_chain
            .records()
            .iter()
            .find(|record| record.review_id() == review_id)
            .ok_or_else(|| invalid_candidate("review.expiry", "expired review is missing"))?;
        let mut candidate = AuthorityCommitCandidate::unchanged(&self.state);
        let mut last_log_seq = self.state.head_log_seq();
        let mut parent_event_id = self
            .state
            .runtime_events
            .last()
            .map(|event| event.event_id.clone());
        let event = RuntimeEvent::review_expired(
            next_log_seq(last_log_seq)?,
            derived_event_id(
                "review-expired",
                &[expired_record.review_id(), &observed_at_ms.to_string()],
            ),
            expired_record,
            observed_at_ms,
            parent_event_id.clone(),
        )
        .map_err(|_| invalid_candidate("runtime.review_expired", "invalid expired event"))?;
        last_log_seq = event.log_seq;
        parent_event_id = Some(event.event_id.clone());
        debug_assert_eq!(last_log_seq, self.state.head_log_seq() + 1);
        debug_assert!(parent_event_id.is_some());
        candidate.appended_events.push(event);
        candidate.review_chain_after = next_chain.to_snapshot();
        candidate.parked_bindings_after = self.state.parked_bindings.clone();
        remove_parked_binding(
            &mut candidate.parked_bindings_after,
            expired_record.proposal().binding().source_event_id(),
        )?;
        self.commit_candidate(fence, candidate)?;
        Ok(true)
    }

    pub(crate) fn commit_execution_transition(
        &mut self,
        fence: &WriterFence,
        transition: ExecutionTransition,
    ) -> Result<&AuthorityState, AuthorityStoreError> {
        self.validate_fence(fence)?;
        if matches!(transition, ExecutionTransition::Request { .. }) {
            return Err(invalid_candidate(
                "execution.transition",
                "execution requests must be committed with their gate",
            ));
        }
        let book = ExecutionBook::try_from_snapshot(self.state.execution_book.clone())
            .map_err(|_| invalid_candidate("state.execution_book", "invalid execution book"))?;
        let (next_book, outcome) = book
            .apply(transition)
            .map_err(|_| invalid_candidate("execution.transition", "invalid transition"))?;
        let mut candidate = AuthorityCommitCandidate::unchanged(&self.state);
        let mut last_log_seq = self.state.head_log_seq();
        let mut parent_event_id = self
            .state
            .runtime_events
            .last()
            .map(|event| event.event_id.clone());
        append_execution_event(
            &mut candidate.appended_events,
            &mut last_log_seq,
            &mut parent_event_id,
            &next_book,
            &outcome,
        )?;
        candidate.execution_book_after = next_book.to_snapshot();
        self.commit_candidate(fence, candidate)
    }

    /// Atomically consumes the durable Pi FIFO head and terminally classifies
    /// the linked execution. This is required when a process restarts after an
    /// ambiguous local WebSocket write: removing either durable head alone
    /// would leave a replayable uncertain effect or a dangling cross-link.
    pub(crate) fn commit_linked_pi_execution_transition(
        &mut self,
        fence: &WriterFence,
        delivery_id: &str,
        transition: ExecutionTransition,
    ) -> Result<&AuthorityState, AuthorityStoreError> {
        self.validate_fence(fence)?;
        let execution_id = terminal_execution_id(&transition).ok_or_else(|| {
            invalid_candidate(
                "execution.transition",
                "linked Pi transition must be terminal or reconciliation",
            )
        })?;
        let Some(head) = self.state.pi_outbox.first() else {
            return Err(invalid_candidate(
                "pi_outbox.head",
                "linked Pi outbox is empty",
            ));
        };
        if head.delivery_id != delivery_id || head.execution_id.as_deref() != Some(execution_id) {
            return Err(invalid_candidate(
                "pi_outbox.head",
                "linked Pi FIFO head does not match the execution transition",
            ));
        }
        validate_pi_outbox_entry(&self.state, head).map_err(|error| {
            AuthorityStoreError::new(
                AuthorityStoreErrorCode::InvalidCandidate,
                error.field,
                error.message,
            )
        })?;

        let book = ExecutionBook::try_from_snapshot(self.state.execution_book.clone())
            .map_err(|_| invalid_candidate("state.execution_book", "invalid execution book"))?;
        let (next_book, outcome) = book
            .apply(transition)
            .map_err(|_| invalid_candidate("execution.transition", "invalid transition"))?;
        let mut candidate = AuthorityCommitCandidate::unchanged(&self.state);
        let mut last_log_seq = self.state.head_log_seq();
        let mut parent_event_id = self
            .state
            .runtime_events
            .last()
            .map(|event| event.event_id.clone());
        append_execution_event(
            &mut candidate.appended_events,
            &mut last_log_seq,
            &mut parent_event_id,
            &next_book,
            &outcome,
        )?;
        candidate.pi_outbox_ops.push(PiOutboxOp::Remove {
            delivery_id: delivery_id.to_owned(),
        });
        candidate.execution_book_after = next_book.to_snapshot();
        self.commit_candidate(fence, candidate)
    }

    pub(crate) fn linked_pi_delivery_id(&self, execution_id: &str) -> Option<&str> {
        self.state
            .pi_outbox
            .first()
            .filter(|entry| entry.execution_id.as_deref() == Some(execution_id))
            .map(|entry| entry.delivery_id.as_str())
    }

    /// Plans and durably commits one typed ingress item. No caller-visible
    /// projection or delivery may run until this method returns success.
    pub(crate) fn commit_ingress(
        &mut self,
        fence: &WriterFence,
        principal: Principal,
        raw: RawIngressItem,
    ) -> Result<IngressCommitResult, AuthorityIngressError> {
        self.commit_ingress_with(fence, principal, raw, &|accepted| {
            crate::ingress::encode_interaction_proposed(accepted)
        })
    }

    #[cfg(test)]
    fn commit_ingress_with_encoder(
        &mut self,
        fence: &WriterFence,
        principal: Principal,
        raw: RawIngressItem,
        encoder: &crate::ingress::EncodeFn,
    ) -> Result<IngressCommitResult, AuthorityIngressError> {
        self.commit_ingress_with(fence, principal, raw, encoder.as_ref())
    }

    fn commit_ingress_with(
        &mut self,
        fence: &WriterFence,
        principal: Principal,
        raw: RawIngressItem,
        encoder: &dyn Fn(
            &shared::cfp_lite::AcceptedIngress,
        ) -> Result<String, crate::ingress::EncodeError>,
    ) -> Result<IngressCommitResult, AuthorityIngressError> {
        self.validate_fence(fence)
            .map_err(AuthorityIngressError::Store)?;
        let ingress =
            IngressState::try_from_snapshot(self.state.ingress_state.clone()).map_err(|_| {
                AuthorityIngressError::Store(AuthorityStoreError::new(
                    AuthorityStoreErrorCode::CorruptSnapshot,
                    Some("state.ingress_state"),
                    "live ingress state is invalid",
                ))
            })?;
        let transition =
            plan_ingress(&ingress, principal, raw).map_err(AuthorityIngressError::Protocol)?;

        if !transition.outcomes.is_empty()
            && transition.outcomes.iter().all(|outcome| {
                matches!(
                    outcome,
                    IngressOutcome::Duplicate { .. } | IngressOutcome::Conflict { .. }
                )
            })
        {
            if !transition.terminal_facts.is_empty()
                || transition.next_state.to_snapshot() != self.state.ingress_state
            {
                return Err(AuthorityIngressError::Store(AuthorityStoreError::new(
                    AuthorityStoreErrorCode::InvalidCandidate,
                    Some("ingress.no_op"),
                    "duplicate/conflict transition attempted a state mutation",
                )));
            }
            return Ok(IngressCommitResult {
                outcomes: transition.outcomes,
                committed: false,
                appended_event_ids: Vec::new(),
            });
        }

        let mut last_log_seq = self.state.head_log_seq();
        let mut parent_event_id = self
            .state
            .runtime_events
            .last()
            .map(|event| event.event_id.clone());
        let mut appended_events = Vec::with_capacity(transition.terminal_facts.len());
        let pi_outbox_ops = Vec::new();

        for fact in &transition.terminal_facts {
            let next_log_seq = last_log_seq.checked_add(1).ok_or_else(|| {
                AuthorityIngressError::Store(AuthorityStoreError::new(
                    AuthorityStoreErrorCode::InvalidCandidate,
                    Some("runtime.log_seq"),
                    "runtime log sequence overflow",
                ))
            })?;
            let event = match fact {
                IngressTerminalFact::Accepted(accepted) => {
                    let _body = encoder(accepted).map_err(AuthorityIngressError::Encode)?;
                    let event = RuntimeEvent::interaction_proposed(
                        next_log_seq,
                        accepted,
                        parent_event_id.clone(),
                    )
                    .map_err(|_| {
                        AuthorityIngressError::Store(AuthorityStoreError::new(
                            AuthorityStoreErrorCode::InvalidCandidate,
                            Some("runtime.interaction_proposed"),
                            "accepted ingress cannot form a valid runtime event",
                        ))
                    })?;
                    event
                }
                IngressTerminalFact::Rejected(rejected) => RuntimeEvent::interaction_rejected(
                    next_log_seq,
                    rejected,
                    parent_event_id.clone(),
                )
                .map_err(|_| {
                    AuthorityIngressError::Store(AuthorityStoreError::new(
                        AuthorityStoreErrorCode::InvalidCandidate,
                        Some("runtime.interaction_rejected"),
                        "rejected ingress cannot form a valid runtime event",
                    ))
                })?,
            };
            parent_event_id = Some(event.event_id.clone());
            appended_events.push(event);
            last_log_seq = next_log_seq;
        }

        let ingress_state_after = transition.next_state.to_snapshot();
        let candidate = AuthorityCommitCandidate {
            durable_ack_cursors_after: ack_cursors_from_ingress(&ingress_state_after),
            ingress_state_after,
            review_ingress_state_after: self.state.review_ingress_state.clone(),
            review_ack_cursors_after: self.state.review_ack_cursors.clone(),
            review_chain_after: self.state.review_chain.clone(),
            appended_events,
            pi_outbox_ops,
            policy_activation_after: self.state.policy_activation.clone(),
            profile_watermark_after: self.state.profile_watermark,
            parked_bindings_after: self.state.parked_bindings.clone(),
            execution_book_after: self.state.execution_book.clone(),
        };
        let appended_event_ids = candidate
            .appended_events
            .iter()
            .map(|event| event.event_id.clone())
            .collect();
        self.commit_candidate(fence, candidate)
            .map_err(AuthorityIngressError::Store)?;
        Ok(IngressCommitResult {
            outcomes: transition.outcomes,
            committed: true,
            appended_event_ids,
        })
    }

    /// Removes only the durable FIFO head. The generation advances while the
    /// RuntimeEvent cursor remains unchanged.
    pub(crate) fn remove_pi_delivery(
        &mut self,
        fence: &WriterFence,
        delivery_id: &str,
    ) -> Result<&AuthorityState, AuthorityStoreError> {
        self.validate_fence(fence)?;
        let Some(head) = self.state.pi_outbox.first() else {
            return Err(AuthorityStoreError::new(
                AuthorityStoreErrorCode::InvalidCandidate,
                Some("pi_outbox.head"),
                "Pi outbox is empty",
            ));
        };
        if head.delivery_id != delivery_id {
            return Err(AuthorityStoreError::new(
                AuthorityStoreErrorCode::InvalidCandidate,
                Some("pi_outbox.head.delivery_id"),
                "only the Pi FIFO head may be removed",
            ));
        }
        validate_pi_outbox_entry(&self.state, head).map_err(|error| {
            AuthorityStoreError::new(
                AuthorityStoreErrorCode::InvalidCandidate,
                error.field,
                error.message,
            )
        })?;
        let mut candidate = AuthorityCommitCandidate::unchanged(&self.state);
        candidate.pi_outbox_ops = vec![PiOutboxOp::Remove {
            delivery_id: delivery_id.to_owned(),
        }];
        self.commit_candidate(fence, candidate)
    }

    fn commit_candidate(
        &mut self,
        fence: &WriterFence,
        candidate: AuthorityCommitCandidate,
    ) -> Result<&AuthorityState, AuthorityStoreError> {
        self.validate_fence(fence)?;
        IngressState::try_from_snapshot(candidate.ingress_state_after.clone()).map_err(|_| {
            AuthorityStoreError::new(
                AuthorityStoreErrorCode::InvalidCandidate,
                Some("candidate.ingress_state_after"),
                "candidate ingress snapshot is invalid",
            )
        })?;
        if ack_cursors_from_ingress(&candidate.ingress_state_after)
            != candidate.durable_ack_cursors_after
        {
            return Err(AuthorityStoreError::new(
                AuthorityStoreErrorCode::InvalidCandidate,
                Some("candidate.durable_ack_cursors_after"),
                "candidate ack cursors do not match ingress state",
            ));
        }
        IngressState::try_from_snapshot(candidate.review_ingress_state_after.clone()).map_err(
            |_| {
                AuthorityStoreError::new(
                    AuthorityStoreErrorCode::InvalidCandidate,
                    Some("candidate.review_ingress_state_after"),
                    "candidate review ingress snapshot is invalid",
                )
            },
        )?;
        if ack_cursors_from_ingress(&candidate.review_ingress_state_after)
            != candidate.review_ack_cursors_after
        {
            return Err(invalid_candidate(
                "candidate.review_ack_cursors_after",
                "candidate review ack cursors do not match review ingress state",
            ));
        }
        PersistentReviewChain::try_from_snapshot(candidate.review_chain_after.clone()).map_err(
            |_| invalid_candidate("candidate.review_chain_after", "invalid review chain"),
        )?;
        let execution_book = ExecutionBook::try_from_snapshot(
            candidate.execution_book_after.clone(),
        )
        .map_err(|_| {
            AuthorityStoreError::new(
                AuthorityStoreErrorCode::InvalidCandidate,
                Some("candidate.execution_book_after"),
                "candidate execution-book snapshot is invalid",
            )
        })?;
        validate_policy_fields(
            candidate.policy_activation_after.as_ref(),
            candidate.profile_watermark_after,
            &candidate.parked_bindings_after,
            &candidate.execution_book_after,
        )?;
        let parked_source_index = derive_parked_source_index(&candidate.parked_bindings_after)?;
        let (execution_index, source_execution_index) =
            derive_execution_indexes(&candidate.execution_book_after)?;
        if parked_source_index
            .keys()
            .any(|source| source_execution_index.contains_key(source))
        {
            return Err(invalid_candidate(
                "candidate.source_index",
                "a source cannot be both parked and executed",
            ));
        }

        let mut next = self.state.clone();
        next.ingress_state = candidate.ingress_state_after.clone();
        next.ack_cursors = candidate.durable_ack_cursors_after.clone();
        next.review_ingress_state = candidate.review_ingress_state_after.clone();
        next.review_ack_cursors = candidate.review_ack_cursors_after.clone();
        next.review_chain = candidate.review_chain_after.clone();
        for event in &candidate.appended_events {
            if next.event_index.contains_key(&event.event_id) {
                return Err(AuthorityStoreError::new(
                    AuthorityStoreErrorCode::InvalidCandidate,
                    Some("candidate.appended_events.event_id"),
                    "duplicate runtime event ID",
                ));
            }
            next.runtime_events.push(event.clone());
            next.event_index
                .insert(event.event_id.clone(), event.log_seq);
        }
        let projection = RuntimeProjection::rebuild(&next.runtime_events).map_err(|_| {
            AuthorityStoreError::new(
                AuthorityStoreErrorCode::InvalidCandidate,
                Some("candidate.appended_events"),
                "runtime event batch cannot be reduced",
            )
        })?;
        next.projection = projection.to_snapshot();
        next.policy_activation = candidate.policy_activation_after.clone();
        next.profile_watermark = candidate.profile_watermark_after;
        next.parked_bindings = candidate.parked_bindings_after.clone();
        next.parked_source_index = parked_source_index.clone();
        apply_pi_outbox_removals(&mut next, &candidate.pi_outbox_ops).map_err(|error| {
            AuthorityStoreError::new(
                AuthorityStoreErrorCode::InvalidCandidate,
                error.field,
                error.message,
            )
        })?;
        next.execution_book = execution_book.to_snapshot();
        next.execution_index = execution_index.clone();
        next.source_execution_index = source_execution_index.clone();
        apply_pi_outbox_enqueues(&mut next, &candidate.pi_outbox_ops).map_err(|error| {
            AuthorityStoreError::new(
                AuthorityStoreErrorCode::InvalidCandidate,
                error.field,
                error.message,
            )
        })?;
        if next == self.state {
            return Err(AuthorityStoreError::new(
                AuthorityStoreErrorCode::NoOp,
                Some("candidate"),
                "semantic no-op commits are forbidden",
            ));
        }
        next.generation = self.state.generation.checked_add(1).ok_or_else(|| {
            AuthorityStoreError::new(
                AuthorityStoreErrorCode::InvalidCandidate,
                Some("generation"),
                "authority generation overflow",
            )
        })?;
        validate_authority_state(&next)
            .map(|_| ())
            .map_err(|error| {
                AuthorityStoreError::new(
                    AuthorityStoreErrorCode::InvalidCandidate,
                    error.field,
                    error.message,
                )
            })?;

        let commit = AuthorityCommitV2 {
            schema_version: AUTHORITY_SCHEMA_VERSION,
            reducer_version: RUNTIME_REDUCER_VERSION,
            store_id: self.state.store_id.clone(),
            generation: next.generation,
            writer_epoch: self.writer_epoch.clone(),
            previous_commit_hash: self.head_commit_hash.clone(),
            state_hash_before: hash_serialized(&self.state)?,
            state_hash_after: hash_serialized(&next)?,
            ingress_state_after: candidate.ingress_state_after,
            appended_events: candidate.appended_events,
            durable_ack_cursors_after: candidate.durable_ack_cursors_after,
            review_ingress_state_after: candidate.review_ingress_state_after,
            review_ack_cursors_after: candidate.review_ack_cursors_after,
            review_chain_after: candidate.review_chain_after,
            pi_outbox_ops: candidate.pi_outbox_ops,
            policy_activation_after: candidate.policy_activation_after,
            profile_watermark_after: candidate.profile_watermark_after,
            parked_bindings_after: candidate.parked_bindings_after,
            parked_source_index_after: parked_source_index,
            execution_book_after: candidate.execution_book_after,
            execution_index_after: execution_index,
            source_execution_index_after: source_execution_index,
            head_log_seq: next.head_log_seq(),
            projection_after: next.projection.clone(),
        };
        match self.append_frame(&commit) {
            Ok((commit_hash, wal_offset)) => {
                self.state = next;
                self.head_commit_hash = commit_hash;
                self.wal_offset = wal_offset;
                self.trace("memory_install");
                Ok(&self.state)
            }
            Err(error) if error.code == AuthorityStoreErrorCode::Indeterminate => {
                self.poisoned = true;
                Err(error)
            }
            Err(error) => Err(error),
        }
    }

    fn checkpoint(&mut self, fence: &WriterFence) -> Result<(), AuthorityStoreError> {
        self.validate_fence(fence)?;
        let mut snapshot = AuthoritySnapshotV2 {
            schema_version: AUTHORITY_SCHEMA_VERSION,
            reducer_version: RUNTIME_REDUCER_VERSION,
            store_id: self.state.store_id.clone(),
            generation: self.state.generation,
            head_log_seq: self.state.head_log_seq(),
            head_commit_hash: self.head_commit_hash.clone(),
            wal_offset: self.wal_offset,
            state: self.state.clone(),
            checksum: String::new(),
        };
        snapshot.checksum = snapshot_checksum(&snapshot)?;
        let bytes = canonical_json_bytes(&snapshot)?;
        let temp_path = self.directory.join(AUTHORITY_SNAPSHOT_TEMP_FILE);
        let snapshot_path = self.directory.join(AUTHORITY_SNAPSHOT_FILE);
        let mut file = OpenOptions::new()
            .create(true)
            .truncate(true)
            .write(true)
            .open(&temp_path)
            .map_err(|error| AuthorityStoreError::io("authority.snapshot.tmp", error))?;
        file.write_all(&bytes)
            .map_err(|error| AuthorityStoreError::io("authority.snapshot.tmp.write", error))?;
        file.sync_all()
            .map_err(|error| AuthorityStoreError::io("authority.snapshot.tmp.sync", error))?;
        fs::rename(&temp_path, &snapshot_path)
            .map_err(|error| AuthorityStoreError::io("authority.snapshot.rename", error))?;
        sync_directory(&self.directory)
    }

    fn validate_fence(&self, fence: &WriterFence) -> Result<(), AuthorityStoreError> {
        if self.poisoned {
            return Err(AuthorityStoreError::new(
                AuthorityStoreErrorCode::Poisoned,
                Some("store"),
                "poisoned store must be reopened",
            ));
        }
        if fence.store_id != self.state.store_id
            || fence.writer_epoch != self.writer_epoch
            || fence.expected_generation != self.state.generation
        {
            return Err(AuthorityStoreError::new(
                AuthorityStoreErrorCode::Fenced,
                Some("writer_fence"),
                "writer fence does not match this store view",
            ));
        }
        Ok(())
    }

    fn append_frame(
        &mut self,
        commit: &AuthorityCommitV2,
    ) -> Result<(String, u64), AuthorityStoreError> {
        #[cfg(test)]
        if self.take_io_fault(TestIoFault::Encode) {
            return Err(AuthorityStoreError::new(
                AuthorityStoreErrorCode::InvalidCandidate,
                Some("wal.encode"),
                "injected commit encoding failure",
            ));
        }
        let payload = canonical_json_bytes(commit)?;
        if payload.len() > MAX_WAL_PAYLOAD_BYTES {
            return Err(AuthorityStoreError::new(
                AuthorityStoreErrorCode::InvalidCandidate,
                Some("wal.payload_len"),
                "commit payload exceeds WAL frame limit",
            ));
        }
        let checksum = blake3::hash(&payload);
        let start = self
            .wal_file
            .seek(SeekFrom::End(0))
            .map_err(|error| AuthorityStoreError::io("authority.wal.seek", error))?;
        let mut prefix = Vec::with_capacity(WAL_MAGIC.len() + 8 + payload.len() + 32);
        prefix.extend_from_slice(WAL_MAGIC);
        prefix.extend_from_slice(&(payload.len() as u64).to_le_bytes());
        prefix.extend_from_slice(&payload);
        prefix.extend_from_slice(checksum.as_bytes());
        #[cfg(test)]
        if self.take_io_fault(TestIoFault::PrefixWrite) {
            return self.rollback_pre_marker(
                start,
                AuthorityStoreError::new(
                    AuthorityStoreErrorCode::Io,
                    Some("authority.wal.prefix"),
                    "injected prefix write failure",
                ),
                false,
            );
        }
        #[cfg(test)]
        if self.take_io_fault(TestIoFault::PrefixPartialWrite) {
            let partial = prefix.len().max(2) / 2;
            self.wal_file
                .write_all(&prefix[..partial])
                .map_err(|error| AuthorityStoreError::io("authority.wal.prefix", error))?;
            return self.rollback_pre_marker(
                start,
                AuthorityStoreError::new(
                    AuthorityStoreErrorCode::Io,
                    Some("authority.wal.prefix"),
                    "injected partial prefix write failure",
                ),
                false,
            );
        }
        if let Err(error) = self.wal_file.write_all(&prefix) {
            return self.rollback_pre_marker(
                start,
                AuthorityStoreError::io("authority.wal.prefix", error),
                false,
            );
        }
        self.trace("prefix_write");
        #[cfg(test)]
        if self.take_io_fault(TestIoFault::PrepareSyncRollbackSync) {
            return self.rollback_pre_marker(
                start,
                AuthorityStoreError::new(
                    AuthorityStoreErrorCode::Io,
                    Some("authority.wal.prepare_sync"),
                    "injected prepare sync failure",
                ),
                true,
            );
        }
        #[cfg(test)]
        if self.take_io_fault(TestIoFault::PrepareSync) {
            return self.rollback_pre_marker(
                start,
                AuthorityStoreError::new(
                    AuthorityStoreErrorCode::Io,
                    Some("authority.wal.prepare_sync"),
                    "injected prepare sync failure",
                ),
                false,
            );
        }
        if let Err(error) = self.wal_file.sync_all() {
            return self.rollback_pre_marker(
                start,
                AuthorityStoreError::io("authority.wal.prepare_sync", error),
                false,
            );
        }
        self.trace("prepare_sync");
        #[cfg(test)]
        if self.take_io_fault(TestIoFault::MarkerPartialWrite) {
            self.wal_file
                .write_all(&WAL_COMMIT_MARKER[..3])
                .map_err(|error| {
                    AuthorityStoreError::new(
                        AuthorityStoreErrorCode::Indeterminate,
                        Some("authority.wal.marker"),
                        error.to_string(),
                    )
                })?;
            return Err(AuthorityStoreError::new(
                AuthorityStoreErrorCode::Indeterminate,
                Some("authority.wal.marker"),
                "injected partial marker write failure",
            ));
        }
        self.wal_file
            .write_all(WAL_COMMIT_MARKER)
            .map_err(|error| {
                AuthorityStoreError::new(
                    AuthorityStoreErrorCode::Indeterminate,
                    Some("authority.wal.marker"),
                    error.to_string(),
                )
            })?;
        self.trace("marker_write");
        #[cfg(test)]
        if self.take_io_fault(TestIoFault::MarkerSync) {
            return Err(AuthorityStoreError::new(
                AuthorityStoreErrorCode::Indeterminate,
                Some("authority.wal.commit_sync"),
                "injected marker sync failure",
            ));
        }
        self.wal_file.sync_all().map_err(|error| {
            AuthorityStoreError::new(
                AuthorityStoreErrorCode::Indeterminate,
                Some("authority.wal.commit_sync"),
                error.to_string(),
            )
        })?;
        self.trace("commit_sync");
        Ok((
            checksum.to_hex().to_string(),
            start + prefix.len() as u64 + WAL_COMMIT_MARKER.len() as u64,
        ))
    }

    fn rollback_pre_marker<T>(
        &mut self,
        offset: u64,
        original: AuthorityStoreError,
        #[allow(unused_variables)] inject_sync_failure: bool,
    ) -> Result<T, AuthorityStoreError> {
        if let Err(error) = self.wal_file.set_len(offset) {
            self.poisoned = true;
            return Err(AuthorityStoreError::new(
                AuthorityStoreErrorCode::Poisoned,
                Some("authority.wal.rollback_truncate"),
                format!("{}; rollback truncate failed: {error}", original.message),
            ));
        }
        let sync_result = {
            #[cfg(test)]
            {
                if inject_sync_failure {
                    Err(std::io::Error::other("injected rollback sync failure"))
                } else {
                    self.wal_file.sync_all()
                }
            }
            #[cfg(not(test))]
            {
                self.wal_file.sync_all()
            }
        };
        if let Err(error) = sync_result {
            self.poisoned = true;
            return Err(AuthorityStoreError::new(
                AuthorityStoreErrorCode::Poisoned,
                Some("authority.wal.rollback_sync"),
                format!("{}; rollback sync failed: {error}", original.message),
            ));
        }
        self.wal_file
            .seek(SeekFrom::End(0))
            .map_err(|error| AuthorityStoreError::io("authority.wal.rollback_seek", error))?;
        Err(original)
    }

    #[cfg(test)]
    pub(crate) fn test_io_trace(&self) -> &[&'static str] {
        &self.io_trace
    }

    #[cfg(test)]
    pub(crate) fn test_clear_io_trace(&mut self) {
        self.io_trace.clear();
    }

    #[cfg(test)]
    pub(crate) fn test_record_execution_enqueue_attempt(&mut self) {
        self.trace("execution_enqueue_attempt");
    }

    #[cfg(test)]
    fn test_inject_io_fault(&mut self, fault: TestIoFault) {
        assert!(self.io_fault.replace(fault).is_none());
    }

    #[cfg(test)]
    pub(crate) fn test_inject_next_prepare_sync_failure(&mut self) {
        self.test_inject_io_fault(TestIoFault::PrepareSync);
    }

    #[cfg(test)]
    fn test_semantic_replay_generations(&self) -> &[u64] {
        &self.semantic_replay_generations
    }

    #[cfg(test)]
    fn take_io_fault(&mut self, stage: TestIoFault) -> bool {
        if self.io_fault == Some(stage) {
            self.io_fault = None;
            true
        } else {
            false
        }
    }

    #[cfg(test)]
    fn trace(&mut self, stage: &'static str) {
        self.io_trace.push(stage);
    }

    #[cfg(not(test))]
    fn trace(&mut self, _stage: &'static str) {}
}

impl Drop for AuthorityStore {
    fn drop(&mut self) {
        let _ = FileExt::unlock(&self.lock_file);
    }
}

fn invalid_candidate(field: &'static str, message: &'static str) -> AuthorityStoreError {
    AuthorityStoreError::new(
        AuthorityStoreErrorCode::InvalidCandidate,
        Some(field),
        message,
    )
}

fn profile_rank(profile: GateProfile) -> u8 {
    match profile {
        GateProfile::Observe => 0,
        GateProfile::Shadow => 1,
        GateProfile::Enforce => 2,
    }
}

fn highest_profile(current: Option<GateProfile>, requested: GateProfile) -> GateProfile {
    current
        .filter(|current| profile_rank(*current) >= profile_rank(requested))
        .unwrap_or(requested)
}

fn validate_hash(field: &'static str, value: &str) -> Result<(), AuthorityStoreError> {
    if valid_persisted_hash(value) {
        Ok(())
    } else {
        Err(invalid_candidate(
            field,
            "hash must be 64 lowercase hex bytes",
        ))
    }
}

fn validate_policy_activation(activation: &PolicyActivation) -> Result<(), AuthorityStoreError> {
    validate_hash("activation.manifest_hash", &activation.manifest_hash)
}

fn persisted_gate_plan(
    plan: GatePlan,
) -> Result<(GateBindingV1, GateDisposition), AuthorityStoreError> {
    match plan {
        GatePlan::ObserveCompatibility { .. } => Err(invalid_candidate(
            "gate.plan",
            "observe plans must not persist authority facts",
        )),
        GatePlan::Persist {
            binding,
            disposition,
        } => Ok((binding, disposition)),
        GatePlan::RejectBeforeAuthority { .. } => Err(invalid_candidate(
            "gate.plan",
            "gate rejected command before authority",
        )),
    }
}

fn validate_disposition(
    binding: &GateBindingV1,
    disposition: GateDisposition,
) -> Result<(), AuthorityStoreError> {
    let matches = matches!(
        (disposition, binding.effective_decision()),
        (GateDisposition::Query, EffectiveDecision::Query)
            | (GateDisposition::Dispatch, EffectiveDecision::Dispatch)
            | (
                GateDisposition::DispatchCompatibility,
                EffectiveDecision::CompatibilityDispatch
            )
            | (GateDisposition::Park, EffectiveDecision::Park)
            | (GateDisposition::Refuse, EffectiveDecision::Refuse)
    );
    if matches {
        Ok(())
    } else {
        Err(invalid_candidate(
            "gate.disposition",
            "gate disposition does not match validated binding",
        ))
    }
}

fn validate_binding_activation(
    binding: &GateBindingV1,
    activation: Option<&PolicyActivation>,
) -> Result<(), AuthorityStoreError> {
    let Some(activation) = activation else {
        return Err(invalid_candidate(
            "policy_activation",
            "policy must be activated before gating commands",
        ));
    };
    if binding.profile() != activation.profile
        || binding.manifest_hash() != activation.manifest_hash
    {
        return Err(invalid_candidate(
            "gate.binding",
            "gate binding does not match active policy",
        ));
    }
    Ok(())
}

fn validate_command_binding(
    command: &CommandIntent,
    binding: &GateBindingV1,
) -> Result<(), AuthorityStoreError> {
    if binding.source_event_id() != command.source_event_id
        || binding.intent() != &command.intent
        || binding.principal() != &command.principal
        || binding.scope().app_id != command.app_id
    {
        return Err(invalid_candidate(
            "gate.binding",
            "gate binding does not match command",
        ));
    }
    Ok(())
}

pub(crate) fn ingress_command_source_id(accepted: &AcceptedIngress) -> String {
    derived_event_id("ingress-command", &[accepted.item().ingress_id()])
}

fn validate_ingress_binding(
    accepted: &AcceptedIngress,
    binding: &GateBindingV1,
) -> Result<(), AuthorityStoreError> {
    if binding.source_event_id() != ingress_command_source_id(accepted)
        || binding.intent() != accepted.intent()
        || binding.principal() != accepted.principal()
        || binding.scope().app_id != accepted.item().app_id()
    {
        return Err(invalid_candidate(
            "gate.binding",
            "gate binding does not match accepted ingress",
        ));
    }
    Ok(())
}

fn capability_rejection_fact(
    ingress: &IngressStateSnapshotV1,
    accepted: &AcceptedIngress,
    code: ProtocolErrorCode,
    field: Option<String>,
) -> Result<RejectedIngressFact, AuthorityStoreError> {
    if code != ProtocolErrorCode::InvalidField {
        return Err(invalid_candidate(
            "gate.plan.code",
            "capability rejection must use a redacted invalid-field fact",
        ));
    }
    let field = match field.as_deref() {
        Some("payload") | Some("intent_hash") => "payload",
        Some("scope.app_id") => "app_id",
        Some("principal.id") | Some("source_event_id") => "action",
        _ => {
            return Err(invalid_candidate(
                "gate.plan.field",
                "capability rejection field cannot be safely persisted",
            ));
        }
    };
    let item = accepted.item();
    let fingerprint = ingress
        .ingress_ids
        .get(item.ingress_id())
        .filter(|binding| {
            binding.stream_key == *accepted.stream_key()
                && binding.producer_sequence == item.producer_sequence()
        })
        .map(|binding| binding.fingerprint.clone())
        .ok_or_else(|| {
            invalid_candidate(
                "ingress.fingerprint",
                "capability rejection is missing its accepted ingress fingerprint",
            )
        })?;

    Ok(RejectedIngressFact {
        stream_key: accepted.stream_key().clone(),
        producer_sequence: item.producer_sequence(),
        ingress_id: item.ingress_id().to_owned(),
        fingerprint,
        request_id: Some(item.request_id().to_owned()),
        app_id: (field != "app_id").then(|| item.app_id().to_owned()),
        action: (field != "action").then(|| item.action().to_owned()),
        created_at: Some(item.created_at().to_owned()),
        code,
        field: Some(field.to_owned()),
    })
}

fn validate_regated_binding(
    previous: &GateBindingV1,
    replacement: &GateBindingV1,
    activation: &PolicyActivation,
) -> Result<(), AuthorityStoreError> {
    if previous.effective_decision() != EffectiveDecision::Park
        || replacement.source_event_id() != previous.source_event_id()
        || replacement.intent() != previous.intent()
        || replacement.principal() != previous.principal()
        || replacement.scope() != previous.scope()
        || replacement.profile() != activation.profile
        || replacement.manifest_hash() != activation.manifest_hash
    {
        return Err(invalid_candidate(
            "activation.regate",
            "regated binding does not preserve source identity and active policy",
        ));
    }
    Ok(())
}

fn next_log_seq(current: u64) -> Result<u64, AuthorityStoreError> {
    current
        .checked_add(1)
        .ok_or_else(|| invalid_candidate("runtime.log_seq", "runtime log sequence overflow"))
}

fn derived_event_id(kind: &str, parts: &[&str]) -> String {
    let value = serde_json::json!({
        "domain": format!("a2app-harness/{kind}/v1"),
        "parts": parts,
    });
    let hash = blake3::hash(canonical_json(&value).as_bytes())
        .to_hex()
        .to_string();
    format!("{kind}:{hash}")
}

fn append_capability_event(
    events: &mut Vec<RuntimeEvent>,
    last_log_seq: &mut u64,
    parent_event_id: &mut Option<String>,
    binding: &GateBindingV1,
) -> Result<(), AuthorityStoreError> {
    let parent = parent_event_id.as_deref().unwrap_or("authority-root");
    let event_id = derived_event_id(
        "capability",
        &[binding.source_event_id(), binding.manifest_hash(), parent],
    );
    let event = RuntimeEvent::capability_evaluated(
        next_log_seq(*last_log_seq)?,
        event_id,
        binding,
        parent_event_id.clone(),
    )
    .map_err(|_| invalid_candidate("runtime.capability_evaluated", "invalid capability event"))?;
    *last_log_seq = event.log_seq;
    *parent_event_id = Some(event.event_id.clone());
    events.push(event);
    Ok(())
}

fn execution_outcome_id(outcome: &ExecutionOutcome) -> &str {
    match outcome {
        ExecutionOutcome::Requested { execution_id }
        | ExecutionOutcome::DispatchStarted { execution_id }
        | ExecutionOutcome::ResultObserved { execution_id, .. }
        | ExecutionOutcome::Failed { execution_id, .. }
        | ExecutionOutcome::ReconcileRequired { execution_id, .. } => execution_id,
    }
}

fn append_execution_event(
    events: &mut Vec<RuntimeEvent>,
    last_log_seq: &mut u64,
    parent_event_id: &mut Option<String>,
    book: &ExecutionBook,
    outcome: &ExecutionOutcome,
) -> Result<(), AuthorityStoreError> {
    let execution_id = execution_outcome_id(outcome);
    let (kind, event) = match outcome {
        ExecutionOutcome::Requested { .. } => {
            let kind = "execution-requested";
            let event = RuntimeEvent::execution_requested(
                next_log_seq(*last_log_seq)?,
                derived_event_id(kind, &[execution_id]),
                book,
                outcome,
                parent_event_id.clone(),
            );
            (kind, event)
        }
        ExecutionOutcome::DispatchStarted { .. } => {
            let kind = "execution-dispatch-started";
            let event = RuntimeEvent::execution_dispatch_started(
                next_log_seq(*last_log_seq)?,
                derived_event_id(kind, &[execution_id]),
                book,
                outcome,
                parent_event_id.clone(),
            );
            (kind, event)
        }
        ExecutionOutcome::ResultObserved { .. } => {
            let kind = "execution-result-observed";
            let event = RuntimeEvent::execution_result_observed(
                next_log_seq(*last_log_seq)?,
                derived_event_id(kind, &[execution_id]),
                book,
                outcome,
                parent_event_id.clone(),
            );
            (kind, event)
        }
        ExecutionOutcome::Failed { .. } => {
            let kind = "execution-failed";
            let event = RuntimeEvent::execution_failed(
                next_log_seq(*last_log_seq)?,
                derived_event_id(kind, &[execution_id]),
                book,
                outcome,
                parent_event_id.clone(),
            );
            (kind, event)
        }
        ExecutionOutcome::ReconcileRequired { .. } => {
            let kind = "execution-reconcile-required";
            let event = RuntimeEvent::execution_reconcile_required(
                next_log_seq(*last_log_seq)?,
                derived_event_id(kind, &[execution_id]),
                book,
                outcome,
                parent_event_id.clone(),
            );
            (kind, event)
        }
    };
    let event = event.map_err(|_| {
        AuthorityStoreError::new(
            AuthorityStoreErrorCode::InvalidCandidate,
            Some("runtime.execution"),
            format!("invalid {kind} event"),
        )
    })?;
    *last_log_seq = event.log_seq;
    *parent_event_id = Some(event.event_id.clone());
    events.push(event);
    Ok(())
}

#[allow(clippy::too_many_arguments)]
fn append_initial_gate(
    events: &mut Vec<RuntimeEvent>,
    last_log_seq: &mut u64,
    parent_event_id: &mut Option<String>,
    parked: &mut Vec<GateBindingSnapshotV1>,
    review_chain: &mut PersistentReviewChain,
    book: &mut ExecutionBook,
    binding: GateBindingV1,
    disposition: GateDisposition,
    activation: Option<&PolicyActivation>,
    review_context: Option<&ReviewProposalContext>,
) -> Result<Option<String>, AuthorityStoreError> {
    validate_binding_activation(&binding, activation)?;
    validate_disposition(&binding, disposition)?;
    let command = RuntimeEvent::command_received(
        next_log_seq(*last_log_seq)?,
        &binding,
        parent_event_id.clone(),
    )
    .map_err(|_| invalid_candidate("runtime.command_received", "invalid command event"))?;
    *last_log_seq = command.log_seq;
    *parent_event_id = Some(command.event_id.clone());
    events.push(command);
    append_capability_event(events, last_log_seq, parent_event_id, &binding)?;

    match disposition {
        GateDisposition::Park => {
            let context = review_context.ok_or_else(|| {
                invalid_candidate(
                    "review.proposal_context",
                    "an enforced Park requires authoritative reviewer and proposal time",
                )
            })?;
            let expires_at_ms = context
                .proposed_at_ms
                .checked_add(REVIEW_LIFETIME_MS)
                .ok_or_else(|| {
                    invalid_candidate("review.proposed_at_ms", "review lifetime overflows")
                })?;
            let proposal = BoundReviewProposalV1::try_new(
                binding.clone(),
                context.expected_reviewer.clone(),
                context.proposed_at_ms,
                expires_at_ms,
            )
            .map_err(|_| invalid_candidate("review.proposal", "invalid review proposal"))?;
            let (next_chain, outcome) = review_chain
                .apply(PersistentReviewEvent::Propose { proposal })
                .map_err(|_| invalid_candidate("review.propose", "invalid review transition"))?;
            let PersistentReviewOutcome::Proposed {
                review_id,
                replaced_review_id,
            } = outcome
            else {
                return Err(invalid_candidate(
                    "review.propose",
                    "proposal did not produce a proposed outcome",
                ));
            };

            if let Some(replaced_review_id) = replaced_review_id {
                let replaced = next_chain
                    .records()
                    .iter()
                    .find(|record| record.review_id() == replaced_review_id)
                    .ok_or_else(|| {
                        invalid_candidate("review.replaced", "replaced review is missing")
                    })?;
                let replaced_source = replaced.proposal().binding().source_event_id();
                let Some(position) = parked
                    .iter()
                    .position(|snapshot| snapshot.source_event_id == replaced_source)
                else {
                    return Err(invalid_candidate(
                        "review.replaced",
                        "replaced review has no parked binding",
                    ));
                };
                parked.remove(position);
                let withdrawn = RuntimeEvent::review_withdrawn(
                    next_log_seq(*last_log_seq)?,
                    derived_event_id(
                        "review-withdrawn",
                        &[replaced.review_id(), &context.proposed_at_ms.to_string()],
                    ),
                    replaced,
                    context.proposed_at_ms,
                    parent_event_id.clone(),
                )
                .map_err(|_| {
                    invalid_candidate("runtime.review_withdrawn", "invalid review event")
                })?;
                *last_log_seq = withdrawn.log_seq;
                *parent_event_id = Some(withdrawn.event_id.clone());
                events.push(withdrawn);
            }

            let proposed_record = next_chain
                .records()
                .iter()
                .find(|record| record.review_id() == review_id)
                .ok_or_else(|| invalid_candidate("review.proposed", "new review is missing"))?;
            parked.push(binding.to_snapshot());
            let proposed = RuntimeEvent::review_proposed(
                next_log_seq(*last_log_seq)?,
                derived_event_id("review-proposed", &[proposed_record.review_id()]),
                proposed_record,
                parent_event_id.clone(),
            )
            .map_err(|_| {
                invalid_candidate("runtime.review_proposed", "invalid review proposal event")
            })?;
            *last_log_seq = proposed.log_seq;
            *parent_event_id = Some(proposed.event_id.clone());
            events.push(proposed);
            *review_chain = next_chain;
            Ok(None)
        }
        GateDisposition::Refuse => Ok(None),
        GateDisposition::Query
        | GateDisposition::Dispatch
        | GateDisposition::DispatchCompatibility => {
            let (next_book, outcome) = book
                .apply(ExecutionTransition::Request { binding })
                .map_err(|_| invalid_candidate("execution.request", "invalid execution request"))?;
            *book = next_book;
            let execution_id = execution_outcome_id(&outcome).to_owned();
            append_execution_event(events, last_log_seq, parent_event_id, book, &outcome)?;
            Ok(Some(execution_id))
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum ReviewResponseAction {
    Approve,
    Reject,
    Defer,
}

struct ParsedReviewResponse {
    action: ReviewResponseAction,
    review_id: String,
    intent_hash: String,
    manifest_hash: String,
}

fn parse_review_response(accepted: &AcceptedIngress) -> Result<ParsedReviewResponse, &'static str> {
    let action = match accepted.item().action() {
        "review.approve" => ReviewResponseAction::Approve,
        "review.reject" => ReviewResponseAction::Reject,
        "review.defer" => ReviewResponseAction::Defer,
        _ => return Err("unsupported_review_action"),
    };
    let object = accepted
        .item()
        .payload()
        .as_object()
        .filter(|object| object.len() == 3)
        .ok_or("invalid_review_payload")?;
    if !["review_id", "intent_hash", "manifest_hash"]
        .iter()
        .all(|key| object.contains_key(*key))
    {
        return Err("invalid_review_payload");
    }
    let string = |key| {
        object
            .get(key)
            .and_then(serde_json::Value::as_str)
            .map(str::to_owned)
            .ok_or("invalid_review_payload")
    };
    Ok(ParsedReviewResponse {
        action,
        review_id: string("review_id")?,
        intent_hash: string("intent_hash")?,
        manifest_hash: string("manifest_hash")?,
    })
}

#[allow(clippy::too_many_arguments)]
fn append_ignored_review_decision(
    events: &mut Vec<RuntimeEvent>,
    last_log_seq: &mut u64,
    parent_event_id: &mut Option<String>,
    chain: &PersistentReviewChain,
    candidate_review_id: Option<&str>,
    response_id: &str,
    observed_at_ms: u64,
    code: &str,
) -> Result<(), AuthorityStoreError> {
    let record = candidate_review_id
        .and_then(|review_id| {
            chain
                .records()
                .iter()
                .find(|record| record.review_id() == review_id)
        })
        .or_else(|| {
            chain.active_review_id().and_then(|active| {
                chain
                    .records()
                    .iter()
                    .find(|record| record.review_id() == active)
            })
        })
        .or_else(|| chain.records().last());
    let Some(record) = record else {
        // There is no authoritative subject to which an ignored decision can
        // bind. The isolated ingress cursor is still durably advanced.
        return Ok(());
    };
    let proposal = record.proposal();
    let binding = proposal.binding();
    let decision = BoundReviewDecisionV1::try_new(
        record.review_id(),
        binding.intent_hash(),
        binding.manifest_hash(),
        proposal.expected_reviewer().clone(),
        binding.scope().clone(),
        observed_at_ms,
    )
    .map_err(|_| invalid_candidate("review.ignored", "invalid ignored review binding"))?;
    let event = RuntimeEvent::review_decision_ignored(
        next_log_seq(*last_log_seq)?,
        derived_event_id("review-decision-ignored", &[response_id]),
        response_id,
        record,
        &decision,
        code,
        parent_event_id.clone(),
    )
    .map_err(|_| invalid_candidate("runtime.review_ignored", "invalid ignored review event"))?;
    *last_log_seq = event.log_seq;
    *parent_event_id = Some(event.event_id.clone());
    events.push(event);
    Ok(())
}

fn remove_parked_binding(
    parked: &mut Vec<GateBindingSnapshotV1>,
    source_event_id: &str,
) -> Result<(), AuthorityStoreError> {
    let Some(position) = parked
        .iter()
        .position(|binding| binding.source_event_id == source_event_id)
    else {
        return Err(invalid_candidate(
            "review.parked_binding",
            "review subject has no parked binding",
        ));
    };
    parked.remove(position);
    Ok(())
}

fn terminal_execution_id(transition: &ExecutionTransition) -> Option<&str> {
    match transition {
        ExecutionTransition::ResultObserved { execution_id, .. }
        | ExecutionTransition::Failed { execution_id, .. }
        | ExecutionTransition::ReconcileRequired { execution_id, .. } => Some(execution_id),
        ExecutionTransition::Request { .. } | ExecutionTransition::DispatchStarted { .. } => None,
    }
}

fn compatibility_pi_delivery(binding: &GateBindingV1) -> bool {
    binding.effective_decision() == EffectiveDecision::CompatibilityDispatch
        && binding.executor_kind() == Some(ExecutorKind::PiAgent)
}

fn derive_parked_source_index(
    parked: &[GateBindingSnapshotV1],
) -> Result<BTreeMap<String, usize>, AuthorityStoreError> {
    let mut index = BTreeMap::new();
    for (position, snapshot) in parked.iter().enumerate() {
        let binding = GateBindingV1::try_from_snapshot(snapshot.clone()).map_err(|_| {
            invalid_candidate("parked_bindings", "parked binding snapshot is invalid")
        })?;
        if binding.effective_decision() != EffectiveDecision::Park
            || index
                .insert(binding.source_event_id().to_owned(), position)
                .is_some()
        {
            return Err(invalid_candidate(
                "parked_bindings",
                "parked bindings must be unique Park decisions",
            ));
        }
    }
    Ok(index)
}

fn derive_execution_indexes(
    snapshot: &ExecutionBookSnapshotV1,
) -> Result<(BTreeMap<String, usize>, BTreeMap<String, String>), AuthorityStoreError> {
    ExecutionBook::try_from_snapshot(snapshot.clone())
        .map_err(|_| invalid_candidate("execution_book", "execution book snapshot is invalid"))?;
    let mut execution_index = BTreeMap::new();
    let mut source_execution_index = BTreeMap::new();
    for (position, entry) in snapshot.ledger.iter().enumerate() {
        if execution_index
            .insert(entry.execution_id.clone(), position)
            .is_some()
            || source_execution_index
                .insert(entry.source_event_id.clone(), entry.execution_id.clone())
                .is_some()
        {
            return Err(invalid_candidate(
                "execution_book.ledger",
                "execution and source identities must be unique",
            ));
        }
    }
    Ok((execution_index, source_execution_index))
}

fn validate_policy_fields(
    activation: Option<&PolicyActivation>,
    watermark: Option<GateProfile>,
    parked: &[GateBindingSnapshotV1],
    execution_book: &ExecutionBookSnapshotV1,
) -> Result<(), AuthorityStoreError> {
    if activation.is_none() != watermark.is_none() {
        return Err(invalid_candidate(
            "policy_activation",
            "policy activation and watermark must be present together",
        ));
    }
    if let Some(activation) = activation {
        validate_policy_activation(activation)?;
        let watermark = watermark.expect("presence checked");
        if profile_rank(watermark) < profile_rank(activation.profile) {
            return Err(invalid_candidate(
                "profile_watermark",
                "watermark cannot be below the active profile",
            ));
        }
        if watermark == GateProfile::Enforce && activation.profile != GateProfile::Enforce {
            return Err(invalid_candidate(
                "policy_activation",
                "an enforce watermark requires an enforce active profile",
            ));
        }
        for snapshot in parked {
            let binding = GateBindingV1::try_from_snapshot(snapshot.clone()).map_err(|_| {
                invalid_candidate("parked_bindings", "parked binding snapshot is invalid")
            })?;
            if binding.profile() != activation.profile
                || binding.manifest_hash() != activation.manifest_hash
            {
                return Err(invalid_candidate(
                    "parked_bindings",
                    "parked binding does not match active policy",
                ));
            }
        }
    } else if !parked.is_empty() || !execution_book.ledger.is_empty() {
        return Err(invalid_candidate(
            "policy_activation",
            "gate state requires an active policy",
        ));
    }
    Ok(())
}

fn canonical_json_bytes<T: Serialize>(value: &T) -> Result<Vec<u8>, AuthorityStoreError> {
    let value = serde_json::to_value(value).map_err(|error| {
        AuthorityStoreError::new(
            AuthorityStoreErrorCode::InvalidCandidate,
            Some("canonical_json"),
            error.to_string(),
        )
    })?;
    Ok(canonical_json(&value).into_bytes())
}

fn hash_serialized<T: Serialize>(value: &T) -> Result<String, AuthorityStoreError> {
    Ok(blake3::hash(&canonical_json_bytes(value)?)
        .to_hex()
        .to_string())
}

fn snapshot_checksum(snapshot: &AuthoritySnapshotV2) -> Result<String, AuthorityStoreError> {
    let mut value = serde_json::to_value(snapshot).map_err(|error| {
        AuthorityStoreError::new(
            AuthorityStoreErrorCode::InvalidCandidate,
            Some("snapshot"),
            error.to_string(),
        )
    })?;
    value
        .as_object_mut()
        .expect("authority snapshot must be a JSON object")
        .remove("checksum");
    Ok(blake3::hash(canonical_json(&value).as_bytes())
        .to_hex()
        .to_string())
}

fn decode_canonical<T: DeserializeOwned + Serialize>(
    payload: &[u8],
    code: AuthorityStoreErrorCode,
    field: &'static str,
) -> Result<T, AuthorityStoreError> {
    let decoded = serde_json::from_slice(payload).map_err(|_| {
        AuthorityStoreError::new(
            code,
            Some(field),
            "persisted authority payload does not match its schema",
        )
    })?;
    if canonical_json_bytes(&decoded)? != payload {
        return Err(AuthorityStoreError::new(
            code,
            Some(field),
            "JSON is not in canonical form",
        ));
    }
    Ok(decoded)
}

fn validate_persisted_versions(
    payload: &[u8],
    corrupt_code: AuthorityStoreErrorCode,
    payload_field: &'static str,
    schema_field: &'static str,
    reducer_field: &'static str,
) -> Result<(), AuthorityStoreError> {
    let value: serde_json::Value = serde_json::from_slice(payload).map_err(|_| {
        AuthorityStoreError::new(
            corrupt_code,
            Some(payload_field),
            "persisted authority envelope is not valid JSON",
        )
    })?;
    let schema_version = value
        .get("schema_version")
        .and_then(serde_json::Value::as_u64)
        .ok_or_else(|| {
            AuthorityStoreError::new(
                corrupt_code,
                Some(schema_field),
                "persisted authority schema version is missing or invalid",
            )
        })?;
    if schema_version != u64::from(AUTHORITY_SCHEMA_VERSION) {
        return Err(AuthorityStoreError::new(
            AuthorityStoreErrorCode::UnsupportedVersion,
            Some(schema_field),
            "unsupported authority schema version",
        ));
    }
    let reducer_version = value
        .get("reducer_version")
        .and_then(serde_json::Value::as_u64)
        .ok_or_else(|| {
            AuthorityStoreError::new(
                corrupt_code,
                Some(reducer_field),
                "persisted runtime reducer version is missing or invalid",
            )
        })?;
    if reducer_version != u64::from(RUNTIME_REDUCER_VERSION) {
        return Err(AuthorityStoreError::new(
            AuthorityStoreErrorCode::UnsupportedVersion,
            Some(reducer_field),
            "unsupported runtime reducer version",
        ));
    }
    Ok(())
}

fn parse_and_repair_wal(wal: &mut File) -> Result<Vec<ParsedFrame>, AuthorityStoreError> {
    wal.seek(SeekFrom::Start(0))
        .map_err(|error| AuthorityStoreError::io("authority.wal.seek", error))?;
    let mut bytes = Vec::new();
    wal.read_to_end(&mut bytes)
        .map_err(|error| AuthorityStoreError::io("authority.wal.read", error))?;
    let mut frames = Vec::new();
    let mut cursor = 0usize;
    let mut truncate_to = None;

    while cursor < bytes.len() {
        let remaining = &bytes[cursor..];
        if remaining.len() < WAL_MAGIC.len() {
            if WAL_MAGIC.starts_with(remaining) {
                truncate_to = Some(cursor as u64);
                break;
            }
            return Err(corrupt_wal("frame.magic", "invalid partial WAL magic"));
        }
        if &remaining[..WAL_MAGIC.len()] != WAL_MAGIC {
            return Err(corrupt_wal("frame.magic", "invalid WAL magic"));
        }
        if remaining.len() < WAL_MAGIC.len() + 8 {
            truncate_to = Some(cursor as u64);
            break;
        }
        let payload_len = u64::from_le_bytes(
            remaining[WAL_MAGIC.len()..WAL_MAGIC.len() + 8]
                .try_into()
                .expect("fixed length"),
        );
        let payload_len = usize::try_from(payload_len)
            .ok()
            .filter(|length| *length <= MAX_WAL_PAYLOAD_BYTES)
            .ok_or_else(|| corrupt_wal("frame.payload_len", "invalid WAL payload length"))?;
        let frame_len = WAL_FIXED_BYTES
            .checked_add(payload_len)
            .ok_or_else(|| corrupt_wal("frame.payload_len", "WAL frame length overflow"))?;
        if remaining.len() < frame_len {
            if contains_complete_frame_with_mismatched_length(remaining) {
                return Err(corrupt_wal(
                    "frame.payload_len",
                    "declared payload length hides a complete committed frame",
                ));
            }
            truncate_to = Some(cursor as u64);
            break;
        }
        let payload_start = WAL_MAGIC.len() + 8;
        let payload_end = payload_start + payload_len;
        let checksum_end = payload_end + 32;
        if &remaining[checksum_end..frame_len] != WAL_COMMIT_MARKER {
            return Err(corrupt_wal(
                "frame.commit_marker",
                "invalid complete commit marker",
            ));
        }
        let payload = &remaining[payload_start..payload_end];
        let expected = blake3::hash(payload);
        if remaining[payload_end..checksum_end] != expected.as_bytes()[..] {
            return Err(corrupt_wal(
                "frame.checksum",
                "WAL payload checksum mismatch",
            ));
        }
        validate_persisted_versions(
            payload,
            AuthorityStoreErrorCode::CorruptWal,
            "frame.payload",
            "commit.schema_version",
            "commit.reducer_version",
        )?;
        let commit: AuthorityCommitV2 = decode_canonical(
            payload,
            AuthorityStoreErrorCode::CorruptWal,
            "frame.payload",
        )?;
        cursor += frame_len;
        frames.push(ParsedFrame {
            commit,
            commit_hash: expected.to_hex().to_string(),
            end_offset: cursor as u64,
        });
    }

    if let Some(offset) = truncate_to {
        wal.set_len(offset)
            .map_err(|error| AuthorityStoreError::io("authority.wal.truncate", error))?;
        wal.sync_all()
            .map_err(|error| AuthorityStoreError::io("authority.wal.truncate_sync", error))?;
    }
    if frames.is_empty() {
        return Err(corrupt_wal(
            "genesis",
            "WAL does not contain a genesis frame",
        ));
    }
    Ok(frames)
}

fn contains_complete_frame_with_mismatched_length(remaining: &[u8]) -> bool {
    let payload_start = WAL_MAGIC.len() + 8;
    let minimum_marker_start = payload_start + 32;
    if remaining.len() < minimum_marker_start + WAL_COMMIT_MARKER.len() {
        return false;
    }

    remaining[minimum_marker_start..]
        .windows(WAL_COMMIT_MARKER.len())
        .enumerate()
        .any(|(relative_marker_start, marker)| {
            if marker != WAL_COMMIT_MARKER {
                return false;
            }
            let marker_start = minimum_marker_start + relative_marker_start;
            let checksum_start = marker_start - 32;
            let payload = &remaining[payload_start..checksum_start];
            let checksum = &remaining[checksum_start..marker_start];
            checksum == blake3::hash(payload).as_bytes()
                && validate_persisted_versions(
                    payload,
                    AuthorityStoreErrorCode::CorruptWal,
                    "frame.payload",
                    "commit.schema_version",
                    "commit.reducer_version",
                )
                .is_ok()
                && decode_canonical::<AuthorityCommitV2>(
                    payload,
                    AuthorityStoreErrorCode::CorruptWal,
                    "frame.payload",
                )
                .is_ok()
        })
}

fn validate_frame_chain(frames: &[ParsedFrame]) -> Result<(), AuthorityStoreError> {
    let genesis = &frames[0];
    validate_commit_header(&genesis.commit)?;
    ExecutionBook::try_from_snapshot(genesis.commit.execution_book_after.clone())
        .map_err(|_| corrupt_wal("commit.execution_book_after", "invalid execution book"))?;
    validate_exact_genesis(&genesis.commit)?;
    let store_id = genesis.commit.store_id.as_str();
    let mut validated_projection = RuntimeProjection::default();
    let mut pi_validation_state = AuthorityState::empty(store_id.to_owned());
    let mut previous_hash = genesis.commit_hash.clone();
    let mut previous_state_hash = genesis.commit.state_hash_after.clone();
    let mut previous_ingress = genesis.commit.ingress_state_after.clone();
    let mut previous_acks = genesis.commit.durable_ack_cursors_after.clone();
    let mut previous_review_ingress = genesis.commit.review_ingress_state_after.clone();
    let mut previous_review_acks = genesis.commit.review_ack_cursors_after.clone();
    let mut previous_review_chain = genesis.commit.review_chain_after.clone();
    let mut previous_policy_activation = genesis.commit.policy_activation_after.clone();
    let mut previous_profile_watermark = genesis.commit.profile_watermark_after;
    let mut previous_parked_bindings = genesis.commit.parked_bindings_after.clone();
    let mut previous_execution_book = genesis.commit.execution_book_after.clone();
    let mut previous_projection = genesis.commit.projection_after.clone();

    for (index, frame) in frames.iter().enumerate() {
        validate_commit_header(&frame.commit)?;
        let expected_generation = u64::try_from(index)
            .map_err(|_| corrupt_wal("commit.generation", "WAL generation overflow"))?;
        if frame.commit.store_id != store_id || frame.commit.generation != expected_generation {
            return Err(corrupt_wal("commit.chain", "WAL commit chain mismatch"));
        }
        if index > 0
            && (frame.commit.previous_commit_hash != previous_hash
                || frame.commit.state_hash_before != previous_state_hash)
        {
            return Err(corrupt_wal("commit.chain", "WAL commit chain mismatch"));
        }
        if !valid_persisted_hash(&frame.commit.previous_commit_hash)
            || !valid_persisted_hash(&frame.commit.state_hash_before)
            || !valid_persisted_hash(&frame.commit.state_hash_after)
        {
            return Err(corrupt_wal(
                "commit.hash",
                "WAL commit contains an invalid hash",
            ));
        }
        IngressState::try_from_snapshot(frame.commit.ingress_state_after.clone())
            .map_err(|_| corrupt_wal("commit.ingress_state_after", "invalid ingress snapshot"))?;
        if ack_cursors_from_ingress(&frame.commit.ingress_state_after)
            != frame.commit.durable_ack_cursors_after
        {
            return Err(corrupt_wal(
                "commit.ack_cursors",
                "ack cursor projection mismatch",
            ));
        }
        IngressState::try_from_snapshot(frame.commit.review_ingress_state_after.clone()).map_err(
            |_| {
                corrupt_wal(
                    "commit.review_ingress_state_after",
                    "invalid review ingress",
                )
            },
        )?;
        if ack_cursors_from_ingress(&frame.commit.review_ingress_state_after)
            != frame.commit.review_ack_cursors_after
        {
            return Err(corrupt_wal(
                "commit.review_ack_cursors",
                "review ack cursor projection mismatch",
            ));
        }
        PersistentReviewChain::try_from_snapshot(frame.commit.review_chain_after.clone())
            .map_err(|_| corrupt_wal("commit.review_chain_after", "invalid review chain"))?;
        ExecutionBook::try_from_snapshot(frame.commit.execution_book_after.clone())
            .map_err(|_| corrupt_wal("commit.execution_book_after", "invalid execution book"))?;
        validate_policy_fields(
            frame.commit.policy_activation_after.as_ref(),
            frame.commit.profile_watermark_after,
            &frame.commit.parked_bindings_after,
            &frame.commit.execution_book_after,
        )
        .map_err(|_| corrupt_wal("commit.policy", "invalid policy state"))?;
        let parked_index = derive_parked_source_index(&frame.commit.parked_bindings_after)
            .map_err(|_| corrupt_wal("commit.parked_bindings", "invalid parked bindings"))?;
        let (execution_index, source_execution_index) =
            derive_execution_indexes(&frame.commit.execution_book_after)
                .map_err(|_| corrupt_wal("commit.execution_book_after", "invalid indexes"))?;
        if parked_index != frame.commit.parked_source_index_after
            || execution_index != frame.commit.execution_index_after
            || source_execution_index != frame.commit.source_execution_index_after
            || parked_index
                .keys()
                .any(|source| source_execution_index.contains_key(source))
        {
            return Err(corrupt_wal(
                "commit.indexes",
                "derived authority indexes mismatch",
            ));
        }
        if index > 0 {
            if let Some(previous_watermark) = previous_profile_watermark
                && frame
                    .commit
                    .profile_watermark_after
                    .is_none_or(|next| profile_rank(next) < profile_rank(previous_watermark))
            {
                return Err(corrupt_wal(
                    "commit.profile_watermark_after",
                    "profile watermark regressed",
                ));
            }
            if previous_profile_watermark == Some(GateProfile::Enforce)
                && frame
                    .commit
                    .policy_activation_after
                    .as_ref()
                    .is_none_or(|activation| activation.profile != GateProfile::Enforce)
            {
                return Err(corrupt_wal(
                    "commit.policy_activation_after",
                    "active profile is invalid after enforce watermark",
                ));
            }
        }

        validated_projection = validated_projection
            .apply(&frame.commit.appended_events)
            .map_err(|_| corrupt_wal("commit.runtime_events", "runtime event reduction failed"))?;
        if validated_projection.to_snapshot() != frame.commit.projection_after
            || validated_projection.head_log_seq() != frame.commit.head_log_seq
        {
            return Err(corrupt_wal(
                "commit.projection",
                "runtime projection mismatch",
            ));
        }
        for event in &frame.commit.appended_events {
            pi_validation_state.runtime_events.push(event.clone());
            pi_validation_state
                .event_index
                .insert(event.event_id.clone(), event.log_seq);
        }
        pi_validation_state.generation = frame.commit.generation;
        pi_validation_state.ingress_state = frame.commit.ingress_state_after.clone();
        pi_validation_state.ack_cursors = frame.commit.durable_ack_cursors_after.clone();
        pi_validation_state.policy_activation = frame.commit.policy_activation_after.clone();
        pi_validation_state.review_ingress_state = frame.commit.review_ingress_state_after.clone();
        pi_validation_state.review_ack_cursors = frame.commit.review_ack_cursors_after.clone();
        pi_validation_state.review_chain = frame.commit.review_chain_after.clone();
        pi_validation_state.profile_watermark = frame.commit.profile_watermark_after;
        pi_validation_state.parked_bindings = frame.commit.parked_bindings_after.clone();
        pi_validation_state.parked_source_index = parked_index;
        apply_pi_outbox_removals(&mut pi_validation_state, &frame.commit.pi_outbox_ops)?;
        pi_validation_state.execution_book = frame.commit.execution_book_after.clone();
        pi_validation_state.execution_index = execution_index;
        pi_validation_state.source_execution_index = source_execution_index;
        pi_validation_state.projection = frame.commit.projection_after.clone();
        apply_pi_outbox_enqueues(&mut pi_validation_state, &frame.commit.pi_outbox_ops)?;
        if hash_serialized(&pi_validation_state)? != frame.commit.state_hash_after {
            return Err(corrupt_wal(
                "commit.state_hash_after",
                "WAL frame state hash does not match semantic replay",
            ));
        }
        validate_authority_state(&pi_validation_state)
            .map_err(|_| corrupt_wal("commit.state", "WAL frame authority state is invalid"))?;

        if index > 0
            && frame.commit.ingress_state_after == previous_ingress
            && frame.commit.appended_events.is_empty()
            && frame.commit.durable_ack_cursors_after == previous_acks
            && frame.commit.review_ingress_state_after == previous_review_ingress
            && frame.commit.review_ack_cursors_after == previous_review_acks
            && frame.commit.review_chain_after == previous_review_chain
            && frame.commit.pi_outbox_ops.is_empty()
            && frame.commit.policy_activation_after == previous_policy_activation
            && frame.commit.profile_watermark_after == previous_profile_watermark
            && frame.commit.parked_bindings_after == previous_parked_bindings
            && frame.commit.execution_book_after == previous_execution_book
            && frame.commit.projection_after == previous_projection
        {
            return Err(corrupt_wal("commit", "semantic no-op commit"));
        }
        previous_hash = frame.commit_hash.clone();
        previous_state_hash = frame.commit.state_hash_after.clone();
        previous_ingress = frame.commit.ingress_state_after.clone();
        previous_acks = frame.commit.durable_ack_cursors_after.clone();
        previous_review_ingress = frame.commit.review_ingress_state_after.clone();
        previous_review_acks = frame.commit.review_ack_cursors_after.clone();
        previous_review_chain = frame.commit.review_chain_after.clone();
        previous_policy_activation = frame.commit.policy_activation_after.clone();
        previous_profile_watermark = frame.commit.profile_watermark_after;
        previous_parked_bindings = frame.commit.parked_bindings_after.clone();
        previous_execution_book = frame.commit.execution_book_after.clone();
        previous_projection = frame.commit.projection_after.clone();
    }
    Ok(())
}

fn recover_authority_state(
    directory: &Path,
    frames: &[ParsedFrame],
) -> Result<RecoveryResult, AuthorityStoreError> {
    let snapshot = load_validated_snapshot(directory, frames)?;
    let (mut state, mut projection, start_index) = if let Some(snapshot) = snapshot {
        (
            snapshot.state,
            snapshot.projection,
            snapshot.frame_index + 1,
        )
    } else {
        (
            AuthorityState::empty(frames[0].commit.store_id.clone()),
            RuntimeProjection::default(),
            0,
        )
    };
    let mut semantic_replay_generations = Vec::new();

    for (index, frame) in frames.iter().enumerate().skip(start_index) {
        let previous = (index > 0).then_some(&state);
        if index > 0 && frame.commit.state_hash_before != hash_serialized(&state)? {
            return Err(corrupt_wal(
                "commit.state_hash_before",
                "commit does not bind to recovered authority state",
            ));
        }
        (state, projection) = apply_commit(previous, &state, &projection, &frame.commit)?;
        semantic_replay_generations.push(frame.commit.generation);
    }

    let last = frames.last().expect("validated WAL is nonempty");
    Ok(RecoveryResult {
        state,
        head_commit_hash: last.commit_hash.clone(),
        wal_offset: last.end_offset,
        semantic_replay_generations,
    })
}

fn valid_persisted_hash(value: &str) -> bool {
    value.len() == 64
        && value
            .bytes()
            .all(|byte| byte.is_ascii_digit() || matches!(byte, b'a'..=b'f'))
}

fn validate_exact_genesis(commit: &AuthorityCommitV2) -> Result<(), AuthorityStoreError> {
    let expected = AuthorityState::empty(commit.store_id.clone());
    if commit.generation != 0
        || commit.previous_commit_hash != GENESIS_PREVIOUS_HASH
        || commit.state_hash_before != GENESIS_PREVIOUS_HASH
        || commit.state_hash_after != hash_serialized(&expected)?
        || commit.ingress_state_after != expected.ingress_state
        || !commit.appended_events.is_empty()
        || !commit.durable_ack_cursors_after.is_empty()
        || commit.review_ingress_state_after != expected.review_ingress_state
        || !commit.review_ack_cursors_after.is_empty()
        || commit.review_chain_after != expected.review_chain
        || !commit.pi_outbox_ops.is_empty()
        || commit.policy_activation_after.is_some()
        || commit.profile_watermark_after.is_some()
        || !commit.parked_bindings_after.is_empty()
        || !commit.parked_source_index_after.is_empty()
        || commit.execution_book_after != expected.execution_book
        || !commit.execution_index_after.is_empty()
        || !commit.source_execution_index_after.is_empty()
        || commit.head_log_seq != 0
        || commit.projection_after != expected.projection
    {
        return Err(corrupt_wal(
            "genesis",
            "genesis must encode the exact empty authority state",
        ));
    }
    Ok(())
}

fn validate_commit_header(commit: &AuthorityCommitV2) -> Result<(), AuthorityStoreError> {
    if commit.schema_version != AUTHORITY_SCHEMA_VERSION {
        return Err(AuthorityStoreError::new(
            AuthorityStoreErrorCode::UnsupportedVersion,
            Some("commit.schema_version"),
            "unsupported authority schema version",
        ));
    }
    if commit.reducer_version != RUNTIME_REDUCER_VERSION {
        return Err(AuthorityStoreError::new(
            AuthorityStoreErrorCode::UnsupportedVersion,
            Some("commit.reducer_version"),
            "unsupported runtime reducer version",
        ));
    }
    if Uuid::parse_str(&commit.store_id).is_err() || Uuid::parse_str(&commit.writer_epoch).is_err()
    {
        return Err(corrupt_wal(
            "commit.identity",
            "invalid store or writer UUID",
        ));
    }
    Ok(())
}

fn apply_commit(
    previous: Option<&AuthorityState>,
    base: &AuthorityState,
    base_projection: &RuntimeProjection,
    commit: &AuthorityCommitV2,
) -> Result<(AuthorityState, RuntimeProjection), AuthorityStoreError> {
    let mut next = base.clone();
    next.store_id = commit.store_id.clone();
    next.generation = commit.generation;
    IngressState::try_from_snapshot(commit.ingress_state_after.clone())
        .map_err(|_| corrupt_wal("commit.ingress_state_after", "invalid ingress snapshot"))?;
    next.ingress_state = commit.ingress_state_after.clone();
    let derived_ack = ack_cursors_from_ingress(&next.ingress_state);
    if derived_ack != commit.durable_ack_cursors_after {
        return Err(corrupt_wal(
            "commit.ack_cursors",
            "ack cursor projection mismatch",
        ));
    }
    next.ack_cursors = commit.durable_ack_cursors_after.clone();
    IngressState::try_from_snapshot(commit.review_ingress_state_after.clone()).map_err(|_| {
        corrupt_wal(
            "commit.review_ingress_state_after",
            "invalid review ingress",
        )
    })?;
    if ack_cursors_from_ingress(&commit.review_ingress_state_after)
        != commit.review_ack_cursors_after
    {
        return Err(corrupt_wal(
            "commit.review_ack_cursors",
            "review ack cursor projection mismatch",
        ));
    }
    PersistentReviewChain::try_from_snapshot(commit.review_chain_after.clone())
        .map_err(|_| corrupt_wal("commit.review_chain_after", "invalid review chain"))?;
    next.review_ingress_state = commit.review_ingress_state_after.clone();
    next.review_ack_cursors = commit.review_ack_cursors_after.clone();
    next.review_chain = commit.review_chain_after.clone();

    for event in &commit.appended_events {
        if next.event_index.contains_key(&event.event_id) {
            return Err(corrupt_wal("commit.event_id", "duplicate runtime event ID"));
        }
        next.runtime_events.push(event.clone());
        next.event_index
            .insert(event.event_id.clone(), event.log_seq);
    }
    let projection = base_projection
        .apply(&commit.appended_events)
        .map_err(|_| corrupt_wal("commit.runtime_events", "runtime event reduction failed"))?;
    if projection.to_snapshot() != commit.projection_after
        || projection.head_log_seq() != commit.head_log_seq
    {
        return Err(corrupt_wal(
            "commit.projection",
            "runtime projection mismatch",
        ));
    }
    next.projection = projection.to_snapshot();

    ExecutionBook::try_from_snapshot(commit.execution_book_after.clone())
        .map_err(|_| corrupt_wal("commit.execution_book_after", "invalid execution book"))?;
    validate_policy_fields(
        commit.policy_activation_after.as_ref(),
        commit.profile_watermark_after,
        &commit.parked_bindings_after,
        &commit.execution_book_after,
    )
    .map_err(|_| corrupt_wal("commit.policy", "invalid policy state"))?;
    let parked_source_index = derive_parked_source_index(&commit.parked_bindings_after)
        .map_err(|_| corrupt_wal("commit.parked_bindings", "invalid parked bindings"))?;
    let (execution_index, source_execution_index) =
        derive_execution_indexes(&commit.execution_book_after)
            .map_err(|_| corrupt_wal("commit.execution_book_after", "invalid indexes"))?;
    if parked_source_index != commit.parked_source_index_after
        || execution_index != commit.execution_index_after
        || source_execution_index != commit.source_execution_index_after
        || parked_source_index
            .keys()
            .any(|source| source_execution_index.contains_key(source))
    {
        return Err(corrupt_wal(
            "commit.indexes",
            "derived authority indexes mismatch",
        ));
    }
    if previous.is_some() {
        if let Some(previous_watermark) = base.profile_watermark
            && commit
                .profile_watermark_after
                .is_none_or(|next| profile_rank(next) < profile_rank(previous_watermark))
        {
            return Err(corrupt_wal(
                "commit.profile_watermark_after",
                "profile watermark regressed",
            ));
        }
        if base.profile_watermark == Some(GateProfile::Enforce)
            && commit
                .policy_activation_after
                .as_ref()
                .is_none_or(|activation| activation.profile != GateProfile::Enforce)
        {
            return Err(corrupt_wal(
                "commit.policy_activation_after",
                "active profile is invalid after enforce watermark",
            ));
        }
    }
    next.policy_activation = commit.policy_activation_after.clone();
    next.profile_watermark = commit.profile_watermark_after;
    next.parked_bindings = commit.parked_bindings_after.clone();
    next.parked_source_index = parked_source_index;
    apply_pi_outbox_removals(&mut next, &commit.pi_outbox_ops)?;
    next.execution_book = commit.execution_book_after.clone();
    next.execution_index = execution_index;
    next.source_execution_index = source_execution_index;
    apply_pi_outbox_enqueues(&mut next, &commit.pi_outbox_ops)?;
    if hash_serialized(&next)? != commit.state_hash_after {
        return Err(corrupt_wal(
            "commit.state_hash_after",
            "authority state hash mismatch",
        ));
    }
    validate_authority_state(&next).map_err(|_| {
        corrupt_wal(
            "commit.state",
            "reconstructed authority state is inconsistent",
        )
    })?;
    if let Some(previous) = previous {
        let mut semantic_next = next.clone();
        semantic_next.generation = previous.generation;
        if semantic_next == *previous {
            return Err(corrupt_wal("commit", "semantic no-op commit"));
        }
    }
    Ok((next, projection))
}

fn apply_pi_outbox_removals(
    state: &mut AuthorityState,
    operations: &[PiOutboxOp],
) -> Result<(), AuthorityStoreError> {
    for operation in operations {
        match operation {
            PiOutboxOp::Remove { delivery_id } => {
                let Some(head) = state.pi_outbox.first() else {
                    return Err(corrupt_wal(
                        "commit.pi_outbox",
                        "missing Pi outbox delivery",
                    ));
                };
                if head.delivery_id != *delivery_id {
                    return Err(corrupt_wal(
                        "commit.pi_outbox",
                        "Pi outbox removal is not FIFO",
                    ));
                }
                validate_pi_outbox_entry(state, head)?;
                state.pi_outbox.remove(0);
            }
            PiOutboxOp::Enqueue(_) => {}
        }
    }
    Ok(())
}

fn apply_pi_outbox_enqueues(
    state: &mut AuthorityState,
    operations: &[PiOutboxOp],
) -> Result<(), AuthorityStoreError> {
    for operation in operations {
        match operation {
            PiOutboxOp::Enqueue(entry) => {
                if state
                    .pi_outbox
                    .iter()
                    .any(|existing| existing.delivery_id == entry.delivery_id)
                {
                    return Err(corrupt_wal("commit.pi_outbox", "invalid Pi outbox enqueue"));
                }
                validate_pi_outbox_entry(state, entry)?;
                state.pi_outbox.push(entry.clone());
            }
            PiOutboxOp::Remove { .. } => {}
        }
    }
    Ok(())
}

fn validate_pi_outbox_entry(
    state: &AuthorityState,
    entry: &PiOutboxEntry,
) -> Result<(), AuthorityStoreError> {
    if entry.delivery_id != entry.event_id || state.event_index.get(&entry.event_id).is_none() {
        return Err(corrupt_wal(
            "commit.pi_outbox",
            "Pi outbox delivery is not bound to a runtime event",
        ));
    }
    let Some(event) = state
        .runtime_events
        .iter()
        .find(|event| event.event_id == entry.event_id)
    else {
        return Err(corrupt_wal(
            "commit.pi_outbox",
            "Pi outbox runtime event is missing",
        ));
    };
    let RuntimeEventBodyV2::InteractionProposed(proposed) = &event.body else {
        return Err(corrupt_wal(
            "commit.pi_outbox",
            "Pi outbox may reference only interaction.proposed",
        ));
    };
    match (&entry.execution_id, &entry.source_event_id) {
        (Some(execution_id), Some(source_event_id)) => {
            if state.source_execution_index.get(source_event_id) != Some(execution_id) {
                return Err(corrupt_wal(
                    "commit.pi_outbox.execution_id",
                    "Pi outbox execution/source binding is invalid",
                ));
            }
            let Some(outbox) = state
                .execution_book
                .outbox
                .iter()
                .find(|item| item.execution_id == *execution_id)
            else {
                return Err(corrupt_wal(
                    "commit.pi_outbox.execution_id",
                    "Pi outbox execution is not pending",
                ));
            };
            let binding =
                GateBindingV1::try_from_snapshot(outbox.binding.clone()).map_err(|_| {
                    corrupt_wal(
                        "commit.pi_outbox.execution_id",
                        "Pi outbox gate binding is invalid",
                    )
                })?;
            if binding.source_event_id() != source_event_id
                || binding.intent_hash() != proposed.intent_hash
                || !compatibility_pi_delivery(&binding)
            {
                return Err(corrupt_wal(
                    "commit.pi_outbox.execution_id",
                    "Pi delivery is not a compatibility execution",
                ));
            }
        }
        _ => {
            return Err(corrupt_wal(
                "commit.pi_outbox.execution_id",
                "Pi outbox execution and source bindings are required",
            ));
        }
    }
    let body: crate::ingress::InteractionProposed = serde_json::from_str(&entry.body)
        .map_err(|_| corrupt_wal("commit.pi_outbox.body", "invalid Pi outbox body"))?;
    let canonical_body = canonical_json(&serde_json::to_value(&body).map_err(|_| {
        corrupt_wal(
            "commit.pi_outbox.body",
            "Pi outbox body cannot be canonically encoded",
        )
    })?);
    if entry.body != canonical_body {
        return Err(corrupt_wal(
            "commit.pi_outbox.body",
            "Pi outbox body is not the exact canonical typed envelope",
        ));
    }
    if body.event_type != "interaction.proposed"
        || body.protocol != "cfp-lite/0.1"
        || body.event_id != entry.event_id
        || body.request_id != proposed.request_id
        || body.parent_event_id.is_some()
        || body.app_id != proposed.app_id
        || body.action != proposed.action
        || body.created_at != proposed.created_at
        || body.producer_id != proposed.producer_id
        || body.producer_sequence != proposed.producer_sequence
        || body.transport_principal_id != proposed.principal_id
        || body.intent_hash != proposed.intent_hash
    {
        return Err(corrupt_wal(
            "commit.pi_outbox.body",
            "Pi outbox body does not match the proposed runtime event",
        ));
    }
    let payload_hash = blake3::hash(canonical_json(&body.payload).as_bytes())
        .to_hex()
        .to_string();
    if payload_hash != proposed.payload_hash {
        return Err(corrupt_wal(
            "commit.pi_outbox.body.payload",
            "Pi outbox payload hash does not match the proposed runtime event",
        ));
    }
    let claimed_actor_hash = body.claimed_actor.as_ref().map(|actor| {
        blake3::hash(
            canonical_json(
                &serde_json::to_value(actor).expect("claimed actor serialization cannot fail"),
            )
            .as_bytes(),
        )
        .to_hex()
        .to_string()
    });
    if claimed_actor_hash != proposed.claimed_actor_hash {
        return Err(corrupt_wal(
            "commit.pi_outbox.body.claimed_actor",
            "Pi outbox actor hash does not match the proposed runtime event",
        ));
    }
    Ok(())
}

fn ack_cursors_from_ingress(
    snapshot: &IngressStateSnapshotV1,
) -> BTreeMap<String, BTreeMap<String, u64>> {
    snapshot
        .streams
        .iter()
        .map(|(principal, producers)| {
            (
                principal.clone(),
                producers
                    .iter()
                    .map(|(producer, stream)| (producer.clone(), stream.ack_cursor))
                    .collect(),
            )
        })
        .collect()
}

fn load_validated_snapshot(
    directory: &Path,
    frames: &[ParsedFrame],
) -> Result<Option<ValidatedSnapshot>, AuthorityStoreError> {
    let path = directory.join(AUTHORITY_SNAPSHOT_FILE);
    if !path.exists() {
        return Ok(None);
    }
    let bytes =
        fs::read(&path).map_err(|error| AuthorityStoreError::io("authority.snapshot", error))?;
    validate_persisted_versions(
        &bytes,
        AuthorityStoreErrorCode::CorruptSnapshot,
        "snapshot.json",
        "snapshot.schema_version",
        "snapshot.reducer_version",
    )?;
    let snapshot: AuthoritySnapshotV2 = decode_canonical(
        &bytes,
        AuthorityStoreErrorCode::CorruptSnapshot,
        "snapshot.json",
    )?;
    validate_snapshot(snapshot, frames).map(Some)
}

fn validate_snapshot(
    snapshot: AuthoritySnapshotV2,
    frames: &[ParsedFrame],
) -> Result<ValidatedSnapshot, AuthorityStoreError> {
    if snapshot.schema_version != AUTHORITY_SCHEMA_VERSION
        || snapshot.reducer_version != RUNTIME_REDUCER_VERSION
    {
        return Err(AuthorityStoreError::new(
            AuthorityStoreErrorCode::UnsupportedVersion,
            Some("snapshot.version"),
            "unsupported snapshot version",
        ));
    }
    let expected_checksum = snapshot_checksum(&snapshot)?;
    if snapshot.checksum != expected_checksum {
        return Err(corrupt_snapshot(
            "snapshot.checksum",
            "snapshot checksum mismatch",
        ));
    }
    let Some(frame_index) = frames
        .iter()
        .position(|frame| frame.end_offset == snapshot.wal_offset)
    else {
        return Err(corrupt_snapshot(
            "snapshot.wal_offset",
            "snapshot is not on a frame boundary",
        ));
    };
    let frame = &frames[frame_index];
    let store_id = &frames[0].commit.store_id;
    if snapshot.store_id != *store_id
        || snapshot.store_id != snapshot.state.store_id
        || snapshot.generation != frame.commit.generation
        || snapshot.generation != snapshot.state.generation
        || snapshot.head_log_seq != snapshot.state.head_log_seq()
        || snapshot.head_commit_hash != frame.commit_hash
        || snapshot.state.ingress_state != frame.commit.ingress_state_after
        || snapshot.state.ack_cursors != frame.commit.durable_ack_cursors_after
        || snapshot.state.review_ingress_state != frame.commit.review_ingress_state_after
        || snapshot.state.review_ack_cursors != frame.commit.review_ack_cursors_after
        || snapshot.state.review_chain != frame.commit.review_chain_after
        || snapshot.state.policy_activation != frame.commit.policy_activation_after
        || snapshot.state.profile_watermark != frame.commit.profile_watermark_after
        || snapshot.state.parked_bindings != frame.commit.parked_bindings_after
        || snapshot.state.parked_source_index != frame.commit.parked_source_index_after
        || snapshot.state.execution_book != frame.commit.execution_book_after
        || snapshot.state.execution_index != frame.commit.execution_index_after
        || snapshot.state.source_execution_index != frame.commit.source_execution_index_after
        || snapshot.state.projection != frame.commit.projection_after
        || hash_serialized(&snapshot.state)? != frame.commit.state_hash_after
    {
        return Err(corrupt_snapshot(
            "snapshot.head",
            "snapshot head does not bind to WAL",
        ));
    }
    let projection = validate_authority_state(&snapshot.state)
        .map_err(|_| corrupt_snapshot("snapshot.state", "invalid snapshot authority state"))?;

    let prefix = &frames[..=frame_index];
    let prefix_events = prefix
        .iter()
        .flat_map(|frame| frame.commit.appended_events.iter().cloned())
        .collect::<Vec<_>>();
    if snapshot.state.runtime_events != prefix_events {
        return Err(corrupt_snapshot(
            "snapshot.runtime_events",
            "snapshot history does not match its WAL prefix",
        ));
    }
    let mut pi_validation_state = AuthorityState::empty(store_id.clone());
    for frame in prefix {
        for event in &frame.commit.appended_events {
            pi_validation_state.runtime_events.push(event.clone());
            pi_validation_state
                .event_index
                .insert(event.event_id.clone(), event.log_seq);
        }
        pi_validation_state.policy_activation = frame.commit.policy_activation_after.clone();
        pi_validation_state.review_ingress_state = frame.commit.review_ingress_state_after.clone();
        pi_validation_state.review_ack_cursors = frame.commit.review_ack_cursors_after.clone();
        pi_validation_state.review_chain = frame.commit.review_chain_after.clone();
        pi_validation_state.profile_watermark = frame.commit.profile_watermark_after;
        pi_validation_state.parked_bindings = frame.commit.parked_bindings_after.clone();
        pi_validation_state.parked_source_index = frame.commit.parked_source_index_after.clone();
        apply_pi_outbox_removals(&mut pi_validation_state, &frame.commit.pi_outbox_ops).map_err(
            |_| corrupt_snapshot("snapshot.pi_outbox", "snapshot Pi outbox prefix is invalid"),
        )?;
        pi_validation_state.execution_book = frame.commit.execution_book_after.clone();
        pi_validation_state.execution_index = frame.commit.execution_index_after.clone();
        pi_validation_state.source_execution_index =
            frame.commit.source_execution_index_after.clone();
        apply_pi_outbox_enqueues(&mut pi_validation_state, &frame.commit.pi_outbox_ops).map_err(
            |_| corrupt_snapshot("snapshot.pi_outbox", "snapshot Pi outbox prefix is invalid"),
        )?;
    }
    if snapshot.state.pi_outbox != pi_validation_state.pi_outbox {
        return Err(corrupt_snapshot(
            "snapshot.pi_outbox",
            "snapshot Pi outbox does not match its WAL prefix",
        ));
    }

    Ok(ValidatedSnapshot {
        state: snapshot.state,
        projection,
        frame_index,
    })
}

fn validate_active_execution_authority_facts(
    state: &AuthorityState,
) -> Result<(), AuthorityStoreError> {
    for item in &state.execution_book.outbox {
        let binding = GateBindingV1::try_from_snapshot(item.binding.clone()).map_err(|_| {
            corrupt_snapshot(
                "snapshot.execution_facts",
                "active execution binding is invalid",
            )
        })?;
        let source_event_id = binding.source_event_id();
        let command = state
            .projection
            .commands
            .get(source_event_id)
            .ok_or_else(|| {
                corrupt_snapshot(
                    "snapshot.execution_facts",
                    "active execution command facts are missing",
                )
            })?;
        let gate = state.projection.gates.get(source_event_id).ok_or_else(|| {
            corrupt_snapshot(
                "snapshot.execution_facts",
                "active execution gate facts are missing",
            )
        })?;
        let ledger = state
            .execution_book
            .ledger
            .iter()
            .find(|entry| entry.execution_id == item.execution_id)
            .ok_or_else(|| {
                corrupt_snapshot(
                    "snapshot.execution_facts",
                    "active execution ledger facts are missing",
                )
            })?;
        let reviewed_gate = binding.effective_decision() == EffectiveDecision::ReviewedDispatch
            && gate.effective_decision == EffectiveDecision::Park
            && binding.review_authorization_id().is_some_and(|review_id| {
                state
                    .projection
                    .reviews
                    .get(review_id)
                    .is_some_and(|review| {
                        review.status == ReviewStatus::Approved
                            && review.source_event_id == source_event_id
                            && review.intent_hash == binding.intent_hash()
                            && review.execution_id.as_deref() == Some(item.execution_id.as_str())
                    })
            });

        if command.source_event_id != source_event_id
            || command.action != binding.intent().action()
            || command.payload_hash != binding.intent().payload_hash()
            || command.intent_hash != binding.intent_hash()
            || command.principal_id != binding.principal().id
            || command.scope_app_id != binding.scope().app_id
            || gate.source_event_id != source_event_id
            || gate.action != binding.intent().action()
            || gate.intent_hash != binding.intent_hash()
            || gate.principal_id != binding.principal().id
            || gate.scope_app_id != binding.scope().app_id
            || gate.manifest_hash != binding.manifest_hash()
            || gate.profile != binding.profile()
            || gate.permission != binding.permission()
            || gate.policy_decision != binding.policy_decision()
            || (gate.effective_decision != binding.effective_decision() && !reviewed_gate)
            || gate.enforced != binding.enforced()
            || gate.compatibility_override != binding.compatibility_override()
            || ledger.execution_id != item.execution_id
            || ledger.source_event_id != source_event_id
            || ledger.intent_hash != binding.intent_hash()
            || Some(ledger.executor_kind) != binding.executor_kind()
            || Some(ledger.retry_class) != binding.retry_class()
        {
            return Err(corrupt_snapshot(
                "snapshot.execution_facts",
                "active execution facts do not match authority events",
            ));
        }
    }
    Ok(())
}

fn validate_review_authority(
    state: &AuthorityState,
    chain: &PersistentReviewChain,
) -> Result<(), AuthorityStoreError> {
    if chain.records().len() != state.projection.reviews.len() {
        return Err(corrupt_snapshot(
            "snapshot.review_projection",
            "review chain and projection cardinality differ",
        ));
    }
    for record in chain.records() {
        let proposal = record.proposal();
        let binding = proposal.binding();
        let projected = state
            .projection
            .reviews
            .get(record.review_id())
            .ok_or_else(|| {
                corrupt_snapshot(
                    "snapshot.review_projection",
                    "review projection record is missing",
                )
            })?;
        if projected.source_event_id != binding.source_event_id()
            || projected.action != binding.intent().action()
            || projected.intent_hash != binding.intent_hash()
            || projected.principal_id != proposal.expected_reviewer().id
            || projected.scope_app_id != binding.scope().app_id
            || projected.manifest_hash != binding.manifest_hash()
            || projected.proposed_at_ms != proposal.proposed_at_ms()
            || projected.expires_at_ms != proposal.expires_at_ms()
            || projected.status != record.status()
        {
            return Err(corrupt_snapshot(
                "snapshot.review_projection",
                "review projection does not match persistent subject",
            ));
        }
    }

    match chain.active_review_id() {
        Some(active_review_id) => {
            let active = chain
                .records()
                .iter()
                .find(|record| record.review_id() == active_review_id)
                .ok_or_else(|| {
                    corrupt_snapshot("snapshot.review_chain", "active review is missing")
                })?;
            if !matches!(
                active.status(),
                ReviewStatus::Pending | ReviewStatus::Deferred
            ) || state.parked_bindings.as_slice()
                != [active.proposal().binding().to_snapshot()].as_slice()
            {
                return Err(corrupt_snapshot(
                    "snapshot.review_binding",
                    "active review must own the only parked binding",
                ));
            }
        }
        None if !state.parked_bindings.is_empty() => {
            return Err(corrupt_snapshot(
                "snapshot.review_binding",
                "terminal review state cannot retain a parked binding",
            ));
        }
        None => {}
    }
    Ok(())
}

fn validate_authority_state(
    state: &AuthorityState,
) -> Result<RuntimeProjection, AuthorityStoreError> {
    if Uuid::parse_str(&state.store_id).is_err() {
        return Err(corrupt_snapshot(
            "snapshot.store_id",
            "snapshot store ID is invalid",
        ));
    }
    IngressState::try_from_snapshot(state.ingress_state.clone())
        .map_err(|_| corrupt_snapshot("snapshot.ingress_state", "invalid ingress state"))?;
    if state.ack_cursors != ack_cursors_from_ingress(&state.ingress_state) {
        return Err(corrupt_snapshot(
            "snapshot.ack_cursors",
            "snapshot ack mismatch",
        ));
    }
    IngressState::try_from_snapshot(state.review_ingress_state.clone())
        .map_err(|_| corrupt_snapshot("snapshot.review_ingress_state", "invalid review ingress"))?;
    if state.review_ack_cursors != ack_cursors_from_ingress(&state.review_ingress_state) {
        return Err(corrupt_snapshot(
            "snapshot.review_ack_cursors",
            "snapshot review ack mismatch",
        ));
    }
    let review_chain = PersistentReviewChain::try_from_snapshot(state.review_chain.clone())
        .map_err(|_| corrupt_snapshot("snapshot.review_chain", "invalid review chain"))?;
    let projection = RuntimeProjection::rebuild(&state.runtime_events)
        .map_err(|_| corrupt_snapshot("snapshot.runtime_events", "snapshot events invalid"))?;
    if projection.to_snapshot() != state.projection
        || state.event_index
            != state
                .runtime_events
                .iter()
                .map(|event| (event.event_id.clone(), event.log_seq))
                .collect()
    {
        return Err(corrupt_snapshot(
            "snapshot.projection",
            "snapshot projection mismatch",
        ));
    }
    ExecutionBook::try_from_snapshot(state.execution_book.clone()).map_err(|_| {
        corrupt_snapshot(
            "snapshot.execution_book",
            "snapshot execution book is invalid",
        )
    })?;
    validate_active_execution_authority_facts(state)?;
    validate_policy_fields(
        state.policy_activation.as_ref(),
        state.profile_watermark,
        &state.parked_bindings,
        &state.execution_book,
    )
    .map_err(|_| corrupt_snapshot("snapshot.policy", "snapshot policy state is invalid"))?;
    let parked_source_index = derive_parked_source_index(&state.parked_bindings)
        .map_err(|_| corrupt_snapshot("snapshot.parked_bindings", "invalid parked bindings"))?;
    let (execution_index, source_execution_index) = derive_execution_indexes(&state.execution_book)
        .map_err(|_| corrupt_snapshot("snapshot.execution_book", "invalid indexes"))?;
    if state.parked_source_index != parked_source_index
        || state.execution_index != execution_index
        || state.source_execution_index != source_execution_index
        || parked_source_index
            .keys()
            .any(|source| source_execution_index.contains_key(source))
    {
        return Err(corrupt_snapshot(
            "snapshot.indexes",
            "snapshot derived indexes mismatch",
        ));
    }
    validate_review_authority(state, &review_chain)?;
    if state.execution_book.ledger.len() != state.projection.executions.len()
        || state.execution_book.ledger.iter().any(|entry| {
            state
                .projection
                .executions
                .get(&entry.execution_id)
                .is_none_or(|projected| {
                    projected.source_event_id != entry.source_event_id
                        || projected.intent_hash != entry.intent_hash
                        || projected.state != entry.state
                        || projected.retry_class != entry.retry_class
                        || projected.result_ref != entry.result_ref
                        || projected.code != entry.code
                })
        })
    {
        return Err(corrupt_snapshot(
            "snapshot.execution_projection",
            "execution book does not match runtime projection",
        ));
    }
    let mut delivery_ids = std::collections::BTreeSet::new();
    for entry in &state.pi_outbox {
        if !delivery_ids.insert(entry.delivery_id.as_str()) {
            return Err(corrupt_snapshot(
                "snapshot.pi_outbox",
                "snapshot Pi outbox binding is invalid",
            ));
        }
        validate_pi_outbox_entry(state, entry).map_err(|_| {
            corrupt_snapshot(
                "snapshot.pi_outbox.body",
                "snapshot Pi body binding is invalid",
            )
        })?;
    }
    Ok(projection)
}

fn sync_directory(directory: &Path) -> Result<(), AuthorityStoreError> {
    File::open(directory)
        .and_then(|file| file.sync_all())
        .map_err(|error| AuthorityStoreError::io("directory.sync", error))
}

fn corrupt_wal(field: &'static str, message: &'static str) -> AuthorityStoreError {
    AuthorityStoreError::new(AuthorityStoreErrorCode::CorruptWal, Some(field), message)
}

fn corrupt_snapshot(field: &'static str, message: &'static str) -> AuthorityStoreError {
    AuthorityStoreError::new(
        AuthorityStoreErrorCode::CorruptSnapshot,
        Some(field),
        message,
    )
}

#[cfg(test)]
mod tests {
    use std::cell::Cell;
    use std::fs::{self, OpenOptions};
    use std::io::Write;
    use std::sync::Arc;

    use super::*;
    use shared::cfp_lite::{
        ClaimedActor, ExecutionIntent, ExecutionState, GateProfile, IngressState,
        IngressTerminalFact, PermissionLevel, PolicyDecision, Principal, RawIngressItem,
        RetryClass, Scope, plan_ingress,
    };

    use crate::capability::{BUILTIN_MANIFEST_JSON, CapabilityRuntime};

    fn raw_item(sequence: u64) -> RawIngressItem {
        RawIngressItem {
            protocol: "cfp-lite/0.1".into(),
            producer_id: "makepad-host:authority-test".into(),
            producer_sequence: sequence,
            ingress_id: format!("event-{sequence}"),
            request_id: format!("request-{sequence}"),
            app_id: "app:authority-test".into(),
            claimed_actor: Some(ClaimedActor {
                kind: "agent".into(),
                id: "untrusted-claim".into(),
            }),
            action: "agent.ask".into(),
            payload_json: format!(r#"{{"message":"question-{sequence}"}}"#),
            created_at: "2026-07-13T00:00:00Z".into(),
        }
    }

    fn independently_encoded_body(raw: &RawIngressItem, principal: &Principal) -> String {
        let payload: serde_json::Value = serde_json::from_str(&raw.payload_json).unwrap();
        let intent =
            shared::cfp_lite::ExecutionIntent::try_new(&raw.action, payload.clone()).unwrap();
        canonical_json(&serde_json::json!({
            "type": "interaction.proposed",
            "protocol": raw.protocol,
            "event_id": raw.ingress_id,
            "request_id": raw.request_id,
            "parent_event_id": null,
            "app_id": raw.app_id,
            "claimed_actor": raw.claimed_actor,
            "action": raw.action,
            "payload": payload,
            "created_at": raw.created_at,
            "producer_id": raw.producer_id,
            "producer_sequence": raw.producer_sequence,
            "transport_principal_id": principal.id,
            "intent_hash": intent.intent_hash(),
        }))
    }

    fn next_candidate(state: &AuthorityState, sequence: u64) -> AuthorityCommitCandidate {
        let ingress = IngressState::try_from_snapshot(state.ingress_state.clone()).unwrap();
        let transition = plan_ingress(
            &ingress,
            Principal {
                id: "transport:makepad-host:authority-test".into(),
            },
            raw_item(sequence),
        )
        .unwrap();
        let IngressTerminalFact::Accepted(accepted) = transition
            .terminal_facts
            .first()
            .expect("contiguous valid ingress is terminal")
        else {
            panic!("fixture must be accepted")
        };
        let event = RuntimeEvent::interaction_proposed(
            state.head_log_seq() + 1,
            accepted,
            state
                .runtime_events
                .last()
                .map(|event| event.event_id.clone()),
        )
        .unwrap();
        AuthorityCommitCandidate {
            ingress_state_after: transition.next_state.to_snapshot(),
            appended_events: vec![event.clone()],
            durable_ack_cursors_after: ack_cursors_from_ingress(
                &transition.next_state.to_snapshot(),
            ),
            review_ingress_state_after: state.review_ingress_state.clone(),
            review_ack_cursors_after: state.review_ack_cursors.clone(),
            review_chain_after: state.review_chain.clone(),
            pi_outbox_ops: Vec::new(),
            policy_activation_after: state.policy_activation.clone(),
            profile_watermark_after: state.profile_watermark,
            parked_bindings_after: state.parked_bindings.clone(),
            execution_book_after: state.execution_book.clone(),
        }
    }

    fn clone_store_directory(source: &Path) -> tempfile::TempDir {
        let copy = tempfile::tempdir().unwrap();
        for name in [
            AUTHORITY_LOCK_FILE,
            AUTHORITY_WAL_FILE,
            AUTHORITY_SNAPSHOT_FILE,
        ] {
            let from = source.join(name);
            if from.exists() {
                fs::copy(from, copy.path().join(name)).unwrap();
            }
        }
        copy
    }

    fn encode_frame(commit: &AuthorityCommitV2) -> Vec<u8> {
        let payload = canonical_json_bytes(commit).unwrap();
        let mut frame = Vec::new();
        frame.extend_from_slice(WAL_MAGIC);
        frame.extend_from_slice(&(payload.len() as u64).to_le_bytes());
        frame.extend_from_slice(&payload);
        frame.extend_from_slice(blake3::hash(&payload).as_bytes());
        frame.extend_from_slice(WAL_COMMIT_MARKER);
        frame
    }

    fn decoded_commits(bytes: &[u8]) -> Vec<AuthorityCommitV2> {
        let mut cursor = 0;
        let mut commits = Vec::new();
        while cursor < bytes.len() {
            let length_offset = cursor + WAL_MAGIC.len();
            let payload_len =
                u64::from_le_bytes(bytes[length_offset..length_offset + 8].try_into().unwrap())
                    as usize;
            let payload_start = length_offset + 8;
            let payload_end = payload_start + payload_len;
            commits.push(serde_json::from_slice(&bytes[payload_start..payload_end]).unwrap());
            cursor = payload_end + 32 + WAL_COMMIT_MARKER.len();
        }
        commits
    }

    fn rewrite_wal_commit(
        directory: &Path,
        index: usize,
        mutate: impl FnOnce(&mut AuthorityCommitV2),
    ) {
        let path = directory.join(AUTHORITY_WAL_FILE);
        let mut commits = decoded_commits(&fs::read(&path).unwrap());
        mutate(&mut commits[index]);
        let bytes = commits.iter().flat_map(encode_frame).collect::<Vec<_>>();
        fs::write(path, bytes).unwrap();
    }

    fn write_snapshot(directory: &Path, snapshot: &AuthoritySnapshotV2) {
        fs::write(
            directory.join(AUTHORITY_SNAPSHOT_FILE),
            canonical_json_bytes(snapshot).unwrap(),
        )
        .unwrap();
    }

    fn recompute_snapshot_checksum(snapshot: &mut AuthoritySnapshotV2) {
        snapshot.checksum = snapshot_checksum(snapshot).unwrap();
    }

    fn decode_single_wal_value(directory: &Path) -> serde_json::Value {
        let bytes = fs::read(directory.join(AUTHORITY_WAL_FILE)).unwrap();
        assert_eq!(&bytes[..WAL_MAGIC.len()], WAL_MAGIC);
        let payload_len = u64::from_le_bytes(
            bytes[WAL_MAGIC.len()..WAL_MAGIC.len() + 8]
                .try_into()
                .unwrap(),
        ) as usize;
        let payload_start = WAL_MAGIC.len() + 8;
        let payload_end = payload_start + payload_len;
        assert_eq!(payload_end + 32 + WAL_COMMIT_MARKER.len(), bytes.len());
        serde_json::from_slice(&bytes[payload_start..payload_end]).unwrap()
    }

    fn write_single_wal_value(directory: &Path, commit: &serde_json::Value) {
        let payload = canonical_json(commit).into_bytes();
        let mut bytes = Vec::new();
        bytes.extend_from_slice(WAL_MAGIC);
        bytes.extend_from_slice(&(payload.len() as u64).to_le_bytes());
        bytes.extend_from_slice(&payload);
        bytes.extend_from_slice(blake3::hash(&payload).as_bytes());
        bytes.extend_from_slice(WAL_COMMIT_MARKER);
        fs::write(directory.join(AUTHORITY_WAL_FILE), bytes).unwrap();
    }

    fn activate_test_policy(store: &mut AuthorityStore, runtime: &CapabilityRuntime) {
        store
            .activate_policy(
                &store.fence(),
                PolicyActivation {
                    profile: runtime.profile(),
                    manifest_hash: runtime.manifest_hash().to_owned(),
                },
                |_| unreachable!("the initial activation has no parked bindings"),
            )
            .unwrap();
    }

    fn command(
        source_event_id: &str,
        action: &str,
        payload: serde_json::Value,
        app_id: &str,
        principal_id: &str,
    ) -> CommandIntent {
        CommandIntent {
            source_event_id: source_event_id.into(),
            app_id: app_id.into(),
            principal: Principal {
                id: principal_id.into(),
            },
            intent: ExecutionIntent::try_new(action, payload).unwrap(),
        }
    }

    fn regated_plan(
        previous: &GateBindingV1,
        manifest_hash: &str,
        disposition: GateDisposition,
    ) -> GatePlan {
        let (permission, policy, effective, executor, retry) = match disposition {
            GateDisposition::Park => (
                Some(PermissionLevel::RequiresConfirmation),
                PolicyDecision::Park,
                EffectiveDecision::Park,
                Some(ExecutorKind::PiAgent),
                Some(RetryClass::AmbiguousExternalEffect),
            ),
            GateDisposition::Dispatch => (
                Some(PermissionLevel::AutoExecutable),
                PolicyDecision::AutoExecutable,
                EffectiveDecision::Dispatch,
                Some(ExecutorKind::RuntimeMutation),
                Some(RetryClass::ReplaySafe),
            ),
            GateDisposition::Refuse => (
                Some(PermissionLevel::Forbidden),
                PolicyDecision::RefuseForbidden,
                EffectiveDecision::Refuse,
                None,
                None,
            ),
            _ => panic!("fixture disposition is unsupported"),
        };
        GatePlan::Persist {
            binding: GateBindingV1::try_new(
                previous.source_event_id(),
                previous.intent().clone(),
                previous.principal().clone(),
                Scope {
                    app_id: previous.scope().app_id.clone(),
                },
                manifest_hash,
                GateProfile::Enforce,
                permission,
                policy,
                effective,
                true,
                false,
                executor,
                retry,
            )
            .unwrap(),
            disposition,
        }
    }

    fn review_context(proposed_at_ms: u64) -> ReviewProposalContext {
        ReviewProposalContext {
            expected_reviewer: Principal {
                id: "transport:makepad-host-review:authority-test".into(),
            },
            proposed_at_ms,
        }
    }

    fn review_response_item(
        sequence: u64,
        action: &str,
        record: &shared::cfp_lite::PersistentReviewRecordSnapshotV1,
    ) -> RawIngressItem {
        RawIngressItem {
            protocol: "cfp-lite/0.1".into(),
            producer_id: "makepad-host-review:authority-test".into(),
            producer_sequence: sequence,
            ingress_id: format!("review-response-{sequence}"),
            request_id: format!("review-response-{sequence}"),
            app_id: record.proposal.binding.scope_app_id.clone(),
            claimed_actor: Some(ClaimedActor {
                kind: "reviewer".into(),
                id: "untrusted-reviewer-claim".into(),
            }),
            action: action.into(),
            payload_json: canonical_json(&serde_json::json!({
                "review_id": record.review_id,
                "intent_hash": record.proposal.binding.intent.intent_hash,
                "manifest_hash": record.proposal.binding.manifest_hash,
            })),
            created_at: "2026-07-14T00:00:00Z".into(),
        }
    }

    #[test]
    fn test_park_atomically_proposes_review_and_replaces_active_slot() {
        let directory = tempfile::tempdir().unwrap();
        let mut store = AuthorityStore::open(directory.path()).unwrap();
        let runtime = CapabilityRuntime::from_parts("enforce", BUILTIN_MANIFEST_JSON).unwrap();
        activate_test_policy(&mut store, &runtime);
        let principal = Principal {
            id: "transport:makepad-host:authority-test".into(),
        };

        let first = store
            .commit_gated_ingress_with_review(
                &store.fence(),
                principal.clone(),
                raw_item(1),
                review_context(1_000),
                |accepted| {
                    runtime
                        .plan(crate::ingress::command_from_accepted_for_test(accepted))
                        .map_err(|error| {
                            AuthorityStoreError::new(
                                AuthorityStoreErrorCode::InvalidCandidate,
                                Some("gate.plan"),
                                error.to_string(),
                            )
                        })
                },
            )
            .unwrap();
        assert_eq!(
            first
                .appended_events
                .iter()
                .map(|event| event.event_type.as_str())
                .collect::<Vec<_>>(),
            [
                "interaction.proposed",
                "command.received",
                "capability.evaluated",
                "review.proposed",
            ]
        );
        assert_eq!(
            store.state().ack_cursors[&principal.id]["makepad-host:authority-test"],
            1
        );
        assert_eq!(store.state().parked_bindings.len(), 1);
        assert!(store.state().execution_book.ledger.is_empty());
        let first_review_id = store
            .state()
            .review_chain
            .active_review_id
            .clone()
            .expect("the first Park owns the active review slot");
        let first_source_id = store.state().parked_bindings[0].source_event_id.clone();

        let second = store
            .commit_gated_ingress_with_review(
                &store.fence(),
                principal.clone(),
                raw_item(2),
                review_context(2_000),
                |accepted| {
                    runtime
                        .plan(crate::ingress::command_from_accepted_for_test(accepted))
                        .map_err(|error| {
                            AuthorityStoreError::new(
                                AuthorityStoreErrorCode::InvalidCandidate,
                                Some("gate.plan"),
                                error.to_string(),
                            )
                        })
                },
            )
            .unwrap();
        assert_eq!(
            second
                .appended_events
                .iter()
                .map(|event| event.event_type.as_str())
                .collect::<Vec<_>>(),
            [
                "interaction.proposed",
                "command.received",
                "capability.evaluated",
                "review.withdrawn",
                "review.proposed",
            ]
        );
        assert_eq!(
            store.state().ack_cursors[&principal.id]["makepad-host:authority-test"],
            2
        );
        assert_eq!(store.state().parked_bindings.len(), 1);
        assert_ne!(
            store.state().parked_bindings[0].source_event_id,
            first_source_id
        );
        assert!(store.state().execution_book.ledger.is_empty());
        assert_ne!(
            store.state().review_chain.active_review_id.as_deref(),
            Some(first_review_id.as_str())
        );
        assert_eq!(
            store
                .state()
                .review_chain
                .records
                .iter()
                .map(|record| record.status)
                .collect::<Vec<_>>(),
            [ReviewStatus::Withdrawn, ReviewStatus::Pending]
        );

        let commits =
            decoded_commits(&fs::read(directory.path().join(AUTHORITY_WAL_FILE)).unwrap());
        let last = commits.last().unwrap();
        assert_eq!(last.review_chain_after, store.state().review_chain);
        assert!(last.execution_book_after.ledger.is_empty());
        let expected = store.state().clone();
        drop(store);
        assert_eq!(
            AuthorityStore::open(directory.path()).unwrap().state(),
            &expected
        );

        for fault in [TestIoFault::Encode, TestIoFault::PrepareSync] {
            let fault_directory = tempfile::tempdir().unwrap();
            let mut faulted = AuthorityStore::open(fault_directory.path()).unwrap();
            activate_test_policy(&mut faulted, &runtime);
            let parked = command(
                "park-fault-source",
                "agent.ask",
                serde_json::json!({"message":"fault"}),
                "app:review-fault",
                "transport:makepad-host:authority-test",
            );
            let plan = runtime.plan(parked.clone()).unwrap();
            let before = faulted.state().clone();
            let wal_before = fs::read(fault_directory.path().join(AUTHORITY_WAL_FILE)).unwrap();
            faulted.test_inject_io_fault(fault);
            assert!(
                faulted
                    .commit_gated_command_with_review(
                        &faulted.fence(),
                        parked.clone(),
                        plan.clone(),
                        review_context(10_000),
                    )
                    .is_err()
            );
            assert_eq!(faulted.state(), &before);
            assert_eq!(
                fs::read(fault_directory.path().join(AUTHORITY_WAL_FILE)).unwrap(),
                wal_before
            );
            faulted
                .commit_gated_command_with_review(
                    &faulted.fence(),
                    parked,
                    plan,
                    review_context(10_000),
                )
                .unwrap();
            assert_eq!(faulted.state().review_chain.records.len(), 1);
            assert_eq!(faulted.state().parked_bindings.len(), 1);
            assert!(faulted.state().execution_book.ledger.is_empty());
        }

        for (fault, committed_after_reopen) in [
            (TestIoFault::MarkerPartialWrite, false),
            (TestIoFault::MarkerSync, true),
        ] {
            let fault_directory = tempfile::tempdir().unwrap();
            let mut faulted = AuthorityStore::open(fault_directory.path()).unwrap();
            activate_test_policy(&mut faulted, &runtime);
            let parked = command(
                "park-indeterminate-source",
                "agent.ask",
                serde_json::json!({"message":"indeterminate"}),
                "app:review-fault",
                "transport:makepad-host:authority-test",
            );
            let plan = runtime.plan(parked.clone()).unwrap();
            faulted.test_inject_io_fault(fault);
            assert_eq!(
                faulted
                    .commit_gated_command_with_review(
                        &faulted.fence(),
                        parked.clone(),
                        plan.clone(),
                        review_context(20_000),
                    )
                    .unwrap_err()
                    .code(),
                AuthorityStoreErrorCode::Indeterminate
            );
            drop(faulted);
            let mut reopened = AuthorityStore::open(fault_directory.path()).unwrap();
            assert_eq!(
                reopened.state().review_chain.records.len(),
                usize::from(committed_after_reopen)
            );
            reopened
                .commit_gated_command_with_review(
                    &reopened.fence(),
                    parked,
                    plan,
                    review_context(20_000),
                )
                .unwrap();
            assert_eq!(reopened.state().review_chain.records.len(), 1);
            assert_eq!(reopened.state().parked_bindings.len(), 1);
            assert!(reopened.state().execution_book.ledger.is_empty());
        }
    }

    #[test]
    fn test_review_approve_atomically_requests_original_execution_once() {
        let directory = tempfile::tempdir().unwrap();
        let mut store = AuthorityStore::open(directory.path()).unwrap();
        let runtime = CapabilityRuntime::from_parts("enforce", BUILTIN_MANIFEST_JSON).unwrap();
        activate_test_policy(&mut store, &runtime);
        let initial_command = command(
            "review-approve-source",
            "agent.ask",
            serde_json::json!({"message":"approve me"}),
            "app:review-approve",
            "transport:makepad-host:authority-test",
        );
        store
            .commit_gated_command_with_review(
                &store.fence(),
                initial_command.clone(),
                runtime.plan(initial_command).unwrap(),
                review_context(1_000),
            )
            .unwrap();
        let pending = store.state().review_chain.records[0].clone();
        let reviewer = Principal {
            id: "transport:makepad-host-review:authority-test".into(),
        };
        let approve = review_response_item(1, "review.approve", &pending);

        let committed = store
            .commit_review_response(&store.fence(), reviewer.clone(), approve.clone(), 2_000)
            .unwrap();
        assert_eq!(
            committed
                .appended_events
                .iter()
                .map(|event| event.event_type.as_str())
                .collect::<Vec<_>>(),
            ["review.approved", "execution.requested"]
        );
        assert_eq!(committed.execution_ids.len(), 1);
        let execution_id = committed.execution_ids[0].clone();
        assert_eq!(store.state().execution_book.ledger.len(), 1);
        assert_eq!(store.state().execution_book.outbox.len(), 1);
        assert_eq!(
            store.state().execution_book.outbox[0]
                .binding
                .review_authorization_id
                .as_deref(),
            Some(pending.review_id.as_str())
        );
        assert!(store.state().parked_bindings.is_empty());
        assert_eq!(
            store.state().review_chain.records[0].status,
            ReviewStatus::Approved
        );

        let wal_after_approve = fs::read(directory.path().join(AUTHORITY_WAL_FILE)).unwrap();
        let duplicate = store
            .commit_review_response(&store.fence(), reviewer.clone(), approve, 2_001)
            .unwrap();
        assert!(!duplicate.committed);
        assert!(duplicate.appended_events.is_empty());
        assert_eq!(
            fs::read(directory.path().join(AUTHORITY_WAL_FILE)).unwrap(),
            wal_after_approve
        );

        let late = review_response_item(2, "review.reject", &pending);
        let ignored = store
            .commit_review_response(&store.fence(), reviewer, late, 2_002)
            .unwrap();
        assert_eq!(
            ignored
                .appended_events
                .iter()
                .map(|event| event.event_type.as_str())
                .collect::<Vec<_>>(),
            ["review.decision_ignored"]
        );
        assert_eq!(store.state().execution_book.ledger.len(), 1);
        assert_eq!(store.state().execution_book.outbox.len(), 1);
        assert_eq!(
            store.state().source_execution_index["review-approve-source"],
            execution_id
        );

        let commits =
            decoded_commits(&fs::read(directory.path().join(AUTHORITY_WAL_FILE)).unwrap());
        let approval_frame = &commits[commits.len() - 2];
        assert_eq!(
            approval_frame
                .appended_events
                .iter()
                .map(|event| event.event_type.as_str())
                .collect::<Vec<_>>(),
            ["review.approved", "execution.requested"]
        );
        let expected = store.state().clone();
        drop(store);
        assert_eq!(
            AuthorityStore::open(directory.path()).unwrap().state(),
            &expected
        );

        for fault in [TestIoFault::PrepareSync, TestIoFault::MarkerSync] {
            let fault_directory = tempfile::tempdir().unwrap();
            let mut faulted = AuthorityStore::open(fault_directory.path()).unwrap();
            activate_test_policy(&mut faulted, &runtime);
            let fault_command = command(
                "review-approve-fault",
                "agent.ask",
                serde_json::json!({"message":"approve fault"}),
                "app:review-approve",
                "transport:makepad-host:authority-test",
            );
            faulted
                .commit_gated_command_with_review(
                    &faulted.fence(),
                    fault_command.clone(),
                    runtime.plan(fault_command).unwrap(),
                    review_context(10_000),
                )
                .unwrap();
            let pending = faulted.state().review_chain.records[0].clone();
            let response = review_response_item(1, "review.approve", &pending);
            let reviewer = Principal {
                id: "transport:makepad-host-review:authority-test".into(),
            };
            faulted.test_inject_io_fault(fault);
            let error = faulted
                .commit_review_response(
                    &faulted.fence(),
                    reviewer.clone(),
                    response.clone(),
                    11_000,
                )
                .unwrap_err();
            if fault == TestIoFault::PrepareSync {
                assert_ne!(error.code(), AuthorityStoreErrorCode::Indeterminate);
                assert_eq!(
                    faulted.state().review_chain.records[0].status,
                    ReviewStatus::Pending
                );
                faulted
                    .commit_review_response(&faulted.fence(), reviewer, response, 11_000)
                    .unwrap();
                assert_eq!(faulted.state().execution_book.ledger.len(), 1);
            } else {
                assert_eq!(error.code(), AuthorityStoreErrorCode::Indeterminate);
                drop(faulted);
                let mut reopened = AuthorityStore::open(fault_directory.path()).unwrap();
                assert_eq!(reopened.state().execution_book.ledger.len(), 1);
                let retry = reopened
                    .commit_review_response(&reopened.fence(), reviewer, response, 11_000)
                    .unwrap();
                assert!(!retry.committed);
                assert_eq!(reopened.state().execution_book.ledger.len(), 1);
            }
        }
    }

    #[test]
    fn test_review_non_approve_transitions_and_startup_expiry_never_execute() {
        let directory = tempfile::tempdir().unwrap();
        let mut store = AuthorityStore::open(directory.path()).unwrap();
        let runtime = CapabilityRuntime::from_parts("enforce", BUILTIN_MANIFEST_JSON).unwrap();
        activate_test_policy(&mut store, &runtime);
        let reviewer = Principal {
            id: "transport:makepad-host-review:authority-test".into(),
        };

        let deferred_command = command(
            "review-defer-source",
            "agent.ask",
            serde_json::json!({"message":"defer me"}),
            "app:review-non-approve",
            "transport:makepad-host:authority-test",
        );
        store
            .commit_gated_command_with_review(
                &store.fence(),
                deferred_command.clone(),
                runtime.plan(deferred_command).unwrap(),
                review_context(1_000),
            )
            .unwrap();
        let deferred_record = store.state().review_chain.records[0].clone();
        let deferred = store
            .commit_review_response(
                &store.fence(),
                reviewer.clone(),
                review_response_item(1, "review.defer", &deferred_record),
                2_000,
            )
            .unwrap();
        assert_eq!(deferred.appended_events[0].event_type, "review.deferred");
        assert_eq!(store.state().parked_bindings.len(), 1);
        assert!(store.state().execution_book.ledger.is_empty());
        assert!(
            !store
                .commit_due_review_expiries(&store.fence(), 86_400_999)
                .unwrap()
        );
        assert!(
            store
                .commit_due_review_expiries(&store.fence(), 86_401_000)
                .unwrap()
        );
        assert_eq!(
            store.state().review_chain.records[0].status,
            ReviewStatus::Expired
        );
        assert!(store.state().parked_bindings.is_empty());
        assert!(store.state().execution_book.ledger.is_empty());

        let rejected_command = command(
            "review-reject-source",
            "agent.ask",
            serde_json::json!({"message":"reject me"}),
            "app:review-non-approve",
            "transport:makepad-host:authority-test",
        );
        store
            .commit_gated_command_with_review(
                &store.fence(),
                rejected_command.clone(),
                runtime.plan(rejected_command).unwrap(),
                review_context(100_000_000),
            )
            .unwrap();
        let rejected_record = store.state().review_chain.records[1].clone();
        let rejected = store
            .commit_review_response(
                &store.fence(),
                reviewer,
                review_response_item(2, "review.reject", &rejected_record),
                100_000_001,
            )
            .unwrap();
        assert_eq!(rejected.appended_events[0].event_type, "review.rejected");
        assert_eq!(
            store.state().review_chain.records[1].status,
            ReviewStatus::Rejected
        );
        assert!(store.state().parked_bindings.is_empty());
        assert!(store.state().execution_book.ledger.is_empty());

        let expected = store.state().clone();
        drop(store);
        assert_eq!(
            AuthorityStore::open(directory.path()).unwrap().state(),
            &expected
        );
    }

    #[test]
    fn test_manifest_regate_withdraws_review_and_rebinds_or_dispatches() {
        let directory = tempfile::tempdir().unwrap();
        let mut store = AuthorityStore::open(directory.path()).unwrap();
        let runtime = CapabilityRuntime::from_parts("enforce", BUILTIN_MANIFEST_JSON).unwrap();
        activate_test_policy(&mut store, &runtime);
        let parked = command(
            "review-regate-source",
            "agent.ask",
            serde_json::json!({"message":"regate me"}),
            "app:review-regate",
            "transport:makepad-host:authority-test",
        );
        let expected_execution_id =
            stable_execution_id(&parked.source_event_id, parked.intent.intent_hash()).unwrap();
        store
            .commit_gated_command_with_review(
                &store.fence(),
                parked.clone(),
                runtime.plan(parked).unwrap(),
                review_context(1_000),
            )
            .unwrap();
        let original_review_id = store.state().review_chain.active_review_id.clone().unwrap();

        let manifest_b = "d".repeat(64);
        store
            .activate_policy_with_review(
                &store.fence(),
                PolicyActivation {
                    profile: GateProfile::Enforce,
                    manifest_hash: manifest_b.clone(),
                },
                review_context(2_000),
                |previous| Ok(regated_plan(previous, &manifest_b, GateDisposition::Park)),
            )
            .unwrap();
        assert_eq!(
            store
                .state()
                .runtime_events
                .iter()
                .rev()
                .take(3)
                .map(|event| event.event_type.as_str())
                .collect::<Vec<_>>()
                .into_iter()
                .rev()
                .collect::<Vec<_>>(),
            [
                "review.withdrawn",
                "capability.evaluated",
                "review.proposed"
            ]
        );
        assert_eq!(
            store.state().review_chain.records[0].status,
            ReviewStatus::Withdrawn
        );
        assert_ne!(
            store.state().review_chain.active_review_id.as_deref(),
            Some(original_review_id.as_str())
        );
        assert_eq!(store.state().parked_bindings[0].manifest_hash, manifest_b);
        assert!(store.state().execution_book.ledger.is_empty());

        let manifest_c = "e".repeat(64);
        store
            .activate_policy_with_review(
                &store.fence(),
                PolicyActivation {
                    profile: GateProfile::Enforce,
                    manifest_hash: manifest_c.clone(),
                },
                review_context(3_000),
                |previous| {
                    Ok(regated_plan(
                        previous,
                        &manifest_c,
                        GateDisposition::Dispatch,
                    ))
                },
            )
            .unwrap();
        let commits =
            decoded_commits(&fs::read(directory.path().join(AUTHORITY_WAL_FILE)).unwrap());
        assert_eq!(
            commits
                .last()
                .unwrap()
                .appended_events
                .iter()
                .map(|event| event.event_type.as_str())
                .collect::<Vec<_>>(),
            [
                "review.withdrawn",
                "capability.evaluated",
                "execution.requested"
            ]
        );
        assert!(store.state().review_chain.active_review_id.is_none());
        assert!(store.state().parked_bindings.is_empty());
        assert_eq!(store.state().execution_book.ledger.len(), 1);
        assert_eq!(
            store.state().source_execution_index["review-regate-source"],
            expected_execution_id
        );

        let refuse_directory = tempfile::tempdir().unwrap();
        let mut refuse_store = AuthorityStore::open(refuse_directory.path()).unwrap();
        activate_test_policy(&mut refuse_store, &runtime);
        let refused = command(
            "review-regate-refuse",
            "agent.ask",
            serde_json::json!({"message":"refuse me"}),
            "app:review-regate",
            "transport:makepad-host:authority-test",
        );
        refuse_store
            .commit_gated_command_with_review(
                &refuse_store.fence(),
                refused.clone(),
                runtime.plan(refused).unwrap(),
                review_context(1_000),
            )
            .unwrap();
        refuse_store
            .activate_policy_with_review(
                &refuse_store.fence(),
                PolicyActivation {
                    profile: GateProfile::Enforce,
                    manifest_hash: manifest_c.clone(),
                },
                review_context(2_000),
                |previous| Ok(regated_plan(previous, &manifest_c, GateDisposition::Refuse)),
            )
            .unwrap();
        assert!(refuse_store.state().review_chain.active_review_id.is_none());
        assert!(refuse_store.state().parked_bindings.is_empty());
        assert!(refuse_store.state().execution_book.ledger.is_empty());
    }

    #[test]
    fn test_review_authority_recovery_rejects_corrupt_or_legacy_state() {
        let legacy_directory = tempfile::tempdir().unwrap();
        drop(AuthorityStore::open(legacy_directory.path()).unwrap());
        rewrite_wal_commit(legacy_directory.path(), 0, |commit| {
            commit.schema_version = 2;
        });
        let legacy_error = match AuthorityStore::open(legacy_directory.path()) {
            Ok(_) => panic!("S4d authority schema must fail closed"),
            Err(error) => error,
        };
        assert_eq!(
            legacy_error.code(),
            AuthorityStoreErrorCode::UnsupportedVersion
        );

        let directory = tempfile::tempdir().unwrap();
        let mut store = AuthorityStore::open(directory.path()).unwrap();
        let runtime = CapabilityRuntime::from_parts("enforce", BUILTIN_MANIFEST_JSON).unwrap();
        activate_test_policy(&mut store, &runtime);
        let parked = command(
            "review-recovery-source",
            "agent.ask",
            serde_json::json!({"message":"recover me"}),
            "app:review-recovery",
            "transport:makepad-host:authority-test",
        );
        store
            .commit_gated_command_with_review(
                &store.fence(),
                parked.clone(),
                runtime.plan(parked).unwrap(),
                review_context(1_000),
            )
            .unwrap();
        let valid_state = store.state().clone();
        let wal = fs::read(directory.path().join(AUTHORITY_WAL_FILE)).unwrap();
        let last_commit = decoded_commits(&wal).len() - 1;
        drop(store);

        let orphaned = clone_store_directory(directory.path());
        let mut orphaned_state = valid_state.clone();
        orphaned_state.parked_bindings.clear();
        orphaned_state.parked_source_index.clear();
        let orphaned_hash = hash_serialized(&orphaned_state).unwrap();
        rewrite_wal_commit(orphaned.path(), last_commit, |commit| {
            commit.parked_bindings_after.clear();
            commit.parked_source_index_after.clear();
            commit.state_hash_after = orphaned_hash;
        });
        let orphan_error = match AuthorityStore::open(orphaned.path()) {
            Ok(_) => panic!("active review without its parked binding must fail closed"),
            Err(error) => error,
        };
        assert_eq!(orphan_error.code(), AuthorityStoreErrorCode::CorruptWal);

        let corrupt_chain = clone_store_directory(directory.path());
        let forged_review_id = format!("review:{}", "0".repeat(64));
        let mut corrupt_state = valid_state;
        corrupt_state.review_chain.active_review_id = Some(forged_review_id.clone());
        let corrupt_hash = hash_serialized(&corrupt_state).unwrap();
        rewrite_wal_commit(corrupt_chain.path(), last_commit, |commit| {
            commit.review_chain_after.active_review_id = Some(forged_review_id);
            commit.state_hash_after = corrupt_hash;
        });
        let chain_error = match AuthorityStore::open(corrupt_chain.path()) {
            Ok(_) => panic!("forged review active slot must fail closed"),
            Err(error) => error,
        };
        assert_eq!(chain_error.code(), AuthorityStoreErrorCode::CorruptWal);
    }

    #[test]
    fn test_gated_ingress_commit_is_atomic_and_shadow_compatible() {
        let directory = tempfile::tempdir().unwrap();
        let mut store = AuthorityStore::open(directory.path()).unwrap();
        let runtime = CapabilityRuntime::from_parts("shadow", BUILTIN_MANIFEST_JSON).unwrap();
        activate_test_policy(&mut store, &runtime);
        let principal = Principal {
            id: "transport:makepad-host:authority-test".into(),
        };

        let gate_calls = Cell::new(0);
        let mut unknown_three = raw_item(3);
        unknown_three.action = "vendor.unknown".into();
        unknown_three.payload_json = r#"{"bounded":"compatibility"}"#.into();
        let buffered = store
            .commit_gated_ingress(
                &store.fence(),
                principal.clone(),
                unknown_three.clone(),
                |_| {
                    gate_calls.set(gate_calls.get() + 1);
                    unreachable!("buffered ingress is not gated")
                },
            )
            .unwrap();
        assert!(buffered.appended_events.is_empty());
        assert!(buffered.execution_ids.is_empty());
        assert_eq!(gate_calls.get(), 0);

        let committed = store
            .commit_gated_ingress(&store.fence(), principal.clone(), raw_item(1), |accepted| {
                gate_calls.set(gate_calls.get() + 1);
                runtime
                    .plan(crate::ingress::command_from_accepted_for_test(accepted))
                    .map_err(|error| {
                        AuthorityStoreError::new(
                            AuthorityStoreErrorCode::InvalidCandidate,
                            Some("gate.plan"),
                            error.to_string(),
                        )
                    })
            })
            .unwrap();

        assert_eq!(committed.execution_ids.len(), 1);
        assert_eq!(gate_calls.get(), 1);
        assert_eq!(
            committed
                .appended_events
                .iter()
                .map(|event| event.event_type.as_str())
                .collect::<Vec<_>>(),
            [
                "interaction.proposed",
                "command.received",
                "capability.evaluated",
                "execution.requested",
            ]
        );

        let rejected_secret = "GATED-REJECTED-RAW-MUST-STAY-REDACTED";
        let mut rejected_two = raw_item(2);
        rejected_two.payload_json = format!("{{{rejected_secret}");
        let closed_gap = store
            .commit_gated_ingress(
                &store.fence(),
                principal.clone(),
                rejected_two,
                |accepted| {
                    gate_calls.set(gate_calls.get() + 1);
                    runtime
                        .plan(crate::ingress::command_from_accepted_for_test(accepted))
                        .map_err(|error| {
                            AuthorityStoreError::new(
                                AuthorityStoreErrorCode::InvalidCandidate,
                                Some("gate.plan"),
                                error.to_string(),
                            )
                        })
                },
            )
            .unwrap();
        assert_eq!(gate_calls.get(), 2, "Rejected sequence 2 is never gated");
        assert_eq!(closed_gap.execution_ids.len(), 1);
        assert_eq!(
            closed_gap
                .appended_events
                .iter()
                .map(|event| event.event_type.as_str())
                .collect::<Vec<_>>(),
            [
                "interaction.rejected",
                "interaction.proposed",
                "command.received",
                "capability.evaluated",
                "execution.requested",
            ]
        );

        let mut auto = raw_item(1);
        auto.producer_id = "pi:gated-auto".into();
        auto.ingress_id = "event-auto-1".into();
        auto.request_id = "request-auto-1".into();
        auto.action = "app.clear".into();
        auto.payload_json = "{}".into();
        let auto_commit = store
            .commit_gated_ingress(
                &store.fence(),
                Principal {
                    id: crate::capability::PI_LOOPBACK_PRINCIPAL.into(),
                },
                auto,
                |accepted| {
                    runtime
                        .plan(crate::ingress::command_from_accepted_for_test(accepted))
                        .map_err(|error| {
                            AuthorityStoreError::new(
                                AuthorityStoreErrorCode::InvalidCandidate,
                                Some("gate.plan"),
                                error.to_string(),
                            )
                        })
                },
            )
            .unwrap();
        assert_eq!(auto_commit.execution_ids.len(), 1);
        assert_eq!(
            auto_commit
                .appended_events
                .iter()
                .map(|event| event.event_type.as_str())
                .collect::<Vec<_>>(),
            [
                "interaction.proposed",
                "command.received",
                "capability.evaluated",
                "execution.requested",
            ]
        );

        assert_eq!(store.state().execution_book.ledger.len(), 3);
        assert_eq!(store.state().execution_book.outbox.len(), 3);
        assert_eq!(store.state().pi_outbox.len(), 2);
        for (entry, expected_raw) in store
            .state()
            .pi_outbox
            .iter()
            .zip([raw_item(1), unknown_three])
        {
            assert!(entry.execution_id.is_some());
            assert!(entry.source_event_id.is_some());
            let actual: serde_json::Value = serde_json::from_str(&entry.body).unwrap();
            let expected: serde_json::Value =
                serde_json::from_str(&independently_encoded_body(&expected_raw, &principal))
                    .unwrap();
            assert_eq!(actual, expected);
        }
        assert!(
            !fs::read(directory.path().join(AUTHORITY_WAL_FILE))
                .unwrap()
                .windows(rejected_secret.len())
                .any(|window| window == rejected_secret.as_bytes())
        );

        let before_noops = fs::read(directory.path().join(AUTHORITY_WAL_FILE)).unwrap();
        let executions_before_noops = store.state().execution_book.clone();
        let duplicate = store
            .commit_gated_ingress(&store.fence(), principal.clone(), raw_item(1), |_| {
                unreachable!("duplicate ingress cannot be gated")
            })
            .unwrap();
        assert!(duplicate.appended_events.is_empty());
        let mut conflict = raw_item(1);
        conflict.payload_json = r#"{"message":"conflict"}"#.into();
        let conflict = store
            .commit_gated_ingress(&store.fence(), principal.clone(), conflict, |_| {
                unreachable!("conflict ingress cannot be gated")
            })
            .unwrap();
        assert!(conflict.appended_events.is_empty());
        assert_eq!(store.state().execution_book, executions_before_noops);
        assert_eq!(
            fs::read(directory.path().join(AUTHORITY_WAL_FILE)).unwrap(),
            before_noops
        );

        let commits =
            decoded_commits(&fs::read(directory.path().join(AUTHORITY_WAL_FILE)).unwrap());
        assert_eq!(
            commits
                .iter()
                .map(|commit| {
                    commit
                        .appended_events
                        .iter()
                        .map(|event| event.event_type.as_str())
                        .collect::<Vec<_>>()
                })
                .collect::<Vec<_>>(),
            [
                vec![],
                vec![],
                vec![],
                vec![
                    "interaction.proposed",
                    "command.received",
                    "capability.evaluated",
                    "execution.requested",
                ],
                vec![
                    "interaction.rejected",
                    "interaction.proposed",
                    "command.received",
                    "capability.evaluated",
                    "execution.requested",
                ],
                vec![
                    "interaction.proposed",
                    "command.received",
                    "capability.evaluated",
                    "execution.requested",
                ],
            ]
        );

        let expected_state = store.state().clone();
        drop(store);
        let reopened = AuthorityStore::open(directory.path()).unwrap();
        assert_eq!(reopened.state(), &expected_state);

        for fault in [TestIoFault::Encode, TestIoFault::PrepareSync] {
            let directory = tempfile::tempdir().unwrap();
            let mut faulted = AuthorityStore::open(directory.path()).unwrap();
            activate_test_policy(&mut faulted, &runtime);
            let before_state = faulted.state().clone();
            let before_wal = fs::read(directory.path().join(AUTHORITY_WAL_FILE)).unwrap();
            faulted.test_inject_io_fault(fault);
            assert!(
                faulted
                    .commit_gated_ingress(
                        &faulted.fence(),
                        principal.clone(),
                        raw_item(1),
                        |accepted| {
                            runtime
                                .plan(crate::ingress::command_from_accepted_for_test(accepted))
                                .map_err(|error| {
                                    AuthorityStoreError::new(
                                        AuthorityStoreErrorCode::InvalidCandidate,
                                        Some("gate.plan"),
                                        error.to_string(),
                                    )
                                })
                        },
                    )
                    .is_err()
            );
            assert_eq!(faulted.state(), &before_state);
            assert_eq!(
                fs::read(directory.path().join(AUTHORITY_WAL_FILE)).unwrap(),
                before_wal
            );
            faulted
                .commit_gated_ingress(
                    &faulted.fence(),
                    principal.clone(),
                    raw_item(1),
                    |accepted| {
                        runtime
                            .plan(crate::ingress::command_from_accepted_for_test(accepted))
                            .map_err(|error| {
                                AuthorityStoreError::new(
                                    AuthorityStoreErrorCode::InvalidCandidate,
                                    Some("gate.plan"),
                                    error.to_string(),
                                )
                            })
                    },
                )
                .expect("proven pre-marker rollback permits exact retry");
            let expected = faulted.state().clone();
            drop(faulted);
            assert_eq!(
                AuthorityStore::open(directory.path()).unwrap().state(),
                &expected
            );
        }

        for (fault, committed_after_reopen) in [
            (TestIoFault::MarkerPartialWrite, false),
            (TestIoFault::MarkerSync, true),
        ] {
            let directory = tempfile::tempdir().unwrap();
            let mut faulted = AuthorityStore::open(directory.path()).unwrap();
            activate_test_policy(&mut faulted, &runtime);
            faulted.test_inject_io_fault(fault);
            assert_eq!(
                faulted
                    .commit_gated_ingress(
                        &faulted.fence(),
                        principal.clone(),
                        raw_item(1),
                        |accepted| {
                            runtime
                                .plan(crate::ingress::command_from_accepted_for_test(accepted))
                                .map_err(|error| {
                                    AuthorityStoreError::new(
                                        AuthorityStoreErrorCode::InvalidCandidate,
                                        Some("gate.plan"),
                                        error.to_string(),
                                    )
                                })
                        },
                    )
                    .unwrap_err()
                    .code(),
                AuthorityStoreErrorCode::Indeterminate
            );
            assert_eq!(faulted.state().generation, 1);
            drop(faulted);

            let mut reopened = AuthorityStore::open(directory.path()).unwrap();
            assert_eq!(
                reopened.state().execution_book.ledger.len(),
                usize::from(committed_after_reopen)
            );
            let wal_before_retry = fs::read(directory.path().join(AUTHORITY_WAL_FILE)).unwrap();
            let retry = reopened
                .commit_gated_ingress(
                    &reopened.fence(),
                    principal.clone(),
                    raw_item(1),
                    |accepted| {
                        runtime
                            .plan(crate::ingress::command_from_accepted_for_test(accepted))
                            .map_err(|error| {
                                AuthorityStoreError::new(
                                    AuthorityStoreErrorCode::InvalidCandidate,
                                    Some("gate.plan"),
                                    error.to_string(),
                                )
                            })
                    },
                )
                .unwrap();
            if committed_after_reopen {
                assert!(retry.appended_events.is_empty());
                assert_eq!(
                    fs::read(directory.path().join(AUTHORITY_WAL_FILE)).unwrap(),
                    wal_before_retry,
                    "a durable marker-sync frame replays as a duplicate no-op"
                );
            } else {
                assert_eq!(retry.execution_ids.len(), 1);
            }
            assert_eq!(reopened.state().execution_book.ledger.len(), 1);
        }
    }

    #[test]
    fn test_policy_activation_watermark_and_manifest_regate() {
        let directory = tempfile::tempdir().unwrap();
        let mut store = AuthorityStore::open(directory.path()).unwrap();
        let shadow = CapabilityRuntime::from_parts("shadow", BUILTIN_MANIFEST_JSON).unwrap();
        activate_test_policy(&mut store, &shadow);
        let enforce = CapabilityRuntime::from_parts("enforce", BUILTIN_MANIFEST_JSON).unwrap();

        store
            .activate_policy(
                &store.fence(),
                PolicyActivation {
                    profile: GateProfile::Enforce,
                    manifest_hash: enforce.manifest_hash().into(),
                },
                |_| unreachable!("the fixture has no parked bindings"),
            )
            .unwrap();

        for source in ["park-same"] {
            let command = command(
                source,
                "agent.ask",
                serde_json::json!({"message": source}),
                "app:regate",
                "transport:makepad-host:regate",
            );
            let plan = enforce.plan(command.clone()).unwrap();
            store
                .commit_gated_command_with_review(
                    &store.fence(),
                    command,
                    plan,
                    review_context(1_000),
                )
                .unwrap();
        }
        assert_eq!(
            store
                .state()
                .parked_bindings
                .iter()
                .map(|binding| binding.source_event_id.as_str())
                .collect::<Vec<_>>(),
            ["park-same"]
        );
        assert!(store.state().execution_book.ledger.is_empty());

        let terminal_command = command(
            "terminal-auto",
            "app.clear",
            serde_json::json!({}),
            "app:regate",
            crate::capability::PI_LOOPBACK_PRINCIPAL,
        );
        let terminal_plan = enforce.plan(terminal_command.clone()).unwrap();
        let terminal_execution_id = store
            .commit_gated_command(&store.fence(), terminal_command, terminal_plan)
            .unwrap();
        store
            .commit_execution_transition(
                &store.fence(),
                ExecutionTransition::DispatchStarted {
                    execution_id: terminal_execution_id.clone(),
                },
            )
            .unwrap();
        store
            .commit_execution_transition(
                &store.fence(),
                ExecutionTransition::ResultObserved {
                    execution_id: terminal_execution_id.clone(),
                    result_ref: Some("completed-before-regate".into()),
                },
            )
            .unwrap();

        let new_manifest_hash = "d".repeat(64);
        let generation_before_regate = store.state().generation;
        store
            .activate_policy_with_review(
                &store.fence(),
                PolicyActivation {
                    profile: GateProfile::Enforce,
                    manifest_hash: new_manifest_hash.clone(),
                },
                review_context(2_000),
                |previous| {
                    assert_eq!(previous.source_event_id(), "park-same");
                    Ok(regated_plan(
                        previous,
                        &new_manifest_hash,
                        GateDisposition::Park,
                    ))
                },
            )
            .unwrap();
        assert_eq!(store.state().generation, generation_before_regate + 1);
        assert_eq!(
            store
                .state()
                .parked_bindings
                .iter()
                .map(|binding| (
                    binding.source_event_id.as_str(),
                    binding.manifest_hash.as_str()
                ))
                .collect::<Vec<_>>(),
            [("park-same", new_manifest_hash.as_str())]
        );
        assert_eq!(
            store.state().execution_book.ledger
                [store.state().execution_index[&terminal_execution_id]]
                .state,
            ExecutionState::ResultObserved,
            "terminal execution is unchanged by a manifest re-gate"
        );
        let commits =
            decoded_commits(&fs::read(directory.path().join(AUTHORITY_WAL_FILE)).unwrap());
        assert_eq!(
            commits
                .last()
                .unwrap()
                .appended_events
                .iter()
                .map(|event| event.event_type.as_str())
                .collect::<Vec<_>>(),
            [
                "review.withdrawn",
                "capability.evaluated",
                "review.proposed",
            ],
            "review withdrawal and replacement share the activation frame"
        );

        let bytes_at_enforce = fs::read(directory.path().join(AUTHORITY_WAL_FILE)).unwrap();
        let state_at_enforce = store.state().clone();
        for profile in [GateProfile::Shadow, GateProfile::Observe] {
            let error = store
                .activate_policy(
                    &store.fence(),
                    PolicyActivation {
                        profile,
                        manifest_hash: "f".repeat(64),
                    },
                    |_| unreachable!("a downgrade must fail before regating"),
                )
                .unwrap_err();
            assert_eq!(error.code(), AuthorityStoreErrorCode::ProfileDowngrade);
            assert_eq!(store.state(), &state_at_enforce);
            assert_eq!(
                fs::read(directory.path().join(AUTHORITY_WAL_FILE)).unwrap(),
                bytes_at_enforce
            );
        }
        drop(store);
        assert_eq!(
            AuthorityStore::open(directory.path()).unwrap().state(),
            &state_at_enforce
        );
    }

    #[test]
    fn test_manifest_rollback_regate_uses_unique_capability_fact_identity() {
        let directory = tempfile::tempdir().unwrap();
        let mut store = AuthorityStore::open(directory.path()).unwrap();
        let runtime = CapabilityRuntime::from_parts("enforce", BUILTIN_MANIFEST_JSON).unwrap();
        let manifest_a = runtime.manifest_hash().to_owned();
        store
            .activate_policy(
                &store.fence(),
                PolicyActivation {
                    profile: GateProfile::Enforce,
                    manifest_hash: manifest_a.clone(),
                },
                |_| unreachable!("initial activation has no parked binding"),
            )
            .unwrap();
        let parked = command(
            "park-rollback",
            "agent.ask",
            serde_json::json!({"message":"rollback"}),
            "app:rollback",
            "transport:makepad-host:rollback",
        );
        store
            .commit_gated_command_with_review(
                &store.fence(),
                parked.clone(),
                runtime.plan(parked).unwrap(),
                review_context(1_000),
            )
            .unwrap();

        let manifest_b = "d".repeat(64);
        for (index, manifest_hash) in [&manifest_b, &manifest_a].into_iter().enumerate() {
            store
                .activate_policy_with_review(
                    &store.fence(),
                    PolicyActivation {
                        profile: GateProfile::Enforce,
                        manifest_hash: manifest_hash.clone(),
                    },
                    review_context(2_000 + index as u64),
                    |previous| Ok(regated_plan(previous, manifest_hash, GateDisposition::Park)),
                )
                .unwrap();
        }

        let capability_events = store
            .state()
            .runtime_events
            .iter()
            .filter(|event| event.event_type == "capability.evaluated")
            .collect::<Vec<_>>();
        assert_eq!(capability_events.len(), 3);
        assert_eq!(
            capability_events
                .iter()
                .map(|event| event.event_id.as_str())
                .collect::<std::collections::BTreeSet<_>>()
                .len(),
            3,
            "A→B→A re-gates are distinct authoritative facts"
        );
        for event in capability_events.iter().skip(1) {
            let position = store
                .state()
                .runtime_events
                .iter()
                .position(|candidate| candidate.event_id == event.event_id)
                .unwrap();
            assert_eq!(
                event.parent_event_id.as_deref(),
                Some(store.state().runtime_events[position - 1].event_id.as_str()),
                "each re-gate fact must extend the intervening review withdrawal"
            );
        }
        assert_eq!(
            store.state().projection.gates["park-rollback"].manifest_hash,
            manifest_a
        );
        assert_eq!(store.state().parked_bindings.len(), 1);
    }

    #[test]
    fn test_authority_wal_rejects_execution_book_projection_cross_link_forgery() {
        let directory = tempfile::tempdir().unwrap();
        let mut store = AuthorityStore::open(directory.path()).unwrap();
        let shadow = CapabilityRuntime::from_parts("shadow", BUILTIN_MANIFEST_JSON).unwrap();
        activate_test_policy(&mut store, &shadow);
        let auto = command(
            "forged-auto",
            "app.clear",
            serde_json::json!({}),
            "app:forged",
            crate::capability::PI_LOOPBACK_PRINCIPAL,
        );
        let plan = shadow.plan(auto.clone()).unwrap();
        store
            .commit_gated_command(&store.fence(), auto, plan)
            .unwrap();
        assert_eq!(store.state().execution_book.ledger.len(), 1);
        assert!(store.state().pi_outbox.is_empty());
        assert_eq!(store.state().projection.executions.len(), 1);

        let mut forged_state = store.state().clone();
        forged_state.execution_book = ExecutionBook::new().to_snapshot();
        forged_state.execution_index.clear();
        forged_state.source_execution_index.clear();
        let forged_hash = hash_serialized(&forged_state).unwrap();
        let wal = fs::read(directory.path().join(AUTHORITY_WAL_FILE)).unwrap();
        let last_commit = decoded_commits(&wal).len() - 1;
        drop(store);
        rewrite_wal_commit(directory.path(), last_commit, |commit| {
            commit.execution_book_after = ExecutionBook::new().to_snapshot();
            commit.execution_index_after.clear();
            commit.source_execution_index_after.clear();
            commit.state_hash_after = forged_hash;
        });

        let error = match AuthorityStore::open(directory.path()) {
            Ok(_) => panic!("forged execution/projection cross-link must not reopen"),
            Err(error) => error,
        };
        assert_eq!(error.code(), AuthorityStoreErrorCode::CorruptWal);
        assert!(!error.to_string().contains("forged-auto"));
    }

    #[test]
    fn test_authority_wal_rejects_active_binding_authority_fact_forgery() {
        let directory = tempfile::tempdir().unwrap();
        let mut store = AuthorityStore::open(directory.path()).unwrap();
        let shadow = CapabilityRuntime::from_parts("shadow", BUILTIN_MANIFEST_JSON).unwrap();
        activate_test_policy(&mut store, &shadow);
        let auto = command(
            "forged-active-binding",
            "app.clear",
            serde_json::json!({}),
            "app:forged-binding",
            crate::capability::PI_LOOPBACK_PRINCIPAL,
        );
        store
            .commit_gated_command(&store.fence(), auto.clone(), shadow.plan(auto).unwrap())
            .unwrap();
        assert!(store.state().pi_outbox.is_empty());
        assert_eq!(store.state().execution_book.outbox.len(), 1);

        let forged_manifest = "f".repeat(64);
        let mut forged_state = store.state().clone();
        forged_state.execution_book.outbox[0].binding.manifest_hash = forged_manifest.clone();
        ExecutionBook::try_from_snapshot(forged_state.execution_book.clone()).unwrap();
        let forged_hash = hash_serialized(&forged_state).unwrap();
        let wal = fs::read(directory.path().join(AUTHORITY_WAL_FILE)).unwrap();
        let last_commit = decoded_commits(&wal).len() - 1;
        drop(store);
        rewrite_wal_commit(directory.path(), last_commit, |commit| {
            commit.execution_book_after.outbox[0].binding.manifest_hash = forged_manifest;
            commit.state_hash_after = forged_hash;
        });

        let error = match AuthorityStore::open(directory.path()) {
            Ok(_) => panic!("forged active binding authority facts must not reopen"),
            Err(error) => error,
        };
        assert_eq!(error.code(), AuthorityStoreErrorCode::CorruptWal);
        assert!(!error.to_string().contains("forged-active-binding"));
    }

    #[test]
    fn test_authority_wal_rejects_profile_watermark_regression() {
        let directory = tempfile::tempdir().unwrap();
        let mut store = AuthorityStore::open(directory.path()).unwrap();
        let shadow = CapabilityRuntime::from_parts("shadow", BUILTIN_MANIFEST_JSON).unwrap();
        activate_test_policy(&mut store, &shadow);
        store
            .activate_policy(
                &store.fence(),
                PolicyActivation {
                    profile: GateProfile::Observe,
                    manifest_hash: shadow.manifest_hash().into(),
                },
                |_| unreachable!("the watermark fixture has no parked bindings"),
            )
            .unwrap();
        assert_eq!(store.state().profile_watermark, Some(GateProfile::Shadow));
        assert_eq!(
            store.state().policy_activation.as_ref().unwrap().profile,
            GateProfile::Observe
        );

        let mut forged_state = store.state().clone();
        forged_state.profile_watermark = Some(GateProfile::Observe);
        let forged_hash = hash_serialized(&forged_state).unwrap();
        let wal = fs::read(directory.path().join(AUTHORITY_WAL_FILE)).unwrap();
        let last_commit = decoded_commits(&wal).len() - 1;
        drop(store);
        rewrite_wal_commit(directory.path(), last_commit, |commit| {
            commit.profile_watermark_after = Some(GateProfile::Observe);
            commit.state_hash_after = forged_hash;
        });

        let error = match AuthorityStore::open(directory.path()) {
            Ok(_) => panic!("profile watermark regression must not reopen"),
            Err(error) => error,
        };
        assert_eq!(error.code(), AuthorityStoreErrorCode::CorruptWal);
    }

    #[test]
    fn test_authority_wal_rejects_enforce_watermark_with_shadow_activation() {
        let directory = tempfile::tempdir().unwrap();
        let mut store = AuthorityStore::open(directory.path()).unwrap();
        let shadow = CapabilityRuntime::from_parts("shadow", BUILTIN_MANIFEST_JSON).unwrap();
        activate_test_policy(&mut store, &shadow);
        assert_eq!(store.state().profile_watermark, Some(GateProfile::Shadow));
        assert_eq!(
            store.state().policy_activation.as_ref().unwrap().profile,
            GateProfile::Shadow
        );

        let mut forged_state = store.state().clone();
        forged_state.profile_watermark = Some(GateProfile::Enforce);
        let forged_hash = hash_serialized(&forged_state).unwrap();
        let wal = fs::read(directory.path().join(AUTHORITY_WAL_FILE)).unwrap();
        let last_commit = decoded_commits(&wal).len() - 1;
        drop(store);
        rewrite_wal_commit(directory.path(), last_commit, |commit| {
            commit.profile_watermark_after = Some(GateProfile::Enforce);
            commit.state_hash_after = forged_hash;
        });

        let error = match AuthorityStore::open(directory.path()) {
            Ok(_) => panic!("enforce watermark with Shadow activation must not reopen"),
            Err(error) => error,
        };
        assert_eq!(error.code(), AuthorityStoreErrorCode::CorruptWal);
    }

    #[test]
    fn test_authority_candidate_rejects_unbound_pi_enqueue() {
        let directory = tempfile::tempdir().unwrap();
        let mut store = AuthorityStore::open(directory.path()).unwrap();
        let raw = raw_item(1);
        let principal = Principal {
            id: "transport:makepad-host:authority-test".into(),
        };
        let mut candidate = next_candidate(store.state(), 1);
        candidate
            .pi_outbox_ops
            .push(PiOutboxOp::Enqueue(PiOutboxEntry {
                delivery_id: raw.ingress_id.clone(),
                event_id: raw.ingress_id.clone(),
                execution_id: None,
                source_event_id: None,
                body: independently_encoded_body(&raw, &principal),
            }));
        let state_before = store.state().clone();
        let wal_before = fs::read(directory.path().join(AUTHORITY_WAL_FILE)).unwrap();

        let error = store
            .commit_candidate(&store.fence(), candidate)
            .unwrap_err();
        assert_eq!(error.code(), AuthorityStoreErrorCode::InvalidCandidate);
        assert_eq!(store.state(), &state_before);
        assert_eq!(
            fs::read(directory.path().join(AUTHORITY_WAL_FILE)).unwrap(),
            wal_before
        );
    }

    #[test]
    fn test_ingress_command_source_id_is_domain_separated_and_unique() {
        let principal = Principal {
            id: "transport:makepad-host:source-id".into(),
        };
        let accepted = |mut raw: RawIngressItem, ingress_id: &str| {
            raw.ingress_id = ingress_id.into();
            let transition =
                plan_ingress(&IngressState::default(), principal.clone(), raw).unwrap();
            match transition.terminal_facts.into_iter().next().unwrap() {
                IngressTerminalFact::Accepted(accepted) => accepted,
                other => panic!("source-ID fixture must be accepted, got {other:?}"),
            }
        };
        let first = accepted(raw_item(1), "event-1");
        let second = accepted(raw_item(1), "event-2");

        assert_eq!(
            ingress_command_source_id(&first),
            "ingress-command:d4776d9c3c0219184dc44fcddf70cee45c0fbe93d1f0c0a1a007215707ff35ac"
        );
        assert_ne!(
            ingress_command_source_id(&first),
            ingress_command_source_id(&second)
        );
    }

    #[test]
    fn test_observe_plans_are_rejected_before_authority() {
        let observe = CapabilityRuntime::from_parts("observe", BUILTIN_MANIFEST_JSON).unwrap();
        let commands = [
            command(
                "observe-read",
                "host.debug.widget_dump",
                serde_json::json!({"params": "{}"}),
                "app:observe",
                crate::capability::PI_LOOPBACK_PRINCIPAL,
            ),
            command(
                "observe-auto",
                "app.clear",
                serde_json::json!({}),
                "app:observe",
                crate::capability::PI_LOOPBACK_PRINCIPAL,
            ),
            command(
                "observe-park",
                "agent.ask",
                serde_json::json!({"message": "observe"}),
                "app:observe",
                "transport:makepad-host:observe",
            ),
        ];
        for command in commands {
            let error = persisted_gate_plan(observe.plan(command).unwrap()).unwrap_err();
            assert_eq!(error.code(), AuthorityStoreErrorCode::InvalidCandidate);
        }

        let directory = tempfile::tempdir().unwrap();
        let mut store = AuthorityStore::open(directory.path()).unwrap();
        activate_test_policy(&mut store, &observe);
        let state_before = store.state().clone();
        let wal_before = fs::read(directory.path().join(AUTHORITY_WAL_FILE)).unwrap();

        let direct = command(
            "observe-direct",
            "app.clear",
            serde_json::json!({}),
            "app:observe",
            crate::capability::PI_LOOPBACK_PRINCIPAL,
        );
        let error = store
            .commit_gated_command(
                &store.fence(),
                direct.clone(),
                observe.plan(direct).unwrap(),
            )
            .unwrap_err();
        assert_eq!(error.code(), AuthorityStoreErrorCode::InvalidCandidate);

        let error = store
            .commit_gated_ingress(
                &store.fence(),
                Principal {
                    id: "transport:makepad-host:observe".into(),
                },
                raw_item(1),
                |accepted| {
                    observe
                        .plan(crate::ingress::command_from_accepted_for_test(accepted))
                        .map_err(|error| {
                            AuthorityStoreError::new(
                                AuthorityStoreErrorCode::InvalidCandidate,
                                Some("gate.plan"),
                                error.to_string(),
                            )
                        })
                },
            )
            .unwrap_err();
        assert_eq!(error.code(), AuthorityStoreErrorCode::InvalidCandidate);
        assert_eq!(store.state(), &state_before);
        assert_eq!(
            fs::read(directory.path().join(AUTHORITY_WAL_FILE)).unwrap(),
            wal_before
        );
        assert!(store.state().projection.commands.is_empty());
        assert!(store.state().projection.gates.is_empty());
        assert!(store.state().projection.executions.is_empty());
        assert!(store.state().execution_book.ledger.is_empty());
        assert!(store.state().execution_book.outbox.is_empty());
        assert!(store.state().pi_outbox.is_empty());
    }
    #[test]
    fn test_authority_store_v3_foundation_rejects_legacy_and_invalid_execution_snapshot() {
        let legacy_directory = tempfile::tempdir().unwrap();
        drop(AuthorityStore::open(legacy_directory.path()).unwrap());
        let mut legacy = decode_single_wal_value(legacy_directory.path());
        assert_eq!(legacy["schema_version"], 3);
        assert_eq!(legacy["reducer_version"], RUNTIME_REDUCER_VERSION);
        assert!(legacy.get("execution_book_after").is_some());
        assert!(legacy.get("execution_ledger_ops").is_none());
        assert!(legacy.get("execution_outbox_ops").is_none());
        legacy["schema_version"] = serde_json::json!(2);
        write_single_wal_value(legacy_directory.path(), &legacy);
        let legacy_before = fs::read(legacy_directory.path().join(AUTHORITY_WAL_FILE)).unwrap();

        let legacy_error = AuthorityStore::open(legacy_directory.path()).unwrap_err();
        assert_eq!(
            legacy_error.code(),
            AuthorityStoreErrorCode::UnsupportedVersion
        );
        assert_eq!(
            fs::read(legacy_directory.path().join(AUTHORITY_WAL_FILE)).unwrap(),
            legacy_before,
            "opening a legacy store must not rewrite or truncate its WAL"
        );

        let legacy_reducer_directory = tempfile::tempdir().unwrap();
        drop(AuthorityStore::open(legacy_reducer_directory.path()).unwrap());
        let mut legacy_reducer = decode_single_wal_value(legacy_reducer_directory.path());
        assert_eq!(legacy_reducer["schema_version"], 3);
        assert_eq!(legacy_reducer["reducer_version"], RUNTIME_REDUCER_VERSION);
        legacy_reducer["reducer_version"] = serde_json::json!(1);
        write_single_wal_value(legacy_reducer_directory.path(), &legacy_reducer);
        let legacy_reducer_before =
            fs::read(legacy_reducer_directory.path().join(AUTHORITY_WAL_FILE)).unwrap();

        let legacy_reducer_error =
            AuthorityStore::open(legacy_reducer_directory.path()).unwrap_err();
        assert_eq!(
            legacy_reducer_error.code(),
            AuthorityStoreErrorCode::UnsupportedVersion
        );
        assert_eq!(
            fs::read(legacy_reducer_directory.path().join(AUTHORITY_WAL_FILE)).unwrap(),
            legacy_reducer_before,
            "opening a reducer-V1 store must not rewrite or truncate its WAL"
        );

        let invalid_directory = tempfile::tempdir().unwrap();
        drop(AuthorityStore::open(invalid_directory.path()).unwrap());
        let mut invalid = decode_single_wal_value(invalid_directory.path());
        let raw_value = "raw-invalid-execution-value-must-stay-redacted";
        invalid["execution_book_after"]["ledger"] = serde_json::json!([{
            "schema_version": 1,
            "execution_id": raw_value,
            "source_event_id": "source:invalid",
            "intent_hash": "a".repeat(64),
            "state": "Requested",
            "executor_kind": "RuntimeMutation",
            "retry_class": "ReplaySafe",
            "result_ref": null,
            "code": null,
        }]);
        write_single_wal_value(invalid_directory.path(), &invalid);

        let invalid_error = AuthorityStore::open(invalid_directory.path()).unwrap_err();
        assert_eq!(invalid_error.code(), AuthorityStoreErrorCode::CorruptWal);
        assert!(
            !invalid_error.to_string().contains(raw_value),
            "execution snapshot failures must not expose raw persisted values"
        );

        let invalid_enum_directory = tempfile::tempdir().unwrap();
        drop(AuthorityStore::open(invalid_enum_directory.path()).unwrap());
        let mut invalid_enum = decode_single_wal_value(invalid_enum_directory.path());
        let raw_enum = "raw-secret-executor-kind-must-stay-redacted";
        invalid_enum["execution_book_after"]["ledger"] = serde_json::json!([{
            "schema_version": 1,
            "execution_id": format!("execution:{}", "b".repeat(64)),
            "source_event_id": "source:invalid-enum",
            "intent_hash": "a".repeat(64),
            "state": "Requested",
            "executor_kind": raw_enum,
            "retry_class": "ReplaySafe",
            "result_ref": null,
            "code": null,
        }]);
        write_single_wal_value(invalid_enum_directory.path(), &invalid_enum);

        let invalid_enum_error = AuthorityStore::open(invalid_enum_directory.path()).unwrap_err();
        assert_eq!(
            invalid_enum_error.code(),
            AuthorityStoreErrorCode::CorruptWal
        );
        assert!(
            !invalid_enum_error.to_string().contains(raw_enum),
            "WAL schema failures must not expose raw persisted enum values"
        );

        let invalid_snapshot_directory = tempfile::tempdir().unwrap();
        let mut invalid_snapshot_store =
            AuthorityStore::open(invalid_snapshot_directory.path()).unwrap();
        let invalid_snapshot_fence = invalid_snapshot_store.fence();
        invalid_snapshot_store
            .checkpoint(&invalid_snapshot_fence)
            .unwrap();
        drop(invalid_snapshot_store);
        let snapshot_path = invalid_snapshot_directory
            .path()
            .join(AUTHORITY_SNAPSHOT_FILE);
        let mut invalid_snapshot: serde_json::Value =
            serde_json::from_slice(&fs::read(&snapshot_path).unwrap()).unwrap();
        let raw_snapshot_enum = "raw-secret-retry-class-must-stay-redacted";
        invalid_snapshot["state"]["execution_book"]["ledger"] = serde_json::json!([{
            "schema_version": 1,
            "execution_id": format!("execution:{}", "c".repeat(64)),
            "source_event_id": "source:invalid-snapshot-enum",
            "intent_hash": "d".repeat(64),
            "state": "Requested",
            "executor_kind": "RuntimeMutation",
            "retry_class": raw_snapshot_enum,
            "result_ref": null,
            "code": null,
        }]);
        fs::write(&snapshot_path, canonical_json(&invalid_snapshot)).unwrap();

        let invalid_snapshot_error =
            AuthorityStore::open(invalid_snapshot_directory.path()).unwrap_err();
        assert_eq!(
            invalid_snapshot_error.code(),
            AuthorityStoreErrorCode::CorruptSnapshot
        );
        assert!(
            !invalid_snapshot_error
                .to_string()
                .contains(raw_snapshot_enum),
            "Authority snapshot schema failures must not expose raw persisted enum values"
        );
    }

    #[test]
    fn test_authority_wal_frame_round_trip_and_partial_tail() {
        let directory = tempfile::tempdir().unwrap();
        let store = AuthorityStore::open(directory.path()).expect("new store must open");

        let bytes = fs::read(directory.path().join(AUTHORITY_WAL_FILE)).unwrap();
        assert_eq!(&bytes[..WAL_MAGIC.len()], WAL_MAGIC);
        let payload_len = u64::from_le_bytes(
            bytes[WAL_MAGIC.len()..WAL_MAGIC.len() + 8]
                .try_into()
                .unwrap(),
        ) as usize;
        let payload_start = WAL_MAGIC.len() + 8;
        let payload_end = payload_start + payload_len;
        let payload = &bytes[payload_start..payload_end];
        let decoded: AuthorityCommitV2 = serde_json::from_slice(payload).unwrap();
        assert_eq!(canonical_json_bytes(&decoded).unwrap(), payload);
        assert_eq!(
            &bytes[payload_end..payload_end + 32],
            blake3::hash(payload).as_bytes()
        );
        assert_eq!(&bytes[payload_end + 32..], WAL_COMMIT_MARKER);
        assert_eq!(decoded.generation, 0);
        assert_eq!(decoded.head_log_seq, 0);

        assert_eq!(
            store.test_io_trace(),
            &[
                "prefix_write",
                "prepare_sync",
                "marker_write",
                "commit_sync",
                "memory_install",
                "directory_sync",
            ]
        );
        let durable_len = bytes.len();
        drop(store);

        OpenOptions::new()
            .append(true)
            .open(directory.path().join(AUTHORITY_WAL_FILE))
            .unwrap()
            .write_all(&WAL_MAGIC[..3])
            .unwrap();
        let reopened = AuthorityStore::open(directory.path()).expect("partial tail is recoverable");
        assert_eq!(
            fs::metadata(directory.path().join(AUTHORITY_WAL_FILE))
                .unwrap()
                .len() as usize,
            durable_len
        );
        assert_eq!(reopened.state().generation, 0);
        drop(reopened);

        let wal_path = directory.path().join(AUTHORITY_WAL_FILE);
        let mut corrupt = fs::read(&wal_path).unwrap();
        corrupt[payload_end] ^= 0x80;
        fs::write(&wal_path, &corrupt).unwrap();
        let before = fs::read(&wal_path).unwrap();
        let error = AuthorityStore::open(directory.path()).unwrap_err();
        assert_eq!(error.code(), AuthorityStoreErrorCode::CorruptWal);
        assert_eq!(fs::read(&wal_path).unwrap(), before);
    }

    #[test]
    fn test_authority_lock_is_exclusive() {
        let directory = tempfile::tempdir().unwrap();
        let first = AuthorityStore::open(directory.path()).expect("first writer must lock");
        let wal_before = fs::read(directory.path().join(AUTHORITY_WAL_FILE)).unwrap();

        let error = AuthorityStore::open(directory.path()).unwrap_err();
        assert_eq!(error.code(), AuthorityStoreErrorCode::Locked);
        assert_eq!(
            fs::read(directory.path().join(AUTHORITY_WAL_FILE)).unwrap(),
            wal_before
        );

        let first_epoch = first.fence().writer_epoch.clone();
        let store_id = first.fence().store_id.clone();
        drop(first);

        let reopened = AuthorityStore::open(directory.path()).expect("drop must release lock");
        assert_eq!(reopened.fence().store_id, store_id);
        assert_ne!(reopened.fence().writer_epoch, first_epoch);
    }

    #[test]
    fn test_authority_wal_declared_length_cannot_hide_committed_frame() {
        let directory = tempfile::tempdir().unwrap();
        drop(AuthorityStore::open(directory.path()).unwrap());
        let wal_path = directory.path().join(AUTHORITY_WAL_FILE);
        let mut bytes = fs::read(&wal_path).unwrap();
        let length_offset = WAL_MAGIC.len();
        let original_length =
            u64::from_le_bytes(bytes[length_offset..length_offset + 8].try_into().unwrap());
        bytes[length_offset..length_offset + 8]
            .copy_from_slice(&(original_length + 4096).to_le_bytes());
        fs::write(&wal_path, &bytes).unwrap();

        let error = AuthorityStore::open(directory.path()).unwrap_err();
        assert_eq!(error.code(), AuthorityStoreErrorCode::CorruptWal);
        assert_eq!(
            fs::read(&wal_path).unwrap(),
            bytes,
            "a complete committed frame must never be repaired as a partial tail"
        );
    }

    #[test]
    fn test_authority_genesis_must_be_exactly_empty() {
        let directory = tempfile::tempdir().unwrap();
        let mut store = AuthorityStore::open(directory.path()).unwrap();
        let candidate = next_candidate(store.state(), 1);
        store.commit_candidate(&store.fence(), candidate).unwrap();
        let mut malicious_state = store.state().clone();
        malicious_state.generation = 0;
        drop(store);

        let wal_path = directory.path().join(AUTHORITY_WAL_FILE);
        let commits = decoded_commits(&fs::read(&wal_path).unwrap());
        let mut malicious_genesis = commits[1].clone();
        malicious_genesis.generation = 0;
        malicious_genesis.previous_commit_hash = GENESIS_PREVIOUS_HASH.into();
        malicious_genesis.state_hash_before = GENESIS_PREVIOUS_HASH.into();
        malicious_genesis.state_hash_after = hash_serialized(&malicious_state).unwrap();
        let malicious_bytes = encode_frame(&malicious_genesis);
        fs::write(&wal_path, &malicious_bytes).unwrap();

        let error = AuthorityStore::open(directory.path()).unwrap_err();
        assert_eq!(error.code(), AuthorityStoreErrorCode::CorruptWal);
        assert_eq!(fs::read(&wal_path).unwrap(), malicious_bytes);
    }

    #[test]
    fn test_authority_store_journal_snapshot_recovery_contract() {
        let orphan_snapshot = tempfile::tempdir().unwrap();
        fs::write(
            orphan_snapshot.path().join(AUTHORITY_SNAPSHOT_FILE),
            b"{orphan-snapshot",
        )
        .unwrap();
        assert!(AuthorityStore::open(orphan_snapshot.path()).is_err());
        assert!(!orphan_snapshot.path().join(AUTHORITY_WAL_FILE).exists());

        let interrupted_only = tempfile::tempdir().unwrap();
        fs::write(
            interrupted_only.path().join(AUTHORITY_SNAPSHOT_TEMP_FILE),
            b"ignored interrupted checkpoint",
        )
        .unwrap();
        assert_eq!(
            AuthorityStore::open(interrupted_only.path())
                .unwrap()
                .state()
                .generation,
            0
        );

        let directory = tempfile::tempdir().unwrap();
        let mut store = AuthorityStore::open(directory.path()).unwrap();
        let first = next_candidate(store.state(), 1);
        store.commit_candidate(&store.fence(), first).unwrap();
        store.checkpoint(&store.fence()).unwrap();
        let snapshot_after_one: AuthoritySnapshotV2 = serde_json::from_slice(
            &fs::read(directory.path().join(AUTHORITY_SNAPSHOT_FILE)).unwrap(),
        )
        .unwrap();
        let second = next_candidate(store.state(), 2);
        store.commit_candidate(&store.fence(), second).unwrap();
        let expected_state = store.state().clone();
        let expected_head = store.head_commit_hash.clone();
        let durable_len = store.wal_offset;
        drop(store);

        fs::write(
            directory.path().join(AUTHORITY_SNAPSHOT_TEMP_FILE),
            b"ignored interrupted checkpoint",
        )
        .unwrap();
        OpenOptions::new()
            .append(true)
            .open(directory.path().join(AUTHORITY_WAL_FILE))
            .unwrap()
            .write_all(&WAL_MAGIC[..5])
            .unwrap();
        let recovered = AuthorityStore::open(directory.path()).unwrap();
        assert_eq!(recovered.state(), &expected_state);
        assert_eq!(recovered.head_commit_hash, expected_head);
        assert_eq!(recovered.wal_offset, durable_len);
        assert_eq!(
            recovered.test_semantic_replay_generations(),
            &[2],
            "recovery must hydrate generation 1 from the snapshot and semantically apply only the suffix"
        );
        assert_eq!(
            fs::metadata(directory.path().join(AUTHORITY_WAL_FILE))
                .unwrap()
                .len(),
            durable_len
        );
        drop(recovered);

        let wal_mutations: Vec<Box<dyn Fn(&mut AuthorityCommitV2)>> = vec![
            Box::new(|commit| commit.previous_commit_hash = "f".repeat(64)),
            Box::new(|commit| commit.generation += 7),
            Box::new(|commit| commit.head_log_seq += 1),
            Box::new(|commit| commit.state_hash_before = "e".repeat(64)),
            Box::new(|commit| commit.state_hash_after = "d".repeat(64)),
            Box::new(|commit| commit.reducer_version += 1),
        ];
        for mutate in wal_mutations {
            let copy = clone_store_directory(directory.path());
            fs::remove_file(copy.path().join(AUTHORITY_SNAPSHOT_FILE)).unwrap();
            rewrite_wal_commit(copy.path(), 2, mutate);
            let before = fs::read(copy.path().join(AUTHORITY_WAL_FILE)).unwrap();
            assert!(AuthorityStore::open(copy.path()).is_err());
            assert_eq!(
                fs::read(copy.path().join(AUTHORITY_WAL_FILE)).unwrap(),
                before
            );
        }

        for corrupt_checksum in [false, true] {
            let copy = clone_store_directory(directory.path());
            fs::remove_file(copy.path().join(AUTHORITY_SNAPSHOT_FILE)).unwrap();
            let wal_path = copy.path().join(AUTHORITY_WAL_FILE);
            let mut bytes = fs::read(&wal_path).unwrap();
            let index = if corrupt_checksum {
                bytes.len() - WAL_COMMIT_MARKER.len() - 1
            } else {
                WAL_MAGIC.len() + 8
            };
            bytes[index] ^= 0x20;
            fs::write(&wal_path, &bytes).unwrap();
            assert!(AuthorityStore::open(copy.path()).is_err());
            assert_eq!(fs::read(&wal_path).unwrap(), bytes);
        }

        let mut snapshot_mutations: Vec<Box<dyn Fn(&mut AuthoritySnapshotV2)>> = vec![
            Box::new(|snapshot| snapshot.reducer_version += 1),
            Box::new(|snapshot| snapshot.generation += 1),
            Box::new(|snapshot| snapshot.head_log_seq += 1),
            Box::new(|snapshot| snapshot.wal_offset += 1),
            Box::new(|snapshot| snapshot.head_commit_hash = "c".repeat(64)),
            Box::new(|snapshot| snapshot.state.projection.head_log_seq += 1),
        ];
        for mutate in snapshot_mutations.drain(..) {
            let copy = clone_store_directory(directory.path());
            let mut snapshot = snapshot_after_one.clone();
            mutate(&mut snapshot);
            recompute_snapshot_checksum(&mut snapshot);
            write_snapshot(copy.path(), &snapshot);
            let wal_before = fs::read(copy.path().join(AUTHORITY_WAL_FILE)).unwrap();
            let snapshot_before = fs::read(copy.path().join(AUTHORITY_SNAPSHOT_FILE)).unwrap();
            assert!(AuthorityStore::open(copy.path()).is_err());
            assert_eq!(
                fs::read(copy.path().join(AUTHORITY_WAL_FILE)).unwrap(),
                wal_before
            );
            assert_eq!(
                fs::read(copy.path().join(AUTHORITY_SNAPSHOT_FILE)).unwrap(),
                snapshot_before
            );
        }

        let corrupt_snapshot = clone_store_directory(directory.path());
        fs::write(
            corrupt_snapshot.path().join(AUTHORITY_SNAPSHOT_FILE),
            b"{not-json",
        )
        .unwrap();
        assert!(AuthorityStore::open(corrupt_snapshot.path()).is_err());

        let checksum_copy = clone_store_directory(directory.path());
        let mut snapshot = snapshot_after_one;
        snapshot.checksum = "b".repeat(64);
        write_snapshot(checksum_copy.path(), &snapshot);
        assert!(AuthorityStore::open(checksum_copy.path()).is_err());

        for fault in [
            TestIoFault::Encode,
            TestIoFault::PrefixWrite,
            TestIoFault::PrefixPartialWrite,
            TestIoFault::PrepareSync,
        ] {
            let fault_directory = tempfile::tempdir().unwrap();
            let mut faulted = AuthorityStore::open(fault_directory.path()).unwrap();
            let before_state = faulted.state().clone();
            let before_bytes = fs::read(fault_directory.path().join(AUTHORITY_WAL_FILE)).unwrap();
            let candidate = next_candidate(faulted.state(), 1);
            faulted.test_inject_io_fault(fault);
            assert!(
                faulted
                    .commit_candidate(&faulted.fence(), candidate.clone())
                    .is_err()
            );
            assert_eq!(faulted.state(), &before_state);
            assert_eq!(
                fs::read(fault_directory.path().join(AUTHORITY_WAL_FILE)).unwrap(),
                before_bytes
            );
            faulted
                .commit_candidate(&faulted.fence(), candidate)
                .expect("a proven rollback keeps the writer usable");
        }

        let rollback_directory = tempfile::tempdir().unwrap();
        let mut rollback_failed = AuthorityStore::open(rollback_directory.path()).unwrap();
        let candidate = next_candidate(rollback_failed.state(), 1);
        rollback_failed.test_inject_io_fault(TestIoFault::PrepareSyncRollbackSync);
        assert!(
            rollback_failed
                .commit_candidate(&rollback_failed.fence(), candidate.clone())
                .is_err()
        );
        assert_eq!(
            rollback_failed
                .commit_candidate(&rollback_failed.fence(), candidate)
                .unwrap_err()
                .code(),
            AuthorityStoreErrorCode::Poisoned
        );
        drop(rollback_failed);
        assert_eq!(
            AuthorityStore::open(rollback_directory.path())
                .unwrap()
                .state()
                .generation,
            0
        );

        for (fault, expected_generation) in [
            (TestIoFault::MarkerPartialWrite, 0),
            (TestIoFault::MarkerSync, 1),
        ] {
            let fault_directory = tempfile::tempdir().unwrap();
            let mut faulted = AuthorityStore::open(fault_directory.path()).unwrap();
            let before_state = faulted.state().clone();
            let candidate = next_candidate(faulted.state(), 1);
            faulted.test_inject_io_fault(fault);
            assert_eq!(
                faulted
                    .commit_candidate(&faulted.fence(), candidate.clone())
                    .unwrap_err()
                    .code(),
                AuthorityStoreErrorCode::Indeterminate
            );
            assert_eq!(faulted.state(), &before_state);
            assert_eq!(
                faulted
                    .commit_candidate(&faulted.fence(), candidate)
                    .unwrap_err()
                    .code(),
                AuthorityStoreErrorCode::Poisoned
            );
            drop(faulted);
            assert_eq!(
                AuthorityStore::open(fault_directory.path())
                    .unwrap()
                    .state()
                    .generation,
                expected_generation
            );
        }
    }

    #[test]
    fn test_authority_store_single_writer_lock_and_fencing() {
        let directory = tempfile::tempdir().unwrap();
        let mut writer_a = AuthorityStore::open(directory.path()).unwrap();
        let epoch_a = writer_a.fence().writer_epoch;
        let candidate = next_candidate(writer_a.state(), 1);
        writer_a
            .commit_candidate(&writer_a.fence(), candidate)
            .unwrap();
        assert_eq!(writer_a.state().generation, 1);

        let wal_path = directory.path().join(AUTHORITY_WAL_FILE);
        let committed_bytes = fs::read(&wal_path).unwrap();
        assert_eq!(
            AuthorityStore::open(directory.path()).unwrap_err().code(),
            AuthorityStoreErrorCode::Locked
        );
        assert_eq!(fs::read(&wal_path).unwrap(), committed_bytes);

        let no_op = AuthorityCommitCandidate::unchanged(writer_a.state());
        assert_eq!(
            writer_a
                .commit_candidate(&writer_a.fence(), no_op)
                .unwrap_err()
                .code(),
            AuthorityStoreErrorCode::NoOp
        );
        assert_eq!(fs::read(&wal_path).unwrap(), committed_bytes);

        let mut forbidden_execution = next_candidate(writer_a.state(), 2);
        forbidden_execution.execution_book_after.schema_version += 1;
        assert_eq!(
            writer_a
                .commit_candidate(&writer_a.fence(), forbidden_execution)
                .unwrap_err()
                .code(),
            AuthorityStoreErrorCode::InvalidCandidate
        );
        assert!(writer_a.state().execution_book.ledger.is_empty());
        assert!(writer_a.state().execution_book.outbox.is_empty());
        assert_eq!(fs::read(&wal_path).unwrap(), committed_bytes);

        let next = next_candidate(writer_a.state(), 2);
        let invalid_fences = [
            WriterFence {
                store_id: Uuid::new_v4().to_string(),
                writer_epoch: writer_a.writer_epoch.clone(),
                expected_generation: 1,
            },
            WriterFence {
                store_id: writer_a.state().store_id.clone(),
                writer_epoch: Uuid::new_v4().to_string(),
                expected_generation: 1,
            },
            WriterFence {
                store_id: writer_a.state().store_id.clone(),
                writer_epoch: writer_a.writer_epoch.clone(),
                expected_generation: 0,
            },
        ];
        for fence in invalid_fences {
            assert_eq!(
                writer_a
                    .commit_candidate(&fence, next.clone())
                    .unwrap_err()
                    .code(),
                AuthorityStoreErrorCode::Fenced
            );
            assert_eq!(fs::read(&wal_path).unwrap(), committed_bytes);
        }
        drop(writer_a);

        let mut writer_c = AuthorityStore::open(directory.path()).unwrap();
        assert_eq!(writer_c.state().generation, 1);
        assert_ne!(writer_c.writer_epoch, epoch_a);
        let prior_epoch_fence = WriterFence {
            store_id: writer_c.state().store_id.clone(),
            writer_epoch: epoch_a,
            expected_generation: 1,
        };
        let candidate = next_candidate(writer_c.state(), 2);
        assert_eq!(
            writer_c
                .commit_candidate(&prior_epoch_fence, candidate.clone())
                .unwrap_err()
                .code(),
            AuthorityStoreErrorCode::Fenced
        );
        assert_eq!(fs::read(&wal_path).unwrap(), committed_bytes);

        writer_c
            .commit_candidate(&writer_c.fence(), candidate)
            .unwrap();
        assert_eq!(writer_c.state().generation, 2);
        assert_eq!(writer_c.state().head_log_seq(), 2);
        drop(writer_c);
        assert_eq!(
            AuthorityStore::open(directory.path())
                .unwrap()
                .state()
                .generation,
            2
        );
    }

    #[test]
    fn test_authority_store_ingress_commit_is_atomic_and_idempotent() {
        let directory = tempfile::tempdir().unwrap();
        let mut store = AuthorityStore::open(directory.path()).unwrap();
        let principal = Principal {
            id: "transport:makepad-host:authority-test".into(),
        };

        let buffered = store
            .commit_ingress(&store.fence(), principal.clone(), raw_item(3))
            .expect("sequence 3 must durably buffer");
        assert!(buffered.committed);
        assert!(buffered.appended_event_ids.is_empty());
        assert_eq!(store.state().generation, 1);
        assert_eq!(store.state().head_log_seq(), 0);
        assert_eq!(
            store.state().ack_cursors[&principal.id]["makepad-host:authority-test"],
            0
        );
        assert!(store.state().pi_outbox.is_empty());
        drop(store);

        let mut store = AuthorityStore::open(directory.path()).unwrap();
        assert_eq!(store.state().generation, 1, "buffered state must recover");
        let accepted = store
            .commit_ingress(&store.fence(), principal.clone(), raw_item(1))
            .expect("sequence 1 must commit");
        assert_eq!(accepted.appended_event_ids, ["event-1"]);
        assert_eq!(store.state().generation, 2);
        assert_eq!(store.state().head_log_seq(), 1);
        assert_eq!(
            store.state().ack_cursors[&principal.id]["makepad-host:authority-test"],
            1
        );
        assert!(
            store.state().pi_outbox.is_empty(),
            "legacy accepted ingress no longer enqueues Pi before a capability decision"
        );

        let rejected_secret = "REJECTED-RAW-MUST-NOT-BE-PERSISTED";
        let mut invalid_two = raw_item(2);
        invalid_two.payload_json = format!("{{{rejected_secret}");
        let closed_gap = store
            .commit_ingress(&store.fence(), principal.clone(), invalid_two)
            .expect("rejected sequence 2 must close the gap atomically");
        assert_eq!(closed_gap.appended_event_ids, ["event-2", "event-3"]);
        assert_eq!(store.state().generation, 3);
        assert_eq!(store.state().head_log_seq(), 3);
        assert_eq!(
            store.state().ack_cursors[&principal.id]["makepad-host:authority-test"],
            3
        );
        assert_eq!(
            store
                .state()
                .runtime_events
                .iter()
                .map(|event| (
                    event.log_seq,
                    event.event_id.as_str(),
                    event.event_type.as_str()
                ))
                .collect::<Vec<_>>(),
            [
                (1, "event-1", "interaction.proposed"),
                (2, "event-2", "interaction.rejected"),
                (3, "event-3", "interaction.proposed"),
            ]
        );
        assert!(store.state().pi_outbox.is_empty());
        assert!(
            !fs::read(directory.path().join(AUTHORITY_WAL_FILE))
                .unwrap()
                .windows(rejected_secret.len())
                .any(|window| window == rejected_secret.as_bytes()),
            "terminal rejection must persist only redacted facts"
        );
        assert!(store.state().execution_book.ledger.is_empty());
        assert!(store.state().execution_book.outbox.is_empty());

        let generation = store.state().generation;
        let log_seq = store.state().head_log_seq();
        let outbox = store.state().pi_outbox.clone();
        let wal_before_noops = fs::read(directory.path().join(AUTHORITY_WAL_FILE)).unwrap();

        let duplicate = store
            .commit_ingress(&store.fence(), principal.clone(), raw_item(1))
            .expect("exact duplicate is a classified no-op");
        assert!(!duplicate.committed);
        assert!(matches!(
            duplicate.outcomes.as_slice(),
            [shared::cfp_lite::IngressOutcome::Duplicate { .. }]
        ));

        let mut ingress_id_conflict = raw_item(1);
        ingress_id_conflict.payload_json = r#"{"message":"different"}"#.into();
        let conflict = store
            .commit_ingress(&store.fence(), principal.clone(), ingress_id_conflict)
            .expect("same ingress ID with another fingerprint is conflict");
        assert!(!conflict.committed);
        assert!(matches!(
            conflict.outcomes.as_slice(),
            [shared::cfp_lite::IngressOutcome::Conflict { .. }]
        ));

        let mut sequence_conflict = raw_item(1);
        sequence_conflict.ingress_id = "another-event-for-sequence-1".into();
        let conflict = store
            .commit_ingress(&store.fence(), principal.clone(), sequence_conflict)
            .expect("same terminal sequence with another ID is conflict");
        assert!(!conflict.committed);

        let mut unbindable = raw_item(4);
        unbindable.producer_sequence = 0;
        assert!(matches!(
            store.commit_ingress(&store.fence(), principal.clone(), unbindable),
            Err(AuthorityIngressError::Protocol(_))
        ));
        assert_eq!(store.state().generation, generation);
        assert_eq!(store.state().head_log_seq(), log_seq);
        assert_eq!(store.state().pi_outbox, outbox);
        assert_eq!(
            fs::read(directory.path().join(AUTHORITY_WAL_FILE)).unwrap(),
            wal_before_noops,
            "duplicate, conflict, and unbindable input must not append a frame"
        );

        let expected_before_reopen = store.state().clone();
        let expected_event_ids = ["event-1", "event-2", "event-3"];
        drop(store);

        let store = AuthorityStore::open(directory.path()).unwrap();
        assert_eq!(store.state(), &expected_before_reopen);
        assert_eq!(
            store
                .state()
                .runtime_events
                .iter()
                .map(|event| event.event_id.as_str())
                .collect::<Vec<_>>(),
            expected_event_ids,
            "reopen must preserve exact ordered event IDs"
        );
        assert!(store.state().pi_outbox.is_empty());

        let commits =
            decoded_commits(&fs::read(directory.path().join(AUTHORITY_WAL_FILE)).unwrap());
        assert_eq!(
            commits
                .iter()
                .map(|commit| commit.appended_events.len())
                .collect::<Vec<_>>(),
            [0, 0, 1, 2],
            "each frame stores only its newly appended event delta"
        );
        drop(store);

        let reopened = AuthorityStore::open(directory.path()).unwrap();
        assert_eq!(reopened.state().generation, 3);
        assert_eq!(reopened.state().head_log_seq(), 3);
        assert_eq!(
            reopened
                .state()
                .runtime_events
                .iter()
                .map(|event| event.event_id.as_str())
                .collect::<Vec<_>>(),
            expected_event_ids
        );
        assert!(reopened.state().pi_outbox.is_empty());
        drop(reopened);

        let encode_directory = tempfile::tempdir().unwrap();
        let mut encode_store = AuthorityStore::open(encode_directory.path()).unwrap();
        let encode_bytes = fs::read(encode_directory.path().join(AUTHORITY_WAL_FILE)).unwrap();
        let failing_encoder: crate::ingress::EncodeFn = Arc::new(|_| {
            Err(crate::ingress::EncodeError::Injected(
                "body encode failure".into(),
            ))
        });
        assert!(matches!(
            encode_store.commit_ingress_with_encoder(
                &encode_store.fence(),
                principal.clone(),
                raw_item(1),
                &failing_encoder,
            ),
            Err(AuthorityIngressError::Encode(_))
        ));
        assert_eq!(encode_store.state().generation, 0);
        assert_eq!(
            fs::read(encode_directory.path().join(AUTHORITY_WAL_FILE)).unwrap(),
            encode_bytes,
            "body encoding fails before any WAL append"
        );

        for fault in [
            TestIoFault::Encode,
            TestIoFault::PrefixWrite,
            TestIoFault::PrefixPartialWrite,
            TestIoFault::PrepareSync,
        ] {
            let fault_directory = tempfile::tempdir().unwrap();
            let mut faulted = AuthorityStore::open(fault_directory.path()).unwrap();
            let durable_generation = faulted.state().generation;
            faulted.test_inject_io_fault(fault);
            assert!(matches!(
                faulted.commit_ingress(&faulted.fence(), principal.clone(), raw_item(1)),
                Err(AuthorityIngressError::Store(_))
            ));
            assert_eq!(faulted.state().generation, durable_generation);
            faulted
                .commit_ingress(&faulted.fence(), principal.clone(), raw_item(1))
                .expect("a proven pre-marker rollback permits exact retry");
            assert_eq!(faulted.state().generation, durable_generation + 1);
            assert_eq!(faulted.state().runtime_events.len(), 1);
        }

        for (fault, expected_generation) in [
            (TestIoFault::MarkerPartialWrite, 0),
            (TestIoFault::MarkerSync, 1),
        ] {
            let fault_directory = tempfile::tempdir().unwrap();
            let mut faulted = AuthorityStore::open(fault_directory.path()).unwrap();
            faulted.test_inject_io_fault(fault);
            assert!(matches!(
                faulted.commit_ingress(&faulted.fence(), principal.clone(), raw_item(1)),
                Err(AuthorityIngressError::Store(ref error))
                    if error.code() == AuthorityStoreErrorCode::Indeterminate
            ));
            assert_eq!(faulted.state().generation, 0);
            assert!(matches!(
                faulted.commit_ingress(&faulted.fence(), principal.clone(), raw_item(1)),
                Err(AuthorityIngressError::Store(ref error))
                    if error.code() == AuthorityStoreErrorCode::Poisoned
            ));
            drop(faulted);

            let reopened = AuthorityStore::open(fault_directory.path()).unwrap();
            assert_eq!(reopened.state().generation, expected_generation);
            assert_eq!(
                reopened.state().runtime_events.len(),
                expected_generation as usize
            );
            assert!(reopened.state().pi_outbox.is_empty());
        }
    }
}
