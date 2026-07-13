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
    ExecutionBook, ExecutionBookSnapshotV1, IngressOutcome, IngressState, IngressStateSnapshotV1,
    IngressTerminalFact, Principal, ProtocolError, RUNTIME_REDUCER_VERSION, RawIngressItem,
    RuntimeEvent, RuntimeEventBodyV2, RuntimeProjection, RuntimeProjectionSnapshotV2,
    canonical_json, plan_ingress,
};
use uuid::Uuid;

const AUTHORITY_SCHEMA_VERSION: u32 = 2;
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
    pub(crate) body: String,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
enum PiOutboxOp {
    Enqueue(PiOutboxEntry),
    Remove { delivery_id: String },
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub(crate) struct AuthorityState {
    pub(crate) store_id: String,
    pub(crate) generation: u64,
    pub(crate) ingress_state: IngressStateSnapshotV1,
    pub(crate) runtime_events: Vec<RuntimeEvent>,
    pub(crate) event_index: BTreeMap<String, u64>,
    pub(crate) ack_cursors: BTreeMap<String, BTreeMap<String, u64>>,
    pub(crate) pi_outbox: Vec<PiOutboxEntry>,
    pub(crate) execution_book: ExecutionBookSnapshotV1,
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
            pi_outbox: Vec::new(),
            execution_book: ExecutionBook::new().to_snapshot(),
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
    pi_outbox_ops: Vec<PiOutboxOp>,
    execution_book_after: ExecutionBookSnapshotV1,
    head_log_seq: u64,
    projection_after: RuntimeProjectionSnapshotV2,
}

#[derive(Clone, Debug)]
struct AuthorityCommitCandidate {
    ingress_state_after: IngressStateSnapshotV1,
    appended_events: Vec<RuntimeEvent>,
    durable_ack_cursors_after: BTreeMap<String, BTreeMap<String, u64>>,
    pi_outbox_ops: Vec<PiOutboxOp>,
    execution_book_after: ExecutionBookSnapshotV1,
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
                pi_outbox_ops: Vec::new(),
                execution_book_after: state.execution_book.clone(),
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
        let mut pi_outbox_ops = Vec::new();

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
                    let body = encoder(accepted).map_err(AuthorityIngressError::Encode)?;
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
                    pi_outbox_ops.push(PiOutboxOp::Enqueue(PiOutboxEntry {
                        delivery_id: event.event_id.clone(),
                        event_id: event.event_id.clone(),
                        body,
                    }));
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
            appended_events,
            pi_outbox_ops,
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
        self.commit_candidate(
            fence,
            AuthorityCommitCandidate {
                ingress_state_after: self.state.ingress_state.clone(),
                appended_events: Vec::new(),
                durable_ack_cursors_after: self.state.ack_cursors.clone(),
                pi_outbox_ops: vec![PiOutboxOp::Remove {
                    delivery_id: delivery_id.to_owned(),
                }],
                execution_book_after: self.state.execution_book.clone(),
            },
        )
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
        ExecutionBook::try_from_snapshot(candidate.execution_book_after.clone()).map_err(|_| {
            AuthorityStoreError::new(
                AuthorityStoreErrorCode::InvalidCandidate,
                Some("candidate.execution_book_after"),
                "candidate execution-book snapshot is invalid",
            )
        })?;
        if candidate.execution_book_after != self.state.execution_book {
            return Err(AuthorityStoreError::new(
                AuthorityStoreErrorCode::InvalidCandidate,
                Some("candidate.execution_book_after"),
                "execution mutations remain inert in the V2 foundation",
            ));
        }

        let mut next = self.state.clone();
        next.ingress_state = candidate.ingress_state_after.clone();
        next.ack_cursors = candidate.durable_ack_cursors_after.clone();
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
        apply_pi_outbox_ops(&mut next, &candidate.pi_outbox_ops).map_err(|error| {
            AuthorityStoreError::new(
                AuthorityStoreErrorCode::InvalidCandidate,
                error.field,
                error.message,
            )
        })?;
        next.execution_book = candidate.execution_book_after.clone();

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
            pi_outbox_ops: candidate.pi_outbox_ops,
            execution_book_after: candidate.execution_book_after,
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
    fn test_io_trace(&self) -> &[&'static str] {
        &self.io_trace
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
        ExecutionBook::try_from_snapshot(frame.commit.execution_book_after.clone())
            .map_err(|_| corrupt_wal("commit.execution_book_after", "invalid execution book"))?;
        if index > 0 && frame.commit.execution_book_after != previous_execution_book {
            return Err(corrupt_wal(
                "commit.execution_book_after",
                "execution mutations remain inert in the V2 foundation",
            ));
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
        apply_pi_outbox_ops(&mut pi_validation_state, &frame.commit.pi_outbox_ops)?;

        if index > 0
            && frame.commit.ingress_state_after == previous_ingress
            && frame.commit.appended_events.is_empty()
            && frame.commit.durable_ack_cursors_after == previous_acks
            && frame.commit.pi_outbox_ops.is_empty()
            && frame.commit.projection_after == previous_projection
        {
            return Err(corrupt_wal("commit", "semantic no-op commit"));
        }
        previous_hash = frame.commit_hash.clone();
        previous_state_hash = frame.commit.state_hash_after.clone();
        previous_ingress = frame.commit.ingress_state_after.clone();
        previous_acks = frame.commit.durable_ack_cursors_after.clone();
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
        || !commit.pi_outbox_ops.is_empty()
        || commit.execution_book_after != expected.execution_book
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

    apply_pi_outbox_ops(&mut next, &commit.pi_outbox_ops)?;
    ExecutionBook::try_from_snapshot(commit.execution_book_after.clone())
        .map_err(|_| corrupt_wal("commit.execution_book_after", "invalid execution book"))?;
    if previous.is_some() && commit.execution_book_after != base.execution_book {
        return Err(corrupt_wal(
            "commit.execution_book_after",
            "execution mutations remain inert in the V2 foundation",
        ));
    }
    next.execution_book = commit.execution_book_after.clone();
    if hash_serialized(&next)? != commit.state_hash_after {
        return Err(corrupt_wal(
            "commit.state_hash_after",
            "authority state hash mismatch",
        ));
    }
    if let Some(previous) = previous {
        let mut semantic_next = next.clone();
        semantic_next.generation = previous.generation;
        if semantic_next == *previous {
            return Err(corrupt_wal("commit", "semantic no-op commit"));
        }
    }
    Ok((next, projection))
}

fn apply_pi_outbox_ops(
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
        || snapshot.state.execution_book != frame.commit.execution_book_after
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
        apply_pi_outbox_ops(&mut pi_validation_state, &frame.commit.pi_outbox_ops).map_err(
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
    use std::fs::{self, OpenOptions};
    use std::io::Write;
    use std::sync::Arc;

    use super::*;
    use shared::cfp_lite::{
        ClaimedActor, IngressState, IngressTerminalFact, Principal, RawIngressItem, plan_ingress,
    };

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
        let body = crate::ingress::encode_interaction_proposed(accepted).unwrap();
        AuthorityCommitCandidate {
            ingress_state_after: transition.next_state.to_snapshot(),
            appended_events: vec![event.clone()],
            durable_ack_cursors_after: ack_cursors_from_ingress(
                &transition.next_state.to_snapshot(),
            ),
            pi_outbox_ops: vec![PiOutboxOp::Enqueue(PiOutboxEntry {
                delivery_id: event.event_id.clone(),
                event_id: event.event_id.clone(),
                body,
            })],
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

    #[test]
    fn test_authority_store_v2_foundation_rejects_legacy_and_invalid_execution_snapshot() {
        let legacy_directory = tempfile::tempdir().unwrap();
        drop(AuthorityStore::open(legacy_directory.path()).unwrap());
        let mut legacy = decode_single_wal_value(legacy_directory.path());
        assert_eq!(legacy["schema_version"], 2);
        assert_eq!(legacy["reducer_version"], 2);
        assert!(legacy.get("execution_book_after").is_some());
        assert!(legacy.get("execution_ledger_ops").is_none());
        assert!(legacy.get("execution_outbox_ops").is_none());
        legacy["schema_version"] = serde_json::json!(1);
        legacy["reducer_version"] = serde_json::json!(1);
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
        assert_eq!(legacy_reducer["schema_version"], 2);
        assert_eq!(legacy_reducer["reducer_version"], 2);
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

        let no_op = AuthorityCommitCandidate {
            ingress_state_after: writer_a.state().ingress_state.clone(),
            appended_events: Vec::new(),
            durable_ack_cursors_after: writer_a.state().ack_cursors.clone(),
            pi_outbox_ops: Vec::new(),
            execution_book_after: writer_a.state().execution_book.clone(),
        };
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
        assert_eq!(
            store
                .state()
                .pi_outbox
                .iter()
                .map(|entry| entry.delivery_id.as_str())
                .collect::<Vec<_>>(),
            ["event-1"]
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
        assert_eq!(
            store
                .state()
                .pi_outbox
                .iter()
                .map(|entry| (entry.delivery_id.as_str(), entry.event_id.as_str()))
                .collect::<Vec<_>>(),
            [("event-1", "event-1"), ("event-3", "event-3")]
        );
        for entry in &store.state().pi_outbox {
            let body: serde_json::Value = serde_json::from_str(&entry.body).unwrap();
            let expected: serde_json::Value = serde_json::from_str(&independently_encoded_body(
                &raw_item(body["producer_sequence"].as_u64().unwrap()),
                &principal,
            ))
            .unwrap();
            assert_eq!(
                body, expected,
                "typed body must match an independent schema fixture"
            );
            assert_eq!(body["type"], "interaction.proposed");
            assert_eq!(body["protocol"], "cfp-lite/0.1");
            assert_eq!(body["event_id"], entry.event_id);
            assert_eq!(body["parent_event_id"], serde_json::Value::Null);
            assert_eq!(body["transport_principal_id"], principal.id);
            assert!(body.get("payload").is_some());
            assert!(body.get("intent_hash").is_some());
        }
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

        let expected_before_removal = store.state().clone();
        let expected_event_ids = ["event-1", "event-2", "event-3"];
        let expected_delivery_ids = ["event-1", "event-3"];
        drop(store);

        let mut store = AuthorityStore::open(directory.path()).unwrap();
        assert_eq!(store.state(), &expected_before_removal);
        assert_eq!(
            store
                .state()
                .runtime_events
                .iter()
                .map(|event| event.event_id.as_str())
                .collect::<Vec<_>>(),
            expected_event_ids,
            "reopen before delivery removal must preserve exact ordered event IDs"
        );
        assert_eq!(
            store
                .state()
                .pi_outbox
                .iter()
                .map(|entry| entry.delivery_id.as_str())
                .collect::<Vec<_>>(),
            expected_delivery_ids,
            "reopen before delivery removal must preserve exact ordered delivery IDs"
        );

        assert_eq!(
            store
                .remove_pi_delivery(&store.fence(), "event-3")
                .unwrap_err()
                .code(),
            AuthorityStoreErrorCode::InvalidCandidate,
            "durable removal is FIFO-only"
        );
        store
            .remove_pi_delivery(&store.fence(), "event-1")
            .expect("FIFO head removal must commit");
        assert_eq!(store.state().generation, 4);
        assert_eq!(store.state().head_log_seq(), 3);
        assert_eq!(store.state().pi_outbox[0].delivery_id, "event-3");

        let commits =
            decoded_commits(&fs::read(directory.path().join(AUTHORITY_WAL_FILE)).unwrap());
        assert_eq!(
            commits
                .iter()
                .map(|commit| commit.appended_events.len())
                .collect::<Vec<_>>(),
            [0, 0, 1, 2, 0],
            "each frame stores only its newly appended event delta"
        );
        drop(store);

        let reopened = AuthorityStore::open(directory.path()).unwrap();
        assert_eq!(reopened.state().generation, 4);
        assert_eq!(reopened.state().head_log_seq(), 3);
        assert_eq!(reopened.state().pi_outbox[0].delivery_id, "event-3");
        assert_eq!(
            reopened
                .state()
                .runtime_events
                .iter()
                .map(|event| event.event_id.as_str())
                .collect::<Vec<_>>(),
            expected_event_ids
        );
        assert_eq!(
            reopened
                .state()
                .pi_outbox
                .iter()
                .map(|entry| entry.delivery_id.as_str())
                .collect::<Vec<_>>(),
            ["event-3"]
        );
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

        let valid_body = independently_encoded_body(&raw_item(1), &principal);
        let independent_directory = tempfile::tempdir().unwrap();
        let mut independent_store = AuthorityStore::open(independent_directory.path()).unwrap();
        let independent_encoder: crate::ingress::EncodeFn = {
            let valid_body = valid_body.clone();
            Arc::new(move |_| Ok(valid_body.clone()))
        };
        independent_store
            .commit_ingress_with_encoder(
                &independent_store.fence(),
                principal.clone(),
                raw_item(1),
                &independent_encoder,
            )
            .expect("independently constructed canonical typed body must be accepted");
        assert_eq!(independent_store.state().pi_outbox[0].body, valid_body);

        let duplicate_body = format!(r#"{{"event_id":"event-1",{}"#, &valid_body[1..]);
        let nested_actor_extra = valid_body.replacen(
            r#""claimed_actor":{"id":"untrusted-claim","kind":"agent"}"#,
            r#""claimed_actor":{"id":"untrusted-claim","kind":"agent","secret":"NESTED-SECRET"}"#,
            1,
        );
        let nested_actor_duplicate = valid_body.replacen(
            r#""claimed_actor":{"id":"untrusted-claim","kind":"agent"}"#,
            r#""claimed_actor":{"id":"untrusted-claim","id":"untrusted-claim","kind":"agent"}"#,
            1,
        );
        let nested_payload_duplicate = valid_body.replacen(
            r#""payload":{"message":"question-1"}"#,
            r#""payload":{"message":"question-1","message":"question-1"}"#,
            1,
        );
        assert_ne!(nested_actor_extra, valid_body);
        assert_ne!(nested_actor_duplicate, valid_body);
        assert_ne!(nested_payload_duplicate, valid_body);
        let mut invalid_bodies = vec![
            ("nested claimed-actor extra field", nested_actor_extra),
            (
                "nested claimed-actor duplicate field",
                nested_actor_duplicate,
            ),
            ("nested payload duplicate field", nested_payload_duplicate),
            ("duplicate field", duplicate_body),
        ];
        let mutations: Vec<(&str, Box<dyn Fn(&mut serde_json::Value)>)> = vec![
            (
                "protocol",
                Box::new(|body| body["protocol"] = "cfp-lite/9.9".into()),
            ),
            (
                "event ID",
                Box::new(|body| body["event_id"] = "other-event".into()),
            ),
            (
                "request ID",
                Box::new(|body| body["request_id"] = "other-request".into()),
            ),
            (
                "app ID",
                Box::new(|body| body["app_id"] = "app:other".into()),
            ),
            (
                "parent",
                Box::new(|body| body["parent_event_id"] = "event-0".into()),
            ),
            (
                "action",
                Box::new(|body| body["action"] = "agent.other".into()),
            ),
            (
                "created at",
                Box::new(|body| body["created_at"] = "2027-01-01T00:00:00Z".into()),
            ),
            (
                "producer ID",
                Box::new(|body| body["producer_id"] = "other-producer".into()),
            ),
            (
                "producer sequence",
                Box::new(|body| body["producer_sequence"] = 99.into()),
            ),
            (
                "principal",
                Box::new(|body| body["transport_principal_id"] = "transport:other".into()),
            ),
            (
                "payload hash",
                Box::new(|body| body["payload"] = serde_json::json!({"message":"changed"})),
            ),
            (
                "claimed actor hash",
                Box::new(|body| body["claimed_actor"]["id"] = "other-claim".into()),
            ),
            (
                "intent hash",
                Box::new(|body| body["intent_hash"] = "a".repeat(64).into()),
            ),
            (
                "extra field",
                Box::new(|body| body["unexpected"] = true.into()),
            ),
        ];
        for (name, mutate) in mutations {
            let mut body: serde_json::Value = serde_json::from_str(&valid_body).unwrap();
            mutate(&mut body);
            invalid_bodies.push((name, canonical_json(&body)));
        }
        for (name, invalid_body) in invalid_bodies {
            let invalid_directory = tempfile::tempdir().unwrap();
            let mut invalid_store = AuthorityStore::open(invalid_directory.path()).unwrap();
            let before_state = invalid_store.state().clone();
            let before_wal = fs::read(invalid_directory.path().join(AUTHORITY_WAL_FILE)).unwrap();
            let encoder: crate::ingress::EncodeFn = Arc::new(move |_| Ok(invalid_body.clone()));
            let error = invalid_store
                .commit_ingress_with_encoder(
                    &invalid_store.fence(),
                    principal.clone(),
                    raw_item(1),
                    &encoder,
                )
                .expect_err(name);
            assert!(matches!(
                error,
                AuthorityIngressError::Store(ref error)
                    if error.code() == AuthorityStoreErrorCode::InvalidCandidate
            ));
            assert_eq!(invalid_store.state(), &before_state, "{name}");
            assert_eq!(
                fs::read(invalid_directory.path().join(AUTHORITY_WAL_FILE)).unwrap(),
                before_wal,
                "{name} must be rejected before WAL append"
            );
        }

        let removal_directory = tempfile::tempdir().unwrap();
        let mut removal_store = AuthorityStore::open(removal_directory.path()).unwrap();
        removal_store
            .commit_ingress(&removal_store.fence(), principal.clone(), raw_item(1))
            .unwrap();
        let mut invalid_two = raw_item(2);
        invalid_two.payload_json = "not-json".into();
        removal_store
            .commit_ingress(&removal_store.fence(), principal.clone(), invalid_two)
            .unwrap();
        let durable_wal = fs::read(removal_directory.path().join(AUTHORITY_WAL_FILE)).unwrap();

        removal_store.state.pi_outbox[0].body =
            independently_encoded_body(&raw_item(3), &principal);
        let corrupted_body_state = removal_store.state().clone();
        assert_eq!(
            removal_store
                .remove_pi_delivery(&removal_store.fence(), "event-1")
                .unwrap_err()
                .code(),
            AuthorityStoreErrorCode::InvalidCandidate
        );
        assert_eq!(removal_store.state(), &corrupted_body_state);
        assert_eq!(
            fs::read(removal_directory.path().join(AUTHORITY_WAL_FILE)).unwrap(),
            durable_wal
        );

        removal_store.state.pi_outbox[0].delivery_id = "event-2".into();
        removal_store.state.pi_outbox[0].event_id = "event-2".into();
        let rejected_head_state = removal_store.state().clone();
        assert_eq!(
            removal_store
                .remove_pi_delivery(&removal_store.fence(), "event-2")
                .unwrap_err()
                .code(),
            AuthorityStoreErrorCode::InvalidCandidate
        );
        assert_eq!(removal_store.state(), &rejected_head_state);
        assert_eq!(
            fs::read(removal_directory.path().join(AUTHORITY_WAL_FILE)).unwrap(),
            durable_wal,
            "removal may not persist a head bound to a rejected event"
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
            assert_eq!(
                reopened.state().pi_outbox.len(),
                expected_generation as usize
            );
        }
    }
}
