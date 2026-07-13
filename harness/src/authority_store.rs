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
    ExecutionLedgerEntry, ExecutionOutboxItem, IngressState, IngressStateSnapshotV1,
    RUNTIME_REDUCER_VERSION, RuntimeEvent, RuntimeEventBodyV1, RuntimeProjection,
    RuntimeProjectionSnapshotV1, canonical_json,
};
use uuid::Uuid;

const AUTHORITY_SCHEMA_VERSION: u32 = 1;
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

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
enum ExecutionLedgerOp {
    Upsert(ExecutionLedgerEntry),
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
enum ExecutionOutboxOp {
    Enqueue(ExecutionOutboxItem),
    Remove { execution_id: String },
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
    pub(crate) execution_ledger: BTreeMap<String, ExecutionLedgerEntry>,
    pub(crate) execution_outbox: Vec<ExecutionOutboxItem>,
    pub(crate) projection: RuntimeProjectionSnapshotV1,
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
            execution_ledger: BTreeMap::new(),
            execution_outbox: Vec::new(),
            projection: RuntimeProjection::default().to_snapshot(),
        }
    }

    fn head_log_seq(&self) -> u64 {
        self.projection.head_log_seq
    }
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
struct AuthorityCommitV1 {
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
    execution_ledger_ops: Vec<ExecutionLedgerOp>,
    execution_outbox_ops: Vec<ExecutionOutboxOp>,
    head_log_seq: u64,
    projection_after: RuntimeProjectionSnapshotV1,
}

#[derive(Clone, Debug)]
struct AuthorityCommitCandidate {
    ingress_state_after: IngressStateSnapshotV1,
    appended_events: Vec<RuntimeEvent>,
    durable_ack_cursors_after: BTreeMap<String, BTreeMap<String, u64>>,
    pi_outbox_ops: Vec<PiOutboxOp>,
    execution_ledger_ops: Vec<ExecutionLedgerOp>,
    execution_outbox_ops: Vec<ExecutionOutboxOp>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
struct AuthoritySnapshotV1 {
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
    commit: AuthorityCommitV1,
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
            let commit = AuthorityCommitV1 {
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
                execution_ledger_ops: Vec::new(),
                execution_outbox_ops: Vec::new(),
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

    pub(crate) fn fence(&self) -> WriterFence {
        WriterFence {
            store_id: self.state.store_id.clone(),
            writer_epoch: self.writer_epoch.clone(),
            expected_generation: self.state.generation,
        }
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
        if !candidate.execution_ledger_ops.is_empty() || !candidate.execution_outbox_ops.is_empty()
        {
            return Err(AuthorityStoreError::new(
                AuthorityStoreErrorCode::InvalidCandidate,
                Some("candidate.execution_ops"),
                "execution mutations remain inert until S4d",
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
        apply_execution_ops(
            &mut next,
            &candidate.execution_ledger_ops,
            &candidate.execution_outbox_ops,
        )
        .map_err(|error| {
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

        let commit = AuthorityCommitV1 {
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
            execution_ledger_ops: candidate.execution_ledger_ops,
            execution_outbox_ops: candidate.execution_outbox_ops,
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
        let mut snapshot = AuthoritySnapshotV1 {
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
        commit: &AuthorityCommitV1,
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

fn snapshot_checksum(snapshot: &AuthoritySnapshotV1) -> Result<String, AuthorityStoreError> {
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
    let decoded = serde_json::from_slice(payload)
        .map_err(|error| AuthorityStoreError::new(code, Some(field), error.to_string()))?;
    if canonical_json_bytes(&decoded)? != payload {
        return Err(AuthorityStoreError::new(
            code,
            Some(field),
            "JSON is not in canonical form",
        ));
    }
    Ok(decoded)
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
        let commit: AuthorityCommitV1 = decode_canonical(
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
                && decode_canonical::<AuthorityCommitV1>(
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
    validate_exact_genesis(&genesis.commit)?;
    let store_id = genesis.commit.store_id.as_str();
    let mut validated_projection = RuntimeProjection::default();
    let mut pi_validation_state = AuthorityState::empty(store_id.to_owned());
    let mut previous_hash = genesis.commit_hash.clone();
    let mut previous_state_hash = genesis.commit.state_hash_after.clone();
    let mut previous_ingress = genesis.commit.ingress_state_after.clone();
    let mut previous_acks = genesis.commit.durable_ack_cursors_after.clone();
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
        if !frame.commit.execution_ledger_ops.is_empty()
            || !frame.commit.execution_outbox_ops.is_empty()
        {
            return Err(corrupt_wal(
                "commit.execution_ops",
                "execution mutations remain inert until S4d",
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

fn validate_exact_genesis(commit: &AuthorityCommitV1) -> Result<(), AuthorityStoreError> {
    let expected = AuthorityState::empty(commit.store_id.clone());
    if commit.generation != 0
        || commit.previous_commit_hash != GENESIS_PREVIOUS_HASH
        || commit.state_hash_before != GENESIS_PREVIOUS_HASH
        || commit.state_hash_after != hash_serialized(&expected)?
        || commit.ingress_state_after != expected.ingress_state
        || !commit.appended_events.is_empty()
        || !commit.durable_ack_cursors_after.is_empty()
        || !commit.pi_outbox_ops.is_empty()
        || !commit.execution_ledger_ops.is_empty()
        || !commit.execution_outbox_ops.is_empty()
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

fn validate_commit_header(commit: &AuthorityCommitV1) -> Result<(), AuthorityStoreError> {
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
    commit: &AuthorityCommitV1,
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
    apply_execution_ops(
        &mut next,
        &commit.execution_ledger_ops,
        &commit.execution_outbox_ops,
    )?;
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
                    || !state.event_index.contains_key(&entry.event_id)
                    || entry.delivery_id != entry.event_id
                    || !matches!(
                        state
                            .runtime_events
                            .iter()
                            .find(|event| event.event_id == entry.event_id)
                            .map(|event| &event.body),
                        Some(RuntimeEventBodyV1::InteractionProposed(_))
                    )
                {
                    return Err(corrupt_wal("commit.pi_outbox", "invalid Pi outbox enqueue"));
                }
                let body: serde_json::Value = serde_json::from_str(&entry.body)
                    .map_err(|_| corrupt_wal("commit.pi_outbox.body", "invalid Pi outbox body"))?;
                if body.get("type").and_then(serde_json::Value::as_str)
                    != Some("interaction.proposed")
                    || body.get("event_id").and_then(serde_json::Value::as_str)
                        != Some(entry.event_id.as_str())
                {
                    return Err(corrupt_wal(
                        "commit.pi_outbox.body",
                        "Pi body event mismatch",
                    ));
                }
                state.pi_outbox.push(entry.clone());
            }
            PiOutboxOp::Remove { delivery_id } => {
                let Some(index) = state
                    .pi_outbox
                    .iter()
                    .position(|entry| entry.delivery_id == *delivery_id)
                else {
                    return Err(corrupt_wal(
                        "commit.pi_outbox",
                        "missing Pi outbox delivery",
                    ));
                };
                state.pi_outbox.remove(index);
            }
        }
    }
    Ok(())
}

fn apply_execution_ops(
    state: &mut AuthorityState,
    ledger_ops: &[ExecutionLedgerOp],
    outbox_ops: &[ExecutionOutboxOp],
) -> Result<(), AuthorityStoreError> {
    if !ledger_ops.is_empty() || !outbox_ops.is_empty() {
        return Err(corrupt_wal(
            "commit.execution_ops",
            "execution mutations remain inert until S4d",
        ));
    }
    for operation in ledger_ops {
        match operation {
            ExecutionLedgerOp::Upsert(entry) => {
                state
                    .execution_ledger
                    .insert(entry.execution_id.clone(), entry.clone());
            }
        }
    }
    for operation in outbox_ops {
        match operation {
            ExecutionOutboxOp::Enqueue(item) => state.execution_outbox.push(item.clone()),
            ExecutionOutboxOp::Remove { execution_id } => {
                let Some(index) = state
                    .execution_outbox
                    .iter()
                    .position(|item| item.execution_id == *execution_id)
                else {
                    return Err(corrupt_wal(
                        "commit.execution_outbox",
                        "missing execution outbox item",
                    ));
                };
                state.execution_outbox.remove(index);
            }
        }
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
    let snapshot: AuthoritySnapshotV1 = decode_canonical(
        &bytes,
        AuthorityStoreErrorCode::CorruptSnapshot,
        "snapshot.json",
    )?;
    validate_snapshot(snapshot, frames).map(Some)
}

fn validate_snapshot(
    snapshot: AuthoritySnapshotV1,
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
    if !state.execution_ledger.is_empty() || !state.execution_outbox.is_empty() {
        return Err(corrupt_snapshot(
            "snapshot.execution_state",
            "execution state remains inert until S4d",
        ));
    }
    let mut delivery_ids = std::collections::BTreeSet::new();
    for entry in &state.pi_outbox {
        if !delivery_ids.insert(entry.delivery_id.as_str())
            || entry.delivery_id != entry.event_id
            || !matches!(
                state
                    .runtime_events
                    .iter()
                    .find(|event| event.event_id == entry.event_id)
                    .map(|event| &event.body),
                Some(RuntimeEventBodyV1::InteractionProposed(_))
            )
        {
            return Err(corrupt_snapshot(
                "snapshot.pi_outbox",
                "snapshot Pi outbox binding is invalid",
            ));
        }
        let body: serde_json::Value = serde_json::from_str(&entry.body).map_err(|_| {
            corrupt_snapshot("snapshot.pi_outbox.body", "snapshot Pi body is invalid")
        })?;
        if body.get("type").and_then(serde_json::Value::as_str) != Some("interaction.proposed")
            || body.get("event_id").and_then(serde_json::Value::as_str)
                != Some(entry.event_id.as_str())
        {
            return Err(corrupt_snapshot(
                "snapshot.pi_outbox.body",
                "snapshot Pi body binding is invalid",
            ));
        }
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
            pi_outbox_ops: vec![PiOutboxOp::Enqueue(PiOutboxEntry {
                delivery_id: event.event_id.clone(),
                event_id: event.event_id.clone(),
                body: canonical_json(&serde_json::json!({
                    "type": "interaction.proposed",
                    "event_id": event.event_id,
                    "producer_sequence": sequence,
                })),
            })],
            execution_ledger_ops: Vec::new(),
            execution_outbox_ops: Vec::new(),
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

    fn encode_frame(commit: &AuthorityCommitV1) -> Vec<u8> {
        let payload = canonical_json_bytes(commit).unwrap();
        let mut frame = Vec::new();
        frame.extend_from_slice(WAL_MAGIC);
        frame.extend_from_slice(&(payload.len() as u64).to_le_bytes());
        frame.extend_from_slice(&payload);
        frame.extend_from_slice(blake3::hash(&payload).as_bytes());
        frame.extend_from_slice(WAL_COMMIT_MARKER);
        frame
    }

    fn decoded_commits(bytes: &[u8]) -> Vec<AuthorityCommitV1> {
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
        mutate: impl FnOnce(&mut AuthorityCommitV1),
    ) {
        let path = directory.join(AUTHORITY_WAL_FILE);
        let mut commits = decoded_commits(&fs::read(&path).unwrap());
        mutate(&mut commits[index]);
        let bytes = commits.iter().flat_map(encode_frame).collect::<Vec<_>>();
        fs::write(path, bytes).unwrap();
    }

    fn write_snapshot(directory: &Path, snapshot: &AuthoritySnapshotV1) {
        fs::write(
            directory.join(AUTHORITY_SNAPSHOT_FILE),
            canonical_json_bytes(snapshot).unwrap(),
        )
        .unwrap();
    }

    fn recompute_snapshot_checksum(snapshot: &mut AuthoritySnapshotV1) {
        snapshot.checksum = snapshot_checksum(snapshot).unwrap();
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
        let decoded: AuthorityCommitV1 = serde_json::from_slice(payload).unwrap();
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
        let snapshot_after_one: AuthoritySnapshotV1 = serde_json::from_slice(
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

        let wal_mutations: Vec<Box<dyn Fn(&mut AuthorityCommitV1)>> = vec![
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

        let mut snapshot_mutations: Vec<Box<dyn Fn(&mut AuthoritySnapshotV1)>> = vec![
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
            execution_ledger_ops: Vec::new(),
            execution_outbox_ops: Vec::new(),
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
        forbidden_execution
            .execution_ledger_ops
            .push(ExecutionLedgerOp::Upsert(ExecutionLedgerEntry {
                execution_id: "execution-1".into(),
                source_event_id: "event-2".into(),
                intent_hash: "a".repeat(64),
                state: shared::cfp_lite::ExecutionState::Requested,
                result_ref: None,
            }));
        assert_eq!(
            writer_a
                .commit_candidate(&writer_a.fence(), forbidden_execution)
                .unwrap_err()
                .code(),
            AuthorityStoreErrorCode::InvalidCandidate
        );
        assert!(writer_a.state().execution_ledger.is_empty());
        assert!(writer_a.state().execution_outbox.is_empty());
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
}
