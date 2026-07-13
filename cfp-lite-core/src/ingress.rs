use crate::{
    ClaimedActor, ExecutionIntent, PROTOCOL_V0_1, Principal, ProtocolError, ProtocolErrorCode,
    canonical_json, envelope::valid_action_grammar,
};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

const ID_LIMIT: usize = 128;
const ACTION_LIMIT: usize = 128;
const CREATED_AT_LIMIT: usize = 64;
const RAW_PAYLOAD_LIMIT: usize = 131_072;
const CANONICAL_PAYLOAD_LIMIT: usize = 65_536;
const JSON_DEPTH_LIMIT: usize = 32;
pub const INGRESS_SNAPSHOT_SCHEMA_VERSION: u32 = 1;

#[derive(Clone, Debug, PartialEq, Serialize)]
pub struct RawIngressItem {
    pub protocol: String,
    pub producer_id: String,
    pub producer_sequence: u64,
    pub ingress_id: String,
    pub request_id: String,
    pub app_id: String,
    pub claimed_actor: Option<ClaimedActor>,
    pub action: String,
    pub payload_json: String,
    pub created_at: String,
}

#[derive(Clone, Debug, PartialEq, Serialize)]
pub struct IngressItem {
    protocol: String,
    producer_id: String,
    producer_sequence: u64,
    ingress_id: String,
    request_id: String,
    app_id: String,
    claimed_actor: Option<ClaimedActor>,
    action: String,
    payload: serde_json::Value,
    created_at: String,
}

impl RawIngressItem {
    pub fn validate(self) -> Result<IngressItem, ProtocolError> {
        validate_critical_fields(&self)?;

        if self.protocol != PROTOCOL_V0_1 {
            return Err(ProtocolError {
                code: ProtocolErrorCode::UnsupportedProtocolVersion,
                field: Some("protocol".into()),
                detail: Some("unsupported protocol version".into()),
            });
        }
        validate_bounded("request_id", &self.request_id, ID_LIMIT)?;
        validate_bounded("app_id", &self.app_id, ID_LIMIT)?;
        if let Some(actor) = &self.claimed_actor {
            validate_bounded("claimed_actor.kind", &actor.kind, ID_LIMIT)?;
            validate_bounded("claimed_actor.id", &actor.id, ID_LIMIT)?;
        }
        validate_bounded("action", &self.action, ACTION_LIMIT)?;
        if !valid_action_grammar(&self.action) {
            return Err(invalid_field("action", "action has invalid grammar"));
        }
        validate_bounded("created_at", &self.created_at, CREATED_AT_LIMIT)?;

        if self.payload_json.len() > RAW_PAYLOAD_LIMIT {
            return Err(invalid_field("payload", "raw payload exceeds byte limit"));
        }
        let payload: serde_json::Value = serde_json::from_str(&self.payload_json)
            .map_err(|_| invalid_field("payload", "payload is not valid JSON"))?;
        if canonical_json(&payload).len() > CANONICAL_PAYLOAD_LIMIT {
            return Err(invalid_field(
                "payload",
                "canonical payload exceeds byte limit",
            ));
        }
        if json_depth(&payload) > JSON_DEPTH_LIMIT {
            return Err(invalid_field("payload", "payload exceeds depth limit"));
        }

        Ok(IngressItem {
            protocol: self.protocol,
            producer_id: self.producer_id,
            producer_sequence: self.producer_sequence,
            ingress_id: self.ingress_id,
            request_id: self.request_id,
            app_id: self.app_id,
            claimed_actor: self.claimed_actor,
            action: self.action,
            payload,
            created_at: self.created_at,
        })
    }
}

impl IngressItem {
    pub fn protocol(&self) -> &str {
        &self.protocol
    }

    pub fn producer_id(&self) -> &str {
        &self.producer_id
    }

    pub fn producer_sequence(&self) -> u64 {
        self.producer_sequence
    }

    pub fn ingress_id(&self) -> &str {
        &self.ingress_id
    }

    pub fn request_id(&self) -> &str {
        &self.request_id
    }

    pub fn app_id(&self) -> &str {
        &self.app_id
    }

    pub fn claimed_actor(&self) -> Option<&ClaimedActor> {
        self.claimed_actor.as_ref()
    }

    pub fn action(&self) -> &str {
        &self.action
    }

    pub fn payload(&self) -> &serde_json::Value {
        &self.payload
    }

    pub fn created_at(&self) -> &str {
        &self.created_at
    }
}

#[derive(Clone, Debug, Eq, Ord, PartialEq, PartialOrd, Serialize, Deserialize)]
pub struct IngressStreamKey {
    pub principal_id: String,
    pub producer_id: String,
}

#[derive(Clone, Debug, PartialEq, Serialize)]
pub struct AcceptedIngress {
    item: IngressItem,
    principal: Principal,
    stream_key: IngressStreamKey,
    intent: ExecutionIntent,
}

impl AcceptedIngress {
    pub fn item(&self) -> &IngressItem {
        &self.item
    }

    pub fn principal(&self) -> &Principal {
        &self.principal
    }

    pub fn stream_key(&self) -> &IngressStreamKey {
        &self.stream_key
    }

    pub fn intent(&self) -> &ExecutionIntent {
        &self.intent
    }
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct AcceptedIngressSnapshotV1 {
    pub protocol: String,
    pub producer_id: String,
    pub producer_sequence: u64,
    pub ingress_id: String,
    pub request_id: String,
    pub app_id: String,
    pub claimed_actor: Option<ClaimedActor>,
    pub action: String,
    pub payload: serde_json::Value,
    pub created_at: String,
    pub principal_id: String,
    pub stream_key: IngressStreamKey,
    pub payload_hash: String,
    pub intent_hash: String,
}

impl From<&AcceptedIngress> for AcceptedIngressSnapshotV1 {
    fn from(accepted: &AcceptedIngress) -> Self {
        Self {
            protocol: accepted.item.protocol.clone(),
            producer_id: accepted.item.producer_id.clone(),
            producer_sequence: accepted.item.producer_sequence,
            ingress_id: accepted.item.ingress_id.clone(),
            request_id: accepted.item.request_id.clone(),
            app_id: accepted.item.app_id.clone(),
            claimed_actor: accepted.item.claimed_actor.clone(),
            action: accepted.item.action.clone(),
            payload: accepted.item.payload.clone(),
            created_at: accepted.item.created_at.clone(),
            principal_id: accepted.principal.id.clone(),
            stream_key: accepted.stream_key.clone(),
            payload_hash: accepted.intent.payload_hash().to_owned(),
            intent_hash: accepted.intent.intent_hash().to_owned(),
        }
    }
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
pub struct IngressRejection {
    pub code: ProtocolErrorCode,
    pub field: Option<String>,
}

/// A terminal rejection fact that is safe to persist and append to RuntimeEventLog.
///
/// The raw payload and claimed actor are intentionally absent. Optional routing
/// fields are retained only when they independently satisfy their normal bounds.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct RejectedIngressFact {
    pub stream_key: IngressStreamKey,
    pub producer_sequence: u64,
    pub ingress_id: String,
    pub fingerprint: String,
    pub request_id: Option<String>,
    pub app_id: Option<String>,
    pub action: Option<String>,
    pub created_at: Option<String>,
    pub code: ProtocolErrorCode,
    pub field: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Serialize)]
pub enum IngressTerminalFact {
    Accepted(AcceptedIngress),
    Rejected(RejectedIngressFact),
}

#[derive(Clone, Debug, PartialEq)]
pub enum IngressAcceptance {
    Accepted(AcceptedIngress),
    Rejected(IngressRejection),
}

#[derive(Clone, Debug, PartialEq, Serialize)]
enum StoredIngress {
    PendingAccepted {
        fingerprint: String,
        accepted: AcceptedIngress,
    },
    TerminalAccepted {
        fingerprint: String,
        ingress_id: String,
    },
    Rejected(RejectedIngressFact),
}

impl StoredIngress {
    fn ingress_id(&self) -> &str {
        match self {
            Self::PendingAccepted { accepted, .. } => accepted.item().ingress_id(),
            Self::TerminalAccepted { ingress_id, .. } => ingress_id,
            Self::Rejected(fact) => &fact.ingress_id,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub enum StoredIngressSnapshotV1 {
    PendingAccepted {
        fingerprint: String,
        accepted: AcceptedIngressSnapshotV1,
    },
    TerminalAccepted {
        fingerprint: String,
        ingress_id: String,
    },
    Rejected(RejectedIngressFact),
}

impl From<&StoredIngress> for StoredIngressSnapshotV1 {
    fn from(stored: &StoredIngress) -> Self {
        match stored {
            StoredIngress::PendingAccepted {
                fingerprint,
                accepted,
            } => Self::PendingAccepted {
                fingerprint: fingerprint.clone(),
                accepted: accepted.into(),
            },
            StoredIngress::TerminalAccepted {
                fingerprint,
                ingress_id,
            } => Self::TerminalAccepted {
                fingerprint: fingerprint.clone(),
                ingress_id: ingress_id.clone(),
            },
            StoredIngress::Rejected(fact) => Self::Rejected(fact.clone()),
        }
    }
}

#[derive(Clone, Debug, Default, PartialEq, Serialize)]
struct IngressStreamState {
    ack_cursor: u64,
    entries: BTreeMap<u64, StoredIngress>,
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct IngressStreamSnapshotV1 {
    pub ack_cursor: u64,
    pub entries: BTreeMap<u64, StoredIngressSnapshotV1>,
}

#[derive(Clone, Debug, PartialEq, Serialize)]
struct IngressIdBinding {
    stream_key: IngressStreamKey,
    producer_sequence: u64,
    fingerprint: String,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct IngressIdBindingSnapshotV1 {
    pub stream_key: IngressStreamKey,
    pub producer_sequence: u64,
    pub fingerprint: String,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub enum IngressSnapshotErrorCode {
    UnsupportedSchemaVersion,
    InvalidChecksum,
    InvalidState,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct IngressSnapshotError {
    pub code: IngressSnapshotErrorCode,
    pub field: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct IngressStateSnapshotV1 {
    pub schema_version: u32,
    pub streams: BTreeMap<String, BTreeMap<String, IngressStreamSnapshotV1>>,
    pub ingress_ids: BTreeMap<String, IngressIdBindingSnapshotV1>,
    pub state_checksum: String,
}

impl IngressStateSnapshotV1 {
    pub fn recompute_checksum(&mut self) {
        self.state_checksum = snapshot_checksum(self);
    }
}

/// Deterministically serialized in-memory ingress history.
///
/// Rejected entries retain only routing identity, the raw-item fingerprint, and
/// redacted error metadata. Their raw payload is never stored.
#[derive(Clone, Debug, Default, PartialEq, Serialize)]
pub struct IngressState {
    streams: BTreeMap<String, BTreeMap<String, IngressStreamState>>,
    ingress_ids: BTreeMap<String, IngressIdBinding>,
}

impl IngressState {
    pub fn ack_cursor(&self, principal: &Principal, producer_id: &str) -> u64 {
        self.stream(&IngressStreamKey {
            principal_id: principal.id.clone(),
            producer_id: producer_id.to_owned(),
        })
        .map_or(0, |stream| stream.ack_cursor)
    }

    fn stream(&self, key: &IngressStreamKey) -> Option<&IngressStreamState> {
        self.streams
            .get(&key.principal_id)
            .and_then(|producers| producers.get(&key.producer_id))
    }

    fn stream_mut(&mut self, key: &IngressStreamKey) -> &mut IngressStreamState {
        self.streams
            .entry(key.principal_id.clone())
            .or_default()
            .entry(key.producer_id.clone())
            .or_default()
    }

    pub fn to_snapshot(&self) -> IngressStateSnapshotV1 {
        let streams = self
            .streams
            .iter()
            .map(|(principal_id, producers)| {
                let producers = producers
                    .iter()
                    .map(|(producer_id, stream)| {
                        let entries = stream
                            .entries
                            .iter()
                            .map(|(sequence, entry)| (*sequence, entry.into()))
                            .collect();
                        (
                            producer_id.clone(),
                            IngressStreamSnapshotV1 {
                                ack_cursor: stream.ack_cursor,
                                entries,
                            },
                        )
                    })
                    .collect();
                (principal_id.clone(), producers)
            })
            .collect();
        let ingress_ids = self
            .ingress_ids
            .iter()
            .map(|(ingress_id, binding)| {
                (
                    ingress_id.clone(),
                    IngressIdBindingSnapshotV1 {
                        stream_key: binding.stream_key.clone(),
                        producer_sequence: binding.producer_sequence,
                        fingerprint: binding.fingerprint.clone(),
                    },
                )
            })
            .collect();
        let mut snapshot = IngressStateSnapshotV1 {
            schema_version: INGRESS_SNAPSHOT_SCHEMA_VERSION,
            streams,
            ingress_ids,
            state_checksum: String::new(),
        };
        snapshot.recompute_checksum();
        snapshot
    }

    pub fn try_from_snapshot(
        snapshot: IngressStateSnapshotV1,
    ) -> Result<Self, IngressSnapshotError> {
        validate_snapshot_header(&snapshot)?;
        restore_snapshot(snapshot)
    }
}

fn snapshot_checksum(snapshot: &IngressStateSnapshotV1) -> String {
    let mut value =
        serde_json::to_value(snapshot).expect("ingress snapshot serialization cannot fail");
    value
        .as_object_mut()
        .expect("ingress snapshot must serialize as an object")
        .remove("state_checksum");
    blake3::hash(canonical_json(&value).as_bytes())
        .to_hex()
        .to_string()
}

fn validate_snapshot_header(snapshot: &IngressStateSnapshotV1) -> Result<(), IngressSnapshotError> {
    if snapshot.schema_version != INGRESS_SNAPSHOT_SCHEMA_VERSION {
        return Err(snapshot_error(
            IngressSnapshotErrorCode::UnsupportedSchemaVersion,
            "schema_version",
        ));
    }
    if !valid_hash(&snapshot.state_checksum) {
        return Err(snapshot_error(
            IngressSnapshotErrorCode::InvalidChecksum,
            "state_checksum",
        ));
    }
    if snapshot_checksum(snapshot) != snapshot.state_checksum {
        return Err(snapshot_error(
            IngressSnapshotErrorCode::InvalidChecksum,
            "state_checksum",
        ));
    }
    Ok(())
}

fn restore_snapshot(
    snapshot: IngressStateSnapshotV1,
) -> Result<IngressState, IngressSnapshotError> {
    let mut state = IngressState::default();
    let mut restored_entry_count = 0usize;

    for (principal_id, producers) in snapshot.streams {
        validate_snapshot_bounded("streams.principal_id", &principal_id, ID_LIMIT)?;
        if producers.is_empty() {
            return Err(invalid_snapshot("streams.producer_id"));
        }
        for (producer_id, stream_snapshot) in producers {
            validate_snapshot_bounded("streams.producer_id", &producer_id, ID_LIMIT)?;
            if stream_snapshot.entries.is_empty() {
                return Err(invalid_snapshot("streams.entries"));
            }
            let mut terminal_count = 0u64;
            for position in stream_snapshot
                .entries
                .keys()
                .copied()
                .take_while(|position| *position <= stream_snapshot.ack_cursor)
            {
                terminal_count = terminal_count
                    .checked_add(1)
                    .ok_or_else(|| invalid_snapshot("streams.ack_cursor"))?;
                if position != terminal_count {
                    return Err(invalid_snapshot("streams.ack_cursor"));
                }
            }
            if terminal_count != stream_snapshot.ack_cursor {
                return Err(invalid_snapshot("streams.ack_cursor"));
            }
            if stream_snapshot
                .ack_cursor
                .checked_add(1)
                .is_some_and(|next_expected| stream_snapshot.entries.contains_key(&next_expected))
            {
                return Err(invalid_snapshot("streams.ack_cursor"));
            }

            let stream_key = IngressStreamKey {
                principal_id: principal_id.clone(),
                producer_id: producer_id.clone(),
            };
            let mut entries = BTreeMap::new();
            for (position, stored_snapshot) in stream_snapshot.entries {
                if position == 0 {
                    return Err(invalid_snapshot("streams.entries.producer_sequence"));
                }
                let ingress_id = snapshot_entry_ingress_id(&stored_snapshot).to_owned();
                let Some(binding) = snapshot.ingress_ids.get(&ingress_id) else {
                    return Err(invalid_snapshot("ingress_ids.binding"));
                };
                if binding.stream_key.principal_id != principal_id {
                    return Err(invalid_snapshot("streams.principal_id"));
                }
                if binding.stream_key.producer_id != producer_id {
                    return Err(invalid_snapshot("streams.producer_id"));
                }
                if binding.producer_sequence != position {
                    let item_sequence = match &stored_snapshot {
                        StoredIngressSnapshotV1::PendingAccepted { accepted, .. } => {
                            Some(accepted.producer_sequence)
                        }
                        StoredIngressSnapshotV1::Rejected(fact) => Some(fact.producer_sequence),
                        StoredIngressSnapshotV1::TerminalAccepted { .. } => None,
                    };
                    let field = if item_sequence.is_some_and(|sequence| sequence != position) {
                        "streams.entries.producer_sequence"
                    } else {
                        "ingress_ids.binding"
                    };
                    return Err(invalid_snapshot(field));
                }
                if binding.fingerprint != snapshot_entry_fingerprint(&stored_snapshot) {
                    return Err(invalid_snapshot("ingress_ids.fingerprint"));
                }
                validate_snapshot_bounded("ingress_ids.ingress_id", &ingress_id, ID_LIMIT)?;
                validate_fingerprint(snapshot_entry_fingerprint(&stored_snapshot))?;

                let terminal_position = position <= stream_snapshot.ack_cursor;
                let stored = restore_stored_entry(
                    stored_snapshot,
                    &stream_key,
                    position,
                    terminal_position,
                )?;
                if stored.ingress_id() != ingress_id {
                    return Err(invalid_snapshot("ingress_ids.binding"));
                }
                entries.insert(position, stored);
                restored_entry_count += 1;
            }

            state
                .streams
                .entry(principal_id.clone())
                .or_default()
                .insert(
                    producer_id,
                    IngressStreamState {
                        ack_cursor: stream_snapshot.ack_cursor,
                        entries,
                    },
                );
        }
    }

    if restored_entry_count != snapshot.ingress_ids.len() {
        return Err(invalid_snapshot("ingress_ids.binding"));
    }
    state.ingress_ids = snapshot
        .ingress_ids
        .into_iter()
        .map(|(ingress_id, binding)| {
            (
                ingress_id,
                IngressIdBinding {
                    stream_key: binding.stream_key,
                    producer_sequence: binding.producer_sequence,
                    fingerprint: binding.fingerprint,
                },
            )
        })
        .collect();
    Ok(state)
}

fn restore_stored_entry(
    snapshot: StoredIngressSnapshotV1,
    stream_key: &IngressStreamKey,
    position: u64,
    terminal_position: bool,
) -> Result<StoredIngress, IngressSnapshotError> {
    match snapshot {
        StoredIngressSnapshotV1::PendingAccepted {
            fingerprint,
            accepted,
        } => {
            if terminal_position {
                return Err(invalid_snapshot("streams.ack_cursor"));
            }
            Ok(StoredIngress::PendingAccepted {
                fingerprint,
                accepted: restore_accepted(accepted, stream_key, position)?,
            })
        }
        StoredIngressSnapshotV1::TerminalAccepted {
            fingerprint,
            ingress_id,
        } => {
            if !terminal_position {
                return Err(invalid_snapshot("streams.ack_cursor"));
            }
            Ok(StoredIngress::TerminalAccepted {
                fingerprint,
                ingress_id,
            })
        }
        StoredIngressSnapshotV1::Rejected(fact) => {
            validate_rejected_fact(&fact, stream_key, position)?;
            Ok(StoredIngress::Rejected(fact))
        }
    }
}

fn restore_accepted(
    accepted: AcceptedIngressSnapshotV1,
    stream_key: &IngressStreamKey,
    position: u64,
) -> Result<AcceptedIngress, IngressSnapshotError> {
    if accepted.principal_id != stream_key.principal_id {
        return Err(invalid_snapshot("streams.entries.accepted.principal"));
    }
    if accepted.stream_key != *stream_key {
        return Err(invalid_snapshot("streams.entries.accepted.stream_key"));
    }
    if accepted.producer_id != stream_key.producer_id {
        return Err(invalid_snapshot("streams.entries.accepted.producer_id"));
    }
    if accepted.producer_sequence != position {
        return Err(invalid_snapshot("streams.entries.producer_sequence"));
    }
    if accepted.protocol != PROTOCOL_V0_1 {
        return Err(invalid_snapshot("streams.entries.accepted.protocol"));
    }
    validate_snapshot_bounded(
        "streams.entries.accepted.ingress_id",
        &accepted.ingress_id,
        ID_LIMIT,
    )?;
    validate_snapshot_bounded(
        "streams.entries.accepted.request_id",
        &accepted.request_id,
        ID_LIMIT,
    )?;
    validate_snapshot_bounded(
        "streams.entries.accepted.app_id",
        &accepted.app_id,
        ID_LIMIT,
    )?;
    if let Some(actor) = &accepted.claimed_actor {
        validate_snapshot_bounded(
            "streams.entries.accepted.claimed_actor.kind",
            &actor.kind,
            ID_LIMIT,
        )?;
        validate_snapshot_bounded(
            "streams.entries.accepted.claimed_actor.id",
            &actor.id,
            ID_LIMIT,
        )?;
    }
    validate_snapshot_bounded(
        "streams.entries.accepted.action",
        &accepted.action,
        ACTION_LIMIT,
    )?;
    if !valid_action_grammar(&accepted.action) {
        return Err(invalid_snapshot("streams.entries.accepted.action"));
    }
    validate_snapshot_bounded(
        "streams.entries.accepted.created_at",
        &accepted.created_at,
        CREATED_AT_LIMIT,
    )?;
    if canonical_json(&accepted.payload).len() > CANONICAL_PAYLOAD_LIMIT {
        return Err(invalid_snapshot("streams.entries.accepted.payload"));
    }
    if json_depth(&accepted.payload) > JSON_DEPTH_LIMIT {
        return Err(invalid_snapshot("streams.entries.accepted.payload"));
    }

    let intent = ExecutionIntent::try_new(accepted.action.clone(), accepted.payload.clone())
        .map_err(|_| invalid_snapshot("streams.entries.accepted.intent"))?;
    if accepted.payload_hash != intent.payload_hash() {
        return Err(invalid_snapshot("streams.entries.accepted.payload_hash"));
    }
    if accepted.intent_hash != intent.intent_hash() {
        return Err(invalid_snapshot("streams.entries.accepted.intent_hash"));
    }

    Ok(AcceptedIngress {
        item: IngressItem {
            protocol: accepted.protocol,
            producer_id: accepted.producer_id,
            producer_sequence: accepted.producer_sequence,
            ingress_id: accepted.ingress_id,
            request_id: accepted.request_id,
            app_id: accepted.app_id,
            claimed_actor: accepted.claimed_actor,
            action: accepted.action,
            payload: accepted.payload,
            created_at: accepted.created_at,
        },
        principal: Principal {
            id: accepted.principal_id,
        },
        stream_key: accepted.stream_key,
        intent,
    })
}

fn validate_rejected_fact(
    fact: &RejectedIngressFact,
    stream_key: &IngressStreamKey,
    position: u64,
) -> Result<(), IngressSnapshotError> {
    if fact.stream_key != *stream_key {
        return Err(invalid_snapshot("streams.entries.rejected.stream_key"));
    }
    if fact.producer_sequence != position {
        return Err(invalid_snapshot("streams.entries.producer_sequence"));
    }
    validate_snapshot_bounded(
        "streams.entries.rejected.ingress_id",
        &fact.ingress_id,
        ID_LIMIT,
    )?;
    validate_fingerprint(&fact.fingerprint)?;
    for (field, value, limit) in [
        (
            "streams.entries.rejected.request_id",
            fact.request_id.as_deref(),
            ID_LIMIT,
        ),
        (
            "streams.entries.rejected.app_id",
            fact.app_id.as_deref(),
            ID_LIMIT,
        ),
        (
            "streams.entries.rejected.action",
            fact.action.as_deref(),
            ACTION_LIMIT,
        ),
        (
            "streams.entries.rejected.created_at",
            fact.created_at.as_deref(),
            CREATED_AT_LIMIT,
        ),
    ] {
        if let Some(value) = value {
            validate_snapshot_bounded(field, value, limit)?;
        }
    }
    if fact
        .action
        .as_deref()
        .is_some_and(|action| !valid_action_grammar(action))
    {
        return Err(invalid_snapshot("streams.entries.rejected.action"));
    }
    if fact
        .field
        .as_ref()
        .is_some_and(|field| field.len() > ID_LIMIT)
    {
        return Err(invalid_snapshot("streams.entries.rejected.field"));
    }
    let valid_code_and_field = match fact.code {
        ProtocolErrorCode::UnsupportedProtocolVersion => fact.field.as_deref() == Some("protocol"),
        ProtocolErrorCode::InvalidField => fact.field.as_deref().is_some_and(|field| {
            matches!(
                field,
                "request_id"
                    | "app_id"
                    | "claimed_actor.kind"
                    | "claimed_actor.id"
                    | "action"
                    | "payload"
                    | "created_at"
            )
        }),
        _ => false,
    };
    if !valid_code_and_field {
        return Err(invalid_snapshot("streams.entries.rejected.code"));
    }
    if fact.code == ProtocolErrorCode::InvalidField {
        let impossible_safe_field = match fact.field.as_deref() {
            Some("request_id") if fact.request_id.is_some() => Some("request_id"),
            Some("app_id") if fact.app_id.is_some() => Some("app_id"),
            Some("action") if fact.action.is_some() => Some("action"),
            Some("created_at") if fact.created_at.is_some() => Some("created_at"),
            _ => None,
        };
        if let Some(field) = impossible_safe_field {
            return Err(invalid_snapshot(&format!(
                "streams.entries.rejected.{field}"
            )));
        }
    }
    Ok(())
}

fn snapshot_entry_ingress_id(entry: &StoredIngressSnapshotV1) -> &str {
    match entry {
        StoredIngressSnapshotV1::PendingAccepted { accepted, .. } => &accepted.ingress_id,
        StoredIngressSnapshotV1::TerminalAccepted { ingress_id, .. } => ingress_id,
        StoredIngressSnapshotV1::Rejected(fact) => &fact.ingress_id,
    }
}

fn snapshot_entry_fingerprint(entry: &StoredIngressSnapshotV1) -> &str {
    match entry {
        StoredIngressSnapshotV1::PendingAccepted { fingerprint, .. }
        | StoredIngressSnapshotV1::TerminalAccepted { fingerprint, .. } => fingerprint,
        StoredIngressSnapshotV1::Rejected(fact) => &fact.fingerprint,
    }
}

fn validate_fingerprint(fingerprint: &str) -> Result<(), IngressSnapshotError> {
    if !valid_hash(fingerprint) {
        return Err(invalid_snapshot("streams.entries.fingerprint"));
    }
    Ok(())
}

fn valid_hash(value: &str) -> bool {
    value.len() == 64
        && value
            .bytes()
            .all(|byte| byte.is_ascii_digit() || matches!(byte, b'a'..=b'f'))
}

fn validate_snapshot_bounded(
    field: &str,
    value: &str,
    max_bytes: usize,
) -> Result<(), IngressSnapshotError> {
    if value.is_empty() || value.len() > max_bytes {
        return Err(invalid_snapshot(field));
    }
    Ok(())
}

fn invalid_snapshot(field: &str) -> IngressSnapshotError {
    snapshot_error(IngressSnapshotErrorCode::InvalidState, field)
}

fn snapshot_error(code: IngressSnapshotErrorCode, field: &str) -> IngressSnapshotError {
    IngressSnapshotError {
        code,
        field: Some(field.to_owned()),
    }
}

#[derive(Clone, Debug, PartialEq, Serialize)]
pub enum IngressOutcome {
    Accepted {
        stream_key: IngressStreamKey,
        producer_sequence: u64,
        ingress_id: String,
        ack_cursor_after: u64,
    },
    Rejected {
        stream_key: IngressStreamKey,
        producer_sequence: u64,
        ingress_id: String,
        ack_cursor_after: u64,
        code: ProtocolErrorCode,
        field: Option<String>,
    },
    Buffered {
        stream_key: IngressStreamKey,
        producer_sequence: u64,
        ingress_id: String,
        ack_cursor_after: u64,
    },
    Duplicate {
        stream_key: IngressStreamKey,
        producer_sequence: u64,
        ingress_id: String,
        ack_cursor_after: u64,
    },
    Conflict {
        stream_key: IngressStreamKey,
        producer_sequence: u64,
        ingress_id: String,
        ack_cursor_after: u64,
        code: ProtocolErrorCode,
        field: Option<String>,
    },
}

#[derive(Clone, Debug, PartialEq, Serialize)]
pub struct IngressTransition {
    pub next_state: IngressState,
    pub outcomes: Vec<IngressOutcome>,
    pub accepted_batch: Vec<AcceptedIngress>,
    pub terminal_facts: Vec<IngressTerminalFact>,
}

pub fn plan_ingress(
    state: &IngressState,
    principal: Principal,
    raw: RawIngressItem,
) -> Result<IngressTransition, ProtocolError> {
    validate_bounded("principal.id", &principal.id, ID_LIMIT)?;
    validate_critical_fields(&raw)?;

    let stream_key = IngressStreamKey {
        principal_id: principal.id.clone(),
        producer_id: raw.producer_id.clone(),
    };
    let sequence = raw.producer_sequence;
    let ingress_id = raw.ingress_id.clone();
    let fingerprint = raw_fingerprint(&raw);
    let ack_cursor = state
        .stream(&stream_key)
        .map_or(0, |stream| stream.ack_cursor);

    if let Some(binding) = state.ingress_ids.get(&ingress_id) {
        let outcome = if binding.stream_key == stream_key
            && binding.producer_sequence == sequence
            && binding.fingerprint == fingerprint
        {
            IngressOutcome::Duplicate {
                stream_key,
                producer_sequence: sequence,
                ingress_id,
                ack_cursor_after: ack_cursor,
            }
        } else {
            conflict_outcome(stream_key, sequence, ingress_id, ack_cursor, "ingress_id")
        };
        return Ok(unchanged_transition(state, outcome));
    }

    if state
        .stream(&stream_key)
        .is_some_and(|stream| stream.entries.contains_key(&sequence))
    {
        return Ok(unchanged_transition(
            state,
            conflict_outcome(
                stream_key,
                sequence,
                ingress_id,
                ack_cursor,
                "producer_sequence",
            ),
        ));
    }

    let stored = match raw.clone().validate() {
        Ok(item) => {
            let intent = ExecutionIntent::try_new(item.action.clone(), item.payload.clone())?;
            StoredIngress::PendingAccepted {
                fingerprint: fingerprint.clone(),
                accepted: AcceptedIngress {
                    item,
                    principal,
                    stream_key: stream_key.clone(),
                    intent,
                },
            }
        }
        Err(error) => StoredIngress::Rejected(redacted_rejection_fact(
            &raw,
            stream_key.clone(),
            fingerprint.clone(),
            error,
        )),
    };

    let mut next_state = state.clone();
    next_state.ingress_ids.insert(
        ingress_id.clone(),
        IngressIdBinding {
            stream_key: stream_key.clone(),
            producer_sequence: sequence,
            fingerprint,
        },
    );
    next_state
        .stream_mut(&stream_key)
        .entries
        .insert(sequence, stored);

    if sequence > ack_cursor.saturating_add(1) {
        return Ok(IngressTransition {
            next_state,
            outcomes: Vec::from([IngressOutcome::Buffered {
                stream_key,
                producer_sequence: sequence,
                ingress_id,
                ack_cursor_after: ack_cursor,
            }]),
            accepted_batch: Vec::new(),
            terminal_facts: Vec::new(),
        });
    }

    let mut outcomes = Vec::new();
    let mut accepted_batch = Vec::new();
    let mut terminal_facts = Vec::new();
    let stream = next_state.stream_mut(&stream_key);
    while let Some(next_sequence) = stream.ack_cursor.checked_add(1) {
        let Some(entry) = stream.entries.get(&next_sequence).cloned() else {
            break;
        };
        stream.ack_cursor = next_sequence;
        match entry {
            StoredIngress::PendingAccepted {
                fingerprint,
                accepted,
            } => {
                accepted_batch.push(accepted.clone());
                terminal_facts.push(IngressTerminalFact::Accepted(accepted.clone()));
                let ingress_id = accepted.item().ingress_id().to_owned();
                stream.entries.insert(
                    next_sequence,
                    StoredIngress::TerminalAccepted {
                        fingerprint,
                        ingress_id: ingress_id.clone(),
                    },
                );
                outcomes.push(IngressOutcome::Accepted {
                    stream_key: stream_key.clone(),
                    producer_sequence: next_sequence,
                    ingress_id,
                    ack_cursor_after: stream.ack_cursor,
                });
            }
            StoredIngress::Rejected(fact) => {
                outcomes.push(rejected_outcome(
                    &fact.ingress_id,
                    &IngressRejection {
                        code: fact.code,
                        field: fact.field.clone(),
                    },
                    &stream_key,
                    next_sequence,
                    stream.ack_cursor,
                ));
                terminal_facts.push(IngressTerminalFact::Rejected(fact));
            }
            StoredIngress::TerminalAccepted { .. } => {
                return Err(invalid_field(
                    "ingress_state",
                    "terminal entry cannot appear beyond ack cursor",
                ));
            }
        }
    }

    Ok(IngressTransition {
        next_state,
        outcomes,
        accepted_batch,
        terminal_facts,
    })
}

fn raw_fingerprint(raw: &RawIngressItem) -> String {
    let serialized = serde_json::to_string(raw).expect("RawIngressItem serialization cannot fail");
    blake3::hash(serialized.as_bytes()).to_hex().to_string()
}

fn redacted_rejection_fact(
    raw: &RawIngressItem,
    stream_key: IngressStreamKey,
    fingerprint: String,
    error: ProtocolError,
) -> RejectedIngressFact {
    RejectedIngressFact {
        stream_key,
        producer_sequence: raw.producer_sequence,
        ingress_id: raw.ingress_id.clone(),
        fingerprint,
        request_id: safe_bounded_metadata(&raw.request_id, ID_LIMIT),
        app_id: safe_bounded_metadata(&raw.app_id, ID_LIMIT),
        action: safe_bounded_metadata(&raw.action, ACTION_LIMIT)
            .filter(|action| valid_action_grammar(action)),
        created_at: safe_bounded_metadata(&raw.created_at, CREATED_AT_LIMIT),
        code: error.code,
        field: error.field,
    }
}

fn safe_bounded_metadata(value: &str, max_bytes: usize) -> Option<String> {
    (!value.is_empty() && value.len() <= max_bytes).then(|| value.to_owned())
}

fn unchanged_transition(state: &IngressState, outcome: IngressOutcome) -> IngressTransition {
    IngressTransition {
        next_state: state.clone(),
        outcomes: Vec::from([outcome]),
        accepted_batch: Vec::new(),
        terminal_facts: Vec::new(),
    }
}

fn conflict_outcome(
    stream_key: IngressStreamKey,
    producer_sequence: u64,
    ingress_id: String,
    ack_cursor_after: u64,
    field: &str,
) -> IngressOutcome {
    IngressOutcome::Conflict {
        stream_key,
        producer_sequence,
        ingress_id,
        ack_cursor_after,
        code: ProtocolErrorCode::InvalidField,
        field: Some(field.to_owned()),
    }
}

fn rejected_outcome(
    ingress_id: &str,
    rejection: &IngressRejection,
    stream_key: &IngressStreamKey,
    producer_sequence: u64,
    ack_cursor_after: u64,
) -> IngressOutcome {
    IngressOutcome::Rejected {
        stream_key: stream_key.clone(),
        producer_sequence,
        ingress_id: ingress_id.to_owned(),
        ack_cursor_after,
        code: rejection.code,
        field: rejection.field.clone(),
    }
}

/// A sink implementation promises all-or-nothing behavior for each batch.
///
/// This contract only supports the in-memory S4a orchestrator. It does not
/// provide crash or durable atomicity. S4c persists the complete transition.
pub trait EventSink<E> {
    fn commit_batch(&mut self, batch: &[AcceptedIngress]) -> Result<(), E>;
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum IngressProcessError<E> {
    Protocol(ProtocolError),
    Sink(E),
}

/// In-memory planner/sink orchestration; not a durable transaction API.
pub struct IngressProcessor<S> {
    state: IngressState,
    sink: S,
}

impl<S> IngressProcessor<S> {
    pub fn new(sink: S) -> Self {
        Self {
            state: IngressState::default(),
            sink,
        }
    }

    pub fn state(&self) -> &IngressState {
        &self.state
    }

    pub fn sink(&self) -> &S {
        &self.sink
    }

    pub fn sink_mut(&mut self) -> &mut S {
        &mut self.sink
    }

    pub fn process<E>(
        &mut self,
        principal: Principal,
        raw: RawIngressItem,
    ) -> Result<Vec<IngressOutcome>, IngressProcessError<E>>
    where
        S: EventSink<E>,
    {
        let transition =
            plan_ingress(&self.state, principal, raw).map_err(IngressProcessError::Protocol)?;
        if !transition.accepted_batch.is_empty() {
            self.sink
                .commit_batch(&transition.accepted_batch)
                .map_err(IngressProcessError::Sink)?;
        }
        self.state = transition.next_state;
        Ok(transition.outcomes)
    }
}

pub fn accept_ingress(
    principal: Principal,
    raw: RawIngressItem,
) -> Result<IngressAcceptance, ProtocolError> {
    validate_bounded("principal.id", &principal.id, ID_LIMIT)?;
    validate_critical_fields(&raw)?;

    let item = match raw.validate() {
        Ok(item) => item,
        Err(error) => {
            return Ok(IngressAcceptance::Rejected(IngressRejection {
                code: error.code,
                field: error.field,
            }));
        }
    };
    let intent = ExecutionIntent::try_new(item.action.clone(), item.payload.clone())?;
    let stream_key = IngressStreamKey {
        principal_id: principal.id.clone(),
        producer_id: item.producer_id.clone(),
    };

    Ok(IngressAcceptance::Accepted(AcceptedIngress {
        item,
        principal,
        stream_key,
        intent,
    }))
}

fn validate_critical_fields(raw: &RawIngressItem) -> Result<(), ProtocolError> {
    validate_bounded("producer_id", &raw.producer_id, ID_LIMIT)?;
    if raw.producer_sequence == 0 {
        return Err(invalid_field(
            "producer_sequence",
            "producer sequence starts at one",
        ));
    }
    validate_bounded("ingress_id", &raw.ingress_id, ID_LIMIT)
}

fn validate_bounded(field: &str, value: &str, max_bytes: usize) -> Result<(), ProtocolError> {
    if value.is_empty() {
        return Err(invalid_field(field, "required string must not be empty"));
    }
    if value.len() > max_bytes {
        return Err(invalid_field(field, "field exceeds byte limit"));
    }
    Ok(())
}

fn json_depth(value: &serde_json::Value) -> usize {
    match value {
        serde_json::Value::Array(values) => 1 + values.iter().map(json_depth).max().unwrap_or(0),
        serde_json::Value::Object(values) => 1 + values.values().map(json_depth).max().unwrap_or(0),
        _ => 0,
    }
}

fn invalid_field(field: &str, detail: &str) -> ProtocolError {
    ProtocolError {
        code: ProtocolErrorCode::InvalidField,
        field: Some(field.into()),
        detail: Some(detail.into()),
    }
}
