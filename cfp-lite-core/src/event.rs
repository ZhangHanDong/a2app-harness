use std::collections::{BTreeMap, BTreeSet};

use serde::{Deserialize, Serialize};

use crate::{
    AcceptedIngress, ProtocolErrorCode, RejectedIngressFact, canonical_json,
    envelope::valid_action_grammar,
};

pub const RUNTIME_EVENT_SCHEMA_VERSION: u32 = 1;
pub const RUNTIME_PROJECTION_SCHEMA_VERSION: u32 = 1;
pub const RUNTIME_REDUCER_VERSION: u32 = 1;

const ID_LIMIT: usize = 128;
const ACTION_LIMIT: usize = 128;
const CREATED_AT_LIMIT: usize = 64;
const INTERACTION_PROPOSED: &str = "interaction.proposed";
const INTERACTION_REJECTED: &str = "interaction.rejected";

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub enum RuntimeEventErrorCode {
    UnsupportedSchemaVersion,
    InvalidField,
    InvalidLogSequence,
    DuplicateEventId,
    InvalidParent,
    CursorOutOfRange,
    InvalidProjection,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct RuntimeEventError {
    pub code: RuntimeEventErrorCode,
    pub field: Option<String>,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct InteractionProposedV1 {
    pub request_id: String,
    pub app_id: String,
    pub principal_id: String,
    pub producer_id: String,
    pub producer_sequence: u64,
    pub action: String,
    pub created_at: String,
    pub claimed_actor_hash: Option<String>,
    pub payload_hash: String,
    pub intent_hash: String,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct InteractionRejectedV1 {
    pub request_id: Option<String>,
    pub app_id: Option<String>,
    pub principal_id: String,
    pub producer_id: String,
    pub producer_sequence: u64,
    pub action: Option<String>,
    pub created_at: Option<String>,
    pub fingerprint: String,
    pub code: ProtocolErrorCode,
    pub field: Option<String>,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", content = "fact")]
pub enum RuntimeEventBodyV1 {
    InteractionProposed(InteractionProposedV1),
    InteractionRejected(InteractionRejectedV1),
}

/// Versioned persistence representation for one authoritative runtime fact.
///
/// The fields are public so a persistence layer can deserialize bytes, but the
/// value is untrusted until `validate` or a RuntimeProjection reducer accepts it.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct RuntimeEvent {
    pub schema_version: u32,
    pub log_seq: u64,
    pub event_id: String,
    pub parent_event_id: Option<String>,
    pub event_type: String,
    pub body: RuntimeEventBodyV1,
}

impl RuntimeEvent {
    pub fn interaction_proposed(
        log_seq: u64,
        accepted: &AcceptedIngress,
        parent_event_id: Option<String>,
    ) -> Result<Self, RuntimeEventError> {
        let claimed_actor_hash = accepted.item().claimed_actor().map(|actor| {
            hash_canonical(
                &serde_json::to_value(actor).expect("claimed actor serialization cannot fail"),
            )
        });
        let event = Self {
            schema_version: RUNTIME_EVENT_SCHEMA_VERSION,
            log_seq,
            event_id: accepted.item().ingress_id().to_owned(),
            parent_event_id,
            event_type: INTERACTION_PROPOSED.to_owned(),
            body: RuntimeEventBodyV1::InteractionProposed(InteractionProposedV1 {
                request_id: accepted.item().request_id().to_owned(),
                app_id: accepted.item().app_id().to_owned(),
                principal_id: accepted.principal().id.clone(),
                producer_id: accepted.item().producer_id().to_owned(),
                producer_sequence: accepted.item().producer_sequence(),
                action: accepted.item().action().to_owned(),
                created_at: accepted.item().created_at().to_owned(),
                claimed_actor_hash,
                payload_hash: accepted.intent().payload_hash().to_owned(),
                intent_hash: accepted.intent().intent_hash().to_owned(),
            }),
        };
        event.validate()?;
        Ok(event)
    }

    pub fn interaction_rejected(
        log_seq: u64,
        rejected: &RejectedIngressFact,
        parent_event_id: Option<String>,
    ) -> Result<Self, RuntimeEventError> {
        let event = Self {
            schema_version: RUNTIME_EVENT_SCHEMA_VERSION,
            log_seq,
            event_id: rejected.ingress_id.clone(),
            parent_event_id,
            event_type: INTERACTION_REJECTED.to_owned(),
            body: RuntimeEventBodyV1::InteractionRejected(InteractionRejectedV1 {
                request_id: rejected.request_id.clone(),
                app_id: rejected.app_id.clone(),
                principal_id: rejected.stream_key.principal_id.clone(),
                producer_id: rejected.stream_key.producer_id.clone(),
                producer_sequence: rejected.producer_sequence,
                action: rejected.action.clone(),
                created_at: rejected.created_at.clone(),
                fingerprint: rejected.fingerprint.clone(),
                code: rejected.code,
                field: rejected.field.clone(),
            }),
        };
        event.validate()?;
        Ok(event)
    }

    pub fn validate(&self) -> Result<(), RuntimeEventError> {
        if self.schema_version != RUNTIME_EVENT_SCHEMA_VERSION {
            return Err(event_error(
                RuntimeEventErrorCode::UnsupportedSchemaVersion,
                "schema_version",
            ));
        }
        if self.log_seq == 0 {
            return Err(event_error(
                RuntimeEventErrorCode::InvalidLogSequence,
                "log_seq",
            ));
        }
        validate_bounded("event_id", &self.event_id, ID_LIMIT)?;
        if let Some(parent) = &self.parent_event_id {
            validate_bounded("parent_event_id", parent, ID_LIMIT)?;
        }

        match &self.body {
            RuntimeEventBodyV1::InteractionProposed(body) => {
                if self.event_type != INTERACTION_PROPOSED {
                    return Err(event_error(RuntimeEventErrorCode::InvalidField, "type"));
                }
                validate_proposed(body)?;
            }
            RuntimeEventBodyV1::InteractionRejected(body) => {
                if self.event_type != INTERACTION_REJECTED {
                    return Err(event_error(RuntimeEventErrorCode::InvalidField, "type"));
                }
                validate_rejected(body)?;
            }
        }
        Ok(())
    }

    fn routing(&self) -> (Option<&str>, Option<&str>, ProjectedInteractionState) {
        match &self.body {
            RuntimeEventBodyV1::InteractionProposed(body) => (
                Some(&body.app_id),
                Some(&body.request_id),
                ProjectedInteractionState::Proposed,
            ),
            RuntimeEventBodyV1::InteractionRejected(body) => (
                body.app_id.as_deref(),
                body.request_id.as_deref(),
                ProjectedInteractionState::Rejected,
            ),
        }
    }
}

fn validate_proposed(body: &InteractionProposedV1) -> Result<(), RuntimeEventError> {
    validate_bounded("body.request_id", &body.request_id, ID_LIMIT)?;
    validate_bounded("body.app_id", &body.app_id, ID_LIMIT)?;
    validate_bounded("body.principal_id", &body.principal_id, ID_LIMIT)?;
    validate_bounded("body.producer_id", &body.producer_id, ID_LIMIT)?;
    validate_bounded("body.action", &body.action, ACTION_LIMIT)?;
    if !valid_action_grammar(&body.action) {
        return Err(event_error(
            RuntimeEventErrorCode::InvalidField,
            "body.action",
        ));
    }
    validate_bounded("body.created_at", &body.created_at, CREATED_AT_LIMIT)?;
    if body.producer_sequence == 0 {
        return Err(event_error(
            RuntimeEventErrorCode::InvalidField,
            "body.producer_sequence",
        ));
    }
    if body
        .claimed_actor_hash
        .as_deref()
        .is_some_and(|hash| !valid_hash(hash))
    {
        return Err(event_error(
            RuntimeEventErrorCode::InvalidField,
            "body.claimed_actor_hash",
        ));
    }
    if !valid_hash(&body.payload_hash) {
        return Err(event_error(
            RuntimeEventErrorCode::InvalidField,
            "body.payload_hash",
        ));
    }
    if !valid_hash(&body.intent_hash) {
        return Err(event_error(
            RuntimeEventErrorCode::InvalidField,
            "body.intent_hash",
        ));
    }
    let expected_intent_hash = hash_canonical(&serde_json::json!({
        "action": body.action,
        "payload_hash": body.payload_hash,
    }));
    if body.intent_hash != expected_intent_hash {
        return Err(event_error(
            RuntimeEventErrorCode::InvalidField,
            "body.intent_hash",
        ));
    }
    Ok(())
}

fn validate_rejected(body: &InteractionRejectedV1) -> Result<(), RuntimeEventError> {
    validate_optional_bounded("body.request_id", body.request_id.as_deref(), ID_LIMIT)?;
    validate_optional_bounded("body.app_id", body.app_id.as_deref(), ID_LIMIT)?;
    validate_bounded("body.principal_id", &body.principal_id, ID_LIMIT)?;
    validate_bounded("body.producer_id", &body.producer_id, ID_LIMIT)?;
    validate_optional_bounded("body.action", body.action.as_deref(), ACTION_LIMIT)?;
    if body
        .action
        .as_deref()
        .is_some_and(|action| !valid_action_grammar(action))
    {
        return Err(event_error(
            RuntimeEventErrorCode::InvalidField,
            "body.action",
        ));
    }
    validate_optional_bounded(
        "body.created_at",
        body.created_at.as_deref(),
        CREATED_AT_LIMIT,
    )?;
    if body.producer_sequence == 0 {
        return Err(event_error(
            RuntimeEventErrorCode::InvalidField,
            "body.producer_sequence",
        ));
    }
    if !valid_hash(&body.fingerprint) {
        return Err(event_error(
            RuntimeEventErrorCode::InvalidField,
            "body.fingerprint",
        ));
    }
    let valid_rejection = match body.code {
        ProtocolErrorCode::UnsupportedProtocolVersion => body.field.as_deref() == Some("protocol"),
        ProtocolErrorCode::InvalidField => body.field.as_deref().is_some_and(|field| {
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
    if !valid_rejection {
        return Err(event_error(
            RuntimeEventErrorCode::InvalidField,
            "body.code",
        ));
    }
    let impossible_safe_field = match body.field.as_deref() {
        Some("request_id") if body.request_id.is_some() => Some("body.request_id"),
        Some("app_id") if body.app_id.is_some() => Some("body.app_id"),
        Some("action") if body.action.is_some() => Some("body.action"),
        Some("created_at") if body.created_at.is_some() => Some("body.created_at"),
        _ => None,
    };
    if let Some(field) = impossible_safe_field {
        return Err(event_error(RuntimeEventErrorCode::InvalidField, field));
    }
    Ok(())
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub enum ProjectedInteractionState {
    Proposed,
    Rejected,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct RuntimeRequestProjection {
    pub event_ids: Vec<String>,
    pub latest_event_id: String,
    pub state: ProjectedInteractionState,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct RuntimeAppProjection {
    pub event_ids: Vec<String>,
    pub request_ids: BTreeSet<String>,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
pub struct RuntimeProjection {
    schema_version: u32,
    reducer_version: u32,
    head_log_seq: u64,
    event_order: Vec<String>,
    requests: BTreeMap<String, BTreeMap<String, RuntimeRequestProjection>>,
    apps: BTreeMap<String, RuntimeAppProjection>,
    projection_hash: String,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct RuntimeProjectionSnapshotV1 {
    pub schema_version: u32,
    pub reducer_version: u32,
    pub head_log_seq: u64,
    pub event_order: Vec<String>,
    pub requests: BTreeMap<String, BTreeMap<String, RuntimeRequestProjection>>,
    pub apps: BTreeMap<String, RuntimeAppProjection>,
    pub projection_hash: String,
}

impl Default for RuntimeProjection {
    fn default() -> Self {
        let mut snapshot = RuntimeProjectionSnapshotV1 {
            schema_version: RUNTIME_PROJECTION_SCHEMA_VERSION,
            reducer_version: RUNTIME_REDUCER_VERSION,
            head_log_seq: 0,
            event_order: Vec::new(),
            requests: BTreeMap::new(),
            apps: BTreeMap::new(),
            projection_hash: String::new(),
        };
        snapshot.projection_hash = projection_hash(
            snapshot.schema_version,
            snapshot.reducer_version,
            snapshot.head_log_seq,
            &snapshot.event_order,
            &snapshot.requests,
            &snapshot.apps,
        );
        Self::from_validated_snapshot(snapshot)
    }
}

impl RuntimeProjection {
    pub fn rebuild(history: &[RuntimeEvent]) -> Result<Self, RuntimeEventError> {
        Self::default().apply(history)
    }

    pub fn apply(&self, batch: &[RuntimeEvent]) -> Result<Self, RuntimeEventError> {
        validate_projection_snapshot(&self.to_snapshot())?;
        let mut next = self.clone();
        let mut known_ids = next.event_order.iter().cloned().collect::<BTreeSet<_>>();

        for event in batch {
            event.validate()?;
            let expected = next
                .head_log_seq
                .checked_add(1)
                .ok_or_else(|| event_error(RuntimeEventErrorCode::InvalidLogSequence, "log_seq"))?;
            if event.log_seq != expected {
                return Err(event_error(
                    RuntimeEventErrorCode::InvalidLogSequence,
                    "log_seq",
                ));
            }
            if known_ids.contains(&event.event_id) {
                return Err(event_error(
                    RuntimeEventErrorCode::DuplicateEventId,
                    "event_id",
                ));
            }
            if event
                .parent_event_id
                .as_ref()
                .is_some_and(|parent| !known_ids.contains(parent))
            {
                return Err(event_error(
                    RuntimeEventErrorCode::InvalidParent,
                    "parent_event_id",
                ));
            }

            let (app_id, request_id, state) = event.routing();
            if let Some(app_id) = app_id {
                let app =
                    next.apps
                        .entry(app_id.to_owned())
                        .or_insert_with(|| RuntimeAppProjection {
                            event_ids: Vec::new(),
                            request_ids: BTreeSet::new(),
                        });
                app.event_ids.push(event.event_id.clone());
                if let Some(request_id) = request_id {
                    app.request_ids.insert(request_id.to_owned());
                    let request = next
                        .requests
                        .entry(app_id.to_owned())
                        .or_default()
                        .entry(request_id.to_owned())
                        .or_insert_with(|| RuntimeRequestProjection {
                            event_ids: Vec::new(),
                            latest_event_id: event.event_id.clone(),
                            state,
                        });
                    request.event_ids.push(event.event_id.clone());
                    request.latest_event_id = event.event_id.clone();
                    request.state = state;
                }
            }
            next.head_log_seq = event.log_seq;
            next.event_order.push(event.event_id.clone());
            known_ids.insert(event.event_id.clone());
        }
        next.projection_hash = projection_hash(
            next.schema_version,
            next.reducer_version,
            next.head_log_seq,
            &next.event_order,
            &next.requests,
            &next.apps,
        );
        Ok(next)
    }

    /// Verifies untrusted projection bytes against the complete validated event history.
    ///
    /// The snapshot hash is only an integrity checksum. It cannot make caller-edited
    /// projection maps authoritative, so the returned projection always comes from
    /// replaying `history` and must match every snapshot field byte-for-byte.
    pub fn verify_snapshot(
        history: &[RuntimeEvent],
        snapshot: &RuntimeProjectionSnapshotV1,
    ) -> Result<Self, RuntimeEventError> {
        validate_projection_snapshot(snapshot)?;
        let rebuilt = Self::rebuild(history)?;
        if rebuilt.to_snapshot() != *snapshot {
            return Err(event_error(
                RuntimeEventErrorCode::InvalidProjection,
                "projection",
            ));
        }
        Ok(rebuilt)
    }

    pub fn to_snapshot(&self) -> RuntimeProjectionSnapshotV1 {
        RuntimeProjectionSnapshotV1 {
            schema_version: self.schema_version,
            reducer_version: self.reducer_version,
            head_log_seq: self.head_log_seq,
            event_order: self.event_order.clone(),
            requests: self.requests.clone(),
            apps: self.apps.clone(),
            projection_hash: self.projection_hash.clone(),
        }
    }

    pub fn head_log_seq(&self) -> u64 {
        self.head_log_seq
    }

    pub fn event_order(&self) -> &[String] {
        &self.event_order
    }

    pub fn requests(&self) -> &BTreeMap<String, BTreeMap<String, RuntimeRequestProjection>> {
        &self.requests
    }

    pub fn apps(&self) -> &BTreeMap<String, RuntimeAppProjection> {
        &self.apps
    }

    pub fn projection_hash(&self) -> &str {
        &self.projection_hash
    }

    fn from_validated_snapshot(snapshot: RuntimeProjectionSnapshotV1) -> Self {
        Self {
            schema_version: snapshot.schema_version,
            reducer_version: snapshot.reducer_version,
            head_log_seq: snapshot.head_log_seq,
            event_order: snapshot.event_order,
            requests: snapshot.requests,
            apps: snapshot.apps,
            projection_hash: snapshot.projection_hash,
        }
    }
}

fn validate_projection_snapshot(
    snapshot: &RuntimeProjectionSnapshotV1,
) -> Result<(), RuntimeEventError> {
    if snapshot.schema_version != RUNTIME_PROJECTION_SCHEMA_VERSION {
        return Err(event_error(
            RuntimeEventErrorCode::UnsupportedSchemaVersion,
            "projection.schema_version",
        ));
    }
    if snapshot.reducer_version != RUNTIME_REDUCER_VERSION {
        return Err(event_error(
            RuntimeEventErrorCode::UnsupportedSchemaVersion,
            "projection.reducer_version",
        ));
    }
    let event_count = snapshot.event_order.len() as u64;
    if snapshot.head_log_seq != event_count {
        return Err(event_error(
            RuntimeEventErrorCode::CursorOutOfRange,
            "projection.head_log_seq",
        ));
    }
    let known_ids = snapshot
        .event_order
        .iter()
        .cloned()
        .collect::<BTreeSet<_>>();
    if known_ids.len() != snapshot.event_order.len() {
        return Err(event_error(
            RuntimeEventErrorCode::InvalidProjection,
            "projection.event_order",
        ));
    }
    for event_id in &snapshot.event_order {
        validate_bounded("projection.event_order", event_id, ID_LIMIT)?;
    }
    for (app_id, app) in &snapshot.apps {
        validate_bounded("projection.apps.app_id", app_id, ID_LIMIT)?;
        if app.event_ids.iter().any(|event| !known_ids.contains(event)) {
            return Err(event_error(
                RuntimeEventErrorCode::InvalidProjection,
                "projection.apps.event_ids",
            ));
        }
        let request_ids = snapshot
            .requests
            .get(app_id)
            .map(|requests| requests.keys().cloned().collect::<BTreeSet<_>>())
            .unwrap_or_default();
        if app.request_ids != request_ids {
            return Err(event_error(
                RuntimeEventErrorCode::InvalidProjection,
                "projection.apps.request_ids",
            ));
        }
    }
    if snapshot
        .requests
        .keys()
        .any(|app_id| !snapshot.apps.contains_key(app_id))
    {
        return Err(event_error(
            RuntimeEventErrorCode::InvalidProjection,
            "projection.requests.app_id",
        ));
    }
    for requests in snapshot.requests.values() {
        for (request_id, request) in requests {
            validate_bounded("projection.requests.request_id", request_id, ID_LIMIT)?;
            if request.event_ids.is_empty()
                || request
                    .event_ids
                    .iter()
                    .any(|event| !known_ids.contains(event))
                || request.event_ids.last() != Some(&request.latest_event_id)
            {
                return Err(event_error(
                    RuntimeEventErrorCode::InvalidProjection,
                    "projection.requests.event_ids",
                ));
            }
        }
    }
    let expected_hash = projection_hash(
        snapshot.schema_version,
        snapshot.reducer_version,
        snapshot.head_log_seq,
        &snapshot.event_order,
        &snapshot.requests,
        &snapshot.apps,
    );
    if snapshot.projection_hash != expected_hash {
        return Err(event_error(
            RuntimeEventErrorCode::InvalidProjection,
            "projection.projection_hash",
        ));
    }
    Ok(())
}

#[derive(Serialize)]
struct ProjectionHashInput<'a> {
    schema_version: u32,
    reducer_version: u32,
    head_log_seq: u64,
    event_order: &'a [String],
    requests: &'a BTreeMap<String, BTreeMap<String, RuntimeRequestProjection>>,
    apps: &'a BTreeMap<String, RuntimeAppProjection>,
}

fn projection_hash(
    schema_version: u32,
    reducer_version: u32,
    head_log_seq: u64,
    event_order: &[String],
    requests: &BTreeMap<String, BTreeMap<String, RuntimeRequestProjection>>,
    apps: &BTreeMap<String, RuntimeAppProjection>,
) -> String {
    hash_canonical(
        &serde_json::to_value(ProjectionHashInput {
            schema_version,
            reducer_version,
            head_log_seq,
            event_order,
            requests,
            apps,
        })
        .expect("runtime projection serialization cannot fail"),
    )
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub enum ExecutionState {
    Requested,
    DispatchStarted,
    ResultObserved,
    Failed,
    ReconcileRequired,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct ExecutionLedgerEntry {
    pub execution_id: String,
    pub source_event_id: String,
    pub intent_hash: String,
    pub state: ExecutionState,
    pub result_ref: Option<String>,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct ExecutionOutboxItem {
    pub execution_id: String,
    pub source_event_id: String,
    pub intent_hash: String,
}

fn validate_bounded(field: &str, value: &str, limit: usize) -> Result<(), RuntimeEventError> {
    if value.is_empty() || value.len() > limit {
        return Err(event_error(RuntimeEventErrorCode::InvalidField, field));
    }
    Ok(())
}

fn validate_optional_bounded(
    field: &str,
    value: Option<&str>,
    limit: usize,
) -> Result<(), RuntimeEventError> {
    if let Some(value) = value {
        validate_bounded(field, value, limit)?;
    }
    Ok(())
}

fn valid_hash(value: &str) -> bool {
    value.len() == 64
        && value
            .bytes()
            .all(|byte| byte.is_ascii_digit() || matches!(byte, b'a'..=b'f'))
}

fn hash_canonical(value: &serde_json::Value) -> String {
    blake3::hash(canonical_json(value).as_bytes())
        .to_hex()
        .to_string()
}

fn event_error(code: RuntimeEventErrorCode, field: &str) -> RuntimeEventError {
    RuntimeEventError {
        code,
        field: Some(field.to_owned()),
    }
}
