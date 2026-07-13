use crate::{
    ClaimedActor, ExecutionIntent, PROTOCOL_V0_1, Principal, ProtocolError, ProtocolErrorCode,
    canonical_json, envelope::valid_action_grammar,
};
use serde::Serialize;
use std::collections::BTreeMap;

const ID_LIMIT: usize = 128;
const ACTION_LIMIT: usize = 128;
const CREATED_AT_LIMIT: usize = 64;
const RAW_PAYLOAD_LIMIT: usize = 131_072;
const CANONICAL_PAYLOAD_LIMIT: usize = 65_536;
const JSON_DEPTH_LIMIT: usize = 32;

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

#[derive(Clone, Debug, Eq, Ord, PartialEq, PartialOrd, Serialize)]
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

#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
pub struct IngressRejection {
    pub code: ProtocolErrorCode,
    pub field: Option<String>,
}

#[derive(Clone, Debug, PartialEq)]
pub enum IngressAcceptance {
    Accepted(AcceptedIngress),
    Rejected(IngressRejection),
}

#[derive(Clone, Debug, PartialEq, Serialize)]
enum StoredIngress {
    Accepted {
        fingerprint: String,
        accepted: AcceptedIngress,
    },
    Rejected {
        fingerprint: String,
        ingress_id: String,
        rejection: IngressRejection,
    },
}

impl StoredIngress {
    fn ingress_id(&self) -> &str {
        match self {
            Self::Accepted { accepted, .. } => accepted.item().ingress_id(),
            Self::Rejected { ingress_id, .. } => ingress_id,
        }
    }
}

#[derive(Clone, Debug, Default, PartialEq, Serialize)]
struct IngressStreamState {
    ack_cursor: u64,
    entries: BTreeMap<u64, StoredIngress>,
}

#[derive(Clone, Debug, PartialEq, Serialize)]
struct IngressIdBinding {
    stream_key: IngressStreamKey,
    producer_sequence: u64,
    fingerprint: String,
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

    let stored = match raw.validate() {
        Ok(item) => {
            let intent = ExecutionIntent::try_new(item.action.clone(), item.payload.clone())?;
            StoredIngress::Accepted {
                fingerprint: fingerprint.clone(),
                accepted: AcceptedIngress {
                    item,
                    principal,
                    stream_key: stream_key.clone(),
                    intent,
                },
            }
        }
        Err(error) => StoredIngress::Rejected {
            fingerprint: fingerprint.clone(),
            ingress_id: ingress_id.clone(),
            rejection: IngressRejection {
                code: error.code,
                field: error.field,
            },
        },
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
        });
    }

    let mut outcomes = Vec::new();
    let mut accepted_batch = Vec::new();
    let stream = next_state.stream_mut(&stream_key);
    while let Some(next_sequence) = stream.ack_cursor.checked_add(1) {
        let Some(entry) = stream.entries.get(&next_sequence) else {
            break;
        };
        stream.ack_cursor = next_sequence;
        match entry {
            StoredIngress::Accepted { accepted, .. } => {
                accepted_batch.push(accepted.clone());
                outcomes.push(IngressOutcome::Accepted {
                    stream_key: stream_key.clone(),
                    producer_sequence: next_sequence,
                    ingress_id: entry.ingress_id().to_owned(),
                    ack_cursor_after: stream.ack_cursor,
                });
            }
            StoredIngress::Rejected {
                ingress_id,
                rejection,
                ..
            } => outcomes.push(rejected_outcome(
                ingress_id,
                rejection,
                &stream_key,
                next_sequence,
                stream.ack_cursor,
            )),
        }
    }

    Ok(IngressTransition {
        next_state,
        outcomes,
        accepted_batch,
    })
}

fn raw_fingerprint(raw: &RawIngressItem) -> String {
    let serialized = serde_json::to_string(raw).expect("RawIngressItem serialization cannot fail");
    blake3::hash(serialized.as_bytes()).to_hex().to_string()
}

fn unchanged_transition(state: &IngressState, outcome: IngressOutcome) -> IngressTransition {
    IngressTransition {
        next_state: state.clone(),
        outcomes: Vec::from([outcome]),
        accepted_batch: Vec::new(),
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
