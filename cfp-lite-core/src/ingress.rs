use crate::{
    ClaimedActor, ExecutionIntent, PROTOCOL_V0_1, Principal, ProtocolError, ProtocolErrorCode,
    canonical_json, envelope::valid_action_grammar,
};

const ID_LIMIT: usize = 128;
const ACTION_LIMIT: usize = 128;
const CREATED_AT_LIMIT: usize = 64;
const RAW_PAYLOAD_LIMIT: usize = 131_072;
const CANONICAL_PAYLOAD_LIMIT: usize = 65_536;
const JSON_DEPTH_LIMIT: usize = 32;

#[derive(Clone, Debug, PartialEq)]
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

#[derive(Clone, Debug, PartialEq)]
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

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct IngressStreamKey {
    pub principal_id: String,
    pub producer_id: String,
}

#[derive(Clone, Debug, PartialEq)]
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

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct IngressRejection {
    pub code: ProtocolErrorCode,
    pub field: Option<String>,
}

#[derive(Clone, Debug, PartialEq)]
pub enum IngressAcceptance {
    Accepted(AcceptedIngress),
    Rejected(IngressRejection),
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
