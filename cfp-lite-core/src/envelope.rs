use serde::{Deserialize, Serialize};

pub const PROTOCOL_V0_1: &str = "cfp-lite/0.1";

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub enum ProtocolErrorCode {
    UnsupportedProtocolVersion,
    InvalidField,
    UnknownAction,
    UnknownLegacyMessage,
    InvalidManifest,
    ActionForbidden,
    ReviewNotFound,
    ReviewBindingMismatch,
    InvalidReviewTransition,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct ProtocolError {
    pub code: ProtocolErrorCode,
    pub field: Option<String>,
    pub detail: Option<String>,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct ClaimedActor {
    pub kind: String,
    pub id: String,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Envelope {
    pub protocol: String,
    pub event_id: String,
    pub request_id: String,
    pub parent_event_id: Option<String>,
    pub app_id: String,
    pub claimed_actor: Option<ClaimedActor>,
    #[serde(rename = "type")]
    pub event_type: String,
    pub action: String,
    pub payload: serde_json::Value,
    pub created_at: String,
}

impl Envelope {
    pub fn validate(&self) -> Result<(), ProtocolError> {
        if self.protocol != PROTOCOL_V0_1 {
            return Err(ProtocolError {
                code: ProtocolErrorCode::UnsupportedProtocolVersion,
                field: Some("protocol".into()),
                detail: Some(format!("unsupported protocol: {}", self.protocol)),
            });
        }

        for (field, value) in [
            ("event_id", self.event_id.as_str()),
            ("request_id", self.request_id.as_str()),
            ("app_id", self.app_id.as_str()),
        ] {
            if value.is_empty() {
                return Err(invalid_field(field));
            }
        }

        if let Some(actor) = &self.claimed_actor {
            for (field, value) in [
                ("claimed_actor.kind", actor.kind.as_str()),
                ("claimed_actor.id", actor.id.as_str()),
            ] {
                if value.is_empty() {
                    return Err(invalid_field(field));
                }
            }
        }

        for (field, value) in [
            ("type", self.event_type.as_str()),
            ("created_at", self.created_at.as_str()),
        ] {
            if value.is_empty() {
                return Err(invalid_field(field));
            }
        }

        if !valid_action_grammar(&self.action) {
            return Err(ProtocolError {
                code: ProtocolErrorCode::InvalidField,
                field: Some("action".into()),
                detail: Some("action has invalid grammar".into()),
            });
        }

        Ok(())
    }
}

pub(crate) fn valid_action_grammar(action: &str) -> bool {
    !action.is_empty()
        && action.is_ascii()
        && action.split('.').all(|segment| {
            !segment.is_empty()
                && segment
                    .bytes()
                    .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_'))
        })
}

fn invalid_field(field: &str) -> ProtocolError {
    ProtocolError {
        code: ProtocolErrorCode::InvalidField,
        field: Some(field.into()),
        detail: Some("required string must not be empty".into()),
    }
}

pub fn negotiate_protocol(
    local_versions: &[&str],
    peer_versions: &[&str],
) -> Result<String, ProtocolError> {
    for local in local_versions {
        if peer_versions.contains(local) {
            return Ok((*local).into());
        }
    }

    Err(ProtocolError {
        code: ProtocolErrorCode::UnsupportedProtocolVersion,
        field: Some("protocol".into()),
        detail: Some("no common protocol version".into()),
    })
}
