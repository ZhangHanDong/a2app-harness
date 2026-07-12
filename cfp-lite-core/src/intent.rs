use serde::Serialize;

use crate::{ProtocolError, ProtocolErrorCode, canonical_json};

#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
pub struct ExecutionIntent {
    action: String,
    payload: serde_json::Value,
    payload_hash: String,
    intent_hash: String,
}

impl ExecutionIntent {
    pub fn try_new(
        action: impl Into<String>,
        payload: serde_json::Value,
    ) -> Result<Self, ProtocolError> {
        let action = action.into();
        if action.is_empty() {
            return Err(invalid_field("action", "required string must not be empty"));
        }

        let payload_hash = hash_canonical_json(&payload);
        let intent_hash = hash_intent(&action, &payload_hash);

        Ok(Self {
            action,
            payload,
            payload_hash,
            intent_hash,
        })
    }

    pub fn from_json_str(
        action: impl Into<String>,
        payload_json: &str,
    ) -> Result<Self, ProtocolError> {
        let payload = serde_json::from_str(payload_json).map_err(|error| {
            invalid_field("payload", format!("payload is not valid JSON: {error}"))
        })?;
        Self::try_new(action, payload)
    }

    pub fn action(&self) -> &str {
        &self.action
    }

    pub fn payload(&self) -> &serde_json::Value {
        &self.payload
    }

    pub fn payload_hash(&self) -> &str {
        &self.payload_hash
    }

    pub fn intent_hash(&self) -> &str {
        &self.intent_hash
    }

    pub fn validate_integrity(&self) -> Result<(), ProtocolError> {
        if self.action.is_empty() {
            return Err(invalid_field("action", "required string must not be empty"));
        }

        let expected_payload_hash = hash_canonical_json(&self.payload);
        if self.payload_hash != expected_payload_hash {
            return Err(invalid_field(
                "payload_hash",
                "payload hash does not match canonical payload",
            ));
        }

        let expected_intent_hash = hash_intent(&self.action, &expected_payload_hash);
        if self.intent_hash != expected_intent_hash {
            return Err(invalid_field(
                "intent_hash",
                "intent hash does not match action and payload hash",
            ));
        }

        Ok(())
    }

    #[cfg(test)]
    pub(crate) fn corrupt_intent_hash_for_test(&mut self) {
        self.intent_hash = "corrupt".into();
    }
}

fn hash_canonical_json(value: &serde_json::Value) -> String {
    blake3::hash(canonical_json(value).as_bytes())
        .to_hex()
        .to_string()
}

fn hash_intent(action: &str, payload_hash: &str) -> String {
    hash_canonical_json(&serde_json::json!({
        "action": action,
        "payload_hash": payload_hash,
    }))
}

fn invalid_field(field: &str, detail: impl Into<String>) -> ProtocolError {
    ProtocolError {
        code: ProtocolErrorCode::InvalidField,
        field: Some(field.into()),
        detail: Some(detail.into()),
    }
}
