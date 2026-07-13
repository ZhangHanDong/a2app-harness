use serde::{Deserialize, Serialize};

use crate::{EXECUTION_SCHEMA_VERSION, ProtocolError, ProtocolErrorCode, canonical_json};

const ACTION_LIMIT: usize = 128;

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct ExecutionIntentSnapshotV1 {
    pub schema_version: u32,
    pub action: String,
    pub payload: serde_json::Value,
    pub payload_hash: String,
    pub intent_hash: String,
}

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
        validate_action(&action)?;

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

    pub fn to_snapshot(&self) -> ExecutionIntentSnapshotV1 {
        ExecutionIntentSnapshotV1 {
            schema_version: EXECUTION_SCHEMA_VERSION,
            action: self.action.clone(),
            payload: self.payload.clone(),
            payload_hash: self.payload_hash.clone(),
            intent_hash: self.intent_hash.clone(),
        }
    }

    pub fn try_from_snapshot(snapshot: ExecutionIntentSnapshotV1) -> Result<Self, ProtocolError> {
        if snapshot.schema_version != EXECUTION_SCHEMA_VERSION {
            return Err(invalid_field(
                "schema_version",
                "unsupported execution intent snapshot schema",
            ));
        }
        validate_action(&snapshot.action)?;
        validate_hash("payload_hash", &snapshot.payload_hash)?;
        validate_hash("intent_hash", &snapshot.intent_hash)?;

        let intent = Self {
            action: snapshot.action,
            payload: snapshot.payload,
            payload_hash: snapshot.payload_hash,
            intent_hash: snapshot.intent_hash,
        };
        intent.validate_integrity()?;
        Ok(intent)
    }

    pub fn validate_integrity(&self) -> Result<(), ProtocolError> {
        validate_action(&self.action)?;
        validate_hash("payload_hash", &self.payload_hash)?;
        validate_hash("intent_hash", &self.intent_hash)?;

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
    pub(crate) fn corrupt_payload_for_test(&mut self) {
        self.payload = serde_json::json!({"message": "tampered"});
    }

    #[cfg(test)]
    pub(crate) fn corrupt_payload_hash_for_test(&mut self) {
        self.payload_hash = "corrupt".into();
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

fn validate_action(action: &str) -> Result<(), ProtocolError> {
    if action.is_empty() || action.len() > ACTION_LIMIT {
        return Err(invalid_field(
            "action",
            "action must contain between 1 and 128 bytes",
        ));
    }
    Ok(())
}

fn validate_hash(field: &str, value: &str) -> Result<(), ProtocolError> {
    if value.len() != 64
        || !value
            .bytes()
            .all(|byte| byte.is_ascii_digit() || matches!(byte, b'a'..=b'f'))
    {
        return Err(invalid_field(field, "hash must be 64 lowercase hex bytes"));
    }
    Ok(())
}

fn invalid_field(field: &str, detail: impl Into<String>) -> ProtocolError {
    ProtocolError {
        code: ProtocolErrorCode::InvalidField,
        field: Some(field.into()),
        detail: Some(detail.into()),
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use super::*;
    use crate::{
        ActionRegistry, CapabilityManifest, ParkDecision, Principal, ReviewChain, ReviewEvent,
        Scope, evaluate_gate,
    };

    fn valid_park(intent: ExecutionIntent) -> ParkDecision {
        ParkDecision {
            intent,
            principal: Principal {
                id: "transport:alice".into(),
            },
            scope: Scope {
                app_id: "app:chat".into(),
            },
        }
    }

    #[test]
    fn test_execution_intent_integrity_is_revalidated() {
        type Corruptor = fn(&mut ExecutionIntent);
        let corruptors: [(Corruptor, &str); 3] = [
            (ExecutionIntent::corrupt_payload_for_test, "payload_hash"),
            (
                ExecutionIntent::corrupt_payload_hash_for_test,
                "payload_hash",
            ),
            (ExecutionIntent::corrupt_intent_hash_for_test, "intent_hash"),
        ];
        let registry = ActionRegistry::new(["agent.ask"]);
        let manifest = CapabilityManifest {
            manifest_version: "1".into(),
            actions: BTreeMap::new(),
        };
        let valid_intent =
            ExecutionIntent::try_new("agent.ask", serde_json::json!({"message": "original"}))
                .unwrap();
        let (original_chain, _) = ReviewChain::new()
            .apply(ReviewEvent::Propose {
                park: valid_park(valid_intent.clone()),
            })
            .unwrap();

        for (corrupt, expected_field) in corruptors {
            let mut tampered = valid_intent.clone();
            corrupt(&mut tampered);

            let gate_result = evaluate_gate(
                tampered.clone(),
                Principal {
                    id: "transport:alice".into(),
                },
                Scope {
                    app_id: "app:chat".into(),
                },
                &registry,
                &manifest,
            );
            let gate_error = gate_result.expect_err("tampered intent must not produce a decision");
            assert_eq!(gate_error.code, ProtocolErrorCode::InvalidField);
            assert_eq!(gate_error.field.as_deref(), Some(expected_field));

            let structural_before = original_chain.clone();
            let bytes_before = serde_json::to_vec(&original_chain).unwrap();
            let review_result = original_chain.apply(ReviewEvent::Propose {
                park: valid_park(tampered),
            });
            let review_error =
                review_result.expect_err("tampered intent must not produce a review outcome");
            assert_eq!(review_error.code, ProtocolErrorCode::InvalidField);
            assert_eq!(review_error.field.as_deref(), Some(expected_field));
            assert_eq!(original_chain, structural_before);
            assert_eq!(serde_json::to_vec(&original_chain).unwrap(), bytes_before);
        }
    }
}
