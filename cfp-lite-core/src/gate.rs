use serde::Serialize;

use crate::{
    ActionRegistry, CapabilityManifest, ExecutionIntent, PermissionLevel, ProtocolError,
    ProtocolErrorCode,
};

#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
pub struct Principal {
    pub id: String,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
pub struct Scope {
    pub app_id: String,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
pub struct ParkDecision {
    pub intent: ExecutionIntent,
    pub principal: Principal,
    pub scope: Scope,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
pub enum GateDecision {
    Dispatch {
        intent: ExecutionIntent,
        permission: PermissionLevel,
    },
    Park(ParkDecision),
    Refuse {
        code: ProtocolErrorCode,
        action: String,
    },
}

pub fn evaluate_gate(
    intent: ExecutionIntent,
    principal: Principal,
    scope: Scope,
    registry: &ActionRegistry,
    manifest: &CapabilityManifest,
) -> Result<GateDecision, ProtocolError> {
    intent.validate_integrity()?;

    if principal.id.is_empty() {
        return Err(invalid_context("principal.id"));
    }

    if scope.app_id.is_empty() {
        return Err(invalid_context("scope.app_id"));
    }

    manifest.validate()?;

    let action = intent.action().to_owned();
    let permission = match manifest.permission_for(registry, &action) {
        Ok(permission) => permission,
        Err(error) if error.code == ProtocolErrorCode::UnknownAction => {
            return Ok(GateDecision::Refuse {
                code: ProtocolErrorCode::UnknownAction,
                action,
            });
        }
        Err(error) => return Err(error),
    };

    Ok(match permission {
        PermissionLevel::ReadOnly | PermissionLevel::AutoExecutable => {
            GateDecision::Dispatch { intent, permission }
        }
        PermissionLevel::RequiresConfirmation => GateDecision::Park(ParkDecision {
            intent,
            principal,
            scope,
        }),
        PermissionLevel::Forbidden => GateDecision::Refuse {
            code: ProtocolErrorCode::ActionForbidden,
            action,
        },
    })
}

fn invalid_context(field: &str) -> ProtocolError {
    ProtocolError {
        code: ProtocolErrorCode::InvalidField,
        field: Some(field.into()),
        detail: Some("required string must not be empty".into()),
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use super::*;

    #[test]
    fn test_gate_validation_order_and_invalid_manifest() {
        let registry = ActionRegistry::new(["agent.status"]);
        let invalid_manifest = CapabilityManifest {
            manifest_version: String::new(),
            actions: BTreeMap::new(),
        };
        let principal = Principal { id: String::new() };
        let scope = Scope {
            app_id: String::new(),
        };

        let mut corrupt_intent =
            ExecutionIntent::try_new("agent.status", serde_json::json!({})).unwrap();
        corrupt_intent.corrupt_intent_hash_for_test();
        let invalid_intent = evaluate_gate(
            corrupt_intent,
            principal.clone(),
            scope.clone(),
            &registry,
            &invalid_manifest,
        )
        .unwrap_err();
        assert_eq!(invalid_intent.code, ProtocolErrorCode::InvalidField);
        assert_eq!(invalid_intent.field.as_deref(), Some("intent_hash"));

        let invalid_principal = evaluate_gate(
            ExecutionIntent::try_new("agent.status", serde_json::json!({})).unwrap(),
            principal,
            scope.clone(),
            &registry,
            &invalid_manifest,
        )
        .unwrap_err();
        assert_eq!(invalid_principal.code, ProtocolErrorCode::InvalidField);
        assert_eq!(invalid_principal.field.as_deref(), Some("principal.id"));

        let invalid_scope = evaluate_gate(
            ExecutionIntent::try_new("agent.status", serde_json::json!({})).unwrap(),
            Principal {
                id: "transport:alice".into(),
            },
            scope,
            &registry,
            &invalid_manifest,
        )
        .unwrap_err();
        assert_eq!(invalid_scope.code, ProtocolErrorCode::InvalidField);
        assert_eq!(invalid_scope.field.as_deref(), Some("scope.app_id"));

        let invalid_manifest = evaluate_gate(
            ExecutionIntent::try_new("agent.status", serde_json::json!({})).unwrap(),
            Principal {
                id: "transport:alice".into(),
            },
            Scope {
                app_id: "app:chat".into(),
            },
            &registry,
            &invalid_manifest,
        )
        .unwrap_err();
        assert_eq!(invalid_manifest.code, ProtocolErrorCode::InvalidManifest);
        assert_eq!(invalid_manifest.field.as_deref(), Some("manifest_version"));

        let unregistered_action_and_invalid_manifest = evaluate_gate(
            ExecutionIntent::try_new("agent.status", serde_json::json!({})).unwrap(),
            Principal {
                id: "transport:alice".into(),
            },
            Scope {
                app_id: "app:chat".into(),
            },
            &ActionRegistry::new(std::iter::empty::<String>()),
            &CapabilityManifest {
                manifest_version: String::new(),
                actions: BTreeMap::new(),
            },
        )
        .unwrap_err();
        assert_eq!(
            unregistered_action_and_invalid_manifest.code,
            ProtocolErrorCode::InvalidManifest
        );
        assert_eq!(
            unregistered_action_and_invalid_manifest.field.as_deref(),
            Some("manifest_version")
        );
    }
}
