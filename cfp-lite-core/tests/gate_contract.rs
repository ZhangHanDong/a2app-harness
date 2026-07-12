use cfp_lite_core::{
    ActionRegistry, CapabilityManifest, CapabilityRule, ExecutionIntent, GateDecision,
    ParkDecision, PermissionLevel, Principal, ProtocolErrorCode, Scope, evaluate_gate,
};

fn manifest_with<const N: usize>(rules: [(&str, PermissionLevel); N]) -> CapabilityManifest {
    CapabilityManifest {
        manifest_version: "1".into(),
        actions: rules
            .into_iter()
            .map(|(action, permission)| (action.into(), CapabilityRule { permission }))
            .collect(),
    }
}

fn intent(action: &str) -> ExecutionIntent {
    ExecutionIntent::try_new(action, serde_json::json!({"value": 1})).unwrap()
}

fn principal() -> Principal {
    Principal {
        id: "transport:alice".into(),
    }
}

fn scope() -> Scope {
    Scope {
        app_id: "app:chat".into(),
    }
}

#[test]
fn test_gate_refuses_unregistered_action() {
    let registry = ActionRegistry::new(["agent.ask"]);
    let manifest = manifest_with([]);

    assert_eq!(
        evaluate_gate(
            intent("fs.write"),
            principal(),
            scope(),
            &registry,
            &manifest,
        )
        .unwrap(),
        GateDecision::Refuse {
            code: ProtocolErrorCode::UnknownAction,
            action: "fs.write".into(),
        }
    );
}

#[test]
fn test_gate_parks_registered_action_without_permission() {
    let registry = ActionRegistry::new(["agent.ask"]);
    let manifest = manifest_with([]);
    let intent = intent("agent.ask");
    let principal = principal();
    let scope = scope();

    assert_eq!(
        evaluate_gate(
            intent.clone(),
            principal.clone(),
            scope.clone(),
            &registry,
            &manifest,
        )
        .unwrap(),
        GateDecision::Park(ParkDecision {
            intent,
            principal,
            scope,
        })
    );
}

#[test]
fn test_gate_dispatches_auto_and_read_only_actions() {
    let registry = ActionRegistry::new(["agent.status", "agent.ask"]);
    let manifest = manifest_with([
        ("agent.status", PermissionLevel::ReadOnly),
        ("agent.ask", PermissionLevel::AutoExecutable),
    ]);

    for (action, permission) in [
        ("agent.status", PermissionLevel::ReadOnly),
        ("agent.ask", PermissionLevel::AutoExecutable),
    ] {
        let intent = intent(action);
        assert_eq!(
            evaluate_gate(intent.clone(), principal(), scope(), &registry, &manifest).unwrap(),
            GateDecision::Dispatch { intent, permission }
        );
    }
}

#[test]
fn test_gate_refuses_forbidden_action() {
    let registry = ActionRegistry::new(["fs.delete"]);
    let manifest = manifest_with([("fs.delete", PermissionLevel::Forbidden)]);

    assert_eq!(
        evaluate_gate(
            intent("fs.delete"),
            principal(),
            scope(),
            &registry,
            &manifest,
        )
        .unwrap(),
        GateDecision::Refuse {
            code: ProtocolErrorCode::ActionForbidden,
            action: "fs.delete".into(),
        }
    );
}

#[test]
fn test_gate_rejects_empty_principal_or_scope() {
    let registry = ActionRegistry::new(["agent.status"]);
    let manifest = manifest_with([("agent.status", PermissionLevel::ReadOnly)]);

    let empty_principal = evaluate_gate(
        intent("agent.status"),
        Principal { id: String::new() },
        scope(),
        &registry,
        &manifest,
    )
    .unwrap_err();
    assert_eq!(empty_principal.code, ProtocolErrorCode::InvalidField);
    assert_eq!(empty_principal.field.as_deref(), Some("principal.id"));

    let empty_scope = evaluate_gate(
        intent("agent.status"),
        principal(),
        Scope {
            app_id: String::new(),
        },
        &registry,
        &manifest,
    )
    .unwrap_err();
    assert_eq!(empty_scope.code, ProtocolErrorCode::InvalidField);
    assert_eq!(empty_scope.field.as_deref(), Some("scope.app_id"));
}
