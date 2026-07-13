use autosurgeon::{hydrate, reconcile};
use shared::{
    AgentDoc, AppStatus, DebugCommand, IngressAck, IngressDoc, NotifyInboxItem, PendingApp,
    WireClaimedActor,
    cfp_lite::{
        ClaimedActor, IngressOutcome, IngressState, Principal, ProtocolErrorCode, RawIngressItem,
        plan_ingress,
    },
};
use std::collections::BTreeSet;
use std::fs;
use std::path::{Path, PathBuf};

fn ci_workflow_path() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("../.github/workflows/ci.yml")
}

#[test]
fn test_s4a_ci_contract_gate_is_present() {
    let workflow = fs::read_to_string(ci_workflow_path()).expect("read CI workflow");
    let run_commands = workflow
        .lines()
        .filter_map(|line| line.trim().strip_prefix("run:"))
        .map(str::trim)
        .collect::<BTreeSet<_>>();

    for command in [
        "agent-spec parse specs/cfp-lite-core-s1.spec",
        "agent-spec lint specs/cfp-lite-core-s1.spec --min-score 0.7",
        "agent-spec parse specs/cfp-lite-core-s2-gate-review.spec",
        "agent-spec lint specs/cfp-lite-core-s2-gate-review.spec --min-score 0.7",
        "agent-spec parse specs/cfp-lite-s3-makepad-fork-notify.spec",
        "agent-spec lint specs/cfp-lite-s3-makepad-fork-notify.spec --min-score 0.7",
        "agent-spec parse specs/cfp-lite-s4a-typed-ingress-kernel.spec",
        "agent-spec lint specs/cfp-lite-s4a-typed-ingress-kernel.spec --min-score 0.7",
    ] {
        assert!(
            run_commands.contains(command),
            "CI workflow is missing exact contract command: {command}"
        );
    }
}

#[test]
fn test_ingress_doc_automerge_round_trip_and_core_conversion() {
    let valid_payload = " {\n  \"message\" : \"hello\"\n} ";
    let invalid_payload = "  { not-json \n";
    let oversized_payload = format!("{}null", " ".repeat(131_069));
    assert_eq!(oversized_payload.len(), 131_073);

    let mut ingress = IngressDoc::default();
    ingress.notify_items = vec![
        NotifyInboxItem {
            protocol: "cfp-lite/0.1".into(),
            producer_id: "makepad-host".into(),
            producer_sequence: 1,
            ingress_id: "ingress-1".into(),
            request_id: "request-1".into(),
            app_id: "app:chat".into(),
            claimed_actor: Some(WireClaimedActor {
                kind: "agent".into(),
                id: "forged-admin".into(),
            }),
            action: "agent.ask".into(),
            payload_json: valid_payload.into(),
            created_at: "2026-07-13T00:00:00Z".into(),
        },
        NotifyInboxItem {
            protocol: "cfp-lite/0.1".into(),
            producer_id: "makepad-host".into(),
            producer_sequence: 2,
            ingress_id: "ingress-2".into(),
            request_id: "request-2".into(),
            app_id: "app:chat".into(),
            claimed_actor: None,
            action: "agent.ask".into(),
            payload_json: invalid_payload.into(),
            created_at: "2026-07-13T00:00:01Z".into(),
        },
        NotifyInboxItem {
            protocol: "cfp-lite/0.1".into(),
            producer_id: "makepad-host".into(),
            producer_sequence: 3,
            ingress_id: "ingress-3".into(),
            request_id: "request-3".into(),
            app_id: "app:chat".into(),
            claimed_actor: None,
            action: "agent.ask".into(),
            payload_json: oversized_payload.clone(),
            created_at: "2026-07-13T00:00:02Z".into(),
        },
    ];
    ingress.acks = vec![IngressAck {
        transport_principal_id: "transport:ack-projection-only".into(),
        producer_id: "makepad-host".into(),
        through_sequence: 41,
    }];

    let mut ingress_doc = automerge::Automerge::new();
    {
        let mut tx = ingress_doc.transaction();
        reconcile(&mut tx, &ingress).expect("reconcile ingress document");
        tx.commit();
    }
    let hydrated: IngressDoc = hydrate(&ingress_doc).expect("hydrate ingress document");

    assert_eq!(hydrated, ingress);
    assert_eq!(hydrated.schema_version, 1);
    assert_eq!(hydrated.notify_items.len(), 3);
    assert_eq!(hydrated.acks.len(), 1);
    let valid_wire = &hydrated.notify_items[0];
    assert_eq!(valid_wire.protocol, "cfp-lite/0.1");
    assert_eq!(valid_wire.producer_id, "makepad-host");
    assert_eq!(valid_wire.producer_sequence, 1);
    assert_eq!(valid_wire.ingress_id, "ingress-1");
    assert_eq!(valid_wire.request_id, "request-1");
    assert_eq!(valid_wire.app_id, "app:chat");
    assert_eq!(
        valid_wire.claimed_actor,
        Some(WireClaimedActor {
            kind: "agent".into(),
            id: "forged-admin".into(),
        })
    );
    assert_eq!(valid_wire.action, "agent.ask");
    assert_eq!(valid_wire.payload_json, valid_payload);
    assert_eq!(valid_wire.created_at, "2026-07-13T00:00:00Z");
    let invalid_wire = &hydrated.notify_items[1];
    assert_eq!(invalid_wire.protocol, "cfp-lite/0.1");
    assert_eq!(invalid_wire.producer_id, "makepad-host");
    assert_eq!(invalid_wire.producer_sequence, 2);
    assert_eq!(invalid_wire.ingress_id, "ingress-2");
    assert_eq!(invalid_wire.request_id, "request-2");
    assert_eq!(invalid_wire.app_id, "app:chat");
    assert_eq!(invalid_wire.claimed_actor, None);
    assert_eq!(invalid_wire.action, "agent.ask");
    assert_eq!(invalid_wire.payload_json, invalid_payload);
    assert_eq!(invalid_wire.created_at, "2026-07-13T00:00:01Z");
    let oversized_wire = &hydrated.notify_items[2];
    assert_eq!(oversized_wire.protocol, "cfp-lite/0.1");
    assert_eq!(oversized_wire.producer_id, "makepad-host");
    assert_eq!(oversized_wire.producer_sequence, 3);
    assert_eq!(oversized_wire.ingress_id, "ingress-3");
    assert_eq!(oversized_wire.request_id, "request-3");
    assert_eq!(oversized_wire.app_id, "app:chat");
    assert_eq!(oversized_wire.claimed_actor, None);
    assert_eq!(oversized_wire.action, "agent.ask");
    assert_eq!(oversized_wire.payload_json, oversized_payload);
    assert_eq!(oversized_wire.payload_json.len(), 131_073);
    assert_eq!(oversized_wire.created_at, "2026-07-13T00:00:02Z");
    assert_eq!(
        hydrated.acks[0],
        IngressAck {
            transport_principal_id: "transport:ack-projection-only".into(),
            producer_id: "makepad-host".into(),
            through_sequence: 41,
        }
    );

    let valid_raw: RawIngressItem = valid_wire.clone().into();
    assert_eq!(valid_raw.protocol, "cfp-lite/0.1");
    assert_eq!(valid_raw.producer_id, "makepad-host");
    assert_eq!(valid_raw.producer_sequence, 1);
    assert_eq!(valid_raw.ingress_id, "ingress-1");
    assert_eq!(valid_raw.request_id, "request-1");
    assert_eq!(valid_raw.app_id, "app:chat");
    assert_eq!(
        valid_raw.claimed_actor,
        Some(ClaimedActor {
            kind: "agent".into(),
            id: "forged-admin".into(),
        })
    );
    assert_eq!(valid_raw.action, "agent.ask");
    assert_eq!(valid_raw.payload_json, valid_payload);
    assert_eq!(valid_raw.created_at, "2026-07-13T00:00:00Z");

    let invalid_raw: RawIngressItem = invalid_wire.clone().into();
    assert_eq!(
        invalid_raw,
        RawIngressItem {
            protocol: "cfp-lite/0.1".into(),
            producer_id: "makepad-host".into(),
            producer_sequence: 2,
            ingress_id: "ingress-2".into(),
            request_id: "request-2".into(),
            app_id: "app:chat".into(),
            claimed_actor: None,
            action: "agent.ask".into(),
            payload_json: invalid_payload.into(),
            created_at: "2026-07-13T00:00:01Z".into(),
        }
    );
    let oversized_raw: RawIngressItem = oversized_wire.clone().into();
    assert_eq!(oversized_raw.payload_json, oversized_payload);
    assert_eq!(oversized_raw.payload_json.len(), 131_073);

    let transport_principal = Principal {
        id: "transport:makepad-host".into(),
    };
    let valid_transition = plan_ingress(
        &IngressState::default(),
        transport_principal.clone(),
        valid_raw,
    )
    .expect("valid wire item should produce a transition");
    assert_eq!(
        valid_transition.outcomes,
        vec![IngressOutcome::Accepted {
            stream_key: shared::cfp_lite::IngressStreamKey {
                principal_id: "transport:makepad-host".into(),
                producer_id: "makepad-host".into(),
            },
            producer_sequence: 1,
            ingress_id: "ingress-1".into(),
            ack_cursor_after: 1,
        }]
    );
    assert_eq!(valid_transition.accepted_batch.len(), 1);
    let accepted = &valid_transition.accepted_batch[0];
    assert_eq!(
        accepted.item().payload().to_string(),
        r#"{"message":"hello"}"#
    );
    assert_eq!(accepted.intent().action(), "agent.ask");
    assert_eq!(accepted.intent().payload(), accepted.item().payload());
    assert_eq!(
        accepted.intent().payload().to_string(),
        r#"{"message":"hello"}"#
    );
    accepted
        .intent()
        .validate_integrity()
        .expect("planner must produce an internally consistent execution intent");
    assert_eq!(accepted.principal().id, "transport:makepad-host");
    assert_eq!(
        accepted
            .item()
            .claimed_actor()
            .expect("claimed actor remains attached to the item")
            .id,
        "forged-admin"
    );

    let invalid_transition = plan_ingress(
        &valid_transition.next_state,
        transport_principal.clone(),
        invalid_raw,
    )
    .expect("invalid JSON is a terminal item outcome, not a planner error");
    assert_eq!(
        invalid_transition.outcomes,
        vec![IngressOutcome::Rejected {
            stream_key: shared::cfp_lite::IngressStreamKey {
                principal_id: "transport:makepad-host".into(),
                producer_id: "makepad-host".into(),
            },
            producer_sequence: 2,
            ingress_id: "ingress-2".into(),
            ack_cursor_after: 2,
            code: ProtocolErrorCode::InvalidField,
            field: Some("payload".into()),
        }]
    );
    assert!(invalid_transition.accepted_batch.is_empty());
    assert_eq!(
        invalid_transition.next_state.ack_cursor(
            &Principal {
                id: "transport:makepad-host".into(),
            },
            "makepad-host"
        ),
        2
    );

    let oversized_transition = plan_ingress(
        &invalid_transition.next_state,
        transport_principal.clone(),
        oversized_raw,
    )
    .expect("oversized valid JSON is a terminal item outcome, not a planner error");
    assert_eq!(
        oversized_transition.outcomes,
        vec![IngressOutcome::Rejected {
            stream_key: shared::cfp_lite::IngressStreamKey {
                principal_id: "transport:makepad-host".into(),
                producer_id: "makepad-host".into(),
            },
            producer_sequence: 3,
            ingress_id: "ingress-3".into(),
            ack_cursor_after: 3,
            code: ProtocolErrorCode::InvalidField,
            field: Some("payload".into()),
        }]
    );
    assert!(oversized_transition.accepted_batch.is_empty());
    assert_eq!(
        oversized_transition
            .next_state
            .ack_cursor(&transport_principal, "makepad-host"),
        3
    );

    let default_legacy = AgentDoc::default();
    let mut default_legacy_doc = automerge::Automerge::new();
    {
        let mut tx = default_legacy_doc.transaction();
        reconcile(&mut tx, &default_legacy).expect("reconcile default legacy agent document");
        tx.commit();
    }
    let hydrated_default_legacy: AgentDoc =
        hydrate(&default_legacy_doc).expect("hydrate default legacy agent document");
    assert_eq!(hydrated_default_legacy, default_legacy);

    let legacy = AgentDoc {
        pending_app: Some(PendingApp {
            id: "legacy-app".into(),
            splash_body: "Label{text:\"legacy\"}".into(),
            status: AppStatus::Launched,
        }),
        extension_requests: true,
        should_exit: true,
        user_response: Some("legacy-user-response".into()),
        user_response_version: 9,
        error_message: Some("legacy-error".into()),
        debug_command: Some(DebugCommand {
            command: "widget_snapshot".into(),
            params: "{}".into(),
        }),
        debug_response: Some("legacy-debug-response".into()),
        pi_response: Some("legacy-pi-response".into()),
        streaming_text: Some("legacy-streaming-text".into()),
        panic_backtrace: Some("legacy-backtrace".into()),
        authority_head: None,
        gate_execution_views: Vec::new(),
        review_views: Vec::new(),
    };
    let mut legacy_doc = automerge::Automerge::new();
    {
        let mut tx = legacy_doc.transaction();
        reconcile(&mut tx, &legacy).expect("reconcile legacy agent document");
        tx.commit();
    }
    let hydrated_legacy: AgentDoc = hydrate(&legacy_doc).expect("hydrate legacy agent document");
    assert_eq!(hydrated_legacy, legacy);
}
