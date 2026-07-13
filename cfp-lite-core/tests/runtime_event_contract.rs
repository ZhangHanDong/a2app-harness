use std::collections::BTreeMap;

use cfp_lite_core::{
    ClaimedActor, ExecutionLedgerEntry, ExecutionOutboxItem, ExecutionState, IngressState,
    IngressTerminalFact, Principal, RUNTIME_REDUCER_VERSION, RawIngressItem, RuntimeEvent,
    RuntimeEventBodyV1, RuntimeEventErrorCode, RuntimeProjection, RuntimeProjectionSnapshotV1,
    canonical_json, plan_ingress,
};

fn canonical_hash(value: &serde_json::Value) -> String {
    blake3::hash(canonical_json(value).as_bytes())
        .to_hex()
        .to_string()
}

fn recompute_untrusted_snapshot_hash(snapshot: &mut RuntimeProjectionSnapshotV1) {
    let mut value = serde_json::to_value(&*snapshot).unwrap();
    value.as_object_mut().unwrap().remove("projection_hash");
    snapshot.projection_hash = canonical_hash(&value);
}

fn raw_item(sequence: u64, ingress_id: &str, request_id: &str, app_id: &str) -> RawIngressItem {
    RawIngressItem {
        protocol: "cfp-lite/0.1".into(),
        producer_id: "makepad-host:test".into(),
        producer_sequence: sequence,
        ingress_id: ingress_id.into(),
        request_id: request_id.into(),
        app_id: app_id.into(),
        claimed_actor: Some(ClaimedActor {
            kind: "agent".into(),
            id: "claimed-secret".into(),
        }),
        action: "agent.ask".into(),
        payload_json: r#"{"message":"payload-secret"}"#.into(),
        created_at: "2026-07-13T00:00:00Z".into(),
    }
}

fn terminal(raw: RawIngressItem) -> IngressTerminalFact {
    let transition = plan_ingress(
        &IngressState::default(),
        Principal {
            id: "transport:makepad-host:test".into(),
        },
        raw,
    )
    .expect("fixture ingress must bind");
    transition
        .terminal_facts
        .into_iter()
        .next()
        .expect("fixture ingress must be terminal")
}

fn proposed_event(log_seq: u64, ingress_id: &str, request_id: &str, app_id: &str) -> RuntimeEvent {
    let IngressTerminalFact::Accepted(accepted) =
        terminal(raw_item(1, ingress_id, request_id, app_id))
    else {
        panic!("fixture must be accepted")
    };
    RuntimeEvent::interaction_proposed(log_seq, &accepted, None)
        .expect("accepted ingress must form a proposed event")
}

fn rejected_event(log_seq: u64, ingress_id: &str, parent: Option<&str>) -> RuntimeEvent {
    let mut raw = raw_item(1, ingress_id, "request-rejected", "app:a");
    raw.payload_json = r#"{"secret":"unterminated""#.into();
    let IngressTerminalFact::Rejected(rejected) = terminal(raw) else {
        panic!("fixture must be rejected")
    };
    RuntimeEvent::interaction_rejected(log_seq, &rejected, parent.map(str::to_owned))
        .expect("redacted ingress must form a rejected event")
}

#[test]
fn test_runtime_event_reducer_rebuilds_projection_and_fails_closed() {
    assert_eq!(RUNTIME_REDUCER_VERSION, 1u32);
    let event_1 = proposed_event(1, "event-1", "request-1", "app:a");
    let mut event_2 = rejected_event(2, "event-2", Some("event-1"));
    let mut event_3 = proposed_event(3, "event-3", "request-3", "app:b");
    event_3.parent_event_id = Some("event-2".into());
    let history = vec![event_1.clone(), event_2.clone(), event_3.clone()];

    let rebuilt_a = RuntimeProjection::rebuild(&history).expect("valid history must reduce");
    let rebuilt_b = RuntimeProjection::rebuild(&history).expect("replay must be deterministic");
    assert_eq!(
        serde_json::to_vec(&rebuilt_a).unwrap(),
        serde_json::to_vec(&rebuilt_b).unwrap()
    );
    assert_eq!(rebuilt_a.head_log_seq(), 3);
    assert_eq!(rebuilt_a.event_order(), &["event-1", "event-2", "event-3"]);
    assert!(
        rebuilt_a
            .requests()
            .get("app:a")
            .unwrap()
            .contains_key("request-1")
    );
    assert!(
        rebuilt_a
            .requests()
            .get("app:b")
            .unwrap()
            .contains_key("request-3")
    );
    assert_eq!(rebuilt_a.projection_hash().len(), 64);

    let RuntimeEventBodyV1::InteractionProposed(proposed) = &event_1.body else {
        panic!("fixture must be proposed")
    };
    let expected_actor_hash = canonical_hash(&serde_json::json!({
        "kind": "agent",
        "id": "claimed-secret",
    }));
    let expected_payload_hash = canonical_hash(&serde_json::json!({
        "message": "payload-secret",
    }));
    let expected_intent_hash = canonical_hash(&serde_json::json!({
        "action": "agent.ask",
        "payload_hash": expected_payload_hash,
    }));
    assert_eq!(
        proposed.claimed_actor_hash.as_deref(),
        Some(expected_actor_hash.as_str())
    );
    assert_eq!(proposed.payload_hash, expected_payload_hash);
    assert_eq!(proposed.intent_hash, expected_intent_hash);
    assert_eq!(
        serde_json::to_value(&event_1).unwrap(),
        serde_json::json!({
            "schema_version": 1,
            "log_seq": 1,
            "event_id": "event-1",
            "parent_event_id": null,
            "event_type": "interaction.proposed",
            "body": {
                "kind": "InteractionProposed",
                "fact": {
                    "request_id": "request-1",
                    "app_id": "app:a",
                    "principal_id": "transport:makepad-host:test",
                    "producer_id": "makepad-host:test",
                    "producer_sequence": 1,
                    "action": "agent.ask",
                    "created_at": "2026-07-13T00:00:00Z",
                    "claimed_actor_hash": expected_actor_hash,
                    "payload_hash": proposed.payload_hash,
                    "intent_hash": proposed.intent_hash,
                },
            },
        })
    );

    let empty = RuntimeProjection::default();
    let empty_hash = canonical_hash(&serde_json::json!({
        "schema_version": 1,
        "reducer_version": 1,
        "head_log_seq": 0,
        "event_order": [],
        "requests": {},
        "apps": {},
    }));
    assert_eq!(
        serde_json::to_value(&empty).unwrap(),
        serde_json::json!({
            "schema_version": 1,
            "reducer_version": 1,
            "head_log_seq": 0,
            "event_order": [],
            "requests": {},
            "apps": {},
            "projection_hash": empty_hash,
        })
    );
    assert_eq!(
        serde_json::to_string(&empty).unwrap(),
        format!(
            "{{\"schema_version\":1,\"reducer_version\":1,\"head_log_seq\":0,\"event_order\":[],\"requests\":{{}},\"apps\":{{}},\"projection_hash\":\"{}\"}}",
            empty.projection_hash()
        )
    );

    let before = serde_json::to_vec(&rebuilt_a).unwrap();
    let mut invalid_batches = Vec::new();

    let mut duplicate = proposed_event(4, "event-4", "request-4", "app:a");
    duplicate.event_id = "event-2".into();
    invalid_batches.push((
        vec![duplicate],
        RuntimeEventErrorCode::DuplicateEventId,
        "event_id",
    ));

    let gap = proposed_event(5, "event-gap", "request-gap", "app:a");
    invalid_batches.push((
        vec![gap],
        RuntimeEventErrorCode::InvalidLogSequence,
        "log_seq",
    ));
    invalid_batches.push((
        vec![event_3.clone()],
        RuntimeEventErrorCode::InvalidLogSequence,
        "log_seq",
    ));

    let mut self_parent = proposed_event(4, "event-self", "request-self", "app:a");
    self_parent.parent_event_id = Some("event-self".into());
    invalid_batches.push((
        vec![self_parent],
        RuntimeEventErrorCode::InvalidParent,
        "parent_event_id",
    ));

    let mut orphan = proposed_event(4, "event-orphan", "request-orphan", "app:a");
    orphan.parent_event_id = Some("missing".into());
    invalid_batches.push((
        vec![orphan],
        RuntimeEventErrorCode::InvalidParent,
        "parent_event_id",
    ));

    let mut forward = proposed_event(4, "event-forward", "request-forward", "app:a");
    forward.parent_event_id = Some("event-later".into());
    let later = proposed_event(5, "event-later", "request-later", "app:a");
    invalid_batches.push((
        vec![forward, later],
        RuntimeEventErrorCode::InvalidParent,
        "parent_event_id",
    ));

    let mut malformed_hash = proposed_event(4, "event-hash", "request-hash", "app:a");
    let RuntimeEventBodyV1::InteractionProposed(body) = &mut malformed_hash.body else {
        panic!("fixture must be proposed")
    };
    body.payload_hash = "not-a-hash".into();
    invalid_batches.push((
        vec![malformed_hash],
        RuntimeEventErrorCode::InvalidField,
        "body.payload_hash",
    ));

    let mut valid_hex_wrong_intent = proposed_event(4, "event-intent", "request-intent", "app:a");
    let RuntimeEventBodyV1::InteractionProposed(body) = &mut valid_hex_wrong_intent.body else {
        panic!("fixture must be proposed")
    };
    body.intent_hash = "0".repeat(64);
    invalid_batches.push((
        vec![valid_hex_wrong_intent],
        RuntimeEventErrorCode::InvalidField,
        "body.intent_hash",
    ));

    event_2.event_type = "interaction.proposed".into();
    event_2.log_seq = 4;
    invalid_batches.push((vec![event_2], RuntimeEventErrorCode::InvalidField, "type"));

    for (invalid, expected_code, expected_field) in invalid_batches {
        let error = rebuilt_a.apply(&invalid).unwrap_err();
        assert_eq!(error.code, expected_code);
        assert_eq!(error.field.as_deref(), Some(expected_field));
        assert_eq!(serde_json::to_vec(&rebuilt_a).unwrap(), before);
    }

    let valid_first = proposed_event(4, "event-valid", "request-valid", "app:a");
    let mut invalid_second = proposed_event(5, "event-invalid", "request-invalid", "app:a");
    let RuntimeEventBodyV1::InteractionProposed(body) = &mut invalid_second.body else {
        panic!("fixture must be proposed")
    };
    body.intent_hash = "f".repeat(64);
    let error = rebuilt_a.apply(&[valid_first, invalid_second]).unwrap_err();
    assert_eq!(error.code, RuntimeEventErrorCode::InvalidField);
    assert_eq!(error.field.as_deref(), Some("body.intent_hash"));
    assert_eq!(serde_json::to_vec(&rebuilt_a).unwrap(), before);

    let mut wrong_actor = proposed_event(4, "event-actor", "request-actor", "app:a");
    let RuntimeEventBodyV1::InteractionProposed(body) = &mut wrong_actor.body else {
        panic!("fixture must be proposed")
    };
    body.claimed_actor_hash = Some("0".repeat(64));
    assert!(
        wrong_actor.validate().is_ok(),
        "a hash-only actor fact can validate shape but cannot self-certify its absent preimage"
    );
    assert_ne!(
        wrong_actor,
        proposed_event(4, "event-actor", "request-actor", "app:a")
    );

    let mut cursor: RuntimeProjectionSnapshotV1 = rebuilt_a.to_snapshot();
    cursor.head_log_seq = 4;
    recompute_untrusted_snapshot_hash(&mut cursor);
    let error = RuntimeProjection::verify_snapshot(&history, &cursor).unwrap_err();
    assert_eq!(error.code, RuntimeEventErrorCode::CursorOutOfRange);
    assert_eq!(error.field.as_deref(), Some("projection.head_log_seq"));
    assert_eq!(serde_json::to_vec(&rebuilt_a).unwrap(), before);

    for mutate in [
        |snapshot: &mut RuntimeProjectionSnapshotV1| {
            let forged_request = snapshot.requests["app:a"]["request-1"].clone();
            snapshot
                .apps
                .get_mut("app:a")
                .unwrap()
                .request_ids
                .insert("forged-request".into());
            snapshot
                .requests
                .entry("app:a".into())
                .or_default()
                .insert("forged-request".into(), forged_request);
        },
        |snapshot: &mut RuntimeProjectionSnapshotV1| {
            snapshot
                .requests
                .get_mut("app:a")
                .unwrap()
                .get_mut("request-1")
                .unwrap()
                .state = cfp_lite_core::ProjectedInteractionState::Rejected;
        },
    ] {
        let mut forged = rebuilt_a.to_snapshot();
        mutate(&mut forged);
        recompute_untrusted_snapshot_hash(&mut forged);
        let error = RuntimeProjection::verify_snapshot(&history, &forged).unwrap_err();
        assert_eq!(error.code, RuntimeEventErrorCode::InvalidProjection);
        assert_eq!(error.field.as_deref(), Some("projection"));
        assert_eq!(serde_json::to_vec(&rebuilt_a).unwrap(), before);
    }

    let event_bytes = String::from_utf8(serde_json::to_vec(&history).unwrap()).unwrap();
    assert!(!event_bytes.contains("payload-secret"));
    assert!(!event_bytes.contains("claimed-secret"));
}

#[test]
fn test_execution_ledger_types_are_inert_until_s4d() {
    let states = [
        ExecutionState::Requested,
        ExecutionState::DispatchStarted,
        ExecutionState::ResultObserved,
        ExecutionState::Failed,
        ExecutionState::ReconcileRequired,
    ];
    for state in states {
        let entry = ExecutionLedgerEntry {
            execution_id: "execution-1".into(),
            source_event_id: "event-1".into(),
            intent_hash: "a".repeat(64),
            state,
            result_ref: Some("result:1".into()),
        };
        let bytes = serde_json::to_vec(&entry).unwrap();
        assert_eq!(
            serde_json::from_slice::<ExecutionLedgerEntry>(&bytes).unwrap(),
            entry
        );
    }

    let outbox = ExecutionOutboxItem {
        execution_id: "execution-1".into(),
        source_event_id: "event-1".into(),
        intent_hash: "b".repeat(64),
    };
    let bytes = serde_json::to_vec(&outbox).unwrap();
    assert_eq!(
        serde_json::from_slice::<ExecutionOutboxItem>(&bytes).unwrap(),
        outbox
    );

    let ledger = BTreeMap::<String, ExecutionLedgerEntry>::new();
    let execution_outbox = BTreeMap::<String, ExecutionOutboxItem>::new();
    assert!(ledger.is_empty());
    assert!(execution_outbox.is_empty());

    let source = include_str!("../src/event.rs");
    for forbidden in [
        "std::fs",
        "std::time",
        "std::thread",
        "tokio",
        "rand::",
        "evaluate_gate",
        "ReviewChain",
        "ExecutionRequested",
        "dispatch_action",
    ] {
        assert!(
            !source.contains(forbidden),
            "event module contains {forbidden}"
        );
    }
}
