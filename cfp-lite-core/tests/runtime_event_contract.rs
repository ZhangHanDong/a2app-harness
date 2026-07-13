use cfp_lite_core::{
    BoundReviewDecisionV1, BoundReviewProposalV1, ClaimedActor, EffectiveDecision, ExecutionBook,
    ExecutionIntent, ExecutionOutcome, ExecutionState, ExecutionTransition, ExecutorKind,
    GateBindingV1, GateProfile, IngressState, IngressTerminalFact, PermissionLevel,
    PersistentReviewChain, PersistentReviewEvent, PersistentReviewOutcome, PolicyDecision,
    Principal, REVIEW_LIFETIME_MS, RUNTIME_EVENT_SCHEMA_VERSION, RUNTIME_PROJECTION_SCHEMA_VERSION,
    RUNTIME_REDUCER_VERSION, RawIngressItem, RetryClass, ReviewStatus, RuntimeEvent,
    RuntimeEventBodyV2, RuntimeEventErrorCode, RuntimeProjection, RuntimeProjectionSnapshotV2,
    Scope, canonical_json, plan_ingress,
};

fn canonical_hash(value: &serde_json::Value) -> String {
    blake3::hash(canonical_json(value).as_bytes())
        .to_hex()
        .to_string()
}

fn recompute_untrusted_snapshot_hash(snapshot: &mut RuntimeProjectionSnapshotV2) {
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

#[allow(clippy::too_many_arguments)]
fn gate_binding(
    source_event_id: &str,
    profile: GateProfile,
    permission: Option<PermissionLevel>,
    policy_decision: PolicyDecision,
    effective_decision: EffectiveDecision,
    enforced: bool,
    compatibility_override: bool,
    executor_kind: Option<ExecutorKind>,
    retry_class: Option<RetryClass>,
) -> GateBindingV1 {
    gate_binding_with_manifest(
        source_event_id,
        "a".repeat(64),
        profile,
        permission,
        policy_decision,
        effective_decision,
        enforced,
        compatibility_override,
        executor_kind,
        retry_class,
    )
}

#[allow(clippy::too_many_arguments)]
fn gate_binding_with_manifest(
    source_event_id: &str,
    manifest_hash: String,
    profile: GateProfile,
    permission: Option<PermissionLevel>,
    policy_decision: PolicyDecision,
    effective_decision: EffectiveDecision,
    enforced: bool,
    compatibility_override: bool,
    executor_kind: Option<ExecutorKind>,
    retry_class: Option<RetryClass>,
) -> GateBindingV1 {
    let (executor_kind, retry_class) = if effective_decision == EffectiveDecision::Park
        && executor_kind.is_none()
        && retry_class.is_none()
    {
        (
            Some(ExecutorKind::PiAgent),
            Some(RetryClass::AmbiguousExternalEffect),
        )
    } else {
        (executor_kind, retry_class)
    };
    let intent = ExecutionIntent::try_new(
        "agent.ask",
        serde_json::json!({
            "payload": "payload-secret",
            "prompt": "SYSTEM PROMPT SECRET",
            "splash_source": "RoundedView{SECRET}",
            "model_output": "MODEL OUTPUT SECRET",
            "debug_params": "DEBUG PARAMS SECRET",
            "secret": "sk-secret",
            "error_stack": "STACK TRACE SECRET",
        }),
    )
    .unwrap();
    GateBindingV1::try_new(
        source_event_id,
        intent,
        Principal {
            id: "transport:alice".into(),
        },
        Scope {
            app_id: "app:chat".into(),
        },
        manifest_hash,
        profile,
        permission,
        policy_decision,
        effective_decision,
        enforced,
        compatibility_override,
        executor_kind,
        retry_class,
    )
    .unwrap()
}

fn executable_binding(source_event_id: &str, retry_class: RetryClass) -> GateBindingV1 {
    gate_binding(
        source_event_id,
        GateProfile::Enforce,
        Some(PermissionLevel::AutoExecutable),
        PolicyDecision::AutoExecutable,
        EffectiveDecision::Dispatch,
        true,
        false,
        Some(ExecutorKind::RuntimeMutation),
        Some(retry_class),
    )
}

fn apply_execution(
    book: &ExecutionBook,
    transition: ExecutionTransition,
) -> (ExecutionBook, ExecutionOutcome) {
    book.apply(transition)
        .expect("execution fixture transition must be valid")
}

fn started_runtime_history(
    source_event_id: &str,
    retry_class: RetryClass,
) -> (Vec<RuntimeEvent>, ExecutionBook, String) {
    let binding = executable_binding(source_event_id, retry_class);
    let gate_event_id = format!("event:{source_event_id}:gate");
    let requested_event_id = format!("event:{source_event_id}:requested");
    let started_event_id = format!("event:{source_event_id}:started");
    let command = RuntimeEvent::command_received(1, &binding, None).unwrap();
    let gate = RuntimeEvent::capability_evaluated(
        2,
        gate_event_id.clone(),
        &binding,
        Some(source_event_id.into()),
    )
    .unwrap();
    let (requested_book, requested) = apply_execution(
        &ExecutionBook::new(),
        ExecutionTransition::Request {
            binding: binding.clone(),
        },
    );
    let requested_event = RuntimeEvent::execution_requested(
        3,
        requested_event_id.clone(),
        &requested_book,
        &requested,
        Some(gate_event_id),
    )
    .unwrap();
    let execution_id = requested_book.to_snapshot().ledger[0].execution_id.clone();
    let (started_book, started) = apply_execution(
        &requested_book,
        ExecutionTransition::DispatchStarted {
            execution_id: execution_id.clone(),
        },
    );
    let started_event = RuntimeEvent::execution_dispatch_started(
        4,
        started_event_id,
        &started_book,
        &started,
        Some(requested_event_id),
    )
    .unwrap();
    (
        vec![command, gate, requested_event, started_event],
        started_book,
        execution_id,
    )
}

fn assert_untrusted_terminal_rejected(
    projection: &RuntimeProjection,
    event: RuntimeEvent,
    expected_field: &str,
) {
    let before = serde_json::to_vec(projection).unwrap();
    let error = event.validate().unwrap_err();
    assert_eq!(error.code, RuntimeEventErrorCode::InvalidField);
    assert_eq!(error.field.as_deref(), Some(expected_field));
    let error = projection.apply(&[event]).unwrap_err();
    assert_eq!(error.code, RuntimeEventErrorCode::InvalidField);
    assert_eq!(error.field.as_deref(), Some(expected_field));
    assert_eq!(serde_json::to_vec(projection).unwrap(), before);
}

fn assert_untrusted_terminal_snapshot_rejected(
    history: &[RuntimeEvent],
    projection: &RuntimeProjection,
    mutate: impl FnOnce(&mut RuntimeProjectionSnapshotV2),
) {
    let before = serde_json::to_vec(projection).unwrap();
    let mut snapshot = projection.to_snapshot();
    mutate(&mut snapshot);
    recompute_untrusted_snapshot_hash(&mut snapshot);
    let error = RuntimeProjection::verify_snapshot(history, &snapshot).unwrap_err();
    assert_eq!(error.code, RuntimeEventErrorCode::InvalidProjection);
    assert_eq!(error.field.as_deref(), Some("projection.executions"));
    assert_eq!(serde_json::to_vec(projection).unwrap(), before);
}

#[test]
fn test_runtime_event_parked_gate_can_be_superseded_by_new_manifest() {
    let source_event_id = "source:regate";
    let parked_a = gate_binding_with_manifest(
        source_event_id,
        "a".repeat(64),
        GateProfile::Enforce,
        Some(PermissionLevel::RequiresConfirmation),
        PolicyDecision::Park,
        EffectiveDecision::Park,
        true,
        false,
        None,
        None,
    );
    let parked_b = gate_binding_with_manifest(
        source_event_id,
        "b".repeat(64),
        GateProfile::Enforce,
        Some(PermissionLevel::RequiresConfirmation),
        PolicyDecision::Park,
        EffectiveDecision::Park,
        true,
        false,
        None,
        None,
    );
    let executable = gate_binding_with_manifest(
        source_event_id,
        "c".repeat(64),
        GateProfile::Enforce,
        Some(PermissionLevel::AutoExecutable),
        PolicyDecision::AutoExecutable,
        EffectiveDecision::Dispatch,
        true,
        false,
        Some(ExecutorKind::RuntimeMutation),
        Some(RetryClass::ReplaySafe),
    );
    let (requested_book, requested) = apply_execution(
        &ExecutionBook::new(),
        ExecutionTransition::Request {
            binding: executable.clone(),
        },
    );
    let execution_id = requested_book.to_snapshot().ledger[0].execution_id.clone();
    let history = vec![
        RuntimeEvent::command_received(1, &parked_a, None).unwrap(),
        RuntimeEvent::capability_evaluated(
            2,
            "event:regate:park-a",
            &parked_a,
            Some(source_event_id.into()),
        )
        .unwrap(),
        RuntimeEvent::capability_evaluated(
            3,
            "event:regate:park-b",
            &parked_b,
            Some("event:regate:park-a".into()),
        )
        .unwrap(),
        RuntimeEvent::capability_evaluated(
            4,
            "event:regate:auto",
            &executable,
            Some("event:regate:park-b".into()),
        )
        .unwrap(),
        RuntimeEvent::execution_requested(
            5,
            "event:regate:requested",
            &requested_book,
            &requested,
            Some("event:regate:auto".into()),
        )
        .unwrap(),
    ];

    let projection = RuntimeProjection::rebuild(&history)
        .expect("a parked gate must accept a new-manifest executable evaluation");
    assert_eq!(
        projection.gates()[source_event_id].manifest_hash,
        "c".repeat(64)
    );
    assert_eq!(
        projection.gates()[source_event_id].effective_decision,
        EffectiveDecision::Dispatch
    );
    assert_eq!(projection.executions().len(), 1);
    assert_eq!(
        projection.executions()[&execution_id].state,
        ExecutionState::Requested
    );
    assert_eq!(projection.to_snapshot().execution_order, [execution_id]);
    assert_eq!(
        RuntimeProjection::verify_snapshot(&history, &projection.to_snapshot()).unwrap(),
        projection
    );

    let duplicate_request = RuntimeEvent::execution_requested(
        6,
        "event:regate:requested-again",
        &requested_book,
        &requested,
        Some("event:regate:requested".into()),
    )
    .unwrap();
    let before = serde_json::to_vec(&projection).unwrap();
    let error = projection.apply(&[duplicate_request]).unwrap_err();
    assert_eq!(error.code, RuntimeEventErrorCode::InvalidExecutionBinding);
    assert_eq!(error.field.as_deref(), Some("body.execution_id"));
    assert_eq!(serde_json::to_vec(&projection).unwrap(), before);
}

#[test]
fn test_runtime_event_gate_supersession_rejects_duplicates_and_non_park_gates() {
    let parked = gate_binding_with_manifest(
        "source:same-manifest",
        "a".repeat(64),
        GateProfile::Enforce,
        Some(PermissionLevel::RequiresConfirmation),
        PolicyDecision::Park,
        EffectiveDecision::Park,
        true,
        false,
        None,
        None,
    );
    let projection = RuntimeProjection::rebuild(&[
        RuntimeEvent::command_received(1, &parked, None).unwrap(),
        RuntimeEvent::capability_evaluated(
            2,
            "event:same-manifest:gate",
            &parked,
            Some("source:same-manifest".into()),
        )
        .unwrap(),
    ])
    .unwrap();
    let duplicate = RuntimeEvent::capability_evaluated(
        3,
        "event:same-manifest:duplicate",
        &parked,
        Some("event:same-manifest:gate".into()),
    )
    .unwrap();
    let before = serde_json::to_vec(&projection).unwrap();
    let error = projection.apply(&[duplicate]).unwrap_err();
    assert_eq!(error.code, RuntimeEventErrorCode::InvalidSourceBinding);
    assert_eq!(error.field.as_deref(), Some("body.source_event_id"));
    assert_eq!(serde_json::to_vec(&projection).unwrap(), before);

    let immutable_gate_pairs = [
        (
            gate_binding_with_manifest(
                "source:immutable-query",
                "a".repeat(64),
                GateProfile::Enforce,
                Some(PermissionLevel::ReadOnly),
                PolicyDecision::ReadOnly,
                EffectiveDecision::Query,
                true,
                false,
                Some(ExecutorKind::RuntimeQuery),
                Some(RetryClass::ReplaySafe),
            ),
            gate_binding_with_manifest(
                "source:immutable-query",
                "b".repeat(64),
                GateProfile::Enforce,
                Some(PermissionLevel::ReadOnly),
                PolicyDecision::ReadOnly,
                EffectiveDecision::Query,
                true,
                false,
                Some(ExecutorKind::RuntimeQuery),
                Some(RetryClass::ReplaySafe),
            ),
        ),
        (
            gate_binding_with_manifest(
                "source:immutable-dispatch",
                "a".repeat(64),
                GateProfile::Enforce,
                Some(PermissionLevel::AutoExecutable),
                PolicyDecision::AutoExecutable,
                EffectiveDecision::Dispatch,
                true,
                false,
                Some(ExecutorKind::RuntimeMutation),
                Some(RetryClass::ReplaySafe),
            ),
            gate_binding_with_manifest(
                "source:immutable-dispatch",
                "b".repeat(64),
                GateProfile::Enforce,
                Some(PermissionLevel::AutoExecutable),
                PolicyDecision::AutoExecutable,
                EffectiveDecision::Dispatch,
                true,
                false,
                Some(ExecutorKind::RuntimeMutation),
                Some(RetryClass::ReplaySafe),
            ),
        ),
        (
            gate_binding_with_manifest(
                "source:immutable-compatibility",
                "a".repeat(64),
                GateProfile::Shadow,
                Some(PermissionLevel::RequiresConfirmation),
                PolicyDecision::Park,
                EffectiveDecision::CompatibilityDispatch,
                false,
                true,
                Some(ExecutorKind::Control),
                Some(RetryClass::ReplaySafe),
            ),
            gate_binding_with_manifest(
                "source:immutable-compatibility",
                "b".repeat(64),
                GateProfile::Shadow,
                Some(PermissionLevel::RequiresConfirmation),
                PolicyDecision::Park,
                EffectiveDecision::CompatibilityDispatch,
                false,
                true,
                Some(ExecutorKind::Control),
                Some(RetryClass::ReplaySafe),
            ),
        ),
        (
            gate_binding_with_manifest(
                "source:immutable-refuse",
                "a".repeat(64),
                GateProfile::Enforce,
                Some(PermissionLevel::Forbidden),
                PolicyDecision::RefuseForbidden,
                EffectiveDecision::Refuse,
                true,
                false,
                None,
                None,
            ),
            gate_binding_with_manifest(
                "source:immutable-refuse",
                "b".repeat(64),
                GateProfile::Enforce,
                Some(PermissionLevel::Forbidden),
                PolicyDecision::RefuseForbidden,
                EffectiveDecision::Refuse,
                true,
                false,
                None,
                None,
            ),
        ),
    ];

    for (existing, replacement) in immutable_gate_pairs {
        let source_event_id = existing.source_event_id();
        let gate_event_id = format!("event:{source_event_id}:gate");
        let projection = RuntimeProjection::rebuild(&[
            RuntimeEvent::command_received(1, &existing, None).unwrap(),
            RuntimeEvent::capability_evaluated(
                2,
                gate_event_id.clone(),
                &existing,
                Some(source_event_id.into()),
            )
            .unwrap(),
        ])
        .unwrap();
        let candidate = RuntimeEvent::capability_evaluated(
            3,
            format!("event:{source_event_id}:replacement"),
            &replacement,
            Some(gate_event_id),
        )
        .unwrap();
        let before = serde_json::to_vec(&projection).unwrap();
        let error = projection.apply(&[candidate]).unwrap_err();
        assert_eq!(error.code, RuntimeEventErrorCode::InvalidSourceBinding);
        assert_eq!(error.field.as_deref(), Some("body.source_event_id"));
        assert_eq!(serde_json::to_vec(&projection).unwrap(), before);
    }
}

fn assert_shadow_gate_cannot_supersede_parked(replacement: GateBindingV1) {
    let source_event_id = replacement.source_event_id();
    let parked = gate_binding_with_manifest(
        source_event_id,
        "a".repeat(64),
        GateProfile::Enforce,
        Some(PermissionLevel::RequiresConfirmation),
        PolicyDecision::Park,
        EffectiveDecision::Park,
        true,
        false,
        None,
        None,
    );
    let projection = RuntimeProjection::rebuild(&[
        RuntimeEvent::command_received(1, &parked, None).unwrap(),
        RuntimeEvent::capability_evaluated(
            2,
            "event:shadow-supersession:park",
            &parked,
            Some(source_event_id.into()),
        )
        .unwrap(),
    ])
    .unwrap();
    let candidate = RuntimeEvent::capability_evaluated(
        3,
        "event:shadow-supersession:candidate",
        &replacement,
        Some("event:shadow-supersession:park".into()),
    )
    .unwrap();
    let before = serde_json::to_vec(&projection).unwrap();

    let error = projection.apply(&[candidate]).unwrap_err();

    assert_eq!(error.code, RuntimeEventErrorCode::InvalidSourceBinding);
    assert_eq!(error.field.as_deref(), Some("body.source_event_id"));
    assert_eq!(serde_json::to_vec(&projection).unwrap(), before);
}

#[test]
fn test_runtime_event_parked_gate_supersession_rejects_shadow_compatibility() {
    assert_shadow_gate_cannot_supersede_parked(gate_binding_with_manifest(
        "source:shadow-compatibility",
        "b".repeat(64),
        GateProfile::Shadow,
        Some(PermissionLevel::RequiresConfirmation),
        PolicyDecision::Park,
        EffectiveDecision::CompatibilityDispatch,
        false,
        true,
        Some(ExecutorKind::Control),
        Some(RetryClass::ReplaySafe),
    ));
}

#[test]
fn test_runtime_event_parked_gate_supersession_rejects_shadow_dispatch() {
    assert_shadow_gate_cannot_supersede_parked(gate_binding_with_manifest(
        "source:shadow-dispatch",
        "b".repeat(64),
        GateProfile::Shadow,
        Some(PermissionLevel::AutoExecutable),
        PolicyDecision::AutoExecutable,
        EffectiveDecision::Dispatch,
        false,
        false,
        Some(ExecutorKind::RuntimeMutation),
        Some(RetryClass::ReplaySafe),
    ));
}

#[test]
fn test_runtime_terminal_refs_reject_raw_untrusted_values_without_leaking() {
    const MODEL_OUTPUT: &str = "MODEL OUTPUT SECRET";
    const ERROR_DETAIL: &str = "sk-prod-secret\nstack";

    let (replay_history, replay_started, replay_id) =
        started_runtime_history("redaction-replay", RetryClass::ReplaySafe);
    let replay_projection = RuntimeProjection::rebuild(&replay_history).unwrap();

    let (observed_book, observed) = apply_execution(
        &replay_started,
        ExecutionTransition::ResultObserved {
            execution_id: replay_id.clone(),
            result_ref: Some(MODEL_OUTPUT.into()),
        },
    );
    let observed_event = RuntimeEvent::execution_result_observed(
        5,
        "event:redaction-replay:observed",
        &observed_book,
        &observed,
        Some("event:redaction-replay:started".into()),
    )
    .unwrap();
    let observed_projection = replay_projection.apply(&[observed_event.clone()]).unwrap();
    let mut observed_history = replay_history.clone();
    observed_history.push(observed_event.clone());
    let observed_json = serde_json::to_string(&observed_event).unwrap();
    let mut forged_observed: RuntimeEvent = serde_json::from_str(&observed_json).unwrap();
    let RuntimeEventBodyV2::ExecutionResultObserved(body) = &mut forged_observed.body else {
        panic!("fixture must be an observed result")
    };
    body.result_ref = Some(MODEL_OUTPUT.into());
    assert_untrusted_terminal_rejected(&replay_projection, forged_observed, "body.result_ref");
    assert_untrusted_terminal_snapshot_rejected(
        &observed_history,
        &observed_projection,
        |snapshot| {
            snapshot.executions.get_mut(&replay_id).unwrap().result_ref = Some(MODEL_OUTPUT.into());
        },
    );
    assert!(!observed_json.contains(MODEL_OUTPUT));

    let (failed_book, failed) = apply_execution(
        &replay_started,
        ExecutionTransition::Failed {
            execution_id: replay_id.clone(),
            code: ERROR_DETAIL.into(),
        },
    );
    let failed_event = RuntimeEvent::execution_failed(
        5,
        "event:redaction-replay:failed",
        &failed_book,
        &failed,
        Some("event:redaction-replay:started".into()),
    )
    .unwrap();
    let failed_projection = replay_projection.apply(&[failed_event.clone()]).unwrap();
    let mut failed_history = replay_history;
    failed_history.push(failed_event.clone());
    let failed_json = serde_json::to_string(&failed_event).unwrap();
    let mut forged_failed: RuntimeEvent = serde_json::from_str(&failed_json).unwrap();
    let RuntimeEventBodyV2::ExecutionFailed(body) = &mut forged_failed.body else {
        panic!("fixture must be a failed result")
    };
    body.code = Some(ERROR_DETAIL.into());
    assert_untrusted_terminal_rejected(&replay_projection, forged_failed, "body.code");
    assert_untrusted_terminal_snapshot_rejected(&failed_history, &failed_projection, |snapshot| {
        snapshot.executions.get_mut(&replay_id).unwrap().code = Some(ERROR_DETAIL.into());
    });
    assert!(!failed_json.contains(ERROR_DETAIL));

    let (ambiguous_history, ambiguous_started, ambiguous_id) =
        started_runtime_history("redaction-ambiguous", RetryClass::AmbiguousExternalEffect);
    let ambiguous_projection = RuntimeProjection::rebuild(&ambiguous_history).unwrap();
    let (reconcile_book, reconcile) = apply_execution(
        &ambiguous_started,
        ExecutionTransition::ReconcileRequired {
            execution_id: ambiguous_id.clone(),
            code: ERROR_DETAIL.into(),
        },
    );
    let reconcile_event = RuntimeEvent::execution_reconcile_required(
        5,
        "event:redaction-ambiguous:reconcile",
        &reconcile_book,
        &reconcile,
        Some("event:redaction-ambiguous:started".into()),
    )
    .unwrap();
    let reconcile_projection = ambiguous_projection
        .apply(&[reconcile_event.clone()])
        .unwrap();
    let mut reconcile_history = ambiguous_history;
    reconcile_history.push(reconcile_event.clone());
    let reconcile_json = serde_json::to_string(&reconcile_event).unwrap();
    let mut forged_reconcile: RuntimeEvent = serde_json::from_str(&reconcile_json).unwrap();
    let RuntimeEventBodyV2::ExecutionReconcileRequired(body) = &mut forged_reconcile.body else {
        panic!("fixture must require reconciliation")
    };
    body.code = Some(ERROR_DETAIL.into());
    assert_untrusted_terminal_rejected(&ambiguous_projection, forged_reconcile, "body.code");
    assert_untrusted_terminal_snapshot_rejected(
        &reconcile_history,
        &reconcile_projection,
        |snapshot| {
            snapshot.executions.get_mut(&ambiguous_id).unwrap().code = Some(ERROR_DETAIL.into());
        },
    );
    assert!(!reconcile_json.contains(ERROR_DETAIL));
}

#[test]
fn test_capability_execution_events_rebuild_projection_and_redact_payloads() {
    assert_eq!(RUNTIME_EVENT_SCHEMA_VERSION, 3);
    assert_eq!(RUNTIME_PROJECTION_SCHEMA_VERSION, 3);
    assert_eq!(RUNTIME_REDUCER_VERSION, 3);

    let mut history = Vec::new();
    let main = executable_binding("source:main", RetryClass::ReplaySafe);
    history.push(RuntimeEvent::command_received(1, &main, None).unwrap());
    history.push(
        RuntimeEvent::capability_evaluated(2, "event:main:gate", &main, Some("source:main".into()))
            .unwrap(),
    );
    let (requested_book, requested) = apply_execution(
        &ExecutionBook::new(),
        ExecutionTransition::Request {
            binding: main.clone(),
        },
    );
    history.push(
        RuntimeEvent::execution_requested(
            3,
            "event:main:requested",
            &requested_book,
            &requested,
            Some("event:main:gate".into()),
        )
        .unwrap(),
    );
    let execution_id = requested_book.to_snapshot().ledger[0].execution_id.clone();
    let (started_book, started) = apply_execution(
        &requested_book,
        ExecutionTransition::DispatchStarted {
            execution_id: execution_id.clone(),
        },
    );
    history.push(
        RuntimeEvent::execution_dispatch_started(
            4,
            "event:main:started",
            &started_book,
            &started,
            Some("event:main:requested".into()),
        )
        .unwrap(),
    );
    let (observed_book, observed) = apply_execution(
        &started_book,
        ExecutionTransition::ResultObserved {
            execution_id: execution_id.clone(),
            result_ref: Some("result:sha256:main".into()),
        },
    );
    history.push(
        RuntimeEvent::execution_result_observed(
            5,
            "event:main:observed",
            &observed_book,
            &observed,
            Some("event:main:started".into()),
        )
        .unwrap(),
    );

    let shadow = gate_binding(
        "source:shadow",
        GateProfile::Shadow,
        Some(PermissionLevel::RequiresConfirmation),
        PolicyDecision::Park,
        EffectiveDecision::CompatibilityDispatch,
        false,
        true,
        Some(ExecutorKind::Control),
        Some(RetryClass::ReplaySafe),
    );
    history.push(
        RuntimeEvent::command_received(6, &shadow, Some("event:main:observed".into())).unwrap(),
    );
    history.push(
        RuntimeEvent::capability_evaluated(
            7,
            "event:shadow:gate",
            &shadow,
            Some("source:shadow".into()),
        )
        .unwrap(),
    );

    let parked = gate_binding(
        "source:park",
        GateProfile::Enforce,
        Some(PermissionLevel::RequiresConfirmation),
        PolicyDecision::Park,
        EffectiveDecision::Park,
        true,
        false,
        None,
        None,
    );
    history.push(
        RuntimeEvent::command_received(8, &parked, Some("event:shadow:gate".into())).unwrap(),
    );
    history.push(
        RuntimeEvent::capability_evaluated(
            9,
            "event:park:gate",
            &parked,
            Some("source:park".into()),
        )
        .unwrap(),
    );

    let refused = gate_binding(
        "source:refuse",
        GateProfile::Enforce,
        Some(PermissionLevel::Forbidden),
        PolicyDecision::RefuseForbidden,
        EffectiveDecision::Refuse,
        true,
        false,
        None,
        None,
    );
    history.push(
        RuntimeEvent::command_received(10, &refused, Some("event:park:gate".into())).unwrap(),
    );
    history.push(
        RuntimeEvent::capability_evaluated(
            11,
            "event:refuse:gate",
            &refused,
            Some("source:refuse".into()),
        )
        .unwrap(),
    );

    let ambiguous = executable_binding("source:reconcile", RetryClass::AmbiguousExternalEffect);
    history.push(
        RuntimeEvent::command_received(12, &ambiguous, Some("event:refuse:gate".into())).unwrap(),
    );
    history.push(
        RuntimeEvent::capability_evaluated(
            13,
            "event:reconcile:gate",
            &ambiguous,
            Some("source:reconcile".into()),
        )
        .unwrap(),
    );
    let (ambiguous_requested_book, ambiguous_requested) = apply_execution(
        &ExecutionBook::new(),
        ExecutionTransition::Request {
            binding: ambiguous.clone(),
        },
    );
    history.push(
        RuntimeEvent::execution_requested(
            14,
            "event:reconcile:requested",
            &ambiguous_requested_book,
            &ambiguous_requested,
            Some("event:reconcile:gate".into()),
        )
        .unwrap(),
    );
    let ambiguous_execution_id = ambiguous_requested_book.to_snapshot().ledger[0]
        .execution_id
        .clone();
    let (ambiguous_started_book, ambiguous_started) = apply_execution(
        &ambiguous_requested_book,
        ExecutionTransition::DispatchStarted {
            execution_id: ambiguous_execution_id.clone(),
        },
    );
    history.push(
        RuntimeEvent::execution_dispatch_started(
            15,
            "event:reconcile:started",
            &ambiguous_started_book,
            &ambiguous_started,
            Some("event:reconcile:requested".into()),
        )
        .unwrap(),
    );
    let (reconciled_book, reconciled) = apply_execution(
        &ambiguous_started_book,
        ExecutionTransition::ReconcileRequired {
            execution_id: ambiguous_execution_id.clone(),
            code: "external-effect-uncertain".into(),
        },
    );
    history.push(
        RuntimeEvent::execution_reconcile_required(
            16,
            "event:reconcile:required",
            &reconciled_book,
            &reconciled,
            Some("event:reconcile:started".into()),
        )
        .unwrap(),
    );

    let projection = RuntimeProjection::rebuild(&history).expect("valid V3 history must rebuild");
    let replayed = RuntimeProjection::rebuild(&history).expect("replay must be deterministic");
    assert_eq!(projection, replayed);
    assert_eq!(projection.head_log_seq(), 16);
    assert_eq!(
        projection.source_event_ids(),
        &[
            "source:main",
            "source:shadow",
            "source:park",
            "source:refuse",
            "source:reconcile",
        ]
    );
    assert_eq!(projection.gates()["source:main"].action, "agent.ask");
    assert_eq!(
        projection.gates()["source:main"].permission,
        Some(PermissionLevel::AutoExecutable)
    );
    assert_eq!(
        projection.gates()["source:shadow"].effective_decision,
        EffectiveDecision::CompatibilityDispatch
    );
    assert!(projection.gates()["source:shadow"].compatibility_override);
    assert_eq!(
        projection.gates()["source:park"].effective_decision,
        EffectiveDecision::Park
    );
    assert_eq!(
        projection.gates()["source:park"].permission,
        Some(PermissionLevel::RequiresConfirmation)
    );
    assert_eq!(
        projection.gates()["source:refuse"].effective_decision,
        EffectiveDecision::Refuse
    );
    assert_eq!(
        projection.gates()["source:refuse"].permission,
        Some(PermissionLevel::Forbidden)
    );
    assert_eq!(
        projection.executions()[&execution_id].state,
        ExecutionState::ResultObserved
    );
    assert_eq!(
        projection.executions()[&execution_id].result_ref.as_deref(),
        observed_book.to_snapshot().ledger[0].result_ref.as_deref()
    );
    assert_eq!(
        projection.executions()[&ambiguous_execution_id].state,
        ExecutionState::ReconcileRequired
    );
    assert_eq!(
        projection.executions()[&ambiguous_execution_id]
            .code
            .as_deref(),
        reconciled_book.to_snapshot().ledger[0].code.as_deref()
    );
    assert_eq!(projection.projection_hash().len(), 64);

    let before = serde_json::to_vec(&projection).unwrap();
    let next_seq = projection.head_log_seq() + 1;
    let next = executable_binding("source:next", RetryClass::ReplaySafe);
    let valid_command =
        RuntimeEvent::command_received(next_seq, &next, Some("event:reconcile:required".into()))
            .unwrap();
    let mut corrupt_event_id = valid_command.clone();
    corrupt_event_id.event_id = "event:not-the-source".into();
    let mut corrupt_log_seq = valid_command.clone();
    corrupt_log_seq.log_seq += 1;
    let mut corrupt_parent = valid_command.clone();
    corrupt_parent.parent_event_id = Some("event:missing".into());
    let valid_capability = RuntimeEvent::capability_evaluated(
        next_seq,
        "event:next:gate",
        &next,
        Some("event:reconcile:required".into()),
    )
    .unwrap();
    let mut corrupt_source_id = valid_capability.clone();
    let RuntimeEventBodyV2::CapabilityEvaluated(body) = &mut corrupt_source_id.body else {
        panic!("fixture must be a capability event")
    };
    body.source_event_id = "source:missing".into();
    let mut corrupt_intent_hash = RuntimeEvent::capability_evaluated(
        next_seq,
        "event:corrupt:intent",
        &shadow,
        Some("event:reconcile:required".into()),
    )
    .unwrap();
    let RuntimeEventBodyV2::CapabilityEvaluated(body) = &mut corrupt_intent_hash.body else {
        panic!("fixture must be a capability event")
    };
    body.intent_hash = "0".repeat(64);

    let (next_requested_book, next_requested) = apply_execution(
        &ExecutionBook::new(),
        ExecutionTransition::Request {
            binding: next.clone(),
        },
    );
    let valid_requested = RuntimeEvent::execution_requested(
        next_seq,
        "event:next:requested",
        &next_requested_book,
        &next_requested,
        Some("event:reconcile:required".into()),
    )
    .unwrap();
    let mut corrupt_execution_id = valid_requested;
    let RuntimeEventBodyV2::ExecutionRequested(body) = &mut corrupt_execution_id.body else {
        panic!("fixture must be an execution request")
    };
    body.execution_id = format!("execution:{}", "0".repeat(64));

    let (shadow_requested_book, _) = apply_execution(
        &ExecutionBook::new(),
        ExecutionTransition::Request {
            binding: shadow.clone(),
        },
    );
    let shadow_execution_id = shadow_requested_book.to_snapshot().ledger[0]
        .execution_id
        .clone();
    let (shadow_started_book, _) = apply_execution(
        &shadow_requested_book,
        ExecutionTransition::DispatchStarted {
            execution_id: shadow_execution_id.clone(),
        },
    );
    let (shadow_observed_book, shadow_observed) = apply_execution(
        &shadow_started_book,
        ExecutionTransition::ResultObserved {
            execution_id: shadow_execution_id,
            result_ref: Some("result:sha256:next".into()),
        },
    );
    let invalid_state_order = RuntimeEvent::execution_result_observed(
        next_seq,
        "event:next:observed",
        &shadow_observed_book,
        &shadow_observed,
        Some("event:reconcile:required".into()),
    )
    .unwrap();

    for (candidate, expected_code, expected_field) in [
        (
            corrupt_event_id,
            RuntimeEventErrorCode::InvalidSourceBinding,
            "event_id",
        ),
        (
            corrupt_log_seq,
            RuntimeEventErrorCode::InvalidLogSequence,
            "log_seq",
        ),
        (
            corrupt_parent,
            RuntimeEventErrorCode::InvalidParent,
            "parent_event_id",
        ),
        (
            corrupt_source_id,
            RuntimeEventErrorCode::InvalidSourceBinding,
            "body.source_event_id",
        ),
        (
            corrupt_execution_id,
            RuntimeEventErrorCode::InvalidExecutionBinding,
            "body.execution_id",
        ),
        (
            corrupt_intent_hash,
            RuntimeEventErrorCode::InvalidSourceBinding,
            "body.intent_hash",
        ),
        (
            invalid_state_order,
            RuntimeEventErrorCode::InvalidStateTransition,
            "body.state",
        ),
    ] {
        let error = projection.apply(&[candidate]).unwrap_err();
        assert_eq!(error.code, expected_code);
        assert_eq!(error.field.as_deref(), Some(expected_field));
        assert_eq!(serde_json::to_vec(&projection).unwrap(), before);
    }

    let query = gate_binding(
        "source:query",
        GateProfile::Enforce,
        Some(PermissionLevel::ReadOnly),
        PolicyDecision::ReadOnly,
        EffectiveDecision::Query,
        true,
        false,
        Some(ExecutorKind::RuntimeQuery),
        Some(RetryClass::ReplaySafe),
    );
    let refused_unknown = gate_binding(
        "source:refuse-unknown",
        GateProfile::Enforce,
        None,
        PolicyDecision::RefuseUnknown,
        EffectiveDecision::Refuse,
        true,
        false,
        None,
        None,
    );
    for (index, binding, forged_permission) in [
        (0, &main, Some(PermissionLevel::ReadOnly)),
        (1, &query, Some(PermissionLevel::AutoExecutable)),
        (2, &parked, None),
        (3, &refused_unknown, Some(PermissionLevel::Forbidden)),
        (4, &refused, None),
    ] {
        let mut forged = RuntimeEvent::capability_evaluated(
            next_seq,
            format!("event:forged-permission:{index}"),
            binding,
            Some("event:reconcile:required".into()),
        )
        .unwrap();
        let RuntimeEventBodyV2::CapabilityEvaluated(body) = &mut forged.body else {
            panic!("fixture must be a capability event")
        };
        body.permission = forged_permission;
        let error = projection.apply(&[forged]).unwrap_err();
        assert_eq!(error.code, RuntimeEventErrorCode::InvalidField);
        assert_eq!(error.field.as_deref(), Some("body.permission"));
        assert_eq!(serde_json::to_vec(&projection).unwrap(), before);
    }

    let query_command =
        RuntimeEvent::command_received(next_seq, &query, Some("event:reconcile:required".into()))
            .unwrap();
    let query_gate = RuntimeEvent::capability_evaluated(
        next_seq + 1,
        "event:query:gate",
        &query,
        Some("source:query".into()),
    )
    .unwrap();
    let (query_book, query_outcome) = apply_execution(
        &ExecutionBook::new(),
        ExecutionTransition::Request { binding: query },
    );
    let mut forged_query_retry = RuntimeEvent::execution_requested(
        next_seq + 2,
        "event:query:requested",
        &query_book,
        &query_outcome,
        Some("event:query:gate".into()),
    )
    .unwrap();
    let RuntimeEventBodyV2::ExecutionRequested(body) = &mut forged_query_retry.body else {
        panic!("fixture must be an execution request")
    };
    body.retry_class = RetryClass::AmbiguousExternalEffect;
    let error = projection
        .apply(&[query_command, query_gate, forged_query_retry])
        .unwrap_err();
    assert_eq!(error.code, RuntimeEventErrorCode::InvalidExecutionBinding);
    assert_eq!(error.field.as_deref(), Some("body.retry_class"));
    assert_eq!(serde_json::to_vec(&projection).unwrap(), before);

    let serialized = serde_json::to_string(&history).unwrap();
    for secret in [
        "payload-secret",
        "SYSTEM PROMPT SECRET",
        "RoundedView{SECRET}",
        "MODEL OUTPUT SECRET",
        "DEBUG PARAMS SECRET",
        "sk-secret",
        "STACK TRACE SECRET",
    ] {
        assert!(
            !serialized.contains(secret),
            "authoritative event history leaked {secret}"
        );
    }
}

#[test]
fn test_runtime_event_reducer_rebuilds_projection_and_fails_closed() {
    assert_eq!(RUNTIME_REDUCER_VERSION, 3u32);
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

    let RuntimeEventBodyV2::InteractionProposed(proposed) = &event_1.body else {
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
            "schema_version": 3,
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
        "schema_version": 3,
        "reducer_version": 3,
        "head_log_seq": 0,
        "event_order": [],
        "source_event_ids": [],
        "execution_order": [],
        "review_order": [],
        "requests": {},
        "apps": {},
        "commands": {},
        "gates": {},
        "executions": {},
        "reviews": {},
    }));
    assert_eq!(
        serde_json::to_value(&empty).unwrap(),
        serde_json::json!({
            "schema_version": 3,
            "reducer_version": 3,
            "head_log_seq": 0,
            "event_order": [],
            "source_event_ids": [],
            "execution_order": [],
            "review_order": [],
            "requests": {},
            "apps": {},
            "commands": {},
            "gates": {},
            "executions": {},
            "reviews": {},
            "projection_hash": empty_hash,
        })
    );
    assert_eq!(
        serde_json::to_string(&empty).unwrap(),
        format!(
            "{{\"schema_version\":3,\"reducer_version\":3,\"head_log_seq\":0,\"event_order\":[],\"source_event_ids\":[],\"execution_order\":[],\"review_order\":[],\"requests\":{{}},\"apps\":{{}},\"commands\":{{}},\"gates\":{{}},\"executions\":{{}},\"reviews\":{{}},\"projection_hash\":\"{}\"}}",
            empty.projection_hash()
        )
    );

    let before = serde_json::to_vec(&rebuilt_a).unwrap();
    let mut invalid_batches = Vec::new();

    let mut legacy_event = event_1.clone();
    legacy_event.schema_version = 1;
    invalid_batches.push((
        vec![legacy_event],
        RuntimeEventErrorCode::UnsupportedSchemaVersion,
        "schema_version",
    ));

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
    let RuntimeEventBodyV2::InteractionProposed(body) = &mut malformed_hash.body else {
        panic!("fixture must be proposed")
    };
    body.payload_hash = "not-a-hash".into();
    invalid_batches.push((
        vec![malformed_hash],
        RuntimeEventErrorCode::InvalidField,
        "body.payload_hash",
    ));

    let mut valid_hex_wrong_intent = proposed_event(4, "event-intent", "request-intent", "app:a");
    let RuntimeEventBodyV2::InteractionProposed(body) = &mut valid_hex_wrong_intent.body else {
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
    let RuntimeEventBodyV2::InteractionProposed(body) = &mut invalid_second.body else {
        panic!("fixture must be proposed")
    };
    body.intent_hash = "f".repeat(64);
    let error = rebuilt_a.apply(&[valid_first, invalid_second]).unwrap_err();
    assert_eq!(error.code, RuntimeEventErrorCode::InvalidField);
    assert_eq!(error.field.as_deref(), Some("body.intent_hash"));
    assert_eq!(serde_json::to_vec(&rebuilt_a).unwrap(), before);

    let mut wrong_actor = proposed_event(4, "event-actor", "request-actor", "app:a");
    let RuntimeEventBodyV2::InteractionProposed(body) = &mut wrong_actor.body else {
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

    let mut cursor: RuntimeProjectionSnapshotV2 = rebuilt_a.to_snapshot();
    cursor.head_log_seq = 4;
    recompute_untrusted_snapshot_hash(&mut cursor);
    let error = RuntimeProjection::verify_snapshot(&history, &cursor).unwrap_err();
    assert_eq!(error.code, RuntimeEventErrorCode::CursorOutOfRange);
    assert_eq!(error.field.as_deref(), Some("projection.head_log_seq"));
    assert_eq!(serde_json::to_vec(&rebuilt_a).unwrap(), before);

    let mut legacy_snapshot = rebuilt_a.to_snapshot();
    legacy_snapshot.schema_version = 1;
    legacy_snapshot.reducer_version = 1;
    recompute_untrusted_snapshot_hash(&mut legacy_snapshot);
    let error = RuntimeProjection::verify_snapshot(&history, &legacy_snapshot).unwrap_err();
    assert_eq!(error.code, RuntimeEventErrorCode::UnsupportedSchemaVersion);
    assert_eq!(error.field.as_deref(), Some("projection.schema_version"));
    assert_eq!(serde_json::to_vec(&rebuilt_a).unwrap(), before);

    let legacy_snapshot_bytes = serde_json::json!({
        "schema_version": 1,
        "reducer_version": 1,
        "head_log_seq": 0,
        "event_order": [],
        "requests": {},
        "apps": {},
        "projection_hash": "0".repeat(64),
    });
    assert!(
        serde_json::from_value::<RuntimeProjectionSnapshotV2>(legacy_snapshot_bytes).is_err(),
        "an S4c snapshot without V2 maps must fail closed during decoding"
    );

    for mutate in [
        |snapshot: &mut RuntimeProjectionSnapshotV2| {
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
        |snapshot: &mut RuntimeProjectionSnapshotV2| {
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
fn test_review_runtime_events_rebuild_projection_and_redact_payloads() {
    let binding = gate_binding(
        "source:review-approved",
        GateProfile::Enforce,
        Some(PermissionLevel::RequiresConfirmation),
        PolicyDecision::Park,
        EffectiveDecision::Park,
        true,
        false,
        Some(ExecutorKind::PiAgent),
        Some(RetryClass::AmbiguousExternalEffect),
    );
    let reviewer = Principal {
        id: "transport:makepad-host-review".into(),
    };
    let proposal = BoundReviewProposalV1::try_new(
        binding.clone(),
        reviewer.clone(),
        1_000,
        1_000 + REVIEW_LIFETIME_MS,
    )
    .unwrap();
    let (pending, outcome) = PersistentReviewChain::new()
        .apply(PersistentReviewEvent::Propose { proposal })
        .unwrap();
    let PersistentReviewOutcome::Proposed { review_id, .. } = outcome else {
        panic!("expected proposal")
    };
    let defer_decision = BoundReviewDecisionV1::try_new(
        &review_id,
        binding.intent_hash(),
        binding.manifest_hash(),
        reviewer.clone(),
        binding.scope().clone(),
        1_001,
    )
    .unwrap();
    let (deferred, _) = pending
        .apply(PersistentReviewEvent::Defer {
            decision: defer_decision.clone(),
        })
        .unwrap();
    let approve_decision = BoundReviewDecisionV1::try_new(
        &review_id,
        binding.intent_hash(),
        binding.manifest_hash(),
        reviewer.clone(),
        binding.scope().clone(),
        1_002,
    )
    .unwrap();
    let (approved, approved_outcome) = deferred
        .apply(PersistentReviewEvent::Approve {
            decision: approve_decision.clone(),
        })
        .unwrap();
    let PersistentReviewOutcome::Approved {
        binding: approved_park,
        ..
    } = approved_outcome
    else {
        panic!("expected approval")
    };
    let reviewed_binding = approved_park.authorize_review(&review_id).unwrap();
    let (requested_book, requested) = ExecutionBook::new()
        .apply(ExecutionTransition::Request {
            binding: reviewed_binding,
        })
        .unwrap();
    let execution_id = requested_book.to_snapshot().ledger[0].execution_id.clone();

    let command = RuntimeEvent::command_received(1, &binding, None).unwrap();
    let gate = RuntimeEvent::capability_evaluated(
        2,
        "event:review-approved:gate",
        &binding,
        Some(command.event_id.clone()),
    )
    .unwrap();
    let proposed = RuntimeEvent::review_proposed(
        3,
        "event:review-approved:proposed",
        &pending.records()[0],
        Some(gate.event_id.clone()),
    )
    .unwrap();
    let deferred_event = RuntimeEvent::review_deferred(
        4,
        "event:review-approved:deferred",
        "response:defer",
        &deferred.records()[0],
        &defer_decision,
        Some(proposed.event_id.clone()),
    )
    .unwrap();
    let approved_event = RuntimeEvent::review_approved(
        5,
        "event:review-approved:approved",
        "response:approve",
        &approved.records()[0],
        &approve_decision,
        &execution_id,
        Some(deferred_event.event_id.clone()),
    )
    .unwrap();
    let requested_event = RuntimeEvent::execution_requested(
        6,
        "event:review-approved:requested",
        &requested_book,
        &requested,
        Some(approved_event.event_id.clone()),
    )
    .unwrap();
    let history = vec![
        command,
        gate,
        proposed,
        deferred_event,
        approved_event.clone(),
        requested_event,
    ];

    let projection = RuntimeProjection::rebuild(&history).unwrap();
    let replayed = RuntimeProjection::rebuild(&history).unwrap();
    assert_eq!(projection, replayed);
    assert_eq!(projection.review_order(), [review_id.clone()]);
    let projected = &projection.reviews()[&review_id];
    assert_eq!(projected.status, ReviewStatus::Approved);
    assert_eq!(
        projected.execution_id.as_deref(),
        Some(execution_id.as_str())
    );
    assert_eq!(projected.source_event_id, binding.source_event_id());
    assert_eq!(projected.intent_hash, binding.intent_hash());
    assert_eq!(projected.manifest_hash, binding.manifest_hash());
    assert_eq!(
        RuntimeProjection::verify_snapshot(&history, &projection.to_snapshot()).unwrap(),
        projection
    );

    let mut orphan_proposal = history[2].clone();
    orphan_proposal.log_seq = 1;
    orphan_proposal.parent_event_id = None;
    let error = RuntimeProjection::rebuild(&[orphan_proposal]).unwrap_err();
    assert_eq!(error.code, RuntimeEventErrorCode::InvalidSourceBinding);
    assert_eq!(error.field.as_deref(), Some("body.source_event_id"));

    let mut wrong_binding = history.clone();
    let RuntimeEventBodyV2::ReviewProposed(fact) = &mut wrong_binding[2].body else {
        panic!("fixture must contain a proposed review fact")
    };
    fact.manifest_hash = "f".repeat(64);
    let error = RuntimeProjection::rebuild(&wrong_binding).unwrap_err();
    assert_eq!(error.code, RuntimeEventErrorCode::InvalidSourceBinding);

    let mut duplicate_proposal = history[2].clone();
    duplicate_proposal.log_seq = 4;
    duplicate_proposal.event_id = "event:review-approved:proposed-again".into();
    duplicate_proposal.parent_event_id = Some(history[2].event_id.clone());
    let error = RuntimeProjection::rebuild(&[
        history[0].clone(),
        history[1].clone(),
        history[2].clone(),
        duplicate_proposal,
    ])
    .unwrap_err();
    assert_eq!(error.code, RuntimeEventErrorCode::InvalidSourceBinding);
    assert_eq!(error.field.as_deref(), Some("body.review_id"));

    let mut decision_before_proposal = approved_event.clone();
    decision_before_proposal.log_seq = 3;
    decision_before_proposal.parent_event_id = Some(history[1].event_id.clone());
    let error = RuntimeProjection::rebuild(&[
        history[0].clone(),
        history[1].clone(),
        decision_before_proposal,
    ])
    .unwrap_err();
    assert_eq!(error.code, RuntimeEventErrorCode::InvalidSourceBinding);
    assert_eq!(error.field.as_deref(), Some("body.review_id"));

    let error = RuntimeProjection::rebuild(&history[..5]).unwrap_err();
    assert_eq!(error.code, RuntimeEventErrorCode::InvalidExecutionBinding);
    assert_eq!(error.field.as_deref(), Some("review.execution_id"));

    let mut wrong_execution = history.clone();
    let RuntimeEventBodyV2::ReviewApproved(fact) = &mut wrong_execution[4].body else {
        panic!("fixture must contain an approved review fact")
    };
    fact.execution_id = Some(format!("execution:{}", "f".repeat(64)));
    let error = RuntimeProjection::rebuild(&wrong_execution).unwrap_err();
    assert_eq!(error.code, RuntimeEventErrorCode::InvalidExecutionBinding);

    let reject_binding = gate_binding_with_manifest(
        "source:review-rejected",
        "b".repeat(64),
        GateProfile::Enforce,
        Some(PermissionLevel::RequiresConfirmation),
        PolicyDecision::Park,
        EffectiveDecision::Park,
        true,
        false,
        Some(ExecutorKind::RuntimeMutation),
        Some(RetryClass::ReplaySafe),
    );
    let reject_proposal = BoundReviewProposalV1::try_new(
        reject_binding.clone(),
        reviewer.clone(),
        2_000,
        2_000 + REVIEW_LIFETIME_MS,
    )
    .unwrap();
    let (reject_pending, reject_proposed_outcome) = PersistentReviewChain::new()
        .apply(PersistentReviewEvent::Propose {
            proposal: reject_proposal,
        })
        .unwrap();
    let PersistentReviewOutcome::Proposed {
        review_id: reject_review_id,
        ..
    } = reject_proposed_outcome
    else {
        panic!("expected reject proposal")
    };
    let reject_decision = BoundReviewDecisionV1::try_new(
        &reject_review_id,
        reject_binding.intent_hash(),
        reject_binding.manifest_hash(),
        reviewer.clone(),
        reject_binding.scope().clone(),
        2_001,
    )
    .unwrap();
    let (rejected, _) = reject_pending
        .apply(PersistentReviewEvent::Reject {
            decision: reject_decision.clone(),
        })
        .unwrap();
    let reject_command = RuntimeEvent::command_received(1, &reject_binding, None).unwrap();
    let reject_gate = RuntimeEvent::capability_evaluated(
        2,
        "event:review-rejected:gate",
        &reject_binding,
        Some(reject_command.event_id.clone()),
    )
    .unwrap();
    let reject_proposed = RuntimeEvent::review_proposed(
        3,
        "event:review-rejected:proposed",
        &reject_pending.records()[0],
        Some(reject_gate.event_id.clone()),
    )
    .unwrap();
    let reject_event = RuntimeEvent::review_rejected(
        4,
        "event:review-rejected:rejected",
        "response:reject",
        &rejected.records()[0],
        &reject_decision,
        Some(reject_proposed.event_id.clone()),
    )
    .unwrap();
    let ignored = RuntimeEvent::review_decision_ignored(
        5,
        "event:review-rejected:ignored",
        "response:late-approve",
        &rejected.records()[0],
        &reject_decision,
        "terminal_conflict",
        Some(reject_event.event_id.clone()),
    )
    .unwrap();
    let rejected_history = vec![
        reject_command,
        reject_gate,
        reject_proposed,
        reject_event,
        ignored,
    ];
    let rejected_projection = RuntimeProjection::rebuild(&rejected_history).unwrap();
    assert_eq!(
        rejected_projection.reviews()[&reject_review_id].status,
        ReviewStatus::Rejected
    );
    assert_eq!(
        rejected_projection.reviews()[&reject_review_id].ignored_decision_count,
        1
    );

    let mut forged_link = rejected_history.clone();
    let RuntimeEventBodyV2::ReviewRejected(fact) = &mut forged_link[3].body else {
        panic!("fixture must contain a rejected review fact")
    };
    fact.execution_id = Some(execution_id.clone());
    let error = RuntimeProjection::rebuild(&forged_link).unwrap_err();
    assert_eq!(error.code, RuntimeEventErrorCode::InvalidExecutionBinding);
    assert_eq!(error.field.as_deref(), Some("body.execution_id"));

    for (system_status, observed_at_ms) in [
        (ReviewStatus::Withdrawn, 3_001),
        (ReviewStatus::Expired, 3_000 + REVIEW_LIFETIME_MS),
    ] {
        let system_binding = gate_binding_with_manifest(
            &format!("source:review-{system_status:?}"),
            "c".repeat(64),
            GateProfile::Enforce,
            Some(PermissionLevel::RequiresConfirmation),
            PolicyDecision::Park,
            EffectiveDecision::Park,
            true,
            false,
            Some(ExecutorKind::Control),
            Some(RetryClass::ReplaySafe),
        );
        let proposal = BoundReviewProposalV1::try_new(
            system_binding.clone(),
            reviewer.clone(),
            3_000,
            3_000 + REVIEW_LIFETIME_MS,
        )
        .unwrap();
        let (pending, proposed_outcome) = PersistentReviewChain::new()
            .apply(PersistentReviewEvent::Propose { proposal })
            .unwrap();
        let PersistentReviewOutcome::Proposed { review_id, .. } = proposed_outcome else {
            panic!("expected system proposal")
        };
        let system_event = match system_status {
            ReviewStatus::Withdrawn => PersistentReviewEvent::Withdraw {
                review_id: review_id.clone(),
                intent_hash: system_binding.intent_hash().into(),
                manifest_hash: system_binding.manifest_hash().into(),
                observed_at_ms,
            },
            ReviewStatus::Expired => PersistentReviewEvent::Expire {
                review_id: review_id.clone(),
                intent_hash: system_binding.intent_hash().into(),
                manifest_hash: system_binding.manifest_hash().into(),
                observed_at_ms,
            },
            _ => panic!("fixture status must be system terminal"),
        };
        let (terminal, _) = pending.apply(system_event).unwrap();
        let command = RuntimeEvent::command_received(1, &system_binding, None).unwrap();
        let gate = RuntimeEvent::capability_evaluated(
            2,
            format!("event:{review_id}:gate"),
            &system_binding,
            Some(command.event_id.clone()),
        )
        .unwrap();
        let proposed = RuntimeEvent::review_proposed(
            3,
            format!("event:{review_id}:proposed"),
            &pending.records()[0],
            Some(gate.event_id.clone()),
        )
        .unwrap();
        let terminal_event = match system_status {
            ReviewStatus::Withdrawn => RuntimeEvent::review_withdrawn(
                4,
                format!("event:{review_id}:withdrawn"),
                &terminal.records()[0],
                observed_at_ms,
                Some(proposed.event_id.clone()),
            ),
            ReviewStatus::Expired => RuntimeEvent::review_expired(
                4,
                format!("event:{review_id}:expired"),
                &terminal.records()[0],
                observed_at_ms,
                Some(proposed.event_id.clone()),
            ),
            _ => panic!("fixture status must be system terminal"),
        }
        .unwrap();
        let system_projection =
            RuntimeProjection::rebuild(&[command, gate, proposed, terminal_event]).unwrap();
        assert_eq!(
            system_projection.reviews()[&review_id].status,
            system_status
        );
        assert!(
            system_projection.reviews()[&review_id]
                .execution_id
                .is_none()
        );
    }

    let serialized = serde_json::to_string(&[
        serde_json::to_value(&history).unwrap(),
        serde_json::to_value(&rejected_history).unwrap(),
    ])
    .unwrap();
    for secret in [
        "payload-secret",
        "SYSTEM PROMPT SECRET",
        "RoundedView{SECRET}",
        "DEBUG PARAMS SECRET",
        "MODEL OUTPUT SECRET",
        "sk-secret",
    ] {
        assert!(!serialized.contains(secret), "review event leaked {secret}");
    }
}
