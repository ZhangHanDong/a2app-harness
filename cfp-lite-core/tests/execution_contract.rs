use cfp_lite_core::{
    EXECUTION_SCHEMA_VERSION, EffectiveDecision, ExecutionBook, ExecutionBookSnapshotV1,
    ExecutionIntent, ExecutionIntentSnapshotV1, ExecutionOutcome, ExecutionState,
    ExecutionTransition, ExecutorKind, GateBindingSnapshotV1, GateBindingV1, GateProfile,
    PermissionLevel, PolicyDecision, Principal, RetryClass, Scope, canonical_json,
    stable_execution_id, validate_execution_state_transition,
};

fn intent() -> ExecutionIntent {
    ExecutionIntent::try_new("agent.ask", serde_json::json!({"message": "hello"})).unwrap()
}

fn binding(source_event_id: &str, retry_class: RetryClass) -> GateBindingV1 {
    GateBindingV1::try_new(
        source_event_id,
        intent(),
        Principal {
            id: "transport:alice".into(),
        },
        Scope {
            app_id: "app:chat".into(),
        },
        "a".repeat(64),
        GateProfile::Enforce,
        Some(PermissionLevel::AutoExecutable),
        PolicyDecision::AutoExecutable,
        EffectiveDecision::Dispatch,
        true,
        false,
        Some(ExecutorKind::RuntimeMutation),
        Some(retry_class),
    )
    .unwrap()
}

fn canonical_bytes(book: &ExecutionBook) -> Vec<u8> {
    canonical_json(&serde_json::to_value(book.to_snapshot()).unwrap()).into_bytes()
}

fn assert_failed_without_change(
    book: &ExecutionBook,
    transition: ExecutionTransition,
    expected_field: &str,
) {
    let before = canonical_bytes(book);
    let error = book.apply(transition).unwrap_err();
    assert_eq!(error.field(), Some(expected_field));
    assert_eq!(canonical_bytes(book), before);
}

fn started_execution(source_event_id: &str, retry_class: RetryClass) -> (ExecutionBook, String) {
    let binding = binding(source_event_id, retry_class);
    let execution_id = stable_execution_id(source_event_id, binding.intent_hash()).unwrap();
    let (requested, _) = ExecutionBook::new()
        .apply(ExecutionTransition::Request { binding })
        .unwrap();
    let (started, _) = requested
        .apply(ExecutionTransition::DispatchStarted {
            execution_id: execution_id.clone(),
        })
        .unwrap();
    (started, execution_id)
}

fn assert_domain_ref(value: &str, prefix: &str) {
    assert_eq!(value.len(), prefix.len() + 64);
    assert!(value.starts_with(prefix));
    assert!(
        value[prefix.len()..]
            .bytes()
            .all(|byte| byte.is_ascii_digit() || matches!(byte, b'a'..=b'f'))
    );
}

fn expected_domain_ref(domain: &str, prefix: &str, raw: &str) -> String {
    let preimage = serde_json::json!({
        "domain": domain,
        "value": raw,
    });
    format!(
        "{prefix}{}",
        blake3::hash(canonical_json(&preimage).as_bytes()).to_hex()
    )
}

#[test]
fn test_execution_terminal_values_are_domain_separated_redacted_refs() {
    const MODEL_OUTPUT: &str = "MODEL OUTPUT SECRET";
    const ERROR_DETAIL: &str = "sk-prod-secret\nstack";

    let (result_started, result_id) = started_execution("redaction-result", RetryClass::ReplaySafe);
    let (result_book, result_outcome) = result_started
        .apply(ExecutionTransition::ResultObserved {
            execution_id: result_id,
            result_ref: Some(MODEL_OUTPUT.into()),
        })
        .unwrap();
    let ExecutionOutcome::ResultObserved {
        result_ref: Some(result_ref),
        ..
    } = result_outcome
    else {
        panic!("fixture must produce an observed result")
    };
    assert_domain_ref(&result_ref, "result:");
    assert_eq!(
        result_ref,
        expected_domain_ref("cfp-lite/redacted-result-ref/v1", "result:", MODEL_OUTPUT,)
    );
    assert_eq!(
        result_book.to_snapshot().ledger[0].result_ref.as_deref(),
        Some(result_ref.as_str())
    );

    let (repeat_started, repeat_id) =
        started_execution("redaction-result-repeat", RetryClass::ReplaySafe);
    let (_, repeat_outcome) = repeat_started
        .apply(ExecutionTransition::ResultObserved {
            execution_id: repeat_id,
            result_ref: Some(MODEL_OUTPUT.into()),
        })
        .unwrap();
    let ExecutionOutcome::ResultObserved {
        result_ref: Some(repeat_ref),
        ..
    } = repeat_outcome
    else {
        panic!("fixture must produce a repeated observed result")
    };
    assert_eq!(repeat_ref, result_ref, "result redaction must be stable");

    let (error_as_result_started, error_as_result_id) =
        started_execution("redaction-error-as-result", RetryClass::ReplaySafe);
    let (_, error_as_result_outcome) = error_as_result_started
        .apply(ExecutionTransition::ResultObserved {
            execution_id: error_as_result_id,
            result_ref: Some(ERROR_DETAIL.into()),
        })
        .unwrap();
    let ExecutionOutcome::ResultObserved {
        result_ref: Some(error_as_result_ref),
        ..
    } = error_as_result_outcome
    else {
        panic!("fixture must produce a result-domain reference")
    };

    let (failed_started, failed_id) = started_execution("redaction-failed", RetryClass::ReplaySafe);
    let (failed_book, failed_outcome) = failed_started
        .apply(ExecutionTransition::Failed {
            execution_id: failed_id,
            code: ERROR_DETAIL.into(),
        })
        .unwrap();
    let ExecutionOutcome::Failed {
        code: failed_ref, ..
    } = failed_outcome
    else {
        panic!("fixture must produce a failed outcome")
    };
    assert_domain_ref(&failed_ref, "error:");
    assert_eq!(
        failed_ref,
        expected_domain_ref("cfp-lite/redacted-error-ref/v1", "error:", ERROR_DETAIL,)
    );
    assert_ne!(
        failed_ref, error_as_result_ref,
        "result and error domains must not collide for the same raw value"
    );
    assert_eq!(
        failed_book.to_snapshot().ledger[0].code.as_deref(),
        Some(failed_ref.as_str())
    );

    let (reconcile_started, reconcile_id) =
        started_execution("redaction-reconcile", RetryClass::AmbiguousExternalEffect);
    let (reconcile_book, reconcile_outcome) = reconcile_started
        .apply(ExecutionTransition::ReconcileRequired {
            execution_id: reconcile_id,
            code: ERROR_DETAIL.into(),
        })
        .unwrap();
    let ExecutionOutcome::ReconcileRequired {
        code: reconcile_ref,
        ..
    } = reconcile_outcome
    else {
        panic!("fixture must require reconciliation")
    };
    assert_eq!(
        reconcile_ref, failed_ref,
        "failure and reconciliation share the redacted error domain"
    );
    assert_eq!(
        reconcile_book.to_snapshot().ledger[0].code.as_deref(),
        Some(reconcile_ref.as_str())
    );

    let (none_started, none_id) = started_execution("redaction-none", RetryClass::ReplaySafe);
    let (none_book, none_outcome) = none_started
        .apply(ExecutionTransition::ResultObserved {
            execution_id: none_id,
            result_ref: None,
        })
        .unwrap();
    assert!(matches!(
        none_outcome,
        ExecutionOutcome::ResultObserved {
            result_ref: None,
            ..
        }
    ));
    assert!(none_book.to_snapshot().ledger[0].result_ref.is_none());

    let persisted = serde_json::to_string(&[
        result_book.to_snapshot(),
        failed_book.to_snapshot(),
        reconcile_book.to_snapshot(),
        none_book.to_snapshot(),
    ])
    .unwrap();
    assert!(!persisted.contains(MODEL_OUTPUT));
    assert!(!persisted.contains(ERROR_DETAIL));

    for invalid_ref in [
        MODEL_OUTPUT.to_owned(),
        format!("result:{}", "a".repeat(63)),
        format!("result:{}", "A".repeat(64)),
    ] {
        let mut snapshot = result_book.to_snapshot();
        snapshot.ledger[0].result_ref = Some(invalid_ref.clone());
        let error = ExecutionBook::try_from_snapshot(snapshot).unwrap_err();
        assert_eq!(error.field(), Some("result_ref"));
        assert!(!error.detail().unwrap_or_default().contains(&invalid_ref));
    }
    for invalid_ref in [
        ERROR_DETAIL.to_owned(),
        format!("error:{}", "a".repeat(63)),
        format!("error:{}", "A".repeat(64)),
    ] {
        let mut snapshot = failed_book.to_snapshot();
        snapshot.ledger[0].code = Some(invalid_ref.clone());
        let error = ExecutionBook::try_from_snapshot(snapshot).unwrap_err();
        assert_eq!(error.field(), Some("code"));
        assert!(!error.detail().unwrap_or_default().contains(&invalid_ref));
    }
}

#[test]
fn test_execution_state_transition_validator_is_the_shared_rule() {
    let states = [
        ExecutionState::Requested,
        ExecutionState::DispatchStarted,
        ExecutionState::ResultObserved,
        ExecutionState::Failed,
        ExecutionState::ReconcileRequired,
    ];
    for current in states {
        for next in states {
            for retry_class in [RetryClass::ReplaySafe, RetryClass::AmbiguousExternalEffect] {
                let expected = matches!(
                    (current, next),
                    (ExecutionState::Requested, ExecutionState::DispatchStarted)
                        | (
                            ExecutionState::DispatchStarted,
                            ExecutionState::ResultObserved | ExecutionState::Failed
                        )
                ) || (current == ExecutionState::DispatchStarted
                    && next == ExecutionState::ReconcileRequired
                    && retry_class == RetryClass::AmbiguousExternalEffect);
                let result = validate_execution_state_transition(current, next, retry_class);
                assert_eq!(
                    result.is_ok(),
                    expected,
                    "unexpected transition verdict for {current:?} -> {next:?} ({retry_class:?})"
                );
                if !expected {
                    let error = result.unwrap_err();
                    let expected_field = if current == ExecutionState::DispatchStarted
                        && next == ExecutionState::ReconcileRequired
                    {
                        "retry_class"
                    } else {
                        "state"
                    };
                    assert_eq!(error.field(), Some(expected_field));
                }
            }
        }
    }
}

#[test]
fn test_execution_binding_snapshot_and_stable_identity() {
    let intent = intent();
    let intent_snapshot = intent.to_snapshot();
    assert_eq!(intent_snapshot.schema_version, EXECUTION_SCHEMA_VERSION);
    assert_eq!(
        ExecutionIntent::try_from_snapshot(intent_snapshot.clone()).unwrap(),
        intent
    );

    let source_id = "source-1";
    let expected_execution_id =
        "execution:8811384acaddeb1750cb3133c2b4f31342a425bab9cb955e3c0ff8f1642e6e96";
    let id = stable_execution_id(source_id, intent.intent_hash()).unwrap();
    assert_eq!(id, expected_execution_id);
    assert_eq!(
        id,
        stable_execution_id(source_id, intent.intent_hash()).unwrap()
    );
    assert_ne!(
        id,
        stable_execution_id("source-2", intent.intent_hash()).unwrap()
    );
    for (source_event_id, intent_hash, expected_field) in [
        ("", intent.intent_hash(), "source_event_id"),
        (&"x".repeat(129), intent.intent_hash(), "source_event_id"),
        (source_id, "not-a-hash", "intent_hash"),
        (source_id, &"A".repeat(64), "intent_hash"),
    ] {
        let error = stable_execution_id(source_event_id, intent_hash).unwrap_err();
        assert_eq!(error.field(), Some(expected_field));
    }

    let binding = binding(source_id, RetryClass::ReplaySafe);
    let snapshot = binding.to_snapshot();
    assert_eq!(snapshot.schema_version, EXECUTION_SCHEMA_VERSION);
    assert_eq!(snapshot.intent, intent_snapshot);
    assert_eq!(
        GateBindingV1::try_from_snapshot(snapshot.clone())
            .unwrap()
            .to_snapshot(),
        snapshot
    );

    let valid_gate_matrix = [
        (
            GateProfile::Enforce,
            Some(PermissionLevel::ReadOnly),
            PolicyDecision::ReadOnly,
            EffectiveDecision::Query,
            true,
            false,
            Some(ExecutorKind::RuntimeQuery),
            Some(RetryClass::ReplaySafe),
        ),
        (
            GateProfile::Enforce,
            Some(PermissionLevel::AutoExecutable),
            PolicyDecision::AutoExecutable,
            EffectiveDecision::Dispatch,
            true,
            false,
            Some(ExecutorKind::RuntimeMutation),
            Some(RetryClass::ReplaySafe),
        ),
        (
            GateProfile::Enforce,
            Some(PermissionLevel::RequiresConfirmation),
            PolicyDecision::Park,
            EffectiveDecision::Park,
            true,
            false,
            Some(ExecutorKind::PiAgent),
            Some(RetryClass::AmbiguousExternalEffect),
        ),
        (
            GateProfile::Enforce,
            None,
            PolicyDecision::RefuseUnknown,
            EffectiveDecision::Refuse,
            true,
            false,
            None,
            None,
        ),
        (
            GateProfile::Enforce,
            Some(PermissionLevel::Forbidden),
            PolicyDecision::RefuseForbidden,
            EffectiveDecision::Refuse,
            true,
            false,
            None,
            None,
        ),
    ];
    for (
        profile,
        permission,
        policy_decision,
        effective_decision,
        enforced,
        compatibility_override,
        executor_kind,
        retry_class,
    ) in valid_gate_matrix
    {
        let mut candidate = snapshot.clone();
        candidate.profile = profile;
        candidate.permission = permission;
        candidate.policy_decision = policy_decision;
        candidate.effective_decision = effective_decision;
        candidate.enforced = enforced;
        candidate.compatibility_override = compatibility_override;
        candidate.executor_kind = executor_kind;
        candidate.retry_class = retry_class;
        GateBindingV1::try_from_snapshot(candidate).unwrap();
    }
    for profile in [GateProfile::Observe, GateProfile::Shadow] {
        for (permission, policy_decision, effective_decision, executor_kind, retry_class) in [
            (
                Some(PermissionLevel::ReadOnly),
                PolicyDecision::ReadOnly,
                EffectiveDecision::Query,
                Some(ExecutorKind::RuntimeQuery),
                Some(RetryClass::ReplaySafe),
            ),
            (
                Some(PermissionLevel::AutoExecutable),
                PolicyDecision::AutoExecutable,
                EffectiveDecision::Dispatch,
                Some(ExecutorKind::PiAgent),
                Some(RetryClass::AmbiguousExternalEffect),
            ),
            (
                Some(PermissionLevel::RequiresConfirmation),
                PolicyDecision::Park,
                EffectiveDecision::CompatibilityDispatch,
                Some(ExecutorKind::Control),
                Some(RetryClass::ReplaySafe),
            ),
            (
                None,
                PolicyDecision::RefuseUnknown,
                EffectiveDecision::CompatibilityDispatch,
                Some(ExecutorKind::InteractiveDebug),
                Some(RetryClass::ReplaySafe),
            ),
            (
                Some(PermissionLevel::Forbidden),
                PolicyDecision::RefuseForbidden,
                EffectiveDecision::CompatibilityDispatch,
                Some(ExecutorKind::RuntimeMutation),
                Some(RetryClass::AmbiguousExternalEffect),
            ),
        ] {
            let mut candidate = snapshot.clone();
            candidate.profile = profile;
            candidate.permission = permission;
            candidate.policy_decision = policy_decision;
            candidate.effective_decision = effective_decision;
            candidate.enforced = false;
            candidate.compatibility_override =
                effective_decision == EffectiveDecision::CompatibilityDispatch;
            candidate.executor_kind = executor_kind;
            candidate.retry_class = retry_class;
            GateBindingV1::try_from_snapshot(candidate).unwrap();
        }
    }

    type IntentCorruption = Box<dyn Fn(&mut ExecutionIntentSnapshotV1)>;
    let intent_corruptions: Vec<(IntentCorruption, &str)> = vec![
        (
            Box::new(|value| value.schema_version += 1),
            "schema_version",
        ),
        (Box::new(|value| value.action.clear()), "action"),
        (Box::new(|value| value.action = "x".repeat(129)), "action"),
        (
            Box::new(|value| value.payload = serde_json::json!({"message": "tampered"})),
            "payload_hash",
        ),
        (
            Box::new(|value| value.payload_hash = "A".repeat(64)),
            "payload_hash",
        ),
        (
            Box::new(|value| value.intent_hash = "0".repeat(64)),
            "intent_hash",
        ),
    ];
    for (corrupt, expected_field) in intent_corruptions {
        let mut forged = intent_snapshot.clone();
        corrupt(&mut forged);
        let error = ExecutionIntent::try_from_snapshot(forged).unwrap_err();
        assert_eq!(error.field.as_deref(), Some(expected_field));
    }

    type BindingCorruption = Box<dyn Fn(&mut GateBindingSnapshotV1)>;
    let binding_corruptions: Vec<(BindingCorruption, &str)> = vec![
        (
            Box::new(|value| value.schema_version += 1),
            "schema_version",
        ),
        (
            Box::new(|value| value.source_event_id.clear()),
            "source_event_id",
        ),
        (
            Box::new(|value| value.source_event_id = "x".repeat(129)),
            "source_event_id",
        ),
        (Box::new(|value| value.principal_id.clear()), "principal_id"),
        (
            Box::new(|value| value.principal_id = "x".repeat(129)),
            "principal_id",
        ),
        (Box::new(|value| value.scope_app_id.clear()), "scope_app_id"),
        (
            Box::new(|value| value.scope_app_id = "x".repeat(129)),
            "scope_app_id",
        ),
        (
            Box::new(|value| value.manifest_hash = "A".repeat(64)),
            "manifest_hash",
        ),
        (
            Box::new(|value| value.permission = Some(PermissionLevel::ReadOnly)),
            "permission",
        ),
        (Box::new(|value| value.enforced = false), "enforced"),
        (
            Box::new(|value| value.compatibility_override = true),
            "compatibility_override",
        ),
        (
            Box::new(|value| value.effective_decision = EffectiveDecision::Park),
            "effective_decision",
        ),
        (
            Box::new(|value| value.executor_kind = None),
            "executor_kind",
        ),
        (Box::new(|value| value.retry_class = None), "retry_class"),
    ];
    for (corrupt, expected_field) in binding_corruptions {
        let mut forged = snapshot.clone();
        corrupt(&mut forged);
        let error = GateBindingV1::try_from_snapshot(forged).unwrap_err();
        assert_eq!(error.field(), Some(expected_field));
    }

    let decoded: GateBindingSnapshotV1 =
        serde_json::from_slice(&serde_json::to_vec(&snapshot).unwrap()).unwrap();
    assert_eq!(
        GateBindingV1::try_from_snapshot(decoded)
            .unwrap()
            .to_snapshot(),
        snapshot
    );
}

#[test]
fn test_execution_reducer_is_transactional_and_fail_closed() {
    let empty = ExecutionBook::new();
    let unknown_execution_id =
        stable_execution_id("never-requested", intent().intent_hash()).unwrap();
    for transition in [
        ExecutionTransition::DispatchStarted {
            execution_id: unknown_execution_id.clone(),
        },
        ExecutionTransition::ResultObserved {
            execution_id: unknown_execution_id.clone(),
            result_ref: None,
        },
        ExecutionTransition::Failed {
            execution_id: unknown_execution_id.clone(),
            code: "unknown".into(),
        },
        ExecutionTransition::ReconcileRequired {
            execution_id: unknown_execution_id,
            code: "unknown".into(),
        },
    ] {
        assert_failed_without_change(&empty, transition, "execution_id");
    }
    let parked = GateBindingV1::try_new(
        "parked-source",
        intent(),
        Principal {
            id: "transport:alice".into(),
        },
        Scope {
            app_id: "app:chat".into(),
        },
        "a".repeat(64),
        GateProfile::Enforce,
        Some(PermissionLevel::RequiresConfirmation),
        PolicyDecision::Park,
        EffectiveDecision::Park,
        true,
        false,
        Some(ExecutorKind::PiAgent),
        Some(RetryClass::AmbiguousExternalEffect),
    )
    .unwrap();
    assert_failed_without_change(
        &empty,
        ExecutionTransition::Request { binding: parked },
        "effective_decision",
    );

    let replay_binding = binding("source-1", RetryClass::ReplaySafe);
    let replay_id = stable_execution_id("source-1", replay_binding.intent_hash()).unwrap();
    let (requested, _) = empty
        .apply(ExecutionTransition::Request {
            binding: replay_binding.clone(),
        })
        .unwrap();
    assert_eq!(
        requested.to_snapshot().ledger[0].state,
        ExecutionState::Requested
    );
    assert_eq!(requested.to_snapshot().outbox.len(), 1);
    assert_failed_without_change(
        &requested,
        ExecutionTransition::Request {
            binding: replay_binding,
        },
        "execution_id",
    );
    assert_failed_without_change(
        &requested,
        ExecutionTransition::ResultObserved {
            execution_id: replay_id.clone(),
            result_ref: None,
        },
        "state",
    );
    assert_failed_without_change(
        &requested,
        ExecutionTransition::ReconcileRequired {
            execution_id: replay_id.clone(),
            code: "uncertain".into(),
        },
        "state",
    );
    assert_failed_without_change(
        &requested,
        ExecutionTransition::Failed {
            execution_id: replay_id.clone(),
            code: "not-dispatched".into(),
        },
        "state",
    );

    let (dispatch_started, _) = requested
        .apply(ExecutionTransition::DispatchStarted {
            execution_id: replay_id.clone(),
        })
        .unwrap();
    assert_eq!(
        dispatch_started.to_snapshot().ledger[0].state,
        ExecutionState::DispatchStarted
    );
    assert_eq!(dispatch_started.to_snapshot().outbox.len(), 1);
    assert_eq!(
        dispatch_started.to_snapshot().outbox[0].execution_id,
        replay_id
    );
    assert_failed_without_change(
        &dispatch_started,
        ExecutionTransition::DispatchStarted {
            execution_id: replay_id.clone(),
        },
        "state",
    );
    assert_failed_without_change(
        &dispatch_started,
        ExecutionTransition::ResultObserved {
            execution_id: replay_id.clone(),
            result_ref: Some("x".repeat(129)),
        },
        "result_ref",
    );
    assert_failed_without_change(
        &dispatch_started,
        ExecutionTransition::Failed {
            execution_id: replay_id.clone(),
            code: "x".repeat(129),
        },
        "code",
    );
    assert_failed_without_change(
        &dispatch_started,
        ExecutionTransition::ReconcileRequired {
            execution_id: replay_id.clone(),
            code: "uncertain".into(),
        },
        "retry_class",
    );

    let (observed, _) = dispatch_started
        .apply(ExecutionTransition::ResultObserved {
            execution_id: replay_id.clone(),
            result_ref: Some("result:1".into()),
        })
        .unwrap();
    assert_eq!(
        observed.to_snapshot().ledger[0].state,
        ExecutionState::ResultObserved
    );
    assert!(observed.to_snapshot().outbox.is_empty());

    let (failed_after_dispatch, _) = dispatch_started
        .apply(ExecutionTransition::Failed {
            execution_id: replay_id.clone(),
            code: "retryable".into(),
        })
        .unwrap();
    assert_eq!(
        failed_after_dispatch.to_snapshot().ledger[0].state,
        ExecutionState::Failed
    );
    assert!(failed_after_dispatch.to_snapshot().outbox.is_empty());

    let ambiguous_binding = binding("source-2", RetryClass::AmbiguousExternalEffect);
    let ambiguous_id = stable_execution_id("source-2", ambiguous_binding.intent_hash()).unwrap();
    let (ambiguous_requested, _) = ExecutionBook::new()
        .apply(ExecutionTransition::Request {
            binding: ambiguous_binding,
        })
        .unwrap();
    let (ambiguous_started, _) = ambiguous_requested
        .apply(ExecutionTransition::DispatchStarted {
            execution_id: ambiguous_id.clone(),
        })
        .unwrap();
    assert_eq!(ambiguous_started.to_snapshot().outbox.len(), 1);
    let (ambiguous_observed, _) = ambiguous_started
        .apply(ExecutionTransition::ResultObserved {
            execution_id: ambiguous_id.clone(),
            result_ref: None,
        })
        .unwrap();
    assert!(ambiguous_observed.to_snapshot().outbox.is_empty());
    let (ambiguous_failed, _) = ambiguous_started
        .apply(ExecutionTransition::Failed {
            execution_id: ambiguous_id.clone(),
            code: "known-failure".into(),
        })
        .unwrap();
    assert!(ambiguous_failed.to_snapshot().outbox.is_empty());
    let (reconcile, _) = ambiguous_started
        .apply(ExecutionTransition::ReconcileRequired {
            execution_id: ambiguous_id.clone(),
            code: "uncertain".into(),
        })
        .unwrap();
    assert_eq!(
        reconcile.to_snapshot().ledger[0].state,
        ExecutionState::ReconcileRequired
    );
    assert!(reconcile.to_snapshot().outbox.is_empty());
    let reconcile_snapshot = reconcile.to_snapshot();
    assert_eq!(
        canonical_bytes(&ExecutionBook::try_from_snapshot(reconcile_snapshot.clone()).unwrap()),
        canonical_bytes(&reconcile)
    );
    let replay_failed_before = canonical_bytes(&failed_after_dispatch);
    let mut replay_reconcile_snapshot = failed_after_dispatch.to_snapshot();
    replay_reconcile_snapshot.ledger[0].state = ExecutionState::ReconcileRequired;
    replay_reconcile_snapshot.ledger[0].result_ref = None;
    let error = ExecutionBook::try_from_snapshot(replay_reconcile_snapshot).unwrap_err();
    assert_eq!(error.field(), Some("retry_class"));
    assert_eq!(
        canonical_bytes(&failed_after_dispatch),
        replay_failed_before
    );
    let observed_snapshot = observed.to_snapshot();

    for terminal in [
        observed,
        failed_after_dispatch,
        ambiguous_observed,
        ambiguous_failed,
        reconcile,
    ] {
        let execution_id = terminal.to_snapshot().ledger[0].execution_id.clone();
        assert_failed_without_change(
            &terminal,
            ExecutionTransition::DispatchStarted {
                execution_id: execution_id.clone(),
            },
            "state",
        );
        assert_failed_without_change(
            &terminal,
            ExecutionTransition::ResultObserved {
                execution_id: execution_id.clone(),
                result_ref: None,
            },
            "state",
        );
        assert_failed_without_change(
            &terminal,
            ExecutionTransition::Failed {
                execution_id: execution_id.clone(),
                code: "again".into(),
            },
            "state",
        );
        assert_failed_without_change(
            &terminal,
            ExecutionTransition::ReconcileRequired {
                execution_id,
                code: "again".into(),
            },
            "state",
        );
    }

    let (first_queued, _) = ExecutionBook::new()
        .apply(ExecutionTransition::Request {
            binding: binding("fifo-1", RetryClass::ReplaySafe),
        })
        .unwrap();
    let (two_queued, _) = first_queued
        .apply(ExecutionTransition::Request {
            binding: binding("fifo-2", RetryClass::ReplaySafe),
        })
        .unwrap();
    let first_id = stable_execution_id("fifo-1", intent().intent_hash()).unwrap();
    let second_id = stable_execution_id("fifo-2", intent().intent_hash()).unwrap();
    assert_failed_without_change(
        &two_queued,
        ExecutionTransition::DispatchStarted {
            execution_id: second_id.clone(),
        },
        "execution_id",
    );
    let (first_started, _) = two_queued
        .apply(ExecutionTransition::DispatchStarted {
            execution_id: first_id.clone(),
        })
        .unwrap();
    assert_eq!(first_started.to_snapshot().outbox.len(), 2);
    assert_eq!(first_started.to_snapshot().outbox[0].execution_id, first_id);
    assert_failed_without_change(
        &first_started,
        ExecutionTransition::DispatchStarted {
            execution_id: second_id.clone(),
        },
        "execution_id",
    );
    let (first_observed, _) = first_started
        .apply(ExecutionTransition::ResultObserved {
            execution_id: first_id,
            result_ref: None,
        })
        .unwrap();
    assert_eq!(first_observed.to_snapshot().outbox.len(), 1);
    assert_eq!(
        first_observed.to_snapshot().outbox[0].execution_id,
        second_id
    );
    let (second_started, _) = first_observed
        .apply(ExecutionTransition::DispatchStarted {
            execution_id: second_id,
        })
        .unwrap();
    assert_eq!(second_started.to_snapshot().outbox.len(), 1);

    let snapshot = two_queued.to_snapshot();
    let decoded: ExecutionBookSnapshotV1 =
        serde_json::from_slice(&serde_json::to_vec(&snapshot).unwrap()).unwrap();
    let restored = ExecutionBook::try_from_snapshot(decoded).unwrap();
    assert_eq!(canonical_bytes(&restored), canonical_bytes(&two_queued));

    type BookCorruption = Box<dyn Fn(&mut ExecutionBookSnapshotV1)>;
    let corruptions: Vec<(BookCorruption, &str)> = vec![
        (
            Box::new(|value| value.schema_version += 1),
            "schema_version",
        ),
        (
            Box::new(|value| value.ledger[0].schema_version += 1),
            "schema_version",
        ),
        (
            Box::new(|value| value.outbox[0].schema_version += 1),
            "schema_version",
        ),
        (
            Box::new(|value| value.outbox[0].binding.schema_version += 1),
            "schema_version",
        ),
        (
            Box::new(|value| value.ledger[0].execution_id = "0".repeat(64)),
            "execution_id",
        ),
        (
            Box::new(|value| {
                value.ledger[0].execution_id = format!("execution:{}", "A".repeat(64))
            }),
            "execution_id",
        ),
        (
            Box::new(|value| value.outbox[0].execution_id = "0".repeat(64)),
            "outbox.execution_id",
        ),
        (
            Box::new(|value| value.outbox[0].binding.source_event_id = "other".into()),
            "outbox.execution_id",
        ),
        (
            Box::new(|value| value.ledger[0].result_ref = Some("premature".into())),
            "result_ref",
        ),
        (
            Box::new(|value| value.ledger[0].executor_kind = ExecutorKind::PiAgent),
            "outbox.binding",
        ),
        (
            Box::new(|value| value.outbox[0].binding.executor_kind = Some(ExecutorKind::PiAgent)),
            "outbox.binding",
        ),
        (
            Box::new(|value| {
                value.outbox.remove(0);
            }),
            "outbox.execution_id",
        ),
        (
            Box::new(|value| value.ledger.push(value.ledger[0].clone())),
            "execution_id",
        ),
        (
            Box::new(|value| value.outbox.push(value.outbox[0].clone())),
            "outbox.execution_id",
        ),
    ];
    for (corrupt, expected_field) in corruptions {
        let before = canonical_bytes(&two_queued);
        let mut forged = snapshot.clone();
        corrupt(&mut forged);
        let error = ExecutionBook::try_from_snapshot(forged).unwrap_err();
        assert_eq!(error.field(), Some(expected_field));
        assert_eq!(canonical_bytes(&two_queued), before);
    }

    let started_snapshot = dispatch_started.to_snapshot();
    let started_before = canonical_bytes(&dispatch_started);
    assert_eq!(
        canonical_bytes(&ExecutionBook::try_from_snapshot(started_snapshot.clone()).unwrap()),
        canonical_bytes(&dispatch_started)
    );
    let mut missing_started_binding = started_snapshot.clone();
    missing_started_binding.outbox.clear();
    let error = ExecutionBook::try_from_snapshot(missing_started_binding).unwrap_err();
    assert_eq!(error.field(), Some("outbox.execution_id"));
    assert_eq!(canonical_bytes(&dispatch_started), started_before);

    let mut terminal_with_outbox = observed_snapshot;
    terminal_with_outbox.outbox = started_snapshot.outbox.clone();
    let error = ExecutionBook::try_from_snapshot(terminal_with_outbox).unwrap_err();
    assert_eq!(error.field(), Some("outbox.binding"));

    let mut non_head_started = snapshot.clone();
    let non_head_id = non_head_started.outbox[1].execution_id.clone();
    non_head_started
        .ledger
        .iter_mut()
        .find(|entry| entry.execution_id == non_head_id)
        .unwrap()
        .state = ExecutionState::DispatchStarted;
    let error = ExecutionBook::try_from_snapshot(non_head_started).unwrap_err();
    assert_eq!(error.field(), Some("outbox.execution_id"));

    let mut two_started = snapshot;
    for entry in &mut two_started.ledger {
        entry.state = ExecutionState::DispatchStarted;
    }
    let error = ExecutionBook::try_from_snapshot(two_started).unwrap_err();
    assert_eq!(error.field(), Some("state"));
}

#[test]
fn test_review_approved_binding_is_the_only_executable_park_derivation() {
    let parked = GateBindingV1::try_new(
        "source:reviewed",
        intent(),
        Principal {
            id: "transport:alice".into(),
        },
        Scope {
            app_id: "app:chat".into(),
        },
        "a".repeat(64),
        GateProfile::Enforce,
        Some(PermissionLevel::RequiresConfirmation),
        PolicyDecision::Park,
        EffectiveDecision::Park,
        true,
        false,
        Some(ExecutorKind::PiAgent),
        Some(RetryClass::AmbiguousExternalEffect),
    )
    .unwrap();
    let original = parked.to_snapshot();
    assert_eq!(parked.review_authorization_id(), None);
    assert_failed_without_change(
        &ExecutionBook::new(),
        ExecutionTransition::Request {
            binding: parked.clone(),
        },
        "effective_decision",
    );

    let review_id = "review:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef";
    let reviewed = parked.authorize_review(review_id).unwrap();
    assert_eq!(
        reviewed.effective_decision(),
        EffectiveDecision::ReviewedDispatch
    );
    assert_eq!(reviewed.review_authorization_id(), Some(review_id));
    assert_eq!(reviewed.source_event_id(), parked.source_event_id());
    assert_eq!(reviewed.intent(), parked.intent());
    assert_eq!(reviewed.principal(), parked.principal());
    assert_eq!(reviewed.scope(), parked.scope());
    assert_eq!(reviewed.manifest_hash(), parked.manifest_hash());
    assert_eq!(reviewed.profile(), GateProfile::Enforce);
    assert_eq!(
        reviewed.permission(),
        Some(PermissionLevel::RequiresConfirmation)
    );
    assert_eq!(reviewed.policy_decision(), PolicyDecision::Park);
    assert!(reviewed.enforced());
    assert!(!reviewed.compatibility_override());
    assert_eq!(reviewed.executor_kind(), Some(ExecutorKind::PiAgent));
    assert_eq!(
        reviewed.retry_class(),
        Some(RetryClass::AmbiguousExternalEffect)
    );
    assert_eq!(
        stable_execution_id(reviewed.source_event_id(), reviewed.intent_hash()).unwrap(),
        stable_execution_id(parked.source_event_id(), parked.intent_hash()).unwrap()
    );

    let (book, outcome) = ExecutionBook::new()
        .apply(ExecutionTransition::Request {
            binding: reviewed.clone(),
        })
        .unwrap();
    let ExecutionOutcome::Requested { execution_id } = outcome else {
        panic!("reviewed dispatch must request execution")
    };
    assert_eq!(book.to_snapshot().ledger[0].execution_id, execution_id);
    assert_eq!(
        book.to_snapshot().outbox[0]
            .binding
            .review_authorization_id
            .as_deref(),
        Some(review_id)
    );
    assert_eq!(
        GateBindingV1::try_from_snapshot(reviewed.to_snapshot())
            .unwrap()
            .to_snapshot(),
        reviewed.to_snapshot()
    );

    for invalid in [
        "",
        "review:not-a-hash",
        &format!("review:{}", "A".repeat(64)),
    ] {
        let error = parked.authorize_review(invalid).unwrap_err();
        assert_eq!(error.field(), Some("review_authorization_id"));
    }
    let direct = binding("source:direct", RetryClass::ReplaySafe);
    let error = direct.authorize_review(review_id).unwrap_err();
    assert_eq!(error.field(), Some("effective_decision"));

    let mut forged = original.clone();
    forged.review_authorization_id = Some(review_id.into());
    let error = GateBindingV1::try_from_snapshot(forged).unwrap_err();
    assert_eq!(error.field(), Some("effective_decision"));

    let mut forged = original;
    forged.effective_decision = EffectiveDecision::ReviewedDispatch;
    let error = GateBindingV1::try_from_snapshot(forged).unwrap_err();
    assert_eq!(error.field(), Some("review_authorization_id"));
}
