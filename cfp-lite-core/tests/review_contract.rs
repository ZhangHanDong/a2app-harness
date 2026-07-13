use cfp_lite_core::{
    ActionRegistry, BoundReviewDecisionV1, BoundReviewProposalV1, CapabilityManifest,
    EffectiveDecision, ExecutionIntent, GateBindingV1, GateDecision, GateProfile, ParkDecision,
    PermissionLevel, PersistentReviewChain, PersistentReviewEvent, PersistentReviewOutcome,
    PolicyDecision, Principal, ProtocolError, ProtocolErrorCode, REVIEW_LIFETIME_MS, ReviewChain,
    ReviewEvent, ReviewOutcome, ReviewStatus, Scope, canonical_json, evaluate_gate,
};

fn park(action: &str, payload: serde_json::Value) -> ParkDecision {
    let intent = ExecutionIntent::try_new(action, payload).unwrap();
    let registry = ActionRegistry::new([action]);
    let manifest = CapabilityManifest {
        manifest_version: "1".into(),
        actions: Default::default(),
    };

    match evaluate_gate(
        intent,
        Principal {
            id: "transport:alice".into(),
        },
        Scope {
            app_id: "app:chat".into(),
        },
        &registry,
        &manifest,
    )
    .unwrap()
    {
        GateDecision::Park(park) => park,
        other => panic!("expected Park, got {other:?}"),
    }
}

fn pending_chain() -> (ReviewChain, String, String, ExecutionIntent) {
    let park = park("agent.ask", serde_json::json!({"message": "hello"}));
    let intent = park.intent.clone();
    let intent_hash = intent.intent_hash().to_owned();
    let (chain, outcome) = ReviewChain::new()
        .apply(ReviewEvent::Propose { park })
        .unwrap();
    let ReviewOutcome::Proposed { review_id, .. } = outcome else {
        panic!("expected Proposed outcome");
    };
    (chain, review_id, intent_hash, intent)
}

fn persistent_binding(source_event_id: &str, message: &str) -> GateBindingV1 {
    GateBindingV1::try_new(
        source_event_id,
        ExecutionIntent::try_new("agent.ask", serde_json::json!({"message": message})).unwrap(),
        Principal {
            id: "transport:pi".into(),
        },
        Scope {
            app_id: "app:chat".into(),
        },
        "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef",
        GateProfile::Enforce,
        Some(PermissionLevel::RequiresConfirmation),
        PolicyDecision::Park,
        EffectiveDecision::Park,
        true,
        false,
        Some(cfp_lite_core::ExecutorKind::PiAgent),
        Some(cfp_lite_core::RetryClass::AmbiguousExternalEffect),
    )
    .unwrap()
}

fn local_reviewer() -> Principal {
    Principal {
        id: "transport:makepad-host-review".into(),
    }
}

fn persistent_proposal(
    source_event_id: &str,
    message: &str,
    proposed_at_ms: u64,
) -> BoundReviewProposalV1 {
    BoundReviewProposalV1::try_new(
        persistent_binding(source_event_id, message),
        local_reviewer(),
        proposed_at_ms,
        proposed_at_ms.checked_add(REVIEW_LIFETIME_MS).unwrap(),
    )
    .unwrap()
}

fn persistent_decision(
    review_id: &str,
    reviewer: Principal,
    app_id: &str,
    intent_hash: &str,
    manifest_hash: &str,
    observed_at_ms: u64,
) -> BoundReviewDecisionV1 {
    BoundReviewDecisionV1::try_new(
        review_id,
        intent_hash,
        manifest_hash,
        reviewer,
        Scope {
            app_id: app_id.into(),
        },
        observed_at_ms,
    )
    .unwrap()
}

fn assert_failed_transaction(
    chain: &ReviewChain,
    event: ReviewEvent,
    expected_code: ProtocolErrorCode,
) -> ProtocolError {
    let structural_before = chain.clone();
    let bytes_before = serde_json::to_vec(chain).unwrap();

    let result = chain.apply(event);

    let error = result.expect_err("failed transition must not produce a chain or outcome");
    assert_eq!(error.code, expected_code);
    assert_eq!(chain, &structural_before);
    assert_eq!(serde_json::to_vec(chain).unwrap(), bytes_before);
    error
}

#[derive(Clone, Copy, Debug)]
enum NonProposeEvent {
    Approve,
    Reject,
    Defer,
    Withdraw,
    Expire,
}

impl NonProposeEvent {
    const ALL: [Self; 5] = [
        Self::Approve,
        Self::Reject,
        Self::Defer,
        Self::Withdraw,
        Self::Expire,
    ];

    fn event(self, review_id: &str, intent_hash: &str) -> ReviewEvent {
        match self {
            Self::Approve => ReviewEvent::Approve {
                review_id: review_id.into(),
                intent_hash: intent_hash.into(),
            },
            Self::Reject => ReviewEvent::Reject {
                review_id: review_id.into(),
                intent_hash: intent_hash.into(),
            },
            Self::Defer => ReviewEvent::Defer {
                review_id: review_id.into(),
                intent_hash: intent_hash.into(),
            },
            Self::Withdraw => ReviewEvent::Withdraw {
                review_id: review_id.into(),
                intent_hash: intent_hash.into(),
            },
            Self::Expire => ReviewEvent::Expire {
                review_id: review_id.into(),
                intent_hash: intent_hash.into(),
            },
        }
    }

    fn terminal_status(self) -> Option<ReviewStatus> {
        match self {
            Self::Approve => Some(ReviewStatus::Approved),
            Self::Reject => Some(ReviewStatus::Rejected),
            Self::Defer => None,
            Self::Withdraw => Some(ReviewStatus::Withdrawn),
            Self::Expire => Some(ReviewStatus::Expired),
        }
    }

    fn assert_exact_outcome(
        self,
        actual: ReviewOutcome,
        review_id: &str,
        intent: &ExecutionIntent,
    ) {
        let expected = match self {
            Self::Approve => ReviewOutcome::Approved {
                review_id: review_id.into(),
                intent: intent.clone(),
            },
            Self::Reject => ReviewOutcome::Rejected {
                review_id: review_id.into(),
            },
            Self::Defer => ReviewOutcome::Deferred {
                review_id: review_id.into(),
            },
            Self::Withdraw => ReviewOutcome::Withdrawn {
                review_id: review_id.into(),
            },
            Self::Expire => ReviewOutcome::Expired {
                review_id: review_id.into(),
            },
        };
        assert_eq!(actual, expected, "wrong outcome for {self:?}");
    }
}

fn assert_no_nondeterministic_fields(value: &serde_json::Value) {
    match value {
        serde_json::Value::Object(object) => {
            for (key, value) in object {
                let normalized_key = key.to_ascii_lowercase();
                for forbidden in ["timestamp", "nonce", "uuid", "handle"] {
                    assert!(
                        !normalized_key.contains(forbidden),
                        "field key contains forbidden fragment {forbidden}: {key}"
                    );
                }
                assert_no_nondeterministic_fields(value);
            }
        }
        serde_json::Value::Array(values) => {
            for value in values {
                assert_no_nondeterministic_fields(value);
            }
        }
        _ => {}
    }
}

#[test]
fn test_review_propose_creates_pending_record() {
    let park = park("agent.ask", serde_json::json!({"message": "hello"}));
    let expected_intent = park.intent.clone();
    let expected_principal = park.principal.clone();
    let expected_scope = park.scope.clone();

    let (chain, outcome) = ReviewChain::new()
        .apply(ReviewEvent::Propose { park })
        .unwrap();

    let ReviewOutcome::Proposed {
        review_id,
        replaced_review_id,
    } = outcome
    else {
        panic!("expected Proposed outcome");
    };
    assert_eq!(replaced_review_id, None);
    assert!(review_id.starts_with("review:"));
    assert_eq!(review_id.len(), "review:".len() + 64);
    assert!(
        review_id["review:".len()..]
            .chars()
            .all(|character| character.is_ascii_digit() || ('a'..='f').contains(&character))
    );

    assert_eq!(chain.active_review_id(), Some(review_id.as_str()));
    assert_eq!(chain.next_proposal_seq(), 2);
    assert_eq!(chain.records().len(), 1);
    let record = &chain.records()[0];
    assert_eq!(record.proposal_seq(), 1);
    assert_eq!(record.review_id(), review_id);
    assert_eq!(record.intent_hash(), expected_intent.intent_hash());
    assert_eq!(record.principal(), &expected_principal);
    assert_eq!(record.scope(), &expected_scope);
    assert_eq!(record.intent(), &expected_intent);
    assert_eq!(record.status(), ReviewStatus::Pending);
}

#[test]
fn test_review_approve_dispatches_bound_intent() {
    let (chain, review_id, intent_hash, intent) = pending_chain();

    let (approved, outcome) = chain
        .apply(ReviewEvent::Approve {
            review_id: review_id.clone(),
            intent_hash,
        })
        .unwrap();

    assert_eq!(
        outcome,
        ReviewOutcome::Approved {
            review_id,
            intent: intent.clone(),
        }
    );
    assert_eq!(approved.records()[0].status(), ReviewStatus::Approved);
    assert_eq!(approved.records()[0].intent(), &intent);
    assert_eq!(approved.active_review_id(), None);
}

#[test]
fn test_review_events_reject_binding_mismatch_transactionally() {
    type EventConstructor = fn(String, String) -> ReviewEvent;
    let constructors: [EventConstructor; 5] = [
        |review_id, intent_hash| ReviewEvent::Approve {
            review_id,
            intent_hash,
        },
        |review_id, intent_hash| ReviewEvent::Reject {
            review_id,
            intent_hash,
        },
        |review_id, intent_hash| ReviewEvent::Defer {
            review_id,
            intent_hash,
        },
        |review_id, intent_hash| ReviewEvent::Withdraw {
            review_id,
            intent_hash,
        },
        |review_id, intent_hash| ReviewEvent::Expire {
            review_id,
            intent_hash,
        },
    ];
    let (chain, review_id, intent_hash, _) = pending_chain();

    for constructor in constructors {
        assert_failed_transaction(
            &chain,
            constructor("review:unknown".into(), intent_hash.clone()),
            ProtocolErrorCode::ReviewNotFound,
        );
        assert_failed_transaction(
            &chain,
            constructor(review_id.clone(), "wrong-intent-hash".into()),
            ProtocolErrorCode::ReviewBindingMismatch,
        );
    }
}

#[test]
fn test_review_reject_is_terminal_without_dispatch() {
    let (chain, review_id, intent_hash, _) = pending_chain();
    let (rejected, outcome) = chain
        .apply(ReviewEvent::Reject {
            review_id: review_id.clone(),
            intent_hash: intent_hash.clone(),
        })
        .unwrap();

    assert_eq!(
        outcome,
        ReviewOutcome::Rejected {
            review_id: review_id.clone()
        }
    );
    assert_eq!(rejected.records()[0].status(), ReviewStatus::Rejected);
    assert_eq!(rejected.active_review_id(), None);
    assert_failed_transaction(
        &rejected,
        ReviewEvent::Approve {
            review_id,
            intent_hash,
        },
        ProtocolErrorCode::InvalidReviewTransition,
    );
}

#[test]
fn test_review_defer_then_approve() {
    let (chain, review_id, intent_hash, intent) = pending_chain();
    let (deferred, outcome) = chain
        .apply(ReviewEvent::Defer {
            review_id: review_id.clone(),
            intent_hash: intent_hash.clone(),
        })
        .unwrap();

    assert_eq!(
        outcome,
        ReviewOutcome::Deferred {
            review_id: review_id.clone()
        }
    );
    assert_eq!(deferred.records()[0].status(), ReviewStatus::Deferred);
    assert_eq!(deferred.active_review_id(), Some(review_id.as_str()));

    let (approved, outcome) = deferred
        .apply(ReviewEvent::Approve {
            review_id: review_id.clone(),
            intent_hash,
        })
        .unwrap();
    assert_eq!(outcome, ReviewOutcome::Approved { review_id, intent });
    assert_eq!(approved.records()[0].status(), ReviewStatus::Approved);
    assert_eq!(approved.active_review_id(), None);
}

#[test]
fn test_review_withdraw_and_expire_are_terminal() {
    let (withdraw_chain, review_id, intent_hash, _) = pending_chain();
    let (withdrawn, outcome) = withdraw_chain
        .apply(ReviewEvent::Withdraw {
            review_id: review_id.clone(),
            intent_hash: intent_hash.clone(),
        })
        .unwrap();
    assert_eq!(
        outcome,
        ReviewOutcome::Withdrawn {
            review_id: review_id.clone()
        }
    );
    assert_eq!(withdrawn.records()[0].status(), ReviewStatus::Withdrawn);
    assert_eq!(withdrawn.active_review_id(), None);
    assert_failed_transaction(
        &withdrawn,
        ReviewEvent::Approve {
            review_id,
            intent_hash,
        },
        ProtocolErrorCode::InvalidReviewTransition,
    );

    let (expire_chain, review_id, intent_hash, _) = pending_chain();
    let (expired, outcome) = expire_chain
        .apply(ReviewEvent::Expire {
            review_id: review_id.clone(),
            intent_hash: intent_hash.clone(),
        })
        .unwrap();
    assert_eq!(
        outcome,
        ReviewOutcome::Expired {
            review_id: review_id.clone()
        }
    );
    assert_eq!(expired.records()[0].status(), ReviewStatus::Expired);
    assert_eq!(expired.active_review_id(), None);
    assert_failed_transaction(
        &expired,
        ReviewEvent::Approve {
            review_id,
            intent_hash,
        },
        ProtocolErrorCode::InvalidReviewTransition,
    );
}

#[test]
fn test_review_id_is_stable_for_replay_and_unique_per_proposal() {
    // This literal is the canonical JSON subject for the first proposal below.
    // Keeping both it and its known digest visible locks the review ID protocol.
    const FIRST_SUBJECT: &str = "{\"intent_hash\":\"dac05a5de283ad45588be85194efaf1e17087f7c96560ecf7aba0cefe4978282\",\"principal_id\":\"transport:alice\",\"proposal_seq\":1,\"scope_app_id\":\"app:chat\"}";
    const FIRST_REVIEW_ID: &str =
        "review:6d6f2e4eb0631525e7e755597f928b65cea31d68e24f381ed1a883e515bb95bb";
    assert_eq!(
        format!("review:{}", blake3::hash(FIRST_SUBJECT.as_bytes()).to_hex()),
        FIRST_REVIEW_ID
    );
    let proposed = park("agent.ask", serde_json::json!({"message": "hello"}));
    let subject = serde_json::json!({
        "intent_hash": proposed.intent.intent_hash(),
        "principal_id": proposed.principal.id,
        "scope_app_id": proposed.scope.app_id,
        "proposal_seq": 1,
    });
    assert_eq!(canonical_json(&subject), FIRST_SUBJECT);
    let (first_a, first_outcome_a) = ReviewChain::new()
        .apply(ReviewEvent::Propose {
            park: proposed.clone(),
        })
        .unwrap();
    let (first_b, first_outcome_b) = ReviewChain::new()
        .apply(ReviewEvent::Propose {
            park: proposed.clone(),
        })
        .unwrap();
    let ReviewOutcome::Proposed {
        review_id: first_id_a,
        ..
    } = first_outcome_a
    else {
        panic!("expected proposal")
    };
    let ReviewOutcome::Proposed {
        review_id: first_id_b,
        ..
    } = first_outcome_b
    else {
        panic!("expected proposal")
    };
    assert_eq!(first_id_a, first_id_b);
    assert_eq!(first_id_a, FIRST_REVIEW_ID);

    let (second_a, second_outcome_a) = first_a
        .apply(ReviewEvent::Propose {
            park: proposed.clone(),
        })
        .unwrap();
    let (second_b, second_outcome_b) = first_b
        .apply(ReviewEvent::Propose { park: proposed })
        .unwrap();
    let ReviewOutcome::Proposed {
        review_id: second_id_a,
        ..
    } = second_outcome_a
    else {
        panic!("expected proposal")
    };
    let ReviewOutcome::Proposed {
        review_id: second_id_b,
        ..
    } = second_outcome_b
    else {
        panic!("expected proposal")
    };
    assert_eq!(second_id_a, second_id_b);
    assert_ne!(second_id_a, first_id_a);
    assert_eq!(second_a.records()[1].proposal_seq(), 2);
    assert_eq!(second_b.records()[1].proposal_seq(), 2);
}

#[test]
fn test_review_transition_matrix_is_complete() {
    for transition in NonProposeEvent::ALL {
        let (pending, review_id, intent_hash, intent) = pending_chain();
        let (next, outcome) = pending
            .apply(transition.event(&review_id, &intent_hash))
            .unwrap_or_else(|error| panic!("Pending {transition:?} failed: {error:?}"));
        let expected = transition
            .terminal_status()
            .unwrap_or(ReviewStatus::Deferred);
        assert_eq!(next.records()[0].status(), expected);
        assert_eq!(
            next.active_review_id(),
            (expected == ReviewStatus::Deferred).then_some(review_id.as_str())
        );
        transition.assert_exact_outcome(outcome, &review_id, &intent);
    }

    let (pending, review_id, intent_hash, intent) = pending_chain();
    let (deferred, _) = pending
        .apply(NonProposeEvent::Defer.event(&review_id, &intent_hash))
        .unwrap();
    let error = assert_failed_transaction(
        &deferred,
        NonProposeEvent::Defer.event(&review_id, &intent_hash),
        ProtocolErrorCode::InvalidReviewTransition,
    );
    assert_eq!(error.field.as_deref(), Some("review_id"));

    for transition in [
        NonProposeEvent::Approve,
        NonProposeEvent::Reject,
        NonProposeEvent::Withdraw,
        NonProposeEvent::Expire,
    ] {
        let (next, outcome) = deferred
            .apply(transition.event(&review_id, &intent_hash))
            .unwrap_or_else(|error| panic!("Deferred {transition:?} failed: {error:?}"));
        assert_eq!(
            next.records()[0].status(),
            transition.terminal_status().unwrap()
        );
        assert_eq!(next.active_review_id(), None);
        transition.assert_exact_outcome(outcome, &review_id, &intent);
    }

    for terminal_transition in [
        NonProposeEvent::Approve,
        NonProposeEvent::Reject,
        NonProposeEvent::Withdraw,
        NonProposeEvent::Expire,
    ] {
        let (pending, review_id, intent_hash, _) = pending_chain();
        let (terminal, _) = pending
            .apply(terminal_transition.event(&review_id, &intent_hash))
            .unwrap();
        for attempted in NonProposeEvent::ALL {
            let error = assert_failed_transaction(
                &terminal,
                attempted.event(&review_id, &intent_hash),
                ProtocolErrorCode::InvalidReviewTransition,
            );
            assert_eq!(error.field.as_deref(), Some("review_id"));
        }
    }
}

#[test]
fn test_review_proposal_replaces_active_single_slot() {
    for start_deferred in [false, true] {
        for same_intent in [true, false] {
            let original_park = park("agent.ask", serde_json::json!({"message": "hello"}));
            let original_hash = original_park.intent.intent_hash().to_owned();
            let (mut chain, first_outcome) = ReviewChain::new()
                .apply(ReviewEvent::Propose {
                    park: original_park.clone(),
                })
                .unwrap();
            let ReviewOutcome::Proposed {
                review_id: old_review_id,
                ..
            } = first_outcome
            else {
                panic!("expected proposal")
            };
            if start_deferred {
                (chain, _) = chain
                    .apply(ReviewEvent::Defer {
                        review_id: old_review_id.clone(),
                        intent_hash: original_hash,
                    })
                    .unwrap();
            }
            let old_record_before = chain.records()[0].clone();
            assert_eq!(
                old_record_before.status(),
                if start_deferred {
                    ReviewStatus::Deferred
                } else {
                    ReviewStatus::Pending
                }
            );

            let replacement = if same_intent {
                original_park
            } else {
                park("agent.ask", serde_json::json!({"message": "different"}))
            };
            let expected_intent = replacement.intent.clone();
            let (replaced, outcome) = chain
                .apply(ReviewEvent::Propose { park: replacement })
                .unwrap();
            let ReviewOutcome::Proposed {
                review_id: new_review_id,
                replaced_review_id,
            } = outcome
            else {
                panic!("expected proposal")
            };

            assert_eq!(replaced_review_id.as_deref(), Some(old_review_id.as_str()));
            assert_ne!(new_review_id, old_review_id);
            assert_eq!(replaced.records().len(), 2);
            let old_record_after = &replaced.records()[0];
            assert_eq!(
                old_record_after.proposal_seq(),
                old_record_before.proposal_seq()
            );
            assert_eq!(old_record_after.review_id(), old_record_before.review_id());
            assert_eq!(
                old_record_after.intent_hash(),
                old_record_before.intent_hash()
            );
            assert_eq!(old_record_after.principal(), old_record_before.principal());
            assert_eq!(old_record_after.scope(), old_record_before.scope());
            assert_eq!(old_record_after.intent(), old_record_before.intent());
            assert_eq!(old_record_after.status(), ReviewStatus::Withdrawn);
            assert_eq!(replaced.records()[1].proposal_seq(), 2);
            assert_eq!(replaced.records()[1].review_id(), new_review_id);
            assert_eq!(replaced.records()[1].status(), ReviewStatus::Pending);
            assert_eq!(replaced.records()[1].intent(), &expected_intent);
            assert_eq!(replaced.active_review_id(), Some(new_review_id.as_str()));
            assert_eq!(replaced.next_proposal_seq(), 3);
        }
    }
}

fn replay_review_chain() -> (ReviewChain, Vec<ReviewEvent>) {
    let proposed = park("agent.ask", serde_json::json!({"message": "hello"}));
    let mut events = Vec::new();
    let first_proposal = ReviewEvent::Propose {
        park: proposed.clone(),
    };
    events.push(first_proposal.clone());
    let (first, _) = ReviewChain::new().apply(first_proposal).unwrap();

    let replacement_proposal = ReviewEvent::Propose { park: proposed };
    events.push(replacement_proposal.clone());
    let (second, replacement) = first.apply(replacement_proposal).unwrap();
    let ReviewOutcome::Proposed { review_id, .. } = replacement else {
        panic!("expected proposal")
    };
    let intent_hash = second.records()[1].intent_hash().to_owned();
    let defer = ReviewEvent::Defer {
        review_id: review_id.clone(),
        intent_hash: intent_hash.clone(),
    };
    events.push(defer.clone());
    let (deferred, _) = second.apply(defer).unwrap();

    let approve = ReviewEvent::Approve {
        review_id,
        intent_hash,
    };
    events.push(approve.clone());
    let (approved, _) = deferred.apply(approve).unwrap();
    (approved, events)
}

#[test]
fn test_review_chain_replay_is_deterministic() {
    let (first, first_events) = replay_review_chain();
    let (second, second_events) = replay_review_chain();
    let first_bytes = serde_json::to_vec(&first).unwrap();
    let second_bytes = serde_json::to_vec(&second).unwrap();

    assert_eq!(first_bytes, second_bytes);
    assert_eq!(first, second);
    assert_eq!(
        serde_json::to_vec(&first_events).unwrap(),
        serde_json::to_vec(&second_events).unwrap()
    );
    assert_eq!(first.records().len(), 2);
    assert_eq!(first.records()[0].status(), ReviewStatus::Withdrawn);
    assert_eq!(first.records()[1].status(), ReviewStatus::Approved);
    assert_eq!(first.active_review_id(), None);
    assert_eq!(first.next_proposal_seq(), 3);
    assert_no_nondeterministic_fields(&serde_json::to_value(&first_events).unwrap());
    assert_no_nondeterministic_fields(&serde_json::to_value(&second_events).unwrap());
    assert_no_nondeterministic_fields(&serde_json::to_value(&first).unwrap());
    assert_no_nondeterministic_fields(&serde_json::to_value(&second).unwrap());
}

#[test]
fn test_persistent_review_chain_binding_snapshot_and_replay() {
    let proposal = persistent_proposal("event:one", "hello", 1_000);
    let expected_binding = proposal.binding().to_snapshot();
    let intent_hash = proposal.binding().intent_hash().to_owned();
    let manifest_hash = proposal.binding().manifest_hash().to_owned();

    let (pending, proposed) = PersistentReviewChain::new()
        .apply(PersistentReviewEvent::Propose { proposal })
        .unwrap();
    let PersistentReviewOutcome::Proposed {
        review_id,
        replaced_review_id,
    } = proposed
    else {
        panic!("expected persistent proposal")
    };
    assert_eq!(replaced_review_id, None);
    assert!(review_id.starts_with("review:"));

    let decision = persistent_decision(
        &review_id,
        local_reviewer(),
        "app:chat",
        &intent_hash,
        &manifest_hash,
        1_001,
    );
    let (deferred, outcome) = pending
        .apply(PersistentReviewEvent::Defer { decision })
        .unwrap();
    assert_eq!(
        outcome,
        PersistentReviewOutcome::Deferred {
            review_id: review_id.clone()
        }
    );

    let snapshot = deferred.to_snapshot();
    let restored_a = PersistentReviewChain::try_from_snapshot(snapshot.clone()).unwrap();
    let restored_b = PersistentReviewChain::try_from_snapshot(snapshot.clone()).unwrap();
    assert_eq!(
        serde_json::to_vec(&restored_a.to_snapshot()).unwrap(),
        serde_json::to_vec(&restored_b.to_snapshot()).unwrap()
    );
    assert_eq!(restored_a.active_review_id(), Some(review_id.as_str()));

    let approve = persistent_decision(
        &review_id,
        local_reviewer(),
        "app:chat",
        &intent_hash,
        &manifest_hash,
        86_400_999,
    );
    let (approved_a, outcome_a) = restored_a
        .apply(PersistentReviewEvent::Approve {
            decision: approve.clone(),
        })
        .unwrap();
    let (approved_b, outcome_b) = restored_b
        .apply(PersistentReviewEvent::Approve { decision: approve })
        .unwrap();
    assert_eq!(outcome_a, outcome_b);
    let PersistentReviewOutcome::Approved {
        review_id: approved_review_id,
        binding,
    } = outcome_a
    else {
        panic!("expected persistent approval")
    };
    assert_eq!(approved_review_id, review_id);
    assert_eq!(binding.to_snapshot(), expected_binding);
    let reviewed_dispatch = binding.authorize_review(&approved_review_id).unwrap();
    assert_eq!(
        reviewed_dispatch.effective_decision(),
        EffectiveDecision::ReviewedDispatch
    );
    assert_eq!(
        reviewed_dispatch.review_authorization_id(),
        Some(approved_review_id.as_str())
    );
    assert_eq!(
        cfp_lite_core::stable_execution_id(
            reviewed_dispatch.source_event_id(),
            reviewed_dispatch.intent_hash(),
        )
        .unwrap(),
        cfp_lite_core::stable_execution_id(binding.source_event_id(), binding.intent_hash())
            .unwrap()
    );
    assert_eq!(approved_a.to_snapshot(), approved_b.to_snapshot());

    let assert_invalid_snapshot = |mutated, code, field: &str| {
        let error = PersistentReviewChain::try_from_snapshot(mutated).unwrap_err();
        assert_eq!(error.code, code);
        assert_eq!(error.field.as_deref(), Some(field));
    };

    let mut mutated = snapshot.clone();
    mutated.schema_version += 1;
    assert_invalid_snapshot(
        mutated,
        ProtocolErrorCode::UnsupportedProtocolVersion,
        "schema_version",
    );

    let mut mutated = snapshot.clone();
    mutated.records[0].review_id =
        "review:ffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffff".into();
    assert_invalid_snapshot(
        mutated,
        ProtocolErrorCode::ReviewBindingMismatch,
        "review_id",
    );

    let mut mutated = snapshot.clone();
    mutated.records[0].proposal.binding.manifest_hash =
        "ffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffff".into();
    assert_invalid_snapshot(
        mutated,
        ProtocolErrorCode::ReviewBindingMismatch,
        "review_id",
    );

    let mut mutated = snapshot.clone();
    mutated.records[0].proposal.expires_at_ms += 1;
    assert_invalid_snapshot(mutated, ProtocolErrorCode::InvalidField, "expires_at_ms");

    let mut mutated = snapshot.clone();
    mutated.active_review_id =
        Some("review:ffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffff".into());
    assert_invalid_snapshot(mutated, ProtocolErrorCode::InvalidField, "active_review_id");

    let mut mutated = snapshot;
    mutated.next_proposal_seq = u64::MAX;
    assert_invalid_snapshot(
        mutated,
        ProtocolErrorCode::InvalidField,
        "next_proposal_seq",
    );
}

#[test]
fn test_persistent_review_transition_matrix_and_expiry() {
    let first = persistent_proposal("event:first", "first", 5_000);
    let first_intent_hash = first.binding().intent_hash().to_owned();
    let first_manifest_hash = first.binding().manifest_hash().to_owned();
    let (pending, proposed) = PersistentReviewChain::new()
        .apply(PersistentReviewEvent::Propose { proposal: first })
        .unwrap();
    let PersistentReviewOutcome::Proposed {
        review_id: first_review_id,
        ..
    } = proposed
    else {
        panic!("expected proposal")
    };

    for (decision, expected_field) in [
        (
            persistent_decision(
                &first_review_id,
                Principal {
                    id: "transport:other-reviewer".into(),
                },
                "app:chat",
                &first_intent_hash,
                &first_manifest_hash,
                5_001,
            ),
            "reviewer_principal_id",
        ),
        (
            persistent_decision(
                &first_review_id,
                local_reviewer(),
                "app:other",
                &first_intent_hash,
                &first_manifest_hash,
                5_001,
            ),
            "scope_app_id",
        ),
        (
            persistent_decision(
                &first_review_id,
                local_reviewer(),
                "app:chat",
                "ffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffff",
                &first_manifest_hash,
                5_001,
            ),
            "intent_hash",
        ),
        (
            persistent_decision(
                &first_review_id,
                local_reviewer(),
                "app:chat",
                &first_intent_hash,
                "ffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffff",
                5_001,
            ),
            "manifest_hash",
        ),
    ] {
        let before = serde_json::to_vec(&pending.to_snapshot()).unwrap();
        let error = pending
            .apply(PersistentReviewEvent::Approve { decision })
            .unwrap_err();
        assert_eq!(error.code, ProtocolErrorCode::ReviewBindingMismatch);
        assert_eq!(error.field.as_deref(), Some(expected_field));
        assert_eq!(serde_json::to_vec(&pending.to_snapshot()).unwrap(), before);
    }

    let at_expiry = persistent_decision(
        &first_review_id,
        local_reviewer(),
        "app:chat",
        &first_intent_hash,
        &first_manifest_hash,
        5_000 + REVIEW_LIFETIME_MS,
    );
    let error = pending
        .apply(PersistentReviewEvent::Approve {
            decision: at_expiry,
        })
        .unwrap_err();
    assert_eq!(error.code, ProtocolErrorCode::InvalidReviewTransition);
    assert_eq!(error.field.as_deref(), Some("observed_at_ms"));

    let missing = persistent_decision(
        "review:ffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffff",
        local_reviewer(),
        "app:chat",
        &first_intent_hash,
        &first_manifest_hash,
        5_001,
    );
    let error = pending
        .apply(PersistentReviewEvent::Approve { decision: missing })
        .unwrap_err();
    assert_eq!(error.code, ProtocolErrorCode::ReviewNotFound);
    assert_eq!(error.field.as_deref(), Some("review_id"));

    let defer = persistent_decision(
        &first_review_id,
        local_reviewer(),
        "app:chat",
        &first_intent_hash,
        &first_manifest_hash,
        5_001,
    );
    let (deferred, _) = pending
        .apply(PersistentReviewEvent::Defer { decision: defer })
        .unwrap();
    let approve = persistent_decision(
        &first_review_id,
        local_reviewer(),
        "app:chat",
        &first_intent_hash,
        &first_manifest_hash,
        5_000 + REVIEW_LIFETIME_MS - 1,
    );
    let (approved, outcome) = deferred
        .apply(PersistentReviewEvent::Approve { decision: approve })
        .unwrap();
    assert!(matches!(outcome, PersistentReviewOutcome::Approved { .. }));
    let terminal_error = approved
        .apply(PersistentReviewEvent::Reject {
            decision: persistent_decision(
                &first_review_id,
                local_reviewer(),
                "app:chat",
                &first_intent_hash,
                &first_manifest_hash,
                5_002,
            ),
        })
        .unwrap_err();
    assert_eq!(
        terminal_error.code,
        ProtocolErrorCode::InvalidReviewTransition
    );

    let reject_proposal = persistent_proposal("event:reject", "reject", 7_000);
    let reject_intent_hash = reject_proposal.binding().intent_hash().to_owned();
    let reject_manifest_hash = reject_proposal.binding().manifest_hash().to_owned();
    let (reject_pending, reject_outcome) = PersistentReviewChain::new()
        .apply(PersistentReviewEvent::Propose {
            proposal: reject_proposal,
        })
        .unwrap();
    let PersistentReviewOutcome::Proposed {
        review_id: reject_review_id,
        ..
    } = reject_outcome
    else {
        panic!("expected reject proposal")
    };
    let reject_decision = persistent_decision(
        &reject_review_id,
        local_reviewer(),
        "app:chat",
        &reject_intent_hash,
        &reject_manifest_hash,
        7_001,
    );
    let (rejected, reject_outcome) = reject_pending
        .apply(PersistentReviewEvent::Reject {
            decision: reject_decision.clone(),
        })
        .unwrap();
    assert_eq!(
        reject_outcome,
        PersistentReviewOutcome::Rejected {
            review_id: reject_review_id.clone()
        }
    );
    assert_eq!(rejected.active_review_id(), None);
    assert_eq!(
        rejected
            .apply(PersistentReviewEvent::Reject {
                decision: reject_decision
            })
            .unwrap_err()
            .code,
        ProtocolErrorCode::InvalidReviewTransition
    );

    let withdraw_proposal = persistent_proposal("event:withdraw", "withdraw", 8_000);
    let withdraw_intent_hash = withdraw_proposal.binding().intent_hash().to_owned();
    let withdraw_manifest_hash = withdraw_proposal.binding().manifest_hash().to_owned();
    let (withdraw_pending, withdraw_outcome) = PersistentReviewChain::new()
        .apply(PersistentReviewEvent::Propose {
            proposal: withdraw_proposal,
        })
        .unwrap();
    let PersistentReviewOutcome::Proposed {
        review_id: withdraw_review_id,
        ..
    } = withdraw_outcome
    else {
        panic!("expected withdraw proposal")
    };
    let withdraw_event = PersistentReviewEvent::Withdraw {
        review_id: withdraw_review_id.clone(),
        intent_hash: withdraw_intent_hash,
        manifest_hash: withdraw_manifest_hash,
        observed_at_ms: 8_001,
    };
    let (withdrawn, withdraw_outcome) = withdraw_pending.apply(withdraw_event.clone()).unwrap();
    assert_eq!(
        withdraw_outcome,
        PersistentReviewOutcome::Withdrawn {
            review_id: withdraw_review_id.clone()
        }
    );
    assert_eq!(withdrawn.active_review_id(), None);
    assert_eq!(
        withdrawn.apply(withdraw_event).unwrap_err().code,
        ProtocolErrorCode::InvalidReviewTransition
    );

    let replacement = persistent_proposal("event:second", "second", 6_000);
    let replacement_intent_hash = replacement.binding().intent_hash().to_owned();
    let replacement_manifest_hash = replacement.binding().manifest_hash().to_owned();
    let (replaced, outcome) = pending
        .apply(PersistentReviewEvent::Propose {
            proposal: replacement,
        })
        .unwrap();
    let PersistentReviewOutcome::Proposed {
        review_id: second_review_id,
        replaced_review_id,
    } = outcome
    else {
        panic!("expected replacement proposal")
    };
    assert_eq!(
        replaced_review_id.as_deref(),
        Some(first_review_id.as_str())
    );
    assert_eq!(replaced.records()[0].status(), ReviewStatus::Withdrawn);
    assert_eq!(replaced.records()[1].status(), ReviewStatus::Pending);

    let before_expiry_error = replaced
        .apply(PersistentReviewEvent::Expire {
            review_id: second_review_id.clone(),
            intent_hash: replacement_intent_hash.clone(),
            manifest_hash: replacement_manifest_hash.clone(),
            observed_at_ms: 6_000 + REVIEW_LIFETIME_MS - 1,
        })
        .unwrap_err();
    assert_eq!(
        before_expiry_error.code,
        ProtocolErrorCode::InvalidReviewTransition
    );
    assert_eq!(before_expiry_error.field.as_deref(), Some("observed_at_ms"));

    let (expired, outcome) = replaced
        .apply(PersistentReviewEvent::Expire {
            review_id: second_review_id.clone(),
            intent_hash: replacement_intent_hash.clone(),
            manifest_hash: replacement_manifest_hash.clone(),
            observed_at_ms: 6_000 + REVIEW_LIFETIME_MS,
        })
        .unwrap();
    assert_eq!(
        outcome,
        PersistentReviewOutcome::Expired {
            review_id: second_review_id.clone()
        }
    );
    assert_eq!(expired.active_review_id(), None);
    assert_eq!(
        expired
            .apply(PersistentReviewEvent::Expire {
                review_id: second_review_id,
                intent_hash: replacement_intent_hash,
                manifest_hash: replacement_manifest_hash,
                observed_at_ms: 6_000 + REVIEW_LIFETIME_MS,
            })
            .unwrap_err()
            .code,
        ProtocolErrorCode::InvalidReviewTransition
    );
}
