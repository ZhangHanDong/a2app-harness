use cfp_lite_core::{
    ActionRegistry, CapabilityManifest, ExecutionIntent, GateDecision, ParkDecision, Principal,
    ProtocolErrorCode, ReviewChain, ReviewEvent, ReviewOutcome, ReviewStatus, Scope, evaluate_gate,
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

fn assert_failed_transaction(
    chain: &ReviewChain,
    event: ReviewEvent,
    expected_code: ProtocolErrorCode,
) {
    let structural_before = chain.clone();
    let bytes_before = serde_json::to_vec(chain).unwrap();

    let result = chain.apply(event);

    let error = result.expect_err("failed transition must not produce a chain or outcome");
    assert_eq!(error.code, expected_code);
    assert_eq!(chain, &structural_before);
    assert_eq!(serde_json::to_vec(chain).unwrap(), bytes_before);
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
