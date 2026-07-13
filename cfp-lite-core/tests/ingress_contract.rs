use cfp_lite_core::{
    AcceptedIngress, ClaimedActor, EventSink, IngressAcceptance, IngressOutcome,
    IngressProcessError, IngressProcessor, IngressSnapshotErrorCode, IngressState,
    IngressTerminalFact, Principal, ProtocolErrorCode, RawIngressItem, StoredIngressSnapshotV1,
    accept_ingress, plan_ingress,
};

const ID_LIMIT: usize = 128;
const ACTION_LIMIT: usize = 128;
const CREATED_AT_LIMIT: usize = 64;
const RAW_PAYLOAD_LIMIT: usize = 131_072;
const CANONICAL_PAYLOAD_LIMIT: usize = 65_536;
const JSON_DEPTH_LIMIT: usize = 32;

fn raw_item() -> RawIngressItem {
    RawIngressItem {
        protocol: "cfp-lite/0.1".into(),
        producer_id: "makepad-host".into(),
        producer_sequence: 1,
        ingress_id: "ingress-1".into(),
        request_id: "request-1".into(),
        app_id: "app:chat".into(),
        claimed_actor: Some(ClaimedActor {
            kind: "agent".into(),
            id: "forged-admin".into(),
        }),
        action: "agent.ask".into(),
        payload_json: r#"{"message":"hello"}"#.into(),
        created_at: "2026-07-13T00:00:00Z".into(),
    }
}

fn principal() -> Principal {
    Principal {
        id: "transport:makepad-host".into(),
    }
}

fn accepted(raw: RawIngressItem, principal: Principal) -> AcceptedIngress {
    match accept_ingress(principal, raw).unwrap() {
        IngressAcceptance::Accepted(accepted) => accepted,
        IngressAcceptance::Rejected(rejection) => {
            panic!("expected accepted ingress, got {rejection:?}")
        }
    }
}

fn rejected(raw: RawIngressItem) -> cfp_lite_core::IngressRejection {
    let transport_principal = principal();
    let stream_key = cfp_lite_core::IngressStreamKey {
        principal_id: transport_principal.id.clone(),
        producer_id: raw.producer_id.clone(),
    };
    let producer_id = raw.producer_id.clone();
    let producer_sequence = raw.producer_sequence;
    let ingress_id = raw.ingress_id.clone();
    let payload_json = raw.payload_json.clone();
    let transition = plan_ingress(
        &IngressState::default(),
        transport_principal.clone(),
        raw.clone(),
    )
    .expect("non-routing validation failures must be terminally bound");

    let rejection = match transition.outcomes.as_slice() {
        [
            IngressOutcome::Rejected {
                stream_key: actual_stream_key,
                producer_sequence: actual_sequence,
                ingress_id: actual_ingress_id,
                ack_cursor_after,
                code,
                field,
            },
        ] => {
            assert_eq!(actual_stream_key, &stream_key);
            assert_eq!(*actual_sequence, producer_sequence);
            assert_eq!(actual_ingress_id, &ingress_id);
            assert_eq!(*ack_cursor_after, 1);
            cfp_lite_core::IngressRejection {
                code: *code,
                field: field.clone(),
            }
        }
        outcomes => panic!("expected one exact terminal rejection, got {outcomes:?}"),
    };
    assert!(transition.accepted_batch.is_empty());
    assert_eq!(
        transition
            .next_state
            .ack_cursor(&transport_principal, &raw.producer_id),
        1
    );

    let state_bytes = serde_json::to_vec(&transition.next_state).unwrap();
    let state_json = String::from_utf8(state_bytes.clone()).unwrap();
    let encoded_payload = serde_json::to_string(&payload_json).unwrap();
    let escaped_payload = &encoded_payload[1..encoded_payload.len() - 1];
    assert!(
        !state_json.contains(escaped_payload),
        "rejected state persisted raw payload bytes"
    );
    if let Ok(payload) = serde_json::from_str::<serde_json::Value>(&payload_json) {
        fn assert_payload_strings_absent(state_json: &str, value: &serde_json::Value) {
            match value {
                serde_json::Value::String(value) if !value.is_empty() => assert!(
                    !state_json.contains(value),
                    "rejected state persisted payload content"
                ),
                serde_json::Value::Array(values) => {
                    for value in values {
                        assert_payload_strings_absent(state_json, value);
                    }
                }
                serde_json::Value::Object(values) => {
                    for value in values.values() {
                        assert_payload_strings_absent(state_json, value);
                    }
                }
                _ => {}
            }
        }
        assert_payload_strings_absent(&state_json, &payload);
    }

    let replay = plan_ingress(&transition.next_state, transport_principal.clone(), raw)
        .expect("exact replay of a terminal rejection must be classified");
    assert_eq!(
        replay.outcomes,
        vec![IngressOutcome::Duplicate {
            stream_key,
            producer_sequence,
            ingress_id,
            ack_cursor_after: 1,
        }]
    );
    assert!(replay.accepted_batch.is_empty());
    assert_eq!(serde_json::to_vec(&replay.next_state).unwrap(), state_bytes);
    assert_eq!(
        replay
            .next_state
            .ack_cursor(&transport_principal, &producer_id),
        1
    );

    rejection
}

fn assert_routing_header_error(
    raw: RawIngressItem,
    transport_principal: Principal,
    expected_field: &str,
) {
    let mut baseline = raw_item();
    baseline.producer_id = "baseline-producer".into();
    baseline.ingress_id = "baseline-ingress".into();
    let baseline_principal = Principal {
        id: "transport:baseline".into(),
    };
    let baseline_transition = plan_ingress(
        &IngressState::default(),
        baseline_principal.clone(),
        baseline,
    )
    .expect("baseline ingress must be accepted");
    assert_eq!(
        baseline_transition
            .next_state
            .ack_cursor(&baseline_principal, "baseline-producer"),
        1
    );
    let baseline_state = baseline_transition.next_state;
    let before = serde_json::to_vec(&baseline_state).unwrap();

    let error = plan_ingress(&baseline_state, transport_principal, raw).unwrap_err();
    assert_eq!(error.code, ProtocolErrorCode::InvalidField);
    assert_eq!(error.field.as_deref(), Some(expected_field));
    assert_eq!(serde_json::to_vec(&baseline_state).unwrap(), before);
}

fn utf8_at_limit(limit: usize) -> String {
    assert_eq!(limit % 2, 0);
    "é".repeat(limit / 2)
}

fn utf8_over_limit(limit: usize) -> String {
    format!("{}x", utf8_at_limit(limit))
}

fn nested_array_with_empty_array(outer_depth: usize) -> String {
    format!("{}[]{}", "[".repeat(outer_depth), "]".repeat(outer_depth))
}

fn nested_object(depth: usize) -> String {
    format!("{}0{}", r#"{"v":"#.repeat(depth), "}".repeat(depth))
}

#[derive(Default)]
struct RecordingSink {
    fail: bool,
    attempted_sequences: Vec<Vec<u64>>,
    committed_sequences: Vec<Vec<u64>>,
    attempted_batches: Vec<Vec<AcceptedIngress>>,
    committed_batches: Vec<Vec<AcceptedIngress>>,
    attempted_batch_bytes: Vec<Vec<u8>>,
    committed_batch_bytes: Vec<Vec<u8>>,
}

impl EventSink<&'static str> for RecordingSink {
    fn commit_batch(&mut self, batch: &[AcceptedIngress]) -> Result<(), &'static str> {
        let sequences = batch
            .iter()
            .map(|accepted| accepted.item().producer_sequence())
            .collect::<Vec<_>>();
        let bytes = serde_json::to_vec(batch).unwrap();
        self.attempted_sequences.push(sequences.clone());
        self.attempted_batches.push(batch.to_vec());
        self.attempted_batch_bytes.push(bytes.clone());
        if self.fail {
            return Err("sink failed");
        }
        self.committed_sequences.push(sequences);
        self.committed_batches.push(batch.to_vec());
        self.committed_batch_bytes.push(bytes);
        Ok(())
    }
}

fn with_sequence(sequence: u64, ingress_id: &str) -> RawIngressItem {
    let mut raw = raw_item();
    raw.producer_sequence = sequence;
    raw.ingress_id = ingress_id.into();
    raw.request_id = format!("request-{sequence}");
    raw
}

fn stream_key() -> cfp_lite_core::IngressStreamKey {
    cfp_lite_core::IngressStreamKey {
        principal_id: "transport:makepad-host".into(),
        producer_id: "makepad-host".into(),
    }
}

fn accepted_batch_bytes(items: impl IntoIterator<Item = RawIngressItem>) -> Vec<u8> {
    let accepted = items
        .into_iter()
        .map(|raw| accepted(raw, principal()))
        .collect::<Vec<_>>();
    serde_json::to_vec(&accepted).unwrap()
}

#[test]
fn test_ingress_state_snapshot_round_trip_and_redaction() {
    fn assert_restore_error(
        mut snapshot: cfp_lite_core::IngressStateSnapshotV1,
        expected_code: IngressSnapshotErrorCode,
        expected_field: &str,
        mutate: impl FnOnce(&mut cfp_lite_core::IngressStateSnapshotV1),
    ) {
        mutate(&mut snapshot);
        snapshot.recompute_checksum();
        let error = IngressState::try_from_snapshot(snapshot)
            .expect_err("mutated snapshot must fail closed");
        assert_eq!(error.code, expected_code);
        assert_eq!(error.field.as_deref(), Some(expected_field));
    }

    let mut terminal_one = with_sequence(1, "ingress-1");
    terminal_one.payload_json = r#"{"message":"TERMINAL_ACCEPTED_SECRET_1"}"#.into();
    terminal_one.claimed_actor = Some(ClaimedActor {
        kind: "agent".into(),
        id: "TERMINAL_ACCEPTED_ACTOR_SECRET_1".into(),
    });
    let first = plan_ingress(&IngressState::default(), principal(), terminal_one).unwrap();
    assert_eq!(first.accepted_batch.len(), 1);

    let mut pending_three = with_sequence(3, "ingress-3");
    pending_three.payload_json = r#"{"message":"PENDING_ACCEPTED_VALUE_3"}"#.into();
    pending_three.claimed_actor = Some(ClaimedActor {
        kind: "agent".into(),
        id: "PENDING_ACCEPTED_ACTOR_3".into(),
    });
    let buffered = plan_ingress(&first.next_state, principal(), pending_three).unwrap();
    assert_eq!(
        buffered.outcomes,
        vec![IngressOutcome::Buffered {
            stream_key: stream_key(),
            producer_sequence: 3,
            ingress_id: "ingress-3".into(),
            ack_cursor_after: 1,
        }]
    );

    let pending_rejected_secret = "BUFFERED_REJECTED_RAW_SECRET_4";
    let pending_rejected_actor_secret = "BUFFERED_REJECTED_ACTOR_SECRET_4";
    let pending_rejected_oversized = "BUFFERED_REJECTED_OVERSIZED_SECRET_4".repeat(5);
    let mut pending_rejected_four = with_sequence(4, "ingress-4");
    pending_rejected_four.request_id = pending_rejected_oversized.clone();
    pending_rejected_four.payload_json = format!(r#"{{"secret":"{pending_rejected_secret}""#);
    pending_rejected_four.claimed_actor = Some(ClaimedActor {
        kind: "agent".into(),
        id: pending_rejected_actor_secret.into(),
    });
    let buffered_rejected =
        plan_ingress(&buffered.next_state, principal(), pending_rejected_four).unwrap();
    assert!(matches!(
        buffered_rejected.outcomes.as_slice(),
        [IngressOutcome::Buffered {
            producer_sequence: 4,
            ack_cursor_after: 1,
            ..
        }]
    ));

    let snapshot = buffered_rejected.next_state.to_snapshot();
    let snapshot_bytes = serde_json::to_vec(&snapshot).unwrap();
    let snapshot_json = String::from_utf8(snapshot_bytes.clone()).unwrap();
    assert!(!snapshot_json.contains("TERMINAL_ACCEPTED_SECRET_1"));
    assert!(!snapshot_json.contains("TERMINAL_ACCEPTED_ACTOR_SECRET_1"));
    assert!(snapshot_json.contains("PENDING_ACCEPTED_VALUE_3"));
    assert!(snapshot_json.contains("PENDING_ACCEPTED_ACTOR_3"));
    assert!(!snapshot_json.contains(pending_rejected_secret));
    assert!(!snapshot_json.contains(pending_rejected_actor_secret));
    assert!(!snapshot_json.contains(&pending_rejected_oversized));

    let decoded: cfp_lite_core::IngressStateSnapshotV1 =
        serde_json::from_slice(&snapshot_bytes).unwrap();
    let restored = IngressState::try_from_snapshot(decoded).unwrap();
    assert_eq!(
        serde_json::to_vec(&restored).unwrap(),
        serde_json::to_vec(&buffered_rejected.next_state).unwrap()
    );
    assert_eq!(restored.ack_cursor(&principal(), "makepad-host"), 1);

    let oversized_secret = "OVERSIZED_REJECTED_SECRET_2".repeat(8);
    let rejected_payload_secret = "REJECTED_RAW_PAYLOAD_SECRET_2";
    let rejected_actor_secret = "REJECTED_CLAIMED_ACTOR_SECRET_2";
    let mut rejected_two = with_sequence(2, "ingress-2");
    rejected_two.request_id = oversized_secret.clone();
    rejected_two.payload_json = format!(r#"{{"secret":"{rejected_payload_secret}""#);
    rejected_two.claimed_actor = Some(ClaimedActor {
        kind: "agent".into(),
        id: rejected_actor_secret.into(),
    });

    let original_close = plan_ingress(
        &buffered_rejected.next_state,
        principal(),
        rejected_two.clone(),
    )
    .unwrap();
    let restored_close = plan_ingress(&restored, principal(), rejected_two).unwrap();
    assert_eq!(
        serde_json::to_vec(&original_close.outcomes).unwrap(),
        serde_json::to_vec(&restored_close.outcomes).unwrap()
    );
    assert_eq!(
        serde_json::to_vec(&original_close.accepted_batch).unwrap(),
        serde_json::to_vec(&restored_close.accepted_batch).unwrap()
    );
    assert_eq!(
        serde_json::to_vec(&original_close.terminal_facts).unwrap(),
        serde_json::to_vec(&restored_close.terminal_facts).unwrap()
    );
    assert_eq!(
        serde_json::to_vec(&original_close.next_state).unwrap(),
        serde_json::to_vec(&restored_close.next_state).unwrap()
    );
    assert_eq!(
        original_close
            .next_state
            .ack_cursor(&principal(), "makepad-host"),
        4
    );
    assert!(matches!(
        original_close.terminal_facts.as_slice(),
        [IngressTerminalFact::Rejected(rejected), IngressTerminalFact::Accepted(accepted), IngressTerminalFact::Rejected(buffered_rejected)]
            if rejected.producer_sequence == 2
                && rejected.ingress_id == "ingress-2"
                && rejected.request_id.is_none()
                && rejected.app_id.as_deref() == Some("app:chat")
                && rejected.action.as_deref() == Some("agent.ask")
                && rejected.created_at.as_deref() == Some("2026-07-13T00:00:00Z")
                && rejected.code == ProtocolErrorCode::InvalidField
                && rejected.field.as_deref() == Some("request_id")
                && accepted.item().producer_sequence() == 3
                && buffered_rejected.producer_sequence == 4
                && buffered_rejected.request_id.is_none()
                && buffered_rejected.code == ProtocolErrorCode::InvalidField
                && buffered_rejected.field.as_deref() == Some("request_id")
    ));

    let final_snapshot_json =
        serde_json::to_string(&original_close.next_state.to_snapshot()).unwrap();
    for secret in [
        oversized_secret.as_str(),
        rejected_payload_secret,
        rejected_actor_secret,
        pending_rejected_secret,
        pending_rejected_actor_secret,
        pending_rejected_oversized.as_str(),
        "PENDING_ACCEPTED_VALUE_3",
        "PENDING_ACCEPTED_ACTOR_3",
    ] {
        assert!(
            !final_snapshot_json.contains(secret),
            "terminal snapshot leaked {secret}"
        );
    }

    let mut wrong_schema = snapshot.clone();
    wrong_schema.schema_version += 1;
    wrong_schema.recompute_checksum();
    let error = IngressState::try_from_snapshot(wrong_schema).unwrap_err();
    assert_eq!(
        error.code,
        IngressSnapshotErrorCode::UnsupportedSchemaVersion
    );
    assert_eq!(error.field.as_deref(), Some("schema_version"));

    let mut wrong_checksum = snapshot.clone();
    wrong_checksum.state_checksum = "0".repeat(64);
    let error = IngressState::try_from_snapshot(wrong_checksum).unwrap_err();
    assert_eq!(error.code, IngressSnapshotErrorCode::InvalidChecksum);
    assert_eq!(error.field.as_deref(), Some("state_checksum"));

    let mut huge_cursor = snapshot.clone();
    huge_cursor
        .streams
        .get_mut("transport:makepad-host")
        .unwrap()
        .get_mut("makepad-host")
        .unwrap()
        .ack_cursor = u64::MAX;
    huge_cursor.recompute_checksum();
    let (finished_tx, finished_rx) = std::sync::mpsc::channel();
    std::thread::spawn(move || {
        let _ = finished_tx.send(IngressState::try_from_snapshot(huge_cursor));
    });
    let error = finished_rx
        .recv_timeout(std::time::Duration::from_secs(1))
        .expect("a tiny snapshot with a huge cursor must fail in bounded time")
        .expect_err("a cursor beyond the ordered terminal prefix must fail closed");
    assert_eq!(error.code, IngressSnapshotErrorCode::InvalidState);
    assert_eq!(error.field.as_deref(), Some("streams.ack_cursor"));

    assert_restore_error(
        snapshot.clone(),
        IngressSnapshotErrorCode::InvalidState,
        "streams.ack_cursor",
        |snapshot| {
            let entries = &mut snapshot
                .streams
                .get_mut("transport:makepad-host")
                .unwrap()
                .get_mut("makepad-host")
                .unwrap()
                .entries;
            let mut pending = entries.remove(&3).unwrap();
            let StoredIngressSnapshotV1::PendingAccepted { accepted, .. } = &mut pending else {
                panic!("expected pending accepted entry, got {pending:?}");
            };
            accepted.producer_sequence = 2;
            entries.insert(2, pending);
            snapshot
                .ingress_ids
                .get_mut("ingress-3")
                .unwrap()
                .producer_sequence = 2;
        },
    );
    assert_restore_error(
        snapshot.clone(),
        IngressSnapshotErrorCode::InvalidState,
        "streams.ack_cursor",
        |snapshot| {
            let entries = &mut snapshot
                .streams
                .get_mut("transport:makepad-host")
                .unwrap()
                .get_mut("makepad-host")
                .unwrap()
                .entries;
            let mut rejected = entries.remove(&4).unwrap();
            let StoredIngressSnapshotV1::Rejected(fact) = &mut rejected else {
                panic!("expected buffered rejected entry, got {rejected:?}");
            };
            fact.producer_sequence = 2;
            entries.insert(2, rejected);
            snapshot
                .ingress_ids
                .get_mut("ingress-4")
                .unwrap()
                .producer_sequence = 2;
        },
    );

    for (rejection_field, expected_error_field) in [
        ("request_id", "streams.entries.rejected.request_id"),
        ("app_id", "streams.entries.rejected.app_id"),
        ("action", "streams.entries.rejected.action"),
        ("created_at", "streams.entries.rejected.created_at"),
    ] {
        assert_restore_error(
            snapshot.clone(),
            IngressSnapshotErrorCode::InvalidState,
            expected_error_field,
            |snapshot| {
                let entry = snapshot
                    .streams
                    .get_mut("transport:makepad-host")
                    .unwrap()
                    .get_mut("makepad-host")
                    .unwrap()
                    .entries
                    .get_mut(&4)
                    .unwrap();
                let StoredIngressSnapshotV1::Rejected(fact) = entry else {
                    panic!("expected buffered rejected entry, got {entry:?}");
                };
                fact.field = Some(rejection_field.into());
                match rejection_field {
                    "request_id" => fact.request_id = Some("impossible-safe-request".into()),
                    "app_id" => fact.app_id = Some("impossible-safe-app".into()),
                    "action" => fact.action = Some("impossible.safe.action".into()),
                    "created_at" => fact.created_at = Some("impossible-safe-time".into()),
                    _ => unreachable!(),
                }
            },
        );
    }

    assert_restore_error(
        snapshot.clone(),
        IngressSnapshotErrorCode::InvalidState,
        "streams.principal_id",
        |snapshot| {
            let producers = snapshot.streams.remove("transport:makepad-host").unwrap();
            snapshot.streams.insert("transport:other".into(), producers);
        },
    );
    assert_restore_error(
        snapshot.clone(),
        IngressSnapshotErrorCode::InvalidState,
        "streams.producer_id",
        |snapshot| {
            let producers = snapshot.streams.get_mut("transport:makepad-host").unwrap();
            let stream = producers.remove("makepad-host").unwrap();
            producers.insert("other-producer".into(), stream);
        },
    );
    assert_restore_error(
        snapshot.clone(),
        IngressSnapshotErrorCode::InvalidState,
        "streams.entries.producer_sequence",
        |snapshot| {
            let entries = &mut snapshot
                .streams
                .get_mut("transport:makepad-host")
                .unwrap()
                .get_mut("makepad-host")
                .unwrap()
                .entries;
            let entry = entries.remove(&3).unwrap();
            entries.insert(4, entry);
        },
    );
    assert_restore_error(
        snapshot.clone(),
        IngressSnapshotErrorCode::InvalidState,
        "ingress_ids.binding",
        |snapshot| {
            snapshot
                .ingress_ids
                .get_mut("ingress-3")
                .unwrap()
                .producer_sequence = 4
        },
    );
    assert_restore_error(
        snapshot.clone(),
        IngressSnapshotErrorCode::InvalidState,
        "streams.ack_cursor",
        |snapshot| {
            snapshot
                .streams
                .get_mut("transport:makepad-host")
                .unwrap()
                .get_mut("makepad-host")
                .unwrap()
                .ack_cursor = 2;
        },
    );
    assert_restore_error(
        snapshot.clone(),
        IngressSnapshotErrorCode::InvalidState,
        "ingress_ids.fingerprint",
        |snapshot| match snapshot
            .streams
            .get_mut("transport:makepad-host")
            .unwrap()
            .get_mut("makepad-host")
            .unwrap()
            .entries
            .get_mut(&3)
            .unwrap()
        {
            StoredIngressSnapshotV1::PendingAccepted { fingerprint, .. } => {
                *fingerprint = "f".repeat(64)
            }
            entry => panic!("expected pending accepted entry, got {entry:?}"),
        },
    );
    assert_restore_error(
        snapshot.clone(),
        IngressSnapshotErrorCode::InvalidState,
        "streams.entries.accepted.principal",
        |snapshot| match snapshot
            .streams
            .get_mut("transport:makepad-host")
            .unwrap()
            .get_mut("makepad-host")
            .unwrap()
            .entries
            .get_mut(&3)
            .unwrap()
        {
            StoredIngressSnapshotV1::PendingAccepted { accepted, .. } => {
                accepted.principal_id = "transport:other".into()
            }
            entry => panic!("expected pending accepted entry, got {entry:?}"),
        },
    );
    assert_restore_error(
        snapshot,
        IngressSnapshotErrorCode::InvalidState,
        "streams.entries.accepted.intent_hash",
        |snapshot| match snapshot
            .streams
            .get_mut("transport:makepad-host")
            .unwrap()
            .get_mut("makepad-host")
            .unwrap()
            .entries
            .get_mut(&3)
            .unwrap()
        {
            StoredIngressSnapshotV1::PendingAccepted { accepted, .. } => {
                accepted.intent_hash = "0".repeat(64)
            }
            entry => panic!("expected pending accepted entry, got {entry:?}"),
        },
    );
}

#[test]
fn test_ingress_duplicate_and_conflict_are_not_redelivered() {
    let original = with_sequence(1, "ingress-1");
    let mut processor = IngressProcessor::new(RecordingSink::default());

    let accepted = processor
        .process(principal(), original.clone())
        .expect("first delivery must succeed");
    assert_eq!(
        accepted,
        vec![IngressOutcome::Accepted {
            stream_key: stream_key(),
            producer_sequence: 1,
            ingress_id: "ingress-1".into(),
            ack_cursor_after: 1,
        }]
    );

    let duplicate = processor
        .process(principal(), original.clone())
        .expect("exact replay must be classified");
    assert_eq!(
        duplicate,
        vec![IngressOutcome::Duplicate {
            stream_key: stream_key(),
            producer_sequence: 1,
            ingress_id: "ingress-1".into(),
            ack_cursor_after: 1,
        }]
    );

    let mut payload_conflict = original.clone();
    payload_conflict.payload_json = r#"{"message":"changed"}"#.into();
    let payload_conflict = processor
        .process(principal(), payload_conflict)
        .expect("full raw fingerprint mismatch must conflict");
    assert_eq!(
        payload_conflict,
        vec![IngressOutcome::Conflict {
            stream_key: stream_key(),
            producer_sequence: 1,
            ingress_id: "ingress-1".into(),
            ack_cursor_after: 1,
            code: ProtocolErrorCode::InvalidField,
            field: Some("ingress_id".into()),
        }]
    );

    let position_conflict = processor
        .process(principal(), with_sequence(1, "different-ingress"))
        .expect("position conflict must be classified");
    assert_eq!(
        position_conflict,
        vec![IngressOutcome::Conflict {
            stream_key: stream_key(),
            producer_sequence: 1,
            ingress_id: "different-ingress".into(),
            ack_cursor_after: 1,
            code: ProtocolErrorCode::InvalidField,
            field: Some("producer_sequence".into()),
        }]
    );

    let mut id_conflict = original;
    id_conflict.producer_sequence = 2;
    id_conflict.request_id = "changed-request".into();
    let id_conflict = processor
        .process(principal(), id_conflict)
        .expect("ingress-id conflict must be classified");
    assert_eq!(
        id_conflict,
        vec![IngressOutcome::Conflict {
            stream_key: stream_key(),
            producer_sequence: 2,
            ingress_id: "ingress-1".into(),
            ack_cursor_after: 1,
            code: ProtocolErrorCode::InvalidField,
            field: Some("ingress_id".into()),
        }]
    );

    let principal_conflict = processor
        .process(
            Principal {
                id: "transport:another-producer".into(),
            },
            with_sequence(1, "ingress-1"),
        )
        .expect("principal conflict must be classified");
    assert_eq!(
        principal_conflict,
        vec![IngressOutcome::Conflict {
            stream_key: cfp_lite_core::IngressStreamKey {
                principal_id: "transport:another-producer".into(),
                producer_id: "makepad-host".into(),
            },
            producer_sequence: 1,
            ingress_id: "ingress-1".into(),
            ack_cursor_after: 0,
            code: ProtocolErrorCode::InvalidField,
            field: Some("ingress_id".into()),
        }]
    );

    assert_eq!(processor.sink().attempted_sequences, vec![vec![1]]);
    assert_eq!(processor.sink().committed_sequences, vec![vec![1]]);
    let expected = accepted_batch_bytes([with_sequence(1, "ingress-1")]);
    assert_eq!(
        processor.sink().attempted_batch_bytes,
        vec![expected.clone()]
    );
    assert_eq!(processor.sink().committed_batch_bytes, vec![expected]);
}

#[test]
fn test_ingress_out_of_order_ack_progression() {
    let mut processor = IngressProcessor::new(RecordingSink::default());

    let buffered = processor
        .process(principal(), with_sequence(3, "ingress-3"))
        .unwrap();
    assert_eq!(
        buffered,
        vec![IngressOutcome::Buffered {
            stream_key: stream_key(),
            producer_sequence: 3,
            ingress_id: "ingress-3".into(),
            ack_cursor_after: 0,
        }]
    );
    let buffered_duplicate = processor
        .process(principal(), with_sequence(3, "ingress-3"))
        .unwrap();
    assert_eq!(
        buffered_duplicate,
        vec![IngressOutcome::Duplicate {
            stream_key: stream_key(),
            producer_sequence: 3,
            ingress_id: "ingress-3".into(),
            ack_cursor_after: 0,
        }]
    );
    assert_eq!(
        processor.state().ack_cursor(&principal(), "makepad-host"),
        0
    );

    let first = processor
        .process(principal(), with_sequence(1, "ingress-1"))
        .unwrap();
    assert_eq!(
        first,
        vec![IngressOutcome::Accepted {
            stream_key: stream_key(),
            producer_sequence: 1,
            ingress_id: "ingress-1".into(),
            ack_cursor_after: 1,
        }]
    );
    assert_eq!(
        processor.state().ack_cursor(&principal(), "makepad-host"),
        1
    );
    assert_eq!(processor.sink().committed_sequences, vec![vec![1]]);

    let mut rejected_second = with_sequence(2, "ingress-2");
    rejected_second.payload_json = "{private-invalid-json".into();
    let gap_close = processor.process(principal(), rejected_second).unwrap();
    assert_eq!(
        gap_close,
        vec![
            IngressOutcome::Rejected {
                stream_key: stream_key(),
                producer_sequence: 2,
                ingress_id: "ingress-2".into(),
                ack_cursor_after: 2,
                code: ProtocolErrorCode::InvalidField,
                field: Some("payload".into()),
            },
            IngressOutcome::Accepted {
                stream_key: stream_key(),
                producer_sequence: 3,
                ingress_id: "ingress-3".into(),
                ack_cursor_after: 3,
            },
        ]
    );
    assert_eq!(
        processor.state().ack_cursor(&principal(), "makepad-host"),
        3
    );
    assert_eq!(processor.sink().committed_sequences, vec![vec![1], vec![3]]);

    let mut rejected_future = with_sequence(5, "ingress-5");
    rejected_future.action = "bad action".into();
    let buffered_rejection = processor
        .process(principal(), rejected_future.clone())
        .unwrap();
    assert_eq!(
        buffered_rejection,
        vec![IngressOutcome::Buffered {
            stream_key: stream_key(),
            producer_sequence: 5,
            ingress_id: "ingress-5".into(),
            ack_cursor_after: 3,
        }]
    );
    let rejected_duplicate = processor.process(principal(), rejected_future).unwrap();
    assert_eq!(
        rejected_duplicate,
        vec![IngressOutcome::Duplicate {
            stream_key: stream_key(),
            producer_sequence: 5,
            ingress_id: "ingress-5".into(),
            ack_cursor_after: 3,
        }]
    );
    let close_rejected_gap = processor
        .process(principal(), with_sequence(4, "ingress-4"))
        .unwrap();
    assert_eq!(
        close_rejected_gap,
        vec![
            IngressOutcome::Accepted {
                stream_key: stream_key(),
                producer_sequence: 4,
                ingress_id: "ingress-4".into(),
                ack_cursor_after: 4,
            },
            IngressOutcome::Rejected {
                stream_key: stream_key(),
                producer_sequence: 5,
                ingress_id: "ingress-5".into(),
                ack_cursor_after: 5,
                code: ProtocolErrorCode::InvalidField,
                field: Some("action".into()),
            },
        ]
    );
    let future_rejection_count = buffered_rejection
        .iter()
        .chain(rejected_duplicate.iter())
        .chain(close_rejected_gap.iter())
        .filter(|outcome| matches!(outcome, IngressOutcome::Rejected { .. }))
        .count();
    assert_eq!(future_rejection_count, 1);
}

#[test]
fn test_ingress_sink_failure_is_transactional() {
    let mut processor = IngressProcessor::new(RecordingSink::default());
    processor
        .process(principal(), with_sequence(2, "ingress-2"))
        .unwrap();
    processor
        .process(principal(), with_sequence(3, "ingress-3"))
        .unwrap();
    let before = serde_json::to_vec(processor.state()).unwrap();

    processor.sink_mut().fail = true;
    let error = processor
        .process(principal(), with_sequence(1, "ingress-1"))
        .unwrap_err();
    assert_eq!(error, IngressProcessError::Sink("sink failed"));
    assert_eq!(serde_json::to_vec(processor.state()).unwrap(), before);
    assert_eq!(processor.sink().attempted_sequences, vec![vec![1, 2, 3]]);
    let expected_batch = accepted_batch_bytes([
        with_sequence(1, "ingress-1"),
        with_sequence(2, "ingress-2"),
        with_sequence(3, "ingress-3"),
    ]);
    assert_eq!(
        processor.sink().attempted_batch_bytes,
        vec![expected_batch.clone()]
    );
    assert!(processor.sink().committed_sequences.is_empty());
    assert!(processor.sink().committed_batch_bytes.is_empty());

    processor.sink_mut().fail = false;
    let retry = processor
        .process(principal(), with_sequence(1, "ingress-1"))
        .unwrap();
    assert_eq!(
        retry,
        vec![
            IngressOutcome::Accepted {
                stream_key: stream_key(),
                producer_sequence: 1,
                ingress_id: "ingress-1".into(),
                ack_cursor_after: 1,
            },
            IngressOutcome::Accepted {
                stream_key: stream_key(),
                producer_sequence: 2,
                ingress_id: "ingress-2".into(),
                ack_cursor_after: 2,
            },
            IngressOutcome::Accepted {
                stream_key: stream_key(),
                producer_sequence: 3,
                ingress_id: "ingress-3".into(),
                ack_cursor_after: 3,
            },
        ]
    );
    assert_eq!(
        processor.state().ack_cursor(&principal(), "makepad-host"),
        3
    );
    assert_eq!(processor.sink().committed_sequences, vec![vec![1, 2, 3]]);
    assert_eq!(processor.sink().committed_batch_bytes, vec![expected_batch]);
}

#[test]
fn test_ingress_replay_is_deterministic() {
    fn replay() -> (
        IngressState,
        Vec<IngressOutcome>,
        Vec<Vec<AcceptedIngress>>,
        Vec<Vec<u64>>,
    ) {
        let mut state = IngressState::default();
        let mut outcomes = Vec::new();
        let mut accepted_batches = Vec::new();
        let mut sink_values = Vec::new();
        let mut items = vec![
            with_sequence(3, "ingress-3"),
            with_sequence(2, "ingress-2"),
            with_sequence(1, "ingress-1"),
            with_sequence(3, "ingress-3"),
        ];
        let mut conflict = with_sequence(4, "ingress-3");
        conflict.request_id = "conflicting-request".into();
        items.push(conflict);
        for mut raw in items {
            if raw.producer_sequence == 2 {
                raw.payload_json = r#"{"secret":"DO_NOT_PERSIST_84f2""#.into();
            }
            let transition = plan_ingress(&state, principal(), raw).unwrap();
            sink_values.push(
                transition
                    .accepted_batch
                    .iter()
                    .map(|accepted| accepted.item().producer_sequence())
                    .collect(),
            );
            accepted_batches.push(transition.accepted_batch.clone());
            state = transition.next_state;
            outcomes.extend(transition.outcomes);
        }
        (state, outcomes, accepted_batches, sink_values)
    }

    let (first_state, first_outcomes, first_batches, first_sink_values) = replay();
    let (second_state, second_outcomes, second_batches, second_sink_values) = replay();
    let first_state_bytes = serde_json::to_vec(&first_state).unwrap();
    let second_state_bytes = serde_json::to_vec(&second_state).unwrap();
    assert_eq!(first_state_bytes, second_state_bytes);
    assert_eq!(
        serde_json::to_vec(&first_outcomes).unwrap(),
        serde_json::to_vec(&second_outcomes).unwrap()
    );
    assert_eq!(
        serde_json::to_vec(&first_batches).unwrap(),
        serde_json::to_vec(&second_batches).unwrap()
    );
    assert_eq!(
        serde_json::to_vec(&first_sink_values).unwrap(),
        serde_json::to_vec(&second_sink_values).unwrap()
    );
    assert_eq!(
        first_outcomes,
        vec![
            IngressOutcome::Buffered {
                stream_key: stream_key(),
                producer_sequence: 3,
                ingress_id: "ingress-3".into(),
                ack_cursor_after: 0,
            },
            IngressOutcome::Buffered {
                stream_key: stream_key(),
                producer_sequence: 2,
                ingress_id: "ingress-2".into(),
                ack_cursor_after: 0,
            },
            IngressOutcome::Accepted {
                stream_key: stream_key(),
                producer_sequence: 1,
                ingress_id: "ingress-1".into(),
                ack_cursor_after: 1,
            },
            IngressOutcome::Rejected {
                stream_key: stream_key(),
                producer_sequence: 2,
                ingress_id: "ingress-2".into(),
                ack_cursor_after: 2,
                code: ProtocolErrorCode::InvalidField,
                field: Some("payload".into()),
            },
            IngressOutcome::Accepted {
                stream_key: stream_key(),
                producer_sequence: 3,
                ingress_id: "ingress-3".into(),
                ack_cursor_after: 3,
            },
            IngressOutcome::Duplicate {
                stream_key: stream_key(),
                producer_sequence: 3,
                ingress_id: "ingress-3".into(),
                ack_cursor_after: 3,
            },
            IngressOutcome::Conflict {
                stream_key: stream_key(),
                producer_sequence: 4,
                ingress_id: "ingress-3".into(),
                ack_cursor_after: 3,
                code: ProtocolErrorCode::InvalidField,
                field: Some("ingress_id".into()),
            },
        ]
    );
    assert_eq!(
        first_sink_values,
        vec![vec![], vec![], vec![1, 3], vec![], vec![]]
    );
    assert_eq!(
        serde_json::to_vec(&first_batches[2]).unwrap(),
        accepted_batch_bytes([with_sequence(1, "ingress-1"), with_sequence(3, "ingress-3"),])
    );
    assert!(
        first_batches
            .iter()
            .enumerate()
            .all(|(index, batch)| index == 2 || batch.is_empty())
    );
    assert!(
        !String::from_utf8(first_state_bytes)
            .unwrap()
            .contains("DO_NOT_PERSIST_84f2")
    );
    assert_eq!(first_state.ack_cursor(&principal(), "makepad-host"), 3);
}

#[test]
fn test_ingress_accepts_with_transport_principal() {
    let transport_principal = principal();
    let raw = raw_item();
    let expected_batch = vec![accepted(raw.clone(), transport_principal.clone())];
    let expected_batch_bytes = serde_json::to_vec(&expected_batch).unwrap();
    let mut processor = IngressProcessor::new(RecordingSink::default());

    let outcomes = processor
        .process(transport_principal.clone(), raw)
        .expect("first principal-bound delivery must succeed");
    assert_eq!(
        outcomes,
        vec![IngressOutcome::Accepted {
            stream_key: stream_key(),
            producer_sequence: 1,
            ingress_id: "ingress-1".into(),
            ack_cursor_after: 1,
        }]
    );
    assert_eq!(
        processor
            .state()
            .ack_cursor(&transport_principal, "makepad-host"),
        1
    );
    assert_eq!(processor.sink().attempted_sequences, vec![vec![1]]);
    assert_eq!(processor.sink().committed_sequences, vec![vec![1]]);
    assert_eq!(
        processor.sink().attempted_batches,
        vec![expected_batch.clone()]
    );
    assert_eq!(processor.sink().committed_batches, vec![expected_batch]);
    assert_eq!(
        processor.sink().attempted_batch_bytes,
        vec![expected_batch_bytes.clone()]
    );
    assert_eq!(
        processor.sink().committed_batch_bytes,
        vec![expected_batch_bytes]
    );

    let accepted = &processor.sink().committed_batches[0][0];

    assert_eq!(accepted.principal(), &transport_principal);
    assert_eq!(accepted.stream_key().principal_id, transport_principal.id);
    assert_eq!(accepted.stream_key().producer_id, "makepad-host");
    assert_eq!(accepted.item().producer_sequence(), 1);
    assert_eq!(accepted.item().ingress_id(), "ingress-1");
    assert_eq!(accepted.item().claimed_actor().unwrap().id, "forged-admin");
    assert_eq!(accepted.intent().action(), "agent.ask");
    assert_eq!(
        accepted.intent().payload(),
        &serde_json::json!({"message": "hello"})
    );
    accepted.intent().validate_integrity().unwrap();
}

#[test]
fn test_ingress_limits_and_action_grammar() {
    let exact_id = utf8_at_limit(ID_LIMIT);
    let exact_action = "A".repeat(ACTION_LIMIT);
    let exact_created_at = utf8_at_limit(CREATED_AT_LIMIT);

    let mut exact = raw_item();
    exact.producer_id = exact_id.clone();
    exact.ingress_id = exact_id.clone();
    exact.request_id = exact_id.clone();
    exact.app_id = exact_id.clone();
    exact.claimed_actor = Some(ClaimedActor {
        kind: exact_id.clone(),
        id: exact_id.clone(),
    });
    exact.action = exact_action;
    exact.created_at = exact_created_at;
    accepted(
        exact,
        Principal {
            id: exact_id.clone(),
        },
    );

    for (field, raw) in [
        ("request_id", {
            let mut raw = raw_item();
            raw.request_id = utf8_over_limit(ID_LIMIT);
            raw
        }),
        ("app_id", {
            let mut raw = raw_item();
            raw.app_id = utf8_over_limit(ID_LIMIT);
            raw
        }),
        ("claimed_actor.kind", {
            let mut raw = raw_item();
            raw.claimed_actor.as_mut().unwrap().kind = utf8_over_limit(ID_LIMIT);
            raw
        }),
        ("claimed_actor.id", {
            let mut raw = raw_item();
            raw.claimed_actor.as_mut().unwrap().id = utf8_over_limit(ID_LIMIT);
            raw
        }),
        ("action", {
            let mut raw = raw_item();
            raw.action = "a".repeat(ACTION_LIMIT + 1);
            raw
        }),
        ("created_at", {
            let mut raw = raw_item();
            raw.created_at = utf8_over_limit(CREATED_AT_LIMIT);
            raw
        }),
    ] {
        let rejection = rejected(raw);
        assert_eq!(rejection.code, ProtocolErrorCode::InvalidField);
        assert_eq!(rejection.field.as_deref(), Some(field));
    }

    for (field, raw, transport_principal) in [
        ("principal.id", raw_item(), Principal { id: String::new() }),
        (
            "principal.id",
            raw_item(),
            Principal {
                id: utf8_over_limit(ID_LIMIT),
            },
        ),
        (
            "producer_id",
            {
                let mut raw = raw_item();
                raw.producer_id.clear();
                raw
            },
            principal(),
        ),
        (
            "producer_id",
            {
                let mut raw = raw_item();
                raw.producer_id = utf8_over_limit(ID_LIMIT);
                raw
            },
            principal(),
        ),
        (
            "producer_sequence",
            {
                let mut raw = raw_item();
                raw.producer_sequence = 0;
                raw
            },
            principal(),
        ),
        (
            "ingress_id",
            {
                let mut raw = raw_item();
                raw.ingress_id.clear();
                raw
            },
            principal(),
        ),
        (
            "ingress_id",
            {
                let mut raw = raw_item();
                raw.ingress_id = utf8_over_limit(ID_LIMIT);
                raw
            },
            principal(),
        ),
    ] {
        assert_routing_header_error(raw, transport_principal, field);
    }

    for (field, raw) in [
        ("request_id", {
            let mut raw = raw_item();
            raw.request_id.clear();
            raw
        }),
        ("app_id", {
            let mut raw = raw_item();
            raw.app_id.clear();
            raw
        }),
        ("claimed_actor.kind", {
            let mut raw = raw_item();
            raw.claimed_actor.as_mut().unwrap().kind.clear();
            raw
        }),
        ("claimed_actor.id", {
            let mut raw = raw_item();
            raw.claimed_actor.as_mut().unwrap().id.clear();
            raw
        }),
        ("created_at", {
            let mut raw = raw_item();
            raw.created_at.clear();
            raw
        }),
    ] {
        let rejection = rejected(raw);
        assert_eq!(rejection.code, ProtocolErrorCode::InvalidField);
        assert_eq!(rejection.field.as_deref(), Some(field));
    }

    let mut invalid_protocol = raw_item();
    invalid_protocol.protocol = "cfp-lite/9.9".into();
    let rejection = rejected(invalid_protocol);
    assert_eq!(
        rejection.code,
        ProtocolErrorCode::UnsupportedProtocolVersion
    );
    assert_eq!(rejection.field.as_deref(), Some("protocol"));

    let duplicate_keys = r#"{"secret":"first","secret":"second"}"#;
    let raw_at_limit = format!(
        "{duplicate_keys}{}",
        " ".repeat(RAW_PAYLOAD_LIMIT - duplicate_keys.len())
    );
    let mut raw = raw_item();
    raw.payload_json = raw_at_limit;
    let accepted_duplicate = accepted(raw, principal());
    assert_eq!(accepted_duplicate.item().payload()["secret"], "second");

    let mut raw_over_limit = raw_item();
    raw_over_limit.payload_json = format!(
        "{duplicate_keys}{}",
        " ".repeat(RAW_PAYLOAD_LIMIT + 1 - duplicate_keys.len())
    );
    let rejection = rejected(raw_over_limit);
    assert_eq!(rejection.code, ProtocolErrorCode::InvalidField);
    assert_eq!(rejection.field.as_deref(), Some("payload"));

    let mut canonical_at_limit = raw_item();
    canonical_at_limit.payload_json =
        format!(r#""{}""#, "é".repeat((CANONICAL_PAYLOAD_LIMIT - 2) / 2));
    accepted(canonical_at_limit, principal());

    let mut canonical_over_limit = raw_item();
    canonical_over_limit.payload_json =
        format!(r#""{}x""#, "é".repeat((CANONICAL_PAYLOAD_LIMIT - 2) / 2));
    let rejection = rejected(canonical_over_limit);
    assert_eq!(rejection.code, ProtocolErrorCode::InvalidField);
    assert_eq!(rejection.field.as_deref(), Some("payload"));

    for empty_container in ["[]", "{}"] {
        let mut raw = raw_item();
        raw.payload_json = empty_container.into();
        accepted(raw, principal());
    }

    let mut empty_array_at_limit = raw_item();
    empty_array_at_limit.payload_json = nested_array_with_empty_array(JSON_DEPTH_LIMIT - 1);
    accepted(empty_array_at_limit, principal());

    let mut empty_array_over_limit = raw_item();
    empty_array_over_limit.payload_json = nested_array_with_empty_array(JSON_DEPTH_LIMIT);
    let rejection = rejected(empty_array_over_limit);
    assert_eq!(rejection.code, ProtocolErrorCode::InvalidField);
    assert_eq!(rejection.field.as_deref(), Some("payload"));

    let nested = |depth: usize| format!("{}0{}", "[".repeat(depth), "]".repeat(depth));
    let mut depth_at_limit = raw_item();
    depth_at_limit.payload_json = nested(JSON_DEPTH_LIMIT);
    accepted(depth_at_limit, principal());

    let mut depth_over_limit = raw_item();
    depth_over_limit.payload_json = nested(JSON_DEPTH_LIMIT + 1);
    let rejection = rejected(depth_over_limit);
    assert_eq!(rejection.code, ProtocolErrorCode::InvalidField);
    assert_eq!(rejection.field.as_deref(), Some("payload"));

    let mut object_at_limit = raw_item();
    object_at_limit.payload_json = nested_object(JSON_DEPTH_LIMIT);
    accepted(object_at_limit, principal());

    let mut object_over_limit = raw_item();
    object_over_limit.payload_json = nested_object(JSON_DEPTH_LIMIT + 1);
    let rejection = rejected(object_over_limit);
    assert_eq!(rejection.code, ProtocolErrorCode::InvalidField);
    assert_eq!(rejection.field.as_deref(), Some("payload"));

    let sensitive_payload = "DO_NOT_ECHO_THIS_SECRET_7f21";
    let mut malformed = raw_item();
    malformed.payload_json = format!(r#"{{"token":"{sensitive_payload}""#);
    let validation_error = malformed.clone().validate().unwrap_err();
    assert!(
        !validation_error
            .detail
            .as_deref()
            .unwrap_or_default()
            .contains(sensitive_payload)
    );
    let rejection = rejected(malformed);
    assert!(!format!("{rejection:?}").contains(sensitive_payload));

    for valid_action in ["Agent.ASK", "9-_A.z", "agent.ask-v2"] {
        let mut raw = raw_item();
        raw.action = valid_action.into();
        accepted(raw, principal());
    }

    for invalid_action in [
        "",
        ".agent",
        "agent.",
        "agent..ask",
        "agent.*",
        "agent ask",
        "agent/ask",
        "智能.ask",
    ] {
        let mut raw = raw_item();
        raw.action = invalid_action.into();
        let rejection = rejected(raw);
        assert_eq!(rejection.code, ProtocolErrorCode::InvalidField);
        assert_eq!(rejection.field.as_deref(), Some("action"));
    }
}
