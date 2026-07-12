use cfp_lite_core::{Envelope, PROTOCOL_V0_1, ProtocolErrorCode, negotiate_protocol};

fn valid_envelope() -> Envelope {
    serde_json::from_str(include_str!("fixtures/cfp_lite/envelope-valid.json")).unwrap()
}

#[test]
fn test_envelope_fixture_round_trips() {
    let raw = include_str!("fixtures/cfp_lite/envelope-valid.json");
    let envelope: Envelope = serde_json::from_str(raw).unwrap();
    envelope.validate().unwrap();
    let reparsed: Envelope =
        serde_json::from_str(&serde_json::to_string(&envelope).unwrap()).unwrap();
    assert_eq!(reparsed, envelope);
}

#[test]
fn test_envelope_rejects_unsupported_protocol() {
    let mut envelope = valid_envelope();
    envelope.protocol = "cfp-lite/9.9".into();
    assert_eq!(
        envelope.validate().unwrap_err().code,
        ProtocolErrorCode::UnsupportedProtocolVersion
    );
}

#[test]
fn test_envelope_unsupported_protocol_fixture_is_rejected() {
    let raw = include_str!("fixtures/cfp_lite/envelope-invalid-unsupported.json");
    let envelope: Envelope = serde_json::from_str(raw).unwrap();
    assert_eq!(
        envelope.validate().unwrap_err().code,
        ProtocolErrorCode::UnsupportedProtocolVersion
    );
}

#[test]
fn test_envelope_rejects_empty_identity_fields() {
    for field in ["event_id", "request_id", "app_id"] {
        let mut envelope = valid_envelope();
        match field {
            "event_id" => envelope.event_id.clear(),
            "request_id" => envelope.request_id.clear(),
            "app_id" => envelope.app_id.clear(),
            _ => unreachable!(),
        }

        let error = envelope.validate().unwrap_err();
        assert_eq!(error.code, ProtocolErrorCode::InvalidField);
        assert_eq!(error.field.as_deref(), Some(field));
    }
}

#[test]
fn test_envelope_validates_required_strings_in_field_order() {
    let mut envelope = valid_envelope();
    envelope.event_id.clear();
    envelope.request_id.clear();
    assert_eq!(
        envelope.validate().unwrap_err().field.as_deref(),
        Some("event_id")
    );

    envelope.event_id = "event-1".into();
    assert_eq!(
        envelope.validate().unwrap_err().field.as_deref(),
        Some("request_id")
    );

    envelope.request_id = "request-1".into();
    for field in ["app_id", "type", "action", "created_at"] {
        let mut candidate = envelope.clone();
        match field {
            "app_id" => candidate.app_id.clear(),
            "type" => candidate.event_type.clear(),
            "action" => candidate.action.clear(),
            "created_at" => candidate.created_at.clear(),
            _ => unreachable!(),
        }
        let error = candidate.validate().unwrap_err();
        assert_eq!(error.code, ProtocolErrorCode::InvalidField);
        assert_eq!(error.field.as_deref(), Some(field));
    }
}

#[test]
fn test_envelope_validates_claimed_actor_strings_in_field_order() {
    let mut envelope = valid_envelope();
    let actor = envelope.claimed_actor.as_mut().unwrap();
    actor.kind.clear();
    actor.id.clear();
    assert_eq!(
        envelope.validate().unwrap_err().field.as_deref(),
        Some("claimed_actor.kind")
    );

    envelope.claimed_actor.as_mut().unwrap().kind = "agent".into();
    assert_eq!(
        envelope.validate().unwrap_err().field.as_deref(),
        Some("claimed_actor.id")
    );
}

#[test]
fn test_version_negotiation_uses_local_preference_order() {
    let selected = negotiate_protocol(
        &["cfp-lite/0.2", PROTOCOL_V0_1],
        &[PROTOCOL_V0_1, "cfp-lite/0.2"],
    )
    .unwrap();
    assert_eq!(selected, "cfp-lite/0.2");
}

#[test]
fn test_version_negotiation_rejects_no_common_version() {
    let error = negotiate_protocol(&[PROTOCOL_V0_1], &["cfp-lite/1.0"]).unwrap_err();
    assert_eq!(error.code, ProtocolErrorCode::UnsupportedProtocolVersion);
}
