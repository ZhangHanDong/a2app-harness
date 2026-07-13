use cfp_lite_core::{
    AcceptedIngress, ClaimedActor, IngressAcceptance, Principal, ProtocolErrorCode, RawIngressItem,
    accept_ingress,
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
    match accept_ingress(principal(), raw).unwrap() {
        IngressAcceptance::Accepted(_) => panic!("expected rejected ingress"),
        IngressAcceptance::Rejected(rejection) => rejection,
    }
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

#[test]
fn test_ingress_accepts_with_transport_principal() {
    let transport_principal = principal();
    let accepted = accepted(raw_item(), transport_principal.clone());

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
        let error = accept_ingress(transport_principal, raw).unwrap_err();
        assert_eq!(error.code, ProtocolErrorCode::InvalidField);
        assert_eq!(error.field.as_deref(), Some(field));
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
