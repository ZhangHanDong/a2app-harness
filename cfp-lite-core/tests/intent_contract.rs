use cfp_lite_core::{ExecutionIntent, ProtocolErrorCode, canonical_json};

fn is_lower_hex_hash(value: &str) -> bool {
    value.len() == 64
        && value
            .chars()
            .all(|character| character.is_ascii_digit() || ('a'..='f').contains(&character))
}

#[test]
fn test_execution_intent_hash_is_canonical() {
    const CANONICAL_PAYLOAD: &str = r#"{"a":{"x":null,"y":true},"z":[{"a":1,"b":2}]}"#;
    const PAYLOAD_HASH: &str = "f8f727276d7f4b52fa9572a0f810eee59041cc55a690d89cc688dab4250d5fc1";
    const INTENT_HASH: &str = "4b9240cd7d2ff8f7f0b07b341cb43af36bbac7e0efe6ac43296af45503df852a";

    let left_payload: serde_json::Value =
        serde_json::from_str(r#"{"z":[{"b":2,"a":1}],"a":{"y":true,"x":null}}"#).unwrap();
    let right_payload: serde_json::Value = serde_json::from_str(CANONICAL_PAYLOAD).unwrap();

    let left = ExecutionIntent::try_new("agent.ask", left_payload.clone()).unwrap();
    let right = ExecutionIntent::try_new("agent.ask", right_payload).unwrap();

    assert_eq!(canonical_json(&left_payload), CANONICAL_PAYLOAD);
    assert_eq!(left.payload_hash(), PAYLOAD_HASH);
    assert_eq!(left.intent_hash(), INTENT_HASH);
    assert_eq!(left.payload_hash(), right.payload_hash());
    assert_eq!(left.intent_hash(), right.intent_hash());
    assert!(is_lower_hex_hash(left.payload_hash()));
    assert!(is_lower_hex_hash(left.intent_hash()));
    left.validate_integrity().unwrap();
    right.validate_integrity().unwrap();
}

#[test]
fn test_execution_intent_hash_binds_action_and_payload() {
    let payload = serde_json::json!({"message": "hello", "options": [1, 2, 3]});
    let baseline = ExecutionIntent::try_new("agent.ask", payload.clone()).unwrap();
    let changed_action = ExecutionIntent::try_new("agent.reply", payload.clone()).unwrap();
    let changed_payload =
        ExecutionIntent::try_new("agent.ask", serde_json::json!({"message": "goodbye"})).unwrap();

    assert_eq!(baseline.action(), "agent.ask");
    assert_eq!(baseline.payload(), &payload);
    assert_ne!(baseline.intent_hash(), changed_action.intent_hash());
    assert_ne!(baseline.intent_hash(), changed_payload.intent_hash());
    assert_ne!(baseline.payload_hash(), changed_payload.payload_hash());
}

#[test]
fn test_execution_intent_rejects_invalid_input() {
    let empty_action =
        ExecutionIntent::try_new("", serde_json::json!({"message": "hello"})).unwrap_err();
    assert_eq!(empty_action.code, ProtocolErrorCode::InvalidField);
    assert_eq!(empty_action.field.as_deref(), Some("action"));

    let invalid_payload = ExecutionIntent::from_json_str("agent.ask", "{not-json").unwrap_err();
    assert_eq!(invalid_payload.code, ProtocolErrorCode::InvalidField);
    assert_eq!(invalid_payload.field.as_deref(), Some("payload"));
}
