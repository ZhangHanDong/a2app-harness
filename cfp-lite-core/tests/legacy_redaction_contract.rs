use cfp_lite_core::{
    ErrorMetadata, ProtocolError, ProtocolErrorCode, RedactedError, map_legacy_action, redact_error,
};

fn error() -> ProtocolError {
    ProtocolError {
        code: ProtocolErrorCode::InvalidField,
        field: Some("payload".into()),
        detail: Some("SECRET_STACK".into()),
    }
}

fn metadata() -> ErrorMetadata {
    ErrorMetadata {
        action: Some("agent.ask".into()),
        event_id: Some("event-1".into()),
        request_id: Some("request-1".into()),
    }
}

mod legacy_redaction {
    use super::*;

    #[test]
    fn test_legacy_mapping_is_exhaustive() {
        assert_eq!(
            map_legacy_action("ai:init", None).unwrap(),
            "agent.session.init"
        );
        assert_eq!(map_legacy_action("ai:ask", None).unwrap(), "agent.ask");
        assert_eq!(map_legacy_action("launch", None).unwrap(), "app.launch");
        assert_eq!(map_legacy_action("clear", None).unwrap(), "app.clear");
        assert_eq!(
            map_legacy_action("debug", Some("widget_snapshot")).unwrap(),
            "host.debug.widget_snapshot"
        );
        assert_eq!(
            map_legacy_action("send_streaming_end", None).unwrap(),
            "agent.response.completed"
        );
        assert_eq!(
            map_legacy_action("unknown", None).unwrap_err().code,
            ProtocolErrorCode::UnknownLegacyMessage
        );
    }

    #[test]
    fn test_debug_mapping_rejects_missing_or_empty_command() {
        for command in [None, Some("")] {
            let error = map_legacy_action("debug", command).unwrap_err();
            assert_eq!(error.code, ProtocolErrorCode::InvalidField);
            assert_eq!(error.field.as_deref(), Some("debug_command"));
        }
    }

    #[test]
    fn test_redacted_error_excludes_sensitive_values() {
        let redacted = redact_error(&error(), &metadata(), "SECRET_PAYLOAD SECRET_STACK");

        assert_eq!(
            redacted,
            RedactedError {
                code: ProtocolErrorCode::InvalidField,
                field: Some("payload".into()),
                action: Some("agent.ask".into()),
                event_id: Some("event-1".into()),
                request_id: Some("request-1".into()),
            }
        );

        let object = serde_json::to_value(&redacted).unwrap();
        assert_eq!(
            object,
            serde_json::json!({
                "code": "InvalidField",
                "field": "payload",
                "action": "agent.ask",
                "event_id": "event-1",
                "request_id": "request-1",
            })
        );

        let json = serde_json::to_string(&redacted).unwrap();
        assert!(!json.contains("SECRET_PAYLOAD"));
        assert!(!json.contains("SECRET_STACK"));
    }
}
