use crate::{ProtocolError, ProtocolErrorCode};

pub fn map_legacy_action(kind: &str, debug_command: Option<&str>) -> Result<String, ProtocolError> {
    match kind {
        "ai:init" => Ok("agent.session.init".into()),
        "ai:ask" => Ok("agent.ask".into()),
        "launch" => Ok("app.launch".into()),
        "clear" => Ok("app.clear".into()),
        "send_streaming_end" => Ok("agent.response.completed".into()),
        "debug" => match debug_command {
            Some(command) if !command.is_empty() => Ok(format!("host.debug.{command}")),
            _ => Err(ProtocolError {
                code: ProtocolErrorCode::InvalidField,
                field: Some("debug_command".into()),
                detail: Some("debug command must not be empty".into()),
            }),
        },
        _ => Err(ProtocolError {
            code: ProtocolErrorCode::UnknownLegacyMessage,
            field: Some("kind".into()),
            detail: None,
        }),
    }
}
