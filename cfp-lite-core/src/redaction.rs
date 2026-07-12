use serde::{Deserialize, Serialize};

use crate::{ProtocolError, ProtocolErrorCode};

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct ErrorMetadata {
    pub action: Option<String>,
    pub event_id: Option<String>,
    pub request_id: Option<String>,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct RedactedError {
    pub code: ProtocolErrorCode,
    pub field: Option<String>,
    pub action: Option<String>,
    pub event_id: Option<String>,
    pub request_id: Option<String>,
}

pub fn redact_error(
    error: &ProtocolError,
    metadata: &ErrorMetadata,
    _sensitive_detail: &str,
) -> RedactedError {
    RedactedError {
        code: error.code,
        field: error.field.clone(),
        action: metadata.action.clone(),
        event_id: metadata.event_id.clone(),
        request_id: metadata.request_id.clone(),
    }
}
