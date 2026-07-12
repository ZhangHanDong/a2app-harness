use std::collections::{BTreeMap, BTreeSet};

use serde::{Deserialize, Serialize};

use crate::{ProtocolError, ProtocolErrorCode};

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub enum PermissionLevel {
    ReadOnly,
    RequiresConfirmation,
    AutoExecutable,
    Forbidden,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct CapabilityRule {
    pub permission: PermissionLevel,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct CapabilityManifest {
    pub manifest_version: String,
    pub actions: BTreeMap<String, CapabilityRule>,
}

#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct ActionRegistry {
    actions: BTreeSet<String>,
}

impl ActionRegistry {
    pub fn new<I, S>(actions: I) -> Self
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        Self {
            actions: actions.into_iter().map(Into::into).collect(),
        }
    }
}

impl CapabilityManifest {
    pub fn validate(&self) -> Result<(), ProtocolError> {
        if self.manifest_version.is_empty() {
            return Err(invalid_manifest("manifest_version"));
        }

        for action in self.actions.keys() {
            if action.is_empty() || !valid_action_pattern(action) {
                return Err(invalid_manifest("actions"));
            }
        }

        Ok(())
    }

    pub fn permission_for(
        &self,
        registry: &ActionRegistry,
        action: &str,
    ) -> Result<PermissionLevel, ProtocolError> {
        if !registry.actions.contains(action) {
            return Err(ProtocolError {
                code: ProtocolErrorCode::UnknownAction,
                field: Some("action".into()),
                detail: Some(format!("action is not registered: {action}")),
            });
        }

        if let Some(rule) = self.actions.get(action) {
            return Ok(rule.permission);
        }

        Ok(self
            .actions
            .iter()
            .filter_map(|(pattern, rule)| {
                if !pattern.ends_with(".*") {
                    return None;
                }
                let prefix = pattern.strip_suffix('*')?;
                action
                    .starts_with(prefix)
                    .then_some((pattern.len(), rule.permission))
            })
            .max_by_key(|(pattern_length, _)| *pattern_length)
            .map(|(_, permission)| permission)
            .unwrap_or(PermissionLevel::RequiresConfirmation))
    }

    pub fn content_hash(&self) -> String {
        let value = serde_json::to_value(self).expect("capability manifest must serialize");
        blake3::hash(canonical_json(&value).as_bytes())
            .to_hex()
            .to_string()
    }
}

pub fn canonical_json(value: &serde_json::Value) -> String {
    let mut output = String::new();
    write_canonical_json(value, &mut output);
    output
}

fn write_canonical_json(value: &serde_json::Value, output: &mut String) {
    match value {
        serde_json::Value::Array(values) => {
            output.push('[');
            for (index, value) in values.iter().enumerate() {
                if index > 0 {
                    output.push(',');
                }
                write_canonical_json(value, output);
            }
            output.push(']');
        }
        serde_json::Value::Object(entries) => {
            output.push('{');
            let mut entries: Vec<_> = entries.iter().collect();
            entries.sort_by(|(left, _), (right, _)| left.as_bytes().cmp(right.as_bytes()));
            for (index, (key, value)) in entries.into_iter().enumerate() {
                if index > 0 {
                    output.push(',');
                }
                output
                    .push_str(&serde_json::to_string(key).expect("JSON object key must serialize"));
                output.push(':');
                write_canonical_json(value, output);
            }
            output.push('}');
        }
        scalar => {
            output.push_str(&serde_json::to_string(scalar).expect("JSON scalar must serialize"))
        }
    }
}

fn valid_action_pattern(action: &str) -> bool {
    if !action.contains('*') {
        return true;
    }

    action
        .strip_suffix(".*")
        .is_some_and(|prefix| !prefix.is_empty() && !prefix.contains('*'))
}

fn invalid_manifest(field: &str) -> ProtocolError {
    ProtocolError {
        code: ProtocolErrorCode::InvalidManifest,
        field: Some(field.into()),
        detail: Some("manifest field is invalid".into()),
    }
}
