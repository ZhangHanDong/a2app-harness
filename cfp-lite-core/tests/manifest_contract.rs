use std::collections::BTreeMap;

use cfp_lite_core::{
    ActionRegistry, CapabilityManifest, CapabilityRule, PermissionLevel, ProtocolErrorCode,
    canonical_json,
};

fn manifest_with<const N: usize>(rules: [(&str, PermissionLevel); N]) -> CapabilityManifest {
    CapabilityManifest {
        manifest_version: "1".into(),
        actions: rules
            .into_iter()
            .map(|(action, permission)| (action.into(), CapabilityRule { permission }))
            .collect(),
    }
}

fn canonical_hash(value: &serde_json::Value) -> String {
    blake3::hash(canonical_json(value).as_bytes())
        .to_hex()
        .to_string()
}

#[test]
fn test_manifest_fixture_round_trips() {
    let raw = include_str!("fixtures/cfp_lite/manifest-valid.json");
    let manifest: CapabilityManifest = serde_json::from_str(raw).unwrap();
    manifest.validate().unwrap();

    let reparsed: CapabilityManifest =
        serde_json::from_str(&serde_json::to_string(&manifest).unwrap()).unwrap();
    assert_eq!(reparsed, manifest);
}

#[test]
fn test_manifest_canonical_json_sorts_nested_objects_and_preserves_array_order() {
    let value: serde_json::Value =
        serde_json::from_str(r#"{"z":[{"b":2,"a":1},3,2,1],"a":{"y":true,"x":null}}"#).unwrap();

    assert_eq!(
        canonical_json(&value),
        r#"{"a":{"x":null,"y":true},"z":[{"a":1,"b":2},3,2,1]}"#
    );
}

#[test]
fn test_manifest_hash_is_canonical() {
    let left: serde_json::Value = serde_json::from_str(r#"{"b":1,"a":{"y":2,"x":3}}"#).unwrap();
    let right: serde_json::Value = serde_json::from_str(r#"{"a":{"x":3,"y":2},"b":1}"#).unwrap();
    assert_eq!(canonical_hash(&left), canonical_hash(&right));
    assert_eq!(canonical_hash(&left).len(), 64);
    assert!(
        canonical_hash(&left)
            .chars()
            .all(|character| character.is_ascii_digit() || ('a'..='f').contains(&character))
    );
}

#[test]
fn test_manifest_content_hash_hashes_canonical_manifest() {
    let manifest = manifest_with([
        ("timer.*", PermissionLevel::ReadOnly),
        ("timer.admin.stop", PermissionLevel::Forbidden),
    ]);
    let value = serde_json::to_value(&manifest).unwrap();

    assert_eq!(manifest.content_hash(), canonical_hash(&value));
}

#[test]
fn test_manifest_prefers_exact_then_longest_prefix() {
    let registry = ActionRegistry::new(["timer.admin.stop", "timer.admin.start"]);
    let manifest = manifest_with([
        ("timer.*", PermissionLevel::ReadOnly),
        ("timer.admin.*", PermissionLevel::RequiresConfirmation),
        ("timer.admin.stop", PermissionLevel::Forbidden),
    ]);
    assert_eq!(
        manifest
            .permission_for(&registry, "timer.admin.stop")
            .unwrap(),
        PermissionLevel::Forbidden
    );
    assert_eq!(
        manifest
            .permission_for(&registry, "timer.admin.start")
            .unwrap(),
        PermissionLevel::RequiresConfirmation
    );
}

#[test]
fn test_manifest_registered_action_defaults_to_confirmation() {
    let registry = ActionRegistry::new(["agent.ask"]);
    let manifest = manifest_with([]);

    assert_eq!(
        manifest.permission_for(&registry, "agent.ask").unwrap(),
        PermissionLevel::RequiresConfirmation
    );
}

#[test]
fn test_registered_action_defaults_to_confirmation() {
    let registry = ActionRegistry::new(["agent.ask"]);
    let manifest = manifest_with([]);

    assert_eq!(
        manifest.permission_for(&registry, "agent.ask").unwrap(),
        PermissionLevel::RequiresConfirmation
    );
}

#[test]
fn test_manifest_rejects_unregistered_action() {
    let registry = ActionRegistry::new(["agent.ask"]);
    let manifest = manifest_with([("fs.*", PermissionLevel::AutoExecutable)]);

    assert_eq!(
        manifest
            .permission_for(&registry, "fs.unknown")
            .unwrap_err()
            .code,
        ProtocolErrorCode::UnknownAction
    );
}

#[test]
fn test_manifest_rejects_empty_version_and_action() {
    let mut manifest = manifest_with([]);
    manifest.manifest_version.clear();
    assert_eq!(
        manifest.validate().unwrap_err().code,
        ProtocolErrorCode::InvalidManifest
    );

    manifest.manifest_version = "1".into();
    manifest.actions = BTreeMap::from([(
        String::new(),
        CapabilityRule {
            permission: PermissionLevel::Forbidden,
        },
    )]);
    assert_eq!(
        manifest.validate().unwrap_err().code,
        ProtocolErrorCode::InvalidManifest
    );
}

#[test]
fn test_manifest_rejects_invalid_wildcard_pattern() {
    for pattern in ["*", "timer.*.stop", "timer.**", "timer.*stop"] {
        let manifest = manifest_with([(pattern, PermissionLevel::Forbidden)]);
        assert_eq!(
            manifest.validate().unwrap_err().code,
            ProtocolErrorCode::InvalidManifest,
            "pattern {pattern:?} should be invalid"
        );
    }
}
