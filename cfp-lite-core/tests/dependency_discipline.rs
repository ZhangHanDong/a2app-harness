use std::collections::BTreeSet;
use std::path::Path;
use std::process::Command;

fn core_production_dependency_names() -> BTreeSet<String> {
    let manifest_path = Path::new(env!("CARGO_MANIFEST_DIR")).join("Cargo.toml");
    let output = Command::new(env!("CARGO"))
        .args([
            "metadata",
            "--format-version",
            "1",
            "--no-deps",
            "--manifest-path",
        ])
        .arg(&manifest_path)
        .output()
        .expect("cargo metadata must be executable");
    assert!(
        output.status.success(),
        "cargo metadata failed: {}",
        String::from_utf8_lossy(&output.stderr)
    );

    let metadata: serde_json::Value =
        serde_json::from_slice(&output.stdout).expect("cargo metadata must return JSON");
    let package = metadata["packages"]
        .as_array()
        .expect("cargo metadata packages must be an array")
        .iter()
        .find(|package| package["name"] == "cfp-lite-core")
        .expect("cargo metadata must contain the cfp-lite-core package");

    package["dependencies"]
        .as_array()
        .expect("package dependencies must be an array")
        .iter()
        .filter(|dependency| match dependency.get("kind") {
            None | Some(serde_json::Value::Null) => true,
            Some(serde_json::Value::String(kind)) => kind == "normal",
            _ => false,
        })
        .map(|dependency| {
            dependency["name"]
                .as_str()
                .expect("dependency name must be a string")
                .to_owned()
        })
        .collect()
}

#[test]
fn test_core_dependency_allowlist_for_pure_execution_reducer() {
    let dependencies = core_production_dependency_names();
    assert!(
        dependencies.is_disjoint(&BTreeSet::from([
            "rand".to_owned(),
            "tokio".to_owned(),
            "uuid".to_owned(),
        ])),
        "the pure event and execution reducers must not acquire random, time, or runtime dependencies"
    );
    assert_eq!(
        dependencies,
        BTreeSet::from([
            "blake3".to_owned(),
            "serde".to_owned(),
            "serde_json".to_owned(),
        ])
    );
}
