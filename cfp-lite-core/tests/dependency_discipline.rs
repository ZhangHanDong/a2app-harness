use std::collections::BTreeSet;

fn dependency_names(manifest: &str) -> BTreeSet<&str> {
    let mut in_dependencies = false;
    let mut names = BTreeSet::new();

    for line in manifest.lines().map(str::trim) {
        if line.starts_with('[') {
            in_dependencies = line == "[dependencies]";
            continue;
        }
        if in_dependencies && !line.is_empty() && !line.starts_with('#') {
            let (name, _) = line
                .split_once('=')
                .expect("dependency entries must use key = value syntax");
            names.insert(name.trim());
        }
    }

    names
}

#[test]
fn test_core_dependency_allowlist() {
    let manifest = include_str!("../Cargo.toml");
    assert_eq!(
        dependency_names(manifest),
        BTreeSet::from(["blake3", "serde", "serde_json"])
    );
}
