use std::fs;
use std::path::Path;

#[test]
fn test_gate_review_sources_exclude_side_effect_apis() {
    let source_dir = Path::new(env!("CARGO_MANIFEST_DIR")).join("src");
    let forbidden = [
        "std::fs",
        "std::env",
        "SystemTime",
        "Instant",
        "std::net",
        "std::thread",
        "rand::",
        "getrandom",
        "thread_rng",
        "OsRng",
    ];

    for module in ["intent.rs", "gate.rs", "review.rs"] {
        let source = fs::read_to_string(source_dir.join(module))
            .unwrap_or_else(|error| panic!("failed to read {module}: {error}"));
        for forbidden_api in forbidden {
            assert!(
                !source.contains(forbidden_api),
                "{module} references forbidden side-effect or entropy API {forbidden_api}"
            );
        }
    }
}
