use std::path::PathBuf;
use std::process::Command;

fn repo_root() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .expect("cfp-lite-core must be inside the repository root")
        .to_path_buf()
}

#[test]
fn cfp_lite_typescript_fixture_contract() {
    let status = Command::new("npm")
        .args(["--prefix", ".pi/extensions/makepad", "run", "test:cfp"])
        .current_dir(repo_root())
        .status()
        .expect("npm must be available to run the TypeScript fixture contract");

    assert!(status.success(), "TypeScript fixture contract failed");
}
