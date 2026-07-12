use std::path::PathBuf;
use std::process::Command;

#[cfg(windows)]
fn npm_executable() -> &'static str {
    "npm.cmd"
}

#[cfg(not(windows))]
fn npm_executable() -> &'static str {
    "npm"
}

fn repo_root() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .expect("cfp-lite-core must be inside the repository root")
        .to_path_buf()
}

#[test]
fn npm_executable_matches_current_platform() {
    #[cfg(windows)]
    assert_eq!(npm_executable(), "npm.cmd");

    #[cfg(not(windows))]
    assert_eq!(npm_executable(), "npm");
}

#[test]
fn cfp_lite_typescript_fixture_contract() {
    let status = Command::new(npm_executable())
        .args(["--prefix", ".pi/extensions/makepad", "run", "test:cfp"])
        .current_dir(repo_root())
        .status()
        .expect("npm must be available to run the TypeScript fixture contract");

    assert!(status.success(), "TypeScript fixture contract failed");
}
