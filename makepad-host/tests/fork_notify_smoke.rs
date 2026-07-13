use makepad_widgets::*;
use std::collections::BTreeSet;
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

const FORK_URL: &str = "https://github.com/ZhangHanDong/makepad.git";
const FORK_REV: &str = "06e2d4ce860bde839f4798c8332a28e42a375104";
const OLD_UPSTREAM_URL: &str = "https://github.com/makepad/makepad";
const OLD_REV: &str = "cb93fa982231ab42655e15fdb2d2eaeb60bc64d3";

fn manifest_path() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("Cargo.toml")
}

fn lock_path() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("../Cargo.lock")
}

fn ci_workflow_path() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("../.github/workflows/ci.yml")
}

#[test]
fn test_s3_ci_contract_gate_is_present() {
    let workflow = fs::read_to_string(ci_workflow_path()).expect("read CI workflow");
    let run_commands = workflow
        .lines()
        .filter_map(|line| line.trim().strip_prefix("run:"))
        .map(str::trim)
        .collect::<BTreeSet<_>>();

    for command in [
        "agent-spec parse specs/cfp-lite-core-s1.spec",
        "agent-spec lint specs/cfp-lite-core-s1.spec --min-score 0.7",
        "agent-spec parse specs/cfp-lite-core-s2-gate-review.spec",
        "agent-spec lint specs/cfp-lite-core-s2-gate-review.spec --min-score 0.7",
        "agent-spec parse specs/cfp-lite-s3-makepad-fork-notify.spec",
        "agent-spec lint specs/cfp-lite-s3-makepad-fork-notify.spec --min-score 0.7",
    ] {
        assert!(
            run_commands.contains(command),
            "CI workflow is missing exact contract command: {command}"
        );
    }
}

#[test]
fn test_makepad_fork_dependency_is_pinned() {
    let manifest_text = fs::read_to_string(manifest_path()).expect("read makepad-host manifest");
    let manifest: toml::Value =
        toml::from_str(&manifest_text).expect("parse makepad-host manifest");
    let dependency = manifest
        .get("dependencies")
        .and_then(|dependencies| dependencies.get("makepad-widgets"))
        .and_then(toml::Value::as_table)
        .expect("makepad-widgets must be a dependency table");

    assert_eq!(
        dependency.keys().cloned().collect::<BTreeSet<_>>(),
        BTreeSet::from(["git".to_owned(), "rev".to_owned()]),
        "makepad-widgets must have exactly git and rev keys"
    );
    assert_eq!(
        dependency.get("git").and_then(toml::Value::as_str),
        Some(FORK_URL)
    );
    assert_eq!(
        dependency.get("rev").and_then(toml::Value::as_str),
        Some(FORK_REV)
    );

    let dependency_line = manifest_text
        .lines()
        .find(|line| line.trim_start().starts_with("makepad-widgets ="))
        .expect("makepad-widgets dependency line must exist");
    let dependency_rhs = dependency_line
        .split_once('=')
        .expect("dependency assignment")
        .1
        .trim();
    assert!(
        dependency_rhs.starts_with('{') && dependency_rhs.ends_with('}'),
        "makepad-widgets must use an inline table"
    );

    let lock_text = fs::read_to_string(lock_path()).expect("read workspace lockfile");
    let lock: toml::Value = toml::from_str(&lock_text).expect("parse workspace lockfile");
    let packages = lock
        .get("package")
        .and_then(toml::Value::as_array)
        .expect("Cargo.lock package array");
    let makepad_git_packages = packages
        .iter()
        .filter_map(|package| {
            let package = package.as_table()?;
            let source = package.get("source")?.as_str()?;
            (source.starts_with("git+") && source.contains("makepad")).then(|| {
                (
                    package
                        .get("name")
                        .and_then(toml::Value::as_str)
                        .expect("lock package name")
                        .to_owned(),
                    source.to_owned(),
                )
            })
        })
        .collect::<BTreeSet<_>>();

    assert!(
        !makepad_git_packages.is_empty(),
        "lock audit must find at least one Makepad git package"
    );
    for (name, source) in &makepad_git_packages {
        assert!(
            source.starts_with(&format!("git+{FORK_URL}?rev={FORK_REV}#")),
            "{name} resolved from unexpected source: {source}"
        );
        assert!(
            source.ends_with(FORK_REV),
            "{name} source must resolve to the full verified commit: {source}"
        );
    }

    for (label, text) in [("manifest", &manifest_text), ("lockfile", &lock_text)] {
        assert!(
            !text.contains(OLD_UPSTREAM_URL),
            "{label} still contains upstream Makepad URL"
        );
        assert!(
            !text.contains(OLD_REV),
            "{label} still contains old Makepad rev"
        );
    }
}

#[test]
fn test_agent_notify_is_callable_from_host_vm() {
    let action_events: Arc<Mutex<Vec<(usize, Vec<SplashAction>)>>> =
        Arc::new(Mutex::new(Vec::new()));
    let callback_events = Arc::clone(&action_events);
    let mut cx = Cx::new(Box::new(move |_cx, event| {
        if let Event::Actions(actions) = event {
            let mut splash_actions = Vec::new();
            for action in actions {
                let action: SplashAction = action.cast();
                if !matches!(action, SplashAction::None) {
                    splash_actions.push(action);
                }
            }
            callback_events
                .lock()
                .expect("action evidence mutex")
                .push((actions.len(), splash_actions));
        }
    }));

    cx.with_vm(|vm| {
        makepad_widgets::makepad_platform::script::script_mod(vm);
        makepad_widgets::script_mod(vm);

        let result = vm.eval(script! { agent.notify("s3.smoke", {value:7}) });
        assert!(result.is_nil(), "agent.notify must return NIL");
        assert!(!result.is_err(), "agent.notify must not return an error");

        let subsequent = vm.eval(script! { 73 });
        assert_eq!(
            subsequent.as_number(),
            Some(73.0),
            "VM must continue evaluating after agent.notify"
        );
    });

    cx.handle_action_receiver();

    let action_events = action_events.lock().expect("action evidence mutex");
    assert_eq!(
        action_events.len(),
        1,
        "agent.notify must trigger exactly one Actions callback"
    );
    let (raw_action_count, splash_actions) = &action_events[0];
    assert_eq!(
        *raw_action_count, 1,
        "the Actions callback must contain exactly one total action"
    );
    assert_eq!(
        splash_actions.len(),
        1,
        "the Actions callback must contain exactly one non-None SplashAction"
    );
    match &splash_actions[0] {
        SplashAction::Notify { event_id, payload } => {
            assert_eq!(event_id, "s3.smoke");
            assert_eq!(payload.as_bytes(), br#"{"value":7}"#);
        }
        SplashAction::None => panic!("agent.notify emitted SplashAction::None"),
    }
}

#[test]
fn test_splash_action_notify_surface_is_available() {
    let action = SplashAction::Notify {
        event_id: "surface.event".to_owned(),
        payload: r#"{"ready":true}"#.to_owned(),
    };

    match action {
        SplashAction::Notify { event_id, payload } => {
            assert_eq!(event_id, "surface.event");
            assert_eq!(payload, r#"{"ready":true}"#);
        }
        SplashAction::None => panic!("constructed Notify must remain typed"),
    }
    assert!(matches!(SplashAction::default(), SplashAction::None));
}
