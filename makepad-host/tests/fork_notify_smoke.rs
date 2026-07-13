use makepad_widgets::*;
use std::collections::BTreeSet;
use std::fs;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::{Arc, Mutex};

#[path = "../src/ingress.rs"]
mod ingress;

const FORK_URL: &str = "https://github.com/ZhangHanDong/makepad.git";
const FORK_REV: &str = "06e2d4ce860bde839f4798c8332a28e42a375104";
const OLD_UPSTREAM_URL: &str = "https://github.com/makepad/makepad";
const OLD_REV: &str = "cb93fa982231ab42655e15fdb2d2eaeb60bc64d3";
static VM_ACTION_LOCK: Mutex<()> = Mutex::new(());

fn manifest_path() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("Cargo.toml")
}

fn lock_path() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("../Cargo.lock")
}

fn ci_workflow_path() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("../.github/workflows/ci.yml")
}

fn extension_path() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("../.pi/extensions/makepad")
}

fn run_extension_script(script: &str) {
    let status = Command::new("npm")
        .args(["run", script])
        .current_dir(extension_path())
        .status()
        .unwrap_or_else(|error| panic!("run npm script {script}: {error}"));
    assert!(status.success(), "npm script {script} failed: {status}");
}

struct DistCleanup(PathBuf);

impl DistCleanup {
    fn extension_dist() -> Self {
        Self(extension_path().join("dist"))
    }
}

impl Drop for DistCleanup {
    fn drop(&mut self) {
        if self.0.exists() {
            fs::remove_dir_all(&self.0).expect("remove ignored extension dist");
        }
    }
}

#[test]
fn test_typed_ingress_normalizer_contract() {
    run_extension_script("test:s4b:normalizer");
}

#[test]
fn test_typed_ingress_rejection_contract() {
    run_extension_script("test:s4b:rejection");
}

#[test]
fn test_typed_ingress_source_build_contract() {
    let _dist_cleanup = DistCleanup::extension_dist();
    run_extension_script("test:s4b:source");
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
fn test_s4b_ci_contract_gate_is_present() {
    let workflow = fs::read_to_string(ci_workflow_path()).expect("read CI workflow");
    let run_commands = workflow
        .lines()
        .filter_map(|line| line.trim().strip_prefix("run:"))
        .map(str::trim)
        .collect::<Vec<_>>();

    let required_commands = [
        "npm --prefix .pi/extensions/makepad install --ignore-scripts --no-package-lock",
        "npm --prefix .pi/extensions/makepad run typecheck",
        "npm --prefix .pi/extensions/makepad run build",
        "npm --prefix .pi/extensions/makepad run test:typed",
        "rm -rf .pi/extensions/makepad/dist",
        "cargo test --workspace",
        "npm --prefix .pi/extensions/makepad run test:cfp",
        "agent-spec parse specs/cfp-lite-core-s1.spec",
        "agent-spec lint specs/cfp-lite-core-s1.spec --min-score 0.7",
        "agent-spec parse specs/cfp-lite-core-s2-gate-review.spec",
        "agent-spec lint specs/cfp-lite-core-s2-gate-review.spec --min-score 0.7",
        "agent-spec parse specs/cfp-lite-s3-makepad-fork-notify.spec",
        "agent-spec lint specs/cfp-lite-s3-makepad-fork-notify.spec --min-score 0.7",
        "agent-spec parse specs/cfp-lite-s4a-typed-ingress-kernel.spec",
        "agent-spec lint specs/cfp-lite-s4a-typed-ingress-kernel.spec --min-score 0.7",
        "agent-spec parse specs/cfp-lite-s4b-host-ingress-vertical.spec",
        "agent-spec lint specs/cfp-lite-s4b-host-ingress-vertical.spec --min-score 0.7",
    ];

    for command in required_commands {
        assert!(
            run_commands.contains(&command),
            "CI workflow is missing exact S4b command: {command}"
        );
    }

    let position = |command: &str| {
        run_commands
            .iter()
            .position(|candidate| *candidate == command)
            .unwrap_or_else(|| panic!("CI workflow is missing ordered command: {command}"))
    };
    let ordered_before_workspace = [
        "npm --prefix .pi/extensions/makepad install --ignore-scripts --no-package-lock",
        "npm --prefix .pi/extensions/makepad run typecheck",
        "npm --prefix .pi/extensions/makepad run build",
        "npm --prefix .pi/extensions/makepad run test:typed",
        "rm -rf .pi/extensions/makepad/dist",
        "cargo test --workspace",
    ];
    for pair in ordered_before_workspace.windows(2) {
        assert!(
            position(pair[0]) < position(pair[1]),
            "CI command '{}' must run before '{}'",
            pair[0],
            pair[1]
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
    let _vm_action_guard = VM_ACTION_LOCK
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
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
fn test_agent_notify_maps_to_ingress_item() {
    let _vm_action_guard = VM_ACTION_LOCK
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    use autosurgeon::{hydrate, reconcile};
    use ingress::{
        HostIngressError, HostIngressSequencer, append_notify_item, consume_host_action,
    };
    use shared::{IngressDoc, NotifyInboxItem};

    let action_events: Arc<Mutex<Vec<SplashAction>>> = Arc::new(Mutex::new(Vec::new()));
    let callback_events = Arc::clone(&action_events);
    let mut cx = Cx::new(Box::new(move |_cx, event| {
        if let Event::Actions(actions) = event {
            let mut captured = callback_events.lock().expect("action evidence mutex");
            for action in actions {
                let splash_action: SplashAction = action.cast();
                if !matches!(splash_action, SplashAction::None) {
                    captured.push(splash_action);
                }
            }
        }
    }));

    cx.with_vm(|vm| {
        makepad_widgets::makepad_platform::script::script_mod(vm);
        makepad_widgets::script_mod(vm);
        let result = vm.eval(script! {
            agent.notify("agent.ask", {message:"hello"})
        });
        assert!(result.is_nil(), "agent.notify must return NIL");
        assert!(!result.is_err(), "agent.notify must not return an error");
    });
    cx.handle_action_receiver();

    let real_actions = action_events.lock().expect("action evidence mutex");
    assert_eq!(real_actions.len(), 1, "the VM must emit exactly one notify");
    let real_action = real_actions[0].clone();
    drop(real_actions);

    let runtime = tokio::runtime::Runtime::new().expect("create test runtime");
    let repo = runtime.block_on(async { samod::Repo::build_tokio().load().await });
    let mut initial = automerge::Automerge::new();
    {
        let mut tx = initial.transaction();
        reconcile(&mut tx, &IngressDoc::default()).expect("seed ingress document");
        tx.commit();
    }
    let handle = runtime
        .block_on(repo.create(initial))
        .expect("create ingress document handle");

    let mut sequencer = HostIngressSequencer::new("makepad-host:fixed");
    let first = consume_host_action(
        &mut sequencer,
        Some(&handle),
        &real_action,
        "app:chat",
        "1783872000123",
    )
    .expect("append first real VM notify")
    .expect("notify must produce one item");
    assert_eq!(
        first,
        NotifyInboxItem {
            protocol: "cfp-lite/0.1".to_owned(),
            producer_id: "makepad-host:fixed".to_owned(),
            producer_sequence: 1,
            ingress_id: "makepad-host:fixed:1".to_owned(),
            request_id: "makepad-host:fixed:1".to_owned(),
            app_id: "app:chat".to_owned(),
            claimed_actor: None,
            action: "agent.ask".to_owned(),
            payload_json: r#"{"message":"hello"}"#.to_owned(),
            created_at: "1783872000123".to_owned(),
        }
    );
    assert_eq!(sequencer.next_sequence(), 2);

    let second_action = SplashAction::Notify {
        event_id: "agent.session.init".to_owned(),
        payload: r#"{"system_prompt":"concise"}"#.to_owned(),
    };
    let second = consume_host_action(
        &mut sequencer,
        Some(&handle),
        &second_action,
        "app:chat",
        "1783872000124",
    )
    .expect("append second notify")
    .expect("second notify must produce one item");
    assert_eq!(second.producer_sequence, 2);
    assert_eq!(second.ingress_id, "makepad-host:fixed:2");
    assert_eq!(second.request_id, "makepad-host:fixed:2");
    assert_eq!(sequencer.next_sequence(), 3);

    let before_none = handle.with_document(|doc| doc.save());
    assert_eq!(
        consume_host_action(
            &mut sequencer,
            Some(&handle),
            &SplashAction::None,
            "app:chat",
            "1783872000125",
        )
        .expect("None is a no-op"),
        None
    );
    assert_eq!(sequencer.next_sequence(), 3);
    let after_none = handle.with_document(|doc| doc.save());
    assert_eq!(after_none, before_none, "None must not change the CRDT");

    let before_missing_doc_sequence = sequencer.next_sequence();
    assert!(
        consume_host_action(
            &mut sequencer,
            None,
            &real_action,
            "app:chat",
            "1783872000125",
        )
        .is_err(),
        "missing ingress document must fail closed"
    );
    assert_eq!(sequencer.next_sequence(), before_missing_doc_sequence);

    let hydrated = handle
        .with_document(|doc| hydrate::<_, IngressDoc>(doc))
        .expect("hydrate ingress doc after writes");
    assert_eq!(hydrated.schema_version, 1);
    assert_eq!(hydrated.notify_items, vec![first.clone(), second]);
    assert!(hydrated.acks.is_empty());

    let malformed_handle = runtime
        .block_on(repo.create(automerge::Automerge::new()))
        .expect("create malformed ingress document handle");
    let malformed_before = malformed_handle.with_document(|doc| doc.save());
    let before_missing_list_sequence = sequencer.next_sequence();
    assert!(
        consume_host_action(
            &mut sequencer,
            Some(&malformed_handle),
            &real_action,
            "app:chat",
            "1783872000126",
        )
        .is_err(),
        "missing notify_items must fail closed"
    );
    assert_eq!(sequencer.next_sequence(), before_missing_list_sequence);
    let malformed_after = malformed_handle.with_document(|doc| doc.save());
    assert_eq!(
        malformed_after, malformed_before,
        "missing list must leave CRDT bytes unchanged"
    );

    let valid_before_failure = handle.with_document(|doc| doc.save());
    let before_injected_failure_sequence = sequencer.next_sequence();
    let injected =
        sequencer.consume_action_with(&real_action, "app:chat", "1783872000127", |_item| {
            Err(HostIngressError::Reconcile(
                "forced insertion failure".to_owned(),
            ))
        });
    assert!(injected.is_err());
    assert_eq!(sequencer.next_sequence(), before_injected_failure_sequence);
    let valid_after_failure = handle.with_document(|doc| doc.save());
    assert_eq!(
        valid_after_failure, valid_before_failure,
        "injected insertion failure must leave CRDT bytes unchanged"
    );

    let mut direct_doc = automerge::Automerge::new();
    {
        let mut tx = direct_doc.transaction();
        reconcile(&mut tx, &IngressDoc::default()).expect("seed direct ingress doc");
        tx.commit();
    }
    append_notify_item(&mut direct_doc, &first).expect("direct field-isolated append");
    let direct_hydrated: IngressDoc = hydrate(&direct_doc).expect("hydrate direct ingress doc");
    assert_eq!(direct_hydrated.notify_items, vec![first]);
    assert!(direct_hydrated.acks.is_empty());

    let app_source = fs::read_to_string(Path::new(env!("CARGO_MANIFEST_DIR")).join("src/app.rs"))
        .expect("read app source");
    assert!(app_source.contains("impl MatchEvent for MakepadHostApp"));
    assert!(app_source.contains("self.match_event(cx, event);"));
    assert!(app_source.contains("consume_host_action("));

    let main_source = fs::read_to_string(Path::new(env!("CARGO_MANIFEST_DIR")).join("src/main.rs"))
        .expect("read host main source");
    assert!(main_source.contains("pub static INGRESS_DOC: OnceLock<DocHandle>"));
    assert!(main_source.contains("MAKEPAD_HOST_INGRESS_DOC_ID"));
    assert!(main_source.contains("MAKEPAD_HOST_PRODUCER_ID"));
    let ingress_store = main_source
        .find("INGRESS_DOC.set(ingress_doc_handle)")
        .expect("Host must store ingress document");
    let ready_marker = main_source
        .find("MAKEPAD_HOST_READY_MARKER")
        .expect("Host must write ready marker");
    assert!(
        ingress_store < ready_marker,
        "Host may become ready only after storing the ingress document"
    );

    let agent_splash_source =
        fs::read_to_string(Path::new(env!("CARGO_MANIFEST_DIR")).join("src/agent_splash.rs"))
            .expect("read AgentSplash source");
    assert!(
        !agent_splash_source.contains("SplashAction::Notify"),
        "AgentSplash must not contain a competing notify capture"
    );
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
