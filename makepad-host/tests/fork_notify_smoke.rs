use makepad_widgets::*;
use std::collections::BTreeSet;
use std::fs;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::{Arc, Mutex};

#[path = "../src/ingress.rs"]
mod ingress;
#[path = "../src/review.rs"]
mod review;

const FORK_URL: &str = "https://github.com/ZhangHanDong/makepad.git";
const FORK_REV: &str = "06e2d4ce860bde839f4798c8332a28e42a375104";
const OLD_UPSTREAM_URL: &str = "https://github.com/makepad/makepad";
const OLD_REV: &str = "cb93fa982231ab42655e15fdb2d2eaeb60bc64d3";
static VM_ACTION_LOCK: Mutex<()> = Mutex::new(());

const FORBIDDEN_PRODUCT_AUTHORITY_MARKERS: &[&str] = &[
    "a2app_harness_authority",
    "a2app_authority_dir",
    "a2app_authority_failpoint",
    "authority_failpoint",
    "authority_store",
    "authority_store_path",
    "authority_state",
    "writer_fence",
    "authority_dir",
    "authority_directory",
    "authority_path",
    "authority_wal",
    "authority_snapshot",
    "authority_lock",
    "authority_handle",
    "authority_write",
    "authority_writer",
    "authority_commit",
    "authority_schema",
    "append_authority",
    "authority_append",
    "append_runtime_event",
    "runtime_event_append",
    "append_wal",
    "wal_append",
    "write_authority",
    "open_authority_store",
    "commit_candidate",
    "commit_ingress",
    "activate_policy",
    "commit_gated_ingress",
    "commit_gated_command",
    "commit_execution_transition",
    "commit_linked_pi_execution_transition",
    "prepare_typed_delivery_dispatch",
    "finish_typed_delivery",
    "remove_pi_delivery",
    "a2app_cfp_profile",
    "builtin_manifest_json",
    "capability_runtime",
    "execution_runtime",
];

const FORBIDDEN_SHARED_AUTHORITY_MARKERS: &[&str] = &[
    "a2app_harness_authority",
    "authority_store",
    "authority_store_path",
    "authority_state",
    "writer_fence",
    "authority_dir",
    "authority_directory",
    "authority_path",
    "authority_wal",
    "authority_snapshot",
    "authority_lock",
    "authority_handle",
    "authority_write",
    "authority_writer",
    "authority_commit",
    "authority_schema",
    "append_authority",
    "authority_append",
    "append_runtime_event",
    "runtime_event_append",
    "append_wal",
    "wal_append",
    "write_authority",
    "open_authority_store",
    "pi_outbox_entry",
    "runtime_events",
    "ingress_state",
    "store_directory",
    "write_capability",
];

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

fn git_blob_id(path: &Path) -> String {
    let output = Command::new("git")
        .args(["hash-object"])
        .arg(path)
        .output()
        .unwrap_or_else(|error| panic!("hash product source {}: {error}", path.display()));
    assert!(
        output.status.success(),
        "git hash-object failed for {}: {}",
        path.display(),
        String::from_utf8_lossy(&output.stderr)
    );
    String::from_utf8(output.stdout)
        .expect("git blob id must be UTF-8")
        .trim()
        .to_owned()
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
fn test_s4d_pi_command_identity_and_correlation_contract() {
    let _dist_cleanup = DistCleanup::extension_dist();
    run_extension_script("typecheck");
    run_extension_script("build");
    run_extension_script("test:s4d");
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
fn test_s4e_host_review_card_and_response_boundary() {
    use autosurgeon::{hydrate, reconcile};
    use review::{
        HostReviewError, HostReviewSequencer, ReviewCardState, ReviewDecision,
        append_review_decision,
    };
    use shared::{ReviewDoc, ReviewResponseInboxItem, ReviewView};

    fn view(status: &str) -> ReviewView {
        ReviewView {
            review_id: "review:0123456789abcdef0123456789abcdef".to_owned(),
            source_event_id: "host:review-source".to_owned(),
            app_id: "app:review-card".to_owned(),
            action: "agent.ask".to_owned(),
            intent_hash: "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
                .to_owned(),
            reviewer_principal_id: None,
            manifest_hash: "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"
                .to_owned(),
            status: status.to_owned(),
            expires_at_ms: 1_784_000_123_456,
            code: None,
        }
    }

    let pending = view("pending");
    let pending_card = ReviewCardState::from_views(std::slice::from_ref(&pending));
    assert!(pending_card.visible);
    assert!(pending_card.actions_visible);
    assert_eq!(pending_card.action, "agent.ask");
    assert_eq!(pending_card.app_id, "app:review-card");
    assert_eq!(pending_card.status, "pending");
    assert_eq!(pending_card.expires_at_ms, 1_784_000_123_456);
    assert_eq!(pending_card.review_id, "review:0123456789…");
    assert_eq!(pending_card.intent_hash, "aaaaaaaaaaaa…");
    assert_eq!(pending_card.manifest_hash, "bbbbbbbbbbbb…");
    assert_eq!(pending_card.active_view.as_ref(), Some(&pending));

    let deferred = view("deferred");
    let deferred_card = ReviewCardState::from_views(&[view("withdrawn"), deferred.clone()]);
    assert!(deferred_card.visible);
    assert!(deferred_card.actions_visible);
    assert_eq!(deferred_card.status, "deferred");
    assert_eq!(deferred_card.active_view.as_ref(), Some(&deferred));

    for terminal in ["approved", "rejected", "withdrawn", "expired"] {
        let card = ReviewCardState::from_views(&[view(terminal)]);
        assert!(!card.visible, "terminal {terminal} must collapse the card");
        assert!(!card.actions_visible);
        assert!(card.active_view.is_none());
    }
    assert_eq!(ReviewCardState::from_views(&[]), ReviewCardState::default());

    let mut initial = automerge::Automerge::new();
    {
        let mut tx = initial.transaction();
        reconcile(&mut tx, &ReviewDoc::default()).expect("seed review document");
        tx.commit();
    }
    let runtime = tokio::runtime::Runtime::new().expect("create review test runtime");
    let repo = runtime.block_on(async { samod::Repo::build_tokio().load().await });
    let document = runtime
        .block_on(repo.create(initial))
        .expect("create review document");
    let mut sequencer = HostReviewSequencer::new("makepad-host-review:fixed");
    let approve = append_review_decision(
        &mut sequencer,
        Some(&document),
        ReviewDecision::Approve,
        &pending,
        "1784000000100",
    )
    .expect("append approve");
    let reject = append_review_decision(
        &mut sequencer,
        Some(&document),
        ReviewDecision::Reject,
        &pending,
        "1784000000101",
    )
    .expect("append reject");
    let defer = append_review_decision(
        &mut sequencer,
        Some(&document),
        ReviewDecision::Defer,
        &deferred,
        "1784000000102",
    )
    .expect("append defer");

    let expected_payload = concat!(
        r#"{"intent_hash":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa","manifest_hash":"bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb","review_id":"review:0123456789abcdef0123456789abcdef"}"#
    );
    assert_eq!(
        approve,
        ReviewResponseInboxItem {
            protocol: "cfp-lite/0.1".to_owned(),
            producer_id: "makepad-host-review:fixed".to_owned(),
            producer_sequence: 1,
            response_id: "makepad-host-review:fixed:1".to_owned(),
            app_id: "app:review-card".to_owned(),
            claimed_reviewer: None,
            action: "review.approve".to_owned(),
            payload_json: expected_payload.to_owned(),
            created_at: "1784000000100".to_owned(),
        }
    );
    assert_eq!(reject.producer_sequence, 2);
    assert_eq!(reject.response_id, "makepad-host-review:fixed:2");
    assert_eq!(reject.action, "review.reject");
    assert_eq!(reject.payload_json, expected_payload);
    assert_eq!(defer.producer_sequence, 3);
    assert_eq!(defer.response_id, "makepad-host-review:fixed:3");
    assert_eq!(defer.action, "review.defer");
    assert_eq!(defer.payload_json, expected_payload);
    assert_eq!(sequencer.next_sequence(), 4);

    let hydrated: ReviewDoc = document
        .with_document(|document| hydrate(document))
        .expect("hydrate review document");
    assert_eq!(hydrated.response_items, vec![approve, reject, defer]);
    assert!(hydrated.acks.is_empty());

    let sequence_before_failure = sequencer.next_sequence();
    let failure = sequencer.append_with(
        ReviewDecision::Approve,
        &pending,
        "1784000000103",
        |_item| Err(HostReviewError::Reconcile("injected".to_owned())),
    );
    assert!(failure.is_err());
    assert_eq!(sequencer.next_sequence(), sequence_before_failure);
    let missing_document = append_review_decision(
        &mut sequencer,
        None,
        ReviewDecision::Approve,
        &pending,
        "1784000000104",
    );
    assert_eq!(
        missing_document,
        Err(HostReviewError::MissingReviewDocument)
    );
    assert_eq!(sequencer.next_sequence(), sequence_before_failure);

    let workspace = Path::new(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .expect("makepad-host must have a workspace parent");
    let review_source = fs::read_to_string(workspace.join("makepad-host/src/review.rs"))
        .expect("read Host review adapter");
    let app_source = fs::read_to_string(workspace.join("makepad-host/src/app.rs"))
        .expect("read Host app source");
    let main_source = fs::read_to_string(workspace.join("makepad-host/src/main.rs"))
        .expect("read Host main source");
    for marker in [
        "review_card",
        "review_action",
        "review_app",
        "review_status",
        "review_expiry",
        "review_ids",
        "review_approve",
        "review_reject",
        "review_defer",
        "ReviewCardState::from_views",
        "append_review_decision",
    ] {
        assert!(
            app_source.contains(marker),
            "Host review UI missing {marker}"
        );
    }
    for marker in [
        "pub static REVIEW_DOC: OnceLock<DocHandle>",
        "MAKEPAD_HOST_REVIEW_DOC_ID",
        "MAKEPAD_HOST_REVIEW_PRODUCER_ID",
        "REVIEW_DOC.set(review_doc_handle)",
    ] {
        assert!(
            main_source.contains(marker),
            "Host review wiring missing {marker}"
        );
    }
    let review_store = main_source
        .find("REVIEW_DOC.set(review_doc_handle)")
        .expect("Host stores review doc");
    let ready_marker = main_source
        .find("MAKEPAD_HOST_READY_MARKER")
        .expect("Host writes ready marker");
    assert!(review_store < ready_marker);

    let host_review_product = [review_source, app_source, main_source].join("\n");
    for forbidden in [
        "AuthorityStore",
        "PersistentReviewChain",
        "ReviewChain::apply",
        "CapabilityRuntime",
        "BUILTIN_MANIFEST_JSON",
        "RuntimeEventBodyV2",
        "append_runtime_event",
        "ExecutionRuntime",
        "schedule_execution",
        "commit_candidate",
    ] {
        assert!(
            !host_review_product.contains(forbidden),
            "Host review path must not own authority capability {forbidden}"
        );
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

#[test]
fn test_s4c_authority_store_is_harness_only() {
    for (fixture, expected_marker) in [
        ("let authority_store = value;", "authority_store"),
        ("let authority_store_path = value;", "authority_store_path"),
        ("let authority_state = value;", "authority_state"),
        ("let writer_fence = value;", "writer_fence"),
        ("let value = authority_dir;", "authority_dir"),
        ("let value = authority_directory;", "authority_directory"),
        ("let value = authority_path;", "authority_path"),
        ("open(authority.wal);", "authority_wal"),
        ("open(authority.snapshot);", "authority_snapshot"),
        ("open(authority.lock);", "authority_lock"),
        ("append_authority();", "append_authority"),
        ("append_runtime_event();", "append_runtime_event"),
        ("append_wal();", "append_wal"),
        ("commit_candidate();", "commit_candidate"),
        ("commit_ingress();", "commit_ingress"),
        ("remove_pi_delivery();", "remove_pi_delivery"),
        ("env::var(A2APP_AUTHORITY_DIR);", "a2app_authority_dir"),
        (
            "env::var(A2APP_AUTHORITY_FAILPOINT);",
            "a2app_authority_failpoint",
        ),
        (
            "home.join(\".a2app-harness/authority\");",
            "a2app_harness_authority",
        ),
    ] {
        let normalized = normalize_authority_audit_source(fixture);
        assert!(
            normalized.contains(expected_marker)
                && FORBIDDEN_PRODUCT_AUTHORITY_MARKERS.contains(&expected_marker)
                && forbidden_authority_capability(fixture, FORBIDDEN_PRODUCT_AUTHORITY_MARKERS)
                    .is_some(),
            "authority capability audit missed `{expected_marker}` in normalized fixture `{normalized}`"
        );
    }
    assert_eq!(
        forbidden_authority_capability(
            "AuthorityHead { ready_marker: MAKEPAD_HOST_READY_MARKER }",
            FORBIDDEN_PRODUCT_AUTHORITY_MARKERS,
        ),
        None,
        "disposable AuthorityHead and unrelated ready marker remain allowed"
    );
    for test_path in [
        "tests/fixture.ts",
        "__tests__/fixture.js",
        "src/fixture.test.ts",
        "src/fixture.spec.js",
        "src/fixture.integration.ts",
        "src/fixture_test.rs",
    ] {
        assert!(
            is_test_source_path(Path::new(test_path)),
            "test source classification missed {test_path}"
        );
    }
    for product_path in ["src/index.ts", "src/integration.ts", "src/main.rs"] {
        assert!(
            !is_test_source_path(Path::new(product_path)),
            "product source was misclassified as a test: {product_path}"
        );
    }
    assert_harness_only_authority_product_path();
}

#[test]
fn test_s4d_authority_boundary_and_ci_gates() {
    let workspace = Path::new(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .expect("makepad-host must have a workspace parent");
    let harness_main =
        fs::read_to_string(workspace.join("harness/src/main.rs")).expect("read Harness main");
    let harness_capability = fs::read_to_string(workspace.join("harness/src/capability.rs"))
        .expect("read Harness capability runtime");
    let harness_execution = fs::read_to_string(workspace.join("harness/src/execution.rs"))
        .expect("read Harness execution runtime");
    let pi_source = [
        "tools.ts",
        "index.ts",
        "types.ts",
        "typed-ingress.ts",
        "background-agent.ts",
        "doc-bridge.ts",
    ]
    .into_iter()
    .map(|name| {
        fs::read_to_string(workspace.join(".pi/extensions/makepad").join(name))
            .unwrap_or_else(|_| panic!("read Pi correlation source {name}"))
    })
    .collect::<Vec<_>>()
    .join("\n");
    let pi_product_lines = pi_source
        .lines()
        .filter(|line| {
            let line = line.trim_start();
            !(line.starts_with("//")
                || line.starts_with("/*")
                || line.starts_with('*')
                || line.starts_with("*/"))
        })
        .collect::<Vec<_>>()
        .join("\n");

    for marker in [
        "fn accept_command(",
        "fn execute_work(",
        "fn schedule_execution(",
        "CapabilityRuntime::from_env_and_builtin",
        "ExecutionRuntime::recover",
    ] {
        assert!(
            harness_main.contains(marker),
            "Harness production graph is missing `{marker}`"
        );
    }
    assert!(harness_capability.contains("A2APP_CFP_PROFILE"));
    assert!(harness_execution.contains("ExecutionRuntime"));
    assert!(pi_source.contains("source_event_id"));
    for forbidden in [
        "AuthorityStore",
        "A2APP_CFP_PROFILE",
        "CapabilityRuntime",
        "ExecutionRuntime",
        "commit_gated_command",
    ] {
        assert!(
            !pi_product_lines.contains(forbidden),
            "Pi must remain correlation-only and cannot own `{forbidden}`"
        );
    }
    for removed_env in [
        "A2APP_CFP_PROFILE",
        "A2APP_AUTHORITY_DIR",
        "A2APP_AUTHORITY_FAILPOINT",
        "A2APP_EXECUTION_FAILPOINT",
        "A2APP_EXECUTION_TEST_EFFECT",
    ] {
        assert!(
            harness_main.contains(&format!(".env_remove(\"{removed_env}\")")),
            "Host child must not inherit {removed_env}"
        );
    }

    let core_manifest_path = workspace.join("cfp-lite-core/Cargo.toml");
    let core_manifest_source =
        fs::read_to_string(&core_manifest_path).expect("read CFP-lite core manifest");
    let core_manifest: toml::Value =
        toml::from_str(&core_manifest_source).expect("parse CFP-lite core manifest");
    let core_dependencies = core_manifest
        .get("dependencies")
        .and_then(toml::Value::as_table)
        .expect("CFP-lite core dependencies table")
        .keys()
        .cloned()
        .collect::<BTreeSet<_>>();
    assert_eq!(
        core_dependencies,
        ["blake3", "serde", "serde_json"]
            .into_iter()
            .map(str::to_owned)
            .collect(),
        "CFP-lite core runtime dependencies must remain pure and exact"
    );
    let mut core_sources = Vec::new();
    collect_product_sources(&workspace.join("cfp-lite-core/src"), &mut core_sources);
    let core_product = core_sources
        .iter()
        .map(|path| {
            fs::read_to_string(path)
                .unwrap_or_else(|error| panic!("read core source {}: {error}", path.display()))
        })
        .collect::<Vec<_>>()
        .join("\n");
    for forbidden in [
        "std::fs",
        "std::net",
        "tokio",
        "samod",
        "SystemTime",
        "std::time::Instant",
        "rand::",
        "getrandom",
    ] {
        assert!(
            !core_product.contains(forbidden),
            "CFP-lite core must not gain I/O, transport, clock, or entropy capability `{forbidden}`"
        );
    }

    for (relative, expected_blob) in [
        (
            "makepad-host/src/agent_splash.rs",
            "1b5f33110fc5e5fcdf26ead31af0840fdee46fb2",
        ),
        (
            "makepad-host/src/app.rs",
            "1406f818d682fbba4c8adeb19c533d63689775d9",
        ),
        (
            "makepad-host/src/ingress.rs",
            "61a11a08a7691706cea1c9997e6dc4cb6674d890",
        ),
        (
            "makepad-host/src/main.rs",
            "bb750c379e3a34d30445ef7b1930c4af34713b07",
        ),
        (
            ".pi/extensions/makepad/tools.ts",
            "89f0d29aef6e4579550bcad9c1989355551d1080",
        ),
        (
            ".pi/extensions/makepad/index.ts",
            "801f41b8314defe4aceaccbcc5fbf7c528660a0b",
        ),
    ] {
        let path = workspace.join(relative);
        assert_eq!(
            git_blob_id(&path),
            expected_blob,
            "Task 6/Host production baseline changed at {relative}"
        );
    }
    let tools_source =
        fs::read_to_string(workspace.join(".pi/extensions/makepad/tools.ts")).unwrap();
    let index_source =
        fs::read_to_string(workspace.join(".pi/extensions/makepad/index.ts")).unwrap();
    for marker in [
        "export function registerTools(pi: ExtensionAPI)",
        "name: \"launch_makepad_app\"",
        "name: \"check_debug_app\"",
    ] {
        assert!(
            tools_source.contains(marker),
            "Task 6 tools.ts content marker disappeared: {marker}"
        );
    }
    for marker in [
        "registerTools(pi);",
        "registerBackgroundAgentTools(pi);",
        "startAutoBackgroundHandler();",
    ] {
        assert!(
            index_source.contains(marker),
            "Task 6 index.ts content marker disappeared: {marker}"
        );
    }

    let s4d_product = [
        harness_main.as_str(),
        harness_capability.as_str(),
        harness_execution.as_str(),
        pi_product_lines.as_str(),
    ]
    .join("\n");
    for forbidden in [
        "CfpUri",
        "ExecutionProof",
        "Commitment",
        "AppBundle",
        "approve_execution",
        "cfp_conformance",
    ] {
        assert!(
            !s4d_product.contains(forbidden),
            "S4d plus the S4e review extension must not claim CFP conformance `{forbidden}`"
        );
    }

    let ci = fs::read_to_string(ci_workflow_path()).expect("read CI workflow");
    for command in [
        "run: npm --prefix .pi/extensions/makepad run typecheck",
        "run: npm --prefix .pi/extensions/makepad run build",
        "run: npm --prefix .pi/extensions/makepad run test:typed",
        "run: npm --prefix .pi/extensions/makepad run test:cfp",
        "run: npm --prefix .pi/extensions/makepad run test:s4d",
        "run: cargo test --workspace",
        "run: cargo test -p makepad-host test_s4d_authority_boundary_and_ci_gates -- --exact",
        "run: cargo test -p harness smoke_json_ws_launch_clear_debug_streaming -- --nocapture --test-threads=1",
        "run: agent-spec parse specs/cfp-lite-core-s1.spec",
        "run: agent-spec lint specs/cfp-lite-core-s1.spec --min-score 0.7",
        "run: agent-spec parse specs/cfp-lite-core-s2-gate-review.spec",
        "run: agent-spec lint specs/cfp-lite-core-s2-gate-review.spec --min-score 0.7",
        "run: agent-spec parse specs/cfp-lite-s3-makepad-fork-notify.spec",
        "run: agent-spec lint specs/cfp-lite-s3-makepad-fork-notify.spec --min-score 0.7",
        "run: agent-spec parse specs/cfp-lite-s4a-typed-ingress-kernel.spec",
        "run: agent-spec lint specs/cfp-lite-s4a-typed-ingress-kernel.spec --min-score 0.7",
        "run: agent-spec parse specs/cfp-lite-s4b-host-ingress-vertical.spec",
        "run: agent-spec lint specs/cfp-lite-s4b-host-ingress-vertical.spec --min-score 0.7",
        "run: agent-spec parse specs/cfp-lite-s4c-authority-store-runtime-log.spec",
        "run: agent-spec lint specs/cfp-lite-s4c-authority-store-runtime-log.spec --min-score 0.7",
        "run: agent-spec parse specs/cfp-lite-s4d-capability-execution.spec",
        "run: agent-spec lint specs/cfp-lite-s4d-capability-execution.spec --min-score 0.7",
    ] {
        assert!(
            ci.contains(command),
            "CI must retain an independent S1-S4d gate: {command}"
        );
    }

    assert_harness_only_authority_product_path();
}

#[test]
fn test_s4e_review_authority_boundary_and_ci_gates() {
    let workspace = Path::new(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .expect("makepad-host must have a workspace parent");
    let core_manifest_source =
        fs::read_to_string(workspace.join("cfp-lite-core/Cargo.toml")).expect("read core manifest");
    let core_manifest: toml::Value =
        toml::from_str(&core_manifest_source).expect("parse core manifest");
    let core_dependencies = core_manifest
        .get("dependencies")
        .and_then(toml::Value::as_table)
        .expect("core dependencies")
        .keys()
        .cloned()
        .collect::<BTreeSet<_>>();
    assert_eq!(
        core_dependencies,
        ["blake3", "serde", "serde_json"]
            .into_iter()
            .map(str::to_owned)
            .collect(),
        "S4e must not expand the pure core dependency allowlist"
    );

    let harness_main =
        fs::read_to_string(workspace.join("harness/src/main.rs")).expect("read Harness main");
    let harness_review =
        fs::read_to_string(workspace.join("harness/src/review.rs")).expect("read Harness review");
    let authority_store = fs::read_to_string(workspace.join("harness/src/authority_store.rs"))
        .expect("read Harness AuthorityStore");
    let host_main =
        fs::read_to_string(workspace.join("makepad-host/src/main.rs")).expect("read Host main");
    let host_review = fs::read_to_string(workspace.join("makepad-host/src/review.rs"))
        .expect("read Host review adapter");
    for marker in [
        "runtime, ingress, and review document IDs must be distinct",
        "(\"MAKEPAD_HOST_DOC_ID\", &self.runtime_doc_id)",
        "(\"MAKEPAD_HOST_INGRESS_DOC_ID\", &self.ingress_doc_id)",
        "(\"MAKEPAD_HOST_REVIEW_DOC_ID\", &self.review_doc_id)",
        "(\"MAKEPAD_HOST_REVIEW_PRODUCER_ID\", &self.review_producer_id)",
    ] {
        assert!(
            harness_main.contains(marker),
            "Harness three-document Host boundary is missing `{marker}`"
        );
    }
    for marker in [
        "MAKEPAD_HOST_DOC_ID",
        "MAKEPAD_HOST_INGRESS_DOC_ID",
        "MAKEPAD_HOST_REVIEW_DOC_ID",
        "REVIEW_DOC.set(review_doc_handle)",
    ] {
        assert!(
            host_main.contains(marker),
            "Host three-document wiring is missing `{marker}`"
        );
    }
    for marker in [
        "PersistentReviewChain",
        "commit_gated_ingress_with_review",
        "commit_gated_command_with_review",
        "commit_review_response",
        "commit_due_review_expiries",
        "RuntimeEvent::review_approved",
    ] {
        assert!(
            authority_store.contains(marker),
            "Harness persistent review authority is missing `{marker}`"
        );
    }
    assert!(harness_review.contains("reconcile_review_acks"));
    assert!(
        !harness_review.contains("reconcile_insert"),
        "Harness may ack ReviewDoc but must not append Host response items"
    );
    for marker in [
        "pub fn append_review_response(",
        "autosurgeon::reconcile_insert",
        "Self::Approve => \"review.approve\"",
        "Self::Reject => \"review.reject\"",
        "Self::Defer => \"review.defer\"",
    ] {
        assert!(
            host_review.contains(marker),
            "Host response-only ReviewDoc adapter is missing `{marker}`"
        );
    }

    let mut host_sources = Vec::new();
    collect_product_sources(&workspace.join("makepad-host/src"), &mut host_sources);
    let host_product = host_sources
        .iter()
        .map(|path| fs::read_to_string(path).expect("read Host product source"))
        .collect::<Vec<_>>()
        .join("\n");
    for forbidden in [
        "PersistentReviewChain",
        "RuntimeEvent::review_",
        "ExecutionRequested",
        "commit_review_response",
        "commit_gated_command_with_review",
        "commit_gated_ingress_with_review",
    ] {
        assert!(
            !host_product.contains(forbidden),
            "Host must remain response/projection-only and cannot own `{forbidden}`"
        );
    }

    let mut pi_sources = Vec::new();
    collect_product_sources(&workspace.join(".pi/extensions/makepad"), &mut pi_sources);
    let pi_product = pi_sources
        .iter()
        .map(|path| fs::read_to_string(path).expect("read Pi product source"))
        .collect::<Vec<_>>()
        .join("\n");
    for forbidden in [
        "review.approve",
        "review.reject",
        "review.defer",
        "ReviewDecision",
        "MAKEPAD_HOST_REVIEW_DOC_ID",
    ] {
        assert!(
            !pi_product.contains(forbidden),
            "Pi must not gain a review decision input `{forbidden}`"
        );
    }

    for (relative, expected_blob) in [
        ("Cargo.lock", "493f8198e1275f7e2ec1ef413cad53b9e7a52194"),
        (
            "makepad-host/src/agent_splash.rs",
            "1b5f33110fc5e5fcdf26ead31af0840fdee46fb2",
        ),
        (
            "makepad-host/src/ingress.rs",
            "61a11a08a7691706cea1c9997e6dc4cb6674d890",
        ),
        (
            ".pi/extensions/makepad/tools.ts",
            "89f0d29aef6e4579550bcad9c1989355551d1080",
        ),
        (
            ".pi/extensions/makepad/index.ts",
            "801f41b8314defe4aceaccbcc5fbf7c528660a0b",
        ),
    ] {
        assert_eq!(
            git_blob_id(&workspace.join(relative)),
            expected_blob,
            "S4e changed forbidden file {relative}"
        );
    }

    let spec_path = "specs/cfp-lite-s4e-persistent-review.spec";
    let spec = fs::read_to_string(workspace.join(spec_path)).expect("read S4e spec");
    let expected_selector_commands = [
        (
            "test_persistent_review_chain_binding_snapshot_and_replay",
            "cargo test -p cfp-lite-core test_persistent_review_chain_binding_snapshot_and_replay -- --exact",
        ),
        (
            "test_persistent_review_transition_matrix_and_expiry",
            "cargo test -p cfp-lite-core test_persistent_review_transition_matrix_and_expiry -- --exact",
        ),
        (
            "test_review_runtime_events_rebuild_projection_and_redact_payloads",
            "cargo test -p cfp-lite-core test_review_runtime_events_rebuild_projection_and_redact_payloads -- --exact",
        ),
        (
            "test_park_atomically_proposes_review_and_replaces_active_slot",
            "cargo test -p harness authority_store::tests::test_park_atomically_proposes_review_and_replaces_active_slot -- --exact",
        ),
        (
            "test_review_approve_atomically_requests_original_execution_once",
            "cargo test -p harness authority_store::tests::test_review_approve_atomically_requests_original_execution_once -- --exact",
        ),
        (
            "test_review_non_approve_transitions_and_startup_expiry_never_execute",
            "cargo test -p harness authority_store::tests::test_review_non_approve_transitions_and_startup_expiry_never_execute -- --exact",
        ),
        (
            "test_review_ingress_dedupes_rejects_forgery_and_advances_ack",
            "cargo test -p harness review::tests::test_review_ingress_dedupes_rejects_forgery_and_advances_ack -- --exact",
        ),
        (
            "test_manifest_regate_withdraws_review_and_rebinds_or_dispatches",
            "cargo test -p harness authority_store::tests::test_manifest_regate_withdraws_review_and_rebinds_or_dispatches -- --exact",
        ),
        (
            "test_review_doc_round_trip_and_projection_boundary",
            "cargo test -p shared test_review_doc_round_trip_and_projection_boundary -- --exact",
        ),
        (
            "test_review_startup_three_doc_contract_and_projection_rebuild",
            "cargo test -p harness review::tests::test_review_startup_three_doc_contract_and_projection_rebuild -- --exact",
        ),
        (
            "test_s4e_host_review_card_and_response_boundary",
            "cargo test -p makepad-host test_s4e_host_review_card_and_response_boundary -- --exact",
        ),
        (
            "test_pi_legacy_and_gate_shaped_inputs_cannot_approve_review",
            "cargo test -p harness review::tests::test_pi_legacy_and_gate_shaped_inputs_cannot_approve_review -- --exact",
        ),
        (
            "test_review_authority_recovery_rejects_corrupt_or_legacy_state",
            "cargo test -p harness authority_store::tests::test_review_authority_recovery_rejects_corrupt_or_legacy_state -- --exact",
        ),
        (
            "smoke_json_ws_launch_clear_debug_streaming",
            "cargo test -p harness smoke_json_ws_launch_clear_debug_streaming -- --nocapture --test-threads=1",
        ),
        (
            "test_s4e_review_authority_boundary_and_ci_gates",
            "cargo test -p makepad-host test_s4e_review_authority_boundary_and_ci_gates -- --exact",
        ),
    ];
    let spec_selectors = spec
        .lines()
        .filter_map(|line| line.trim().strip_prefix("过滤:"))
        .map(str::trim)
        .collect::<BTreeSet<_>>();
    assert_eq!(
        spec_selectors,
        expected_selector_commands
            .iter()
            .map(|(selector, _)| *selector)
            .collect(),
        "S4e contract must retain exactly 15 authored selectors"
    );

    let ci = fs::read_to_string(ci_workflow_path()).expect("read CI workflow");
    let ci_commands = ci
        .lines()
        .filter_map(|line| line.trim().strip_prefix("run:"))
        .map(str::trim)
        .collect::<Vec<_>>();
    for (_, command) in expected_selector_commands {
        assert!(
            ci_commands.contains(&command),
            "CI is missing exact S4e selector command: {command}"
        );
    }
    for command in [
        "agent-spec parse specs/cfp-lite-s4e-persistent-review.spec",
        "agent-spec lint specs/cfp-lite-s4e-persistent-review.spec --min-score 0.7",
        "cargo test --workspace -- --test-threads=1",
    ] {
        assert!(
            ci_commands.contains(&command),
            "CI is missing exact S4e lifecycle command: {command}"
        );
    }
    assert_eq!(
        ci_commands
            .iter()
            .filter(|command| {
                **command
                    == "cargo test -p harness smoke_json_ws_launch_clear_debug_streaming -- --nocapture --test-threads=1"
            })
            .count(),
        1,
        "CI must contain exactly one fixed-port recovery smoke command"
    );

    let integration_smoke =
        fs::read_to_string(workspace.join("harness/tests/integration_smoke.rs"))
            .expect("read Harness fixed-port smoke");
    assert_eq!(
        integration_smoke
            .lines()
            .filter(|line| line.trim_start().starts_with("#[tokio::test"))
            .count(),
        1,
        "Harness integration smoke must keep one fixed-port Tokio test"
    );
    assert_eq!(
        integration_smoke.matches("fn spawn_harness(").count(),
        1,
        "Harness integration smoke must keep one child spawn helper"
    );
    assert_harness_only_authority_product_path();
}

fn assert_harness_only_authority_product_path() {
    let workspace = Path::new(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .expect("makepad-host must have a workspace parent");
    let harness_source_dir = workspace.join("harness/src");
    let harness_main =
        fs::read_to_string(harness_source_dir.join("main.rs")).expect("read Harness main source");
    let authority_store = fs::read_to_string(harness_source_dir.join("authority_store.rs"))
        .expect("read Harness AuthorityStore source");

    assert!(harness_main.contains("mod authority_store;"));
    assert!(authority_store.contains("pub(crate) struct AuthorityStore"));
    for capability in [
        "authority.lock",
        "authority.wal",
        "authority.snapshot",
        "A2APP_AUTHORITY_DIR",
        "WriterFence",
        "commit_candidate",
    ] {
        assert!(
            authority_store.contains(capability),
            "Harness AuthorityStore is missing expected capability marker: {capability}"
        );
    }
    for dedicated_env in ["A2APP_AUTHORITY_DIR", "A2APP_AUTHORITY_FAILPOINT"] {
        assert!(
            harness_main.contains(&format!(".env_remove(\"{dedicated_env}\")")),
            "Harness child builder must remove dedicated parent env: {dedicated_env}"
        );
    }

    let mut cargo_manifests = Vec::new();
    collect_named_files(workspace, "Cargo.toml", &mut cargo_manifests);
    cargo_manifests.sort();
    let harness_manifest = workspace.join("harness/Cargo.toml");
    let fs2_manifests = cargo_manifests
        .iter()
        .filter(|path| {
            let source = fs::read_to_string(path)
                .unwrap_or_else(|error| panic!("read manifest {}: {error}", path.display()));
            let manifest: toml::Value = toml::from_str(&source)
                .unwrap_or_else(|error| panic!("parse manifest {}: {error}", path.display()));
            declares_dependency(&manifest, "fs2")
        })
        .cloned()
        .collect::<Vec<_>>();
    assert_eq!(
        fs2_manifests,
        vec![harness_manifest.clone()],
        "the AuthorityStore file-lock dependency must be reachable only from Harness"
    );
    for path in cargo_manifests
        .iter()
        .filter(|path| **path != harness_manifest)
    {
        let source = fs::read_to_string(path)
            .unwrap_or_else(|error| panic!("read Cargo manifest {}: {error}", path.display()));
        if let Some(forbidden) =
            forbidden_authority_capability(&source, FORBIDDEN_PRODUCT_AUTHORITY_MARKERS)
        {
            panic!(
                "non-Harness Cargo manifest {} exposes authority capability `{forbidden}`",
                path.display()
            );
        }
    }

    let mut package_manifests = Vec::new();
    collect_named_files(workspace, "package.json", &mut package_manifests);
    package_manifests.sort();
    let makepad_pi_manifest = workspace.join(".pi/extensions/makepad/package.json");
    assert!(
        package_manifests.contains(&makepad_pi_manifest),
        "first-party Node manifest audit must include the Pi Makepad package"
    );
    assert!(
        !package_manifests.is_empty(),
        "first-party Node manifest audit must inspect at least one package"
    );
    for path in &package_manifests {
        let source = fs::read_to_string(path)
            .unwrap_or_else(|error| panic!("read Node manifest {}: {error}", path.display()));
        let _: serde_json::Value = serde_json::from_str(&source)
            .unwrap_or_else(|error| panic!("parse Node manifest {}: {error}", path.display()));
        if let Some(forbidden) =
            forbidden_authority_capability(&source, FORBIDDEN_PRODUCT_AUTHORITY_MARKERS)
        {
            panic!(
                "first-party Node manifest {} exposes authority capability `{forbidden}`",
                path.display()
            );
        }
    }
    eprintln!(
        "[test] authority audit inspected {} Cargo manifests and {} first-party Node manifests (including Pi Makepad)",
        cargo_manifests.len(),
        package_manifests.len()
    );

    let mut non_harness_product_sources = Vec::new();
    for relative in ["makepad-host/src", "shared/src", "cfp-lite-core/src"] {
        collect_product_sources(&workspace.join(relative), &mut non_harness_product_sources);
    }
    collect_product_sources(
        &workspace.join(".pi/extensions/makepad"),
        &mut non_harness_product_sources,
    );
    for path in non_harness_product_sources {
        let source = fs::read_to_string(&path)
            .unwrap_or_else(|error| panic!("read product source {}: {error}", path.display()));
        if let Some(forbidden) =
            forbidden_authority_capability(&source, FORBIDDEN_PRODUCT_AUTHORITY_MARKERS)
        {
            panic!(
                "non-Harness product source {} exposes authority capability `{forbidden}`",
                path.display()
            );
        }
    }

    let shared_source =
        fs::read_to_string(workspace.join("shared/src/lib.rs")).expect("read shared CRDT schemas");
    if let Some(forbidden) =
        forbidden_authority_capability(&shared_source, FORBIDDEN_SHARED_AUTHORITY_MARKERS)
    {
        panic!("CRDT schemas must not carry an authority write path: {forbidden}");
    }

    // This proves a product dependency/API/env/CRDT boundary. It intentionally
    // does not claim an OS ACL, sandbox, or protection from the same local user.
}

fn forbidden_authority_capability(
    source: &str,
    markers: &'static [&'static str],
) -> Option<&'static str> {
    let normalized = normalize_authority_audit_source(source);
    markers
        .iter()
        .copied()
        .find(|marker| normalized.contains(marker))
}

fn normalize_authority_audit_source(source: &str) -> String {
    let code = source
        .lines()
        .filter(|line| {
            let line = line.trim_start();
            !(line.starts_with("//")
                || line.starts_with("/*")
                || line.starts_with('*')
                || line.starts_with("*/"))
        })
        .collect::<Vec<_>>()
        .join("\n");
    let mut normalized = String::with_capacity(code.len());
    let mut previous_was_lower = false;
    let mut previous_was_separator = true;
    for character in code.chars() {
        if character.is_ascii_alphanumeric() {
            if character.is_ascii_uppercase() && previous_was_lower && !previous_was_separator {
                normalized.push('_');
            }
            normalized.push(character.to_ascii_lowercase());
            previous_was_lower = character.is_ascii_lowercase();
            previous_was_separator = false;
        } else {
            if !previous_was_separator {
                normalized.push('_');
            }
            previous_was_lower = false;
            previous_was_separator = true;
        }
    }
    normalized
}

fn declares_dependency(value: &toml::Value, dependency: &str) -> bool {
    match value {
        toml::Value::Table(table) => table.iter().any(|(key, value)| {
            ((key == "dependencies" || key == "dev-dependencies" || key == "build-dependencies")
                && value
                    .as_table()
                    .is_some_and(|dependencies| dependencies.contains_key(dependency)))
                || declares_dependency(value, dependency)
        }),
        toml::Value::Array(values) => values
            .iter()
            .any(|value| declares_dependency(value, dependency)),
        _ => false,
    }
}

fn collect_named_files(directory: &Path, name: &str, output: &mut Vec<PathBuf>) {
    if !directory.exists() {
        return;
    }
    let mut entries = fs::read_dir(directory)
        .unwrap_or_else(|error| panic!("read directory {}: {error}", directory.display()))
        .collect::<Result<Vec<_>, _>>()
        .unwrap_or_else(|error| panic!("read entry under {}: {error}", directory.display()));
    entries.sort_by_key(|entry| entry.file_name());
    for entry in entries {
        let path = entry.path();
        if path.is_dir() {
            if !is_ignored_audit_directory(&path) {
                collect_named_files(&path, name, output);
            }
        } else if path.file_name().is_some_and(|file_name| file_name == name) {
            output.push(path);
        }
    }
}

fn collect_product_sources(directory: &Path, output: &mut Vec<PathBuf>) {
    if !directory.exists() {
        return;
    }
    let mut entries = fs::read_dir(directory)
        .unwrap_or_else(|error| panic!("read directory {}: {error}", directory.display()))
        .collect::<Result<Vec<_>, _>>()
        .unwrap_or_else(|error| panic!("read entry under {}: {error}", directory.display()));
    entries.sort_by_key(|entry| entry.file_name());
    for entry in entries {
        let path = entry.path();
        if path.is_dir() {
            if !is_ignored_audit_directory(&path) && !is_test_source_path(&path) {
                collect_product_sources(&path, output);
            }
            continue;
        }
        let is_source = matches!(
            path.extension().and_then(|extension| extension.to_str()),
            Some("rs" | "ts" | "js")
        );
        if is_source && !is_test_source_path(&path) {
            output.push(path);
        }
    }
}

fn is_test_source_path(path: &Path) -> bool {
    if path.components().any(|component| {
        let component = component.as_os_str();
        component == std::ffi::OsStr::new("tests") || component == std::ffi::OsStr::new("__tests__")
    }) {
        return true;
    }
    let file_name = path
        .file_name()
        .and_then(|name| name.to_str())
        .unwrap_or_default();
    file_name.contains(".test.")
        || file_name.contains(".spec.")
        || file_name.contains(".integration.")
        || file_name.ends_with("_test.rs")
}

fn is_ignored_audit_directory(path: &Path) -> bool {
    path.file_name().is_some_and(|name| {
        [
            ".git",
            ".superpowers",
            "target",
            "node_modules",
            "dist",
            "build",
            "vendor",
        ]
        .iter()
        .any(|ignored| name == std::ffi::OsStr::new(ignored))
    })
}
