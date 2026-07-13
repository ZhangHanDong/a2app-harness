use automerge::transaction::Transactable;
use autosurgeon::{hydrate, reconcile};
use shared::{AgentDoc, AppStatus, AuthorityHead, DebugCommand, PendingApp};
use std::collections::BTreeSet;
use std::fs;
use std::path::{Path, PathBuf};

fn shared_source() -> String {
    fs::read_to_string(Path::new(env!("CARGO_MANIFEST_DIR")).join("src/lib.rs"))
        .expect("read shared source")
}

fn workspace_path(relative: &str) -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("..")
        .join(relative)
}

fn public_struct_fields(source: &str, name: &str) -> Vec<(String, String)> {
    let marker = format!("pub struct {name} {{");
    let body = source
        .split_once(&marker)
        .unwrap_or_else(|| panic!("missing {name} declaration"))
        .1
        .split_once("\n}")
        .unwrap_or_else(|| panic!("unterminated {name} declaration"))
        .0;

    body.lines()
        .filter_map(|line| {
            let field = line.trim().strip_prefix("pub ")?;
            let (name, ty) = field.split_once(':')?;
            Some((
                name.trim().to_owned(),
                ty.trim().trim_end_matches(',').to_owned(),
            ))
        })
        .collect()
}

#[test]
fn test_authority_head_runtime_doc_round_trip_and_boundary() {
    assert_eq!(shared::cfp_lite::RUNTIME_REDUCER_VERSION, 3u32);

    let source = shared_source();
    let authority_fields = public_struct_fields(&source, "AuthorityHead");
    assert_eq!(
        authority_fields,
        vec![
            ("store_generation".into(), "u64".into()),
            ("head_log_seq".into(), "u64".into()),
            ("reducer_version".into(), "u32".into()),
            ("head_commit_hash".into(), "String".into()),
            ("projection_hash".into(), "String".into()),
        ],
        "AuthorityHead is a five-field disposable projection, not authority state"
    );

    let agent_fields = public_struct_fields(&source, "AgentDoc");
    assert_eq!(
        agent_fields,
        vec![
            ("pending_app".into(), "Option<PendingApp>".into()),
            ("extension_requests".into(), "bool".into()),
            ("should_exit".into(), "bool".into()),
            ("user_response".into(), "Option<String>".into()),
            ("user_response_version".into(), "u64".into()),
            ("error_message".into(), "Option<String>".into()),
            ("debug_command".into(), "Option<DebugCommand>".into()),
            ("debug_response".into(), "Option<String>".into()),
            ("pi_response".into(), "Option<String>".into()),
            ("streaming_text".into(), "Option<String>".into()),
            ("panic_backtrace".into(), "Option<String>".into()),
            ("authority_head".into(), "Option<AuthorityHead>".into()),
            (
                "gate_execution_views".into(),
                "Vec<GateExecutionView>".into()
            ),
            ("review_views".into(), "Vec<ReviewView>".into()),
        ],
        "AgentDoc must preserve legacy fields and add only bounded authority projections"
    );

    for (name, _) in authority_fields.iter().chain(agent_fields.iter()) {
        let normalized = name.to_ascii_lowercase();
        for forbidden in [
            "events",
            "event_log",
            "ingress_state",
            "acks",
            "ack_index",
            "outbox",
            "ledger",
            "snapshot",
            "path",
            "lock",
            "fence",
            "store_dir",
            "store_directory",
            "credential",
            "write_capability",
            "authorization_input",
        ] {
            assert!(
                !normalized.contains(forbidden),
                "CRDT projection field `{name}` crosses authority boundary via `{forbidden}`"
            );
        }
    }
    for forbidden_conversion in [
        "impl From<AuthorityHead",
        "impl From<&AuthorityHead",
        "impl TryFrom<AuthorityHead",
        "impl TryFrom<&AuthorityHead",
    ] {
        assert!(
            !source.contains(forbidden_conversion),
            "AuthorityHead must not convert into an authorization input: {forbidden_conversion}"
        );
    }

    let mut runtime_doc = AgentDoc::default();
    assert!(runtime_doc.authority_head.is_none());
    assert!(runtime_doc.pending_app.is_none());
    assert!(!runtime_doc.extension_requests);
    assert!(!runtime_doc.should_exit);
    assert!(runtime_doc.user_response.is_none());
    assert_eq!(runtime_doc.user_response_version, 0);
    assert!(runtime_doc.error_message.is_none());
    assert!(runtime_doc.debug_command.is_none());
    assert!(runtime_doc.debug_response.is_none());
    assert!(runtime_doc.pi_response.is_none());
    assert!(runtime_doc.streaming_text.is_none());
    assert!(runtime_doc.panic_backtrace.is_none());
    assert!(runtime_doc.gate_execution_views.is_empty());

    let expected = AuthorityHead {
        store_generation: 41,
        head_log_seq: 17,
        reducer_version: shared::cfp_lite::RUNTIME_REDUCER_VERSION,
        head_commit_hash: "a".repeat(64),
        projection_hash: "b".repeat(64),
    };
    runtime_doc.authority_head = Some(expected.clone());

    let mut automerge = automerge::Automerge::new();
    {
        let mut tx = automerge.transaction();
        reconcile(&mut tx, &runtime_doc).expect("reconcile runtime document");
        tx.commit();
    }
    let hydrated: AgentDoc = hydrate(&automerge).expect("hydrate runtime document");

    assert_eq!(hydrated, runtime_doc);
    assert_eq!(hydrated.authority_head, Some(expected));

    let mut legacy_without_head = AgentDoc {
        pending_app: Some(PendingApp {
            id: "legacy-app".into(),
            splash_body: "Label{text:\"legacy\"}".into(),
            status: AppStatus::Launched,
        }),
        extension_requests: true,
        should_exit: true,
        user_response: Some("legacy-user-response".into()),
        user_response_version: 29,
        error_message: Some("legacy-error".into()),
        debug_command: Some(DebugCommand {
            command: "widget_snapshot".into(),
            params: "{}".into(),
        }),
        debug_response: Some("legacy-debug-response".into()),
        pi_response: Some("legacy-pi-response".into()),
        streaming_text: Some("legacy-streaming-text".into()),
        panic_backtrace: Some("legacy-backtrace".into()),
        authority_head: Some(AuthorityHead {
            store_generation: 99,
            head_log_seq: 77,
            reducer_version: shared::cfp_lite::RUNTIME_REDUCER_VERSION,
            head_commit_hash: "c".repeat(64),
            projection_hash: "d".repeat(64),
        }),
        gate_execution_views: Vec::new(),
        review_views: Vec::new(),
    };
    let mut legacy_doc = automerge::Automerge::new();
    {
        let mut tx = legacy_doc.transaction();
        reconcile(&mut tx, &legacy_without_head).expect("reconcile populated legacy document");
        tx.commit();
    }
    {
        let mut tx = legacy_doc.transaction();
        tx.delete(automerge::ROOT, "authority_head")
            .expect("delete authority_head to model an older document");
        tx.commit();
    }
    legacy_without_head.authority_head = None;

    let hydrated_legacy: AgentDoc =
        hydrate(&legacy_doc).expect("hydrate document whose authority_head property is absent");
    assert_eq!(hydrated_legacy, legacy_without_head);
}

#[test]
fn test_s4c_ci_contract_gate_is_present() {
    let workflow =
        fs::read_to_string(workspace_path(".github/workflows/ci.yml")).expect("read CI workflow");
    let run_commands = workflow
        .lines()
        .filter_map(|line| line.trim().strip_prefix("run:"))
        .map(str::trim)
        .collect::<Vec<_>>();
    let command_set = run_commands.iter().copied().collect::<BTreeSet<_>>();

    for command in [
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
        "agent-spec parse specs/cfp-lite-s4c-authority-store-runtime-log.spec",
        "agent-spec lint specs/cfp-lite-s4c-authority-store-runtime-log.spec --min-score 0.7",
    ] {
        assert!(
            command_set.contains(command),
            "CI workflow is missing independent command: {command}"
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

    assert_eq!(
        run_commands
            .iter()
            .filter(|command| **command == "cargo test --workspace")
            .count(),
        1,
        "one workspace test step must own the fixed-port recovery smoke"
    );
    let smoke = fs::read_to_string(workspace_path("harness/tests/integration_smoke.rs"))
        .expect("read fixed-port recovery smoke source");
    assert!(
        smoke.contains("async fn smoke_json_ws_launch_clear_debug_streaming()"),
        "workspace tests must include the S4c recovery selector"
    );
    assert_eq!(
        smoke
            .lines()
            .filter(|line| line.trim_start().starts_with("#[tokio::test"))
            .count(),
        1,
        "the workspace must retain exactly one tokio fixed-port smoke"
    );
}
