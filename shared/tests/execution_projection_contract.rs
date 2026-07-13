use automerge::transaction::Transactable;
use autosurgeon::{hydrate, reconcile};
use shared::{AgentDoc, AppStatus, AuthorityHead, DebugCommand, GateExecutionView, PendingApp};
use std::fs;
use std::path::Path;

fn shared_source() -> String {
    fs::read_to_string(Path::new(env!("CARGO_MANIFEST_DIR")).join("src/lib.rs"))
        .expect("read shared source")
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

fn view(index: usize) -> GateExecutionView {
    let has_execution = index % 4 != 0;
    GateExecutionView {
        source_event_id: format!("source:projection:{index:03}"),
        execution_id: has_execution.then(|| format!("execution:{index:064x}")),
        action: if has_execution {
            "app.clear".into()
        } else {
            "agent.ask".into()
        },
        effective_decision: if has_execution {
            "dispatch".into()
        } else {
            "park".into()
        },
        state: if has_execution {
            "requested".into()
        } else {
            "park".into()
        },
        manifest_hash: format!("{index:064x}"),
        retry_class: has_execution.then(|| "replay_safe".into()),
        code: None,
        result_ref: None,
    }
}

#[test]
fn test_gate_execution_projection_round_trip_and_boundary() {
    let source = shared_source();
    let view_fields = public_struct_fields(&source, "GateExecutionView");
    assert_eq!(
        view_fields,
        vec![
            ("source_event_id".into(), "String".into()),
            ("execution_id".into(), "Option<String>".into()),
            ("action".into(), "String".into()),
            ("effective_decision".into(), "String".into()),
            ("state".into(), "String".into()),
            ("manifest_hash".into(), "String".into()),
            ("retry_class".into(), "Option<String>".into()),
            ("code".into(), "Option<String>".into()),
            ("result_ref".into(), "Option<String>".into()),
        ],
        "GateExecutionView is a bounded diagnostic projection, not authority state"
    );

    for (name, ty) in &view_fields {
        let normalized = format!("{name}:{ty}").to_ascii_lowercase();
        for forbidden in [
            "intent",
            "payload",
            "binding",
            "outbox",
            "ledger",
            "credential",
            "secret",
            "authorization",
            "permission",
            "principal",
            "scope",
            "executor",
            "write_capability",
            "authority_path",
        ] {
            assert!(
                !normalized.contains(forbidden),
                "GateExecutionView field `{name}` crosses the authority boundary via `{forbidden}`"
            );
        }
    }
    for forbidden_conversion in [
        "impl From<GateExecutionView",
        "impl From<&GateExecutionView",
        "impl TryFrom<GateExecutionView",
        "impl TryFrom<&GateExecutionView",
    ] {
        assert!(
            !source.contains(forbidden_conversion),
            "GateExecutionView must not convert into an authorization input: {forbidden_conversion}"
        );
    }

    let expected_views = (0..64).map(view).collect::<Vec<_>>();
    let runtime_doc = AgentDoc {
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
        gate_execution_views: expected_views.clone(),
        review_views: Vec::new(),
    };

    let mut automerge = automerge::Automerge::new();
    {
        let mut tx = automerge.transaction();
        reconcile(&mut tx, &runtime_doc).expect("reconcile runtime document");
        tx.commit();
    }
    let hydrated: AgentDoc = hydrate(&automerge).expect("hydrate runtime document");
    assert_eq!(hydrated, runtime_doc);
    assert_eq!(hydrated.gate_execution_views, expected_views);

    {
        let mut tx = automerge.transaction();
        tx.delete(automerge::ROOT, "gate_execution_views")
            .expect("delete projection to model an older document");
        tx.commit();
    }
    let hydrated_legacy: AgentDoc =
        hydrate(&automerge).expect("hydrate document whose projection property is absent");
    assert!(hydrated_legacy.gate_execution_views.is_empty());
    assert_eq!(hydrated_legacy.authority_head, runtime_doc.authority_head);
    assert_eq!(hydrated_legacy.pending_app, runtime_doc.pending_app);
    assert_eq!(hydrated_legacy.debug_command, runtime_doc.debug_command);
}
