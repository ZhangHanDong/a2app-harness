use automerge::transaction::Transactable;
use autosurgeon::{hydrate, reconcile};
use shared::{AgentDoc, AppStatus, AuthorityHead, DebugCommand, PendingApp};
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

#[test]
fn test_authority_head_runtime_doc_round_trip_and_boundary() {
    assert_eq!(shared::cfp_lite::RUNTIME_REDUCER_VERSION, 1u32);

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
        ],
        "AgentDoc must preserve legacy fields and add only the authority head"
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
