use automerge::transaction::Transactable;
use autosurgeon::{hydrate, reconcile};
use shared::{
    AgentDoc, ReviewAck, ReviewDoc, ReviewResponseInboxItem, ReviewView, WireClaimedActor,
    cfp_lite::{ClaimedActor, RawIngressItem},
    latest_review_views,
};
use std::fs;
use std::path::Path;

fn shared_source() -> String {
    fs::read_to_string(Path::new(env!("CARGO_MANIFEST_DIR")).join("src/lib.rs"))
        .expect("read shared source")
}

fn struct_body<'a>(source: &'a str, name: &str) -> &'a str {
    let marker = format!("pub struct {name} {{");
    source
        .split_once(&marker)
        .unwrap_or_else(|| panic!("missing {name}"))
        .1
        .split_once("\n}")
        .unwrap_or_else(|| panic!("unterminated {name}"))
        .0
}

fn view(index: usize) -> ReviewView {
    ReviewView {
        review_id: format!("review:{index:064x}"),
        source_event_id: format!("source:review:{index:03}"),
        app_id: "app:chat".into(),
        action: "agent.ask".into(),
        intent_hash: format!("{:064x}", index + 1),
        reviewer_principal_id: (index % 2 == 0).then(|| "transport:makepad-host-review".into()),
        manifest_hash: format!("{:064x}", index + 2),
        status: if index % 3 == 0 {
            "pending".into()
        } else {
            "deferred".into()
        },
        expires_at_ms: 86_400_000 + index as u64,
        code: None,
    }
}

#[test]
fn test_review_doc_round_trip_and_projection_boundary() {
    let response = ReviewResponseInboxItem {
        protocol: "cfp-lite/0.1".into(),
        producer_id: "makepad-host:spawn-1".into(),
        producer_sequence: 7,
        response_id: "response:7".into(),
        app_id: "app:chat".into(),
        claimed_reviewer: Some(WireClaimedActor {
            kind: "reviewer".into(),
            id: "claimed-admin".into(),
        }),
        action: "review.approve".into(),
        payload_json: format!(
            "{{\"intent_hash\":\"{}\",\"manifest_hash\":\"{}\",\"review_id\":\"{}\"}}",
            "a".repeat(64),
            "b".repeat(64),
            format!("review:{}", "c".repeat(64)),
        ),
        created_at: "untrusted-created-at".into(),
    };
    let review_doc = ReviewDoc {
        schema_version: 1,
        response_items: vec![response.clone()],
        acks: vec![ReviewAck {
            transport_principal_id: "transport:makepad-host-review".into(),
            producer_id: response.producer_id.clone(),
            through_sequence: 6,
        }],
    };
    let mut automerge = automerge::Automerge::new();
    {
        let mut tx = automerge.transaction();
        reconcile(&mut tx, &review_doc).expect("reconcile ReviewDoc");
        tx.commit();
    }
    let hydrated: ReviewDoc = hydrate(&automerge).expect("hydrate ReviewDoc");
    assert_eq!(hydrated, review_doc);
    assert_eq!(hydrated.schema_version, 1);

    let raw: RawIngressItem = response.clone().into();
    assert_eq!(raw.protocol, response.protocol);
    assert_eq!(raw.producer_id, response.producer_id);
    assert_eq!(raw.producer_sequence, response.producer_sequence);
    assert_eq!(raw.ingress_id, response.response_id);
    assert_eq!(raw.request_id, response.response_id);
    assert_eq!(raw.app_id, response.app_id);
    assert_eq!(raw.action, "review.approve");
    assert_eq!(raw.payload_json, response.payload_json);
    assert_eq!(raw.created_at, response.created_at);
    assert_eq!(
        raw.claimed_actor,
        Some(ClaimedActor {
            kind: "reviewer".into(),
            id: "claimed-admin".into(),
        })
    );

    let all_views = (0..65).map(view).collect::<Vec<_>>();
    let expected = all_views[1..].to_vec();
    let bounded = latest_review_views(all_views);
    assert_eq!(bounded, expected);
    assert_eq!(bounded.len(), 64);

    let runtime = AgentDoc {
        review_views: bounded.clone(),
        ..AgentDoc::default()
    };
    let mut runtime_doc = automerge::Automerge::new();
    {
        let mut tx = runtime_doc.transaction();
        reconcile(&mut tx, &runtime).expect("reconcile RuntimeDoc");
        tx.commit();
    }
    let hydrated_runtime: AgentDoc = hydrate(&runtime_doc).expect("hydrate RuntimeDoc");
    assert_eq!(hydrated_runtime.review_views, bounded);

    {
        let mut tx = runtime_doc.transaction();
        tx.delete(automerge::ROOT, "review_views")
            .expect("delete review projection to model old RuntimeDoc");
        tx.commit();
    }
    let legacy_runtime: AgentDoc = hydrate(&runtime_doc).expect("hydrate old RuntimeDoc");
    assert!(legacy_runtime.review_views.is_empty());

    let source = shared_source();
    for name in [
        "ReviewDoc",
        "ReviewResponseInboxItem",
        "ReviewAck",
        "ReviewView",
    ] {
        let body = struct_body(&source, name).to_ascii_lowercase();
        for forbidden in [
            "gatebinding",
            "reviewchain",
            "authoritystore",
            "authority_path",
            "ledger",
            "outbox",
            "executiontransition",
            "write_capability",
            "splash_body",
            "prompt",
            "model_output",
            "secret",
        ] {
            assert!(
                !body.contains(forbidden),
                "{name} crosses the CRDT authority/redaction boundary via {forbidden}"
            );
        }
    }
    for forbidden_conversion in [
        "impl From<ReviewView",
        "impl TryFrom<ReviewView",
        "impl From<ReviewDoc",
        "impl TryFrom<ReviewDoc",
    ] {
        assert!(
            !source.contains(forbidden_conversion),
            "CRDT projection/inbox must not convert into authority: {forbidden_conversion}"
        );
    }
    assert_ne!(
        std::any::type_name::<ReviewDoc>(),
        std::any::type_name::<shared::IngressDoc>()
    );
    assert_ne!(
        std::any::type_name::<ReviewDoc>(),
        std::any::type_name::<AgentDoc>()
    );
}
