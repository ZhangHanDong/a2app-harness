#[test]
fn test_shared_reexports_cfp_lite_without_changing_agent_doc() {
    let doc = shared::AgentDoc::default();
    assert!(doc.pending_app.is_none());
    assert!(doc.debug_command.is_none());
    assert!(doc.streaming_text.is_none());
    assert_eq!(shared::cfp_lite::PROTOCOL_V0_1, "cfp-lite/0.1");
}
