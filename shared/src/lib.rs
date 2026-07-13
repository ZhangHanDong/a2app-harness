use autosurgeon::{Hydrate, Reconcile};
use serde::{Deserialize, Serialize};

pub use cfp_lite_core as cfp_lite;

/// JSON WebSocket port — pi extension ↔ harness (plain JSON, no CRDT)
pub const JSON_WS_PORT: u16 = 2341;

/// samod WebSocket port — harness ↔ makepad-host (CRDT sync between Rust processes)
pub const SAMOD_WS_PORT: u16 = 2342;

#[derive(Debug, Clone, Reconcile, Hydrate, PartialEq)]
pub struct IngressDoc {
    pub schema_version: u64,
    pub notify_items: Vec<NotifyInboxItem>,
    pub acks: Vec<IngressAck>,
}

impl Default for IngressDoc {
    fn default() -> Self {
        Self {
            schema_version: 1,
            notify_items: Vec::new(),
            acks: Vec::new(),
        }
    }
}

#[derive(Debug, Clone, Reconcile, Hydrate, PartialEq)]
pub struct NotifyInboxItem {
    pub protocol: String,
    pub producer_id: String,
    pub producer_sequence: u64,
    pub ingress_id: String,
    pub request_id: String,
    pub app_id: String,
    pub claimed_actor: Option<WireClaimedActor>,
    pub action: String,
    pub payload_json: String,
    pub created_at: String,
}

#[derive(Debug, Clone, Reconcile, Hydrate, PartialEq)]
pub struct WireClaimedActor {
    pub kind: String,
    pub id: String,
}

impl From<NotifyInboxItem> for cfp_lite::RawIngressItem {
    fn from(item: NotifyInboxItem) -> Self {
        Self {
            protocol: item.protocol,
            producer_id: item.producer_id,
            producer_sequence: item.producer_sequence,
            ingress_id: item.ingress_id,
            request_id: item.request_id,
            app_id: item.app_id,
            claimed_actor: item.claimed_actor.map(|actor| cfp_lite::ClaimedActor {
                kind: actor.kind,
                id: actor.id,
            }),
            action: item.action,
            payload_json: item.payload_json,
            created_at: item.created_at,
        }
    }
}

/// Untrusted Makepad Host review-response inbox plus Harness-owned ack
/// projection. This document is intentionally distinct from both RuntimeDoc
/// (`AgentDoc`) and normal action `IngressDoc`.
#[derive(Debug, Clone, Reconcile, Hydrate, PartialEq)]
pub struct ReviewDoc {
    pub schema_version: u64,
    pub response_items: Vec<ReviewResponseInboxItem>,
    pub acks: Vec<ReviewAck>,
}

impl Default for ReviewDoc {
    fn default() -> Self {
        Self {
            schema_version: 1,
            response_items: Vec::new(),
            acks: Vec::new(),
        }
    }
}

#[derive(Debug, Clone, Reconcile, Hydrate, PartialEq)]
pub struct ReviewResponseInboxItem {
    pub protocol: String,
    pub producer_id: String,
    pub producer_sequence: u64,
    pub response_id: String,
    pub app_id: String,
    pub claimed_reviewer: Option<WireClaimedActor>,
    pub action: String,
    pub payload_json: String,
    pub created_at: String,
}

impl From<ReviewResponseInboxItem> for cfp_lite::RawIngressItem {
    fn from(item: ReviewResponseInboxItem) -> Self {
        Self {
            protocol: item.protocol,
            producer_id: item.producer_id,
            producer_sequence: item.producer_sequence,
            ingress_id: item.response_id.clone(),
            // The exact review_id is parsed and validated later by the Harness
            // review adapter. Core ingress sequencing only needs a stable,
            // non-empty request identity here.
            request_id: item.response_id,
            app_id: item.app_id,
            claimed_actor: item.claimed_reviewer.map(|actor| cfp_lite::ClaimedActor {
                kind: actor.kind,
                id: actor.id,
            }),
            action: item.action,
            payload_json: item.payload_json,
            created_at: item.created_at,
        }
    }
}

/// Harness output projection. It acknowledges transport sequencing only and
/// cannot approve a review.
#[derive(Debug, Clone, Reconcile, Hydrate, PartialEq)]
pub struct ReviewAck {
    pub transport_principal_id: String,
    pub producer_id: String,
    pub through_sequence: u64,
}

/// Redacted, disposable review projection rendered by Makepad Host.
#[derive(Clone, Debug, Eq, PartialEq, Reconcile, Hydrate, Serialize, Deserialize)]
pub struct ReviewView {
    pub review_id: String,
    pub source_event_id: String,
    pub app_id: String,
    pub action: String,
    pub intent_hash: String,
    pub reviewer_principal_id: Option<String>,
    pub manifest_hash: String,
    pub status: String,
    pub expires_at_ms: u64,
    pub code: Option<String>,
}

pub const REVIEW_VIEW_LIMIT: usize = 64;

pub fn latest_review_views(mut views: Vec<ReviewView>) -> Vec<ReviewView> {
    if views.len() > REVIEW_VIEW_LIMIT {
        let keep_from = views.len() - REVIEW_VIEW_LIMIT;
        views.drain(..keep_from);
    }
    views
}

/// Harness output projection. It must never be used as authorization input.
#[derive(Debug, Clone, Reconcile, Hydrate, PartialEq)]
pub struct IngressAck {
    pub transport_principal_id: String,
    pub producer_id: String,
    pub through_sequence: u64,
}

/// Rebuildable AuthorityStore head projection. This is not authorization input.
#[derive(Debug, Clone, Reconcile, Hydrate, PartialEq)]
pub struct AuthorityHead {
    pub store_generation: u64,
    pub head_log_seq: u64,
    pub reducer_version: u32,
    pub head_commit_hash: String,
    pub projection_hash: String,
}

/// Bounded, rebuildable diagnostic projection of Harness-owned gate and
/// execution state. This view is never authorization input.
#[derive(Clone, Debug, Eq, PartialEq, Reconcile, Hydrate, Serialize, Deserialize)]
pub struct GateExecutionView {
    pub source_event_id: String,
    pub execution_id: Option<String>,
    pub action: String,
    pub effective_decision: String,
    pub state: String,
    pub manifest_hash: String,
    pub retry_class: Option<String>,
    pub code: Option<String>,
    pub result_ref: Option<String>,
}

#[derive(Debug, Clone, Default, Reconcile, Hydrate, PartialEq)]
pub struct AgentDoc {
    /// The single app that the pi extension wants launched.
    /// None = no app running.
    pub pending_app: Option<PendingApp>,
    /// Flag set by the pi extension whenever it makes a change.
    /// The bridge resets this and signals the Makepad host.
    pub extension_requests: bool,
    /// Set to true by pi to request graceful shutdown.
    pub should_exit: bool,
    /// Optional payload sent by the rendered splash app back to the
    /// pi extension. Written by the Makepad host's AgentSplash widget
    /// (`send_response`), synced to the harness via CRDT, then forwarded
    /// to pi over JSON WS.
    pub user_response: Option<String>,
    /// Monotonically increasing version counter for user_response.
    /// Incremented by makepad-host on each write so the bridge loop
    /// can detect changes even when the value is the same.
    pub user_response_version: u64,
    /// Error message set by the Makepad host when the splash body
    /// fails to evaluate. The harness bridge loop forwards this to pi
    /// as a `{"type":"error",...}` message.
    pub error_message: Option<String>,
    /// Debug command from pi to the makepad-host.
    /// Set by the harness when pi sends a debug request,
    /// cleared by the makepad-host after processing.
    pub debug_command: Option<DebugCommand>,
    /// Debug response from the makepad-host back to pi.
    /// Set by the makepad-host after processing a debug command,
    /// cleared by the harness after forwarding to pi.
    pub debug_response: Option<String>,
    /// Data sent from pi to the splash app.
    /// Written by the harness when pi sends a send_pi_response message,
    /// read and cleared by the makepad-host's AgentSplash.
    pub pi_response: Option<String>,
    /// Streaming text accumulated from sub-agent deltas.
    /// Written by the harness as deltas arrive from the pi extension.
    /// Read by the makepad-host's AgentSplash for live display.
    /// Cleared when the final pi_response is written.
    pub streaming_text: Option<String>,
    /// When the makepad-host panics during handle_event, the panic backtrace
    /// is captured and written here so the harness + pi can read it.
    pub panic_backtrace: Option<String>,
    /// Disposable projection of the Harness-owned authority head.
    #[autosurgeon(missing = "Default::default")]
    pub authority_head: Option<AuthorityHead>,
    /// Disposable, bounded gate/execution status projection from Harness.
    #[autosurgeon(missing = "Default::default")]
    pub gate_execution_views: Vec<GateExecutionView>,
    /// Disposable, latest-64 review projection from Harness authority.
    #[autosurgeon(missing = "Default::default")]
    pub review_views: Vec<ReviewView>,
}

#[derive(Debug, Clone, Reconcile, Hydrate, PartialEq)]
pub struct DebugCommand {
    /// The type of debug command: "widget_dump", "widget_snapshot", "widget_query", "click", "type_text"
    pub command: String,
    /// JSON-encoded parameters (varies by command)
    pub params: String,
}

#[derive(Debug, Clone, Reconcile, Hydrate, PartialEq)]
pub struct PendingApp {
    pub id: String,
    pub splash_body: String,
    pub status: AppStatus,
}

#[derive(Debug, Clone, Reconcile, Hydrate, PartialEq)]
pub enum AppStatus {
    Pending,
    Launched,
}
