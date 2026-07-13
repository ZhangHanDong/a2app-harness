use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::env;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use axum::Router;
use axum::extract::ws::{Message, WebSocket, WebSocketUpgrade};
use axum::routing::get;
use futures::{SinkExt, StreamExt};
use samod::DocHandle;
use serde::{Deserialize, Serialize};
use shared::cfp_lite::{
    EffectiveDecision, ExecutionIntent, ExecutionState, ExecutorKind, GateBindingV1,
    PermissionLevel, Principal, stable_execution_id,
};
use shared::{AgentDoc, IngressDoc, ReviewDoc};

mod authority_store;
mod capability;
mod execution;
mod ingress;
mod review;

// ── Ports ────────────────────────────────────────────────────────────────

/// JSON WebSocket — pi extension ↔ harness (simple JSON messages, no CRDT)
const JSON_WS_PORT: u16 = 2341;

/// samod WebSocket — harness ↔ makepad-host (CRDT sync between two Rust processes)
const SAMOD_WS_PORT: u16 = 2342;

fn unix_epoch_millis() -> u64 {
    u64::try_from(
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_millis(),
    )
    .unwrap_or(u64::MAX)
}

fn review_proposal_context() -> authority_store::ReviewProposalContext {
    authority_store::ReviewProposalContext {
        expected_reviewer: Principal {
            id: authority_store::LOCAL_REVIEW_PRINCIPAL_ID.into(),
        },
        proposed_at_ms: unix_epoch_millis(),
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
enum FieldPresence<T> {
    Missing,
    Present(T),
}

impl<T> Default for FieldPresence<T> {
    fn default() -> Self {
        Self::Missing
    }
}

impl<'de, T> Deserialize<'de> for FieldPresence<T>
where
    T: Deserialize<'de>,
{
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        T::deserialize(deserializer).map(Self::Present)
    }
}

// ── JSON WS message types (pi ↔ harness) ─────────────────────────────────

#[derive(Debug, Deserialize)]
#[serde(tag = "type", deny_unknown_fields)]
enum PiToHarnessMsg {
    #[serde(rename = "launch")]
    Launch {
        app_id: String,
        splash_body: String,
        #[serde(default)]
        command_id: Option<String>,
    },
    #[serde(rename = "clear")]
    Clear {
        app_id: String,
        #[serde(default)]
        command_id: Option<String>,
    },
    #[serde(rename = "debug")]
    Debug {
        app_id: String,
        command: String,
        params: String,
        #[serde(default)]
        command_id: Option<String>,
    },
    #[serde(rename = "send_pi_response")]
    SendPiResponse {
        app_id: String,
        data: String,
        #[serde(default)]
        source_event_id: Option<String>,
        #[serde(default)]
        code: FieldPresence<Option<String>>,
        #[serde(default)]
        command_id: Option<String>,
    },
    #[serde(rename = "send_streaming_delta")]
    SendStreamingDelta {
        app_id: String,
        source_event_id: String,
        delta: String,
    },
    #[serde(rename = "send_streaming_end")]
    SendStreamingEnd {
        app_id: String,
        final_text: String,
        #[serde(default)]
        source_event_id: Option<String>,
        #[serde(default)]
        code: FieldPresence<Option<String>>,
        #[serde(default)]
        command_id: Option<String>,
    },
    #[serde(rename = "get_doc")]
    GetDoc {
        #[serde(default)]
        command_id: Option<String>,
    },
    #[serde(rename = "exit")]
    Exit {
        #[serde(default)]
        command_id: Option<String>,
    },
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(tag = "type")]
enum HarnessToPiMsg {
    #[serde(rename = "welcome")]
    Welcome,
    #[serde(rename = "status")]
    Status { app_id: String, status: String },
    #[serde(rename = "user_response")]
    UserResponse {
        app_id: String,
        response: String,
        source_event_id: String,
    },
    #[serde(rename = "error")]
    Error { app_id: String, message: String },
    #[serde(rename = "debug_response")]
    DebugResponse { app_id: String, result: String },
    #[serde(rename = "doc_state")]
    DocState {
        app_id: Option<String>,
        user_response: Option<String>,
        error_message: Option<String>,
        status: Option<String>,
        pi_response: Option<String>,
        panic_backtrace: Option<String>,
    },
    #[serde(rename = "gate_status")]
    GateStatus {
        source_event_id: String,
        execution_id: Option<String>,
        action: String,
        decision: String,
        code: Option<String>,
    },
    #[serde(rename = "execution_status")]
    ExecutionStatus {
        source_event_id: String,
        execution_id: String,
        state: String,
        code: Option<String>,
    },
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct HostChannelIdentity {
    host_channel_id: uuid::Uuid,
    producer_id: String,
    review_producer_id: String,
    transport_principal_id: String,
}

impl HostChannelIdentity {
    fn from_uuid(host_channel_id: uuid::Uuid) -> Self {
        Self {
            producer_id: format!("makepad-host:{host_channel_id}"),
            review_producer_id: format!("makepad-host-review:{host_channel_id}"),
            transport_principal_id: format!("transport:makepad-host:{host_channel_id}"),
            host_channel_id,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct HostSpawnConfig {
    binary_path: PathBuf,
    runtime_doc_id: String,
    ingress_doc_id: String,
    review_doc_id: String,
    producer_id: String,
    review_producer_id: String,
    ws_url: String,
    ready_marker: String,
    transport_principal_id: String,
}

impl HostSpawnConfig {
    fn new(
        binary_path: impl Into<PathBuf>,
        runtime_doc_id: impl Into<String>,
        ingress_doc_id: impl Into<String>,
        review_doc_id: impl Into<String>,
        ws_url: impl Into<String>,
        ready_marker: impl Into<String>,
        identity: &HostChannelIdentity,
    ) -> Result<Self, &'static str> {
        let runtime_doc_id = runtime_doc_id.into();
        let ingress_doc_id = ingress_doc_id.into();
        let review_doc_id = review_doc_id.into();
        if runtime_doc_id == ingress_doc_id
            || runtime_doc_id == review_doc_id
            || ingress_doc_id == review_doc_id
        {
            return Err("runtime, ingress, and review document IDs must be distinct");
        }

        Ok(Self {
            binary_path: binary_path.into(),
            runtime_doc_id,
            ingress_doc_id,
            review_doc_id,
            producer_id: identity.producer_id.clone(),
            review_producer_id: identity.review_producer_id.clone(),
            ws_url: ws_url.into(),
            ready_marker: ready_marker.into(),
            transport_principal_id: identity.transport_principal_id.clone(),
        })
    }

    fn binary_path(&self) -> &Path {
        &self.binary_path
    }

    fn env_projection(&self) -> Vec<(&'static str, &str)> {
        vec![
            ("MAKEPAD_HOST_DOC_ID", &self.runtime_doc_id),
            ("MAKEPAD_HOST_INGRESS_DOC_ID", &self.ingress_doc_id),
            ("MAKEPAD_HOST_PRODUCER_ID", &self.producer_id),
            ("MAKEPAD_HOST_REVIEW_DOC_ID", &self.review_doc_id),
            ("MAKEPAD_HOST_REVIEW_PRODUCER_ID", &self.review_producer_id),
            ("MAKEPAD_HOST_WS_URL", &self.ws_url),
            ("MAKEPAD_HOST_READY_MARKER", &self.ready_marker),
        ]
    }

    fn transport_principal_id(&self) -> &str {
        &self.transport_principal_id
    }

    fn command(&self) -> Command {
        let mut command = Command::new(&self.binary_path);
        command
            .env_remove("A2APP_CFP_PROFILE")
            .env_remove("A2APP_AUTHORITY_DIR")
            .env_remove("A2APP_AUTHORITY_FAILPOINT")
            .env_remove("A2APP_EXECUTION_FAILPOINT")
            .env_remove("A2APP_EXECUTION_TEST_EFFECT");
        for (key, value) in self.env_projection() {
            command.env(key, value);
        }
        command
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::inherit());
        command
    }
}

fn fresh_agent_document() -> automerge::Automerge {
    let mut document = automerge::Automerge::new();
    let mut tx = document.transaction();
    autosurgeon::reconcile(&mut tx, &AgentDoc::default()).expect("reconcile default agent doc");
    tx.commit();
    document
}

fn fresh_ingress_document() -> automerge::Automerge {
    let mut document = automerge::Automerge::new();
    let mut tx = document.transaction();
    autosurgeon::reconcile(&mut tx, &IngressDoc::default()).expect("reconcile default ingress doc");
    tx.commit();
    document
}

fn fresh_review_document() -> automerge::Automerge {
    let mut document = automerge::Automerge::new();
    let mut tx = document.transaction();
    autosurgeon::reconcile(&mut tx, &ReviewDoc::default()).expect("reconcile default review doc");
    tx.commit();
    document
}

async fn create_runtime_and_ingress_documents(repo: &samod::Repo) -> (DocHandle, DocHandle) {
    let runtime_doc = repo
        .create(fresh_agent_document())
        .await
        .expect("create runtime document");
    let ingress_doc = repo
        .create(fresh_ingress_document())
        .await
        .expect("create ingress document");
    assert_ne!(
        runtime_doc.document_id(),
        ingress_doc.document_id(),
        "runtime and ingress documents must have distinct IDs"
    );
    (runtime_doc, ingress_doc)
}

async fn create_runtime_ingress_and_review_documents(
    repo: &samod::Repo,
) -> (DocHandle, DocHandle, DocHandle) {
    let (runtime_doc, ingress_doc) = create_runtime_and_ingress_documents(repo).await;
    let review_doc = repo
        .create(fresh_review_document())
        .await
        .expect("create review document");
    assert_ne!(runtime_doc.document_id(), review_doc.document_id());
    assert_ne!(ingress_doc.document_id(), review_doc.document_id());
    (runtime_doc, ingress_doc, review_doc)
}

#[derive(Clone, Debug, Eq, PartialEq)]
enum AuthorityProjectionError {
    Reconcile(String),
    InvalidAuthorityState(String),
}

impl std::fmt::Display for AuthorityProjectionError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Reconcile(message) => {
                write!(formatter, "authority projection failed: {message}")
            }
            Self::InvalidAuthorityState(message) => {
                write!(
                    formatter,
                    "authority projection source is invalid: {message}"
                )
            }
        }
    }
}

impl std::error::Error for AuthorityProjectionError {}

fn reconcile_authority_head(
    document: &mut automerge::Automerge,
    head: &shared::AuthorityHead,
) -> Result<(), AuthorityProjectionError> {
    let mut tx = document.transaction();
    autosurgeon::reconcile_prop(
        &mut tx,
        automerge::ROOT,
        "authority_head",
        &Some(head.clone()),
    )
    .map_err(|error| AuthorityProjectionError::Reconcile(error.to_string()))?;
    tx.commit();
    Ok(())
}

fn project_authority_head_with<F>(
    document: &DocHandle,
    store: &authority_store::AuthorityStore,
    reconcile: F,
) -> Result<(), AuthorityProjectionError>
where
    F: FnOnce(
        &mut automerge::Automerge,
        &shared::AuthorityHead,
    ) -> Result<(), AuthorityProjectionError>,
{
    let head = store.authority_head();
    document.with_document(|document| reconcile(document, &head))
}

fn project_authority_head(
    document: &DocHandle,
    store: &authority_store::AuthorityStore,
) -> Result<(), AuthorityProjectionError> {
    project_authority_head_with(document, store, reconcile_authority_head)
}

fn effective_decision_name(decision: shared::cfp_lite::EffectiveDecision) -> &'static str {
    use shared::cfp_lite::EffectiveDecision;

    match decision {
        EffectiveDecision::Query => "query",
        EffectiveDecision::Dispatch => "dispatch",
        EffectiveDecision::CompatibilityDispatch => "compatibility_dispatch",
        EffectiveDecision::ReviewedDispatch => "reviewed_dispatch",
        EffectiveDecision::Park => "park",
        EffectiveDecision::Refuse => "refuse",
    }
}

fn execution_state_name(state: shared::cfp_lite::ExecutionState) -> &'static str {
    use shared::cfp_lite::ExecutionState;

    match state {
        ExecutionState::Requested => "requested",
        ExecutionState::DispatchStarted => "dispatch_started",
        ExecutionState::ResultObserved => "result_observed",
        ExecutionState::Failed => "failed",
        ExecutionState::ReconcileRequired => "reconcile_required",
    }
}

fn retry_class_name(retry: shared::cfp_lite::RetryClass) -> &'static str {
    use shared::cfp_lite::RetryClass;

    match retry {
        RetryClass::ReplaySafe => "replay_safe",
        RetryClass::AmbiguousExternalEffect => "ambiguous_external_effect",
    }
}

fn authority_gate_execution_views(
    store: &authority_store::AuthorityStore,
) -> Result<Vec<shared::GateExecutionView>, AuthorityProjectionError> {
    gate_execution_views_from_projection(&store.state().projection)
}

fn gate_execution_views_from_projection(
    projection: &shared::cfp_lite::RuntimeProjectionSnapshotV2,
) -> Result<Vec<shared::GateExecutionView>, AuthorityProjectionError> {
    use shared::cfp_lite::EffectiveDecision;

    const VIEW_LIMIT: usize = 64;

    let mut execution_by_source = std::collections::BTreeMap::new();
    for execution_id in &projection.execution_order {
        let execution = projection.executions.get(execution_id).ok_or_else(|| {
            AuthorityProjectionError::InvalidAuthorityState(format!(
                "missing ordered execution {execution_id}"
            ))
        })?;
        if execution_by_source
            .insert(execution.source_event_id.as_str(), execution)
            .is_some()
        {
            return Err(AuthorityProjectionError::InvalidAuthorityState(format!(
                "multiple executions for source {}",
                execution.source_event_id
            )));
        }
    }
    let start = projection.source_event_ids.len().saturating_sub(VIEW_LIMIT);

    projection.source_event_ids[start..]
        .iter()
        .map(|source_event_id| {
            let gate = projection.gates.get(source_event_id).ok_or_else(|| {
                AuthorityProjectionError::InvalidAuthorityState(format!(
                    "missing gate for source {source_event_id}"
                ))
            })?;
            let execution = execution_by_source.get(source_event_id.as_str()).copied();
            let state_name = match execution {
                Some(execution) => execution_state_name(execution.state),
                None => match gate.effective_decision {
                    EffectiveDecision::Park => "park",
                    EffectiveDecision::Refuse => "refuse",
                    decision => {
                        return Err(AuthorityProjectionError::InvalidAuthorityState(format!(
                            "source {source_event_id} has non-terminal gate {decision:?} without execution"
                        )));
                    }
                },
            };

            Ok(shared::GateExecutionView {
                source_event_id: source_event_id.clone(),
                execution_id: execution.map(|execution| execution.execution_id.clone()),
                action: gate.action.clone(),
                effective_decision: effective_decision_name(gate.effective_decision).into(),
                state: state_name.into(),
                manifest_hash: gate.manifest_hash.clone(),
                retry_class: execution
                    .map(|execution| retry_class_name(execution.retry_class).into()),
                code: execution.and_then(|execution| execution.code.clone()).or_else(|| {
                    match gate.effective_decision {
                        EffectiveDecision::Park => Some("confirmation_required".into()),
                        EffectiveDecision::Refuse => Some("action_refused".into()),
                        _ => None,
                    }
                }),
                result_ref: execution.and_then(|execution| execution.result_ref.clone()),
            })
        })
        .collect()
}

fn reconcile_gate_execution_views(
    document: &mut automerge::Automerge,
    views: &Vec<shared::GateExecutionView>,
) -> Result<(), AuthorityProjectionError> {
    let mut tx = document.transaction();
    autosurgeon::reconcile_prop(&mut tx, automerge::ROOT, "gate_execution_views", views)
        .map_err(|error| AuthorityProjectionError::Reconcile(error.to_string()))?;
    tx.commit();
    Ok(())
}

fn project_gate_execution_views_with<F>(
    document: &DocHandle,
    store: &authority_store::AuthorityStore,
    reconcile: F,
) -> Result<(), AuthorityProjectionError>
where
    F: FnOnce(
        &mut automerge::Automerge,
        &Vec<shared::GateExecutionView>,
    ) -> Result<(), AuthorityProjectionError>,
{
    let views = authority_gate_execution_views(store)?;
    document.with_document(|document| reconcile(document, &views))
}

#[allow(dead_code)] // Wired into the production projection loop in S4d Task 8.
fn project_gate_execution_views(
    document: &DocHandle,
    store: &authority_store::AuthorityStore,
) -> Result<(), AuthorityProjectionError> {
    project_gate_execution_views_with(document, store, reconcile_gate_execution_views)
}

fn review_status_name(status: shared::cfp_lite::ReviewStatus) -> &'static str {
    use shared::cfp_lite::ReviewStatus;

    match status {
        ReviewStatus::Pending => "pending",
        ReviewStatus::Approved => "approved",
        ReviewStatus::Rejected => "rejected",
        ReviewStatus::Deferred => "deferred",
        ReviewStatus::Withdrawn => "withdrawn",
        ReviewStatus::Expired => "expired",
    }
}

fn review_views_from_projection(
    projection: &shared::cfp_lite::RuntimeProjectionSnapshotV2,
) -> Result<Vec<shared::ReviewView>, AuthorityProjectionError> {
    let start = projection
        .review_order
        .len()
        .saturating_sub(shared::REVIEW_VIEW_LIMIT);
    projection.review_order[start..]
        .iter()
        .map(|review_id| {
            let review = projection.reviews.get(review_id).ok_or_else(|| {
                AuthorityProjectionError::InvalidAuthorityState(format!(
                    "missing ordered review {review_id}"
                ))
            })?;
            Ok(shared::ReviewView {
                review_id: review.review_id.clone(),
                source_event_id: review.source_event_id.clone(),
                app_id: review.scope_app_id.clone(),
                action: review.action.clone(),
                intent_hash: review.intent_hash.clone(),
                reviewer_principal_id: review
                    .latest_response_id
                    .as_ref()
                    .map(|_| review.principal_id.clone()),
                manifest_hash: review.manifest_hash.clone(),
                status: review_status_name(review.status).into(),
                expires_at_ms: review.expires_at_ms,
                code: review.latest_code.clone(),
            })
        })
        .collect()
}

fn reconcile_review_views(
    document: &mut automerge::Automerge,
    views: &Vec<shared::ReviewView>,
) -> Result<(), AuthorityProjectionError> {
    let mut tx = document.transaction();
    autosurgeon::reconcile_prop(&mut tx, automerge::ROOT, "review_views", views)
        .map_err(|error| AuthorityProjectionError::Reconcile(error.to_string()))?;
    tx.commit();
    Ok(())
}

fn project_review_views_with<F>(
    document: &DocHandle,
    store: &authority_store::AuthorityStore,
    reconcile: F,
) -> Result<(), AuthorityProjectionError>
where
    F: FnOnce(
        &mut automerge::Automerge,
        &Vec<shared::ReviewView>,
    ) -> Result<(), AuthorityProjectionError>,
{
    let views = review_views_from_projection(&store.state().projection)?;
    document.with_document(|document| reconcile(document, &views))
}

fn project_review_views(
    document: &DocHandle,
    store: &authority_store::AuthorityStore,
) -> Result<(), AuthorityProjectionError> {
    project_review_views_with(document, store, reconcile_review_views)
}

// ── Startup ──────────────────────────────────────────────────────────────

fn main() {
    // Only enable tracing if RUST_LOG is set
    let _ = tracing_subscriber::fmt::try_init();

    // If headless mode, skip spawning makepad-host (for testing)
    let headless = env::var("HARNESS_HEADLESS").ok().as_deref() == Some("1");

    let runtime = tokio::runtime::Runtime::new().expect("create tokio runtime");
    if let Err(error) = runtime.block_on(background_main(headless)) {
        eprintln!("[harness] fatal startup/runtime error: {error}");
        std::process::exit(1);
    }
}

// ── Background: bridge logic ─────────────────────────────────────────────

async fn bind_runtime_listeners_with<L, E, F, Fut>(mut bind: F) -> Result<(L, L), E>
where
    F: FnMut(SocketAddr) -> Fut,
    Fut: std::future::Future<Output = Result<L, E>>,
{
    let samod = bind(SocketAddr::from(([127, 0, 0, 1], SAMOD_WS_PORT))).await?;
    let json = bind(SocketAddr::from(([127, 0, 0, 1], JSON_WS_PORT))).await?;
    Ok((samod, json))
}

async fn background_main(headless: bool) -> Result<(), Box<dyn std::error::Error>> {
    // Authority and capability recovery is complete before creating CRDTs,
    // binding listeners, starting serve tasks, or spawning the Host.
    let mut authority_store = authority_store::AuthorityStore::open_from_env()?;
    authority_store.commit_due_review_expiries(&authority_store.fence(), unix_epoch_millis())?;
    let capability_runtime = capability::CapabilityRuntime::from_env_and_builtin()?;
    let activation = authority_store::PolicyActivation {
        profile: capability_runtime.profile(),
        manifest_hash: capability_runtime.manifest_hash().to_owned(),
    };
    authority_store.activate_policy_with_review(
        &authority_store.fence(),
        activation,
        review_proposal_context(),
        |binding| {
            capability_runtime.replan_binding(binding).map_err(|error| {
                authority_store::AuthorityStoreError::policy_regate(error.to_string())
            })
        },
    )?;
    let mut execution_runtime = execution::ExecutionRuntime::recover(&mut authority_store)?;

    let repo = samod::Repo::build_tokio().load().await;
    let (doc_handle, ingress_doc_handle, review_doc_handle) =
        create_runtime_ingress_and_review_documents(&repo).await;
    let doc_id = doc_handle.document_id().to_string();
    let ingress_doc_id = ingress_doc_handle.document_id().to_string();
    let review_doc_id = review_doc_handle.document_id().to_string();
    let host_identity = HostChannelIdentity::from_uuid(uuid::Uuid::new_v4());
    let mut authority_delivery = AuthorityDeliveryRuntime::new(authority_store);
    let mut ingress_runtime = ingress::IngressRuntime::with_capability(
        host_identity.transport_principal_id.clone(),
        headless,
        capability_runtime.clone(),
    );
    let review_runtime = review::ReviewRuntime::new(authority_store::LOCAL_REVIEW_PRINCIPAL_ID);
    ingress_runtime.process_document(authority_delivery.store_mut(), &ingress_doc_handle)?;
    let (execution_sender, execution_receiver) = tokio::sync::mpsc::unbounded_channel();
    execution_runtime.register_sender(authority_delivery.store_mut(), execution_sender.clone())?;
    let pending_interaction = Arc::new(AtomicBool::new(false));
    let bridge_state = BridgeState {
        doc: doc_handle.clone(),
        ingress_doc: ingress_doc_handle.clone(),
        review_doc: review_doc_handle.clone(),
        pi_tx: tokio::sync::broadcast::channel(16).0,
        pending_interaction: pending_interaction.clone(),
        ingress_runtime,
        review_runtime,
        authority_delivery,
        capability_runtime,
        execution_runtime,
        execution_sender,
        active_waiter: None,
        pi_delivery_contexts: BTreeMap::new(),
        applied_runtime_executions: BTreeSet::new(),
        applied_runtime_execution_order: VecDeque::new(),
        suppressed_user_response_versions: BTreeSet::new(),
        pi_sender_notify: Arc::new(tokio::sync::Notify::new()),
        runtime_doc_incarnation: doc_id.clone(),
        projection_retry_active: false,
    };
    let bridge = Arc::new(tokio::sync::Mutex::new(bridge_state));
    let initial_projection_failed = {
        let mut bridge = bridge.lock().await;
        !project_authority_views(&mut bridge)
    };
    eprintln!("[harness] runtime doc ID: {doc_id}");
    eprintln!("[harness] ingress doc ID: {ingress_doc_id}");
    eprintln!("[harness] review doc ID: {review_doc_id}");
    eprintln!(
        "[harness] host channel: {} principal: {}",
        host_identity.host_channel_id, host_identity.transport_principal_id
    );

    // Bind both listeners before starting either serve task. If the second
    // bind fails, the first listener drops and no serve/Host/loop starts.
    let (samod_listener, json_listener) =
        bind_runtime_listeners_with(|address| tokio::net::TcpListener::bind(address)).await?;

    let repo_clone = repo.clone();
    let samod_app = Router::new().route(
        "/sync",
        get(move |ws: WebSocketUpgrade| {
            let repo = repo_clone.clone();
            async move {
                ws.on_upgrade(move |socket| async move {
                    if let Err(error) = repo.accept_axum(socket) {
                        eprintln!("[harness] accept makepad-host WS: {error:?}");
                    }
                })
            }
        }),
    );
    tokio::spawn(async move {
        eprintln!("[harness] samod WS listening on 127.0.0.1:{SAMOD_WS_PORT}");
        let _ = axum::serve(samod_listener, samod_app).await;
    });

    let bridge_for_ws = bridge.clone();
    let ws_routes = Router::new().route(
        "/",
        get(move |ws: WebSocketUpgrade| {
            let bridge = bridge_for_ws.clone();
            async move { ws.on_upgrade(move |socket| handle_pi_ws(socket, bridge)) }
        }),
    );
    let info_routes = Router::new()
        .route(
            "/doc_id",
            get({
                let doc_id = doc_id.clone();
                move || {
                    let body = doc_id.clone();
                    async move { body }
                }
            }),
        )
        .route(
            "/ingress_doc_id",
            get({
                let ingress_doc_id = ingress_doc_id.clone();
                move || {
                    let body = ingress_doc_id.clone();
                    async move { body }
                }
            }),
        )
        .route(
            "/review_doc_id",
            get({
                let review_doc_id = review_doc_id.clone();
                move || {
                    let body = review_doc_id.clone();
                    async move { body }
                }
            }),
        );
    let json_app = Router::new().merge(ws_routes).merge(info_routes);
    tokio::spawn(async move {
        eprintln!("[harness] JSON WS listening on 127.0.0.1:{JSON_WS_PORT}");
        let _ = axum::serve(json_listener, json_app).await;
    });

    // Spawn makepad-host only after both serve tasks have been installed.
    let mut makepad_child: Option<Child> = None;
    if !headless {
        let ready_marker = format!("/tmp/makepad-host-ready-{}.marker", std::process::id());
        let _ = std::fs::remove_file(&ready_marker);

        let harness_bin = env::current_exe().ok();
        let makepad_bin = if let Some(ref bin) = harness_bin {
            // Same directory as the harness binary
            let mut p = bin.parent().unwrap().to_path_buf();
            p.push("makepad-host");
            if p.exists() {
                p
            } else {
                // Fallback: try sibling directory
                let mut p = bin.parent().unwrap().parent().unwrap().to_path_buf();
                p.push("makepad-host");
                p.push("target");
                p.push("debug");
                p.push("makepad-host");
                p
            }
        } else {
            // Guess: sibling in workspace
            let mut p = env::current_dir().unwrap_or_default();
            p.push("target");
            p.push("debug");
            p.push("makepad-host");
            p
        };

        let spawn_config = HostSpawnConfig::new(
            makepad_bin,
            &doc_id,
            &ingress_doc_id,
            &review_doc_id,
            format!("ws://127.0.0.1:{SAMOD_WS_PORT}/sync"),
            &ready_marker,
            &host_identity,
        )
        .expect("runtime, ingress, and review document IDs must differ");
        eprintln!(
            "[harness] spawning makepad-host: {}",
            spawn_config.binary_path().display()
        );
        eprintln!(
            "[harness] host transport principal: {}",
            spawn_config.transport_principal_id()
        );
        match spawn_config.command().spawn() {
            Ok(child) => {
                makepad_child = Some(child);
                eprintln!("[harness] makepad-host spawned, waiting for ready marker...");

                // Wait for makepad-host to signal readiness (with timeout)
                let deadline = std::time::Instant::now() + Duration::from_secs(30);
                let mut ready = false;
                while std::time::Instant::now() < deadline {
                    if std::fs::read_to_string(&ready_marker)
                        .ok()
                        .map(|s| s.trim() == "ready")
                        .unwrap_or(false)
                    {
                        ready = true;
                        break;
                    }
                    tokio::time::sleep(Duration::from_millis(200)).await;
                }
                if ready {
                    eprintln!("[harness] makepad-host is ready");
                } else {
                    eprintln!(
                        "[harness] WARNING: makepad-host did not become ready within timeout"
                    );
                }
                let _ = std::fs::remove_file(&ready_marker);
            }
            Err(e) => {
                eprintln!("[harness] failed to spawn makepad-host: {e}");
                eprintln!("[harness] continuing without makepad-host (headless-like mode)");
            }
        }
    }

    // External loops start only after policy/recovery, projections, both
    // binds/serve tasks, and Host spawn have completed.
    tokio::spawn(run_execution_worker(bridge.clone(), execution_receiver));
    if initial_projection_failed {
        schedule_authority_projection_retry(bridge.clone());
    }
    tokio::spawn(run_ingress_change_loop(
        ingress_doc_handle.clone(),
        bridge.clone(),
    ));
    tokio::spawn(run_review_change_loop(
        review_doc_handle.clone(),
        bridge.clone(),
    ));
    tokio::spawn(run_review_expiry_loop(bridge.clone()));
    schedule_execution(bridge.clone());

    // Bridge loop: RuntimeDoc changes → typed adapters/correlated executors.
    // We also need to handle writes FROM pi in the WS handler above.
    // Here we watch for doc changes (from makepad-host) and push to pi.
    let mut doc_changes = doc_handle.changes();
    // Track last sent values to avoid forwarding duplicates.
    // user_response_version is monotonically incremented by makepad-host
    // on each write, so same-value responses are distinguishable.
    let mut last_user_response_version: u64 = 0;
    let mut last_error_message: Option<String> = None;
    let mut last_status: Option<String> = None;
    let mut last_status_app_id: Option<String> = None;

    while let Some(_change) = doc_changes.next().await {
        // ── Check if makepad-host process is still alive ──────────
        if let Some(ref mut child) = makepad_child {
            if let Ok(Some(_status)) = child.try_wait() {
                eprintln!("[harness] makepad-host process exited — cleaning up sessions");
                // Notify pi extension to clean up background sessions
                let cleanup_msg = serde_json::json!({"type": "host_died"}).to_string();
                let _ = bridge.lock().await.pi_tx.send(cleanup_msg);
                // Signal exit so the bridge loop stops
                // (don't set should_exit in doc — host is already dead)
                break;
            }
        }

        // If pi sent an interactive command (click/type_text), clear tracking
        // so the resulting user_response is forwarded even if value hasn't changed.
        // IMPORTANT: skip this doc iteration entirely — the current doc still has
        // the stale user_response from before the interaction. The actual response
        // comes on the NEXT doc change after the splash processes the event.
        if pending_interaction.swap(false, Ordering::SeqCst) {
            // Skip this doc iteration — the current state is from the debug_command write,
            // not yet from the splash processing the interaction.
            continue;
        }

        let (
            has_response,
            version,
            app_id,
            status,
            error_message,
            debug_response,
            _streaming_text,
            exit,
            panic_bt,
        ) = doc_handle.with_document(|doc| {
            use autosurgeon::hydrate;
            let agent: AgentDoc = hydrate(doc).unwrap_or_default();
            let app_id = agent.pending_app.as_ref().map(|a| a.id.clone());
            let status = agent.pending_app.as_ref().map(|a| match &a.status {
                shared::AppStatus::Pending => "Pending".to_string(),
                shared::AppStatus::Launched => "Launched".to_string(),
            });
            (
                agent.user_response.clone(),
                agent.user_response_version,
                app_id,
                status,
                agent.error_message.clone(),
                agent.debug_response.clone(),
                agent.streaming_text,
                agent.should_exit,
                agent.panic_backtrace.clone(),
            )
        });

        // Push user_response to pi if version changed
        if version != 0 && version != last_user_response_version {
            let suppressed = {
                let mut bridge = bridge.lock().await;
                bridge.suppressed_user_response_versions.remove(&version)
            };
            if !suppressed && let Some(ref response) = has_response {
                if let Some(ref id) = app_id {
                    let (incarnation, pi_tx) = {
                        let bridge = bridge.lock().await;
                        (bridge.runtime_doc_incarnation.clone(), bridge.pi_tx.clone())
                    };
                    let source_event_id =
                        legacy_response_source_id(&incarnation, id, version, response);
                    match legacy_agent_command(&source_event_id, id, response) {
                        Ok(Some(command)) => {
                            let body = serde_json::to_string(&HarnessToPiMsg::UserResponse {
                                app_id: id.clone(),
                                response: response.clone(),
                                source_event_id: source_event_id.clone(),
                            })
                            .unwrap_or_default();
                            let admission = {
                                let mut bridge = bridge.lock().await;
                                let admission = accept_command(&mut bridge, command);
                                if let Ok(
                                    admission @ (CommandAdmission::Durable { .. }
                                    | CommandAdmission::Observe { .. }),
                                ) = &admission
                                {
                                    let execution_id = match admission {
                                        CommandAdmission::Durable { execution_id, .. } => {
                                            Some(execution_id.clone())
                                        }
                                        CommandAdmission::Observe { work } => {
                                            work_identity(work).ok().map(|(id, _)| id)
                                        }
                                        _ => None,
                                    };
                                    if let Some(execution_id) = execution_id {
                                        bridge.pi_delivery_contexts.insert(
                                            execution_id,
                                            PiDeliveryContext {
                                                external_source_event_id: source_event_id.clone(),
                                                body,
                                            },
                                        );
                                    }
                                }
                                admission
                            };
                            match admission {
                                Ok(admission) => {
                                    dispatch_admission(bridge.clone(), admission).await
                                }
                                Err(error) => eprintln!(
                                    "[harness] legacy agent admission failed closed: {error}"
                                ),
                            }
                        }
                        Ok(None) => {
                            let message = HarnessToPiMsg::UserResponse {
                                app_id: id.clone(),
                                response: response.clone(),
                                source_event_id,
                            };
                            if let Ok(json) = serde_json::to_string(&message) {
                                let _ = pi_tx.send(json);
                            }
                        }
                        Err(error) => {
                            eprintln!("[harness] invalid legacy response ignored: {error}")
                        }
                    }
                }
            }
            last_user_response_version = version;
        }

        // A debug response completes only the one active debug executor.
        if let Some(ref result) = debug_response {
            if let Some(ref id) = app_id {
                let sender = {
                    let bridge = bridge.lock().await;
                    bridge.active_waiter.as_ref().and_then(|waiter| {
                        (waiter.app_id == *id && waiter.action.starts_with("host.debug."))
                            .then(|| waiter.sender.clone())
                    })
                };
                if let Some(sender) = sender {
                    let _ = sender.send(CorrelatedEvent::DebugResponse(result.clone()));
                }
            }
        }

        // Push status update to pi only if changed
        if status != last_status || app_id != last_status_app_id {
            if let Some(ref id) = app_id {
                if let Some(ref st) = status {
                    let msg = HarnessToPiMsg::Status {
                        app_id: id.clone(),
                        status: st.clone(),
                    };
                    let json = serde_json::to_string(&msg).unwrap_or_default();
                    let _ = bridge.lock().await.pi_tx.send(json);
                }
            }
            last_status = status;
            last_status_app_id = app_id.clone();
        }

        // Push error message to pi only if changed
        if error_message != last_error_message {
            if let Some(ref msg_text) = error_message {
                if let Some(ref id) = app_id {
                    let msg = HarnessToPiMsg::Error {
                        app_id: id.clone(),
                        message: msg_text.clone(),
                    };
                    let json = serde_json::to_string(&msg).unwrap_or_default();
                    let _ = bridge.lock().await.pi_tx.send(json);
                }
            }
            last_error_message = error_message;
        }

        // Forward panic_backtrace to pi if present (then clear it)
        if let Some(ref bt) = panic_bt {
            if let Some(ref id) = app_id {
                let msg = HarnessToPiMsg::Error {
                    app_id: id.clone(),
                    message: format!("[PANIC] {}", bt),
                };
                let json = serde_json::to_string(&msg).unwrap_or_default();
                let _ = bridge.lock().await.pi_tx.send(json);
            }
            // Clear after forwarding
            doc_handle.with_document(|doc| {
                use autosurgeon::{hydrate, reconcile};
                let mut agent: AgentDoc = hydrate(doc).unwrap_or_default();
                agent.panic_backtrace = None;
                let mut tx = doc.transaction();
                let _ = reconcile(&mut tx, &agent);
                tx.commit();
            });
        }

        if exit {
            eprintln!("[harness] should_exit — stopping");
            break;
        }
    }

    // ── Cleanup ─────────────────────────────────────────────────────
    if let Some(mut child) = makepad_child {
        let _ = child.kill();
        let _ = child.wait();
    }

    eprintln!("[harness] bridge loop ended");
    Ok(())
}

// ── Bridge state ─────────────────────────────────────────────────────────

#[derive(Debug)]
enum PiForwardItem {
    Legacy(String),
    TypedDelivery {
        body: String,
        delivery_id: String,
        event_id: String,
        completion: tokio::sync::oneshot::Sender<Result<(), TypedWriteError>>,
    },
}

#[derive(Clone, Debug)]
enum CorrelatedEvent {
    AgentResponse {
        data: String,
        code: Option<String>,
    },
    StreamingDelta(String),
    StreamingEnd {
        final_text: String,
        code: Option<String>,
    },
    DebugResponse(String),
    ConnectionLost,
}

#[derive(Clone)]
struct ActiveExecutionWaiter {
    execution_id: String,
    authority_source_event_id: String,
    external_source_event_id: String,
    app_id: String,
    action: String,
    execution_epoch: u64,
    observe: bool,
    allow_pi_refusal: bool,
    pi_connection_epoch: Option<u64>,
    write_succeeded: bool,
    sender: tokio::sync::mpsc::UnboundedSender<CorrelatedEvent>,
}

#[derive(Clone, Debug)]
struct PiDeliveryContext {
    external_source_event_id: String,
    body: String,
}

#[derive(Clone, Debug, Eq, PartialEq)]
enum TypedWriteError {
    Socket(String),
    CompletionClosed,
}

#[derive(Clone, Debug, Eq, PartialEq)]
struct TypedDeliveryAttempt {
    delivery_id: String,
    event_id: String,
    connection_epoch: u64,
}

#[derive(Debug)]
struct PendingTypedDelivery {
    attempt: TypedDeliveryAttempt,
    completion: tokio::sync::oneshot::Receiver<Result<(), TypedWriteError>>,
}

#[derive(Debug)]
struct PreparedTypedDelivery {
    attempt: TypedDeliveryAttempt,
    body: String,
    sender: tokio::sync::mpsc::UnboundedSender<PiForwardItem>,
    completion: tokio::sync::oneshot::Sender<Result<(), TypedWriteError>>,
    completion_rx: tokio::sync::oneshot::Receiver<Result<(), TypedWriteError>>,
}

impl PreparedTypedDelivery {
    fn enqueue(self) -> Result<PendingTypedDelivery, TypedDeliveryWriteResult> {
        let attempt = self.attempt.clone();
        if self
            .sender
            .send(PiForwardItem::TypedDelivery {
                body: self.body,
                delivery_id: attempt.delivery_id.clone(),
                event_id: attempt.event_id.clone(),
                completion: self.completion,
            })
            .is_err()
        {
            return Err(TypedDeliveryWriteResult {
                attempt,
                result: Err(TypedWriteError::Socket(
                    "Pi writer closed before enqueue".into(),
                )),
            });
        }
        Ok(PendingTypedDelivery {
            attempt,
            completion: self.completion_rx,
        })
    }
}

impl PendingTypedDelivery {
    async fn wait(self) -> TypedDeliveryWriteResult {
        let result = self
            .completion
            .await
            .unwrap_or(Err(TypedWriteError::CompletionClosed));
        TypedDeliveryWriteResult {
            attempt: self.attempt,
            result,
        }
    }
}

#[derive(Debug)]
struct TypedDeliveryWriteResult {
    attempt: TypedDeliveryAttempt,
    result: Result<(), TypedWriteError>,
}

#[cfg(test)]
#[derive(Debug)]
enum PrepareTypedDelivery {
    NoSender,
    Empty,
    AlreadyInFlight,
    ClosedSender,
    Enqueued(PendingTypedDelivery),
}

#[derive(Debug)]
enum PrepareTypedDeliveryDispatch {
    NoSender,
    Empty,
    AlreadyInFlight,
    Prepared(PreparedTypedDelivery),
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum FinishTypedDelivery {
    DurablyRemoved,
    RetainedAfterWriteFailure,
    IgnoredStaleAttempt,
}

#[derive(Clone)]
struct RegisteredTypedSender {
    connection_epoch: u64,
    sender: tokio::sync::mpsc::UnboundedSender<PiForwardItem>,
}

struct AuthorityDeliveryRuntime {
    store: authority_store::AuthorityStore,
    typed_sender: Option<RegisteredTypedSender>,
    in_flight: Option<TypedDeliveryAttempt>,
    next_connection_epoch: u64,
}

impl AuthorityDeliveryRuntime {
    fn new(store: authority_store::AuthorityStore) -> Self {
        Self {
            store,
            typed_sender: None,
            in_flight: None,
            next_connection_epoch: 0,
        }
    }

    fn store(&self) -> &authority_store::AuthorityStore {
        &self.store
    }

    fn store_mut(&mut self) -> &mut authority_store::AuthorityStore {
        &mut self.store
    }

    fn register_sender(
        &mut self,
        sender: tokio::sync::mpsc::UnboundedSender<PiForwardItem>,
    ) -> Result<u64, RuntimeError> {
        let next_connection_epoch =
            self.next_connection_epoch
                .checked_add(1)
                .ok_or(RuntimeError::InvalidCommand(
                    "Pi connection epoch exhausted",
                ))?;
        self.next_connection_epoch = next_connection_epoch;
        self.typed_sender = Some(RegisteredTypedSender {
            connection_epoch: self.next_connection_epoch,
            sender,
        });
        Ok(self.next_connection_epoch)
    }

    fn unregister_sender(&mut self, sender: &tokio::sync::mpsc::UnboundedSender<PiForwardItem>) {
        if self
            .typed_sender
            .as_ref()
            .is_some_and(|current| current.sender.same_channel(sender))
        {
            self.typed_sender = None;
        }
    }

    #[cfg(test)]
    fn in_flight_delivery_id(&self) -> Option<&str> {
        self.in_flight
            .as_ref()
            .map(|attempt| attempt.delivery_id.as_str())
    }

    #[cfg(test)]
    fn prepare_typed_delivery(&mut self) -> PrepareTypedDelivery {
        match self.prepare_typed_delivery_dispatch() {
            PrepareTypedDeliveryDispatch::NoSender => PrepareTypedDelivery::NoSender,
            PrepareTypedDeliveryDispatch::Empty => PrepareTypedDelivery::Empty,
            PrepareTypedDeliveryDispatch::AlreadyInFlight => PrepareTypedDelivery::AlreadyInFlight,
            PrepareTypedDeliveryDispatch::Prepared(prepared) => match prepared.enqueue() {
                Ok(pending) => PrepareTypedDelivery::Enqueued(pending),
                Err(write) => {
                    let _ = self.finish_typed_delivery(write);
                    PrepareTypedDelivery::ClosedSender
                }
            },
        }
    }

    fn prepare_typed_delivery_dispatch(&mut self) -> PrepareTypedDeliveryDispatch {
        if self.in_flight.is_some() {
            return PrepareTypedDeliveryDispatch::AlreadyInFlight;
        }
        let Some(entry) = self.store.state().pi_outbox.first().cloned() else {
            return PrepareTypedDeliveryDispatch::Empty;
        };
        let Some(registered) = self.typed_sender.clone() else {
            return PrepareTypedDeliveryDispatch::NoSender;
        };

        let attempt = TypedDeliveryAttempt {
            delivery_id: entry.delivery_id.clone(),
            event_id: entry.event_id.clone(),
            connection_epoch: registered.connection_epoch,
        };
        let (completion, completion_rx) = tokio::sync::oneshot::channel();
        self.in_flight = Some(attempt.clone());
        PrepareTypedDeliveryDispatch::Prepared(PreparedTypedDelivery {
            attempt,
            body: entry.body,
            sender: registered.sender,
            completion,
            completion_rx,
        })
    }

    #[cfg(test)]
    fn has_typed_sender(&self) -> bool {
        self.typed_sender.is_some()
    }

    fn registered_sender(&self) -> Option<RegisteredTypedSender> {
        self.typed_sender.clone()
    }

    fn finish_typed_delivery(
        &mut self,
        write: TypedDeliveryWriteResult,
    ) -> Result<FinishTypedDelivery, authority_store::AuthorityStoreError> {
        if self.in_flight.as_ref() != Some(&write.attempt) {
            return Ok(FinishTypedDelivery::IgnoredStaleAttempt);
        }
        if let Err(error) = write.result {
            self.in_flight = None;
            if self
                .typed_sender
                .as_ref()
                .is_some_and(|current| current.connection_epoch == write.attempt.connection_epoch)
            {
                self.typed_sender = None;
            }
            eprintln!(
                "[harness] typed delivery {} retained after local WebSocket write failure: {error:?}",
                write.attempt.delivery_id
            );
            return Ok(FinishTypedDelivery::RetainedAfterWriteFailure);
        }

        // This only proves that the local WebSocket writer accepted the frame.
        // Pi has no application-level receipt/execution acknowledgement in S4c,
        // so a crash before this durable removal may resend the same stable ID.
        let fence = self.store.fence();
        self.store
            .remove_pi_delivery(&fence, &write.attempt.delivery_id)?;
        self.in_flight = None;
        Ok(FinishTypedDelivery::DurablyRemoved)
    }

    fn retry_typed_delivery_removal(
        &mut self,
    ) -> Result<FinishTypedDelivery, authority_store::AuthorityStoreError> {
        let Some(attempt) = self.in_flight.clone() else {
            return Ok(FinishTypedDelivery::IgnoredStaleAttempt);
        };
        let fence = self.store.fence();
        self.store
            .remove_pi_delivery(&fence, &attempt.delivery_id)?;
        self.in_flight = None;
        Ok(FinishTypedDelivery::DurablyRemoved)
    }

    fn abandon_in_flight_after_connection_loss(&mut self, connection_epoch: u64) {
        if self
            .in_flight
            .as_ref()
            .is_some_and(|attempt| attempt.connection_epoch == connection_epoch)
        {
            self.in_flight = None;
        }
    }
}

struct BridgeState {
    doc: DocHandle,
    ingress_doc: DocHandle,
    review_doc: DocHandle,
    /// Broadcast channel for pushing messages from the bridge loop
    /// to the connected pi WebSocket.
    pi_tx: tokio::sync::broadcast::Sender<String>,
    /// Set to true when pi sends an interactive debug command (click/type_text);
    /// bridge loop clears user_response tracking on next iteration so the
    /// resulting user_response is forwarded even if the value hasn't changed.
    pending_interaction: Arc<AtomicBool>,
    /// Process-lifetime typed-ingress reducer; durable outbound state lives in AuthorityStore.
    ingress_runtime: ingress::IngressRuntime,
    review_runtime: review::ReviewRuntime,
    /// Harness-only durable state plus the process-local typed-delivery marker.
    authority_delivery: AuthorityDeliveryRuntime,
    capability_runtime: capability::CapabilityRuntime,
    execution_runtime: execution::ExecutionRuntime,
    execution_sender: tokio::sync::mpsc::UnboundedSender<execution::ExecutionWork>,
    active_waiter: Option<ActiveExecutionWaiter>,
    pi_delivery_contexts: BTreeMap<String, PiDeliveryContext>,
    /// Process-local execution idempotency for RuntimeDoc effects. The doc is
    /// in-memory, so restart recovery intentionally rebuilds this set empty.
    applied_runtime_executions: BTreeSet<String>,
    applied_runtime_execution_order: VecDeque<String>,
    /// Response versions written by an executor must not be re-admitted as
    /// legacy user commands by the RuntimeDoc change loop.
    suppressed_user_response_versions: BTreeSet<u64>,
    pi_sender_notify: Arc<tokio::sync::Notify>,
    runtime_doc_incarnation: String,
    projection_retry_active: bool,
}

#[derive(Debug)]
enum RuntimeError {
    Capability(capability::CapabilityError),
    Authority(authority_store::AuthorityStoreError),
    Execution(execution::ExecutionRuntimeError),
    InvalidCommand(&'static str),
}

impl std::fmt::Display for RuntimeError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Capability(error) => error.fmt(formatter),
            Self::Authority(error) => error.fmt(formatter),
            Self::Execution(error) => error.fmt(formatter),
            Self::InvalidCommand(message) => write!(formatter, "invalid command: {message}"),
        }
    }
}

impl std::error::Error for RuntimeError {}

impl From<capability::CapabilityError> for RuntimeError {
    fn from(error: capability::CapabilityError) -> Self {
        Self::Capability(error)
    }
}

impl From<authority_store::AuthorityStoreError> for RuntimeError {
    fn from(error: authority_store::AuthorityStoreError) -> Self {
        Self::Authority(error)
    }
}

impl From<execution::ExecutionRuntimeError> for RuntimeError {
    fn from(error: execution::ExecutionRuntimeError) -> Self {
        Self::Execution(error)
    }
}

#[derive(Debug)]
enum CommandAdmission {
    Durable {
        execution_id: String,
        projection_failed: bool,
    },
    Observe {
        work: execution::ExecutionWork,
    },
    Parked {
        projection_failed: bool,
    },
    Refused {
        projection_failed: bool,
    },
    Rejected,
}

fn decision_name(decision: shared::cfp_lite::EffectiveDecision) -> &'static str {
    match decision {
        shared::cfp_lite::EffectiveDecision::Query => "query",
        shared::cfp_lite::EffectiveDecision::Dispatch => "dispatch",
        shared::cfp_lite::EffectiveDecision::CompatibilityDispatch => "compatibility_dispatch",
        shared::cfp_lite::EffectiveDecision::ReviewedDispatch => "reviewed_dispatch",
        shared::cfp_lite::EffectiveDecision::Park => "park",
        shared::cfp_lite::EffectiveDecision::Refuse => "refuse",
    }
}

fn broadcast_authority_events_since(bridge: &BridgeState, after_log_seq: u64) {
    use shared::cfp_lite::RuntimeEventBodyV2;

    let runtime_events = &bridge.authority_delivery.store().state().runtime_events;
    let first_new = runtime_events.partition_point(|event| event.log_seq <= after_log_seq);
    for event in &runtime_events[first_new..] {
        let message = match &event.body {
            RuntimeEventBodyV2::InteractionRejected(fact) => Some(HarnessToPiMsg::GateStatus {
                source_event_id: event.event_id.clone(),
                execution_id: None,
                action: fact
                    .action
                    .clone()
                    .unwrap_or_else(|| "redacted.invalid".into()),
                decision: "refuse".into(),
                code: Some("invalid_command".into()),
            }),
            RuntimeEventBodyV2::CapabilityEvaluated(fact) => {
                let code = match fact.effective_decision {
                    shared::cfp_lite::EffectiveDecision::Park => {
                        Some("confirmation_required".into())
                    }
                    shared::cfp_lite::EffectiveDecision::Refuse => Some("action_refused".into()),
                    _ => None,
                };
                Some(HarnessToPiMsg::GateStatus {
                    source_event_id: fact.source_event_id.clone(),
                    execution_id: bridge
                        .authority_delivery
                        .store()
                        .state()
                        .source_execution_index
                        .get(&fact.source_event_id)
                        .cloned(),
                    action: fact.action.clone(),
                    decision: decision_name(fact.effective_decision).into(),
                    code,
                })
            }
            RuntimeEventBodyV2::ExecutionRequested(fact)
            | RuntimeEventBodyV2::ExecutionDispatchStarted(fact) => {
                Some(HarnessToPiMsg::ExecutionStatus {
                    source_event_id: fact.source_event_id.clone(),
                    execution_id: fact.execution_id.clone(),
                    state: execution_state_name(fact.state).into(),
                    code: None,
                })
            }
            RuntimeEventBodyV2::ExecutionResultObserved(fact)
            | RuntimeEventBodyV2::ExecutionFailed(fact)
            | RuntimeEventBodyV2::ExecutionReconcileRequired(fact) => {
                Some(HarnessToPiMsg::ExecutionStatus {
                    source_event_id: fact.source_event_id.clone(),
                    execution_id: fact.execution_id.clone(),
                    state: execution_state_name(fact.state).into(),
                    code: fact.code.clone(),
                })
            }
            RuntimeEventBodyV2::InteractionProposed(_)
            | RuntimeEventBodyV2::CommandReceived(_)
            | RuntimeEventBodyV2::ReviewProposed(_)
            | RuntimeEventBodyV2::ReviewApproved(_)
            | RuntimeEventBodyV2::ReviewRejected(_)
            | RuntimeEventBodyV2::ReviewDeferred(_)
            | RuntimeEventBodyV2::ReviewWithdrawn(_)
            | RuntimeEventBodyV2::ReviewExpired(_)
            | RuntimeEventBodyV2::ReviewDecisionIgnored(_) => None,
        };
        if let Some(message) = message
            && let Ok(json) = serde_json::to_string(&message)
        {
            let _ = bridge.pi_tx.send(json);
        }
    }
}

fn current_authority_status_messages(
    bridge: &BridgeState,
) -> Result<Vec<HarnessToPiMsg>, AuthorityProjectionError> {
    let views = gate_execution_views_from_projection(
        &bridge.authority_delivery.store().state().projection,
    )?;
    let mut messages = Vec::with_capacity(views.len() * 2);
    for view in views {
        let gate_code = match view.effective_decision.as_str() {
            "park" => Some("confirmation_required".into()),
            "refuse" => Some("action_refused".into()),
            _ => None,
        };
        messages.push(HarnessToPiMsg::GateStatus {
            source_event_id: view.source_event_id.clone(),
            execution_id: view.execution_id.clone(),
            action: view.action,
            decision: view.effective_decision,
            code: gate_code,
        });
        if let Some(execution_id) = view.execution_id {
            let code = matches!(view.state.as_str(), "failed" | "reconcile_required")
                .then_some(view.code)
                .flatten();
            messages.push(HarnessToPiMsg::ExecutionStatus {
                source_event_id: view.source_event_id,
                execution_id,
                state: view.state,
                code,
            });
        }
    }
    Ok(messages)
}

fn accept_command(
    bridge: &mut BridgeState,
    command: capability::CommandIntent,
) -> Result<CommandAdmission, RuntimeError> {
    let plan = bridge.capability_runtime.plan(command.clone())?;
    match plan {
        capability::GatePlan::RejectBeforeAuthority { .. } => Ok(CommandAdmission::Rejected),
        capability::GatePlan::ObserveCompatibility { binding } => {
            let execution_id =
                stable_execution_id(binding.source_event_id(), binding.intent_hash())
                    .map_err(|_| RuntimeError::InvalidCommand("observe execution identity"))?;
            let work = execution::execution_work(execution_id, binding.to_snapshot())?;
            Ok(CommandAdmission::Observe { work })
        }
        capability::GatePlan::Persist {
            binding,
            disposition,
        } => {
            let persisted_plan = capability::GatePlan::Persist {
                binding: binding.clone(),
                disposition,
            };
            let before_log_seq = bridge
                .authority_delivery
                .store()
                .state()
                .projection
                .head_log_seq;
            let fence = bridge.authority_delivery.store().fence();
            let execution_id = bridge
                .authority_delivery
                .store_mut()
                .commit_gated_command_with_review(
                    &fence,
                    command,
                    persisted_plan,
                    review_proposal_context(),
                )?;
            broadcast_authority_events_since(bridge, before_log_seq);
            let projection_failed = !project_authority_views(bridge);
            match disposition {
                capability::GateDisposition::Query
                | capability::GateDisposition::Dispatch
                | capability::GateDisposition::DispatchCompatibility => {
                    Ok(CommandAdmission::Durable {
                        execution_id,
                        projection_failed,
                    })
                }
                capability::GateDisposition::Park => {
                    Ok(CommandAdmission::Parked { projection_failed })
                }
                capability::GateDisposition::Refuse => {
                    Ok(CommandAdmission::Refused { projection_failed })
                }
            }
        }
    }
}

async fn dispatch_admission(
    bridge: Arc<tokio::sync::Mutex<BridgeState>>,
    admission: CommandAdmission,
) {
    match admission {
        CommandAdmission::Durable {
            execution_id,
            projection_failed,
        } => {
            let _ = execution_id;
            if projection_failed {
                schedule_authority_projection_retry(bridge.clone());
            }
            schedule_execution(bridge);
        }
        CommandAdmission::Observe { work } => {
            let sender = { bridge.lock().await.execution_sender.clone() };
            let _ = sender.send(work);
        }
        CommandAdmission::Parked { projection_failed }
        | CommandAdmission::Refused { projection_failed } => {
            if projection_failed {
                schedule_authority_projection_retry(bridge);
            }
        }
        CommandAdmission::Rejected => {}
    }
}

#[derive(Debug)]
enum PiAdapterInput {
    Command(capability::CommandIntent),
    StreamingDelta {
        app_id: String,
        external_source_event_id: String,
        delta: String,
    },
    CorrelatedResponse {
        app_id: String,
        external_source_event_id: String,
        data: String,
        code: Option<String>,
    },
    CorrelatedEnd {
        app_id: String,
        external_source_event_id: String,
        final_text: String,
        code: Option<String>,
    },
}

fn validate_transport_id(value: &str) -> Result<(), RuntimeError> {
    if value.is_empty() || value.len() > 128 || value.starts_with("execution:") {
        Err(RuntimeError::InvalidCommand("transport identity"))
    } else {
        Ok(())
    }
}

fn pi_command_source(
    command_id: Option<String>,
    connection_epoch: u64,
    sequence: &mut u64,
) -> Result<String, RuntimeError> {
    if let Some(command_id) = command_id {
        validate_transport_id(&command_id)?;
        return Ok(command_id);
    }
    *sequence = sequence.checked_add(1).ok_or(RuntimeError::InvalidCommand(
        "Pi command sequence exhausted",
    ))?;
    Ok(format!("pi:{connection_epoch}:{sequence}"))
}

fn pi_command(
    source_event_id: String,
    app_id: String,
    action: &str,
    payload: serde_json::Value,
) -> Result<PiAdapterInput, RuntimeError> {
    let intent = ExecutionIntent::try_new(action, payload)
        .map_err(|_| RuntimeError::InvalidCommand("Pi execution intent"))?;
    Ok(PiAdapterInput::Command(capability::CommandIntent {
        source_event_id,
        app_id,
        principal: Principal {
            id: capability::PI_LOOPBACK_PRINCIPAL.to_owned(),
        },
        intent,
    }))
}

fn adapt_pi_message(
    message: PiToHarnessMsg,
    connection_epoch: u64,
    sequence: &mut u64,
) -> Result<PiAdapterInput, RuntimeError> {
    match message {
        PiToHarnessMsg::Launch {
            app_id,
            splash_body,
            command_id,
        } => pi_command(
            pi_command_source(command_id, connection_epoch, sequence)?,
            app_id,
            "app.launch",
            serde_json::json!({"splash_body": splash_body}),
        ),
        PiToHarnessMsg::Clear { app_id, command_id } => pi_command(
            pi_command_source(command_id, connection_epoch, sequence)?,
            app_id,
            "app.clear",
            serde_json::json!({}),
        ),
        PiToHarnessMsg::Debug {
            app_id,
            command,
            params,
            command_id,
        } => {
            if !matches!(
                command.as_str(),
                "widget_dump" | "widget_snapshot" | "widget_query" | "click" | "type_text"
            ) {
                return Err(RuntimeError::InvalidCommand("unknown debug command"));
            }
            pi_command(
                pi_command_source(command_id, connection_epoch, sequence)?,
                app_id,
                &format!("host.debug.{command}"),
                serde_json::json!({"params": params}),
            )
        }
        PiToHarnessMsg::SendPiResponse {
            app_id,
            data,
            source_event_id,
            code,
            command_id,
        } => {
            if let Some(command_id) = command_id.as_deref() {
                validate_transport_id(command_id)?;
            }
            match (source_event_id, code) {
                (Some(source_event_id), FieldPresence::Present(code)) => {
                    validate_transport_id(&source_event_id)?;
                    Ok(PiAdapterInput::CorrelatedResponse {
                        app_id,
                        external_source_event_id: source_event_id,
                        data,
                        code,
                    })
                }
                (None, FieldPresence::Missing) => pi_command(
                    pi_command_source(command_id, connection_epoch, sequence)?,
                    app_id,
                    "agent.response.deliver",
                    serde_json::json!({"data": data}),
                ),
                _ => Err(RuntimeError::InvalidCommand(
                    "partial send_pi_response correlation",
                )),
            }
        }
        PiToHarnessMsg::SendStreamingDelta {
            app_id,
            source_event_id,
            delta,
        } => {
            validate_transport_id(&source_event_id)?;
            if app_id.is_empty() || app_id.len() > 128 || delta.len() > 65_536 {
                return Err(RuntimeError::InvalidCommand("streaming delta bounds"));
            }
            Ok(PiAdapterInput::StreamingDelta {
                app_id,
                external_source_event_id: source_event_id,
                delta,
            })
        }
        PiToHarnessMsg::SendStreamingEnd {
            app_id,
            final_text,
            source_event_id,
            code,
            command_id,
        } => {
            if let Some(command_id) = command_id.as_deref() {
                validate_transport_id(command_id)?;
            }
            match (source_event_id, code) {
                (Some(source_event_id), FieldPresence::Present(code)) => {
                    validate_transport_id(&source_event_id)?;
                    Ok(PiAdapterInput::CorrelatedEnd {
                        app_id,
                        external_source_event_id: source_event_id,
                        final_text,
                        code,
                    })
                }
                (None, FieldPresence::Missing) => pi_command(
                    pi_command_source(command_id, connection_epoch, sequence)?,
                    app_id,
                    "agent.response.completed",
                    serde_json::json!({"final_text": final_text}),
                ),
                _ => Err(RuntimeError::InvalidCommand(
                    "partial send_streaming_end correlation",
                )),
            }
        }
        PiToHarnessMsg::GetDoc { command_id } => pi_command(
            pi_command_source(command_id, connection_epoch, sequence)?,
            "runtime".into(),
            "runtime.get_doc",
            serde_json::json!({}),
        ),
        PiToHarnessMsg::Exit { command_id } => pi_command(
            pi_command_source(command_id, connection_epoch, sequence)?,
            "harness".into(),
            "harness.exit",
            serde_json::json!({}),
        ),
    }
}

fn legacy_response_source_id(
    runtime_doc_incarnation: &str,
    app_id: &str,
    version: u64,
    response: &str,
) -> String {
    let canonical_response =
        shared::cfp_lite::canonical_json(&serde_json::Value::String(response.to_owned()));
    let mut hasher = blake3::Hasher::new();
    hasher.update(b"a2app:legacy-runtime-doc:v1\0");
    for value in [
        runtime_doc_incarnation,
        app_id,
        &version.to_string(),
        &canonical_response,
    ] {
        hasher.update(&(value.len() as u64).to_le_bytes());
        hasher.update(value.as_bytes());
    }
    format!("legacy-runtime-doc:{}", hasher.finalize().to_hex())
}

fn legacy_agent_command(
    source_event_id: &str,
    app_id: &str,
    response: &str,
) -> Result<Option<capability::CommandIntent>, RuntimeError> {
    let (action, payload) = if let Some(message) = response.strip_prefix("ai:ask:") {
        ("agent.ask", serde_json::json!({"message": message}))
    } else if let Some(system_prompt) = response.strip_prefix("ai:init:") {
        (
            "agent.session.init",
            serde_json::json!({"system_prompt": system_prompt}),
        )
    } else {
        return Ok(None);
    };
    let intent = ExecutionIntent::try_new(action, payload)
        .map_err(|_| RuntimeError::InvalidCommand("legacy execution intent"))?;
    Ok(Some(capability::CommandIntent {
        source_event_id: source_event_id.to_owned(),
        app_id: app_id.to_owned(),
        principal: Principal {
            id: "transport:legacy-runtime-doc".into(),
        },
        intent,
    }))
}

fn is_lower_hex_id(value: &str, prefix: &str) -> bool {
    value.strip_prefix(prefix).is_some_and(|suffix| {
        suffix.len() == 64
            && suffix
                .bytes()
                .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
    })
}

fn is_reviewed_host_pi_recovery_binding(binding: &GateBindingV1) -> bool {
    binding
        .principal()
        .id
        .strip_prefix("transport:makepad-host:")
        .is_some_and(|channel_id| !channel_id.is_empty())
        && is_lower_hex_id(binding.source_event_id(), "ingress-command:")
        && binding.effective_decision() == EffectiveDecision::ReviewedDispatch
        && binding.permission() == Some(PermissionLevel::RequiresConfirmation)
        && binding.executor_kind() == Some(ExecutorKind::PiAgent)
        && binding.review_authorization_id().is_some()
}

fn rebuild_pi_context_from_durable_binding(
    binding: &GateBindingV1,
) -> Result<Option<PiDeliveryContext>, execution::ExecutionFailure> {
    if binding.principal().id != "transport:legacy-runtime-doc"
        && !is_reviewed_host_pi_recovery_binding(binding)
    {
        return Ok(None);
    }
    let response = match binding.intent().action() {
        "agent.ask" => format!("ai:ask:{}", payload_string(binding, "message")?),
        "agent.session.init" => {
            format!("ai:init:{}", payload_string(binding, "system_prompt")?)
        }
        _ => return Ok(None),
    };
    let external_source_event_id = binding.source_event_id().to_owned();
    let body = serde_json::to_string(&HarnessToPiMsg::UserResponse {
        app_id: binding.scope().app_id.clone(),
        response,
        source_event_id: external_source_event_id.clone(),
    })
    .map_err(|_| execution::ExecutionFailure::new("legacy-pi-context-encode"))?;
    Ok(Some(PiDeliveryContext {
        external_source_event_id,
        body,
    }))
}

fn work_identity(
    work: &execution::ExecutionWork,
) -> Result<(String, GateBindingV1), execution::ExecutionFailure> {
    let (execution_id, snapshot) = match work {
        execution::ExecutionWork::Query {
            execution_id,
            binding,
        }
        | execution::ExecutionWork::Effect {
            execution_id,
            binding,
        }
        | execution::ExecutionWork::Control {
            execution_id,
            binding,
        } => (execution_id.clone(), binding.clone()),
    };
    let binding = GateBindingV1::try_from_snapshot(snapshot)
        .map_err(|_| execution::ExecutionFailure::new("invalid-gate-binding"))?;
    Ok((execution_id, binding))
}

fn payload_string(
    binding: &GateBindingV1,
    field: &str,
) -> Result<String, execution::ExecutionFailure> {
    binding
        .intent()
        .payload()
        .get(field)
        .and_then(serde_json::Value::as_str)
        .map(str::to_owned)
        .ok_or_else(|| execution::ExecutionFailure::new("invalid-executor-payload"))
}

fn pending_app_matches(agent: &AgentDoc, app_id: &str) -> bool {
    agent
        .pending_app
        .as_ref()
        .is_some_and(|pending| pending.id == app_id)
}

fn execute_launch(
    document: &DocHandle,
    binding: &GateBindingV1,
) -> Result<Option<String>, execution::ExecutionFailure> {
    let app_id = binding.scope().app_id.clone();
    let splash_body = payload_string(binding, "splash_body")?;
    document.with_document(|document| {
        use autosurgeon::{hydrate, reconcile};
        let mut agent: AgentDoc = hydrate(document).unwrap_or_default();
        agent.user_response = None;
        agent.error_message = None;
        agent.pi_response = None;
        agent.streaming_text = None;
        agent.debug_command = None;
        agent.debug_response = None;
        agent.pending_app = Some(shared::PendingApp {
            id: app_id.clone(),
            splash_body: splash_body.clone(),
            status: shared::AppStatus::Pending,
        });
        agent.extension_requests = true;
        let mut tx = document.transaction();
        let _ = reconcile(&mut tx, &agent);
        tx.commit();
    });
    document.with_document(|document| {
        use autosurgeon::{hydrate, reconcile};
        let mut agent: AgentDoc = hydrate(document).unwrap_or_default();
        if let Some(ref mut pending) = agent.pending_app
            && pending.id == app_id
        {
            pending.status = shared::AppStatus::Launched;
        }
        let mut tx = document.transaction();
        let _ = reconcile(&mut tx, &agent);
        tx.commit();
    });
    Ok(None)
}

fn execute_clear(
    document: &DocHandle,
    binding: &GateBindingV1,
) -> Result<Option<String>, execution::ExecutionFailure> {
    let app_id = binding.scope().app_id.clone();
    document.with_document(|document| {
        use autosurgeon::{hydrate, reconcile};
        let mut agent: AgentDoc = hydrate(document).unwrap_or_default();
        if agent
            .pending_app
            .as_ref()
            .is_some_and(|pending| pending.id != app_id)
        {
            return Err(execution::ExecutionFailure::new("app-scope-mismatch"));
        }
        agent.pending_app = None;
        agent.extension_requests = true;
        let mut tx = document.transaction();
        let _ = reconcile(&mut tx, &agent);
        tx.commit();
        Ok(None)
    })
}

fn execute_get_doc(
    document: &DocHandle,
    pi_tx: &tokio::sync::broadcast::Sender<String>,
    binding: &GateBindingV1,
) -> Result<Option<String>, execution::ExecutionFailure> {
    if binding.scope().app_id != "runtime" {
        return Err(execution::ExecutionFailure::new("runtime-scope-mismatch"));
    }
    let message = document.with_document(|document| {
        use autosurgeon::hydrate;
        let agent: AgentDoc = hydrate(document).unwrap_or_default();
        HarnessToPiMsg::DocState {
            app_id: agent.pending_app.as_ref().map(|app| app.id.clone()),
            user_response: agent.user_response,
            error_message: agent.error_message,
            status: agent.pending_app.as_ref().map(|app| match app.status {
                shared::AppStatus::Pending => "Pending".to_owned(),
                shared::AppStatus::Launched => "Launched".to_owned(),
            }),
            pi_response: agent.pi_response,
            panic_backtrace: agent.panic_backtrace,
        }
    });
    let json = serde_json::to_string(&message)
        .map_err(|_| execution::ExecutionFailure::new("doc-state-encode"))?;
    let _ = pi_tx.send(json);
    Ok(None)
}

fn execute_pi_response(
    document: &DocHandle,
    app_id: &str,
    data: &str,
) -> Result<Option<String>, execution::ExecutionFailure> {
    document.with_document(|document| {
        use autosurgeon::{hydrate, reconcile};
        let mut agent: AgentDoc = hydrate(document).unwrap_or_default();
        if !pending_app_matches(&agent, app_id) {
            return Err(execution::ExecutionFailure::new("app-scope-mismatch"));
        }
        agent.pi_response = Some(data.to_owned());
        agent.streaming_text = None;
        agent.extension_requests = true;
        let mut tx = document.transaction();
        let _ = reconcile(&mut tx, &agent);
        tx.commit();
        Ok(None)
    })
}

fn execute_streaming_delta(
    document: &DocHandle,
    app_id: &str,
    delta: &str,
) -> Result<(), execution::ExecutionFailure> {
    document.with_document(|document| {
        use autosurgeon::{hydrate, reconcile};
        let mut agent: AgentDoc = hydrate(document).unwrap_or_default();
        if !pending_app_matches(&agent, app_id) {
            return Err(execution::ExecutionFailure::new("app-scope-mismatch"));
        }
        let existing = agent.streaming_text.unwrap_or_default();
        agent.streaming_text = Some(existing + delta);
        agent.extension_requests = true;
        let mut tx = document.transaction();
        let _ = reconcile(&mut tx, &agent);
        tx.commit();
        Ok(())
    })
}

async fn execute_streaming_end(
    bridge: Arc<tokio::sync::Mutex<BridgeState>>,
    execution_id: &str,
    app_id: &str,
    final_text: &str,
) -> Result<Option<String>, execution::ExecutionFailure> {
    loop {
        let (document, observed_version) = {
            let bridge = bridge.lock().await;
            let document = bridge.doc.clone();
            let version = document.with_document(|document| {
                use autosurgeon::hydrate;
                let agent: AgentDoc = hydrate(document).unwrap_or_default();
                agent.user_response_version
            });
            (document, version)
        };
        let next_version = observed_version
            .checked_add(1)
            .ok_or_else(|| execution::ExecutionFailure::new("user-response-version-exhausted"))?;
        {
            let mut bridge = bridge.lock().await;
            if !bridge.record_runtime_execution(execution_id) {
                return Ok(None);
            }
            bridge.suppress_user_response_version(next_version);
        }

        let mutation = document.with_document(|document| {
            use autosurgeon::{hydrate, reconcile};
            let mut agent: AgentDoc = hydrate(document).unwrap_or_default();
            if !pending_app_matches(&agent, app_id) {
                return Err("app-scope-mismatch");
            }
            if agent.user_response_version != observed_version {
                return Err("version-raced");
            }
            agent.pi_response = Some(final_text.to_owned());
            agent.streaming_text = None;
            agent.extension_requests = true;
            agent.user_response = Some(final_text.to_owned());
            agent.user_response_version = next_version;
            let mut tx = document.transaction();
            let _ = reconcile(&mut tx, &agent);
            tx.commit();
            Ok(())
        });
        if mutation.is_ok() {
            return Ok(None);
        }
        {
            let mut bridge = bridge.lock().await;
            bridge.rollback_runtime_execution(execution_id);
            bridge
                .suppressed_user_response_versions
                .remove(&next_version);
        }
        if mutation == Err("version-raced") {
            continue;
        }
        return Err(execution::ExecutionFailure::new("app-scope-mismatch"));
    }
}

fn execute_exit(
    document: &DocHandle,
    binding: &GateBindingV1,
    apply_control: bool,
) -> Result<Option<String>, execution::ExecutionFailure> {
    if binding.scope().app_id != "harness" {
        return Err(execution::ExecutionFailure::new("harness-scope-mismatch"));
    }
    if apply_control {
        document.with_document(|document| {
            use autosurgeon::{hydrate, reconcile};
            let mut agent: AgentDoc = hydrate(document).unwrap_or_default();
            agent.should_exit = true;
            let mut tx = document.transaction();
            let _ = reconcile(&mut tx, &agent);
            tx.commit();
        });
    }
    Ok(None)
}

async fn execute_debug(
    bridge: Arc<tokio::sync::Mutex<BridgeState>>,
    execution_id: &str,
    execution_epoch: u64,
    observe: bool,
    binding: &GateBindingV1,
) -> Result<Option<String>, execution::ExecutionFailure> {
    let command = binding
        .intent()
        .action()
        .strip_prefix("host.debug.")
        .ok_or_else(|| execution::ExecutionFailure::new("invalid-debug-action"))?
        .to_owned();
    let params = payload_string(binding, "params")?;
    let app_id = binding.scope().app_id.clone();
    let (event_tx, mut event_rx) = tokio::sync::mpsc::unbounded_channel();
    let (document, pending_interaction) = {
        let mut bridge = bridge.lock().await;
        if bridge.active_waiter.is_some() {
            return Err(execution::ExecutionFailure::new("execution-waiter-busy"));
        }
        bridge.active_waiter = Some(ActiveExecutionWaiter {
            execution_id: execution_id.to_owned(),
            authority_source_event_id: binding.source_event_id().to_owned(),
            external_source_event_id: binding.source_event_id().to_owned(),
            app_id: app_id.clone(),
            action: binding.intent().action().to_owned(),
            execution_epoch,
            observe,
            allow_pi_refusal: false,
            pi_connection_epoch: None,
            write_succeeded: false,
            sender: event_tx,
        });
        (bridge.doc.clone(), bridge.pending_interaction.clone())
    };

    let written = document.with_document(|document| {
        use autosurgeon::{hydrate, reconcile};
        let mut agent: AgentDoc = hydrate(document).unwrap_or_default();
        if !pending_app_matches(&agent, &app_id) {
            return false;
        }
        agent.debug_response = None;
        agent.debug_command = Some(shared::DebugCommand {
            command: command.clone(),
            params: params.clone(),
        });
        let mut tx = document.transaction();
        let _ = reconcile(&mut tx, &agent);
        tx.commit();
        true
    });
    if !written {
        let mut bridge = bridge.lock().await;
        bridge.active_waiter = None;
        return Err(execution::ExecutionFailure::new("app-scope-mismatch"));
    }
    if matches!(command.as_str(), "click" | "type_text") {
        pending_interaction.store(true, Ordering::SeqCst);
    }

    let result = loop {
        match event_rx.recv().await {
            Some(CorrelatedEvent::DebugResponse(result)) => break Ok(result),
            Some(CorrelatedEvent::ConnectionLost) => {
                break Err(execution::ExecutionFailure::reconcile("debug-channel-lost"));
            }
            Some(_) => continue,
            None => {
                break Err(execution::ExecutionFailure::reconcile(
                    "debug-waiter-closed",
                ));
            }
        }
    };
    let mut bridge_guard = bridge.lock().await;
    if bridge_guard
        .active_waiter
        .as_ref()
        .is_some_and(|waiter| waiter.execution_id == execution_id)
    {
        bridge_guard.active_waiter = None;
    }
    drop(bridge_guard);
    let result = result?;
    if result.len() > 1_048_576 {
        return Err(execution::ExecutionFailure::new("debug-response-oversize"));
    }
    document.with_document(|document| {
        use autosurgeon::{hydrate, reconcile};
        let mut agent: AgentDoc = hydrate(document).unwrap_or_default();
        if pending_app_matches(&agent, &app_id) {
            agent.debug_response = None;
            let mut tx = document.transaction();
            let _ = reconcile(&mut tx, &agent);
            tx.commit();
        }
    });
    let pi_tx = { bridge.lock().await.pi_tx.clone() };
    let message = HarnessToPiMsg::DebugResponse {
        app_id,
        result: result.clone(),
    };
    if let Ok(json) = serde_json::to_string(&message) {
        let _ = pi_tx.send(json);
    }
    Ok(Some(format!(
        "debug:{}",
        blake3::hash(result.as_bytes()).to_hex()
    )))
}

async fn send_legacy_pi_effect(
    bridge: Arc<tokio::sync::Mutex<BridgeState>>,
    execution_id: &str,
    body: String,
) -> Result<u64, execution::ExecutionFailure> {
    loop {
        let (registered, notify) = {
            let bridge = bridge.lock().await;
            (
                bridge.authority_delivery.registered_sender(),
                bridge.pi_sender_notify.clone(),
            )
        };
        let Some(registered) = registered else {
            notify.notified().await;
            continue;
        };
        let (completion, completion_rx) = tokio::sync::oneshot::channel();
        let item = PiForwardItem::TypedDelivery {
            body: body.clone(),
            delivery_id: execution_id.to_owned(),
            event_id: execution_id.to_owned(),
            completion,
        };
        if registered.sender.send(item).is_err() {
            notify.notified().await;
            continue;
        }
        match completion_rx.await {
            Ok(Ok(())) => return Ok(registered.connection_epoch),
            // Re-check immediately: a replacement sender may already have
            // registered before the old completion reported failure.
            Ok(Err(_)) | Err(_) => continue,
        }
    }
}

async fn send_linked_pi_effect(
    bridge: Arc<tokio::sync::Mutex<BridgeState>>,
) -> Result<u64, execution::ExecutionFailure> {
    loop {
        let (prepared, notify) = {
            let mut bridge = bridge.lock().await;
            let notify = bridge.pi_sender_notify.clone();
            let prepared = bridge.authority_delivery.prepare_typed_delivery_dispatch();
            (prepared, notify)
        };
        match prepared {
            PrepareTypedDeliveryDispatch::NoSender => notify.notified().await,
            PrepareTypedDeliveryDispatch::Empty => {
                return Err(execution::ExecutionFailure::new(
                    "linked-pi-delivery-missing",
                ));
            }
            PrepareTypedDeliveryDispatch::AlreadyInFlight => {
                let (attempt_epoch, retry, projection_failed) = {
                    let mut bridge = bridge.lock().await;
                    let attempt_epoch = bridge
                        .authority_delivery
                        .in_flight
                        .as_ref()
                        .map(|attempt| attempt.connection_epoch);
                    let current_epoch = bridge
                        .authority_delivery
                        .registered_sender()
                        .map(|sender| sender.connection_epoch);
                    if attempt_epoch.is_some() && current_epoch != attempt_epoch {
                        bridge
                            .authority_delivery
                            .abandon_in_flight_after_connection_loss(
                                attempt_epoch.expect("checked as present"),
                            );
                        return Err(execution::ExecutionFailure::reconcile(
                            "pi-connection-lost-with-removal-pending",
                        ));
                    }
                    let retry = bridge.authority_delivery.retry_typed_delivery_removal();
                    let projection_failed =
                        matches!(&retry, Ok(FinishTypedDelivery::DurablyRemoved))
                            && !project_authority_views(&mut bridge);
                    (attempt_epoch, retry, projection_failed)
                };
                if projection_failed {
                    schedule_authority_projection_retry(bridge.clone());
                }
                match retry {
                    Ok(FinishTypedDelivery::DurablyRemoved) => {
                        return attempt_epoch.ok_or_else(|| {
                            execution::ExecutionFailure::reconcile(
                                "linked-removal-attempt-epoch-missing",
                            )
                        });
                    }
                    Ok(_) => notify.notified().await,
                    Err(_) => tokio::time::sleep(Duration::from_millis(25)).await,
                }
            }
            PrepareTypedDeliveryDispatch::Prepared(prepared) => {
                let connection_epoch = prepared.attempt.connection_epoch;
                let pending = match prepared.enqueue() {
                    Ok(pending) => pending,
                    Err(write) => {
                        let mut bridge = bridge.lock().await;
                        let _ = bridge.authority_delivery.finish_typed_delivery(write);
                        drop(bridge);
                        continue;
                    }
                };
                let write = pending.wait().await;
                let (finish, projection_failed) = {
                    let mut bridge = bridge.lock().await;
                    let finish = bridge.authority_delivery.finish_typed_delivery(write);
                    let projection_failed =
                        matches!(&finish, Ok(FinishTypedDelivery::DurablyRemoved))
                            && !project_authority_views(&mut bridge);
                    (finish, projection_failed)
                };
                if projection_failed {
                    schedule_authority_projection_retry(bridge.clone());
                }
                match finish {
                    Ok(FinishTypedDelivery::DurablyRemoved) => return Ok(connection_epoch),
                    Ok(FinishTypedDelivery::RetainedAfterWriteFailure) => continue,
                    Ok(FinishTypedDelivery::IgnoredStaleAttempt) => {
                        return Err(execution::ExecutionFailure::reconcile(
                            "stale-pi-write-completion",
                        ));
                    }
                    Err(_) => {
                        {
                            let mut bridge = bridge.lock().await;
                            if let Some(waiter) = bridge.active_waiter.as_mut() {
                                waiter.pi_connection_epoch = Some(connection_epoch);
                                waiter.write_succeeded = true;
                            }
                        }
                        loop {
                            tokio::time::sleep(Duration::from_millis(25)).await;
                            let (retry, projection_failed) = {
                                let mut bridge = bridge.lock().await;
                                let current_epoch = bridge
                                    .authority_delivery
                                    .registered_sender()
                                    .map(|sender| sender.connection_epoch);
                                if current_epoch != Some(connection_epoch) {
                                    bridge
                                        .authority_delivery
                                        .abandon_in_flight_after_connection_loss(connection_epoch);
                                    return Err(execution::ExecutionFailure::reconcile(
                                        "pi-connection-lost-with-removal-pending",
                                    ));
                                }
                                let retry =
                                    bridge.authority_delivery.retry_typed_delivery_removal();
                                let projection_failed =
                                    matches!(&retry, Ok(FinishTypedDelivery::DurablyRemoved))
                                        && !project_authority_views(&mut bridge);
                                (retry, projection_failed)
                            };
                            if projection_failed {
                                schedule_authority_projection_retry(bridge.clone());
                            }
                            match retry {
                                Ok(FinishTypedDelivery::DurablyRemoved) => {
                                    return Ok(connection_epoch);
                                }
                                Ok(_) => continue,
                                Err(_) => continue,
                            }
                        }
                    }
                }
            }
        }
    }
}

async fn execute_pi_agent_delivery(
    bridge: Arc<tokio::sync::Mutex<BridgeState>>,
    execution_id: &str,
    execution_epoch: u64,
    observe: bool,
    binding: &GateBindingV1,
) -> Result<Option<String>, execution::ExecutionFailure> {
    let app_id = binding.scope().app_id.clone();
    let action = binding.intent().action().to_owned();
    let (event_tx, mut event_rx) = tokio::sync::mpsc::unbounded_channel();
    let (linked, body, external_source_event_id) = {
        let mut bridge = bridge.lock().await;
        if bridge.active_waiter.is_some() {
            return Err(execution::ExecutionFailure::new("execution-waiter-busy"));
        }
        let linked_entry = bridge
            .authority_delivery
            .store()
            .state()
            .pi_outbox
            .first()
            .filter(|entry| entry.execution_id.as_deref() == Some(execution_id))
            .cloned();
        let context = bridge.pi_delivery_contexts.remove(execution_id);
        let (linked, body, external_source_event_id) = if let Some(entry) = linked_entry {
            (true, entry.body, entry.event_id)
        } else if let Some(context) = context {
            (false, context.body, context.external_source_event_id)
        } else if let Some(context) = rebuild_pi_context_from_durable_binding(binding)? {
            (false, context.body, context.external_source_event_id)
        } else {
            return Err(execution::ExecutionFailure::new(
                "Pi delivery context missing",
            ));
        };
        bridge.active_waiter = Some(ActiveExecutionWaiter {
            execution_id: execution_id.to_owned(),
            authority_source_event_id: binding.source_event_id().to_owned(),
            external_source_event_id: external_source_event_id.clone(),
            app_id: app_id.clone(),
            action: action.clone(),
            execution_epoch,
            observe,
            allow_pi_refusal: true,
            pi_connection_epoch: None,
            write_succeeded: false,
            sender: event_tx,
        });
        (linked, body, external_source_event_id)
    };

    let connection_epoch_result = if linked {
        send_linked_pi_effect(bridge.clone()).await
    } else {
        send_legacy_pi_effect(bridge.clone(), execution_id, body).await
    };
    let connection_epoch = match connection_epoch_result {
        Ok(connection_epoch) => connection_epoch,
        Err(error) => {
            let mut bridge = bridge.lock().await;
            if bridge
                .active_waiter
                .as_ref()
                .is_some_and(|waiter| waiter.execution_id == execution_id)
            {
                bridge.active_waiter = None;
            }
            return Err(error);
        }
    };
    {
        let mut bridge = bridge.lock().await;
        let current_epoch = bridge
            .authority_delivery
            .registered_sender()
            .map(|sender| sender.connection_epoch);
        let Some(waiter) = bridge.active_waiter.as_mut() else {
            return Err(execution::ExecutionFailure::reconcile(
                "Pi waiter disappeared",
            ));
        };
        waiter.pi_connection_epoch = Some(connection_epoch);
        waiter.write_succeeded = true;
        if current_epoch != Some(connection_epoch) {
            let _ = waiter.sender.send(CorrelatedEvent::ConnectionLost);
        }
    }

    let document = { bridge.lock().await.doc.clone() };
    let result = loop {
        match event_rx.recv().await {
            Some(CorrelatedEvent::AgentResponse { data, code }) => {
                if data == "[Pi action rejected]" && code.as_deref() == Some("PiActionRejected") {
                    break Err(execution::ExecutionFailure::new("PiActionRejected"));
                }
                if let Err(error) = execute_pi_response(&document, &app_id, &data) {
                    break Err(error);
                }
                if action == "agent.session.init" {
                    break match code {
                        None => Ok(None),
                        Some(code) => Err(execution::ExecutionFailure::new(code)),
                    };
                }
                if action != "agent.ask" {
                    break Err(execution::ExecutionFailure::new("response-action-mismatch"));
                }
                if let Some(code) = code {
                    break Err(execution::ExecutionFailure::new(code));
                }
            }
            Some(CorrelatedEvent::StreamingDelta(delta)) => {
                if action != "agent.ask" {
                    continue;
                }
                if let Err(error) = execute_streaming_delta(&document, &app_id, &delta) {
                    break Err(error);
                }
            }
            Some(CorrelatedEvent::StreamingEnd { final_text, code }) => {
                if action != "agent.ask" {
                    continue;
                }
                if let Err(error) =
                    execute_streaming_end(bridge.clone(), execution_id, &app_id, &final_text).await
                {
                    break Err(error);
                }
                break match code {
                    None => Ok(None),
                    Some(code) => Err(execution::ExecutionFailure::new(code)),
                };
            }
            Some(CorrelatedEvent::ConnectionLost) => {
                break Err(execution::ExecutionFailure::reconcile(
                    "pi-connection-lost-after-write",
                ));
            }
            Some(CorrelatedEvent::DebugResponse(_)) => continue,
            None => {
                break Err(execution::ExecutionFailure::reconcile(
                    "pi-correlation-channel-closed",
                ));
            }
        }
    };
    let mut bridge = bridge.lock().await;
    if bridge.active_waiter.as_ref().is_some_and(|waiter| {
        waiter.execution_id == execution_id
            && waiter.external_source_event_id == external_source_event_id
    }) {
        bridge.active_waiter = None;
    }
    result
}

async fn execute_work(
    bridge: Arc<tokio::sync::Mutex<BridgeState>>,
    work: execution::ExecutionWork,
) -> execution::ExecutionCompletion {
    let (execution_id, binding) = match work_identity(&work) {
        Ok(parts) => parts,
        Err(error) => {
            return execution::ExecutionCompletion {
                execution_id: "execution:invalid".into(),
                epoch: 0,
                result: Err(error),
            };
        }
    };
    let (document, pi_tx, execution_epoch, observe) = {
        let bridge = bridge.lock().await;
        let epoch = bridge
            .execution_runtime
            .in_flight()
            .filter(|(active_id, _)| *active_id == execution_id)
            .map(|(_, epoch)| epoch)
            .unwrap_or(0);
        (bridge.doc.clone(), bridge.pi_tx.clone(), epoch, epoch == 0)
    };
    let action = binding.intent().action();
    let result = match action {
        "app.launch" => execute_launch(&document, &binding),
        "app.clear" => execute_clear(&document, &binding),
        "runtime.get_doc" => execute_get_doc(&document, &pi_tx, &binding),
        "agent.response.deliver" => payload_string(&binding, "data")
            .and_then(|data| execute_pi_response(&document, &binding.scope().app_id, &data)),
        "agent.response.completed" => match payload_string(&binding, "final_text") {
            Ok(text) => {
                execute_streaming_end(
                    bridge.clone(),
                    &execution_id,
                    &binding.scope().app_id,
                    &text,
                )
                .await
            }
            Err(error) => Err(error),
        },
        "harness.exit" => execute_exit(&document, &binding, false),
        action
            if action.starts_with("host.debug.")
                && matches!(
                    binding.executor_kind(),
                    Some(ExecutorKind::InteractiveDebug | ExecutorKind::RuntimeQuery)
                ) =>
        {
            execute_debug(
                bridge.clone(),
                &execution_id,
                execution_epoch,
                observe,
                &binding,
            )
            .await
        }
        _ if binding.executor_kind() == Some(ExecutorKind::PiAgent) => {
            execute_pi_agent_delivery(bridge, &execution_id, execution_epoch, observe, &binding)
                .await
        }
        _ => Err(execution::ExecutionFailure::new("executor-not-registered")),
    };
    execution::ExecutionCompletion {
        execution_id,
        epoch: execution_epoch,
        result,
    }
}

fn schedule_execution(bridge: Arc<tokio::sync::Mutex<BridgeState>>) {
    tokio::spawn(async move {
        let (prepared, projection_failed) = {
            let mut bridge = bridge.lock().await;
            let before_log_seq = bridge
                .authority_delivery
                .store()
                .state()
                .projection
                .head_log_seq;
            let BridgeState {
                execution_runtime,
                authority_delivery,
                ..
            } = &mut *bridge;
            let prepared = execution_runtime.prepare(authority_delivery.store_mut());
            match prepared {
                Ok(Some(prepared)) => {
                    broadcast_authority_events_since(&bridge, before_log_seq);
                    let projection_failed = !project_authority_views(&mut bridge);
                    (Some(prepared), projection_failed)
                }
                Ok(None) => (None, false),
                Err(error) => {
                    eprintln!("[harness] execution scheduling failed: {error}");
                    return;
                }
            }
        };
        if projection_failed {
            schedule_authority_projection_retry(bridge.clone());
        }
        let Some(prepared) = prepared else {
            return;
        };
        let result = prepared.send();
        let mut bridge = bridge.lock().await;
        bridge.execution_runtime.finish_send(result);
    });
}

fn complete_execution_and_publish(
    bridge: &mut BridgeState,
    completion: execution::ExecutionCompletion,
) -> Result<(bool, bool), execution::ExecutionRuntimeError> {
    let before_log_seq = bridge
        .authority_delivery
        .store()
        .state()
        .projection
        .head_log_seq;
    let committed = {
        let BridgeState {
            execution_runtime,
            authority_delivery,
            ..
        } = bridge;
        execution_runtime.complete(authority_delivery.store_mut(), completion)?
    };
    let projection_failed = if committed {
        // Keep the commit cursor, its exact new log tail, and the projection in
        // one bridge-lock critical section. Otherwise a concurrent commit can
        // be included in both broadcasters and surface duplicate/out-of-order
        // authority status messages.
        broadcast_authority_events_since(bridge, before_log_seq);
        !project_authority_views(bridge)
    } else {
        false
    };
    Ok((committed, projection_failed))
}

async fn run_execution_worker(
    bridge: Arc<tokio::sync::Mutex<BridgeState>>,
    mut receiver: tokio::sync::mpsc::UnboundedReceiver<execution::ExecutionWork>,
) {
    while let Some(work) = receiver.recv().await {
        let exit_binding = work_identity(&work)
            .ok()
            .filter(|(_, binding)| binding.intent().action() == "harness.exit")
            .map(|(_, binding)| binding);
        let completion = execute_work(bridge.clone(), work).await;
        let observe = completion.epoch == 0;
        let execution_succeeded = completion.result.is_ok();
        let (completed, projection_failed) = if observe {
            (execution_succeeded, false)
        } else {
            loop {
                let completion_result = {
                    let mut bridge = bridge.lock().await;
                    complete_execution_and_publish(&mut bridge, completion.clone())
                };
                match completion_result {
                    Ok(result) => break result,
                    Err(error) => {
                        eprintln!(
                            "[harness] terminal execution commit failed; retrying without re-execution: {error}"
                        );
                        tokio::time::sleep(Duration::from_millis(25)).await;
                    }
                }
            }
        };
        if projection_failed {
            schedule_authority_projection_retry(bridge.clone());
        }
        if completed {
            if execution_succeeded && let Some(binding) = exit_binding {
                let document = { bridge.lock().await.doc.clone() };
                let _ = execute_exit(&document, &binding, true);
            }
            if !observe {
                schedule_execution(bridge.clone());
            }
        }
    }
}

fn project_authority_views(bridge: &mut BridgeState) -> bool {
    let head_result = project_authority_head(&bridge.doc, bridge.authority_delivery.store());
    let gate_result = project_gate_execution_views(&bridge.doc, bridge.authority_delivery.store());
    let review_view_result = project_review_views(&bridge.doc, bridge.authority_delivery.store());
    let ack_result = bridge
        .ingress_runtime
        .project_authority_state(bridge.authority_delivery.store(), &bridge.ingress_doc);
    let review_ack_result = bridge
        .review_runtime
        .project_authority_state(bridge.authority_delivery.store(), &bridge.review_doc);
    if let Err(error) = &head_result {
        eprintln!("[harness] rebuildable authority-head projection failed: {error}");
    }
    if let Err(error) = &ack_result {
        eprintln!("[harness] rebuildable durable-ack projection failed: {error}");
    }
    if let Err(error) = &gate_result {
        eprintln!("[harness] rebuildable gate/execution projection failed: {error}");
    }
    if let Err(error) = &review_view_result {
        eprintln!("[harness] rebuildable review-view projection failed: {error}");
    }
    if let Err(error) = &review_ack_result {
        eprintln!("[harness] rebuildable review-ack projection failed: {error}");
    }
    head_result.is_ok()
        && ack_result.is_ok()
        && gate_result.is_ok()
        && review_view_result.is_ok()
        && review_ack_result.is_ok()
}

const PROJECTION_RETRY_ATTEMPTS: usize = 8;

fn schedule_authority_projection_retry(bridge: Arc<tokio::sync::Mutex<BridgeState>>) {
    tokio::spawn(async move {
        {
            let mut bridge = bridge.lock().await;
            if bridge.projection_retry_active {
                return;
            }
            bridge.projection_retry_active = true;
        }
        for attempt in 1..=PROJECTION_RETRY_ATTEMPTS {
            tokio::time::sleep(Duration::from_millis(250)).await;
            let projected = {
                let mut bridge = bridge.lock().await;
                if project_authority_views(&mut bridge) {
                    bridge.projection_retry_active = false;
                    true
                } else {
                    eprintln!(
                        "[harness] authority projection retry {attempt}/{PROJECTION_RETRY_ATTEMPTS} failed"
                    );
                    false
                }
            };
            if projected {
                return;
            }
        }
        let mut bridge = bridge.lock().await;
        bridge.projection_retry_active = false;
        eprintln!(
            "[harness] authority projection retry budget exhausted; durable Store remains authoritative"
        );
    });
}

impl BridgeState {
    fn record_runtime_execution(&mut self, execution_id: &str) -> bool {
        const MAX_RUNTIME_EXECUTION_IDS: usize = 1_024;
        if !self
            .applied_runtime_executions
            .insert(execution_id.to_owned())
        {
            return false;
        }
        self.applied_runtime_execution_order
            .push_back(execution_id.to_owned());
        while self.applied_runtime_execution_order.len() > MAX_RUNTIME_EXECUTION_IDS {
            if let Some(evicted) = self.applied_runtime_execution_order.pop_front() {
                self.applied_runtime_executions.remove(&evicted);
            }
        }
        true
    }

    fn rollback_runtime_execution(&mut self, execution_id: &str) {
        self.applied_runtime_executions.remove(execution_id);
        self.applied_runtime_execution_order
            .retain(|candidate| candidate != execution_id);
    }

    fn suppress_user_response_version(&mut self, version: u64) {
        const MAX_SUPPRESSED_VERSIONS: usize = 1_024;
        self.suppressed_user_response_versions.insert(version);
        while self.suppressed_user_response_versions.len() > MAX_SUPPRESSED_VERSIONS {
            let _ = self.suppressed_user_response_versions.pop_first();
        }
    }

    fn register_typed_sender(
        &mut self,
        sender: tokio::sync::mpsc::UnboundedSender<PiForwardItem>,
    ) -> Result<u64, RuntimeError> {
        let epoch = self.authority_delivery.register_sender(sender)?;
        // One active execution owns Pi delivery; notify_one retains a permit
        // when registration races just before the waiter is installed.
        self.pi_sender_notify.notify_one();
        Ok(epoch)
    }

    fn unregister_typed_sender(
        &mut self,
        sender: &tokio::sync::mpsc::UnboundedSender<PiForwardItem>,
    ) {
        self.authority_delivery.unregister_sender(sender);
        self.pi_sender_notify.notify_one();
    }
}

async fn run_ingress_change_loop(
    ingress_document: DocHandle,
    bridge: Arc<tokio::sync::Mutex<BridgeState>>,
) {
    // samod's change stream only reports future changes. Register it before
    // reading the current snapshot so preexisting items are processed now and
    // changes racing with that read are already queued for the next iteration.
    let mut ingress_changes = ingress_document.changes();
    loop {
        let projection_failed;
        let mut admissions = Vec::new();
        {
            let mut bridge = bridge.lock().await;
            let before_log_seq = bridge
                .authority_delivery
                .store()
                .state()
                .projection
                .head_log_seq;
            let BridgeState {
                ingress_runtime,
                authority_delivery,
                ..
            } = &mut *bridge;
            let process_result =
                ingress_runtime.process_document(authority_delivery.store_mut(), &ingress_document);
            if let Err(error) = process_result {
                eprintln!(
                    "[harness] ingress change rejected after preserving durable partial progress: {error}"
                );
            }
            broadcast_authority_events_since(&bridge, before_log_seq);
            let observe_commands = bridge.ingress_runtime.take_observe_commands();
            for observed in observe_commands {
                match accept_command(&mut bridge, observed.command) {
                    Ok(admission @ CommandAdmission::Observe { .. }) => {
                        if let CommandAdmission::Observe { work } = &admission
                            && let Ok((execution_id, _)) = work_identity(work)
                        {
                            bridge.pi_delivery_contexts.insert(
                                execution_id,
                                PiDeliveryContext {
                                    external_source_event_id: observed.external_source_event_id,
                                    body: observed.body,
                                },
                            );
                        }
                        admissions.push(admission);
                    }
                    Ok(admission) => admissions.push(admission),
                    Err(error) => eprintln!("[harness] observe admission failed: {error}"),
                }
            }
            projection_failed = !project_authority_views(&mut bridge);
        }
        if projection_failed {
            schedule_authority_projection_retry(bridge.clone());
        }
        for admission in admissions {
            dispatch_admission(bridge.clone(), admission).await;
        }
        schedule_execution(bridge.clone());

        if ingress_changes.next().await.is_none() {
            break;
        }
    }
}

async fn run_review_change_loop(
    review_document: DocHandle,
    bridge: Arc<tokio::sync::Mutex<BridgeState>>,
) {
    // Register first: samod reports only future changes, so this ordering
    // covers both preexisting responses and responses racing the snapshot.
    let mut review_changes = review_document.changes();
    loop {
        let projection_failed;
        {
            let mut bridge = bridge.lock().await;
            let before_log_seq = bridge
                .authority_delivery
                .store()
                .state()
                .projection
                .head_log_seq;
            let BridgeState {
                review_runtime,
                authority_delivery,
                ..
            } = &mut *bridge;
            if let Err(error) = review_runtime.process_document(
                authority_delivery.store_mut(),
                &review_document,
                unix_epoch_millis(),
            ) {
                eprintln!(
                    "[harness] review change rejected after preserving durable partial progress: {error}"
                );
            }
            broadcast_authority_events_since(&bridge, before_log_seq);
            projection_failed = !project_authority_views(&mut bridge);
        }
        if projection_failed {
            schedule_authority_projection_retry(bridge.clone());
        }
        schedule_execution(bridge.clone());

        if review_changes.next().await.is_none() {
            break;
        }
    }
}

async fn run_review_expiry_loop(bridge: Arc<tokio::sync::Mutex<BridgeState>>) {
    let mut interval = tokio::time::interval(Duration::from_secs(1));
    interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    loop {
        interval.tick().await;
        let (committed, projection_failed) = {
            let mut bridge = bridge.lock().await;
            let before_log_seq = bridge
                .authority_delivery
                .store()
                .state()
                .projection
                .head_log_seq;
            let fence = bridge.authority_delivery.store().fence();
            let committed = match bridge
                .authority_delivery
                .store_mut()
                .commit_due_review_expiries(&fence, unix_epoch_millis())
            {
                Ok(committed) => committed,
                Err(error) => {
                    eprintln!("[harness] review expiry commit failed: {error}");
                    false
                }
            };
            if committed {
                broadcast_authority_events_since(&bridge, before_log_seq);
            }
            let projection_failed = committed && !project_authority_views(&mut bridge);
            (committed, projection_failed)
        };
        if projection_failed {
            schedule_authority_projection_retry(bridge.clone());
        }
        if committed {
            schedule_execution(bridge.clone());
        }
    }
}

async fn route_correlated_pi_input(
    bridge: Arc<tokio::sync::Mutex<BridgeState>>,
    connection_epoch: u64,
    input: PiAdapterInput,
) -> Result<(), RuntimeError> {
    let (external_source_event_id, app_id, event) = match input {
        PiAdapterInput::StreamingDelta {
            app_id,
            external_source_event_id,
            delta,
        } => (
            external_source_event_id,
            app_id,
            CorrelatedEvent::StreamingDelta(delta),
        ),
        PiAdapterInput::CorrelatedResponse {
            app_id,
            external_source_event_id,
            data,
            code,
        } => (
            external_source_event_id,
            app_id,
            CorrelatedEvent::AgentResponse { data, code },
        ),
        PiAdapterInput::CorrelatedEnd {
            app_id,
            external_source_event_id,
            final_text,
            code,
        } => (
            external_source_event_id,
            app_id,
            CorrelatedEvent::StreamingEnd { final_text, code },
        ),
        PiAdapterInput::Command(_) => {
            return Err(RuntimeError::InvalidCommand(
                "authority command reached correlation router",
            ));
        }
    };

    let sender = {
        let mut bridge = bridge.lock().await;
        let current_connection = bridge
            .authority_delivery
            .registered_sender()
            .map(|sender| sender.connection_epoch);
        if current_connection != Some(connection_epoch) {
            return Err(RuntimeError::InvalidCommand("stale Pi connection"));
        }
        let (observe, authority_source, execution_id, execution_epoch, sender) = {
            let waiter = bridge
                .active_waiter
                .as_ref()
                .cloned()
                .ok_or(RuntimeError::InvalidCommand("late correlated Pi input"))?;
            if waiter.external_source_event_id != external_source_event_id
                || waiter.app_id != app_id
            {
                return Err(RuntimeError::InvalidCommand("Pi correlation mismatch"));
            }
            if let Some(waiter_epoch) = waiter.pi_connection_epoch {
                if waiter_epoch != connection_epoch {
                    return Err(RuntimeError::InvalidCommand("Pi connection epoch mismatch"));
                }
            }
            validate_correlated_event(&waiter.action, &event, waiter.allow_pi_refusal)?;
            (
                waiter.observe,
                waiter.authority_source_event_id.clone(),
                waiter.execution_id.clone(),
                waiter.execution_epoch,
                waiter.sender.clone(),
            )
        };
        if !observe {
            if bridge.execution_runtime.in_flight() != Some((&execution_id, execution_epoch)) {
                return Err(RuntimeError::InvalidCommand("Pi execution epoch mismatch"));
            }
            let state = bridge.authority_delivery.store().state();
            if state.source_execution_index.get(&authority_source) != Some(&execution_id) {
                return Err(RuntimeError::InvalidCommand(
                    "Pi authoritative source mismatch",
                ));
            }
            let execution = state
                .projection
                .executions
                .get(&execution_id)
                .ok_or(RuntimeError::InvalidCommand("Pi execution missing"))?;
            if execution.state != ExecutionState::DispatchStarted {
                return Err(RuntimeError::InvalidCommand("Pi execution is terminal"));
            }
        }
        if let Some(waiter) = bridge.active_waiter.as_mut()
            && waiter.pi_connection_epoch.is_none()
        {
            waiter.pi_connection_epoch = Some(connection_epoch);
        }
        sender
    };
    sender
        .send(event)
        .map_err(|_| RuntimeError::InvalidCommand("correlation waiter closed"))
}

fn validate_correlated_event(
    action: &str,
    event: &CorrelatedEvent,
    allow_pi_refusal: bool,
) -> Result<(), RuntimeError> {
    const MAX_FINAL_BYTES: usize = 1_048_576;
    if allow_pi_refusal
        && matches!(
            event,
            CorrelatedEvent::AgentResponse { data, code }
                if data == "[Pi action rejected]" && code.as_deref() == Some("PiActionRejected")
        )
    {
        return Ok(());
    }
    match (action, event) {
        ("agent.ask", CorrelatedEvent::StreamingDelta(delta)) if delta.len() <= 65_536 => Ok(()),
        ("agent.ask", CorrelatedEvent::AgentResponse { data, code })
            if data.len() <= MAX_FINAL_BYTES && code.is_none() =>
        {
            Ok(())
        }
        (
            "agent.ask",
            CorrelatedEvent::StreamingEnd {
                final_text,
                code: None,
            },
        ) if final_text.len() <= MAX_FINAL_BYTES => Ok(()),
        (
            "agent.ask",
            CorrelatedEvent::StreamingEnd {
                final_text,
                code: Some(code),
            },
        ) if code == "AgentExecutionFailed"
            && final_text == "[Agent execution failed]"
            && final_text.len() <= MAX_FINAL_BYTES =>
        {
            Ok(())
        }
        ("agent.session.init", CorrelatedEvent::AgentResponse { data, code: None })
            if data == "[Session initialized with app-provided system prompt]"
                && data.len() <= MAX_FINAL_BYTES =>
        {
            Ok(())
        }
        (
            "agent.session.init",
            CorrelatedEvent::AgentResponse {
                data,
                code: Some(code),
            },
        ) if code == "AgentInitializationFailed"
            && data == "[Agent initialization failed]"
            && data.len() <= MAX_FINAL_BYTES =>
        {
            Ok(())
        }
        ("agent.ask", CorrelatedEvent::StreamingDelta(_)) => {
            Err(RuntimeError::InvalidCommand("streaming delta bounds"))
        }
        ("agent.ask", CorrelatedEvent::AgentResponse { .. }) => Err(RuntimeError::InvalidCommand(
            "invalid agent.ask intermediate response",
        )),
        ("agent.ask", CorrelatedEvent::StreamingEnd { .. }) => Err(RuntimeError::InvalidCommand(
            "invalid agent.ask terminal response",
        )),
        ("agent.session.init", CorrelatedEvent::AgentResponse { .. }) => Err(
            RuntimeError::InvalidCommand("invalid agent.session.init response"),
        ),
        _ => Err(RuntimeError::InvalidCommand("Pi action-family mismatch")),
    }
}

async fn notify_pi_connection_lost(
    bridge: Arc<tokio::sync::Mutex<BridgeState>>,
    connection_epoch: u64,
) {
    let sender = {
        let bridge = bridge.lock().await;
        bridge.active_waiter.as_ref().and_then(|waiter| {
            (waiter.write_succeeded && waiter.pi_connection_epoch == Some(connection_epoch))
                .then(|| waiter.sender.clone())
        })
    };
    if let Some(sender) = sender {
        let _ = sender.send(CorrelatedEvent::ConnectionLost);
    }
}

// ── Handle pi WebSocket connection ───────────────────────────────────────

async fn handle_pi_ws(ws: WebSocket, bridge: std::sync::Arc<tokio::sync::Mutex<BridgeState>>) {
    let (mut ws_tx, mut ws_rx) = ws.split();

    use tokio::sync::mpsc;
    let (fwd_tx, mut fwd_rx) = mpsc::unbounded_channel::<PiForwardItem>();

    // Spawn a task to forward messages → pi WS
    let fwd_handle = tokio::spawn(async move {
        while let Some(item) = fwd_rx.recv().await {
            match item {
                PiForwardItem::Legacy(message) => {
                    if ws_tx.send(Message::Text(message.into())).await.is_err() {
                        break;
                    }
                }
                PiForwardItem::TypedDelivery {
                    body,
                    delivery_id,
                    event_id,
                    completion,
                } => {
                    let result = ws_tx
                        .send(Message::Text(body.into()))
                        .await
                        .map_err(|error| {
                            TypedWriteError::Socket(format!(
                                "delivery {delivery_id} for event {event_id}: {error}"
                            ))
                        });
                    let write_failed = result.is_err();
                    let _ = completion.send(result);
                    if write_failed {
                        break;
                    }
                }
            }
        }
    });

    // Helper to send a message to pi
    let send_to_pi = |msg: HarnessToPiMsg| {
        let json = serde_json::to_string(&msg).unwrap_or_default();
        let _ = fwd_tx.send(PiForwardItem::Legacy(json));
    };

    // Send welcome
    send_to_pi(HarnessToPiMsg::Welcome);
    eprintln!("[harness] pi connected");

    let registration = {
        let mut bridge = bridge.lock().await;
        let old_epoch = bridge
            .authority_delivery
            .registered_sender()
            .map(|sender| sender.connection_epoch);
        let replaced_waiter = bridge.active_waiter.as_ref().and_then(|waiter| {
            (waiter.write_succeeded && waiter.pi_connection_epoch == old_epoch)
                .then(|| waiter.sender.clone())
        });
        let pi_rx = bridge.pi_tx.subscribe();
        bridge
            .register_typed_sender(fwd_tx.clone())
            .map(|connection_epoch| {
                match current_authority_status_messages(&bridge) {
                    Ok(messages) => {
                        for message in messages {
                            if let Ok(json) = serde_json::to_string(&message) {
                                let _ = fwd_tx.send(PiForwardItem::Legacy(json));
                            }
                        }
                    }
                    Err(error) => {
                        eprintln!("[harness] authority status snapshot failed: {error}");
                    }
                }
                (connection_epoch, replaced_waiter, pi_rx)
            })
    };
    let (connection_epoch, replaced_waiter, mut pi_rx) = match registration {
        Ok(registration) => registration,
        Err(error) => {
            eprintln!("[harness] Pi connection registration failed: {error}");
            fwd_handle.abort();
            return;
        }
    };
    if let Some(sender) = replaced_waiter {
        let _ = sender.send(CorrelatedEvent::ConnectionLost);
    }

    // Spawn a task to forward broadcast messages → fwd_tx
    let fwd_tx2 = fwd_tx.clone();
    tokio::spawn(async move {
        while let Ok(msg) = pi_rx.recv().await {
            let _ = fwd_tx2.send(PiForwardItem::Legacy(msg));
        }
    });

    // Read messages from pi. Fallback command identity is connection-local.
    let mut command_sequence = 0_u64;
    while let Some(Ok(msg)) = ws_rx.next().await {
        let text = match msg {
            Message::Text(t) => t.to_string(),
            Message::Binary(_) => continue,
            Message::Close(_) | Message::Ping(_) | Message::Pong(_) => continue,
        };

        let parsed: PiToHarnessMsg = match serde_json::from_str(&text) {
            Ok(m) => m,
            Err(e) => {
                eprintln!("[harness] bad JSON from pi: {e}");
                continue;
            }
        };

        let input = match adapt_pi_message(parsed, connection_epoch, &mut command_sequence) {
            Ok(input) => input,
            Err(error) => {
                eprintln!("[harness] rejected Pi input before authority: {error}");
                continue;
            }
        };
        match input {
            PiAdapterInput::Command(command) => {
                let admission = {
                    let mut bridge = bridge.lock().await;
                    accept_command(&mut bridge, command)
                };
                match admission {
                    Ok(admission) => dispatch_admission(bridge.clone(), admission).await,
                    Err(error) => eprintln!("[harness] Pi command admission failed: {error}"),
                }
            }
            correlated => {
                if let Err(error) =
                    route_correlated_pi_input(bridge.clone(), connection_epoch, correlated).await
                {
                    eprintln!("[harness] rejected correlated Pi input: {error}");
                }
            }
        }
    }

    eprintln!("[harness] pi disconnected");
    {
        let mut bridge = bridge.lock().await;
        bridge.unregister_typed_sender(&fwd_tx);
    }
    notify_pi_connection_lost(bridge.clone(), connection_epoch).await;
    fwd_handle.abort();
}

// ── Helpers ──────────────────────────────────────────────────────────────

#[cfg(test)]
mod tests {
    use super::*;
    use std::path::Path;

    fn test_bridge(
        doc: DocHandle,
        ingress_doc: DocHandle,
        ingress_runtime: ingress::IngressRuntime,
        authority_delivery: AuthorityDeliveryRuntime,
    ) -> (
        Arc<tokio::sync::Mutex<BridgeState>>,
        tokio::sync::mpsc::UnboundedReceiver<execution::ExecutionWork>,
    ) {
        test_bridge_profile(
            doc,
            ingress_doc,
            ingress_runtime,
            authority_delivery,
            "shadow",
        )
    }

    fn test_bridge_profile(
        doc: DocHandle,
        ingress_doc: DocHandle,
        ingress_runtime: ingress::IngressRuntime,
        mut authority_delivery: AuthorityDeliveryRuntime,
        profile: &str,
    ) -> (
        Arc<tokio::sync::Mutex<BridgeState>>,
        tokio::sync::mpsc::UnboundedReceiver<execution::ExecutionWork>,
    ) {
        let capability_runtime =
            capability::CapabilityRuntime::from_parts(profile, capability::BUILTIN_MANIFEST_JSON)
                .unwrap();
        let activation = authority_store::PolicyActivation {
            profile: capability_runtime.profile(),
            manifest_hash: capability_runtime.manifest_hash().to_owned(),
        };
        let activation_fence = authority_delivery.store().fence();
        authority_delivery
            .store_mut()
            .activate_policy_with_review(
                &activation_fence,
                activation,
                review_proposal_context(),
                |binding| {
                    capability_runtime.replan_binding(binding).map_err(|error| {
                        authority_store::AuthorityStoreError::policy_regate(error.to_string())
                    })
                },
            )
            .unwrap();
        let mut execution_runtime =
            execution::ExecutionRuntime::recover(authority_delivery.store_mut()).unwrap();
        let (execution_sender, execution_receiver) = tokio::sync::mpsc::unbounded_channel();
        execution_runtime
            .register_sender(authority_delivery.store_mut(), execution_sender.clone())
            .unwrap();
        let bridge = BridgeState {
            runtime_doc_incarnation: doc.document_id().to_string(),
            review_doc: doc.clone(),
            doc,
            ingress_doc,
            pi_tx: tokio::sync::broadcast::channel(16).0,
            pending_interaction: Arc::new(AtomicBool::new(false)),
            ingress_runtime,
            review_runtime: review::ReviewRuntime::new(authority_store::LOCAL_REVIEW_PRINCIPAL_ID),
            authority_delivery,
            capability_runtime,
            execution_runtime,
            execution_sender,
            active_waiter: None,
            pi_delivery_contexts: BTreeMap::new(),
            applied_runtime_executions: BTreeSet::new(),
            applied_runtime_execution_order: VecDeque::new(),
            suppressed_user_response_versions: BTreeSet::new(),
            pi_sender_notify: Arc::new(tokio::sync::Notify::new()),
            projection_retry_active: false,
        };
        (
            Arc::new(tokio::sync::Mutex::new(bridge)),
            execution_receiver,
        )
    }

    fn typed_raw_item(producer_id: &str, sequence: u64) -> shared::cfp_lite::RawIngressItem {
        shared::cfp_lite::RawIngressItem {
            protocol: "cfp-lite/0.1".into(),
            producer_id: producer_id.into(),
            producer_sequence: sequence,
            ingress_id: format!("{producer_id}:{sequence}"),
            request_id: format!("{producer_id}:{sequence}"),
            app_id: "app:delivery-test".into(),
            claimed_actor: None,
            action: "agent.ask".into(),
            payload_json: r#"{"message":"hello"}"#.into(),
            created_at: format!("1700000000{sequence:03}"),
        }
    }

    async fn enforce_test_bridge() -> (
        tempfile::TempDir,
        Arc<tokio::sync::Mutex<BridgeState>>,
        tokio::sync::mpsc::UnboundedReceiver<execution::ExecutionWork>,
    ) {
        let directory = tempfile::tempdir().unwrap();
        let store = authority_store::AuthorityStore::open(directory.path()).unwrap();
        let ingress = ingress::IngressRuntime::with_capability(
            "transport:makepad-host:enforce",
            false,
            capability::CapabilityRuntime::from_parts("enforce", capability::BUILTIN_MANIFEST_JSON)
                .unwrap(),
        );
        let repo = samod::Repo::build_tokio().load().await;
        let runtime_doc = repo.create(fresh_agent_document()).await.unwrap();
        let ingress_doc = repo.create(fresh_ingress_document()).await.unwrap();
        let (bridge, receiver) = test_bridge_profile(
            runtime_doc,
            ingress_doc,
            ingress,
            AuthorityDeliveryRuntime::new(store),
            "enforce",
        );
        (directory, bridge, receiver)
    }

    fn test_command_intent(
        source_event_id: &str,
        app_id: &str,
        principal_id: &str,
        action: &str,
        payload: serde_json::Value,
    ) -> capability::CommandIntent {
        capability::CommandIntent {
            source_event_id: source_event_id.into(),
            app_id: app_id.into(),
            principal: Principal {
                id: principal_id.into(),
            },
            intent: ExecutionIntent::try_new(action, payload).unwrap(),
        }
    }

    fn without_authority_projection(mut agent: AgentDoc) -> AgentDoc {
        agent.authority_head = None;
        agent.gate_execution_views.clear();
        agent.review_views.clear();
        agent
    }

    fn shadow_binding(command: capability::CommandIntent) -> GateBindingV1 {
        let runtime =
            capability::CapabilityRuntime::from_parts("shadow", capability::BUILTIN_MANIFEST_JSON)
                .unwrap();
        match runtime.plan(command).unwrap() {
            capability::GatePlan::Persist { binding, .. } => binding,
            other => panic!("expected a durable Shadow binding, got {other:?}"),
        }
    }

    #[test]
    fn test_rebuild_pi_context_from_durable_binding_is_narrow_and_exact() {
        for (source, response, action, field, value) in [
            (
                "legacy-runtime-doc:restart-ask",
                "ai:ask:hello",
                "agent.ask",
                "message",
                "hello",
            ),
            (
                "legacy-runtime-doc:restart-init",
                "ai:init:be concise",
                "agent.session.init",
                "system_prompt",
                "be concise",
            ),
        ] {
            let binding = shadow_binding(test_command_intent(
                source,
                "app:legacy-restart",
                "transport:legacy-runtime-doc",
                action,
                serde_json::json!({field:value}),
            ));
            let context = rebuild_pi_context_from_durable_binding(&binding)
                .unwrap()
                .expect("exact durable legacy binding must rebuild without process-local context");
            assert_eq!(context.external_source_event_id, source);
            assert_eq!(
                serde_json::from_str::<serde_json::Value>(&context.body).unwrap(),
                serde_json::json!({
                    "type":"user_response",
                    "app_id":"app:legacy-restart",
                    "response":response,
                    "source_event_id":source,
                })
            );
        }

        let runtime =
            capability::CapabilityRuntime::from_parts("enforce", capability::BUILTIN_MANIFEST_JSON)
                .unwrap();
        let reviewed_command = test_command_intent(
            "ingress-command:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef",
            "app:review-restart",
            "transport:makepad-host:review-restart",
            "agent.ask",
            serde_json::json!({"message":"approved after restart"}),
        );
        let capability::GatePlan::Persist { binding: park, .. } =
            runtime.plan(reviewed_command).unwrap()
        else {
            panic!("enforced agent.ask must park")
        };
        let reviewed = park
            .authorize_review(
                "review:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef",
            )
            .unwrap();
        let reviewed_context = rebuild_pi_context_from_durable_binding(&reviewed)
            .unwrap()
            .expect("review-authorized Host binding must rebuild after Harness restart");
        assert_eq!(
            serde_json::from_str::<serde_json::Value>(&reviewed_context.body).unwrap(),
            serde_json::json!({
                "type":"user_response",
                "app_id":"app:review-restart",
                "response":"ai:ask:approved after restart",
                "source_event_id":reviewed.source_event_id(),
            })
        );

        let nonlegacy = shadow_binding(test_command_intent(
            "host:missing-linked-context",
            "app:legacy-restart",
            "transport:makepad-host:restart",
            "agent.ask",
            serde_json::json!({"message":"hello"}),
        ));
        assert!(
            rebuild_pi_context_from_durable_binding(&nonlegacy)
                .unwrap()
                .is_none()
        );

        let mut malformed_reviewed_snapshot = reviewed.to_snapshot();
        malformed_reviewed_snapshot.source_event_id = "ingress-command:not-a-digest".into();
        let malformed_reviewed =
            GateBindingV1::try_from_snapshot(malformed_reviewed_snapshot).unwrap();
        assert!(
            rebuild_pi_context_from_durable_binding(&malformed_reviewed)
                .unwrap()
                .is_none()
        );

        let mut forged_snapshot = shadow_binding(test_command_intent(
            "legacy-runtime-doc:forged",
            "app:legacy-restart",
            "transport:legacy-runtime-doc",
            "agent.ask",
            serde_json::json!({"message":"hello"}),
        ))
        .to_snapshot();
        forged_snapshot.principal_id = "transport:legacy-runtime-doc:forged".into();
        let forged = GateBindingV1::try_from_snapshot(forged_snapshot).unwrap();
        assert!(
            rebuild_pi_context_from_durable_binding(&forged)
                .unwrap()
                .is_none()
        );
    }

    #[tokio::test]
    async fn test_legacy_shadow_execution_rebuilds_context_after_authority_restart() {
        let directory = tempfile::tempdir().unwrap();
        let mut store = authority_store::AuthorityStore::open(directory.path()).unwrap();
        let mut ingress = ingress::IngressRuntime::new("transport:makepad-host:restart", false);
        ingress.test_enable_shadow_gating(&mut store);
        let repo = samod::Repo::build_tokio().load().await;
        let runtime_doc = repo.create(fresh_agent_document()).await.unwrap();
        runtime_doc.with_document(|document| {
            use autosurgeon::{hydrate, reconcile};
            let mut agent: AgentDoc = hydrate(document).unwrap_or_default();
            agent.pending_app = Some(shared::PendingApp {
                id: "app:legacy-restart".into(),
                splash_body: "Label{}".into(),
                status: shared::AppStatus::Launched,
            });
            let mut tx = document.transaction();
            reconcile(&mut tx, &agent).unwrap();
            tx.commit();
        });
        let ingress_doc = repo.create(fresh_ingress_document()).await.unwrap();
        let (first_bridge, first_receiver) = test_bridge(
            runtime_doc.clone(),
            ingress_doc.clone(),
            ingress,
            AuthorityDeliveryRuntime::new(store),
        );
        let source_event_id = "legacy-runtime-doc:restart-ask";
        let response = "ai:ask:hello";
        let admission = {
            let mut bridge = first_bridge.lock().await;
            accept_command(
                &mut bridge,
                legacy_agent_command(source_event_id, "app:legacy-restart", response)
                    .unwrap()
                    .unwrap(),
            )
            .unwrap()
        };
        let execution_id = match admission {
            CommandAdmission::Durable { execution_id, .. } => execution_id,
            other => panic!("legacy Shadow command must be durable, got {other:?}"),
        };
        let expected_body = serde_json::to_string(&HarnessToPiMsg::UserResponse {
            app_id: "app:legacy-restart".into(),
            response: response.into(),
            source_event_id: source_event_id.into(),
        })
        .unwrap();
        {
            let mut bridge = first_bridge.lock().await;
            bridge.pi_delivery_contexts.insert(
                execution_id.clone(),
                PiDeliveryContext {
                    external_source_event_id: source_event_id.into(),
                    body: expected_body.clone(),
                },
            );
            assert_eq!(bridge.pi_delivery_contexts.len(), 1);
            assert_eq!(
                bridge
                    .authority_delivery
                    .store()
                    .state()
                    .execution_book
                    .outbox
                    .len(),
                1
            );
            assert!(
                bridge
                    .authority_delivery
                    .store()
                    .state()
                    .pi_outbox
                    .is_empty()
            );
        }
        drop(first_receiver);
        drop(first_bridge);

        let reopened = authority_store::AuthorityStore::open(directory.path()).unwrap();
        let mut restarted_ingress =
            ingress::IngressRuntime::new("transport:makepad-host:restart", false);
        let mut restarted_delivery = AuthorityDeliveryRuntime::new(reopened);
        restarted_ingress.test_enable_shadow_gating(restarted_delivery.store_mut());
        let (bridge, execution_receiver) = test_bridge(
            runtime_doc,
            ingress_doc,
            restarted_ingress,
            restarted_delivery,
        );
        assert!(bridge.lock().await.pi_delivery_contexts.is_empty());
        let (pi_tx, mut pi_rx) = tokio::sync::mpsc::unbounded_channel();
        let connection_epoch = bridge.lock().await.register_typed_sender(pi_tx).unwrap();
        let worker = tokio::spawn(run_execution_worker(bridge.clone(), execution_receiver));
        schedule_execution(bridge.clone());

        let frame = tokio::time::timeout(Duration::from_secs(1), pi_rx.recv())
            .await
            .expect("recovered legacy execution must rebuild its Pi frame")
            .expect("Pi sender must remain registered");
        let completion = match frame {
            PiForwardItem::TypedDelivery {
                body,
                delivery_id,
                event_id,
                completion,
            } => {
                assert_eq!(body, expected_body);
                assert_eq!(delivery_id, execution_id);
                assert_eq!(event_id, execution_id);
                completion
            }
            PiForwardItem::Legacy(_) => panic!("recovered execution used legacy broadcast"),
        };
        assert!(
            pi_rx.try_recv().is_err(),
            "recovery emits exactly one frame"
        );
        completion.send(Ok(())).unwrap();
        tokio::time::timeout(Duration::from_secs(1), async {
            loop {
                let ready = bridge
                    .lock()
                    .await
                    .active_waiter
                    .as_ref()
                    .is_some_and(|waiter| waiter.write_succeeded);
                if ready {
                    break;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("recovered legacy waiter must observe local write success");
        route_correlated_pi_input(
            bridge.clone(),
            connection_epoch,
            PiAdapterInput::CorrelatedEnd {
                app_id: "app:legacy-restart".into(),
                external_source_event_id: source_event_id.into(),
                final_text: "answer".into(),
                code: None,
            },
        )
        .await
        .unwrap();
        tokio::time::timeout(Duration::from_secs(1), async {
            loop {
                let terminal = {
                    let bridge = bridge.lock().await;
                    let state = bridge.authority_delivery.store().state();
                    state.execution_book.outbox.is_empty()
                        && state
                            .execution_index
                            .get(&execution_id)
                            .and_then(|index| state.execution_book.ledger.get(*index))
                            .is_some_and(|entry| entry.state == ExecutionState::ResultObserved)
                };
                if terminal {
                    break;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("correlated recovered legacy response must reach a durable terminal");
        assert!(pi_rx.try_recv().is_err(), "terminal handling cannot resend");
        worker.abort();
    }

    #[test]
    fn test_makepad_host_spawn_contract() {
        let source = include_str!("main.rs");
        let background = source
            .split_once("async fn background_main")
            .expect("background_main must exist")
            .1;
        assert!(
            background.find("AuthorityStore::open_from_env()").unwrap()
                < background.find("commit_due_review_expiries").unwrap(),
            "review expiry recovery must follow AuthorityStore recovery"
        );
        assert!(
            background.find("commit_due_review_expiries").unwrap()
                < background.find("activate_policy_with_review").unwrap(),
            "due review expiry must precede manifest activation/re-gate"
        );
        assert!(
            background.find("activate_policy_with_review").unwrap()
                < background.find("Repo::build_tokio()").unwrap(),
            "authority recovery/expiry/regate must precede every CRDT/network startup operation"
        );
        let detached_background = ["std::thread::", "spawn(move ||"].concat();
        let fatal_exit = ["std::process::", "exit(1)"].concat();
        assert!(!source.contains(&detached_background));
        assert!(source.contains(&fatal_exit));

        let channel_id = uuid::Uuid::parse_str("123e4567-e89b-42d3-a456-426614174000")
            .expect("fixed UUID should parse");
        let identity = HostChannelIdentity::from_uuid(channel_id);

        assert_eq!(identity.host_channel_id, channel_id);
        assert_eq!(
            identity.producer_id,
            "makepad-host:123e4567-e89b-42d3-a456-426614174000"
        );
        assert_eq!(
            identity.review_producer_id,
            "makepad-host-review:123e4567-e89b-42d3-a456-426614174000"
        );
        assert_eq!(
            identity.transport_principal_id,
            "transport:makepad-host:123e4567-e89b-42d3-a456-426614174000"
        );

        let config = HostSpawnConfig::new(
            "/workspace/target/debug/makepad-host",
            "runtime-doc-fixed",
            "ingress-doc-fixed",
            "review-doc-fixed",
            "ws://127.0.0.1:2342/sync",
            "/tmp/makepad-host-ready-fixed.marker",
            &identity,
        )
        .expect("different document IDs should produce a spawn config");

        assert_eq!(
            config.binary_path(),
            Path::new("/workspace/target/debug/makepad-host")
        );
        assert_eq!(
            config.env_projection(),
            vec![
                ("MAKEPAD_HOST_DOC_ID", "runtime-doc-fixed"),
                ("MAKEPAD_HOST_INGRESS_DOC_ID", "ingress-doc-fixed"),
                (
                    "MAKEPAD_HOST_PRODUCER_ID",
                    "makepad-host:123e4567-e89b-42d3-a456-426614174000"
                ),
                ("MAKEPAD_HOST_REVIEW_DOC_ID", "review-doc-fixed"),
                (
                    "MAKEPAD_HOST_REVIEW_PRODUCER_ID",
                    "makepad-host-review:123e4567-e89b-42d3-a456-426614174000"
                ),
                ("MAKEPAD_HOST_WS_URL", "ws://127.0.0.1:2342/sync"),
                (
                    "MAKEPAD_HOST_READY_MARKER",
                    "/tmp/makepad-host-ready-fixed.marker"
                ),
            ]
        );
        assert_eq!(
            config.transport_principal_id(),
            "transport:makepad-host:123e4567-e89b-42d3-a456-426614174000"
        );
        let command = config.command();
        let removed_env = command
            .get_envs()
            .filter_map(|(key, value)| {
                value
                    .is_none()
                    .then_some(key.to_string_lossy().into_owned())
            })
            .collect::<Vec<_>>();
        assert!(removed_env.contains(&"A2APP_AUTHORITY_DIR".to_owned()));
        assert!(removed_env.contains(&"A2APP_AUTHORITY_FAILPOINT".to_owned()));
        assert!(removed_env.contains(&"A2APP_CFP_PROFILE".to_owned()));
        assert!(removed_env.contains(&"A2APP_EXECUTION_FAILPOINT".to_owned()));
        assert!(removed_env.contains(&"A2APP_EXECUTION_TEST_EFFECT".to_owned()));
        assert!(
            HostSpawnConfig::new(
                "/workspace/target/debug/makepad-host",
                "same-doc",
                "same-doc",
                "review-doc-fixed",
                "ws://127.0.0.1:2342/sync",
                "/tmp/makepad-host-ready-fixed.marker",
                &identity,
            )
            .is_err(),
            "runtime and ingress document IDs must remain distinct"
        );
    }

    #[tokio::test]
    async fn test_startup_second_bind_failure_has_zero_external_effects() {
        let mut bind_calls = 0_u8;
        let result = bind_runtime_listeners_with(|_| {
            bind_calls += 1;
            std::future::ready(if bind_calls == 2 {
                Err("injected-second-bind-failure")
            } else {
                Ok(())
            })
        })
        .await;
        let mut serve_calls = 0;
        let mut host_spawn_calls = 0;
        let mut loop_calls = 0;
        if result.is_ok() {
            serve_calls += 2;
            host_spawn_calls += 1;
            loop_calls += 1;
        }
        assert_eq!(result, Err("injected-second-bind-failure"));
        assert_eq!(bind_calls, 2);
        assert_eq!((serve_calls, host_spawn_calls, loop_calls), (0, 0, 0));

        let source = include_str!("main.rs");
        let stale_process_kill = ["kill_process", "_on_port"].concat();
        assert!(!source.contains(&stale_process_kill));
        let startup = source.split_once("async fn background_main").unwrap().1;
        assert!(
            startup.find("bind_runtime_listeners_with").unwrap()
                < startup.find("axum::serve").unwrap()
        );
        assert!(
            startup.find("bind_runtime_listeners_with").unwrap()
                < startup.find("spawn_config.command().spawn").unwrap()
        );
        assert!(
            startup.find("bind_runtime_listeners_with").unwrap()
                < startup.find("run_execution_worker").unwrap()
        );
    }

    #[tokio::test]
    async fn test_command_adapters_share_one_gate_coordinator() {
        let source = include_str!("main.rs");
        for production_interface in [
            "fn accept_command(",
            "fn execute_work(",
            "fn schedule_execution(",
            "fn execute_launch(",
            "fn execute_clear(",
            "fn execute_get_doc(",
            "fn execute_debug(",
            "fn execute_pi_response(",
            "fn execute_streaming_end(",
            "fn execute_exit(",
            "fn execute_pi_agent_delivery(",
        ] {
            assert!(
                source.contains(production_interface),
                "production command graph is missing `{production_interface}`"
            );
        }

        let adapter = source
            .split_once("fn adapt_pi_message(")
            .expect("Pi normalizer must exist")
            .1
            .split_once("fn legacy_response_source_id")
            .expect("Pi normalizer must have a bounded source region")
            .0;
        for variant in [
            "Launch",
            "Clear",
            "Debug",
            "SendPiResponse",
            "SendStreamingDelta",
            "SendStreamingEnd",
            "GetDoc",
            "Exit",
        ] {
            assert!(
                adapter.contains(&format!("PiToHarnessMsg::{variant}")),
                "Pi adapter omits {variant}"
            );
        }
        assert!(
            source
                .split_once("async fn handle_pi_ws")
                .unwrap()
                .1
                .split_once("// ── Helpers")
                .unwrap()
                .0
                .contains("accept_command"),
            "Pi executable/query variants must enter the one gate coordinator"
        );

        let mut sequence = 0;
        let mapped = [
            (
                PiToHarnessMsg::Launch {
                    app_id: "app:one".into(),
                    splash_body: "Label{}".into(),
                    command_id: Some("launch-1".into()),
                },
                "app.launch",
                "app:one",
                serde_json::json!({"splash_body":"Label{}"}),
                "launch-1",
            ),
            (
                PiToHarnessMsg::Clear {
                    app_id: "app:one".into(),
                    command_id: Some("clear-1".into()),
                },
                "app.clear",
                "app:one",
                serde_json::json!({}),
                "clear-1",
            ),
            (
                PiToHarnessMsg::GetDoc { command_id: None },
                "runtime.get_doc",
                "runtime",
                serde_json::json!({}),
                "pi:7:1",
            ),
            (
                PiToHarnessMsg::SendPiResponse {
                    app_id: "app:one".into(),
                    data: "data".into(),
                    source_event_id: None,
                    code: FieldPresence::Missing,
                    command_id: Some("deliver-1".into()),
                },
                "agent.response.deliver",
                "app:one",
                serde_json::json!({"data":"data"}),
                "deliver-1",
            ),
            (
                PiToHarnessMsg::SendStreamingEnd {
                    app_id: "app:one".into(),
                    final_text: "done".into(),
                    source_event_id: None,
                    code: FieldPresence::Missing,
                    command_id: Some("end-1".into()),
                },
                "agent.response.completed",
                "app:one",
                serde_json::json!({"final_text":"done"}),
                "end-1",
            ),
            (
                PiToHarnessMsg::Exit {
                    command_id: Some("exit-1".into()),
                },
                "harness.exit",
                "harness",
                serde_json::json!({}),
                "exit-1",
            ),
        ];
        for (message, action, scope, payload, source_id) in mapped {
            let PiAdapterInput::Command(command) =
                adapt_pi_message(message, 7, &mut sequence).unwrap()
            else {
                panic!("expected authority command");
            };
            assert_eq!(command.principal.id, capability::PI_LOOPBACK_PRINCIPAL);
            assert_eq!(command.source_event_id, source_id);
            assert_eq!(command.app_id, scope);
            assert_eq!(command.intent.action(), action);
            assert_eq!(command.intent.payload(), &payload);
        }

        for debug in [
            "widget_dump",
            "widget_snapshot",
            "widget_query",
            "click",
            "type_text",
        ] {
            let PiAdapterInput::Command(command) = adapt_pi_message(
                PiToHarnessMsg::Debug {
                    app_id: "app:debug".into(),
                    command: debug.into(),
                    params: "{}".into(),
                    command_id: Some(format!("debug-{debug}")),
                },
                7,
                &mut sequence,
            )
            .unwrap() else {
                panic!("debug must be a command");
            };
            assert_eq!(command.intent.action(), format!("host.debug.{debug}"));
        }
        assert!(
            adapt_pi_message(
                PiToHarnessMsg::Debug {
                    app_id: "app:debug".into(),
                    command: "unknown".into(),
                    params: "{}".into(),
                    command_id: Some("debug-unknown".into()),
                },
                7,
                &mut sequence,
            )
            .is_err()
        );

        let explicit_null: PiToHarnessMsg = serde_json::from_str(
            r#"{"type":"send_streaming_end","app_id":"app:a","source_event_id":"external:1","final_text":"ok","code":null,"command_id":"ignored-transport"}"#,
        )
        .unwrap();
        assert!(matches!(
            adapt_pi_message(explicit_null, 7, &mut sequence).unwrap(),
            PiAdapterInput::CorrelatedEnd { code: None, .. }
        ));
        let missing_code: PiToHarnessMsg = serde_json::from_str(
            r#"{"type":"send_streaming_end","app_id":"app:a","source_event_id":"external:1","final_text":"ok","command_id":"ignored-transport"}"#,
        )
        .unwrap();
        assert!(adapt_pi_message(missing_code, 7, &mut sequence).is_err());
        assert!(serde_json::from_str::<PiToHarnessMsg>(
            r#"{"type":"send_streaming_delta","app_id":"app:a","source_event_id":"external:1","delta":"x","command_id":"forbidden"}"#,
        )
        .is_err());
        assert!(
            serde_json::from_str::<PiToHarnessMsg>(
                r#"{"type":"clear","app_id":"app:a","command_id":"x","execution_id":"forged"}"#,
            )
            .is_err()
        );
        assert!(
            adapt_pi_message(
                PiToHarnessMsg::SendStreamingDelta {
                    app_id: "app:a".into(),
                    source_event_id: "external:1".into(),
                    delta: "x".repeat(65_536),
                },
                7,
                &mut sequence,
            )
            .is_ok()
        );
        assert!(
            adapt_pi_message(
                PiToHarnessMsg::SendStreamingDelta {
                    app_id: "app:a".into(),
                    source_event_id: "external:1".into(),
                    delta: "x".repeat(65_537),
                },
                7,
                &mut sequence,
            )
            .is_err()
        );

        let handle = source
            .split_once("async fn handle_pi_ws")
            .unwrap()
            .1
            .split_once("// ── Helpers")
            .unwrap()
            .0;
        assert!(handle.contains("adapt_pi_message"));
        assert!(handle.contains("accept_command"));
        assert!(handle.contains("route_correlated_pi_input"));
        for forbidden in ["with_document", "pending_app =", "should_exit ="] {
            assert!(
                !handle.contains(forbidden),
                "Pi adapter contains direct side effect `{forbidden}`"
            );
        }

        let legacy_ask =
            legacy_agent_command("legacy-runtime-doc:ask", "app:legacy", "ai:ask:hello")
                .unwrap()
                .unwrap();
        assert_eq!(legacy_ask.source_event_id, "legacy-runtime-doc:ask");
        assert_eq!(legacy_ask.app_id, "app:legacy");
        assert_eq!(legacy_ask.principal.id, "transport:legacy-runtime-doc");
        assert_eq!(legacy_ask.intent.action(), "agent.ask");
        assert_eq!(
            legacy_ask.intent.payload(),
            &serde_json::json!({"message":"hello"})
        );
        let legacy_init = legacy_agent_command(
            "legacy-runtime-doc:init",
            "app:legacy",
            "ai:init:be concise",
        )
        .unwrap()
        .unwrap();
        assert_eq!(legacy_init.intent.action(), "agent.session.init");
        assert_eq!(
            legacy_init.intent.payload(),
            &serde_json::json!({"system_prompt":"be concise"})
        );
        assert!(
            legacy_agent_command("legacy-runtime-doc:plain", "app:legacy", "plain response")
                .unwrap()
                .is_none(),
            "non-AI legacy responses remain notifications, not commands"
        );
        assert_ne!(
            legacy_response_source_id("doc:a", "app:legacy", 1, "same"),
            legacy_response_source_id("doc:b", "app:legacy", 1, "same"),
            "runtime-doc incarnation prevents restart identity collision"
        );

        // The real Host typed adapter reaches an Accepted terminal ingress
        // outcome and atomically creates the linked execution/Pi heads.
        let host_directory = tempfile::tempdir().unwrap();
        let mut host_store = authority_store::AuthorityStore::open(host_directory.path()).unwrap();
        let mut host_ingress =
            ingress::IngressRuntime::new("transport:makepad-host:adapter", false);
        host_ingress.test_enable_shadow_gating(&mut host_store);
        let host_outcomes = host_ingress
            .process_snapshot(
                &mut host_store,
                vec![shared::NotifyInboxItem {
                    protocol: "cfp-lite/0.1".into(),
                    producer_id: "makepad-host:adapter".into(),
                    producer_sequence: 1,
                    ingress_id: "makepad-host:adapter:1".into(),
                    request_id: "makepad-host:adapter:1".into(),
                    app_id: "app:host".into(),
                    claimed_actor: None,
                    action: "agent.ask".into(),
                    payload_json: r#"{"message":"hello"}"#.into(),
                    created_at: "1700000000000".into(),
                }],
            )
            .unwrap();
        assert!(matches!(
            host_outcomes.as_slice(),
            [shared::cfp_lite::IngressOutcome::Accepted { .. }]
        ));
        assert_eq!(host_store.state().execution_book.ledger.len(), 1);
        assert_eq!(host_store.state().execution_book.outbox.len(), 1);
        assert_eq!(host_store.state().pi_outbox.len(), 1);
        assert_eq!(
            host_store.state().pi_outbox[0].event_id,
            "makepad-host:adapter:1"
        );

        // Exercise the production correlation router with the Observe waiter
        // proof: session ID, delta, success/failure final, init completion,
        // mismatch, oversize, and late input.
        let (_directory, bridge, _receiver) = enforce_test_bridge().await;
        let (typed_tx, _typed_rx) = tokio::sync::mpsc::unbounded_channel();
        let connection_epoch = bridge.lock().await.register_typed_sender(typed_tx).unwrap();
        let (ask_tx, mut ask_rx) = tokio::sync::mpsc::unbounded_channel();
        {
            let mut bridge = bridge.lock().await;
            bridge.active_waiter = Some(ActiveExecutionWaiter {
                execution_id: "execution:observe-ask".into(),
                authority_source_event_id: "authority:observe-ask".into(),
                external_source_event_id: "external:observe-ask".into(),
                app_id: "app:observe".into(),
                action: "agent.ask".into(),
                execution_epoch: 0,
                observe: true,
                allow_pi_refusal: true,
                pi_connection_epoch: Some(connection_epoch),
                write_succeeded: true,
                sender: ask_tx,
            });
        }
        for (input, expected) in [
            (
                PiAdapterInput::CorrelatedResponse {
                    app_id: "app:observe".into(),
                    external_source_event_id: "external:observe-ask".into(),
                    data: "session-123".into(),
                    code: None,
                },
                "session",
            ),
            (
                PiAdapterInput::StreamingDelta {
                    app_id: "app:observe".into(),
                    external_source_event_id: "external:observe-ask".into(),
                    delta: "delta".into(),
                },
                "delta",
            ),
            (
                PiAdapterInput::CorrelatedEnd {
                    app_id: "app:observe".into(),
                    external_source_event_id: "external:observe-ask".into(),
                    final_text: "done".into(),
                    code: None,
                },
                "final",
            ),
            (
                PiAdapterInput::CorrelatedEnd {
                    app_id: "app:observe".into(),
                    external_source_event_id: "external:observe-ask".into(),
                    final_text: "[Agent execution failed]".into(),
                    code: Some("AgentExecutionFailed".into()),
                },
                "error",
            ),
        ] {
            route_correlated_pi_input(bridge.clone(), connection_epoch, input)
                .await
                .unwrap();
            let event = ask_rx.recv().await.unwrap();
            assert!(matches!(
                (expected, event),
                ("session", CorrelatedEvent::AgentResponse { code: None, .. })
                    | ("delta", CorrelatedEvent::StreamingDelta(_))
                    | ("final", CorrelatedEvent::StreamingEnd { code: None, .. })
                    | ("error", CorrelatedEvent::StreamingEnd { code: Some(_), .. })
            ));
        }
        assert!(
            validate_correlated_event(
                "agent.ask",
                &CorrelatedEvent::StreamingDelta("x".repeat(65_537)),
                true,
            )
            .is_err()
        );
        assert!(
            validate_correlated_event(
                "agent.ask",
                &CorrelatedEvent::StreamingEnd {
                    final_text: "wrong".into(),
                    code: Some("AgentExecutionFailed".into()),
                },
                true,
            )
            .is_err()
        );
        let pi_refusal = CorrelatedEvent::AgentResponse {
            data: "[Pi action rejected]".into(),
            code: Some("PiActionRejected".into()),
        };
        assert!(validate_correlated_event("host.debug.click", &pi_refusal, false).is_err());
        assert!(validate_correlated_event("host.debug.vendor", &pi_refusal, true).is_ok());

        let (init_tx, mut init_rx) = tokio::sync::mpsc::unbounded_channel();
        {
            let mut bridge = bridge.lock().await;
            bridge.active_waiter = Some(ActiveExecutionWaiter {
                execution_id: "execution:observe-init".into(),
                authority_source_event_id: "authority:observe-init".into(),
                external_source_event_id: "external:observe-init".into(),
                app_id: "app:observe".into(),
                action: "agent.session.init".into(),
                execution_epoch: 0,
                observe: true,
                allow_pi_refusal: true,
                pi_connection_epoch: Some(connection_epoch),
                write_succeeded: true,
                sender: init_tx,
            });
        }
        route_correlated_pi_input(
            bridge.clone(),
            connection_epoch,
            PiAdapterInput::CorrelatedResponse {
                app_id: "app:observe".into(),
                external_source_event_id: "external:observe-init".into(),
                data: "[Session initialized with app-provided system prompt]".into(),
                code: None,
            },
        )
        .await
        .unwrap();
        assert!(matches!(
            init_rx.recv().await.unwrap(),
            CorrelatedEvent::AgentResponse { code: None, .. }
        ));
        let (before_generation, before_doc) = {
            let bridge = bridge.lock().await;
            (
                bridge.authority_delivery.store().state().generation,
                bridge.doc.with_document(|document| {
                    autosurgeon::hydrate::<_, AgentDoc>(document).unwrap_or_default()
                }),
            )
        };
        assert!(
            route_correlated_pi_input(
                bridge.clone(),
                connection_epoch,
                PiAdapterInput::StreamingDelta {
                    app_id: "app:mismatch".into(),
                    external_source_event_id: "external:observe-init".into(),
                    delta: "ignored".into(),
                },
            )
            .await
            .is_err()
        );
        bridge.lock().await.active_waiter = None;
        assert!(
            route_correlated_pi_input(
                bridge.clone(),
                connection_epoch,
                PiAdapterInput::CorrelatedEnd {
                    app_id: "app:observe".into(),
                    external_source_event_id: "external:observe-init".into(),
                    final_text: "late".into(),
                    code: None,
                },
            )
            .await
            .is_err()
        );
        let bridge = bridge.lock().await;
        assert_eq!(
            bridge.authority_delivery.store().state().generation,
            before_generation
        );
        let after_doc = bridge.doc.with_document(|document| {
            autosurgeon::hydrate::<_, AgentDoc>(document).unwrap_or_default()
        });
        assert_eq!(after_doc, before_doc);
    }

    #[tokio::test]
    async fn test_pre_authority_outcomes_emit_no_authoritative_gate_status() {
        let (_directory, enforce_bridge, _receiver) = enforce_test_bridge().await;
        let mut enforce_status = enforce_bridge.lock().await.pi_tx.subscribe();
        let before_generation = enforce_bridge
            .lock()
            .await
            .authority_delivery
            .store()
            .state()
            .generation;
        let rejected = {
            let mut bridge = enforce_bridge.lock().await;
            accept_command(
                &mut bridge,
                test_command_intent(
                    "pi:pre-authority-reject",
                    "app:reject",
                    capability::PI_LOOPBACK_PRINCIPAL,
                    "app.launch",
                    serde_json::json!({}),
                ),
            )
            .unwrap()
        };
        assert!(matches!(rejected, CommandAdmission::Rejected));
        assert_eq!(
            enforce_bridge
                .lock()
                .await
                .authority_delivery
                .store()
                .state()
                .generation,
            before_generation
        );
        assert!(
            enforce_status.try_recv().is_err(),
            "a rejection without a durable fact cannot emit gate_status"
        );

        let observe_directory = tempfile::tempdir().unwrap();
        let observe_store =
            authority_store::AuthorityStore::open(observe_directory.path()).unwrap();
        let observe_capability =
            capability::CapabilityRuntime::from_parts("observe", capability::BUILTIN_MANIFEST_JSON)
                .unwrap();
        let observe_ingress = ingress::IngressRuntime::with_capability(
            "transport:makepad-host:observe-status",
            false,
            observe_capability,
        );
        let repo = samod::Repo::build_tokio().load().await;
        let runtime_doc = repo.create(fresh_agent_document()).await.unwrap();
        let ingress_doc = repo.create(fresh_ingress_document()).await.unwrap();
        let (observe_bridge, _receiver) = test_bridge_profile(
            runtime_doc,
            ingress_doc,
            observe_ingress,
            AuthorityDeliveryRuntime::new(observe_store),
            "observe",
        );
        let mut observe_status = observe_bridge.lock().await.pi_tx.subscribe();
        let before_generation = observe_bridge
            .lock()
            .await
            .authority_delivery
            .store()
            .state()
            .generation;
        let observed = {
            let mut bridge = observe_bridge.lock().await;
            accept_command(
                &mut bridge,
                test_command_intent(
                    "pi:observe-diagnostic",
                    "app:observe",
                    capability::PI_LOOPBACK_PRINCIPAL,
                    "app.clear",
                    serde_json::json!({}),
                ),
            )
            .unwrap()
        };
        assert!(matches!(observed, CommandAdmission::Observe { .. }));
        assert_eq!(
            observe_bridge
                .lock()
                .await
                .authority_delivery
                .store()
                .state()
                .generation,
            before_generation
        );
        assert!(
            observe_status.try_recv().is_err(),
            "an Observe diagnostic without a durable fact cannot emit gate_status"
        );
    }

    #[tokio::test]
    async fn test_enforce_permissions_cannot_dispatch_parked_or_refused_actions() {
        let source = include_str!("main.rs");
        let coordinator = source
            .split_once("fn accept_command(")
            .expect("the production gate coordinator is not wired")
            .1
            .split_once("fn execute_work(")
            .expect("the coordinator must lead into the execution worker")
            .0;
        assert!(coordinator.contains("capability_runtime.plan"));
        assert!(coordinator.contains("commit_gated_command"));
        assert!(
            coordinator.contains("GateDisposition::Park")
                || coordinator.contains("CommandAdmission::Park")
        );
        assert!(
            coordinator.contains("GateDisposition::Refuse")
                || coordinator.contains("CommandAdmission::Refuse")
        );

        // Real ReadOnly and AutoExecutable admissions each create exactly one
        // durable execution and one executor handoff, without mutating RuntimeDoc
        // or creating a Pi-agent frame before the selected executor runs.
        for (source_id, app_id, action, payload, expected_work) in [
            (
                "pi:readonly",
                "runtime",
                "runtime.get_doc",
                serde_json::json!({}),
                "query",
            ),
            (
                "pi:auto",
                "app:auto",
                "app.launch",
                serde_json::json!({"splash_body":"Label{}"}),
                "effect",
            ),
        ] {
            let (_directory, bridge, mut receiver) = enforce_test_bridge().await;
            let before_doc = {
                let bridge = bridge.lock().await;
                bridge.doc.with_document(|document| {
                    autosurgeon::hydrate::<_, AgentDoc>(document).unwrap_or_default()
                })
            };
            let admission = {
                let mut bridge = bridge.lock().await;
                accept_command(
                    &mut bridge,
                    test_command_intent(
                        source_id,
                        app_id,
                        capability::PI_LOOPBACK_PRINCIPAL,
                        action,
                        payload,
                    ),
                )
                .unwrap()
            };
            assert!(matches!(admission, CommandAdmission::Durable { .. }));
            {
                let bridge = bridge.lock().await;
                let state = bridge.authority_delivery.store().state();
                assert_eq!(state.execution_book.ledger.len(), 1);
                assert_eq!(state.execution_book.outbox.len(), 1);
                assert!(state.parked_bindings.is_empty());
                assert!(state.pi_outbox.is_empty());
            }
            dispatch_admission(bridge.clone(), admission).await;
            let work = tokio::time::timeout(Duration::from_secs(1), receiver.recv())
                .await
                .unwrap()
                .unwrap();
            assert!(matches!(
                (expected_work, work),
                ("query", execution::ExecutionWork::Query { .. })
                    | ("effect", execution::ExecutionWork::Effect { .. })
            ));
            let after_doc = {
                let bridge = bridge.lock().await;
                bridge.doc.with_document(|document| {
                    autosurgeon::hydrate::<_, AgentDoc>(document).unwrap_or_default()
                })
            };
            assert_eq!(
                without_authority_projection(after_doc),
                without_authority_projection(before_doc),
                "admission is not execution"
            );
            assert!(receiver.try_recv().is_err(), "exactly one executor handoff");
        }

        // Pi interactive, Host agent, and legacy agent confirmations park;
        // forbidden/unknown actions refuse; malformed/forged commands reject
        // before authority. None may reach an executor or Pi effect outbox.
        let cases = [
            (
                "pi:park",
                "app:pi",
                capability::PI_LOOPBACK_PRINCIPAL,
                "host.debug.click",
                serde_json::json!({"params":"{}"}),
                "park",
            ),
            (
                "host:park",
                "app:host",
                "transport:makepad-host:enforce",
                "agent.ask",
                serde_json::json!({"message":"hello"}),
                "park",
            ),
            (
                "legacy:park",
                "app:legacy",
                "transport:legacy-runtime-doc",
                "agent.session.init",
                serde_json::json!({"system_prompt":"brief"}),
                "park",
            ),
            (
                "pi:forbidden",
                "app:pi",
                capability::PI_LOOPBACK_PRINCIPAL,
                "fs.write",
                serde_json::json!({}),
                "refuse",
            ),
            (
                "host:unknown",
                "app:host",
                "transport:makepad-host:enforce",
                "custom.unknown",
                serde_json::json!({}),
                "refuse",
            ),
            (
                "legacy:forbidden",
                "app:legacy",
                "transport:legacy-runtime-doc",
                "process.spawn",
                serde_json::json!({}),
                "refuse",
            ),
            (
                "pi:malformed",
                "app:pi",
                capability::PI_LOOPBACK_PRINCIPAL,
                "app.launch",
                serde_json::json!({}),
                "reject",
            ),
            (
                "pi:forged",
                "app:pi",
                "transport:pi:loopback:forged",
                "app.clear",
                serde_json::json!({}),
                "reject",
            ),
        ];
        for (source_id, app_id, principal, action, payload, expected) in cases {
            let (_directory, bridge, mut receiver) = enforce_test_bridge().await;
            let (before_generation, before_doc) = {
                let bridge = bridge.lock().await;
                (
                    bridge.authority_delivery.store().state().generation,
                    bridge.doc.with_document(|document| {
                        autosurgeon::hydrate::<_, AgentDoc>(document).unwrap_or_default()
                    }),
                )
            };
            let admission = {
                let mut bridge = bridge.lock().await;
                accept_command(
                    &mut bridge,
                    test_command_intent(source_id, app_id, principal, action, payload),
                )
                .unwrap()
            };
            assert!(match (&admission, expected) {
                (CommandAdmission::Parked { .. }, "park")
                | (CommandAdmission::Refused { .. }, "refuse")
                | (CommandAdmission::Rejected, "reject") => true,
                _ => false,
            });
            {
                let bridge = bridge.lock().await;
                let state = bridge.authority_delivery.store().state();
                assert!(state.execution_book.ledger.is_empty());
                assert!(state.execution_book.outbox.is_empty());
                assert!(state.pi_outbox.is_empty());
                assert_eq!(state.parked_bindings.len(), usize::from(expected == "park"));
                if expected == "reject" {
                    assert_eq!(state.generation, before_generation);
                } else {
                    assert!(state.generation > before_generation);
                }
                let after_doc = bridge.doc.with_document(|document| {
                    autosurgeon::hydrate::<_, AgentDoc>(document).unwrap_or_default()
                });
                assert_eq!(
                    without_authority_projection(after_doc),
                    without_authority_projection(before_doc)
                );
            }
            dispatch_admission(bridge.clone(), admission).await;
            tokio::task::yield_now().await;
            assert!(
                receiver.try_recv().is_err(),
                "blocked case reached executor"
            );
        }
    }

    #[tokio::test]
    async fn test_shadow_pi_refusal_fails_execution_and_advances_fifo() {
        let directory = tempfile::tempdir().unwrap();
        let mut store = authority_store::AuthorityStore::open(directory.path()).unwrap();
        let mut ingress = ingress::IngressRuntime::new("transport:makepad-host:refusal", false);
        ingress.test_enable_shadow_gating(&mut store);
        let mut refused = typed_raw_item("makepad-host:refusal", 1);
        refused.action = "fs.write".into();
        refused.payload_json = "{}".into();
        refused.app_id = "app:shadow-refusal".into();
        ingress.test_commit_gated_raw(&mut store, refused).unwrap();
        let repo = samod::Repo::build_tokio().load().await;
        let runtime_doc = repo.create(fresh_agent_document()).await.unwrap();
        let ingress_doc = repo.create(fresh_ingress_document()).await.unwrap();
        let (bridge, mut execution_rx) = test_bridge(
            runtime_doc,
            ingress_doc,
            ingress,
            AuthorityDeliveryRuntime::new(store),
        );
        let (typed_tx, mut typed_rx) = tokio::sync::mpsc::unbounded_channel();
        let connection_epoch = bridge.lock().await.register_typed_sender(typed_tx).unwrap();
        schedule_execution(bridge.clone());
        let work = tokio::time::timeout(Duration::from_secs(1), execution_rx.recv())
            .await
            .unwrap()
            .unwrap();
        let (execution_id, binding) = work_identity(&work).unwrap();
        assert_eq!(binding.intent().action(), "fs.write");

        let effect = tokio::spawn(execute_work(bridge.clone(), work));
        let (body, write_completion) =
            match tokio::time::timeout(Duration::from_secs(1), typed_rx.recv())
                .await
                .unwrap()
                .unwrap()
            {
                PiForwardItem::TypedDelivery {
                    body, completion, ..
                } => (body, completion),
                PiForwardItem::Legacy(_) => panic!("shadow typed command used a legacy frame"),
            };
        let proposed: serde_json::Value = serde_json::from_str(&body).unwrap();
        assert_eq!(proposed["action"], "fs.write");
        let external_source_event_id = proposed["event_id"].as_str().unwrap().to_owned();
        write_completion.send(Ok(())).unwrap();
        let runtime_before_refusal = bridge.lock().await.doc.with_document(|document| {
            autosurgeon::hydrate::<_, AgentDoc>(document).unwrap_or_default()
        });

        route_correlated_pi_input(
            bridge.clone(),
            connection_epoch,
            PiAdapterInput::CorrelatedResponse {
                app_id: "app:shadow-refusal".into(),
                external_source_event_id,
                data: "[Pi action rejected]".into(),
                code: Some("PiActionRejected".into()),
            },
        )
        .await
        .unwrap();
        let completion = tokio::time::timeout(Duration::from_secs(1), effect)
            .await
            .expect("Pi refusal must terminate the active waiter")
            .unwrap();
        assert_eq!(completion.execution_id, execution_id);
        assert_eq!(
            completion.result,
            Err(execution::ExecutionFailure::new("PiActionRejected"))
        );
        let runtime_after_refusal = bridge.lock().await.doc.with_document(|document| {
            autosurgeon::hydrate::<_, AgentDoc>(document).unwrap_or_default()
        });
        assert_eq!(
            without_authority_projection(runtime_after_refusal),
            without_authority_projection(runtime_before_refusal),
            "Pi refusal must terminate before any RuntimeDoc mutation"
        );
        {
            let mut bridge = bridge.lock().await;
            let BridgeState {
                execution_runtime,
                authority_delivery,
                ..
            } = &mut *bridge;
            assert!(
                execution_runtime
                    .complete(authority_delivery.store_mut(), completion)
                    .unwrap()
            );
            let state = authority_delivery.store().state();
            assert_eq!(state.execution_book.ledger[0].state, ExecutionState::Failed);
            assert!(state.execution_book.outbox.is_empty());
        }

        let next = {
            let mut bridge = bridge.lock().await;
            accept_command(
                &mut bridge,
                test_command_intent(
                    "pi:after-shadow-refusal",
                    "app:shadow-refusal",
                    capability::PI_LOOPBACK_PRINCIPAL,
                    "app.clear",
                    serde_json::json!({}),
                ),
            )
            .unwrap()
        };
        dispatch_admission(bridge.clone(), next).await;
        let next_work = tokio::time::timeout(Duration::from_secs(1), execution_rx.recv())
            .await
            .expect("the next FIFO item must be dispatched after refusal")
            .unwrap();
        assert_eq!(
            work_identity(&next_work).unwrap().1.intent().action(),
            "app.clear"
        );
    }

    #[tokio::test]
    async fn test_shadow_unknown_debug_namespace_routes_to_typed_pi_executor() {
        let directory = tempfile::tempdir().unwrap();
        let mut store = authority_store::AuthorityStore::open(directory.path()).unwrap();
        let mut ingress =
            ingress::IngressRuntime::new("transport:makepad-host:vendor-debug", false);
        ingress.test_enable_shadow_gating(&mut store);
        let mut proposed = typed_raw_item("makepad-host:vendor-debug", 1);
        proposed.action = "host.debug.vendor".into();
        proposed.payload_json = "{}".into();
        proposed.app_id = "app:vendor-debug".into();
        ingress.test_commit_gated_raw(&mut store, proposed).unwrap();

        let repo = samod::Repo::build_tokio().load().await;
        let runtime_doc = repo.create(fresh_agent_document()).await.unwrap();
        let ingress_doc = repo.create(fresh_ingress_document()).await.unwrap();
        let (bridge, mut execution_rx) = test_bridge(
            runtime_doc,
            ingress_doc,
            ingress,
            AuthorityDeliveryRuntime::new(store),
        );
        let (typed_tx, mut typed_rx) = tokio::sync::mpsc::unbounded_channel();
        let connection_epoch = bridge.lock().await.register_typed_sender(typed_tx).unwrap();
        schedule_execution(bridge.clone());
        let work = tokio::time::timeout(Duration::from_secs(1), execution_rx.recv())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            work_identity(&work).unwrap().1.executor_kind(),
            Some(ExecutorKind::PiAgent)
        );

        let effect = tokio::spawn(execute_work(bridge.clone(), work));
        let (body, write_completion) =
            match tokio::time::timeout(Duration::from_secs(1), typed_rx.recv())
                .await
                .expect("compatibility dispatch must use the typed Pi executor")
                .unwrap()
            {
                PiForwardItem::TypedDelivery {
                    body, completion, ..
                } => (body, completion),
                PiForwardItem::Legacy(_) => panic!("compatibility dispatch used a legacy frame"),
            };
        let frame: serde_json::Value = serde_json::from_str(&body).unwrap();
        assert_eq!(frame["action"], "host.debug.vendor");
        assert_eq!(frame["payload"], serde_json::json!({}));
        let source_event_id = frame["event_id"].as_str().unwrap().to_owned();
        write_completion.send(Ok(())).unwrap();

        route_correlated_pi_input(
            bridge,
            connection_epoch,
            PiAdapterInput::CorrelatedResponse {
                app_id: "app:vendor-debug".into(),
                external_source_event_id: source_event_id,
                data: "[Pi action rejected]".into(),
                code: Some("PiActionRejected".into()),
            },
        )
        .await
        .unwrap();
        assert_eq!(
            effect.await.unwrap().result,
            Err(execution::ExecutionFailure::new("PiActionRejected"))
        );
    }

    #[tokio::test]
    async fn test_terminal_commit_and_concurrent_gate_publish_each_log_tail_once() {
        let (_directory, bridge, mut execution_rx) = enforce_test_bridge().await;
        let first = {
            let mut bridge = bridge.lock().await;
            accept_command(
                &mut bridge,
                test_command_intent(
                    "pi:status-race-first",
                    "app:status-race",
                    capability::PI_LOOPBACK_PRINCIPAL,
                    "app.clear",
                    serde_json::json!({}),
                ),
            )
            .unwrap()
        };
        dispatch_admission(bridge.clone(), first).await;
        let work = tokio::time::timeout(Duration::from_secs(1), execution_rx.recv())
            .await
            .expect("the first execution must be scheduled")
            .unwrap();
        let execution_id = work_identity(&work).unwrap().0;
        let (execution_epoch, before_log_seq, mut status_rx) = {
            let bridge = bridge.lock().await;
            (
                bridge.execution_runtime.in_flight().unwrap().1,
                bridge
                    .authority_delivery
                    .store()
                    .state()
                    .projection
                    .head_log_seq,
                bridge.pi_tx.subscribe(),
            )
        };

        let barrier = Arc::new(tokio::sync::Barrier::new(3));
        let terminal_bridge = bridge.clone();
        let terminal_barrier = barrier.clone();
        let terminal_execution_id = execution_id.clone();
        let terminal = tokio::spawn(async move {
            terminal_barrier.wait().await;
            let mut bridge = terminal_bridge.lock().await;
            let result = complete_execution_and_publish(
                &mut bridge,
                execution::ExecutionCompletion {
                    execution_id: terminal_execution_id,
                    epoch: execution_epoch,
                    result: Ok(None),
                },
            )
            .unwrap();
            assert_eq!(result, (true, false));
        });
        let gate_bridge = bridge.clone();
        let gate_barrier = barrier.clone();
        let gate = tokio::spawn(async move {
            gate_barrier.wait().await;
            let admission = {
                let mut bridge = gate_bridge.lock().await;
                accept_command(
                    &mut bridge,
                    test_command_intent(
                        "pi:status-race-gate",
                        "app:status-race",
                        capability::PI_LOOPBACK_PRINCIPAL,
                        "fs.write",
                        serde_json::json!({}),
                    ),
                )
                .unwrap()
            };
            assert!(matches!(admission, CommandAdmission::Refused { .. }));
        });
        barrier.wait().await;
        terminal.await.unwrap();
        gate.await.unwrap();

        let mut delivered = Vec::new();
        while let Ok(message) = status_rx.try_recv() {
            let value: serde_json::Value = serde_json::from_str(&message).unwrap();
            match value["type"].as_str() {
                Some("gate_status") => delivered.push((
                    "gate_status".to_owned(),
                    value["action"].as_str().unwrap().to_owned(),
                )),
                Some("execution_status") => delivered.push((
                    "execution_status".to_owned(),
                    value["state"].as_str().unwrap().to_owned(),
                )),
                _ => {}
            }
        }
        assert_eq!(delivered.len(), 2, "each committed status is sent once");

        let durable_order = {
            let bridge = bridge.lock().await;
            bridge
                .authority_delivery
                .store()
                .state()
                .runtime_events
                .iter()
                .filter(|event| event.log_seq > before_log_seq)
                .filter_map(|event| match &event.body {
                    shared::cfp_lite::RuntimeEventBodyV2::CapabilityEvaluated(fact)
                        if fact.source_event_id == "pi:status-race-gate" =>
                    {
                        Some(("gate_status".to_owned(), fact.action.clone()))
                    }
                    shared::cfp_lite::RuntimeEventBodyV2::ExecutionResultObserved(fact)
                        if fact.execution_id == execution_id =>
                    {
                        Some(("execution_status".to_owned(), "result_observed".to_owned()))
                    }
                    _ => None,
                })
                .collect::<Vec<_>>()
        };
        assert_eq!(
            delivered, durable_order,
            "visible status order must equal the committed RuntimeEvent order"
        );
    }

    #[tokio::test]
    async fn test_real_host_ingress_broadcasts_gate_execution_lifecycle_and_projection_codes() {
        let (_directory, bridge, execution_rx) = enforce_test_bridge().await;
        let ingress_doc = bridge.lock().await.ingress_doc.clone();
        let producer = "makepad-host:status";
        let mut park = typed_raw_item(producer, 1);
        park.app_id = "app:status".into();
        let mut refuse = typed_raw_item(producer, 2);
        refuse.app_id = "app:status".into();
        refuse.action = "fs.write".into();
        refuse.payload_json = "{}".into();
        let notify_items = [park, refuse]
            .into_iter()
            .map(|raw| shared::NotifyInboxItem {
                protocol: raw.protocol,
                producer_id: raw.producer_id,
                producer_sequence: raw.producer_sequence,
                ingress_id: raw.ingress_id,
                request_id: raw.request_id,
                app_id: raw.app_id,
                claimed_actor: None,
                action: raw.action,
                payload_json: raw.payload_json,
                created_at: raw.created_at,
            })
            .collect::<Vec<_>>();
        ingress_doc.with_document(|document| {
            let mut tx = document.transaction();
            autosurgeon::reconcile(
                &mut tx,
                &shared::IngressDoc {
                    schema_version: 1,
                    notify_items,
                    acks: Vec::new(),
                },
            )
            .unwrap();
            tx.commit();
        });

        let mut status_rx = bridge.lock().await.pi_tx.subscribe();
        let worker = tokio::spawn(run_execution_worker(bridge.clone(), execution_rx));
        let ingress_loop =
            tokio::spawn(run_ingress_change_loop(ingress_doc.clone(), bridge.clone()));
        let mut statuses = Vec::new();
        let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
        while tokio::time::Instant::now() < deadline {
            let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
            let Ok(Ok(message)) = tokio::time::timeout(remaining, status_rx.recv()).await else {
                break;
            };
            let value: serde_json::Value = serde_json::from_str(&message).unwrap();
            if matches!(
                value["type"].as_str(),
                Some("gate_status" | "execution_status")
            ) {
                statuses.push(value);
            }
            if statuses
                .iter()
                .filter(|value| value["type"] == "gate_status")
                .count()
                >= 2
            {
                break;
            }
        }

        let clear = {
            let mut bridge = bridge.lock().await;
            accept_command(
                &mut bridge,
                test_command_intent(
                    "pi:status-clear",
                    "app:status",
                    capability::PI_LOOPBACK_PRINCIPAL,
                    "app.clear",
                    serde_json::json!({}),
                ),
            )
            .unwrap()
        };
        dispatch_admission(bridge.clone(), clear).await;
        let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
        while tokio::time::Instant::now() < deadline {
            let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
            let Ok(Ok(message)) = tokio::time::timeout(remaining, status_rx.recv()).await else {
                break;
            };
            let value: serde_json::Value = serde_json::from_str(&message).unwrap();
            if matches!(
                value["type"].as_str(),
                Some("gate_status" | "execution_status")
            ) {
                statuses.push(value);
            }
            if statuses.iter().any(|value| {
                value["type"] == "execution_status" && value["state"] == "result_observed"
            }) {
                break;
            }
        }
        ingress_loop.abort();
        worker.abort();

        let gate = |action: &str| {
            statuses
                .iter()
                .find(|value| value["type"] == "gate_status" && value["action"] == action)
                .cloned()
                .unwrap_or_else(|| panic!("missing gate_status for {action}: {statuses:?}"))
        };
        assert_eq!(gate("agent.ask")["decision"], "park");
        assert_eq!(gate("agent.ask")["code"], "confirmation_required");
        assert_eq!(gate("fs.write")["decision"], "refuse");
        assert_eq!(gate("fs.write")["code"], "action_refused");
        assert_eq!(gate("app.clear")["decision"], "dispatch");
        let execution_states = statuses
            .iter()
            .filter(|value| value["type"] == "execution_status")
            .map(|value| value["state"].as_str().unwrap())
            .collect::<Vec<_>>();
        assert_eq!(
            execution_states,
            ["requested", "dispatch_started", "result_observed"]
        );

        let projected = bridge.lock().await.doc.with_document(|document| {
            autosurgeon::hydrate::<_, AgentDoc>(document)
                .unwrap()
                .gate_execution_views
        });
        let projected_code = |action: &str| {
            projected
                .iter()
                .find(|view| view.action == action)
                .and_then(|view| view.code.as_deref())
        };
        assert_eq!(projected_code("agent.ask"), Some("confirmation_required"));
        assert_eq!(projected_code("fs.write"), Some("action_refused"));
    }

    #[test]
    fn test_pi_connection_epoch_exhaustion_fails_closed() {
        let directory = tempfile::tempdir().unwrap();
        let store = authority_store::AuthorityStore::open(directory.path()).unwrap();
        let mut delivery = AuthorityDeliveryRuntime::new(store);
        delivery.next_connection_epoch = u64::MAX;
        let (sender, _receiver) = tokio::sync::mpsc::unbounded_channel();
        assert!(matches!(
            delivery.register_sender(sender),
            Err(RuntimeError::InvalidCommand(
                "Pi connection epoch exhausted"
            ))
        ));
        assert!(delivery.typed_sender.is_none());
        assert_eq!(delivery.next_connection_epoch, u64::MAX);
    }

    #[tokio::test]
    async fn test_pi_sender_replacement_before_old_failure_has_no_lost_wakeup() {
        let directory = tempfile::tempdir().unwrap();
        let mut store = authority_store::AuthorityStore::open(directory.path()).unwrap();
        let mut ingress = ingress::IngressRuntime::new("transport:makepad-host:wakeup", false);
        ingress.test_enable_shadow_gating(&mut store);
        let repo = samod::Repo::build_tokio().load().await;
        let runtime_doc = repo.create(fresh_agent_document()).await.unwrap();
        let ingress_doc = repo.create(fresh_ingress_document()).await.unwrap();
        let (bridge, _receiver) = test_bridge(
            runtime_doc,
            ingress_doc,
            ingress,
            AuthorityDeliveryRuntime::new(store),
        );
        let (old_tx, mut old_rx) = tokio::sync::mpsc::unbounded_channel();
        bridge.lock().await.register_typed_sender(old_tx).unwrap();
        let delivery = tokio::spawn(send_legacy_pi_effect(
            bridge.clone(),
            "execution:wakeup",
            "{}".into(),
        ));
        let old_completion = match old_rx.recv().await.unwrap() {
            PiForwardItem::TypedDelivery { completion, .. } => completion,
            PiForwardItem::Legacy(_) => unreachable!(),
        };
        let (new_tx, mut new_rx) = tokio::sync::mpsc::unbounded_channel();
        let new_epoch = bridge.lock().await.register_typed_sender(new_tx).unwrap();
        old_completion
            .send(Err(TypedWriteError::Socket("old connection closed".into())))
            .unwrap();
        let new_completion = match tokio::time::timeout(Duration::from_secs(1), new_rx.recv())
            .await
            .expect("replacement must be rechecked without waiting for another notification")
            .unwrap()
        {
            PiForwardItem::TypedDelivery { completion, .. } => completion,
            PiForwardItem::Legacy(_) => unreachable!(),
        };
        new_completion.send(Ok(())).unwrap();
        assert_eq!(delivery.await.unwrap().unwrap(), new_epoch);
    }

    #[tokio::test]
    async fn test_linked_removal_pending_disconnect_reconciles_atomically_and_advances_fifo() {
        let directory = tempfile::tempdir().unwrap();
        let mut store = authority_store::AuthorityStore::open(directory.path()).unwrap();
        let mut ingress = ingress::IngressRuntime::new("transport:makepad-host:linked-loss", false);
        ingress.test_enable_shadow_gating(&mut store);
        ingress
            .test_commit_gated_raw(&mut store, typed_raw_item("makepad-host:linked-loss", 1))
            .unwrap();
        let repo = samod::Repo::build_tokio().load().await;
        let runtime_doc = repo.create(fresh_agent_document()).await.unwrap();
        let ingress_doc = repo.create(fresh_ingress_document()).await.unwrap();
        let (bridge, mut execution_rx) = test_bridge(
            runtime_doc,
            ingress_doc,
            ingress,
            AuthorityDeliveryRuntime::new(store),
        );
        schedule_execution(bridge.clone());
        let work = tokio::time::timeout(Duration::from_secs(1), execution_rx.recv())
            .await
            .unwrap()
            .unwrap();
        let (execution_id, binding) = work_identity(&work).unwrap();
        let execution_epoch = bridge.lock().await.execution_runtime.in_flight().unwrap().1;
        let (old_tx, mut old_rx) = tokio::sync::mpsc::unbounded_channel();
        let old_epoch = bridge.lock().await.register_typed_sender(old_tx).unwrap();
        let (event_tx, _event_rx) = tokio::sync::mpsc::unbounded_channel();
        bridge.lock().await.active_waiter = Some(ActiveExecutionWaiter {
            execution_id: execution_id.clone(),
            authority_source_event_id: binding.source_event_id().into(),
            external_source_event_id: "makepad-host:linked-loss:1".into(),
            app_id: binding.scope().app_id.clone(),
            action: binding.intent().action().into(),
            execution_epoch,
            observe: false,
            allow_pi_refusal: true,
            pi_connection_epoch: None,
            write_succeeded: false,
            sender: event_tx,
        });
        let linked = tokio::spawn(send_linked_pi_effect(bridge.clone()));
        let completion = match old_rx.recv().await.unwrap() {
            PiForwardItem::TypedDelivery { completion, .. } => completion,
            PiForwardItem::Legacy(_) => unreachable!(),
        };
        bridge
            .lock()
            .await
            .authority_delivery
            .store_mut()
            .test_inject_next_prepare_sync_failure();
        completion.send(Ok(())).unwrap();
        tokio::time::sleep(Duration::from_millis(5)).await;
        let (new_tx, _new_rx) = tokio::sync::mpsc::unbounded_channel();
        let new_epoch = bridge.lock().await.register_typed_sender(new_tx).unwrap();
        assert!(new_epoch > old_epoch);
        let failure = tokio::time::timeout(Duration::from_secs(1), linked)
            .await
            .unwrap()
            .unwrap()
            .unwrap_err();
        {
            let mut bridge = bridge.lock().await;
            assert!(bridge.authority_delivery.in_flight.is_none());
            assert_eq!(bridge.authority_delivery.store().state().pi_outbox.len(), 1);
            let completion = execution::ExecutionCompletion {
                execution_id: execution_id.clone(),
                epoch: execution_epoch,
                result: Err(failure),
            };
            let BridgeState {
                execution_runtime,
                authority_delivery,
                ..
            } = &mut *bridge;
            assert!(
                execution_runtime
                    .complete(authority_delivery.store_mut(), completion)
                    .unwrap()
            );
            let state = authority_delivery.store().state();
            assert!(state.pi_outbox.is_empty());
            assert!(state.execution_book.outbox.is_empty());
            assert_eq!(
                state.execution_book.ledger[0].state,
                ExecutionState::ReconcileRequired
            );
        }

        let next = {
            let mut bridge = bridge.lock().await;
            accept_command(
                &mut bridge,
                test_command_intent(
                    "pi:after-linked-loss",
                    "app:delivery-test",
                    capability::PI_LOOPBACK_PRINCIPAL,
                    "app.clear",
                    serde_json::json!({}),
                ),
            )
            .unwrap()
        };
        dispatch_admission(bridge.clone(), next).await;
        let next_work = tokio::time::timeout(Duration::from_secs(1), execution_rx.recv())
            .await
            .expect("the next FIFO item must dispatch after reconciliation")
            .unwrap();
        assert_ne!(work_identity(&next_work).unwrap().0, execution_id);
    }

    #[tokio::test]
    async fn test_exit_waits_for_successful_terminal_commit_and_retries_without_reexecution() {
        let (_directory, bridge, mut scheduled_receiver) = enforce_test_bridge().await;
        let admission = {
            let mut bridge = bridge.lock().await;
            accept_command(
                &mut bridge,
                test_command_intent(
                    "pi:exit-retry",
                    "harness",
                    capability::PI_LOOPBACK_PRINCIPAL,
                    "harness.exit",
                    serde_json::json!({}),
                ),
            )
            .unwrap()
        };
        dispatch_admission(bridge.clone(), admission).await;
        let work = tokio::time::timeout(Duration::from_secs(1), scheduled_receiver.recv())
            .await
            .unwrap()
            .unwrap();
        {
            let mut bridge = bridge.lock().await;
            assert_eq!(
                bridge.execution_runtime.in_flight().map(|(id, _)| id),
                Some(work_identity(&work).unwrap().0.as_str())
            );
            bridge
                .authority_delivery
                .store_mut()
                .test_inject_next_prepare_sync_failure();
        }
        let (worker_tx, worker_rx) = tokio::sync::mpsc::unbounded_channel();
        let worker = tokio::spawn(run_execution_worker(bridge.clone(), worker_rx));
        worker_tx.send(work).unwrap();
        tokio::time::sleep(Duration::from_millis(5)).await;
        let exit_before_retry = {
            let bridge = bridge.lock().await;
            bridge.doc.with_document(|document| {
                use autosurgeon::hydrate;
                let agent: AgentDoc = hydrate(document).unwrap_or_default();
                agent.should_exit
            })
        };
        assert!(
            !exit_before_retry,
            "failed terminal commit must not apply exit"
        );
        tokio::time::timeout(Duration::from_secs(1), async {
            loop {
                let exited = {
                    let bridge = bridge.lock().await;
                    bridge.doc.with_document(|document| {
                        use autosurgeon::hydrate;
                        let agent: AgentDoc = hydrate(document).unwrap_or_default();
                        agent.should_exit
                    })
                };
                if exited {
                    break;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("exit applies only after the retried terminal commit succeeds");
        {
            let bridge = bridge.lock().await;
            let state = bridge.authority_delivery.store().state();
            assert_eq!(state.execution_book.ledger.len(), 1);
            assert_eq!(
                state.execution_book.ledger[0].state,
                ExecutionState::ResultObserved
            );
            assert!(state.execution_book.outbox.is_empty());
        }
        worker.abort();
    }

    #[tokio::test]
    async fn test_ingress_change_loop_processes_preexisting_snapshot() {
        let principal_id = "transport:makepad-host:startup";
        let producer_id = "makepad-host:startup";
        let mut prepopulated = automerge::Automerge::new();
        {
            let mut tx = prepopulated.transaction();
            autosurgeon::reconcile(
                &mut tx,
                &IngressDoc {
                    schema_version: 1,
                    notify_items: vec![shared::NotifyInboxItem {
                        protocol: "cfp-lite/0.1".into(),
                        producer_id: producer_id.into(),
                        producer_sequence: 1,
                        ingress_id: format!("{producer_id}:1"),
                        request_id: format!("{producer_id}:1"),
                        app_id: "app:startup".into(),
                        claimed_actor: None,
                        action: "agent.ask".into(),
                        payload_json: r#"{"message":"already present"}"#.into(),
                        created_at: "1700000000000".into(),
                    }],
                    acks: Vec::new(),
                },
            )
            .unwrap();
            tx.commit();
        }

        let repo = samod::Repo::build_tokio().load().await;
        let runtime_doc = repo.create(fresh_agent_document()).await.unwrap();
        let ingress_doc = repo.create(prepopulated).await.unwrap();
        let (typed_tx, mut typed_rx) = tokio::sync::mpsc::unbounded_channel();
        let authority_directory = tempfile::tempdir().unwrap();
        let mut authority_store =
            authority_store::AuthorityStore::open(authority_directory.path()).unwrap();
        let mut ingress_runtime = ingress::IngressRuntime::new(principal_id, false);
        ingress_runtime.test_enable_shadow_gating(&mut authority_store);
        let mut delivery = AuthorityDeliveryRuntime::new(authority_store);
        delivery.register_sender(typed_tx).unwrap();
        let (bridge, execution_receiver) =
            test_bridge(runtime_doc, ingress_doc.clone(), ingress_runtime, delivery);
        let worker_task = tokio::spawn(run_execution_worker(bridge.clone(), execution_receiver));

        let loop_task = tokio::spawn(run_ingress_change_loop(ingress_doc.clone(), bridge.clone()));
        let message = tokio::time::timeout(Duration::from_secs(1), typed_rx.recv())
            .await
            .expect("preexisting ingress must not wait for a later CRDT change")
            .expect("typed sender must remain open");
        let (body, completion) = match message {
            PiForwardItem::TypedDelivery {
                body, completion, ..
            } => (body, completion),
            PiForwardItem::Legacy(_) => panic!("typed ingress used legacy broadcast"),
        };
        let message: serde_json::Value = serde_json::from_str(&body).unwrap();
        assert_eq!(message["type"], "interaction.proposed");
        assert_eq!(message["event_id"], format!("{producer_id}:1"));
        assert_eq!(message["transport_principal_id"], principal_id);
        completion.send(Ok(())).unwrap();

        let acks = ingress_doc.with_document(|document| {
            autosurgeon::hydrate_prop::<_, Vec<shared::IngressAck>, _, _>(
                document,
                &automerge::ROOT,
                "acks",
            )
            .unwrap()
        });
        assert_eq!(
            acks,
            vec![shared::IngressAck {
                transport_principal_id: principal_id.into(),
                producer_id: producer_id.into(),
                through_sequence: 1,
            }]
        );
        loop_task.abort();
        worker_task.abort();
    }

    #[tokio::test]
    async fn test_authority_pi_outbox_recovery_and_delivery_semantics() {
        let directory = tempfile::tempdir().unwrap();
        let principal = shared::cfp_lite::Principal {
            id: "transport:makepad-host:delivery-test".into(),
        };
        let producer = "makepad-host:delivery-test";
        let mut store = authority_store::AuthorityStore::open(directory.path()).unwrap();
        let mut ingress = ingress::IngressRuntime::new(principal.id.clone(), false);
        ingress.test_enable_shadow_gating(&mut store);
        for sequence in 2..=18 {
            ingress
                .test_commit_gated_raw(&mut store, typed_raw_item(producer, sequence))
                .unwrap();
        }
        ingress
            .test_commit_gated_raw(&mut store, typed_raw_item(producer, 1))
            .unwrap();
        assert_eq!(store.state().pi_outbox.len(), 18, "evidence exceeds 16");

        let first_delivery_id = store.state().pi_outbox[0].delivery_id.clone();
        let first_event_id = store.state().pi_outbox[0].event_id.clone();
        let mut delivery = AuthorityDeliveryRuntime::new(store);
        assert!(matches!(
            delivery.prepare_typed_delivery(),
            PrepareTypedDelivery::NoSender
        ));
        assert_eq!(delivery.store().state().pi_outbox.len(), 18);

        let (closed_tx, closed_rx) = tokio::sync::mpsc::unbounded_channel();
        drop(closed_rx);
        delivery.register_sender(closed_tx).unwrap();
        assert!(matches!(
            delivery.prepare_typed_delivery(),
            PrepareTypedDelivery::ClosedSender
        ));
        assert_eq!(delivery.store().state().pi_outbox.len(), 18);
        assert_eq!(delivery.in_flight_delivery_id(), None);

        let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
        delivery.register_sender(tx).unwrap();
        let pending = match delivery.prepare_typed_delivery() {
            PrepareTypedDelivery::Enqueued(pending) => pending,
            other => panic!("expected one enqueued FIFO head, got {other:?}"),
        };
        assert_eq!(
            delivery.in_flight_delivery_id(),
            Some(first_delivery_id.as_str())
        );
        assert!(matches!(
            delivery.prepare_typed_delivery(),
            PrepareTypedDelivery::AlreadyInFlight
        ));
        let forward = rx.try_recv().expect("only one head is enqueued");
        assert!(
            rx.try_recv().is_err(),
            "repeated flush must not enqueue twice"
        );
        let completion = match forward {
            PiForwardItem::TypedDelivery {
                body,
                delivery_id,
                event_id,
                completion,
            } => {
                assert_eq!(delivery_id, first_delivery_id);
                assert_eq!(event_id, first_event_id);
                assert_eq!(
                    serde_json::from_str::<serde_json::Value>(&body).unwrap()["event_id"],
                    first_event_id
                );
                completion
            }
            PiForwardItem::Legacy(_) => panic!("typed outbox used the legacy path"),
        };

        completion
            .send(Err(TypedWriteError::Socket("closed before write".into())))
            .unwrap();
        let write_result = pending.wait().await;
        assert_eq!(delivery.store().state().pi_outbox.len(), 18);
        assert_eq!(
            delivery.finish_typed_delivery(write_result).unwrap(),
            FinishTypedDelivery::RetainedAfterWriteFailure
        );
        assert_eq!(delivery.in_flight_delivery_id(), None);
        assert_eq!(
            delivery.store().state().pi_outbox[0].delivery_id,
            first_delivery_id
        );

        let (completion_closed_tx, mut completion_closed_rx) =
            tokio::sync::mpsc::unbounded_channel();
        delivery.register_sender(completion_closed_tx).unwrap();
        let pending = match delivery.prepare_typed_delivery() {
            PrepareTypedDelivery::Enqueued(pending) => pending,
            other => panic!("expected completion-close attempt, got {other:?}"),
        };
        let completion = match completion_closed_rx.try_recv().unwrap() {
            PiForwardItem::TypedDelivery { completion, .. } => completion,
            PiForwardItem::Legacy(_) => unreachable!(),
        };
        drop(completion);
        let write_result = pending.wait().await;
        assert_eq!(write_result.result, Err(TypedWriteError::CompletionClosed));
        assert_eq!(
            delivery.finish_typed_delivery(write_result).unwrap(),
            FinishTypedDelivery::RetainedAfterWriteFailure
        );
        assert_eq!(delivery.in_flight_delivery_id(), None);
        assert_eq!(delivery.store().state().pi_outbox.len(), 18);

        let (old_tx, mut old_rx) = tokio::sync::mpsc::unbounded_channel();
        delivery.register_sender(old_tx).unwrap();
        let old_pending = match delivery.prepare_typed_delivery() {
            PrepareTypedDelivery::Enqueued(pending) => pending,
            other => panic!("expected old-connection attempt, got {other:?}"),
        };
        let old_attempt = old_pending.attempt.clone();
        let old_completion = match old_rx.try_recv().unwrap() {
            PiForwardItem::TypedDelivery {
                delivery_id,
                completion,
                ..
            } => {
                assert_eq!(delivery_id, first_delivery_id);
                completion
            }
            PiForwardItem::Legacy(_) => unreachable!(),
        };
        let (new_tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
        delivery.register_sender(new_tx).unwrap();
        drop(old_completion);
        assert_eq!(
            delivery
                .finish_typed_delivery(old_pending.wait().await)
                .unwrap(),
            FinishTypedDelivery::RetainedAfterWriteFailure
        );
        assert!(delivery.has_typed_sender(), "new connection epoch survives");

        let pending = match delivery.prepare_typed_delivery() {
            PrepareTypedDelivery::Enqueued(pending) => pending,
            other => panic!("expected exactly one retry on the new connection, got {other:?}"),
        };
        let completion = match rx.try_recv().unwrap() {
            PiForwardItem::TypedDelivery {
                delivery_id,
                event_id,
                completion,
                ..
            } => {
                assert_eq!(delivery_id, first_delivery_id);
                assert_eq!(event_id, first_event_id);
                completion
            }
            PiForwardItem::Legacy(_) => unreachable!(),
        };
        assert!(rx.try_recv().is_err());
        assert!(matches!(
            delivery.prepare_typed_delivery(),
            PrepareTypedDelivery::AlreadyInFlight
        ));
        assert_eq!(
            delivery
                .finish_typed_delivery(TypedDeliveryWriteResult {
                    attempt: old_attempt,
                    result: Ok(()),
                })
                .unwrap(),
            FinishTypedDelivery::IgnoredStaleAttempt
        );
        assert_eq!(
            delivery.in_flight_delivery_id(),
            Some(first_delivery_id.as_str()),
            "stale completion cannot clear the new connection's in-flight head"
        );
        completion.send(Ok(())).unwrap();
        let write_result = pending.wait().await;
        delivery.store_mut().test_inject_next_prepare_sync_failure();
        assert!(delivery.finish_typed_delivery(write_result).is_err());
        assert_eq!(
            delivery.in_flight_delivery_id(),
            Some(first_delivery_id.as_str()),
            "a successful local write remains in-flight while durable removal is retried"
        );
        assert_eq!(delivery.store().state().pi_outbox.len(), 18);
        assert_eq!(
            delivery.store().state().pi_outbox[0].delivery_id,
            first_delivery_id
        );

        assert!(matches!(
            delivery.prepare_typed_delivery(),
            PrepareTypedDelivery::AlreadyInFlight
        ));
        assert!(
            rx.try_recv().is_err(),
            "durable removal retry must not resend a frame that was already written"
        );
        assert_eq!(
            delivery.store().state().pi_outbox[0].delivery_id,
            first_delivery_id,
            "local WebSocket write success is not removal until the fenced WAL commit"
        );
        assert_eq!(
            delivery.retry_typed_delivery_removal().unwrap(),
            FinishTypedDelivery::DurablyRemoved
        );
        assert_eq!(delivery.store().state().pi_outbox.len(), 17);
        drop(delivery);

        let store = authority_store::AuthorityStore::open(directory.path()).unwrap();
        let delivery = AuthorityDeliveryRuntime::new(store);
        assert_eq!(delivery.in_flight_delivery_id(), None);
        assert!(
            delivery
                .store()
                .state()
                .pi_outbox
                .iter()
                .all(|entry| entry.delivery_id != first_delivery_id),
            "durable removal is the only boundary that suppresses restart retry"
        );

        let retry_directory = tempfile::tempdir().unwrap();
        let mut retry_store =
            authority_store::AuthorityStore::open(retry_directory.path()).unwrap();
        let mut retry_ingress =
            ingress::IngressRuntime::new("transport:makepad-host:restart-test", false);
        retry_ingress.test_enable_shadow_gating(&mut retry_store);
        retry_ingress
            .test_commit_gated_raw(
                &mut retry_store,
                typed_raw_item("makepad-host:restart-test", 1),
            )
            .unwrap();
        let retry_id = retry_store.state().pi_outbox[0].delivery_id.clone();
        let mut before_restart = AuthorityDeliveryRuntime::new(retry_store);
        let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
        before_restart.register_sender(tx).unwrap();
        assert!(matches!(
            before_restart.prepare_typed_delivery(),
            PrepareTypedDelivery::Enqueued(_)
        ));
        assert!(matches!(
            rx.try_recv().unwrap(),
            PiForwardItem::TypedDelivery { .. }
        ));
        drop(before_restart);

        let reopened = authority_store::AuthorityStore::open(retry_directory.path()).unwrap();
        let mut after_restart = AuthorityDeliveryRuntime::new(reopened);
        assert_eq!(after_restart.in_flight_delivery_id(), None);
        let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
        after_restart.register_sender(tx).unwrap();
        assert!(matches!(
            after_restart.prepare_typed_delivery(),
            PrepareTypedDelivery::Enqueued(_)
        ));
        match rx.try_recv().unwrap() {
            PiForwardItem::TypedDelivery { delivery_id, .. } => assert_eq!(delivery_id, retry_id),
            PiForwardItem::Legacy(_) => unreachable!(),
        }

        let projection_directory = tempfile::tempdir().unwrap();
        let projection_principal_id = "transport:makepad-host:removal-projection";
        let projection_producer_id = "makepad-host:removal-projection";
        let mut projection_store =
            authority_store::AuthorityStore::open(projection_directory.path()).unwrap();
        let mut projection_ingress = ingress::IngressRuntime::new(projection_principal_id, false);
        projection_ingress.test_enable_shadow_gating(&mut projection_store);
        projection_ingress
            .test_commit_gated_raw(
                &mut projection_store,
                typed_raw_item(projection_producer_id, 1),
            )
            .unwrap();
        let repo = samod::Repo::build_tokio().load().await;
        let runtime_doc = repo.create(fresh_agent_document()).await.unwrap();
        runtime_doc.with_document(|document| {
            let forged = Some(shared::AuthorityHead {
                store_generation: 999,
                head_log_seq: 999,
                reducer_version: 999,
                head_commit_hash: "forged".into(),
                projection_hash: "forged".into(),
            });
            let mut tx = document.transaction();
            autosurgeon::reconcile_prop(&mut tx, automerge::ROOT, "authority_head", &forged)
                .unwrap();
            tx.commit();
        });
        let ingress_doc = repo.create(fresh_ingress_document()).await.unwrap();
        ingress_doc.with_document(|document| {
            let forged = vec![shared::IngressAck {
                transport_principal_id: "transport:forged".into(),
                producer_id: "forged".into(),
                through_sequence: 999,
            }];
            let mut tx = document.transaction();
            autosurgeon::reconcile_prop(&mut tx, automerge::ROOT, "acks", &forged).unwrap();
            tx.commit();
        });
        let (projection_tx, mut projection_rx) = tokio::sync::mpsc::unbounded_channel();
        let mut projection_delivery = AuthorityDeliveryRuntime::new(projection_store);
        projection_delivery.register_sender(projection_tx).unwrap();
        let mut projection_runtime = ingress::IngressRuntime::new(projection_principal_id, false);
        projection_runtime.test_fail_next_projections(1);
        let (projection_bridge, projection_execution_receiver) = test_bridge(
            runtime_doc.clone(),
            ingress_doc.clone(),
            projection_runtime,
            projection_delivery,
        );
        let _projection_worker = tokio::spawn(run_execution_worker(
            projection_bridge.clone(),
            projection_execution_receiver,
        ));
        schedule_execution(projection_bridge.clone());
        let completion = match tokio::time::timeout(Duration::from_secs(1), projection_rx.recv())
            .await
            .unwrap()
            .unwrap()
        {
            PiForwardItem::TypedDelivery { completion, .. } => completion,
            PiForwardItem::Legacy(_) => unreachable!(),
        };
        completion.send(Ok(())).unwrap();

        let deadline = tokio::time::Instant::now() + Duration::from_secs(1);
        loop {
            let removed = projection_bridge
                .lock()
                .await
                .authority_delivery
                .store()
                .state()
                .pi_outbox
                .is_empty();
            if removed {
                break;
            }
            assert!(tokio::time::Instant::now() < deadline);
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        let (state_after_removal, wal_after_removal) = {
            let bridge = projection_bridge.lock().await;
            assert_eq!(bridge.authority_delivery.store().state().generation, 4);
            assert!(bridge.projection_retry_active);
            (
                bridge.authority_delivery.store().state().clone(),
                std::fs::read(projection_directory.path().join("authority.wal")).unwrap(),
            )
        };

        let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
        loop {
            let acks = ingress_doc.with_document(|document| {
                autosurgeon::hydrate_prop::<_, Vec<shared::IngressAck>, _, _>(
                    document,
                    &automerge::ROOT,
                    "acks",
                )
                .unwrap()
            });
            let head = runtime_doc.with_document(|document| {
                autosurgeon::hydrate::<_, AgentDoc>(document)
                    .unwrap()
                    .authority_head
                    .unwrap()
            });
            if acks
                == vec![shared::IngressAck {
                    transport_principal_id: projection_principal_id.into(),
                    producer_id: projection_producer_id.into(),
                    through_sequence: 1,
                }]
                && head.store_generation == state_after_removal.generation
                && head.head_log_seq == state_after_removal.projection.head_log_seq
                && !projection_bridge.lock().await.projection_retry_active
            {
                break;
            }
            assert!(tokio::time::Instant::now() < deadline);
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        let bridge = projection_bridge.lock().await;
        assert_eq!(
            bridge.authority_delivery.store().state(),
            &state_after_removal
        );
        assert_eq!(
            std::fs::read(projection_directory.path().join("authority.wal")).unwrap(),
            wal_after_removal,
            "projection retry cannot mutate AuthorityStore bytes"
        );
    }

    #[tokio::test]
    async fn test_authority_head_projection_is_rebuildable_and_untrusted() {
        use automerge::transaction::Transactable;

        let directory = tempfile::tempdir().unwrap();
        let mut store = authority_store::AuthorityStore::open(directory.path()).unwrap();
        let principal = shared::cfp_lite::Principal {
            id: "transport:makepad-host:projection-test".into(),
        };
        for sequence in 1..=2 {
            store
                .commit_ingress(
                    &store.fence(),
                    principal.clone(),
                    typed_raw_item("makepad-host:projection-test", sequence),
                )
                .unwrap();
        }
        let expected_head = store.authority_head();
        let state_before = store.state().clone();
        let wal_before = std::fs::read(directory.path().join("authority.wal")).unwrap();

        let repo = samod::Repo::build_tokio().load().await;
        let runtime_doc = repo.create(fresh_agent_document()).await.unwrap();
        runtime_doc.with_document(|document| {
            let mut agent: AgentDoc = autosurgeon::hydrate(document).unwrap();
            agent.pending_app = Some(shared::PendingApp {
                id: "legacy-app".into(),
                splash_body: "Label{text:\"legacy\"}".into(),
                status: shared::AppStatus::Launched,
            });
            agent.extension_requests = true;
            agent.user_response = Some("legacy-response".into());
            agent.user_response_version = 41;
            agent.pi_response = Some("legacy-pi-data".into());
            let mut tx = document.transaction();
            autosurgeon::reconcile(&mut tx, &agent).unwrap();
            tx.commit();
        });
        let legacy_before = runtime_doc.with_document(|document| {
            let mut agent: AgentDoc = autosurgeon::hydrate(document).unwrap();
            agent.authority_head = None;
            agent
        });

        project_authority_head(&runtime_doc, &store).unwrap();
        let projected = runtime_doc
            .with_document(|document| autosurgeon::hydrate::<_, AgentDoc>(document).unwrap());
        assert_eq!(projected.authority_head, Some(expected_head.clone()));
        assert_agent_legacy_fields_eq(&projected, &legacy_before);

        for forged in [
            None,
            Some(shared::AuthorityHead {
                store_generation: 1,
                head_log_seq: 1,
                reducer_version: 999,
                head_commit_hash: "forged-commit".into(),
                projection_hash: "forged-projection".into(),
            }),
        ] {
            runtime_doc.with_document(|document| {
                let mut tx = document.transaction();
                autosurgeon::reconcile_prop(&mut tx, automerge::ROOT, "authority_head", &forged)
                    .unwrap();
                tx.commit();
            });
            project_authority_head(&runtime_doc, &store).unwrap();
            let agent = runtime_doc
                .with_document(|document| autosurgeon::hydrate::<_, AgentDoc>(document).unwrap());
            assert_eq!(agent.authority_head, Some(expected_head.clone()));
            assert_agent_legacy_fields_eq(&agent, &legacy_before);
        }

        runtime_doc.with_document(|document| {
            let mut tx = document.transaction();
            tx.put(
                automerge::ROOT,
                "authority_head",
                "malformed-untrusted-head",
            )
            .unwrap();
            tx.commit();
        });
        project_authority_head(&runtime_doc, &store).unwrap();
        let repaired = runtime_doc
            .with_document(|document| autosurgeon::hydrate::<_, AgentDoc>(document).unwrap());
        assert_eq!(repaired.authority_head, Some(expected_head.clone()));
        assert_agent_legacy_fields_eq(&repaired, &legacy_before);

        let error = project_authority_head_with(&runtime_doc, &store, |_document, _head| {
            Err(AuthorityProjectionError::Reconcile(
                "injected Automerge projection failure".into(),
            ))
        })
        .unwrap_err();
        assert!(matches!(error, AuthorityProjectionError::Reconcile(_)));
        assert_eq!(store.state(), &state_before);
        assert_eq!(
            std::fs::read(directory.path().join("authority.wal")).unwrap(),
            wal_before,
            "untrusted RuntimeDoc projection cannot mutate AuthorityStore bytes"
        );
        project_authority_head(&runtime_doc, &store).unwrap();
        let retried = runtime_doc
            .with_document(|document| autosurgeon::hydrate::<_, AgentDoc>(document).unwrap());
        assert_eq!(retried.authority_head, Some(expected_head));
    }

    #[tokio::test]
    async fn test_gate_execution_projection_round_trip_and_boundary() {
        use crate::authority_store::PolicyActivation;
        use crate::capability::{
            BUILTIN_MANIFEST_JSON, CapabilityRuntime, CommandIntent, PI_LOOPBACK_PRINCIPAL,
        };
        use shared::cfp_lite::{
            EffectiveDecision, ExecutionIntent, ExecutionState, GateProfile, Principal, RetryClass,
        };

        fn decision_name(decision: EffectiveDecision) -> &'static str {
            match decision {
                EffectiveDecision::Query => "query",
                EffectiveDecision::Dispatch => "dispatch",
                EffectiveDecision::CompatibilityDispatch => "compatibility_dispatch",
                EffectiveDecision::ReviewedDispatch => "reviewed_dispatch",
                EffectiveDecision::Park => "park",
                EffectiveDecision::Refuse => "refuse",
            }
        }

        fn execution_state_name(state: ExecutionState) -> &'static str {
            match state {
                ExecutionState::Requested => "requested",
                ExecutionState::DispatchStarted => "dispatch_started",
                ExecutionState::ResultObserved => "result_observed",
                ExecutionState::Failed => "failed",
                ExecutionState::ReconcileRequired => "reconcile_required",
            }
        }

        fn retry_name(retry: RetryClass) -> &'static str {
            match retry {
                RetryClass::ReplaySafe => "replay_safe",
                RetryClass::AmbiguousExternalEffect => "ambiguous_external_effect",
            }
        }

        let source = include_str!("main.rs");
        let projection_helper = source
            .split_once("fn gate_execution_views_from_projection")
            .unwrap()
            .1
            .split_once("fn reconcile_gate_execution_views")
            .unwrap()
            .0;
        assert!(projection_helper.contains(".source_event_ids"));
        assert!(projection_helper.contains("projection.execution_order"));
        assert!(projection_helper.contains("projection.executions"));
        assert!(
            !projection_helper.contains("source_execution_index"),
            "RuntimeDoc view must be derived exclusively from RuntimeProjection"
        );
        assert!(
            !projection_helper.contains(".filter("),
            "missing gates must fail closed instead of being filtered out"
        );

        let directory = tempfile::tempdir().unwrap();
        let mut store = authority_store::AuthorityStore::open(directory.path()).unwrap();
        let runtime = CapabilityRuntime::from_parts("enforce", BUILTIN_MANIFEST_JSON).unwrap();
        assert_eq!(runtime.profile(), GateProfile::Enforce);
        store
            .activate_policy(
                &store.fence(),
                PolicyActivation {
                    profile: runtime.profile(),
                    manifest_hash: runtime.manifest_hash().to_owned(),
                },
                |_| unreachable!("initial policy activation has no parked bindings"),
            )
            .unwrap();

        for index in 0..70 {
            let (action, payload, principal_id) = match index % 10 {
                8 => (
                    "agent.ask",
                    serde_json::json!({"message": format!("park-{index}")}),
                    "transport:makepad-host:projection",
                ),
                9 => (
                    "fs.write",
                    serde_json::json!({}),
                    "transport:makepad-host:projection",
                ),
                _ => ("app.clear", serde_json::json!({}), PI_LOOPBACK_PRINCIPAL),
            };
            let command = CommandIntent {
                source_event_id: format!("source:projection:{index:03}"),
                app_id: format!("app:projection:{index:03}"),
                principal: Principal {
                    id: principal_id.into(),
                },
                intent: ExecutionIntent::try_new(action, payload).unwrap(),
            };
            let plan = runtime.plan(command.clone()).unwrap();
            store
                .commit_gated_command_with_review(
                    &store.fence(),
                    command,
                    plan,
                    review_proposal_context(),
                )
                .unwrap();
        }

        let projection = &store.state().projection;
        assert_eq!(projection.source_event_ids.len(), 70);
        let execution_by_source = projection
            .execution_order
            .iter()
            .map(|execution_id| {
                let execution = projection.executions.get(execution_id).unwrap();
                (execution.source_event_id.as_str(), execution)
            })
            .collect::<std::collections::BTreeMap<_, _>>();
        let expected = projection
            .source_event_ids
            .iter()
            .skip(projection.source_event_ids.len() - 64)
            .map(|source_event_id| {
                let gate = projection.gates.get(source_event_id).unwrap();
                let execution = execution_by_source.get(source_event_id.as_str()).copied();
                let state = execution.map_or_else(
                    || match gate.effective_decision {
                        EffectiveDecision::Park => "park",
                        EffectiveDecision::Refuse => "refuse",
                        decision => panic!(
                            "non-executed gate must be terminal park/refuse, got {decision:?}"
                        ),
                    },
                    |execution| execution_state_name(execution.state),
                );
                shared::GateExecutionView {
                    source_event_id: source_event_id.clone(),
                    execution_id: execution.map(|execution| execution.execution_id.clone()),
                    action: gate.action.clone(),
                    effective_decision: decision_name(gate.effective_decision).into(),
                    state: state.into(),
                    manifest_hash: gate.manifest_hash.clone(),
                    retry_class: execution
                        .map(|execution| retry_name(execution.retry_class).into()),
                    code: execution
                        .and_then(|execution| execution.code.clone())
                        .or_else(|| match gate.effective_decision {
                            EffectiveDecision::Park => Some("confirmation_required".into()),
                            EffectiveDecision::Refuse => Some("action_refused".into()),
                            _ => None,
                        }),
                    result_ref: execution.and_then(|execution| execution.result_ref.clone()),
                }
            })
            .collect::<Vec<_>>();
        assert_eq!(expected.len(), 64);
        assert_eq!(
            expected.first().unwrap().source_event_id,
            "source:projection:006"
        );
        assert!(expected.iter().any(|view| {
            view.execution_id.is_none() && view.effective_decision == "park" && view.state == "park"
        }));
        assert!(expected.iter().any(|view| {
            view.execution_id.is_none()
                && view.effective_decision == "refuse"
                && view.state == "refuse"
        }));

        let state_before = store.state().clone();
        let generation_before = store.state().generation;
        let wal_before = std::fs::read(directory.path().join("authority.wal")).unwrap();
        let repo = samod::Repo::build_tokio().load().await;
        let runtime_doc = repo.create(fresh_agent_document()).await.unwrap();
        let legacy_head = shared::AuthorityHead {
            store_generation: 777,
            head_log_seq: 888,
            reducer_version: 999,
            head_commit_hash: "forged-head".into(),
            projection_hash: "forged-projection".into(),
        };
        runtime_doc.with_document(|document| {
            let mut agent: AgentDoc = autosurgeon::hydrate(document).unwrap();
            agent.pending_app = Some(shared::PendingApp {
                id: "legacy-app".into(),
                splash_body: "Label{text:\"legacy\"}".into(),
                status: shared::AppStatus::Launched,
            });
            agent.extension_requests = true;
            agent.user_response = Some("legacy-response".into());
            agent.user_response_version = 41;
            agent.authority_head = Some(legacy_head.clone());
            agent.gate_execution_views = vec![shared::GateExecutionView {
                source_event_id: "forged-source".into(),
                execution_id: Some("forged-execution".into()),
                action: "forged.action".into(),
                effective_decision: "dispatch".into(),
                state: "result_observed".into(),
                manifest_hash: "forged-manifest".into(),
                retry_class: Some("replay_safe".into()),
                code: Some("forged-code".into()),
                result_ref: Some("forged-result".into()),
            }];
            let mut tx = document.transaction();
            autosurgeon::reconcile(&mut tx, &agent).unwrap();
            tx.commit();
        });
        let legacy_before = runtime_doc.with_document(|document| {
            let mut agent: AgentDoc = autosurgeon::hydrate(document).unwrap();
            agent.gate_execution_views.clear();
            agent
        });

        project_gate_execution_views(&runtime_doc, &store).unwrap();
        let projected = runtime_doc
            .with_document(|document| autosurgeon::hydrate::<_, AgentDoc>(document).unwrap());
        assert_eq!(projected.gate_execution_views, expected);
        assert_eq!(projected.authority_head, Some(legacy_head.clone()));
        assert_agent_legacy_fields_eq(&projected, &legacy_before);

        for forged in [Vec::new(), vec![projected.gate_execution_views[0].clone()]] {
            runtime_doc.with_document(|document| {
                let mut tx = document.transaction();
                autosurgeon::reconcile_prop(
                    &mut tx,
                    automerge::ROOT,
                    "gate_execution_views",
                    &forged,
                )
                .unwrap();
                tx.commit();
            });
            project_gate_execution_views(&runtime_doc, &store).unwrap();
            let repaired = runtime_doc
                .with_document(|document| autosurgeon::hydrate::<_, AgentDoc>(document).unwrap());
            assert_eq!(repaired.gate_execution_views, expected);
            assert_eq!(repaired.authority_head, Some(legacy_head.clone()));
            assert_agent_legacy_fields_eq(&repaired, &legacy_before);
        }

        let error = project_gate_execution_views_with(&runtime_doc, &store, |_document, _views| {
            Err(AuthorityProjectionError::Reconcile(
                "injected Automerge projection failure".into(),
            ))
        })
        .unwrap_err();
        assert!(matches!(error, AuthorityProjectionError::Reconcile(_)));
        assert_eq!(store.state(), &state_before);
        assert_eq!(store.state().generation, generation_before);
        assert_eq!(
            std::fs::read(directory.path().join("authority.wal")).unwrap(),
            wal_before,
            "untrusted RuntimeDoc projection failure cannot mutate AuthorityStore bytes"
        );

        let mut inconsistent_projection = store.state().projection.clone();
        inconsistent_projection
            .source_event_ids
            .push("source:missing-gate".into());
        let error = gate_execution_views_from_projection(&inconsistent_projection).unwrap_err();
        assert!(matches!(
            error,
            AuthorityProjectionError::InvalidAuthorityState(_)
        ));
    }

    #[tokio::test]
    async fn test_partial_ingress_commit_projects_and_schedules_before_later_failure() {
        let principal_id = "transport:makepad-host:partial-batch";
        let producer_id = "makepad-host:partial-batch";
        let items = (1..=2)
            .map(|sequence| {
                let raw = typed_raw_item(producer_id, sequence);
                shared::NotifyInboxItem {
                    protocol: raw.protocol,
                    producer_id: raw.producer_id,
                    producer_sequence: raw.producer_sequence,
                    ingress_id: raw.ingress_id,
                    request_id: raw.request_id,
                    app_id: raw.app_id,
                    claimed_actor: None,
                    action: raw.action,
                    payload_json: raw.payload_json,
                    created_at: raw.created_at,
                }
            })
            .collect();
        let mut ingress_document = automerge::Automerge::new();
        {
            let mut tx = ingress_document.transaction();
            autosurgeon::reconcile(
                &mut tx,
                &IngressDoc {
                    schema_version: 1,
                    notify_items: items,
                    acks: Vec::new(),
                },
            )
            .unwrap();
            tx.commit();
        }

        let repo = samod::Repo::build_tokio().load().await;
        let runtime_doc = repo.create(fresh_agent_document()).await.unwrap();
        let ingress_doc = repo.create(ingress_document).await.unwrap();
        let directory = tempfile::tempdir().unwrap();
        let mut store = authority_store::AuthorityStore::open(directory.path()).unwrap();
        let mut ingress_runtime = ingress::IngressRuntime::new(principal_id, false);
        ingress_runtime.test_enable_shadow_gating(&mut store);
        ingress_runtime.test_fail_on_item(2);
        let (typed_tx, mut typed_rx) = tokio::sync::mpsc::unbounded_channel();
        let mut authority_delivery = AuthorityDeliveryRuntime::new(store);
        authority_delivery.register_sender(typed_tx).unwrap();
        let (bridge, execution_receiver) = test_bridge(
            runtime_doc.clone(),
            ingress_doc.clone(),
            ingress_runtime,
            authority_delivery,
        );
        let worker_task = tokio::spawn(run_execution_worker(bridge.clone(), execution_receiver));

        let loop_task = tokio::spawn(run_ingress_change_loop(ingress_doc.clone(), bridge.clone()));
        let delivery = tokio::time::timeout(Duration::from_secs(1), typed_rx.recv())
            .await
            .expect("the first durable outbox item must be scheduled despite the later error")
            .expect("typed sender stays open");
        match delivery {
            PiForwardItem::TypedDelivery {
                delivery_id,
                completion,
                ..
            } => {
                assert_eq!(delivery_id, format!("{producer_id}:1"));
                drop(completion);
            }
            PiForwardItem::Legacy(_) => panic!("partial typed commit used legacy forwarding"),
        }

        let projected_acks = ingress_doc.with_document(|document| {
            autosurgeon::hydrate_prop::<_, Vec<shared::IngressAck>, _, _>(
                document,
                &automerge::ROOT,
                "acks",
            )
            .unwrap()
        });
        assert_eq!(
            projected_acks,
            vec![shared::IngressAck {
                transport_principal_id: principal_id.into(),
                producer_id: producer_id.into(),
                through_sequence: 1,
            }]
        );
        let projected_head = runtime_doc.with_document(|document| {
            autosurgeon::hydrate::<_, AgentDoc>(document)
                .unwrap()
                .authority_head
                .unwrap()
        });
        assert_eq!(
            projected_head.head_log_seq, 5,
            "the durable DispatchStarted event must be projected before executor send"
        );
        assert_eq!(
            projected_head.store_generation, 3,
            "the DispatchStarted commit must advance the projected store generation"
        );
        let bridge = bridge.lock().await;
        assert_eq!(bridge.authority_delivery.store().state().pi_outbox.len(), 1);
        assert_eq!(
            bridge
                .authority_delivery
                .store()
                .state()
                .runtime_events
                .len(),
            5,
            "the gated partial commit contributes four events and unified execution adds DispatchStarted"
        );
        drop(bridge);
        loop_task.abort();
        worker_task.abort();
    }

    fn assert_agent_legacy_fields_eq(left: &AgentDoc, right: &AgentDoc) {
        assert_eq!(left.pending_app, right.pending_app);
        assert_eq!(left.extension_requests, right.extension_requests);
        assert_eq!(left.should_exit, right.should_exit);
        assert_eq!(left.user_response, right.user_response);
        assert_eq!(left.user_response_version, right.user_response_version);
        assert_eq!(left.error_message, right.error_message);
        assert_eq!(left.debug_command, right.debug_command);
        assert_eq!(left.debug_response, right.debug_response);
        assert_eq!(left.pi_response, right.pi_response);
        assert_eq!(left.streaming_text, right.streaming_text);
        assert_eq!(left.panic_backtrace, right.panic_backtrace);
    }
}
