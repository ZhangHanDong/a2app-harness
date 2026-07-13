use std::env;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use axum::Router;
use axum::extract::ws::{Message, WebSocket, WebSocketUpgrade};
use axum::routing::get;
use futures::{SinkExt, StreamExt};
use samod::DocHandle;
use serde::{Deserialize, Serialize};
use shared::{AgentDoc, IngressDoc};

mod authority_store;
mod capability;
mod execution;
mod ingress;

// ── Ports ────────────────────────────────────────────────────────────────

/// JSON WebSocket — pi extension ↔ harness (simple JSON messages, no CRDT)
const JSON_WS_PORT: u16 = 2341;

/// samod WebSocket — harness ↔ makepad-host (CRDT sync between two Rust processes)
const SAMOD_WS_PORT: u16 = 2342;

// ── JSON WS message types (pi ↔ harness) ─────────────────────────────────

#[derive(Debug, Serialize, Deserialize)]
#[serde(tag = "type")]
enum PiToHarnessMsg {
    #[serde(rename = "launch")]
    Launch { app_id: String, splash_body: String },
    #[serde(rename = "clear")]
    Clear { app_id: String },
    #[serde(rename = "debug")]
    Debug {
        app_id: String,
        command: String,
        params: String,
    },
    #[serde(rename = "send_pi_response")]
    SendPiResponse { app_id: String, data: String },
    #[serde(rename = "send_streaming_delta")]
    SendStreamingDelta { app_id: String, delta: String },
    #[serde(rename = "send_streaming_end")]
    SendStreamingEnd { app_id: String, final_text: String },
    #[serde(rename = "get_doc")]
    GetDoc,
    #[serde(rename = "exit")]
    Exit,
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(tag = "type")]
enum HarnessToPiMsg {
    #[serde(rename = "welcome")]
    Welcome,
    #[serde(rename = "status")]
    Status { app_id: String, status: String },
    #[serde(rename = "user_response")]
    UserResponse { app_id: String, response: String },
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
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct HostChannelIdentity {
    host_channel_id: uuid::Uuid,
    producer_id: String,
    transport_principal_id: String,
}

impl HostChannelIdentity {
    fn from_uuid(host_channel_id: uuid::Uuid) -> Self {
        Self {
            producer_id: format!("makepad-host:{host_channel_id}"),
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
    producer_id: String,
    ws_url: String,
    ready_marker: String,
    transport_principal_id: String,
}

impl HostSpawnConfig {
    fn new(
        binary_path: impl Into<PathBuf>,
        runtime_doc_id: impl Into<String>,
        ingress_doc_id: impl Into<String>,
        ws_url: impl Into<String>,
        ready_marker: impl Into<String>,
        identity: &HostChannelIdentity,
    ) -> Result<Self, &'static str> {
        let runtime_doc_id = runtime_doc_id.into();
        let ingress_doc_id = ingress_doc_id.into();
        if runtime_doc_id == ingress_doc_id {
            return Err("runtime and ingress document IDs must be distinct");
        }

        Ok(Self {
            binary_path: binary_path.into(),
            runtime_doc_id,
            ingress_doc_id,
            producer_id: identity.producer_id.clone(),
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
            .env_remove("A2APP_AUTHORITY_DIR")
            .env_remove("A2APP_AUTHORITY_FAILPOINT");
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
                code: execution.and_then(|execution| execution.code.clone()),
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

async fn background_main(headless: bool) -> Result<(), Box<dyn std::error::Error>> {
    let authority_store = authority_store::AuthorityStore::open_from_env()?;

    // ── 1. Create samod repo and shared doc ──────────────────────────
    // IMPORTANT: samod uses InMemoryStorage by default (no disk persistence).
    // The `load()` call just initializes the runtime, it does NOT load from disk.
    // Every harness restart starts with a fresh, empty CRDT document.
    // See samod docs: Repo::build_tokio() returns RepoBuilder<InMemoryStorage, ...>
    let repo = samod::Repo::build_tokio().load().await;

    let (doc_handle, ingress_doc_handle) = create_runtime_and_ingress_documents(&repo).await;

    let doc_id = doc_handle.document_id().to_string();
    let ingress_doc_id = ingress_doc_handle.document_id().to_string();
    let host_identity = HostChannelIdentity::from_uuid(uuid::Uuid::new_v4());
    let mut authority_delivery = AuthorityDeliveryRuntime::new(authority_store);
    let mut ingress_runtime =
        ingress::IngressRuntime::new(host_identity.transport_principal_id.clone(), headless);
    project_authority_head(&doc_handle, authority_delivery.store())?;
    ingress_runtime.process_document(authority_delivery.store_mut(), &ingress_doc_handle)?;
    eprintln!("[harness] runtime doc ID: {doc_id}");
    eprintln!("[harness] ingress doc ID: {ingress_doc_id}");
    eprintln!(
        "[harness] host channel: {} principal: {}",
        host_identity.host_channel_id, host_identity.transport_principal_id
    );

    // ── 2. Set up samod WS server for makepad-host ─────────────────
    // In samod 0.6.1, accept_axum is called directly on the Repo.
    let repo_clone = repo.clone();
    tokio::spawn(async move {
        let ws_app = Router::new().route(
            "/sync",
            get(move |ws: WebSocketUpgrade| {
                let repo = repo_clone.clone();
                async move {
                    ws.on_upgrade(move |socket| async move {
                        if let Err(e) = repo.accept_axum(socket) {
                            eprintln!("[harness] accept makepad-host WS: {e:?}");
                        }
                    })
                }
            }),
        );
        let addr = SocketAddr::from(([127, 0, 0, 1], SAMOD_WS_PORT));
        match tokio::net::TcpListener::bind(addr).await {
            Ok(listener) => {
                eprintln!("[harness] samod WS listening on 127.0.0.1:{SAMOD_WS_PORT}");
                let _ = axum::serve(listener, ws_app).await;
            }
            Err(e) => eprintln!("[harness] samod WS bind: {e}"),
        }
    });

    // ── 3. Spawn makepad-host (unless headless) ──────────────────────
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
            format!("ws://127.0.0.1:{SAMOD_WS_PORT}/sync"),
            &ready_marker,
            &host_identity,
        )
        .expect("runtime and ingress document IDs must differ");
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

    // ── 4. Set up JSON WS server for pi extension ────────────────────
    // Wrap doc_handle in a shared state for the WS handler
    let pending_interaction = Arc::new(AtomicBool::new(false));
    let bridge_state = BridgeState {
        doc: doc_handle.clone(),
        ingress_doc: ingress_doc_handle.clone(),
        pi_tx: tokio::sync::broadcast::channel(16).0,
        pending_interaction: pending_interaction.clone(),
        ingress_runtime,
        authority_delivery,
        projection_retry_active: false,
    };
    let bridge = std::sync::Arc::new(tokio::sync::Mutex::new(bridge_state));

    tokio::spawn(run_ingress_change_loop(
        ingress_doc_handle.clone(),
        bridge.clone(),
    ));

    let bridge_for_ws = bridge.clone();
    let doc_id_for_http = doc_id.clone();
    let ingress_doc_id_for_http = ingress_doc_id.clone();
    tokio::spawn(async move {
        // Serve the JSON WS endpoint and both document-ID HTTP endpoints.
        let ws_routes = Router::new().route(
            "/",
            get(move |ws: WebSocketUpgrade| {
                let bridge = bridge_for_ws.clone();
                async move {
                    ws.on_upgrade(move |socket| async move {
                        handle_pi_ws(socket, bridge).await;
                    })
                }
            }),
        );
        let info_routes = Router::new()
            .route(
                "/doc_id",
                get({
                    let doc_id = doc_id_for_http.clone();
                    move || {
                        let body = doc_id.clone();
                        async move { body }
                    }
                }),
            )
            .route(
                "/ingress_doc_id",
                get({
                    let doc_id = ingress_doc_id_for_http.clone();
                    move || {
                        let body = doc_id.clone();
                        async move { body }
                    }
                }),
            );
        let json_app = Router::new().merge(ws_routes).merge(info_routes);
        let addr = SocketAddr::from(([127, 0, 0, 1], JSON_WS_PORT));
        // Kill stale processes on port
        kill_process_on_port(JSON_WS_PORT);
        match tokio::net::TcpListener::bind(addr).await {
            Ok(listener) => {
                eprintln!("[harness] JSON WS listening on 127.0.0.1:{JSON_WS_PORT}");
                let _ = axum::serve(listener, json_app).await;
            }
            Err(e) => eprintln!("[harness] JSON WS bind: {e}"),
        }
    });

    // ── 5. Bridge loop: doc changes → push to pi ────────────────────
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
            if let Some(ref response) = has_response {
                if let Some(ref id) = app_id {
                    let msg = HarnessToPiMsg::UserResponse {
                        app_id: id.clone(),
                        response: response.clone(),
                    };
                    let json = serde_json::to_string(&msg).unwrap_or_default();
                    let _ = bridge.lock().await.pi_tx.send(json);
                }
            }
            last_user_response_version = version;
        }

        // Push debug_response to pi if present
        if let Some(ref result) = debug_response {
            if let Some(ref id) = app_id {
                let msg = HarnessToPiMsg::DebugResponse {
                    app_id: id.clone(),
                    result: result.clone(),
                };
                let json = serde_json::to_string(&msg).unwrap_or_default();
                let _ = bridge.lock().await.pi_tx.send(json);
                // Clear the debug_response after forwarding
                doc_handle.with_document(|doc| {
                    use autosurgeon::{hydrate, reconcile};
                    let mut agent: AgentDoc = hydrate(doc).unwrap_or_default();
                    agent.debug_response = None;
                    let mut tx = doc.transaction();
                    let _ = reconcile(&mut tx, &agent);
                    tx.commit();
                });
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

#[derive(Debug)]
enum PrepareTypedDelivery {
    NoSender,
    Empty,
    AlreadyInFlight,
    ClosedSender,
    Enqueued(PendingTypedDelivery),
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
    removal_retry_generation: Option<u64>,
}

impl AuthorityDeliveryRuntime {
    fn new(store: authority_store::AuthorityStore) -> Self {
        Self {
            store,
            typed_sender: None,
            in_flight: None,
            next_connection_epoch: 0,
            removal_retry_generation: None,
        }
    }

    fn store(&self) -> &authority_store::AuthorityStore {
        &self.store
    }

    fn store_mut(&mut self) -> &mut authority_store::AuthorityStore {
        &mut self.store
    }

    fn register_sender(&mut self, sender: tokio::sync::mpsc::UnboundedSender<PiForwardItem>) {
        self.next_connection_epoch = self.next_connection_epoch.wrapping_add(1).max(1);
        self.typed_sender = Some(RegisteredTypedSender {
            connection_epoch: self.next_connection_epoch,
            sender,
        });
        self.removal_retry_generation = None;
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

    fn prepare_typed_delivery(&mut self) -> PrepareTypedDelivery {
        if self.in_flight.is_some() {
            return PrepareTypedDelivery::AlreadyInFlight;
        }
        let Some(entry) = self.store.state().pi_outbox.first().cloned() else {
            return PrepareTypedDelivery::Empty;
        };
        let Some(registered) = self.typed_sender.clone() else {
            return PrepareTypedDelivery::NoSender;
        };

        let attempt = TypedDeliveryAttempt {
            delivery_id: entry.delivery_id.clone(),
            event_id: entry.event_id.clone(),
            connection_epoch: registered.connection_epoch,
        };
        let (completion, completion_rx) = tokio::sync::oneshot::channel();
        self.in_flight = Some(attempt.clone());
        if registered
            .sender
            .send(PiForwardItem::TypedDelivery {
                body: entry.body,
                delivery_id: entry.delivery_id,
                event_id: entry.event_id,
                completion,
            })
            .is_err()
        {
            self.in_flight = None;
            if self
                .typed_sender
                .as_ref()
                .is_some_and(|current| current.connection_epoch == registered.connection_epoch)
            {
                self.typed_sender = None;
            }
            return PrepareTypedDelivery::ClosedSender;
        }

        PrepareTypedDelivery::Enqueued(PendingTypedDelivery {
            attempt,
            completion: completion_rx,
        })
    }

    fn has_typed_sender(&self) -> bool {
        self.typed_sender.is_some()
    }

    fn arm_one_removal_retry(&mut self) -> bool {
        let generation = self.store.state().generation;
        if self.removal_retry_generation == Some(generation) {
            false
        } else {
            self.removal_retry_generation = Some(generation);
            true
        }
    }

    fn finish_typed_delivery(
        &mut self,
        write: TypedDeliveryWriteResult,
    ) -> Result<FinishTypedDelivery, authority_store::AuthorityStoreError> {
        if self.in_flight.as_ref() != Some(&write.attempt) {
            return Ok(FinishTypedDelivery::IgnoredStaleAttempt);
        }
        self.in_flight = None;

        if let Err(error) = write.result {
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
        self.removal_retry_generation = None;
        Ok(FinishTypedDelivery::DurablyRemoved)
    }
}

struct BridgeState {
    doc: DocHandle,
    ingress_doc: DocHandle,
    /// Broadcast channel for pushing messages from the bridge loop
    /// to the connected pi WebSocket.
    pi_tx: tokio::sync::broadcast::Sender<String>,
    /// Set to true when pi sends an interactive debug command (click/type_text);
    /// bridge loop clears user_response tracking on next iteration so the
    /// resulting user_response is forwarded even if the value hasn't changed.
    pending_interaction: Arc<AtomicBool>,
    /// Process-lifetime typed-ingress reducer; durable outbound state lives in AuthorityStore.
    ingress_runtime: ingress::IngressRuntime,
    /// Harness-only durable state plus the process-local typed-delivery marker.
    authority_delivery: AuthorityDeliveryRuntime,
    projection_retry_active: bool,
}

fn project_authority_views(bridge: &mut BridgeState) -> bool {
    let head_result = project_authority_head(&bridge.doc, bridge.authority_delivery.store());
    let ack_result = bridge
        .ingress_runtime
        .project_authority_state(bridge.authority_delivery.store(), &bridge.ingress_doc);
    if let Err(error) = &head_result {
        eprintln!("[harness] rebuildable authority-head projection failed: {error}");
    }
    if let Err(error) = &ack_result {
        eprintln!("[harness] rebuildable durable-ack projection failed: {error}");
    }
    head_result.is_ok() && ack_result.is_ok()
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
    fn register_typed_sender(&mut self, sender: tokio::sync::mpsc::UnboundedSender<PiForwardItem>) {
        self.authority_delivery.register_sender(sender);
    }

    fn unregister_typed_sender(
        &mut self,
        sender: &tokio::sync::mpsc::UnboundedSender<PiForwardItem>,
    ) {
        self.authority_delivery.unregister_sender(sender);
    }
}

fn schedule_typed_outbound(bridge: Arc<tokio::sync::Mutex<BridgeState>>) {
    tokio::spawn(async move {
        let pending = {
            let mut bridge = bridge.lock().await;
            match bridge.authority_delivery.prepare_typed_delivery() {
                PrepareTypedDelivery::Enqueued(pending) => Some(pending),
                PrepareTypedDelivery::NoSender
                | PrepareTypedDelivery::Empty
                | PrepareTypedDelivery::AlreadyInFlight
                | PrepareTypedDelivery::ClosedSender => None,
            }
        };
        let Some(pending) = pending else {
            return;
        };

        // Never hold the Bridge mutex while awaiting the WebSocket writer.
        let write = pending.wait().await;
        let (schedule_next, projection_failed) = {
            let mut bridge = bridge.lock().await;
            match bridge.authority_delivery.finish_typed_delivery(write) {
                Ok(FinishTypedDelivery::DurablyRemoved) => {
                    let projection_failed = !project_authority_views(&mut bridge);
                    (true, projection_failed)
                }
                Ok(FinishTypedDelivery::RetainedAfterWriteFailure)
                | Ok(FinishTypedDelivery::IgnoredStaleAttempt) => {
                    (bridge.authority_delivery.has_typed_sender(), false)
                }
                Err(error) => {
                    eprintln!(
                        "[harness] durable Pi outbox removal failed; stable delivery remains for retry: {error}"
                    );
                    let retry = bridge.authority_delivery.has_typed_sender()
                        && bridge.authority_delivery.arm_one_removal_retry();
                    (retry, false)
                }
            }
        };
        if projection_failed {
            schedule_authority_projection_retry(bridge.clone());
        }
        if schedule_next {
            schedule_typed_outbound(bridge);
        }
    });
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
        {
            let mut bridge = bridge.lock().await;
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
            projection_failed = !project_authority_views(&mut bridge);
        }
        if projection_failed {
            schedule_authority_projection_retry(bridge.clone());
        }
        schedule_typed_outbound(bridge.clone());

        if ingress_changes.next().await.is_none() {
            break;
        }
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

    bridge.lock().await.register_typed_sender(fwd_tx.clone());
    schedule_typed_outbound(bridge.clone());

    // Subscribe to the broadcast channel for doc changes
    let mut pi_rx = bridge.lock().await.pi_tx.subscribe();

    // Spawn a task to forward broadcast messages → fwd_tx
    let fwd_tx2 = fwd_tx.clone();
    tokio::spawn(async move {
        while let Ok(msg) = pi_rx.recv().await {
            let _ = fwd_tx2.send(PiForwardItem::Legacy(msg));
        }
    });

    // Read messages from pi
    let doc_handle = bridge.lock().await.doc.clone();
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

        match parsed {
            PiToHarnessMsg::Launch {
                app_id,
                splash_body,
            } => {
                eprintln!(
                    "[harness] pi: launch app '{app_id}' ({} chars)",
                    splash_body.len()
                );

                // First write: set Pending status
                doc_handle.with_document(|doc| {
                    use autosurgeon::{hydrate, reconcile};
                    let mut agent: AgentDoc = hydrate(doc).unwrap_or_default();
                    // Clear stale state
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
                    let mut tx = doc.transaction();
                    let _ = reconcile(&mut tx, &agent);
                    tx.commit();
                });

                // Second write: immediately advance to Launched so the pi extension
                // receives "Launched" status (not "Pending") and starts its debounce
                // window during which errors from makepad-host can arrive.
                doc_handle.with_document(|doc| {
                    use autosurgeon::{hydrate, reconcile};
                    let mut agent: AgentDoc = hydrate(doc).unwrap_or_default();
                    if let Some(ref mut app) = agent.pending_app {
                        app.status = shared::AppStatus::Launched;
                    }
                    let mut tx = doc.transaction();
                    let _ = reconcile(&mut tx, &agent);
                    tx.commit();
                });
            }
            PiToHarnessMsg::Debug {
                app_id,
                command,
                params,
            } => {
                eprintln!("[harness] pi: debug '{command}' on app '{app_id}'");

                // For interactive commands, signal the bridge loop to clear
                // user_response tracking so the response is forwarded even if
                // its value hasn't changed (e.g. toggle stays "true").
                if command == "click" || command == "type_text" {
                    bridge
                        .lock()
                        .await
                        .pending_interaction
                        .store(true, Ordering::SeqCst);
                }

                doc_handle.with_document(|doc| {
                    use autosurgeon::{hydrate, reconcile};
                    let mut agent: AgentDoc = hydrate(doc).unwrap_or_default();
                    // Clear any stale debug response before setting new command
                    agent.debug_response = None;
                    agent.debug_command = Some(shared::DebugCommand {
                        command: command.clone(),
                        params: params.clone(),
                    });
                    let mut tx = doc.transaction();
                    let _ = reconcile(&mut tx, &agent);
                    tx.commit();
                });
            }
            PiToHarnessMsg::GetDoc => {
                eprintln!("[harness] pi: get_doc");

                doc_handle.with_document(|doc| {
                    use autosurgeon::hydrate;
                    let agent: AgentDoc = hydrate(doc).unwrap_or_default();
                    let app_id = agent.pending_app.as_ref().map(|a| a.id.clone());
                    let status = agent.pending_app.as_ref().map(|a| match &a.status {
                        shared::AppStatus::Pending => "Pending".to_string(),
                        shared::AppStatus::Launched => "Launched".to_string(),
                    });
                    let msg = HarnessToPiMsg::DocState {
                        app_id,
                        user_response: agent.user_response,
                        error_message: agent.error_message,
                        status,
                        pi_response: agent.pi_response,
                        panic_backtrace: agent.panic_backtrace,
                    };
                    let json = serde_json::to_string(&msg).unwrap_or_default();
                    let _ = fwd_tx.send(PiForwardItem::Legacy(json));
                });
            }
            PiToHarnessMsg::SendStreamingDelta { app_id: _, delta } => {
                doc_handle.with_document(|doc| {
                    use autosurgeon::{hydrate, reconcile};
                    let mut agent: AgentDoc = hydrate(doc).unwrap_or_default();
                    // The extension sends individual deltas (just new chars),
                    // so we APPEND each to the running streaming_text.
                    let existing = agent.streaming_text.unwrap_or_default();
                    agent.streaming_text = Some(existing + &delta);
                    agent.extension_requests = true;
                    let mut tx = doc.transaction();
                    let _ = reconcile(&mut tx, &agent);
                    tx.commit();
                });
            }

            PiToHarnessMsg::SendStreamingEnd { app_id, final_text } => {
                eprintln!(
                    "[harness] pi: streaming end to app '{app_id}': {} chars",
                    final_text.len()
                );

                doc_handle.with_document(|doc| {
                    use autosurgeon::{hydrate, reconcile};
                    let mut agent: AgentDoc = hydrate(doc).unwrap_or_default();
                    // Move final text to pi_response and clear streaming
                    agent.pi_response = Some(final_text.clone());
                    // Also set user_response so wait_for_response fires
                    // (bridge loop checks user_response_version changes)
                    agent.user_response = Some(final_text.clone());
                    agent.user_response_version += 1;
                    agent.streaming_text = None;
                    agent.extension_requests = true;
                    let mut tx = doc.transaction();
                    let _ = reconcile(&mut tx, &agent);
                    tx.commit();
                });
            }

            PiToHarnessMsg::SendPiResponse { app_id, data } => {
                eprintln!(
                    "[harness] pi: send_pi_response to app '{app_id}': {} chars",
                    data.len()
                );

                doc_handle.with_document(|doc| {
                    use autosurgeon::{hydrate, reconcile};
                    let mut agent: AgentDoc = hydrate(doc).unwrap_or_default();
                    agent.pi_response = Some(data.clone());
                    // Clear streaming state if a pi_response arrives (it supersedes streaming)
                    agent.streaming_text = None;
                    agent.extension_requests = true;
                    let mut tx = doc.transaction();
                    let _ = reconcile(&mut tx, &agent);
                    tx.commit();
                });
            }
            PiToHarnessMsg::Clear { app_id } => {
                eprintln!("[harness] pi: clear app '{app_id}'");

                doc_handle.with_document(|doc| {
                    use autosurgeon::{hydrate, reconcile};
                    let mut agent: AgentDoc = hydrate(doc).unwrap_or_default();
                    agent.pending_app = None;
                    agent.extension_requests = true;
                    let mut tx = doc.transaction();
                    let _ = reconcile(&mut tx, &agent);
                    tx.commit();
                });
            }
            PiToHarnessMsg::Exit => {
                eprintln!("[harness] pi: exit");

                doc_handle.with_document(|doc| {
                    use autosurgeon::{hydrate, reconcile};
                    let mut agent: AgentDoc = hydrate(doc).unwrap_or_default();
                    agent.should_exit = true;
                    let mut tx = doc.transaction();
                    let _ = reconcile(&mut tx, &agent);
                    tx.commit();
                });

                break;
            }
        }
    }

    eprintln!("[harness] pi disconnected");
    bridge.lock().await.unregister_typed_sender(&fwd_tx);
    fwd_handle.abort();
}

// ── Helpers ──────────────────────────────────────────────────────────────

fn kill_process_on_port(port: u16) {
    use std::process::Command;
    let output = Command::new("lsof")
        .args(["-ti", &format!(":{port}")])
        .output();
    if let Ok(output) = output {
        if !output.stdout.is_empty() {
            let pids = String::from_utf8_lossy(&output.stdout);
            for pid in pids.lines() {
                let pid = pid.trim();
                if !pid.is_empty() {
                    eprintln!("[harness] Killing stale process {pid} on port {port}");
                    let _ = Command::new("kill").args(["-9", pid]).status();
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::path::Path;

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

    #[test]
    fn test_makepad_host_spawn_contract() {
        let source = include_str!("main.rs");
        let background = source
            .split_once("async fn background_main")
            .expect("background_main must exist")
            .1;
        assert!(
            background.find("AuthorityStore::open_from_env()").unwrap()
                < background.find("Repo::build_tokio()").unwrap(),
            "AuthorityStore recovery must precede every CRDT/network startup operation"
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
            identity.transport_principal_id,
            "transport:makepad-host:123e4567-e89b-42d3-a456-426614174000"
        );

        let config = HostSpawnConfig::new(
            "/workspace/target/debug/makepad-host",
            "runtime-doc-fixed",
            "ingress-doc-fixed",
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
        assert!(
            HostSpawnConfig::new(
                "/workspace/target/debug/makepad-host",
                "same-doc",
                "same-doc",
                "ws://127.0.0.1:2342/sync",
                "/tmp/makepad-host-ready-fixed.marker",
                &identity,
            )
            .is_err(),
            "runtime and ingress document IDs must remain distinct"
        );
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
        let bridge = Arc::new(tokio::sync::Mutex::new(BridgeState {
            doc: runtime_doc,
            ingress_doc: ingress_doc.clone(),
            pi_tx: tokio::sync::broadcast::channel(16).0,
            pending_interaction: Arc::new(AtomicBool::new(false)),
            ingress_runtime,
            authority_delivery: {
                let mut delivery = AuthorityDeliveryRuntime::new(authority_store);
                delivery.register_sender(typed_tx);
                delivery
            },
            projection_retry_active: false,
        }));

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
        delivery.register_sender(closed_tx);
        assert!(matches!(
            delivery.prepare_typed_delivery(),
            PrepareTypedDelivery::ClosedSender
        ));
        assert_eq!(delivery.store().state().pi_outbox.len(), 18);
        assert_eq!(delivery.in_flight_delivery_id(), None);

        let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
        delivery.register_sender(tx);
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
        delivery.register_sender(completion_closed_tx);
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
        delivery.register_sender(old_tx);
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
        delivery.register_sender(new_tx);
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
        assert_eq!(delivery.in_flight_delivery_id(), None);
        assert_eq!(delivery.store().state().pi_outbox.len(), 18);
        assert_eq!(
            delivery.store().state().pi_outbox[0].delivery_id,
            first_delivery_id
        );

        let pending = match delivery.prepare_typed_delivery() {
            PrepareTypedDelivery::Enqueued(pending) => pending,
            other => panic!("expected retry after durable removal failure, got {other:?}"),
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
        completion.send(Ok(())).unwrap();
        let write_result = pending.wait().await;
        assert_eq!(
            delivery.store().state().pi_outbox[0].delivery_id,
            first_delivery_id,
            "local WebSocket write success is not removal until the fenced WAL commit"
        );
        assert_eq!(
            delivery.finish_typed_delivery(write_result).unwrap(),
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
        before_restart.register_sender(tx);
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
        after_restart.register_sender(tx);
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
        projection_delivery.register_sender(projection_tx);
        let mut projection_runtime = ingress::IngressRuntime::new(projection_principal_id, false);
        projection_runtime.test_fail_next_projections(1);
        let projection_bridge = Arc::new(tokio::sync::Mutex::new(BridgeState {
            doc: runtime_doc.clone(),
            ingress_doc: ingress_doc.clone(),
            pi_tx: tokio::sync::broadcast::channel(16).0,
            pending_interaction: Arc::new(AtomicBool::new(false)),
            ingress_runtime: projection_runtime,
            authority_delivery: projection_delivery,
            projection_retry_active: false,
        }));
        schedule_typed_outbound(projection_bridge.clone());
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
            assert_eq!(bridge.authority_delivery.store().state().generation, 3);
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
                && head.store_generation == 3
                && head.head_log_seq == 4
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
                .commit_gated_command(&store.fence(), command, plan)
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
                    code: execution.and_then(|execution| execution.code.clone()),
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
        authority_delivery.register_sender(typed_tx);
        let bridge = Arc::new(tokio::sync::Mutex::new(BridgeState {
            doc: runtime_doc.clone(),
            ingress_doc: ingress_doc.clone(),
            pi_tx: tokio::sync::broadcast::channel(16).0,
            pending_interaction: Arc::new(AtomicBool::new(false)),
            ingress_runtime,
            authority_delivery,
            projection_retry_active: false,
        }));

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
        assert_eq!(projected_head.head_log_seq, 4);
        assert_eq!(projected_head.store_generation, 2);
        let bridge = bridge.lock().await;
        assert_eq!(bridge.authority_delivery.store().state().pi_outbox.len(), 1);
        assert_eq!(
            bridge
                .authority_delivery
                .store()
                .state()
                .runtime_events
                .len(),
            4
        );
        drop(bridge);
        loop_task.abort();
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
