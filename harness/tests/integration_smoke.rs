use std::fs;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::str::FromStr;

use autosurgeon::hydrate;
use futures::{SinkExt, StreamExt};
use samod::{ConnDirection, DocumentId, Repo};
use serde_json::{Value, json};
use shared::{AgentDoc, AppStatus, IngressDoc, JSON_WS_PORT, SAMOD_WS_PORT};
use tempfile::TempDir;
use tokio::net::TcpStream;
use tokio::time::{Duration, Instant, sleep, timeout};
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::{MaybeTlsStream, WebSocketStream};

const SMOKE_APP_ID: &str = "smoke-todo";
const TODO_SPLASH_BODY: &str = r#"RoundedView{
    width: Fill height: Fit
    flow: Down spacing: 10
    padding: 16
    draw_bg.color: #x1e1e2e
    draw_bg.border_radius: 10.0
    Label{text: "Todo" draw_text.color: #fff}
}"#;
const DEBUG_COMMAND: &str = "widget_snapshot";
const DEBUG_PARAMS: &str = r#"{"scope":"s3-smoke"}"#;
const FINAL_STREAMING_TEXT: &str = "hello (final)";
const MAX_WAIT: Duration = Duration::from_secs(20);
const POLL_INTERVAL: Duration = Duration::from_millis(50);

type JsonWebSocket = WebSocketStream<MaybeTlsStream<TcpStream>>;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn smoke_json_ws_launch_clear_debug_streaming() {
    let temp_home = TempDir::new().expect("create temp HOME");
    let harness_bin =
        std::env::var("CARGO_BIN_EXE_harness").expect("cargo test should provide harness binary");

    let child = Command::new(&harness_bin)
        .env("HOME", temp_home.path())
        .env("HARNESS_HEADLESS", "1")
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .expect("spawn harness process");
    let mut harness = HarnessChildGuard::new(child);

    run_json_ws_projection_flow()
        .await
        .expect("JSON WS projection flow should succeed");
    assert_sole_fixed_port_harness_smoke();
    harness
        .terminate_and_reap()
        .expect("terminate and reap harness on successful path");
}

async fn run_json_ws_projection_flow() -> Result<(), String> {
    let doc_id_str = wait_for_http_id("/doc_id", MAX_WAIT).await?;
    let ingress_doc_id_str = wait_for_http_id("/ingress_doc_id", MAX_WAIT).await?;
    if doc_id_str.trim() == ingress_doc_id_str.trim() {
        return Err("runtime and ingress document IDs must be distinct".to_string());
    }
    let doc_id = DocumentId::from_str(doc_id_str.trim())
        .map_err(|err| format!("parse doc id '{doc_id_str}': {err}"))?;
    let ingress_doc_id = DocumentId::from_str(ingress_doc_id_str.trim())
        .map_err(|err| format!("parse ingress doc id '{ingress_doc_id_str}': {err}"))?;

    let repo = Repo::build_tokio().load().await;
    let samod_url = format!("ws://127.0.0.1:{SAMOD_WS_PORT}/sync");
    let samod_socket = connect_websocket_with_retry(&samod_url, MAX_WAIT).await?;
    let _samod_connection = repo
        .connect_tungstenite(samod_socket, ConnDirection::Outgoing)
        .map_err(|err| format!("attach websocket to samod repo: {err:?}"))?;
    let doc_handle = wait_for_doc_handle(&repo, doc_id).await?;
    let ingress_doc_handle = wait_for_doc_handle(&repo, ingress_doc_id).await?;
    let runtime_doc = doc_handle
        .with_document(|doc| hydrate::<_, AgentDoc>(doc))
        .map_err(|err| format!("hydrate runtime document: {err}"))?;
    let ingress_doc = ingress_doc_handle
        .with_document(|doc| hydrate::<_, IngressDoc>(doc))
        .map_err(|err| format!("hydrate ingress document: {err}"))?;
    if runtime_doc != AgentDoc::default() {
        return Err(format!(
            "runtime document did not start as exact AgentDoc::default(): {runtime_doc:?}"
        ));
    }
    if ingress_doc != IngressDoc::default() {
        return Err(format!(
            "ingress document did not start as exact IngressDoc::default(): {ingress_doc:?}"
        ));
    }

    let json_url = format!("ws://127.0.0.1:{JSON_WS_PORT}/");
    let mut json_ws = connect_websocket_with_retry(&json_url, MAX_WAIT).await?;
    let welcome = wait_for_ws_json(&mut json_ws, "welcome", |message| {
        message == &json!({"type": "welcome"})
    })
    .await?;
    eprintln!("[test] JSON WS welcome: {welcome}");

    send_ws_json(
        &mut json_ws,
        json!({
            "type": "launch",
            "app_id": SMOKE_APP_ID,
            "splash_body": TODO_SPLASH_BODY,
        }),
    )
    .await?;
    let launched = wait_for_doc_state(&doc_handle, "exact launched app", |agent| {
        matches!(
            agent.pending_app.as_ref(),
            Some(app)
                if app.id == SMOKE_APP_ID
                    && app.splash_body == TODO_SPLASH_BODY
                    && app.status == AppStatus::Launched
        )
    })
    .await?;
    let launched_app = launched
        .pending_app
        .expect("predicate required pending app");
    eprintln!(
        "[test] CRDT launch: id={} status={:?} body_bytes={}",
        launched_app.id,
        launched_app.status,
        launched_app.splash_body.len()
    );
    let status = wait_for_ws_json(&mut json_ws, "matching Launched status", |message| {
        message
            == &json!({
                "type": "status",
                "app_id": SMOKE_APP_ID,
                "status": "Launched",
            })
    })
    .await?;
    eprintln!("[test] JSON WS status: {status}");

    send_ws_json(
        &mut json_ws,
        json!({
            "type": "debug",
            "app_id": SMOKE_APP_ID,
            "command": DEBUG_COMMAND,
            "params": DEBUG_PARAMS,
        }),
    )
    .await?;
    wait_for_doc_state(&doc_handle, "exact debug projection", |agent| {
        let debug_matches = agent
            .debug_command
            .as_ref()
            .is_some_and(|debug| debug.command == DEBUG_COMMAND && debug.params == DEBUG_PARAMS);
        let app_unchanged = agent.pending_app.as_ref().is_some_and(|app| {
            app.id == SMOKE_APP_ID
                && app.splash_body == TODO_SPLASH_BODY
                && app.status == AppStatus::Launched
        });
        debug_matches
            && app_unchanged
            && agent.extension_requests
            && !agent.should_exit
            && agent.pi_response.is_none()
            && agent.user_response.is_none()
            && agent.user_response_version == 0
            && agent.error_message.is_none()
            && agent.debug_response.is_none()
            && agent.streaming_text.is_none()
            && agent.panic_backtrace.is_none()
    })
    .await?;
    eprintln!("[test] CRDT debug projection: command={DEBUG_COMMAND} params={DEBUG_PARAMS}");

    send_ws_json(
        &mut json_ws,
        json!({
            "type": "send_streaming_delta",
            "app_id": SMOKE_APP_ID,
            "delta": "hel",
        }),
    )
    .await?;
    wait_for_doc_state(&doc_handle, "first streaming delta", |agent| {
        agent.streaming_text.as_deref() == Some("hel")
    })
    .await?;
    eprintln!("[test] CRDT streaming_text=hel");

    send_ws_json(
        &mut json_ws,
        json!({
            "type": "send_streaming_delta",
            "app_id": SMOKE_APP_ID,
            "delta": "lo",
        }),
    )
    .await?;
    let before_end = wait_for_doc_state(&doc_handle, "appended streaming delta", |agent| {
        agent.streaming_text.as_deref() == Some("hello")
    })
    .await?;
    eprintln!("[test] CRDT streaming_text=hello");
    let version_before_end = before_end.user_response_version;

    send_ws_json(
        &mut json_ws,
        json!({
            "type": "send_streaming_end",
            "app_id": SMOKE_APP_ID,
            "final_text": FINAL_STREAMING_TEXT,
        }),
    )
    .await?;
    let terminal = wait_for_doc_state(&doc_handle, "terminal streaming projection", |agent| {
        agent.pi_response.as_deref() == Some(FINAL_STREAMING_TEXT)
            && agent.user_response.as_deref() == Some(FINAL_STREAMING_TEXT)
            && agent.user_response_version == version_before_end + 1
            && agent.user_response_version > 0
            && agent.streaming_text.is_none()
    })
    .await?;
    eprintln!(
        "[test] CRDT streaming end: final={:?} version={} streaming_text=None",
        terminal.pi_response, terminal.user_response_version
    );

    send_ws_json(
        &mut json_ws,
        json!({
            "type": "clear",
            "app_id": SMOKE_APP_ID,
        }),
    )
    .await?;
    wait_for_doc_state(&doc_handle, "cleared pending app", |agent| {
        agent.pending_app.is_none()
    })
    .await?;
    eprintln!("[test] CRDT clear: pending_app=None");

    Ok(())
}

struct HarnessChildGuard {
    child: Option<Child>,
}

impl HarnessChildGuard {
    fn new(child: Child) -> Self {
        Self { child: Some(child) }
    }

    fn terminate_and_reap(&mut self) -> Result<(), String> {
        let child = self
            .child
            .as_mut()
            .ok_or_else(|| "harness child guard is already disarmed".to_string())?;
        let kill_result = child.kill();
        let wait_result = child.wait();

        match wait_result {
            Ok(_status) => {
                self.child = None;
                kill_result.map_err(|err| format!("kill harness child: {err}"))
            }
            Err(err) => Err(format!("wait for harness child: {err}")),
        }
    }
}

impl Drop for HarnessChildGuard {
    fn drop(&mut self) {
        if let Some(child) = self.child.as_mut() {
            let _ = child.kill();
            let _ = child.wait();
        }
        self.child = None;
    }
}

async fn wait_for_http_id(path: &str, max_wait: Duration) -> Result<String, String> {
    let client = reqwest::Client::new();
    let url = format!("http://127.0.0.1:{JSON_WS_PORT}{path}");
    let started = Instant::now();

    while started.elapsed() < max_wait {
        let remaining = max_wait.saturating_sub(started.elapsed());
        match timeout(remaining, client.get(&url).send()).await {
            Ok(Ok(response)) => match timeout(remaining, response.text()).await {
                Ok(Ok(body)) if !body.trim().is_empty() => return Ok(body),
                Ok(Ok(_)) => {}
                Ok(Err(err)) => return Err(format!("read {path} body: {err}")),
                Err(_) => return Err(format!("timed out reading {path} body")),
            },
            Ok(Err(_)) => {}
            Err(_) => break,
        }
        sleep(POLL_INTERVAL).await;
    }

    Err(format!("timed out waiting for {path}"))
}

async fn connect_websocket_with_retry(
    url: &str,
    max_wait: Duration,
) -> Result<JsonWebSocket, String> {
    let started = Instant::now();
    let mut last_error = None;

    while started.elapsed() < max_wait {
        let remaining = max_wait.saturating_sub(started.elapsed());
        match timeout(remaining, tokio_tungstenite::connect_async(url)).await {
            Ok(Ok((socket, _response))) => return Ok(socket),
            Ok(Err(err)) => last_error = Some(err.to_string()),
            Err(_) => break,
        }
        sleep(POLL_INTERVAL).await;
    }

    Err(format!(
        "timed out connecting websocket {url}: {}",
        last_error.unwrap_or_else(|| "no connection response".to_string())
    ))
}

async fn wait_for_doc_handle(repo: &Repo, doc_id: DocumentId) -> Result<samod::DocHandle, String> {
    let started = Instant::now();
    while started.elapsed() < MAX_WAIT {
        match repo.find(doc_id.clone()).await {
            Ok(Some(handle)) => return Ok(handle),
            Ok(None) => sleep(POLL_INTERVAL).await,
            Err(err) => return Err(format!("repo.find failed: {err:?}")),
        }
    }

    Err("timed out waiting for shared document handle".to_string())
}

async fn wait_for_doc_state<F>(
    doc_handle: &samod::DocHandle,
    description: &str,
    predicate: F,
) -> Result<AgentDoc, String>
where
    F: Fn(&AgentDoc) -> bool,
{
    let started = Instant::now();
    let mut last_state = AgentDoc::default();

    while started.elapsed() < MAX_WAIT {
        last_state = doc_handle
            .with_document(|doc| hydrate::<_, AgentDoc>(doc))
            .map_err(|err| format!("hydrate shared document: {err}"))?;
        if predicate(&last_state) {
            return Ok(last_state);
        }
        sleep(POLL_INTERVAL).await;
    }

    Err(format!(
        "timed out waiting for {description}; last state: {last_state:?}"
    ))
}

async fn send_ws_json(socket: &mut JsonWebSocket, message: Value) -> Result<(), String> {
    socket
        .send(Message::Text(message.to_string().into()))
        .await
        .map_err(|err| format!("send JSON websocket message: {err}"))
}

async fn wait_for_ws_json<F>(
    socket: &mut JsonWebSocket,
    description: &str,
    predicate: F,
) -> Result<Value, String>
where
    F: Fn(&Value) -> bool,
{
    let started = Instant::now();

    while started.elapsed() < MAX_WAIT {
        let remaining = MAX_WAIT.saturating_sub(started.elapsed());
        let frame = timeout(remaining, socket.next())
            .await
            .map_err(|_| format!("timed out waiting for JSON WS {description}"))?
            .ok_or_else(|| format!("JSON WS closed while waiting for {description}"))?
            .map_err(|err| format!("read JSON WS while waiting for {description}: {err}"))?;

        let text = match frame {
            Message::Text(text) => text,
            Message::Close(frame) => {
                return Err(format!(
                    "JSON WS closed while waiting for {description}: {frame:?}"
                ));
            }
            Message::Binary(_) | Message::Ping(_) | Message::Pong(_) | Message::Frame(_) => {
                continue;
            }
        };
        let value: Value = serde_json::from_str(&text)
            .map_err(|err| format!("parse JSON WS frame '{text}': {err}"))?;
        if predicate(&value) {
            return Ok(value);
        }
    }

    Err(format!("timed out waiting for JSON WS {description}"))
}

fn assert_sole_fixed_port_harness_smoke() {
    assert_eq!(JSON_WS_PORT, 2341, "JSON WS fixed port changed");
    assert_eq!(SAMOD_WS_PORT, 2342, "samod WS fixed port changed");

    let workspace_root = Path::new(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .expect("harness crate should have workspace parent");
    let mut rust_sources = Vec::new();
    collect_rust_sources(workspace_root, &mut rust_sources);

    let expected = workspace_root.join(file!());
    let mut fixed_port_sources = Vec::new();
    let mut total_spawn_instances = 0;
    let mut total_headless_envs = 0;

    for path in rust_sources {
        let source = fs::read_to_string(&path)
            .unwrap_or_else(|err| panic!("read Rust source {}: {err}", path.display()));
        let scan_source = if path == expected {
            source_without_audit_function(&source)
        } else {
            source
        };
        let (spawn_instances, headless_envs) = recognized_harness_process_counts(&scan_source);
        let json_marker = ["JSON", "_WS", "_PORT"].concat();
        let samod_marker = ["SAMOD", "_WS", "_PORT"].concat();
        let json_fixed_port =
            scan_source.contains(&json_marker) || scan_source.contains(&2341_u16.to_string());
        let samod_fixed_port =
            scan_source.contains(&samod_marker) || scan_source.contains(&2342_u16.to_string());

        if spawn_instances > 0 && headless_envs > 0 && json_fixed_port && samod_fixed_port {
            total_spawn_instances += spawn_instances;
            total_headless_envs += headless_envs;
            fixed_port_sources.push(path);
        }
    }

    assert_eq!(
        total_spawn_instances, 1,
        "workspace must contain exactly one fixed-port headless Harness process spawn"
    );
    assert_eq!(
        total_headless_envs, 1,
        "workspace must contain exactly one fixed-port Harness headless=1 environment"
    );
    assert_eq!(
        fixed_port_sources,
        vec![expected.clone()],
        "workspace must contain exactly this one fixed-port headless Harness smoke"
    );

    let this_source = fs::read_to_string(&expected).expect("read integration smoke source");
    assert_eq!(
        this_source
            .lines()
            .filter(|line| line.trim_start().starts_with("#[tokio::test"))
            .count(),
        1,
        "integration_smoke.rs must contain exactly one tokio test"
    );
}

fn source_without_audit_function(source: &str) -> String {
    let start_marker = ["fn assert_sole_fixed_port_", "harness_smoke()"].concat();
    let end_marker = ["fn collect_", "rust_sources("].concat();
    let start = source
        .find(&start_marker)
        .expect("find uniqueness audit function start");
    let relative_end = source[start..]
        .find(&end_marker)
        .expect("find uniqueness audit function end");
    let end = start + relative_end;
    format!("{}{}", &source[..start], &source[end..])
}

fn recognized_harness_process_counts(source: &str) -> (usize, usize) {
    let command_prefix = ["Command", "::", "new", "("].concat();
    let spawn_marker = [".", "spawn", "("].concat();
    let headless_assignment = ["\"HARNESS", "_HEADLESS\"", ",", "\"1\""].concat();
    let mut spawn_instances = 0;
    let mut headless_envs = 0;

    for (offset, _) in source.match_indices(&command_prefix) {
        let command_chain = &source[offset..];
        let statement_end = command_chain.find(';').unwrap_or(command_chain.len());
        let command_statement = &command_chain[..statement_end];
        let compact_statement: String = command_statement
            .chars()
            .filter(|ch| !ch.is_whitespace())
            .collect();
        let statement_headless_envs = compact_statement.matches(&headless_assignment).count();

        if command_statement.contains(&spawn_marker) && statement_headless_envs > 0 {
            spawn_instances += 1;
            headless_envs += statement_headless_envs;
        }
    }

    (spawn_instances, headless_envs)
}

fn collect_rust_sources(directory: &Path, output: &mut Vec<PathBuf>) {
    const SKIPPED_DIRECTORIES: &[&str] = &[
        ".git",
        "target",
        ".superpowers",
        "build",
        "dist",
        "out",
        "vendor",
        ".cache",
        "node_modules",
    ];

    let mut entries: Vec<_> = fs::read_dir(directory)
        .unwrap_or_else(|err| panic!("read workspace directory {}: {err}", directory.display()))
        .collect::<Result<_, _>>()
        .unwrap_or_else(|err| panic!("read entry under {}: {err}", directory.display()));
    entries.sort_by_key(|entry| entry.file_name());

    for entry in entries {
        let path = entry.path();
        if path.is_dir() {
            let name = entry.file_name();
            if !SKIPPED_DIRECTORIES
                .iter()
                .any(|skipped| name == std::ffi::OsStr::new(skipped))
            {
                collect_rust_sources(&path, output);
            }
        } else if path.extension().is_some_and(|extension| extension == "rs") {
            output.push(path);
        }
    }
}
