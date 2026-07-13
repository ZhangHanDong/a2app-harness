use std::collections::BTreeMap;
use std::fs;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::str::FromStr;

use automerge::{ObjType, ROOT, ReadDoc, Value as AutomergeValue};
use autosurgeon::hydrate;
use futures::{SinkExt, StreamExt};
use samod::{ConnDirection, DocumentId, Repo};
use serde_json::{Value, json};
use shared::cfp_lite::{ExecutionIntent, RUNTIME_REDUCER_VERSION, RuntimeProjection};
use shared::{
    AgentDoc, AppStatus, IngressAck, IngressDoc, JSON_WS_PORT, NotifyInboxItem, ReviewAck,
    ReviewDoc, ReviewResponseInboxItem, ReviewView, SAMOD_WS_PORT, WireClaimedActor,
};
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
const TYPED_PRODUCER_ID: &str = "makepad-host:smoke";
const TYPED_INGRESS_ID: &str = "makepad-host:smoke:1";
const TYPED_CREATED_AT: &str = "1783872000123";
const AUTHORITY_FAILPOINT: &str = "after_ingress_commit";
const REPLAY_LAUNCH_COMMAND_ID: &str = "pi:smoke:replay-launch";
const REPLAY_CLEAR_COMMAND_ID: &str = "pi:smoke:replay-clear";
const AMBIGUOUS_LAUNCH_COMMAND_ID: &str = "pi:smoke:ambiguous-launch";
const AMBIGUOUS_PRODUCER_ID: &str = "makepad-host:smoke-ambiguous";
const AMBIGUOUS_INGRESS_ID: &str = "makepad-host:smoke-ambiguous:1";
const REVIEW_INGRESS_PRODUCER_ID: &str = "makepad-host:review-smoke";
const REVIEW_INGRESS_ID: &str = "makepad-host:review-smoke:1";
const REVIEW_RESPONSE_PRODUCER_ID: &str = "makepad-host-review:review-smoke-restart";
const REVIEW_APPROVE_RESPONSE_ID: &str = "makepad-host-review:review-smoke-restart:1";
const REVIEW_REJECT_RESPONSE_ID: &str = "makepad-host-review:review-smoke-restart:2";
const REVIEW_RESTART_LAUNCH_COMMAND_ID: &str = "pi:review-smoke:restart-launch";
const WAL_MAGIC: &[u8; 8] = b"A2AWAL01";
const WAL_COMMIT_MARKER: &[u8; 8] = b"A2COMMIT";
const MAX_WAIT: Duration = Duration::from_secs(20);
const POLL_INTERVAL: Duration = Duration::from_millis(50);

type JsonWebSocket = WebSocketStream<MaybeTlsStream<TcpStream>>;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn smoke_json_ws_launch_clear_debug_streaming() {
    let temp_home = TempDir::new().expect("create temp HOME");
    let harness_bin =
        std::env::var("CARGO_BIN_EXE_harness").expect("cargo test should provide harness binary");

    run_crash_recovery_projection_flow(&harness_bin, temp_home.path())
        .await
        .expect("crash/restart JSON WS projection flow should succeed");
    run_persistent_review_recovery_flow(&harness_bin, temp_home.path())
        .await
        .expect("persistent review recovery flow should succeed");
    assert_sole_fixed_port_harness_smoke();
}

async fn run_crash_recovery_projection_flow(
    harness_bin: &str,
    temp_home: &Path,
) -> Result<(), String> {
    let authority_directory = temp_home.join("authority");
    let typed_item = fixed_typed_ingress_item();

    let mut first = spawn_harness(
        harness_bin,
        temp_home,
        &authority_directory,
        HarnessSpawnConfig {
            authority_failpoint: Some(AUTHORITY_FAILPOINT),
            ..HarnessSpawnConfig::default()
        },
    )?;
    let first_doc_id = parse_http_document_id("/doc_id").await?;
    let first_ingress_doc_id = parse_http_document_id("/ingress_doc_id").await?;
    if first_doc_id == first_ingress_doc_id {
        return Err("first runtime and ingress document IDs must be distinct".to_owned());
    }

    let first_repo = Repo::build_tokio().load().await;
    let samod_url = format!("ws://127.0.0.1:{SAMOD_WS_PORT}/sync");
    let first_samod_socket = connect_websocket_with_retry(&samod_url, MAX_WAIT).await?;
    let first_samod_connection = first_repo
        .connect_tungstenite(first_samod_socket, ConnDirection::Outgoing)
        .map_err(|error| format!("attach first websocket to samod repo: {error:?}"))?;
    let first_runtime = wait_for_doc_handle(&first_repo, first_doc_id).await?;
    let first_ingress = wait_for_doc_handle(&first_repo, first_ingress_doc_id).await?;
    let first_runtime_state = first_runtime
        .with_document(|doc| hydrate::<_, AgentDoc>(doc))
        .map_err(|error| format!("hydrate first runtime document: {error}"))?;
    assert_genesis_runtime_doc(&first_runtime_state)?;
    let first_ingress_state = first_ingress
        .with_document(|doc| hydrate::<_, IngressDoc>(doc))
        .map_err(|error| format!("hydrate first ingress document: {error}"))?;
    if first_ingress_state != IngressDoc::default() {
        return Err(format!(
            "first ingress document did not start empty: {first_ingress_state:?}"
        ));
    }

    let json_url = format!("ws://127.0.0.1:{JSON_WS_PORT}/");
    let mut first_json_ws = connect_websocket_with_retry(&json_url, MAX_WAIT).await?;
    wait_for_ws_json(&mut first_json_ws, "first welcome", |message| {
        message == &json!({"type": "welcome"})
    })
    .await?;
    send_ws_json(
        &mut first_json_ws,
        json!({
            "type": "launch",
            "app_id": SMOKE_APP_ID,
            "splash_body": TODO_SPLASH_BODY,
            "command_id": "pi:smoke:s4c-launch",
        }),
    )
    .await?;
    wait_for_doc_state(&first_runtime, "pre-ingress launched app", |agent| {
        matches!(
            agent.pending_app.as_ref(),
            Some(app)
                if app.id == SMOKE_APP_ID
                    && app.splash_body == TODO_SPLASH_BODY
                    && app.status == AppStatus::Launched
        )
    })
    .await?;
    wait_for_ws_json(&mut first_json_ws, "pre-ingress launch status", |message| {
        message
            == &json!({
                "type": "status",
                "app_id": SMOKE_APP_ID,
                "status": "Launched",
            })
    })
    .await?;
    let runtime_before_ingress = first_runtime
        .with_document(|doc| hydrate::<_, AgentDoc>(doc))
        .map_err(|error| format!("hydrate runtime before ingress crash: {error}"))?;

    append_ingress_item(&first_ingress, &typed_item)?;
    let first_exit = first.wait_for_sigabrt_and_reap(MAX_WAIT).await?;
    eprintln!("[test] Harness A exited at durable ingress failpoint: {first_exit}");

    let old_ingress = first_ingress
        .with_document(|doc| hydrate::<_, IngressDoc>(doc))
        .map_err(|error| format!("hydrate old ingress replica after abort: {error}"))?;
    if old_ingress.notify_items != vec![typed_item.clone()] || !old_ingress.acks.is_empty() {
        return Err(format!(
            "old replica crossed the failpoint seam; expected item with no ack: {old_ingress:?}"
        ));
    }
    let old_runtime = first_runtime
        .with_document(|doc| hydrate::<_, AgentDoc>(doc))
        .map_err(|error| format!("hydrate old runtime replica after abort: {error}"))?;
    if old_runtime != runtime_before_ingress {
        return Err(format!(
            "old runtime replica crossed the durable ingress failpoint seam: before={runtime_before_ingress:?} after={old_runtime:?}"
        ));
    }
    eprintln!("[test] old replica remained no-ack at its pre-ingress authority head");

    drop(first_ingress);
    drop(first_runtime);
    drop(first_samod_connection);
    drop(first_repo);
    drop(first_json_ws);

    let mut second = spawn_harness(
        harness_bin,
        temp_home,
        &authority_directory,
        HarnessSpawnConfig::default(),
    )?;
    run_json_ws_projection_flow(&typed_item).await?;
    second.terminate_and_reap()?;

    let replay_execution_id =
        run_replay_safe_clear_crash_cycle(harness_bin, temp_home, &authority_directory).await?;
    let (ambiguous_execution_id, ambiguous_source_event_id) =
        run_ambiguous_agent_crash_cycle(harness_bin, temp_home, &authority_directory).await?;

    assert_authority_wal_recovery_facts(
        &authority_directory,
        TYPED_INGRESS_ID,
        &replay_execution_id,
        &ambiguous_execution_id,
        &ambiguous_source_event_id,
    )?;
    Ok(())
}

async fn run_persistent_review_recovery_flow(
    harness_bin: &str,
    temp_home: &Path,
) -> Result<(), String> {
    let authority_directory = temp_home.join("review-authority");
    let review_ingress = fixed_review_ingress_item();
    let samod_url = format!("ws://127.0.0.1:{SAMOD_WS_PORT}/sync");
    let json_url = format!("ws://127.0.0.1:{JSON_WS_PORT}/");

    let mut first = spawn_harness(
        harness_bin,
        temp_home,
        &authority_directory,
        HarnessSpawnConfig {
            profile: Some("enforce"),
            ..HarnessSpawnConfig::default()
        },
    )?;
    let first_runtime_id = parse_http_document_id("/doc_id").await?;
    let first_ingress_id = parse_http_document_id("/ingress_doc_id").await?;
    let first_review_id = parse_http_document_id("/review_doc_id").await?;
    if [
        first_runtime_id.to_string(),
        first_ingress_id.to_string(),
        first_review_id.to_string(),
    ]
    .into_iter()
    .collect::<std::collections::BTreeSet<_>>()
    .len()
        != 3
    {
        return Err("enforce Harness must publish three distinct documents".to_owned());
    }

    let first_repo = Repo::build_tokio().load().await;
    let first_socket = connect_websocket_with_retry(&samod_url, MAX_WAIT).await?;
    let first_connection = first_repo
        .connect_tungstenite(first_socket, ConnDirection::Outgoing)
        .map_err(|error| format!("attach first review replica: {error:?}"))?;
    let first_runtime = wait_for_doc_handle(&first_repo, first_runtime_id.clone()).await?;
    let first_ingress = wait_for_doc_handle(&first_repo, first_ingress_id).await?;
    let first_review = wait_for_doc_handle(&first_repo, first_review_id.clone()).await?;
    let first_review_state = first_review
        .with_document(|document| hydrate::<_, ReviewDoc>(document))
        .map_err(|error| format!("hydrate first review document: {error}"))?;
    if first_review_state != ReviewDoc::default() {
        return Err(format!(
            "first review document did not start empty: {first_review_state:?}"
        ));
    }
    let mut first_json = connect_websocket_with_retry(&json_url, MAX_WAIT).await?;
    wait_for_ws_json(&mut first_json, "first enforce welcome", |message| {
        message == &json!({"type":"welcome"})
    })
    .await?;

    append_ingress_item(&first_ingress, &review_ingress)?;
    wait_for_ingress_doc_state(&first_ingress, "review ingress ack", |document| {
        document
            .acks
            .iter()
            .any(|ack| ack.producer_id == REVIEW_INGRESS_PRODUCER_ID && ack.through_sequence == 1)
    })
    .await?;
    let pending_state = wait_for_doc_state(&first_runtime, "pending review projection", |agent| {
        agent.review_views.iter().any(|view| {
            view.app_id == SMOKE_APP_ID && view.action == "agent.ask" && view.status == "pending"
        })
    })
    .await?;
    let pending = pending_state
        .review_views
        .iter()
        .find(|view| {
            view.app_id == SMOKE_APP_ID && view.action == "agent.ask" && view.status == "pending"
        })
        .cloned()
        .ok_or_else(|| "pending review disappeared from matched projection".to_owned())?;
    if pending_state
        .gate_execution_views
        .iter()
        .any(|view| view.source_event_id == pending.source_event_id && view.execution_id.is_some())
    {
        return Err("pending review became executable before approval".to_owned());
    }

    // Simulate a Makepad Host replica restart while Harness remains alive.
    drop(first_review);
    drop(first_ingress);
    drop(first_runtime);
    drop(first_connection);
    drop(first_repo);
    let host_restart_repo = Repo::build_tokio().load().await;
    let host_restart_socket = connect_websocket_with_retry(&samod_url, MAX_WAIT).await?;
    let host_restart_connection = host_restart_repo
        .connect_tungstenite(host_restart_socket, ConnDirection::Outgoing)
        .map_err(|error| format!("attach restarted Host replica: {error:?}"))?;
    let host_restart_runtime =
        wait_for_doc_handle(&host_restart_repo, first_runtime_id.clone()).await?;
    let host_restart_review =
        wait_for_doc_handle(&host_restart_repo, first_review_id.clone()).await?;
    let host_recovered = wait_for_doc_state(
        &host_restart_runtime,
        "Host replica recovered pending review",
        |agent| {
            agent
                .review_views
                .iter()
                .any(|view| same_review_binding(view, &pending) && view.status == "pending")
        },
    )
    .await?;
    if host_recovered
        .review_views
        .iter()
        .filter(|view| same_review_binding(view, &pending))
        .count()
        != 1
    {
        return Err("Host replica did not recover exactly one pending review".to_owned());
    }
    let host_review_state = host_restart_review
        .with_document(|document| hydrate::<_, ReviewDoc>(document))
        .map_err(|error| format!("hydrate restarted Host review document: {error}"))?;
    if host_review_state != ReviewDoc::default() {
        return Err(format!(
            "Host replica restart changed ReviewDoc state: {host_review_state:?}"
        ));
    }

    first.terminate_and_reap()?;
    drop(first_json);
    drop(host_restart_review);
    drop(host_restart_runtime);
    drop(host_restart_connection);
    drop(host_restart_repo);

    let mut restarted = spawn_harness(
        harness_bin,
        temp_home,
        &authority_directory,
        HarnessSpawnConfig {
            profile: Some("enforce"),
            ..HarnessSpawnConfig::default()
        },
    )?;
    let restarted_runtime_id = parse_http_document_id("/doc_id").await?;
    let restarted_ingress_id = parse_http_document_id("/ingress_doc_id").await?;
    let restarted_review_id = parse_http_document_id("/review_doc_id").await?;
    if [
        restarted_runtime_id.to_string(),
        restarted_ingress_id.to_string(),
        restarted_review_id.to_string(),
    ]
    .into_iter()
    .collect::<std::collections::BTreeSet<_>>()
    .len()
        != 3
    {
        return Err("restarted Harness must publish three distinct documents".to_owned());
    }
    let restarted_repo = Repo::build_tokio().load().await;
    let restarted_socket = connect_websocket_with_retry(&samod_url, MAX_WAIT).await?;
    let restarted_connection = restarted_repo
        .connect_tungstenite(restarted_socket, ConnDirection::Outgoing)
        .map_err(|error| format!("attach Harness restart review replica: {error:?}"))?;
    let restarted_runtime =
        wait_for_doc_handle(&restarted_repo, restarted_runtime_id.clone()).await?;
    let restarted_review = wait_for_doc_handle(&restarted_repo, restarted_review_id).await?;
    let recovered = wait_for_doc_state(
        &restarted_runtime,
        "Harness restart recovered pending review",
        |agent| {
            agent
                .review_views
                .iter()
                .any(|view| same_review_binding(view, &pending) && view.status == "pending")
        },
    )
    .await?;
    let recovered_pending = recovered
        .review_views
        .iter()
        .find(|view| same_review_binding(view, &pending))
        .cloned()
        .ok_or_else(|| "Harness restart lost pending review binding".to_owned())?;
    if recovered_pending.expires_at_ms != pending.expires_at_ms {
        return Err(format!(
            "Harness restart changed review expiry: before={} after={}",
            pending.expires_at_ms, recovered_pending.expires_at_ms
        ));
    }
    let fresh_review = restarted_review
        .with_document(|document| hydrate::<_, ReviewDoc>(document))
        .map_err(|error| format!("hydrate fresh restarted ReviewDoc: {error}"))?;
    if fresh_review != ReviewDoc::default() {
        return Err(format!(
            "Harness restart ReviewDoc must be a fresh transport: {fresh_review:?}"
        ));
    }

    let mut restarted_json = connect_websocket_with_retry(&json_url, MAX_WAIT).await?;
    wait_for_ws_json(
        &mut restarted_json,
        "restarted enforce welcome",
        |message| message == &json!({"type":"welcome"}),
    )
    .await?;
    send_ws_json(
        &mut restarted_json,
        json!({
            "type":"launch",
            "app_id":SMOKE_APP_ID,
            "splash_body":TODO_SPLASH_BODY,
            "command_id":REVIEW_RESTART_LAUNCH_COMMAND_ID,
        }),
    )
    .await?;
    wait_for_doc_state(&restarted_runtime, "restarted review app scope", |agent| {
        agent.pending_app.as_ref().is_some_and(|app| {
            app.id == SMOKE_APP_ID
                && app.splash_body == TODO_SPLASH_BODY
                && app.status == AppStatus::Launched
        })
    })
    .await?;
    wait_for_ws_json(
        &mut restarted_json,
        "restarted review launch status",
        |message| {
            message
                == &json!({
                    "type":"status",
                    "app_id":SMOKE_APP_ID,
                    "status":"Launched",
                })
        },
    )
    .await?;
    wait_for_doc_state(
        &restarted_runtime,
        "restarted review launch terminal",
        |agent| {
            agent.gate_execution_views.iter().any(|view| {
                view.source_event_id == REVIEW_RESTART_LAUNCH_COMMAND_ID
                    && view.action == "app.launch"
                    && view.state == "result_observed"
            })
        },
    )
    .await?;

    let approve = review_response(1, "review.approve", &recovered_pending);
    append_review_response(&restarted_review, &approve)?;
    wait_for_review_doc_state(&restarted_review, "approve response ack", |document| {
        document
            .acks
            .iter()
            .any(|ack| ack.producer_id == REVIEW_RESPONSE_PRODUCER_ID && ack.through_sequence == 1)
    })
    .await?;

    let interaction = wait_for_ws_json(
        &mut restarted_json,
        "approved review execution delivery",
        |message| {
            (message.get("type").and_then(Value::as_str) == Some("interaction.proposed")
                && message.get("action").and_then(Value::as_str) == Some("agent.ask"))
                || (message.get("type").and_then(Value::as_str) == Some("user_response")
                    && message.get("app_id").and_then(Value::as_str) == Some(SMOKE_APP_ID)
                    && message.get("response").and_then(Value::as_str)
                        == Some("ai:ask:persistent review recovery")
                    && message.get("source_event_id").and_then(Value::as_str)
                        == Some(pending.source_event_id.as_str()))
        },
    )
    .await?;
    let completion_source = interaction
        .get("event_id")
        .or_else(|| interaction.get("source_event_id"))
        .and_then(Value::as_str)
        .ok_or_else(|| "approved interaction frame has no completion source".to_owned())?
        .to_owned();
    let dispatched = wait_for_doc_state(
        &restarted_runtime,
        "approved review DispatchStarted",
        |agent| {
            agent.gate_execution_views.iter().any(|view| {
                view.source_event_id == pending.source_event_id
                    && view.action == "agent.ask"
                    && view.state == "dispatch_started"
                    && view.execution_id.is_some()
            })
        },
    )
    .await?;
    let execution_id = dispatched
        .gate_execution_views
        .iter()
        .find(|view| view.source_event_id == pending.source_event_id)
        .and_then(|view| view.execution_id.clone())
        .ok_or_else(|| "approved review projection has no execution ID".to_owned())?;
    send_ws_json(
        &mut restarted_json,
        json!({
            "type":"send_streaming_end",
            "app_id":SMOKE_APP_ID,
            "final_text":"review-approved answer",
            "source_event_id":completion_source,
            "code":null,
        }),
    )
    .await?;
    wait_for_doc_state(
        &restarted_runtime,
        "approved review ResultObserved",
        |agent| {
            agent.gate_execution_views.iter().any(|view| {
                view.execution_id.as_deref() == Some(execution_id.as_str())
                    && view.state == "result_observed"
            }) && agent
                .review_views
                .iter()
                .any(|view| view.review_id == pending.review_id && view.status == "approved")
        },
    )
    .await?;

    let conflict = review_response(2, "review.reject", &recovered_pending);
    append_review_responses_and_clear_ack(&restarted_review, &[approve.clone(), conflict.clone()])?;
    wait_for_review_doc_state(
        &restarted_review,
        "duplicate/conflict response ack",
        |document| {
            document.acks.iter().any(|ack| {
                ack.producer_id == REVIEW_RESPONSE_PRODUCER_ID && ack.through_sequence == 2
            })
        },
    )
    .await?;
    let terminal = wait_for_doc_state(
        &restarted_runtime,
        "terminal conflict remains single approved execution",
        |agent| {
            agent.review_views.iter().any(|view| {
                view.review_id == pending.review_id
                    && view.status == "approved"
                    && view.code.as_deref() == Some("invalid_review_transition")
            })
        },
    )
    .await?;
    let matching_executions = terminal
        .gate_execution_views
        .iter()
        .filter(|view| view.source_event_id == pending.source_event_id)
        .collect::<Vec<_>>();
    if matching_executions.len() != 1
        || matching_executions[0].execution_id.as_deref() != Some(execution_id.as_str())
        || matching_executions[0].state != "result_observed"
    {
        return Err(format!(
            "review replay/conflict changed execution cardinality: {matching_executions:?}"
        ));
    }

    restarted.terminate_and_reap()?;
    drop(restarted_json);
    drop(restarted_review);
    drop(restarted_runtime);
    drop(restarted_connection);
    drop(restarted_repo);
    assert_review_authority_wal_facts(
        &authority_directory,
        &pending,
        &execution_id,
        &conflict.response_id,
    )?;
    eprintln!(
        "[test] persistent review recovered {} and executed {} exactly once",
        pending.review_id, execution_id
    );
    Ok(())
}

fn fixed_review_ingress_item() -> NotifyInboxItem {
    NotifyInboxItem {
        protocol: "cfp-lite/0.1".to_owned(),
        producer_id: REVIEW_INGRESS_PRODUCER_ID.to_owned(),
        producer_sequence: 1,
        ingress_id: REVIEW_INGRESS_ID.to_owned(),
        request_id: REVIEW_INGRESS_ID.to_owned(),
        app_id: SMOKE_APP_ID.to_owned(),
        claimed_actor: Some(WireClaimedActor {
            kind: "review-smoke".to_owned(),
            id: "forged-review-smoke".to_owned(),
        }),
        action: "agent.ask".to_owned(),
        payload_json: json!({"message":"persistent review recovery"}).to_string(),
        created_at: "1784000000000".to_owned(),
    }
}

fn same_review_binding(left: &ReviewView, right: &ReviewView) -> bool {
    left.review_id == right.review_id
        && left.source_event_id == right.source_event_id
        && left.intent_hash == right.intent_hash
        && left.manifest_hash == right.manifest_hash
        && left.expires_at_ms == right.expires_at_ms
}

fn review_response(sequence: u64, action: &str, view: &ReviewView) -> ReviewResponseInboxItem {
    let payload = serde_json::to_string(&BTreeMap::from([
        ("intent_hash", view.intent_hash.as_str()),
        ("manifest_hash", view.manifest_hash.as_str()),
        ("review_id", view.review_id.as_str()),
    ]))
    .expect("review payload is serializable");
    ReviewResponseInboxItem {
        protocol: "cfp-lite/0.1".to_owned(),
        producer_id: REVIEW_RESPONSE_PRODUCER_ID.to_owned(),
        producer_sequence: sequence,
        response_id: match sequence {
            1 => REVIEW_APPROVE_RESPONSE_ID.to_owned(),
            2 => REVIEW_REJECT_RESPONSE_ID.to_owned(),
            _ => format!("{REVIEW_RESPONSE_PRODUCER_ID}:{sequence}"),
        },
        app_id: view.app_id.clone(),
        claimed_reviewer: Some(WireClaimedActor {
            kind: "reviewer".to_owned(),
            id: "forged-reviewer-claim".to_owned(),
        }),
        action: action.to_owned(),
        payload_json: payload,
        created_at: format!("178400000000{sequence}"),
    }
}

fn fixed_typed_ingress_item() -> NotifyInboxItem {
    NotifyInboxItem {
        protocol: "cfp-lite/0.1".to_owned(),
        producer_id: TYPED_PRODUCER_ID.to_owned(),
        producer_sequence: 1,
        ingress_id: TYPED_INGRESS_ID.to_owned(),
        request_id: TYPED_INGRESS_ID.to_owned(),
        app_id: SMOKE_APP_ID.to_owned(),
        claimed_actor: Some(WireClaimedActor {
            kind: "admin".to_owned(),
            id: "forged-admin".to_owned(),
        }),
        action: "agent.ask".to_owned(),
        payload_json: json!({"message": "hello from typed ingress"}).to_string(),
        created_at: TYPED_CREATED_AT.to_owned(),
    }
}

fn assert_genesis_runtime_doc(runtime_doc: &AgentDoc) -> Result<(), String> {
    let mut expected_runtime = AgentDoc::default();
    expected_runtime.authority_head = runtime_doc.authority_head.clone();
    if runtime_doc != &expected_runtime {
        return Err(format!(
            "runtime document legacy fields did not start at exact defaults: {runtime_doc:?}"
        ));
    }
    let authority_head = runtime_doc
        .authority_head
        .as_ref()
        .ok_or_else(|| "runtime document is missing genesis authority head".to_owned())?;
    if authority_head.store_generation != 1
        || authority_head.head_log_seq != 0
        || authority_head.reducer_version != RUNTIME_REDUCER_VERSION
        || authority_head.projection_hash != RuntimeProjection::default().projection_hash()
        || !is_lower_hex_hash(&authority_head.head_commit_hash)
    {
        return Err(format!(
            "runtime document genesis authority head is invalid: {authority_head:?}"
        ));
    }
    Ok(())
}

async fn parse_http_document_id(path: &str) -> Result<DocumentId, String> {
    let id = wait_for_http_id(path, MAX_WAIT).await?;
    DocumentId::from_str(id.trim()).map_err(|error| format!("parse {path} ID '{id}': {error}"))
}

#[derive(Clone, Copy, Debug, Default)]
struct HarnessSpawnConfig<'a> {
    authority_failpoint: Option<&'a str>,
    execution_failpoint: Option<&'a str>,
    execution_target: Option<&'a str>,
    profile: Option<&'a str>,
}

fn spawn_harness(
    harness_bin: &str,
    temp_home: &Path,
    authority_directory: &Path,
    config: HarnessSpawnConfig<'_>,
) -> Result<HarnessChildGuard, String> {
    let mut command = Command::new(harness_bin);
    command
        .env("HOME", temp_home)
        .env("HARNESS_HEADLESS", "1")
        .env("A2APP_AUTHORITY_DIR", authority_directory)
        .env_remove("A2APP_AUTHORITY_FAILPOINT")
        .env_remove("A2APP_EXECUTION_FAILPOINT")
        .env_remove("A2APP_EXECUTION_TEST_EFFECT")
        .env_remove("A2APP_CFP_PROFILE")
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null());
    if let Some(failpoint) = config.authority_failpoint {
        command.env("A2APP_AUTHORITY_FAILPOINT", failpoint);
    }
    if let Some(failpoint) = config.execution_failpoint {
        command.env("A2APP_EXECUTION_FAILPOINT", failpoint);
    }
    if let Some(target) = config.execution_target {
        command.env("A2APP_EXECUTION_TEST_EFFECT", target);
    }
    if let Some(profile) = config.profile {
        command.env("A2APP_CFP_PROFILE", profile);
    }
    let child = command
        .spawn()
        .map_err(|error| format!("spawn Harness process: {error}"))?;
    Ok(HarnessChildGuard::new(child))
}

async fn run_replay_safe_clear_crash_cycle(
    harness_bin: &str,
    temp_home: &Path,
    authority_directory: &Path,
) -> Result<String, String> {
    let mut crashing = spawn_harness(
        harness_bin,
        temp_home,
        authority_directory,
        HarnessSpawnConfig {
            execution_failpoint: Some("after_effect_before_result"),
            execution_target: Some("app.clear"),
            ..HarnessSpawnConfig::default()
        },
    )?;
    let runtime_id = parse_http_document_id("/doc_id").await?;
    let repo = Repo::build_tokio().load().await;
    let samod_url = format!("ws://127.0.0.1:{SAMOD_WS_PORT}/sync");
    let samod_socket = connect_websocket_with_retry(&samod_url, MAX_WAIT).await?;
    let samod_connection = repo
        .connect_tungstenite(samod_socket, ConnDirection::Outgoing)
        .map_err(|error| format!("attach replay-safe websocket to samod repo: {error:?}"))?;
    let runtime = wait_for_doc_handle(&repo, runtime_id).await?;
    let json_url = format!("ws://127.0.0.1:{JSON_WS_PORT}/");
    let mut json_ws = connect_websocket_with_retry(&json_url, MAX_WAIT).await?;
    wait_for_ws_json(&mut json_ws, "replay-safe welcome", |message| {
        message == &json!({"type":"welcome"})
    })
    .await?;
    send_ws_json(
        &mut json_ws,
        json!({
            "type":"launch",
            "app_id":SMOKE_APP_ID,
            "splash_body":TODO_SPLASH_BODY,
            "command_id":REPLAY_LAUNCH_COMMAND_ID,
        }),
    )
    .await?;
    wait_for_doc_state(&runtime, "replay-safe launch effect", |agent| {
        agent.pending_app.as_ref().is_some_and(|app| {
            app.id == SMOKE_APP_ID
                && app.splash_body == TODO_SPLASH_BODY
                && app.status == AppStatus::Launched
        })
    })
    .await?;
    wait_for_ws_json(&mut json_ws, "replay-safe launch status", |message| {
        message
            == &json!({
                "type":"status",
                "app_id":SMOKE_APP_ID,
                "status":"Launched",
            })
    })
    .await?;
    wait_for_doc_state(&runtime, "replay-safe launch terminal", |agent| {
        agent.gate_execution_views.iter().any(|view| {
            view.source_event_id == REPLAY_LAUNCH_COMMAND_ID
                && view.action == "app.launch"
                && view.state == "result_observed"
        })
    })
    .await?;

    send_ws_json(
        &mut json_ws,
        json!({
            "type":"clear",
            "app_id":SMOKE_APP_ID,
            "command_id":REPLAY_CLEAR_COMMAND_ID,
        }),
    )
    .await?;
    let before_crash = wait_for_doc_state(
        &runtime,
        "ReplaySafe DispatchStarted before crash",
        |agent| {
            agent.gate_execution_views.iter().any(|view| {
                view.source_event_id == REPLAY_CLEAR_COMMAND_ID
                    && view.action == "app.clear"
                    && view.state == "dispatch_started"
                    && view.execution_id.is_some()
            })
        },
    )
    .await?;
    let pre_crash_execution_id = before_crash
        .gate_execution_views
        .iter()
        .find(|view| view.source_event_id == REPLAY_CLEAR_COMMAND_ID)
        .and_then(|view| view.execution_id.clone())
        .ok_or_else(|| "ReplaySafe pre-crash projection is missing execution ID".to_owned())?;
    wait_for_doc_state(&runtime, "ReplaySafe clear effect before crash", |agent| {
        agent.pending_app.is_none()
    })
    .await?;
    let crash_status = crashing.wait_for_sigabrt_and_reap(MAX_WAIT).await?;
    eprintln!(
        "[test] ReplaySafe clear observed before terminal commit; Harness exited {crash_status}"
    );
    drop(json_ws);
    drop(runtime);
    drop(samod_connection);
    drop(repo);

    let mut restarted = spawn_harness(
        harness_bin,
        temp_home,
        authority_directory,
        HarnessSpawnConfig::default(),
    )?;
    let restarted_runtime_id = parse_http_document_id("/doc_id").await?;
    let restarted_repo = Repo::build_tokio().load().await;
    let restarted_socket = connect_websocket_with_retry(&samod_url, MAX_WAIT).await?;
    let restarted_connection = restarted_repo
        .connect_tungstenite(restarted_socket, ConnDirection::Outgoing)
        .map_err(|error| format!("attach ReplaySafe restart to samod repo: {error:?}"))?;
    let restarted_runtime = wait_for_doc_handle(&restarted_repo, restarted_runtime_id).await?;
    let recovered = wait_for_doc_state(
        &restarted_runtime,
        "ReplaySafe ResultObserved after restart",
        |agent| {
            agent.gate_execution_views.iter().any(|view| {
                view.source_event_id == REPLAY_CLEAR_COMMAND_ID
                    && view.action == "app.clear"
                    && view.state == "result_observed"
            })
        },
    )
    .await?;
    let matching = recovered
        .gate_execution_views
        .iter()
        .filter(|view| view.source_event_id == REPLAY_CLEAR_COMMAND_ID)
        .collect::<Vec<_>>();
    if matching.len() != 1 {
        return Err(format!(
            "ReplaySafe source must project exactly one execution: {matching:?}"
        ));
    }
    let execution_id = matching[0]
        .execution_id
        .clone()
        .ok_or_else(|| "ReplaySafe projection is missing execution ID".to_owned())?;
    if execution_id != pre_crash_execution_id {
        return Err(format!(
            "ReplaySafe restart changed execution ID: before={pre_crash_execution_id} after={execution_id}"
        ));
    }
    eprintln!(
        "[test] ReplaySafe restart reached ResultObserved with stable execution {execution_id}"
    );
    restarted.terminate_and_reap()?;
    drop(restarted_runtime);
    drop(restarted_connection);
    drop(restarted_repo);
    Ok(execution_id)
}

fn fixed_ambiguous_ingress_item() -> NotifyInboxItem {
    NotifyInboxItem {
        protocol: "cfp-lite/0.1".to_owned(),
        producer_id: AMBIGUOUS_PRODUCER_ID.to_owned(),
        producer_sequence: 1,
        ingress_id: AMBIGUOUS_INGRESS_ID.to_owned(),
        request_id: AMBIGUOUS_INGRESS_ID.to_owned(),
        app_id: SMOKE_APP_ID.to_owned(),
        claimed_actor: Some(WireClaimedActor {
            kind: "admin".to_owned(),
            id: "forged-ambiguous-admin".to_owned(),
        }),
        action: "agent.ask".to_owned(),
        payload_json: json!({"message":"ambiguous crash probe"}).to_string(),
        created_at: "1783872000124".to_owned(),
    }
}

async fn run_ambiguous_agent_crash_cycle(
    harness_bin: &str,
    temp_home: &Path,
    authority_directory: &Path,
) -> Result<(String, String), String> {
    let mut crashing = spawn_harness(
        harness_bin,
        temp_home,
        authority_directory,
        HarnessSpawnConfig {
            execution_failpoint: Some("after_effect_before_result"),
            execution_target: Some("agent.ask"),
            ..HarnessSpawnConfig::default()
        },
    )?;
    let runtime_id = parse_http_document_id("/doc_id").await?;
    let ingress_id = parse_http_document_id("/ingress_doc_id").await?;
    let repo = Repo::build_tokio().load().await;
    let samod_url = format!("ws://127.0.0.1:{SAMOD_WS_PORT}/sync");
    let samod_socket = connect_websocket_with_retry(&samod_url, MAX_WAIT).await?;
    let samod_connection = repo
        .connect_tungstenite(samod_socket, ConnDirection::Outgoing)
        .map_err(|error| format!("attach ambiguous websocket to samod repo: {error:?}"))?;
    let runtime = wait_for_doc_handle(&repo, runtime_id).await?;
    let ingress = wait_for_doc_handle(&repo, ingress_id).await?;
    let json_url = format!("ws://127.0.0.1:{JSON_WS_PORT}/");
    let mut json_ws = connect_websocket_with_retry(&json_url, MAX_WAIT).await?;
    wait_for_ws_json(&mut json_ws, "ambiguous welcome", |message| {
        message == &json!({"type":"welcome"})
    })
    .await?;
    send_ws_json(
        &mut json_ws,
        json!({
            "type":"launch",
            "app_id":SMOKE_APP_ID,
            "splash_body":TODO_SPLASH_BODY,
            "command_id":AMBIGUOUS_LAUNCH_COMMAND_ID,
        }),
    )
    .await?;
    wait_for_doc_state(&runtime, "ambiguous-cycle launched app", |agent| {
        agent.pending_app.as_ref().is_some_and(|app| {
            app.id == SMOKE_APP_ID
                && app.splash_body == TODO_SPLASH_BODY
                && app.status == AppStatus::Launched
        })
    })
    .await?;
    wait_for_ws_json(&mut json_ws, "ambiguous launch status", |message| {
        message
            == &json!({
                "type":"status",
                "app_id":SMOKE_APP_ID,
                "status":"Launched",
            })
    })
    .await?;
    wait_for_doc_state(&runtime, "ambiguous launch terminal", |agent| {
        agent.gate_execution_views.iter().any(|view| {
            view.source_event_id == AMBIGUOUS_LAUNCH_COMMAND_ID
                && view.action == "app.launch"
                && view.state == "result_observed"
        })
    })
    .await?;

    let typed_item = fixed_ambiguous_ingress_item();
    append_ingress_item(&ingress, &typed_item)?;
    let acked = wait_for_ingress_doc_state(&ingress, "ambiguous ingress durable ack", |doc| {
        doc.acks
            .iter()
            .any(|ack| ack.producer_id == AMBIGUOUS_PRODUCER_ID && ack.through_sequence == 1)
    })
    .await?;
    let transport_principal_id = acked
        .acks
        .iter()
        .find(|ack| ack.producer_id == AMBIGUOUS_PRODUCER_ID && ack.through_sequence == 1)
        .expect("predicate required exact ack")
        .transport_principal_id
        .clone();
    let payload: Value = serde_json::from_str(&typed_item.payload_json)
        .map_err(|error| format!("parse ambiguous typed payload: {error}"))?;
    let intent_hash = ExecutionIntent::try_new("agent.ask", payload.clone())
        .map_err(|error| format!("construct ambiguous intent: {error:?}"))?
        .intent_hash()
        .to_owned();
    let expected_frame = json!({
        "type":"interaction.proposed",
        "protocol":"cfp-lite/0.1",
        "event_id":AMBIGUOUS_INGRESS_ID,
        "request_id":AMBIGUOUS_INGRESS_ID,
        "parent_event_id":null,
        "app_id":SMOKE_APP_ID,
        "claimed_actor":{
            "kind":"admin",
            "id":"forged-ambiguous-admin",
        },
        "action":"agent.ask",
        "payload":payload,
        "created_at":"1783872000124",
        "producer_id":AMBIGUOUS_PRODUCER_ID,
        "producer_sequence":1,
        "transport_principal_id":transport_principal_id,
        "intent_hash":intent_hash,
    });
    let frame = wait_for_ws_json(&mut json_ws, "ambiguous typed frame", |message| {
        message.get("type").and_then(Value::as_str) == Some("interaction.proposed")
            && message.get("event_id").and_then(Value::as_str) == Some(AMBIGUOUS_INGRESS_ID)
    })
    .await?;
    if frame != expected_frame {
        return Err(format!(
            "ambiguous typed frame mismatch\nexpected: {expected_frame}\nactual:   {frame}"
        ));
    }
    let dispatched = wait_for_doc_state(&runtime, "ambiguous DispatchStarted", |agent| {
        agent.gate_execution_views.iter().any(|view| {
            view.action == "agent.ask"
                && view.state == "dispatch_started"
                && view.execution_id.is_some()
        })
    })
    .await?;
    let ambiguous_views = dispatched
        .gate_execution_views
        .iter()
        .filter(|view| view.action == "agent.ask" && view.state == "dispatch_started")
        .collect::<Vec<_>>();
    let ambiguous_view = ambiguous_views
        .last()
        .ok_or_else(|| "ambiguous execution projection is missing".to_owned())?;
    let execution_id = ambiguous_view
        .execution_id
        .clone()
        .ok_or_else(|| "ambiguous execution projection is missing its ID".to_owned())?;
    let authority_source_event_id = ambiguous_view.source_event_id.clone();
    assert_no_ws_json_matching(
        &mut json_ws,
        "second ambiguous typed frame before completion",
        Duration::from_millis(250),
        |message| {
            message.get("type").and_then(Value::as_str) == Some("interaction.proposed")
                && message.get("event_id").and_then(Value::as_str) == Some(AMBIGUOUS_INGRESS_ID)
        },
    )
    .await?;
    send_ws_json(
        &mut json_ws,
        json!({
            "type":"send_streaming_end",
            "app_id":SMOKE_APP_ID,
            "final_text":"ambiguous answer accepted",
            "source_event_id":AMBIGUOUS_INGRESS_ID,
            "code":null,
        }),
    )
    .await?;
    let crash_status = crashing.wait_for_sigabrt_and_reap(MAX_WAIT).await?;
    eprintln!(
        "[test] Ambiguous Pi completion accepted before terminal commit; Harness exited {crash_status}; execution={execution_id}"
    );
    drop(json_ws);
    drop(ingress);
    drop(runtime);
    drop(samod_connection);
    drop(repo);

    let mut restarted = spawn_harness(
        harness_bin,
        temp_home,
        authority_directory,
        HarnessSpawnConfig::default(),
    )?;
    let restarted_runtime_id = parse_http_document_id("/doc_id").await?;
    let restarted_repo = Repo::build_tokio().load().await;
    let restarted_socket = connect_websocket_with_retry(&samod_url, MAX_WAIT).await?;
    let restarted_connection = restarted_repo
        .connect_tungstenite(restarted_socket, ConnDirection::Outgoing)
        .map_err(|error| format!("attach ambiguous restart to samod repo: {error:?}"))?;
    let restarted_runtime = wait_for_doc_handle(&restarted_repo, restarted_runtime_id).await?;
    let reconciled =
        wait_for_doc_state(&restarted_runtime, "Ambiguous ReconcileRequired", |agent| {
            agent.gate_execution_views.iter().any(|view| {
                view.execution_id.as_deref() == Some(execution_id.as_str())
                    && view.action == "agent.ask"
                    && view.state == "reconcile_required"
            })
        })
        .await?;
    let reconcile_code = reconciled
        .gate_execution_views
        .iter()
        .find(|view| view.execution_id.as_deref() == Some(execution_id.as_str()))
        .and_then(|view| view.code.clone())
        .ok_or_else(|| "Ambiguous ReconcileRequired projection is missing its code".to_owned())?;
    if !reconcile_code
        .strip_prefix("error:")
        .is_some_and(is_lower_hex_hash)
    {
        return Err(format!(
            "Ambiguous ReconcileRequired code is not redacted: {reconcile_code}"
        ));
    }
    let mut restarted_json = connect_websocket_with_retry(&json_url, MAX_WAIT).await?;
    wait_for_ws_json(
        &mut restarted_json,
        "ambiguous restart welcome",
        |message| message == &json!({"type":"welcome"}),
    )
    .await?;
    let reconcile_status = wait_for_ws_json(
        &mut restarted_json,
        "ambiguous restart execution status snapshot",
        |message| {
            message.get("type").and_then(Value::as_str) == Some("execution_status")
                && message.get("execution_id").and_then(Value::as_str)
                    == Some(execution_id.as_str())
        },
    )
    .await?;
    let expected_reconcile_status = json!({
        "type":"execution_status",
        "source_event_id":authority_source_event_id,
        "execution_id":execution_id,
        "state":"reconcile_required",
        "code":reconcile_code,
    });
    if reconcile_status != expected_reconcile_status {
        return Err(format!(
            "ambiguous restart status mismatch\nexpected: {expected_reconcile_status}\nactual:   {reconcile_status}"
        ));
    }
    assert_no_ws_json_matching(
        &mut restarted_json,
        "ambiguous Pi resend after restart",
        Duration::from_millis(750),
        |message| {
            message.get("type").and_then(Value::as_str) == Some("interaction.proposed")
                && message.get("event_id").and_then(Value::as_str) == Some(AMBIGUOUS_INGRESS_ID)
        },
    )
    .await?;
    eprintln!(
        "[test] Ambiguous restart reconciled execution {execution_id} without a second Pi frame"
    );
    restarted.terminate_and_reap()?;
    drop(restarted_json);
    drop(restarted_runtime);
    drop(restarted_connection);
    drop(restarted_repo);
    Ok((execution_id, authority_source_event_id))
}

async fn run_json_ws_projection_flow(typed_item: &NotifyInboxItem) -> Result<(), String> {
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
    let runtime_doc = wait_for_doc_state(
        &doc_handle,
        "recovered typed execution DispatchStarted projection",
        |agent| {
            agent
                .gate_execution_views
                .get(1)
                .is_some_and(|view| view.action == "agent.ask" && view.state == "dispatch_started")
        },
    )
    .await?;
    let ingress_doc = ingress_doc_handle
        .with_document(|doc| hydrate::<_, IngressDoc>(doc))
        .map_err(|err| format!("hydrate ingress document: {err}"))?;
    let mut expected_runtime = AgentDoc::default();
    expected_runtime.authority_head = runtime_doc.authority_head.clone();
    expected_runtime.gate_execution_views = runtime_doc.gate_execution_views.clone();
    if runtime_doc != expected_runtime {
        return Err(format!(
            "runtime document legacy fields did not start at exact defaults: {runtime_doc:?}"
        ));
    }
    let authority_head = runtime_doc
        .authority_head
        .as_ref()
        .ok_or_else(|| "runtime document is missing recovered authority head".to_owned())?;
    if authority_head.store_generation != 6
        || authority_head.head_log_seq != 10
        || authority_head.reducer_version != RUNTIME_REDUCER_VERSION
        || !is_lower_hex_hash(&authority_head.head_commit_hash)
        || !is_lower_hex_hash(&authority_head.projection_hash)
        || authority_head.projection_hash == RuntimeProjection::default().projection_hash()
    {
        return Err(format!(
            "runtime document did not project recovered generation/log 6/10: {authority_head:?}"
        ));
    }
    if runtime_doc.gate_execution_views.len() != 2
        || runtime_doc.gate_execution_views[0].action != "app.launch"
        || runtime_doc.gate_execution_views[0].effective_decision != "dispatch"
        || runtime_doc.gate_execution_views[0].state != "result_observed"
        || runtime_doc.gate_execution_views[1].action != "agent.ask"
        || runtime_doc.gate_execution_views[1].effective_decision != "compatibility_dispatch"
        || runtime_doc.gate_execution_views[1].state != "dispatch_started"
    {
        return Err(format!(
            "runtime document did not project the recovered gated execution: {:?}",
            runtime_doc.gate_execution_views
        ));
    }
    if !ingress_doc.notify_items.is_empty() || ingress_doc.acks.len() != 1 {
        return Err(format!(
            "fresh ingress document did not project exactly one recovered ack: {ingress_doc:?}"
        ));
    }
    let recovered_ack = ingress_doc.acks[0].clone();
    if recovered_ack.producer_id != TYPED_PRODUCER_ID || recovered_ack.through_sequence != 1 {
        return Err(format!("recovered ack is invalid: {recovered_ack:?}"));
    }
    let transport_principal_id = recovered_ack.transport_principal_id.clone();
    let channel_id = transport_principal_id
        .strip_prefix("transport:makepad-host:")
        .ok_or_else(|| {
            format!("recovered principal is not a Harness host channel: {transport_principal_id}")
        })?;
    let channel_uuid = uuid::Uuid::parse_str(channel_id)
        .map_err(|error| format!("parse recovered Harness channel UUID '{channel_id}': {error}"))?;
    if channel_uuid.get_version_num() != 4 {
        return Err(format!(
            "recovered Harness channel UUID must be v4, got version {}",
            channel_uuid.get_version_num()
        ));
    }
    eprintln!(
        "[test] Harness B projected recovered generation/log 6/10 and durable ack for {transport_principal_id}"
    );

    // A restarted headless Harness intentionally creates a fresh disposable
    // RuntimeDoc. Seed only the app-presence precondition that a live Host
    // would project; the AuthorityStore remains the sole execution authority.
    doc_handle.with_document(|document| {
        let mut agent: AgentDoc = hydrate(document).unwrap_or_default();
        agent.pending_app = Some(shared::PendingApp {
            id: SMOKE_APP_ID.to_owned(),
            splash_body: TODO_SPLASH_BODY.to_owned(),
            status: AppStatus::Launched,
        });
        let mut tx = document.transaction();
        autosurgeon::reconcile(&mut tx, &agent)
            .map_err(|error| format!("seed recovered headless app state: {error}"))?;
        tx.commit();
        Ok::<_, String>(())
    })?;

    let json_url = format!("ws://127.0.0.1:{JSON_WS_PORT}/");
    let mut json_ws = connect_websocket_with_retry(&json_url, MAX_WAIT).await?;
    let welcome = wait_for_ws_json(&mut json_ws, "welcome", |message| {
        message == &json!({"type": "welcome"})
    })
    .await?;
    eprintln!("[test] JSON WS welcome: {welcome}");

    let typed_payload: Value = serde_json::from_str(&typed_item.payload_json)
        .map_err(|error| format!("parse fixed typed payload: {error}"))?;
    let forged_actor = typed_item
        .claimed_actor
        .clone()
        .ok_or_else(|| "fixed typed item is missing forged actor evidence".to_owned())?;
    let typed_message = wait_for_ws_json(&mut json_ws, "interaction.proposed", |message| {
        message.get("type").and_then(Value::as_str) == Some("interaction.proposed")
    })
    .await?;
    let delivered_principal_id = typed_message
        .get("transport_principal_id")
        .and_then(Value::as_str)
        .ok_or_else(|| "typed message is missing transport_principal_id".to_owned())?;
    if delivered_principal_id != transport_principal_id {
        return Err(format!(
            "recovered body principal differs from durable ack: body={delivered_principal_id} ack={transport_principal_id}"
        ));
    }
    if delivered_principal_id == forged_actor.id {
        return Err("forged claimed actor replaced Harness transport principal".to_owned());
    }
    let expected_intent_hash = ExecutionIntent::try_new("agent.ask", typed_payload.clone())
        .map_err(|error| format!("construct expected typed intent: {error:?}"))?
        .intent_hash()
        .to_owned();
    if expected_intent_hash.len() != 64
        || !expected_intent_hash
            .bytes()
            .all(|byte| byte.is_ascii_digit() || matches!(byte, b'a'..=b'f'))
    {
        return Err(format!(
            "expected intent hash is not lowercase hex: {expected_intent_hash}"
        ));
    }
    let expected_typed_message = json!({
        "type": "interaction.proposed",
        "protocol": "cfp-lite/0.1",
        "event_id": TYPED_INGRESS_ID,
        "request_id": TYPED_INGRESS_ID,
        "parent_event_id": null,
        "app_id": SMOKE_APP_ID,
        "claimed_actor": {
            "kind": forged_actor.kind,
            "id": forged_actor.id,
        },
        "action": "agent.ask",
        "payload": typed_payload,
        "created_at": TYPED_CREATED_AT,
        "producer_id": TYPED_PRODUCER_ID,
        "producer_sequence": 1,
        "transport_principal_id": transport_principal_id,
        "intent_hash": expected_intent_hash,
    });
    if typed_message != expected_typed_message {
        return Err(format!(
            "typed interaction mismatch\nexpected: {expected_typed_message}\nactual:   {typed_message}"
        ));
    }

    let removed = wait_for_doc_state(
        &doc_handle,
        "write-success outbox removal generation",
        |agent| {
            agent.authority_head.as_ref().is_some_and(|head| {
                head.store_generation == 7
                    && head.head_log_seq == 10
                    && head.reducer_version == RUNTIME_REDUCER_VERSION
                    && is_lower_hex_hash(&head.head_commit_hash)
                    && is_lower_hex_hash(&head.projection_hash)
            })
        },
    )
    .await?;
    eprintln!(
        "[test] recovered typed delivery written: event={} principal={} hash={} removal_generation={}",
        TYPED_INGRESS_ID,
        transport_principal_id,
        expected_typed_message["intent_hash"],
        removed
            .authority_head
            .as_ref()
            .expect("predicate required authority head")
            .store_generation
    );

    send_ws_json(
        &mut json_ws,
        json!({
            "type": "send_streaming_delta",
            "app_id": SMOKE_APP_ID,
            "source_event_id": TYPED_INGRESS_ID,
            "delta": "hel",
        }),
    )
    .await?;
    wait_for_doc_state(&doc_handle, "first correlated streaming delta", |agent| {
        agent.streaming_text.as_deref() == Some("hel")
    })
    .await?;
    send_ws_json(
        &mut json_ws,
        json!({
            "type": "send_streaming_delta",
            "app_id": SMOKE_APP_ID,
            "source_event_id": TYPED_INGRESS_ID,
            "delta": "lo",
        }),
    )
    .await?;
    let before_end = wait_for_doc_state(
        &doc_handle,
        "appended correlated streaming delta",
        |agent| agent.streaming_text.as_deref() == Some("hello"),
    )
    .await?;
    let version_before_end = before_end.user_response_version;
    send_ws_json(
        &mut json_ws,
        json!({
            "type": "send_streaming_end",
            "app_id": SMOKE_APP_ID,
            "final_text": FINAL_STREAMING_TEXT,
            "source_event_id": TYPED_INGRESS_ID,
            "code": null,
        }),
    )
    .await?;
    let typed_terminal = wait_for_doc_state(
        &doc_handle,
        "typed terminal streaming projection",
        |agent| {
            agent.pi_response.as_deref() == Some(FINAL_STREAMING_TEXT)
                && agent.user_response.as_deref() == Some(FINAL_STREAMING_TEXT)
                && agent.user_response_version == version_before_end + 1
                && agent.streaming_text.is_none()
                && agent.gate_execution_views.get(1).is_some_and(|view| {
                    view.source_event_id.starts_with("ingress-command:")
                        && view.state == "result_observed"
                })
        },
    )
    .await?;
    let typed_terminal_head = typed_terminal
        .authority_head
        .clone()
        .ok_or_else(|| "typed terminal projection lost authority head".to_owned())?;
    eprintln!(
        "[test] typed streaming completed: generation={} log_seq={} final={:?}",
        typed_terminal_head.store_generation,
        typed_terminal_head.head_log_seq,
        typed_terminal.pi_response
    );

    append_replay_and_clear_ack_barrier(&ingress_doc_handle, typed_item)?;
    wait_for_ingress_doc_state(
        &ingress_doc_handle,
        "Harness-observed replay with durable ack restored",
        |doc| {
            doc.notify_items == vec![typed_item.clone()] && doc.acks == vec![recovered_ack.clone()]
        },
    )
    .await?;
    assert_no_ws_json_matching(
        &mut json_ws,
        "duplicate interaction.proposed",
        Duration::from_millis(750),
        |message| message.get("type").and_then(Value::as_str) == Some("interaction.proposed"),
    )
    .await?;
    let after_replay = doc_handle
        .with_document(|doc| hydrate::<_, AgentDoc>(doc))
        .map_err(|error| format!("hydrate runtime document after old wire replay: {error}"))?;
    let after_replay_head = after_replay
        .authority_head
        .as_ref()
        .ok_or_else(|| "authority head disappeared after old wire replay".to_owned())?;
    if after_replay_head.store_generation != typed_terminal_head.store_generation
        || after_replay_head.head_log_seq != typed_terminal_head.head_log_seq
        || after_replay_head.head_commit_hash != typed_terminal_head.head_commit_hash
    {
        return Err(format!(
            "old wire replay created a second authoritative frame: {after_replay_head:?}"
        ));
    }
    eprintln!("[test] old wire replay produced no second RuntimeEvent or typed message");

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
            && agent.pi_response.as_deref() == Some(FINAL_STREAMING_TEXT)
            && agent.user_response.as_deref() == Some(FINAL_STREAMING_TEXT)
            && agent.user_response_version == version_before_end + 1
            && agent.error_message.is_none()
            && agent.debug_response.is_none()
            && agent.streaming_text.is_none()
            && agent.panic_backtrace.is_none()
    })
    .await?;
    eprintln!("[test] CRDT debug projection: command={DEBUG_COMMAND} params={DEBUG_PARAMS}");
    doc_handle.with_document(|document| {
        let mut agent: AgentDoc = hydrate(document).unwrap_or_default();
        agent.debug_response = Some("[]".to_owned());
        let mut tx = document.transaction();
        autosurgeon::reconcile(&mut tx, &agent)
            .map_err(|error| format!("seed headless debug response: {error}"))?;
        tx.commit();
        Ok::<_, String>(())
    })?;
    let debug_response = wait_for_ws_json(&mut json_ws, "debug response", |message| {
        message
            == &json!({
                "type": "debug_response",
                "app_id": SMOKE_APP_ID,
                "result": "[]",
            })
    })
    .await?;
    eprintln!("[test] JSON WS debug completion: {debug_response}");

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
    wait_for_doc_state(&doc_handle, "legacy clear terminal", |agent| {
        agent
            .gate_execution_views
            .iter()
            .rev()
            .find(|view| view.action == "app.clear")
            .is_some_and(|view| view.state == "result_observed")
    })
    .await?;
    assert_no_ws_json_matching(
        &mut json_ws,
        "late duplicate interaction.proposed after legacy flow",
        Duration::from_millis(750),
        |message| message.get("type").and_then(Value::as_str) == Some("interaction.proposed"),
    )
    .await?;
    eprintln!("[test] CRDT clear: pending_app=None");

    Ok(())
}

fn is_lower_hex_hash(value: &str) -> bool {
    value.len() == 64
        && value
            .bytes()
            .all(|byte| byte.is_ascii_digit() || matches!(byte, b'a'..=b'f'))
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

    async fn wait_for_sigabrt_and_reap(
        &mut self,
        max_wait: Duration,
    ) -> Result<std::process::ExitStatus, String> {
        let started = Instant::now();
        while started.elapsed() < max_wait {
            let status = self
                .child
                .as_mut()
                .ok_or_else(|| "harness child guard is already disarmed".to_owned())?
                .try_wait()
                .map_err(|error| format!("poll Harness child status: {error}"))?;
            if let Some(status) = status {
                self.child = None;
                if status.success() {
                    return Err(format!(
                        "failpoint Harness exited successfully instead of aborting: {status}"
                    ));
                }
                #[cfg(unix)]
                {
                    use std::os::unix::process::ExitStatusExt;
                    if status.signal() != Some(6) {
                        return Err(format!(
                            "failpoint Harness exited without SIGABRT: {status}"
                        ));
                    }
                }
                return Ok(status);
            }
            sleep(POLL_INTERVAL).await;
        }
        Err("timed out waiting for failpoint Harness to exit".to_owned())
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

fn read_authority_wal_commits(authority_directory: &Path) -> Result<Vec<Value>, String> {
    let wal_path = authority_directory.join("authority.wal");
    let bytes = fs::read(&wal_path)
        .map_err(|error| format!("read authority WAL {}: {error}", wal_path.display()))?;
    let mut cursor = 0usize;
    let mut commits = Vec::new();

    while cursor < bytes.len() {
        let frame_start = cursor;
        let minimum = WAL_MAGIC.len() + 8 + 32 + WAL_COMMIT_MARKER.len();
        if bytes.len().saturating_sub(cursor) < minimum {
            return Err(format!(
                "authority WAL has incomplete frame at byte {cursor}"
            ));
        }
        if &bytes[cursor..cursor + WAL_MAGIC.len()] != WAL_MAGIC {
            return Err(format!("authority WAL magic mismatch at byte {cursor}"));
        }
        cursor += WAL_MAGIC.len();
        let payload_len = u64::from_le_bytes(
            bytes[cursor..cursor + 8]
                .try_into()
                .expect("fixed WAL length field"),
        );
        cursor += 8;
        let payload_len = usize::try_from(payload_len)
            .map_err(|_| format!("WAL payload length does not fit usize at byte {frame_start}"))?;
        let payload_end = cursor
            .checked_add(payload_len)
            .ok_or_else(|| "WAL payload offset overflow".to_owned())?;
        let checksum_end = payload_end
            .checked_add(32)
            .ok_or_else(|| "WAL checksum offset overflow".to_owned())?;
        let marker_end = checksum_end
            .checked_add(WAL_COMMIT_MARKER.len())
            .ok_or_else(|| "WAL marker offset overflow".to_owned())?;
        if marker_end > bytes.len() {
            return Err(format!(
                "authority WAL frame at byte {frame_start} exceeds file length"
            ));
        }
        let payload = &bytes[cursor..payload_end];
        let expected_checksum = blake3::hash(payload);
        if &bytes[payload_end..checksum_end] != expected_checksum.as_bytes() {
            return Err(format!(
                "authority WAL checksum mismatch at byte {frame_start}"
            ));
        }
        if &bytes[checksum_end..marker_end] != WAL_COMMIT_MARKER {
            return Err(format!(
                "authority WAL commit marker mismatch at byte {frame_start}"
            ));
        }
        let commit: Value = serde_json::from_slice(payload).map_err(|error| {
            format!("parse authority WAL payload at byte {frame_start}: {error}")
        })?;
        commits.push(commit);
        cursor = marker_end;
    }
    Ok(commits)
}

fn assert_authority_wal_recovery_facts(
    authority_directory: &Path,
    expected_event_id: &str,
    replay_execution_id: &str,
    ambiguous_execution_id: &str,
    ambiguous_source_event_id: &str,
) -> Result<(), String> {
    let commits = read_authority_wal_commits(authority_directory)?;

    let generations = commits
        .iter()
        .map(|commit| {
            commit
                .get("generation")
                .and_then(Value::as_u64)
                .ok_or_else(|| "authority WAL commit is missing generation".to_owned())
        })
        .collect::<Result<Vec<_>, _>>()?;
    if generations.len() != 28
        || generations
            .iter()
            .enumerate()
            .any(|(index, generation)| *generation != index as u64)
    {
        return Err(format!(
            "authority WAL must contain 28 continuous generations from zero: {generations:?}"
        ));
    }

    if !commits[0]["policy_activation_after"].is_null()
        || !commits[0]["profile_watermark_after"].is_null()
    {
        return Err("authority WAL genesis unexpectedly contains active policy state".to_owned());
    }
    let activation = commits[1]
        .get("policy_activation_after")
        .ok_or_else(|| "policy activation commit is missing policy state".to_owned())?;
    let manifest_hash = activation
        .get("manifest_hash")
        .and_then(Value::as_str)
        .ok_or_else(|| "policy activation is missing manifest hash".to_owned())?;
    if activation.get("profile").and_then(Value::as_str) != Some("Shadow")
        || !is_lower_hex_hash(manifest_hash)
    {
        return Err(format!("invalid durable Shadow activation: {activation}"));
    }
    for commit in commits.iter().skip(1) {
        if commit.get("policy_activation_after") != Some(activation)
            || commit
                .get("profile_watermark_after")
                .and_then(Value::as_str)
                != Some("Shadow")
        {
            return Err(format!(
                "authority WAL changed profile/manifest binding at generation {}",
                commit["generation"]
            ));
        }
    }

    let mut all_events = Vec::new();
    let mut expected_log_seq = 1_u64;
    let mut previous_event_id: Option<String> = None;
    let mut event_type_counts = BTreeMap::<String, usize>::new();
    for commit in &commits {
        let events = commit
            .get("appended_events")
            .and_then(Value::as_array)
            .ok_or_else(|| "authority WAL commit is missing appended_events".to_owned())?;
        for event in events {
            let log_seq = event
                .get("log_seq")
                .and_then(Value::as_u64)
                .ok_or_else(|| "RuntimeEvent is missing log_seq".to_owned())?;
            if log_seq != expected_log_seq {
                return Err(format!(
                    "RuntimeEvent log sequence broke at {log_seq}, expected {expected_log_seq}"
                ));
            }
            let parent = event.get("parent_event_id").and_then(Value::as_str);
            if parent != previous_event_id.as_deref() {
                return Err(format!(
                    "RuntimeEvent parent chain broke at log_seq {log_seq}: parent={parent:?} expected={previous_event_id:?}"
                ));
            }
            let event_id = event
                .get("event_id")
                .and_then(Value::as_str)
                .ok_or_else(|| "RuntimeEvent is missing event_id".to_owned())?;
            let event_type = event
                .get("event_type")
                .and_then(Value::as_str)
                .ok_or_else(|| "RuntimeEvent is missing event_type".to_owned())?;
            *event_type_counts.entry(event_type.to_owned()).or_default() += 1;
            previous_event_id = Some(event_id.to_owned());
            expected_log_seq += 1;
            all_events.push(event);
        }
    }
    if expected_log_seq != 43 {
        return Err(format!(
            "authority WAL must end at RuntimeEvent log_seq 42, next={expected_log_seq}"
        ));
    }
    for (event_type, expected) in [
        ("command.received", 8),
        ("interaction.proposed", 2),
        ("capability.evaluated", 8),
        ("execution.requested", 8),
        ("execution.dispatch_started", 8),
        ("execution.result_observed", 7),
        ("execution.reconcile_required", 1),
    ] {
        if event_type_counts.get(event_type).copied() != Some(expected) {
            return Err(format!(
                "unexpected {event_type} count: {:?}",
                event_type_counts.get(event_type)
            ));
        }
    }

    for (execution_id, source_event_id, terminal_type, retry_class) in [
        (
            replay_execution_id,
            REPLAY_CLEAR_COMMAND_ID,
            "execution.result_observed",
            "ReplaySafe",
        ),
        (
            ambiguous_execution_id,
            ambiguous_source_event_id,
            "execution.reconcile_required",
            "AmbiguousExternalEffect",
        ),
    ] {
        let execution_events = all_events
            .iter()
            .copied()
            .filter(|event| {
                event
                    .pointer("/body/fact/execution_id")
                    .and_then(Value::as_str)
                    == Some(execution_id)
            })
            .collect::<Vec<_>>();
        let counts =
            execution_events
                .iter()
                .fold(BTreeMap::<String, usize>::new(), |mut counts, event| {
                    let event_type = event["event_type"]
                        .as_str()
                        .expect("filtered RuntimeEvent has event_type");
                    *counts.entry(event_type.to_owned()).or_default() += 1;
                    counts
                });
        if counts.get("execution.requested") != Some(&1)
            || counts.get("execution.dispatch_started") != Some(&1)
            || counts.get(terminal_type) != Some(&1)
            || counts.values().sum::<usize>() != 3
        {
            return Err(format!(
                "execution {execution_id} has duplicate/missing lifecycle facts: {counts:?}"
            ));
        }
        let requested = execution_events
            .iter()
            .find(|event| event["event_type"] == "execution.requested")
            .expect("count asserted one ExecutionRequested");
        let durable_source = requested
            .pointer("/body/fact/source_event_id")
            .and_then(Value::as_str)
            .ok_or_else(|| "ExecutionRequested is missing source_event_id".to_owned())?;
        if durable_source != source_event_id
            || requested
                .pointer("/body/fact/retry_class")
                .and_then(Value::as_str)
                != Some(retry_class)
        {
            return Err(format!(
                "execution {execution_id} request binding mismatch: {requested}"
            ));
        }
        let capability = all_events
            .iter()
            .copied()
            .find(|event| {
                event["event_type"] == "capability.evaluated"
                    && event
                        .pointer("/body/fact/source_event_id")
                        .and_then(Value::as_str)
                        == Some(durable_source)
            })
            .ok_or_else(|| format!("missing capability binding for {execution_id}"))?;
        if capability
            .pointer("/body/fact/manifest_hash")
            .and_then(Value::as_str)
            != Some(manifest_hash)
            || capability
                .pointer("/body/fact/profile")
                .and_then(Value::as_str)
                != Some("Shadow")
        {
            return Err(format!(
                "execution {execution_id} lost profile/manifest binding: {capability}"
            ));
        }
        if execution_id == ambiguous_execution_id {
            let command = all_events
                .iter()
                .copied()
                .find(|event| {
                    event["event_type"] == "command.received"
                        && event.get("event_id").and_then(Value::as_str) == Some(durable_source)
                })
                .ok_or_else(|| {
                    format!(
                        "missing command.received for ambiguous authority source {durable_source}"
                    )
                })?;
            if command.get("parent_event_id").and_then(Value::as_str) != Some(AMBIGUOUS_INGRESS_ID)
                || command.pointer("/body/fact/action").and_then(Value::as_str) != Some("agent.ask")
            {
                return Err(format!(
                    "ambiguous authority source is not derived from the expected ingress: {command}"
                ));
            }
        }
    }

    let final_book = commits
        .last()
        .and_then(|commit| commit.get("execution_book_after"))
        .ok_or_else(|| "final WAL commit is missing execution book".to_owned())?;
    if !final_book["outbox"]
        .as_array()
        .is_some_and(|outbox| outbox.is_empty())
    {
        return Err(format!(
            "final durable execution outbox is not empty: {}",
            final_book["outbox"]
        ));
    }

    let mut proposed_event_ids = Vec::new();
    let mut enqueued_event_ids = Vec::new();
    let mut removed_delivery_ids = Vec::new();
    for commit in &commits {
        let events = commit["appended_events"]
            .as_array()
            .expect("validated appended_events above");
        for event in events {
            if event.get("event_type").and_then(Value::as_str) == Some("interaction.proposed") {
                proposed_event_ids.push(
                    event
                        .get("event_id")
                        .and_then(Value::as_str)
                        .ok_or_else(|| "proposed WAL event is missing event_id".to_owned())?
                        .to_owned(),
                );
            }
        }

        let operations = commit
            .get("pi_outbox_ops")
            .and_then(Value::as_array)
            .ok_or_else(|| "authority WAL commit is missing pi_outbox_ops".to_owned())?;
        for operation in operations {
            if let Some(enqueue) = operation.get("Enqueue") {
                let event_id = enqueue
                    .get("event_id")
                    .and_then(Value::as_str)
                    .ok_or_else(|| "Pi outbox enqueue is missing event_id".to_owned())?;
                let delivery_id = enqueue
                    .get("delivery_id")
                    .and_then(Value::as_str)
                    .ok_or_else(|| "Pi outbox enqueue is missing delivery_id".to_owned())?;
                if delivery_id != event_id {
                    return Err(format!(
                        "Pi outbox delivery ID is not its stable event ID: {delivery_id} != {event_id}"
                    ));
                }
                let body = enqueue
                    .get("body")
                    .and_then(Value::as_str)
                    .ok_or_else(|| "Pi outbox enqueue is missing exact body".to_owned())?;
                let body: Value = serde_json::from_str(body)
                    .map_err(|error| format!("parse historical Pi outbox body: {error}"))?;
                if body.get("event_id").and_then(Value::as_str) != Some(event_id)
                    || body.get("type").and_then(Value::as_str) != Some("interaction.proposed")
                {
                    return Err(format!(
                        "historical Pi outbox body is not bound to enqueue {event_id}: {body}"
                    ));
                }
                enqueued_event_ids.push(event_id.to_owned());
            }
            if let Some(remove) = operation.get("Remove") {
                removed_delivery_ids.push(
                    remove
                        .get("delivery_id")
                        .and_then(Value::as_str)
                        .ok_or_else(|| "Pi outbox remove is missing delivery_id".to_owned())?
                        .to_owned(),
                );
            }
        }
    }

    let expected_linked = vec![expected_event_id, AMBIGUOUS_INGRESS_ID];
    if proposed_event_ids != expected_linked
        || enqueued_event_ids != expected_linked
        || removed_delivery_ids != expected_linked
    {
        return Err(format!(
            "WAL linked Host history mismatch: events={proposed_event_ids:?} enqueues={enqueued_event_ids:?} removes={removed_delivery_ids:?}"
        ));
    }
    eprintln!(
        "[test] WAL generations=0..27 log_seq=1..42 requests=8 dispatches=8 results=7 reconcile=1 replay_id={replay_execution_id} ambiguous_id={ambiguous_execution_id} manifest={manifest_hash}"
    );
    Ok(())
}

fn assert_review_authority_wal_facts(
    authority_directory: &Path,
    review: &ReviewView,
    execution_id: &str,
    conflict_response_id: &str,
) -> Result<(), String> {
    let commits = read_authority_wal_commits(authority_directory)?;
    let generations = commits
        .iter()
        .map(|commit| commit.get("generation").and_then(Value::as_u64))
        .collect::<Option<Vec<_>>>()
        .ok_or_else(|| "review WAL commit is missing generation".to_owned())?;
    if generations
        .iter()
        .enumerate()
        .any(|(index, generation)| *generation != index as u64)
    {
        return Err(format!(
            "review WAL generations are not continuous: {generations:?}"
        ));
    }
    let activation = commits
        .get(1)
        .and_then(|commit| commit.get("policy_activation_after"))
        .ok_or_else(|| "review WAL is missing enforce activation".to_owned())?;
    if activation.get("profile").and_then(Value::as_str) != Some("Enforce") {
        return Err(format!(
            "review WAL did not retain Enforce profile: {activation}"
        ));
    }

    let events = commits
        .iter()
        .enumerate()
        .flat_map(|(commit_index, commit)| {
            commit["appended_events"]
                .as_array()
                .into_iter()
                .flatten()
                .map(move |event| (commit_index, event))
        })
        .collect::<Vec<_>>();
    let review_events = events
        .iter()
        .copied()
        .filter(|(_, event)| {
            event
                .pointer("/body/fact/review_id")
                .and_then(Value::as_str)
                == Some(review.review_id.as_str())
        })
        .collect::<Vec<_>>();
    let review_counts = review_events.iter().fold(
        BTreeMap::<String, usize>::new(),
        |mut counts, (_, event)| {
            let event_type = event["event_type"]
                .as_str()
                .expect("review event has event_type");
            *counts.entry(event_type.to_owned()).or_default() += 1;
            counts
        },
    );
    for (event_type, expected) in [
        ("review.proposed", 1),
        ("review.approved", 1),
        ("review.decision_ignored", 1),
    ] {
        if review_counts.get(event_type) != Some(&expected) {
            return Err(format!(
                "review {event_type} count mismatch: {review_counts:?}"
            ));
        }
    }
    if review_counts.len() != 3 {
        return Err(format!(
            "review replay/conflict appended an unexpected transition: {review_counts:?}"
        ));
    }
    let (approval_commit, approved) = review_events
        .iter()
        .copied()
        .find(|(_, event)| event["event_type"] == "review.approved")
        .ok_or_else(|| "review WAL has no approved fact".to_owned())?;
    if approved
        .pointer("/body/fact/response_id")
        .and_then(Value::as_str)
        != Some(REVIEW_APPROVE_RESPONSE_ID)
        || approved
            .pointer("/body/fact/execution_id")
            .and_then(Value::as_str)
            != Some(execution_id)
    {
        return Err(format!("approved review binding mismatch: {approved}"));
    }
    let ignored = review_events
        .iter()
        .map(|(_, event)| *event)
        .find(|event| event["event_type"] == "review.decision_ignored")
        .ok_or_else(|| "review WAL has no terminal conflict fact".to_owned())?;
    if ignored
        .pointer("/body/fact/response_id")
        .and_then(Value::as_str)
        != Some(conflict_response_id)
        || ignored.pointer("/body/fact/code").and_then(Value::as_str)
            != Some("invalid_review_transition")
    {
        return Err(format!("ignored terminal conflict mismatch: {ignored}"));
    }

    let execution_events = events
        .iter()
        .copied()
        .filter(|(_, event)| {
            event
                .pointer("/body/fact/execution_id")
                .and_then(Value::as_str)
                == Some(execution_id)
        })
        .collect::<Vec<_>>();
    let execution_counts = execution_events.iter().fold(
        BTreeMap::<String, usize>::new(),
        |mut counts, (_, event)| {
            let event_type = event["event_type"]
                .as_str()
                .expect("execution event has event_type");
            *counts.entry(event_type.to_owned()).or_default() += 1;
            counts
        },
    );
    for event_type in [
        "execution.requested",
        "execution.dispatch_started",
        "execution.result_observed",
    ] {
        if execution_counts.get(event_type) != Some(&1) {
            return Err(format!(
                "review execution lifecycle count mismatch: {execution_counts:?}"
            ));
        }
    }
    let (request_commit, requested) = execution_events
        .iter()
        .copied()
        .find(|(_, event)| event["event_type"] == "execution.requested")
        .ok_or_else(|| "review WAL has no execution request".to_owned())?;
    if request_commit != approval_commit
        || requested
            .pointer("/body/fact/source_event_id")
            .and_then(Value::as_str)
            != Some(review.source_event_id.as_str())
    {
        return Err(format!(
            "review approval and request are not atomically bound: approved={approved} requested={requested}"
        ));
    }
    Ok(())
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

async fn wait_for_ingress_doc_state<F>(
    doc_handle: &samod::DocHandle,
    description: &str,
    predicate: F,
) -> Result<IngressDoc, String>
where
    F: Fn(&IngressDoc) -> bool,
{
    let started = Instant::now();
    let mut last_state = IngressDoc::default();

    while started.elapsed() < MAX_WAIT {
        last_state = doc_handle
            .with_document(|doc| hydrate::<_, IngressDoc>(doc))
            .map_err(|err| format!("hydrate ingress document: {err}"))?;
        if predicate(&last_state) {
            return Ok(last_state);
        }
        sleep(POLL_INTERVAL).await;
    }

    Err(format!(
        "timed out waiting for {description}; last ingress state: {last_state:?}"
    ))
}

async fn wait_for_review_doc_state<F>(
    doc_handle: &samod::DocHandle,
    description: &str,
    predicate: F,
) -> Result<ReviewDoc, String>
where
    F: Fn(&ReviewDoc) -> bool,
{
    let started = Instant::now();
    let mut last_state = ReviewDoc::default();

    while started.elapsed() < MAX_WAIT {
        last_state = doc_handle
            .with_document(|doc| hydrate::<_, ReviewDoc>(doc))
            .map_err(|err| format!("hydrate review document: {err}"))?;
        if predicate(&last_state) {
            return Ok(last_state);
        }
        sleep(POLL_INTERVAL).await;
    }

    Err(format!(
        "timed out waiting for {description}; last review state: {last_state:?}"
    ))
}

fn append_ingress_item(
    doc_handle: &samod::DocHandle,
    item: &NotifyInboxItem,
) -> Result<(), String> {
    doc_handle.with_document(|document| {
        let Some((value, notify_items)) = document
            .get(&ROOT, "notify_items")
            .map_err(|error| format!("read notify_items: {error}"))?
        else {
            return Err("ingress document has no notify_items list".to_owned());
        };
        if !matches!(value, AutomergeValue::Object(ObjType::List)) {
            return Err("ingress notify_items field is not a list".to_owned());
        }

        let insert_at = document.length(&notify_items);
        let mut tx = document.transaction();
        autosurgeon::reconcile_insert(&mut tx, notify_items, insert_at, item.clone())
            .map_err(|error| format!("append ingress item: {error}"))?;
        tx.commit();
        Ok(())
    })
}

fn append_review_response(
    doc_handle: &samod::DocHandle,
    item: &ReviewResponseInboxItem,
) -> Result<(), String> {
    doc_handle.with_document(|document| {
        let Some((value, response_items)) = document
            .get(&ROOT, "response_items")
            .map_err(|error| format!("read review response_items: {error}"))?
        else {
            return Err("review document has no response_items list".to_owned());
        };
        if !matches!(value, AutomergeValue::Object(ObjType::List)) {
            return Err("review response_items field is not a list".to_owned());
        }
        let insert_at = document.length(&response_items);
        let mut tx = document.transaction();
        autosurgeon::reconcile_insert(&mut tx, response_items, insert_at, item.clone())
            .map_err(|error| format!("append review response: {error}"))?;
        tx.commit();
        Ok(())
    })
}

fn append_review_responses_and_clear_ack(
    doc_handle: &samod::DocHandle,
    items: &[ReviewResponseInboxItem],
) -> Result<(), String> {
    doc_handle.with_document(|document| {
        let Some((value, response_items)) = document
            .get(&ROOT, "response_items")
            .map_err(|error| format!("read replay review response_items: {error}"))?
        else {
            return Err("review document has no response_items list".to_owned());
        };
        if !matches!(value, AutomergeValue::Object(ObjType::List)) {
            return Err("review response_items field is not a list".to_owned());
        }
        let mut insert_at = document.length(&response_items);
        let mut tx = document.transaction();
        for item in items {
            autosurgeon::reconcile_insert(&mut tx, response_items.clone(), insert_at, item.clone())
                .map_err(|error| format!("append replay review response: {error}"))?;
            insert_at += 1;
        }
        autosurgeon::reconcile_prop(&mut tx, ROOT, "acks", &Vec::<ReviewAck>::new())
            .map_err(|error| format!("clear review ack projection: {error}"))?;
        tx.commit();
        Ok(())
    })
}

fn append_replay_and_clear_ack_barrier(
    doc_handle: &samod::DocHandle,
    item: &NotifyInboxItem,
) -> Result<(), String> {
    doc_handle.with_document(|document| {
        let Some((value, notify_items)) = document
            .get(&ROOT, "notify_items")
            .map_err(|error| format!("read replay notify_items: {error}"))?
        else {
            return Err("replay ingress document has no notify_items list".to_owned());
        };
        if !matches!(value, AutomergeValue::Object(ObjType::List)) {
            return Err("replay ingress notify_items field is not a list".to_owned());
        }

        // The replay append and ack clearing are one external CRDT transaction.
        // Therefore the subsequent predicate (item + exact recovered ack) cannot
        // be satisfied by this local write: Harness B must observe the change and
        // rebuild the durable ack projection from AuthorityStore first.
        let insert_at = document.length(&notify_items);
        let cleared_acks = Vec::<IngressAck>::new();
        let mut tx = document.transaction();
        autosurgeon::reconcile_insert(&mut tx, notify_items, insert_at, item.clone())
            .map_err(|error| format!("append replay ingress item: {error}"))?;
        autosurgeon::reconcile_prop(&mut tx, ROOT, "acks", &cleared_acks)
            .map_err(|error| format!("clear replay ack projection: {error}"))?;
        tx.commit();
        Ok(())
    })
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
    wait_for_ws_json_rejecting(
        socket,
        description,
        predicate,
        "unreachable rejected JSON WS message",
        |_| false,
    )
    .await
}

async fn wait_for_ws_json_rejecting<F, R>(
    socket: &mut JsonWebSocket,
    description: &str,
    predicate: F,
    rejected_description: &str,
    rejected: R,
) -> Result<Value, String>
where
    F: Fn(&Value) -> bool,
    R: Fn(&Value) -> bool,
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
        if rejected(&value) {
            return Err(format!(
                "unexpected JSON WS {rejected_description}: {value}"
            ));
        }
        if predicate(&value) {
            return Ok(value);
        }
    }

    Err(format!("timed out waiting for JSON WS {description}"))
}

async fn assert_no_ws_json_matching<F>(
    socket: &mut JsonWebSocket,
    description: &str,
    duration: Duration,
    predicate: F,
) -> Result<(), String>
where
    F: Fn(&Value) -> bool,
{
    let deadline = Instant::now() + duration;
    loop {
        let remaining = deadline.saturating_duration_since(Instant::now());
        if remaining.is_zero() {
            return Ok(());
        }

        let frame = match timeout(remaining, socket.next()).await {
            Err(_) => return Ok(()),
            Ok(None) => {
                return Err(format!(
                    "JSON WS closed while checking absence of {description}"
                ));
            }
            Ok(Some(Err(error))) => {
                return Err(format!(
                    "read JSON WS while checking absence of {description}: {error}"
                ));
            }
            Ok(Some(Ok(frame))) => frame,
        };

        let text = match frame {
            Message::Text(text) => text,
            Message::Close(frame) => {
                return Err(format!(
                    "JSON WS closed while checking absence of {description}: {frame:?}"
                ));
            }
            Message::Binary(_) | Message::Ping(_) | Message::Pong(_) | Message::Frame(_) => {
                continue;
            }
        };
        let value: Value = serde_json::from_str(&text)
            .map_err(|error| format!("parse JSON WS frame '{text}': {error}"))?;
        if predicate(&value) {
            return Err(format!(
                "unexpected JSON WS {description} received: {value}"
            ));
        }
    }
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
    let this_product_test_source = source_without_audit_function(&this_source);
    let command_constructor = ["Command", "::", "new", "("].concat();
    let spawn_occurrence = [".", "spawn", "(", ")"].concat();
    assert_eq!(
        this_source
            .lines()
            .filter(|line| line.trim_start().starts_with("#[tokio::test"))
            .count(),
        1,
        "integration_smoke.rs must contain exactly one tokio test"
    );
    assert_eq!(
        this_product_test_source
            .matches(&command_constructor)
            .count(),
        1,
        "integration_smoke.rs must contain exactly one Harness process constructor"
    );
    assert_eq!(
        this_product_test_source.matches(&spawn_occurrence).count(),
        1,
        "integration_smoke.rs must contain exactly one Harness process spawn occurrence"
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
    let compact_source: String = source.chars().filter(|ch| !ch.is_whitespace()).collect();
    let headless_envs = compact_source.matches(&headless_assignment).count();
    if headless_envs == 0 {
        return (0, 0);
    }
    let constructors = source.matches(&command_prefix).count();
    let spawns = source.matches(&spawn_marker).count();
    (constructors.min(spawns), headless_envs)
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
