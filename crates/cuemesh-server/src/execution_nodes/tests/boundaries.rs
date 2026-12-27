use super::*;
use axum::extract::State;
use axum::http::HeaderMap;
use axum::response::IntoResponse;
use axum::{routing::post, Json, Router};
use std::sync::atomic::{AtomicUsize, Ordering};

#[tokio::test]
async fn launch_failure_and_timeout_are_distinct_terminal_command_receipts() {
    use crate::command_receipts::{CommandState, TerminationReason};
    let f = Fixture::new("local");
    let mut request = f.request().await;
    let state = f.state(Some(OWNER)).await;
    request.operation_id = Some("command".into());
    let missing = vec![f.dir().join("missing-program").display().to_string()];
    let failed = operations::execute(&state, &request, f.dir(), &missing, 5_000).await;
    assert_eq!(failed.state, CommandState::LaunchFailed);
    assert_eq!(
        failed.termination_reason,
        Some(TerminationReason::LaunchError)
    );
    assert_eq!(failed.exit_code, None);
    #[cfg(windows)]
    let wait = [
        "powershell.exe",
        "-NoProfile",
        "-NonInteractive",
        "-Command",
        "Start-Sleep -Seconds 60",
    ];
    #[cfg(not(windows))]
    let wait = ["sh", "-c", "sleep 60"];
    let argv: Vec<String> = wait.into_iter().map(str::to_owned).collect();
    let timed = operations::execute(&state, &request, f.dir(), &argv, 20).await;
    assert_eq!(timed.state, CommandState::TimedOut);
    assert_eq!(timed.termination_reason, Some(TerminationReason::Timeout));
    assert!(timed.is_failed_event());
}

#[test]
fn indirect_routes_never_resolve_reserved_target_names_as_host_aliases() {
    for target in [
        "ssh:fixture",
        "sandbox:guest",
        "node:sandbox:guest",
        "SSH:fixture",
    ] {
        let req = serde_json::from_value(json!({
            "mode":"dcc_action", "target_node":target, "goal":"headless", "tool":"ui_control__act"
        }))
        .unwrap();
        let denied = reject_indirect(&req).unwrap();
        assert_eq!(denied.status, "desktop_unavailable");
        assert_eq!(denied.local_fallback, Some(false));
    }
}

#[test]
fn ssh_respects_config_without_interpolating_untrusted_arguments() {
    let mut f = Fixture::new("ssh:lab-linux");
    f.node.ssh_config = Some(f.dir().join("test-config"));
    let command = transport::ssh_command(&f.node, "lab-linux");
    let args = command
        .as_std()
        .get_args()
        .map(|v| v.to_string_lossy().into_owned())
        .collect::<Vec<_>>();
    for expected in [
        "BatchMode=yes",
        "StrictHostKeyChecking=yes",
        "ForwardAgent=no",
        "ClearAllForwardings=yes",
        "UpdateHostKeys=no",
        "ForwardX11=no",
        "PermitLocalCommand=no",
    ] {
        assert!(args.iter().any(|arg| arg == expected));
    }
    assert_eq!(
        &args[args.len() - 4..],
        ["--", "lab-linux", "cuemesh", "node-worker"]
    );
    assert!(!args
        .iter()
        .any(|arg| arg.contains(&f.node.binding.repository)));
    for bad in [
        "ssh:-oProxyCommand=evil",
        "ssh:a;exec",
        "ssh:host\n",
        "ssh:",
        "ssh:user@host",
        "other",
    ] {
        f.node.binding.node_id = bad.into();
        f.registry();
        assert!(
            config::registry(&f.dir().join("nodes.json")).is_err(),
            "{bad}"
        );
    }
}

#[tokio::test]
async fn unavailable_ssh_has_a_task_event_and_no_local_workspace() {
    let mut f = Fixture::new("ssh:fixture");
    // OpenSSH fails before host lookup when the explicitly selected -F file
    // is absent. This is offline even when the workstation has a live agent.
    f.node.ssh_config = Some(f.dir().join("absent-ssh-config"));
    f.registry();
    let state = f.state(Some(OWNER)).await;
    let app = router(state.clone());
    let body = dispatch_body("ssh:fixture", json!({"action":"prepare"}), Some("offline"));
    let (_, result) = http(&app, "POST", "/api/v1/mesh/dispatch", Some(OWNER), body).await;
    assert_eq!(result["status"], "execution_node_unavailable", "{result}");
    assert_eq!(result["local_fallback"], false);
    let events = state
        .store
        .list_events(result["session_id"].as_str().unwrap(), -1)
        .await
        .unwrap();
    assert!(events
        .iter()
        .any(|ev| ev.event_type == "task.node.unavailable"
            && ev.data["run_id"] == result["task_id"]
            && ev.data["attempt"] == 1));
    assert!(!f.dir().join("node-state/workers").exists());
    f.check_original();
}

#[test]
fn only_exact_loopback_mcp_routes_can_be_configured() {
    let mut f = Fixture::new("local");
    for bad in [
        "http://localhost:7890/mcp",
        "http://0.0.0.0:7890/mcp",
        "http://127.0.0.1:7890/e",
        "http://127.0.0.1:0/mcp",
        "http://127.0.0.1:7890/mcp?token=bad",
        "http://user:bad@127.0.0.1:7890/mcp",
        "http://127.0.0.1:7890/mcp#x",
        "http://127.0.0.1:7890@invalid/mcp",
    ] {
        f.node.binding.mcp_endpoint = Some(bad.into());
        f.registry();
        assert!(
            config::registry(&f.dir().join("nodes.json")).is_err(),
            "{bad}"
        );
    }
    f.node.binding.mcp_endpoint = Some("http://127.0.0.1:7890/mcp".into());
    f.registry();
    assert!(config::registry(&f.dir().join("nodes.json")).is_ok());
}

#[test]
fn a_gateway_wrapper_cannot_hide_a_desktop_action() {
    let mixed =
        json!({"calls":[{"tool_slug":"app.a.inspect"},{"tool_slug":"app.a.ui_control__act"}]});
    assert_eq!(
        mcp::validate_route("call_tools", &mixed),
        Err(Fault::DesktopUnavailable)
    );
    assert_eq!(
        mcp::validate_route("call_tool", &json!({"tool_slug":"app.a.inspect"})),
        Err(Fault::UnsupportedCapability)
    );
    assert_eq!(
        mcp::validate_route("inspect", &json!({"message":"ui-control"})),
        Ok(())
    );
}

#[tokio::test]
async fn headless_guest_never_uses_host_input_or_implicitly_stops() {
    let mut f = Fixture::new("sandbox:fixture");
    f.node.sandbox_seed = Some(f.dir().join("seed"));
    f.registry();
    let state = f.state(Some(OWNER)).await;
    let app = router(state.clone());
    let (_, rejected) = http(
        &app,
        "POST",
        "/api/v1/mesh/dispatch",
        Some(OWNER),
        dispatch_body("sandbox:fixture", json!({"action":"cua"}), None),
    )
    .await;
    assert_eq!(rejected["status"], "desktop_unavailable");
    assert_eq!(rejected["desktop_capability"], "headless");
    assert_eq!(rejected["local_fallback"], false);
    assert!(!f.dir().join("node-state").exists());

    let mut request = f.request().await;
    request.operation = Action::Teardown;
    let task = task::load_or_create(&state, &f.node.binding, &request.run_id, 1, true, None)
        .await
        .unwrap();
    assert_eq!(
        sandbox::teardown(&state, &task, &request)
            .await
            .unwrap_err(),
        Fault::TeardownDeferred
    );
    let mut task = task::finish(&state, &task.id).await.unwrap();
    task.context.as_mut().unwrap()["worktree_reclamation"] = json!({"outcome":"deferred"});
    assert_eq!(
        sandbox::teardown(&state, &task, &request)
            .await
            .unwrap_err(),
        Fault::TeardownDeferred
    );
    request.operation_id = Some("fixture".into());
    let receipt = operations::receipt(&request, crate::command_receipts::CommandState::Running);
    assert_eq!(
        receipt.execution_node.kind,
        crate::command_receipts::ExecutionNodeKind::Sandbox
    );
    assert_eq!(
        receipt.execution_node.id.as_deref(),
        Some("sandbox:fixture")
    );
    f.check_original();
}

#[tokio::test]
async fn bounded_text_files_reject_escapes_symlinks_and_git_metadata() {
    let f = Fixture::new("local");
    let root = Path::new(&f.node.binding.repository);
    std::fs::write(f.dir().join("outside.txt"), "not for this run").unwrap();
    std::fs::write(root.join("big"), "x".repeat(MAX_TEXT + 1)).unwrap();
    std::fs::write(root.join("binary"), [0, 5, 10]).unwrap();
    std::fs::write(root.join("private"), "token=fixture-secret\n").unwrap();
    for bad in [
        "../outside.txt",
        "/outside.txt",
        "C:/outside.txt",
        "..\\outside.txt",
        ".git/config",
        "a/../tracked.txt",
        "tracked.txt:stream",
        "binary",
        "big",
    ] {
        assert_eq!(
            operations::read_file(root, bad).await.unwrap_err(),
            Fault::FileUnavailable,
            "{bad}"
        );
    }
    assert_eq!(
        operations::read_file(root, "private").await.unwrap(),
        "token=[REDACTED]\n"
    );
    #[cfg(unix)]
    {
        std::os::unix::fs::symlink(f.dir().join("outside.txt"), root.join("link")).unwrap();
        assert_eq!(
            operations::read_file(root, "link").await.unwrap_err(),
            Fault::FileUnavailable
        );
    }
}

#[tokio::test]
async fn changed_or_absent_checkout_is_never_recreated_on_reconnect() {
    let f = Fixture::new("ssh:fixture");
    let mut request = f.request().await;
    let root = f.dir().join("worker");
    let snapshot = worker::handle(&f.node, &root, &request).await.unwrap();
    let cwd = Path::new(&snapshot.workspace.cwd);
    let old = f.dir().join("prior");
    std::fs::rename(cwd, &old).unwrap();
    std::fs::create_dir(cwd).unwrap();
    request.workspace = Some(snapshot.workspace.clone());
    request.operation_id = Some("test".into());
    request.operation = Action::Command {
        argv: write_result(),
        timeout_ms: 5000,
    };
    assert_eq!(
        worker::handle(&f.node, &root, &request).await.unwrap_err(),
        Fault::WorkspaceUnavailable
    );
    assert!(!cwd.join("result.txt").exists());
    assert!(!old.join("result.txt").exists());
    f.check_original();
}

#[tokio::test]
async fn missing_repository_never_adopts_an_enclosing_git_checkout() {
    let mut f = Fixture::new("ssh:fixture");
    let outer = Path::new(&f.node.binding.repository).to_owned();
    let missing = outer.join("not-a-repository");
    std::fs::create_dir(&missing).unwrap();
    f.node.binding.repository = missing.display().to_string();
    let result = worker::handle(&f.node, &f.dir().join("worker"), &f.request().await).await;
    assert_eq!(result.unwrap_err(), Fault::WorkspaceUnavailable);
    assert_eq!(
        git(&outer, &["worktree", "list", "--porcelain"])
            .matches("worktree ")
            .count(),
        1
    );
}

#[tokio::test]
async fn interrupted_reservation_blocks_writes_and_reclaim_even_after_restart() {
    let f = Fixture::new("ssh:fixture");
    let mut request = f.request().await;
    let root = f.dir().join("worker");
    let ready = worker::handle(&f.node, &root, &request).await.unwrap();
    let key = format!("node-journal:{}", request.run_id);
    {
        let db = SqliteStore::open(&root.join("test-worker/tasks.db")).unwrap();
        let (revision, mut journal) = db.settings(&key).await.unwrap();
        journal["pending"] = json!("earlier");
        db.replace_settings(&key, revision, journal).await.unwrap();
    }
    request.workspace = Some(ready.workspace.clone());
    request.operation = Action::Status;
    let pending = worker::handle(&f.node, &root, &request).await.unwrap();
    assert_eq!(pending.pending.as_deref(), Some("earlier"));
    request.operation = Action::Finish;
    assert_eq!(
        worker::handle(&f.node, &root, &request).await.unwrap_err(),
        Fault::ReconciliationRequired
    );
    request.operation_id = Some("new".into());
    request.operation = Action::Command {
        argv: write_result(),
        timeout_ms: 5000,
    };
    assert_eq!(
        worker::handle(&f.node, &root, &request).await.unwrap_err(),
        Fault::ReconciliationRequired
    );
    assert!(!Path::new(&ready.workspace.cwd).join("result.txt").exists());
    f.check_original();
}

async fn mcp_handler(
    State(calls): State<Arc<AtomicUsize>>,
    headers: HeaderMap,
    Json(data): Json<Value>,
) -> axum::response::Response {
    if headers
        .get(header::AUTHORIZATION)
        .and_then(|v| v.to_str().ok())
        != Some("Bearer test-node-grant")
    {
        return StatusCode::UNAUTHORIZED.into_response();
    }
    let session = "fixture-mcp-session";
    if data["method"] == "initialize" {
        return ([("mcp-session-id", session)], Json(json!({
            "jsonrpc":"2.0","id":1,"result":{"protocolVersion":"2025-06-18","_meta":{"dcc":{"instance_id":"dcc-fixture"}}}
        }))).into_response();
    }
    assert_eq!(headers["mcp-session-id"], session);
    assert_eq!(headers["mcp-protocol-version"], "2025-06-18");
    match data["method"].as_str().unwrap() {
        "notifications/initialized" => StatusCode::ACCEPTED.into_response(),
        "tools/call" => {
            calls.fetch_add(1, Ordering::SeqCst);
            assert_eq!(data["params"]["_meta"]["dcc"]["instance_id"], "dcc-fixture");
            assert_eq!(data["params"]["name"], "inspect");
            let result = json!({"jsonrpc":"2.0","id":2,"result":{
                "content":[{"type":"text","text":"hello test-node-grant fixture-mcp-session"}],
                "authorization":"fixture-sensitive","_meta":{"dcc":{"instance_id":"dcc-fixture"}}
            }});
            (
                [(header::CONTENT_TYPE, "text/event-stream")],
                format!("event: message\r\ndata: {result}\r\n\r\n"),
            )
                .into_response()
        }
        _ => StatusCode::BAD_REQUEST.into_response(),
    }
}

#[tokio::test]
async fn scoped_mcp_retains_auth_and_pins_instance_before_tool_call() {
    let mut f = Fixture::new("ssh:fixture");
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    f.node.binding.mcp_endpoint = Some(format!("http://{}/mcp", listener.local_addr().unwrap()));
    f.node.binding.dcc_instance_id = Some("dcc-fixture".into());
    f.node.mcp = Some(McpGrant {
        token_env: "FIXTURE_ONLY".into(),
        tools: vec!["inspect".into()],
    });
    let calls = Arc::new(AtomicUsize::new(0));
    let app = Router::new()
        .route("/mcp", post(mcp_handler))
        .with_state(calls.clone());
    let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    let state = f.state(Some(OWNER)).await;
    assert!(matches!(
        mcp::Forward::authorize(&state, &f.node, "unspecified"),
        Err(Fault::McpUnavailable)
    ));
    assert!(matches!(
        mcp::Forward::authorize(&state, &f.node, "dcc.ui-control__click"),
        Err(Fault::DesktopUnavailable)
    ));
    let bad = mcp::Forward::new(&f.node, "bad-fixture-grant".into()).unwrap();
    assert_eq!(
        bad.call("inspect", &json!({})).await.unwrap_err(),
        Fault::McpUnavailable
    );
    f.node.binding.dcc_instance_id = Some("wrong".into());
    let stale = mcp::Forward::new(&f.node, "test-node-grant".into()).unwrap();
    assert_eq!(
        stale.call("inspect", &json!({})).await.unwrap_err(),
        Fault::ExecutionNodeMismatch
    );
    assert_eq!(calls.load(Ordering::SeqCst), 0);
    f.node.binding.dcc_instance_id = Some("dcc-fixture".into());
    let forward = mcp::Forward::new(&f.node, "test-node-grant".into()).unwrap();
    let output = forward.call("inspect", &json!({})).await.unwrap();
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    assert!(output["content"][0]["text"]
        .as_str()
        .unwrap()
        .contains("hello"));
    for secret in [
        "test-node-grant",
        "fixture-mcp-session",
        "fixture-sensitive",
    ] {
        assert!(!output.to_string().contains(secret));
    }
    server.abort();
    let _ = server.await;
}
