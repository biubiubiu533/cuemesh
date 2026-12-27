use super::*;
use crate::{router, AppState};
use axum::body::{to_bytes, Body};
use axum::http::{header, Request as HttpRequest, StatusCode};
use config::{McpGrant, Node};
use cuemesh_core::Directory;
use cuemesh_manifest::ManifestSet;
use cuemesh_persist::{SqliteStore, Store};
use serde_json::json;
use std::path::Path;
use std::sync::Arc;
use tower::ServiceExt;
use uuid::Uuid;

mod boundaries;
mod grants;

const OWNER: &str = "fixture-only-node-owner";

fn git(cwd: &Path, args: &[&str]) -> String {
    let mut cmd = std::process::Command::new("git");
    #[cfg(windows)]
    {
        use std::os::windows::process::CommandExt;
        cmd.creation_flags(0x0800_0000);
    }
    let out = cmd
        .current_dir(cwd)
        .args([
            "-c",
            "user.name=Fixture",
            "-c",
            "user.email=fixture@example.invalid",
            "-c",
            "commit.gpgSign=false",
            "-c",
            "core.autocrlf=false",
        ])
        .args(args)
        .output()
        .unwrap();
    assert!(
        out.status.success(),
        "git {args:?}: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    String::from_utf8(out.stdout).unwrap().trim().into()
}

struct Fixture {
    temp: tempfile::TempDir,
    node: Node,
}

impl Fixture {
    fn new(target: &str) -> Self {
        let temp = tempfile::tempdir().unwrap();
        let checkout = temp.path().join("project with spaces");
        std::fs::create_dir(&checkout).unwrap();
        git(&checkout, &["init", "-q", "-b", "main"]);
        git(&checkout, &["config", "core.autocrlf", "false"]);
        std::fs::write(checkout.join("tracked.txt"), "clean\n").unwrap();
        git(&checkout, &["add", "."]);
        git(&checkout, &["commit", "-q", "-m", "fixture"]);
        std::fs::write(checkout.join("tracked.txt"), "private working copy\n").unwrap();
        let node = Node {
            binding: Binding {
                node_id: target.into(),
                instance_id: "test-worker".into(),
                runtime_version: VERSION.into(),
                repository: checkout.to_str().unwrap().into(),
                mcp_endpoint: None,
                dcc_instance_id: None,
            },
            ssh_config: None,
            sandbox_seed: None,
            mcp: None,
        };
        Self { temp, node }
    }

    fn dir(&self) -> &Path {
        self.temp.path()
    }

    fn registry(&self) {
        std::fs::write(
            self.dir().join("nodes.json"),
            json!({"nodes":[self.node]}).to_string(),
        )
        .unwrap();
    }

    async fn state(&self, token: Option<&str>) -> AppState {
        let store = Arc::new(SqliteStore::open(&self.dir().join("controller.db")).unwrap());
        store.migrate().await.unwrap();
        let directory = Directory::new(ManifestSet {
            files: vec![],
            team: Default::default(),
        });
        AppState::new(
            directory,
            store,
            "local",
            "127.0.0.1:0",
            token.map(str::to_owned),
        )
        .unwrap()
        .with_accounts_directory(self.dir().join("accounts"))
        .with_artifact_directory(self.dir().join("artifacts"))
        .with_personal_directory(self.dir().join("personal"))
        .with_execution_nodes_file(self.dir().join("nodes.json"))
    }

    async fn request(&self) -> Request {
        Request {
            admission: access::Admission::new(&self.state(Some(OWNER)).await, &self.node.binding)
                .unwrap(),
            binding: self.node.binding.clone(),
            protocol: PROTOCOL.into(),
            nonce: Uuid::new_v4().simple().to_string(),
            run_id: format!("node_{}", Uuid::new_v4().simple()),
            attempt: 1,
            workspace: None,
            operation_id: None,
            operation: Action::Prepare,
        }
    }

    fn check_original(&self) {
        let repo = Path::new(&self.node.binding.repository);
        assert_eq!(git(repo, &["status", "--short"]), "M tracked.txt");
        assert_eq!(git(repo, &["branch", "--show-current"]), "main");
        assert_eq!(
            std::fs::read_to_string(repo.join("tracked.txt")).unwrap(),
            "private working copy\n"
        );
        assert!(!repo.join("result.txt").exists());
    }
}

async fn http(
    app: &axum::Router,
    method: &str,
    path: &str,
    token: Option<&str>,
    body: Value,
) -> (StatusCode, Value) {
    let mut req = HttpRequest::builder()
        .method(method)
        .uri(path)
        .header(header::CONTENT_TYPE, "application/json");
    if let Some(token) = token {
        req = req.header(header::AUTHORIZATION, format!("Bearer {token}"));
    }
    let response = app
        .clone()
        .oneshot(req.body(Body::from(body.to_string())).unwrap())
        .await
        .unwrap();
    let status = response.status();
    let bytes = to_bytes(response.into_body(), 1_048_576).await.unwrap();
    let data = serde_json::from_slice(&bytes)
        .unwrap_or_else(|_| panic!("HTTP {status}: {}", String::from_utf8_lossy(&bytes)));
    (status, data)
}

fn dispatch_body(target: &str, args: Value, key: Option<&str>) -> Value {
    json!({"target_node":target, "execution_node":target, "mode":"execution",
        "goal":"fixture", "idempotency_key":key, "arguments":args})
}

async fn dispatch_local(app: &axum::Router, args: Value, key: Option<&str>) -> Value {
    let body = dispatch_body("local", args, key);
    let (_, result) = http(app, "POST", "/api/v1/mesh/dispatch", Some(OWNER), body).await;
    assert_eq!(result["local_fallback"], false);
    result
}

fn write_result() -> Vec<String> {
    #[cfg(windows)]
    let args = [
        "cmd.exe",
        "/d",
        "/c",
        "echo marker>>result.txt & echo token=fixture-hidden & echo ready",
    ];
    #[cfg(not(windows))]
    let args = [
        "sh",
        "-c",
        "echo marker >>result.txt; echo token=fixture-hidden; echo ready",
    ];
    args.into_iter().map(str::to_owned).collect()
}

#[tokio::test]
async fn real_mesh_route_pins_worktree_restarts_replays_and_defers_dirty_cleanup() {
    let f = Fixture::new("local");
    f.registry();
    let app = router(f.state(Some(OWNER)).await);
    let prepared = dispatch_local(&app, json!({"action":"prepare"}), Some("start")).await;
    assert_eq!(prepared["status"], "ready", "{prepared}");
    let run = prepared["task_id"].as_str().unwrap();
    let cwd = Path::new(prepared["output"]["workspace"]["cwd"].as_str().unwrap());
    assert_ne!(cwd, Path::new(&f.node.binding.repository));
    assert_eq!(
        std::fs::read_to_string(cwd.join("tracked.txt")).unwrap(),
        "clean\n"
    );
    let args = json!({"action":"command","run_id":run,"attempt":1,"argv":write_result()});
    let first = dispatch_local(&app, args.clone(), Some("cmd1")).await;
    assert_eq!(first["ok"], true, "{first}");
    let receipt = &first["output"]["command_receipt"];
    assert_eq!(receipt["exit_code"], 0);
    assert_eq!(receipt["execution_node"]["kind"], "local");
    assert!(receipt["output_summary"]
        .as_str()
        .unwrap()
        .contains("ready"));
    assert!(!first.to_string().contains("fixture-hidden"));
    drop(app);

    // Both the controller and worker databases are opened again. No live
    // object, command cache or subscription is required to recover the run.
    let state = f.state(Some(OWNER)).await;
    let app = router(state.clone());
    let again = dispatch_local(&app, json!({"action":"prepare"}), Some("start")).await;
    assert_eq!(again["task_id"], run);
    assert_eq!(
        again["output"]["workspace"],
        prepared["output"]["workspace"]
    );
    assert_eq!(again["output"]["command_receipt"], *receipt);
    let replayed = dispatch_local(&app, args, Some("cmd1")).await;
    assert_eq!(replayed["output"]["replayed"], true);
    let different = dispatch_local(
        &app,
        json!({"action":"command","run_id":run,
        "attempt":1,"argv":["invalid"]}),
        Some("cmd1"),
    )
    .await;
    assert_eq!(different["status"], "idempotency_conflict");
    let read = dispatch_local(
        &app,
        json!({"action":"read_file","run_id":run,
        "attempt":1,"path":"result.txt"}),
        None,
    )
    .await;
    assert_eq!(
        read["output"]["result"]["text"].as_str().unwrap().trim(),
        "marker"
    );
    let (status, commands) = http(
        &app,
        "GET",
        &format!("/api/v1/runs/{run}/commands?attempt=1"),
        Some(OWNER),
        Value::Null,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{commands}");
    assert_eq!(commands["capability"]["runtime"], PROTOCOL);
    assert_eq!(commands["commands"], json!([receipt]));
    let events = crate::command_receipts::load_run_events(
        state.store.as_ref(),
        prepared["session_id"].as_str().unwrap(),
        run,
    )
    .await
    .unwrap();
    assert!(events.iter().any(|ev| ev.event_type == "task.node.ready"));
    assert_eq!(
        events
            .iter()
            .filter(|ev| ev.event_type == "prompt.tool.completed")
            .count(),
        1
    );
    assert!(!json!(events).to_string().contains("fixture-hidden"));

    let finish = dispatch_local(
        &app,
        json!({"action":"finish","run_id":run,"attempt":1}),
        None,
    )
    .await;
    assert_eq!(finish["status"], "completed", "{finish}");
    assert!(finish["output"]["reclamation"]["deferred"].is_string());
    assert!(cwd.join("result.txt").is_file());
    std::fs::remove_file(cwd.join("result.txt")).unwrap();
    let reclaimed = dispatch_local(
        &app,
        json!({"action":"reclaim","run_id":run,"attempt":1}),
        None,
    )
    .await;
    assert_eq!(reclaimed["output"]["reclamation"], "removed", "{reclaimed}");
    assert!(!cwd.exists());
    let (_, run_view) = http(
        &app,
        "GET",
        &format!("/api/v1/runs/{run}"),
        Some(OWNER),
        Value::Null,
    )
    .await;
    assert_eq!(run_view["kind"], TASK_KIND);
    assert_eq!(run_view["workspace"], prepared["output"]["workspace"]);
    assert_eq!(
        run_view["context"]["worktree_reclamation"]["outcome"],
        "removed"
    );
    let stream = app
        .clone()
        .oneshot(
            HttpRequest::builder()
                .uri(format!("/api/v1/runs/{run}/events"))
                .header(header::AUTHORIZATION, format!("Bearer {OWNER}"))
                .header(
                    "Last-Event-ID",
                    commands["event_cursor"].as_i64().unwrap().to_string(),
                )
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(stream.status(), StatusCode::OK);
    let bytes = tokio::time::timeout(
        std::time::Duration::from_secs(30),
        to_bytes(stream.into_body(), 128 * 1024),
    )
    .await
    .unwrap()
    .unwrap();
    let stream = String::from_utf8(bytes.to_vec()).unwrap();
    assert!(
        stream.contains("task.node.completed") && stream.contains("removed"),
        "{stream}"
    );
    assert!(!stream.contains("prompt.tool.started"));
    let stopped = dispatch_local(
        &app,
        json!({"action":"command","run_id":run,
        "attempt":1,"argv":write_result()}),
        Some("new-command"),
    )
    .await;
    assert_eq!(stopped["status"], "run_stopped");
    f.check_original();
}

#[tokio::test]
async fn direct_owner_and_exact_bindings_required_before_transport() {
    let mut f = Fixture::new("ssh:fixture");
    // Even a broken admission guard cannot reach a user's SSH configuration.
    f.node.ssh_config = Some(f.dir().join("intentionally-missing-ssh-config"));
    f.registry();
    let body = dispatch_body("ssh:fixture", json!({"action":"prepare"}), Some("only"));
    let path = "/api/v1/mesh/dispatch";
    let anonymous = router(f.state(None).await);
    let (status, _) = http(&anonymous, "POST", path, None, body.clone()).await;
    assert_eq!(status, StatusCode::FORBIDDEN);
    let state = f.state(Some(OWNER)).await;
    let (_, token) = state
        .accounts
        .create_account("agent", None, Default::default(), false)
        .unwrap();
    let app = router(state.clone());
    let (status, _) = http(&app, "POST", path, Some(&token), body.clone()).await;
    assert_eq!(status, StatusCode::FORBIDDEN);
    let (_, roster) = http(&app, "GET", "/api/v1/mesh/nodes", Some(OWNER), Value::Null).await;
    assert!(roster["nodes"]
        .as_array()
        .unwrap()
        .iter()
        .any(|n| n["node_id"] == "ssh:fixture" && n["status"] == "degraded"));
    let (_, roster) = http(&app, "GET", "/api/v1/mesh/nodes", Some(&token), Value::Null).await;
    assert!(!roster.to_string().contains("ssh:fixture"));
    for (field, value, expected) in [
        ("expected_instance_id", "stale", "instance_changed"),
        ("execution_node", "local", "execution_node_mismatch"),
        ("runtime_version", "bad-version", "runtime_mismatch"),
        (
            "mcp_endpoint",
            "http://127.0.0.1:1/mcp",
            "execution_node_mismatch",
        ),
        ("dcc_instance_id", "wrong", "execution_node_mismatch"),
        ("workspace", "/tmp/wrong", "invalid_request"),
    ] {
        let mut altered = body.clone();
        altered[field] = json!(value);
        let (_, result) = http(&app, "POST", path, Some(OWNER), altered).await;
        assert_eq!(result["status"], expected, "{result}");
        assert_eq!(result["local_fallback"], false);
    }
    let req = serde_json::from_value(body.clone()).unwrap();
    let denied = crate::relay::mesh::dispatch_mesh_task(&state, "default", req).await;
    assert_eq!(denied.status, "denied");
    let (_, batch) = http(
        &app,
        "POST",
        "/api/v1/mesh/dispatch/batch",
        Some(OWNER),
        json!({"tasks":[body]}),
    )
    .await;
    assert_eq!(batch["results"][0]["status"], "denied");
    let (_, result) = http(
        &app,
        "POST",
        path,
        Some(OWNER),
        dispatch_body("ssh:fixture", json!({"action":"cua"}), None),
    )
    .await;
    assert_eq!(result["status"], "desktop_unavailable");
    assert!(state.store.list_tasks().await.unwrap().is_empty());
    assert!(!f.dir().join("node-state").exists());
    f.check_original();
}

#[tokio::test]
async fn worker_wire_rejects_stale_attempts_missing_workspace_and_wrong_runtime() {
    let f = Fixture::new("ssh:fixture");
    std::fs::write(
        f.dir().join("execution-worker.json"),
        json!(f.node).to_string(),
    )
    .unwrap();
    let mut req = f.request().await;
    let send = |request: Request| {
        let home = f.dir();
        async move {
            let data = worker::handle_bytes(home, &serde_json::to_vec(&request).unwrap(), None)
                .await
                .unwrap();
            serde_json::from_slice::<Response>(&data).unwrap()
        }
    };
    let mut stale = req.clone();
    stale.binding.runtime_version = "0.0.0".into();
    assert_eq!(
        send(stale).await.outcome.unwrap_err(),
        Fault::RuntimeMismatch
    );
    assert!(!f.dir().join("execution-workers").exists());
    let ready = send(req.clone()).await.outcome.unwrap();
    req.workspace = Some(ready.workspace.clone());
    req.operation = Action::Command {
        argv: write_result(),
        timeout_ms: 5000,
    };
    req.operation_id = Some("once".into());
    let mut stale = req.clone();
    stale.attempt += 1;
    assert_eq!(
        send(stale).await.outcome.unwrap_err(),
        Fault::AttemptMismatch
    );
    let mut stale = req.clone();
    stale.workspace.as_mut().unwrap().cwd = f.node.binding.repository.clone();
    assert_eq!(
        send(stale).await.outcome.unwrap_err(),
        Fault::WorkspaceUnavailable
    );
    let mut stale = req.clone();
    stale.binding.instance_id = "replacement".into();
    assert_eq!(
        send(stale).await.outcome.unwrap_err(),
        Fault::InstanceChanged
    );
    let result = send(req.clone()).await.outcome.unwrap();
    transport::validate_snapshot(&req, &result).unwrap();
    assert_eq!(
        result.receipt.unwrap().execution_node.id.as_deref(),
        Some("ssh:fixture")
    );
    let repeated = send(req.clone()).await.outcome.unwrap();
    assert!(repeated.replayed);
    let mut forged = repeated.clone();
    forged.receipt.as_mut().unwrap().execution_node =
        crate::command_receipts::ExecutionNode::local();
    assert_eq!(
        transport::validate_snapshot(&req, &forged),
        Err(Fault::NodeContractMismatch)
    );
    assert_eq!(
        std::fs::read_to_string(Path::new(&ready.workspace.cwd).join("result.txt"))
            .unwrap()
            .trim(),
        "marker"
    );
    f.check_original();
}
