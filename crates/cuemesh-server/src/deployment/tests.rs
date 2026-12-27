//! Router-to-store and real child-process contracts. Only the external
//! runtime and MCP provider are fixtures; no user config or login is used.
use super::*;
use axum::body::{to_bytes, Body};
use cuemesh_manifest::ManifestSet;
use cuemesh_persist::SqliteStore;
use std::fs;
use std::path::{Path as FsPath, PathBuf};
use tempfile::TempDir;
use tower::ServiceExt;

const OWNER: &str = "fixture-owner";

mod attempts;
mod devices;
mod homes;
mod resources;

const PEER: &str = include_str!("tests/peer.cjs");

struct Fixture {
    root: TempDir,
    state: AppState,
    app: Router,
    policy: PathBuf,
}

impl Fixture {
    async fn new(policy: &str) -> Self {
        Self::with_server(policy, None).await
    }

    async fn with_server(policy: &str, endpoint: Option<&str>) -> Self {
        let root = tempfile::tempdir().unwrap();
        let dir = root.path().join("manifests");
        fs::create_dir(&dir).unwrap();
        let peer = dir.join("runtime.cjs");
        fs::write(&peer, PEER).unwrap();
        let catalog = endpoint
            .map(|endpoint| {
                json!([{
                    "id":"fixture-reader", "endpoint": endpoint, "transport":"streamable-http"
                }])
            })
            .unwrap_or(json!([]));
        let bindings = endpoint
            .map(|_| json!([{"ref":"fixture-reader","enabled":true}]))
            .unwrap_or(json!([]));
        let manifest = json!({
            "apiVersion":"cuemesh.dev/v1","kind":"Team","metadata":{"name":"contract-fixture"},
            "catalogs":{"mcpServers":catalog},
            "agents":[
                {"id":"worker","type":"generic",
                    "entrypoints":{"acp":{"command":["node",peer],"cwd":dir,
                        "env":{"HOME":dir,"USERPROFILE":dir,"CODEX_HOME":dir,"CLAUDE_CONFIG_DIR":dir,
                               "FIXTURE_HOST_ONLY":"private"}}},
                    "capabilities":{"sessions":"supported","acp":"supported","mcp":"supported"},
                    "mcpServers":{"items":bindings}},
                {"id":"native","type":"claude",
                    "entrypoints":{"acp":{"protocol":"claude-cli","command":["node",peer,"--fixture-claude"]}},
                    "capabilities":{"sessions":"supported","acp":"supported"}},
                {"id":"catalog","type":"generic",
                    "entrypoints":{"acp":{"protocol":"codex-app-server","command":["node",peer],
                                           "codex_home":dir,"env":{"CODEX_HOME":dir}}},
                    "capabilities":{"sessions":"supported","acp":"supported"}},
            ]
        });
        fs::write(dir.join("team.cuemesh.yaml"), manifest.to_string()).unwrap();
        let policy_file = root.path().join("access.yaml");
        fs::write(&policy_file, policy).unwrap();
        let state = Self::build(root.path()).await;
        let app = router(state.clone());
        Self {
            root,
            state,
            app,
            policy: policy_file,
        }
    }

    async fn build(root: &FsPath) -> AppState {
        let manifests = root.join("manifests");
        let store = Arc::new(SqliteStore::open(&root.join("state.db")).unwrap());
        store.migrate().await.unwrap();
        AppState::new(
            Directory::new(ManifestSet::load(&manifests).unwrap()),
            store,
            "local",
            "127.0.0.1:0",
            Some(OWNER.into()),
        )
        .unwrap()
        .with_manifest_directory(manifests)
        .with_accounts_directory(root.join("accounts"))
        .with_personal_directory(root.join("personal"))
        .with_runtimes_directory(root.join("runtimes"))
        .with_artifact_directory(root.join("artifacts"))
        .with_isolation_root(root.join("isolated"))
        .unwrap()
        .with_resource_policy(root.join("access.yaml"))
        .unwrap()
    }

    async fn account(&self, id: &str) -> (String, AppState) {
        let (_, token) = self
            .state
            .accounts
            .create_account(id, None, Default::default(), false)
            .unwrap();
        let scoped = self.state.for_account_id(id).await.unwrap();
        (token, scoped)
    }
}

async fn raw(app: &Router, method: &str, path: &str, auth: &str, payload: Value) -> Response {
    let mut builder = Request::builder().method(method).uri(path);
    builder = if auth.starts_with("cuemesh-mobile=") {
        builder.header(header::COOKIE, auth)
    } else {
        builder.header(header::AUTHORIZATION, format!("Bearer {auth}"))
    };
    let body = if payload.is_null() {
        Body::empty()
    } else {
        builder = builder.header(header::CONTENT_TYPE, "application/json");
        Body::from(payload.to_string())
    };
    app.clone()
        .oneshot(builder.body(body).unwrap())
        .await
        .unwrap()
}

async fn request(
    app: &Router,
    method: &str,
    path: &str,
    auth: &str,
    payload: Value,
    expected: StatusCode,
) -> Value {
    let response = raw(app, method, path, auth, payload).await;
    let status = response.status();
    let bytes = to_bytes(response.into_body(), 2 * 1024 * 1024)
        .await
        .unwrap();
    assert_eq!(
        status,
        expected,
        "{method} {path} {}",
        String::from_utf8_lossy(&bytes)
    );
    serde_json::from_slice(&bytes).unwrap_or(Value::Null)
}

async fn create(app: &Router, token: &str, agent: &str) -> String {
    request(
        app,
        "POST",
        "/api/v1/sessions",
        token,
        json!({"agent_id":agent}),
        StatusCode::CREATED,
    )
    .await["id"]
        .as_str()
        .unwrap()
        .to_owned()
}

async fn queue(app: &Router, token: &str, session: &str) -> Value {
    request(
        app,
        "POST",
        &format!("/api/v1/sessions/{session}/runs"),
        token,
        json!({"content":"fixture","context":{"kind":"other","app":"fixture","task_class":"other",
            "deployment_contract":{"deployment_mode":"forged","execution_node":"ssh:forged"}}}),
        StatusCode::ACCEPTED,
    )
    .await
}

async fn execute(state: &AppState, id: &str) {
    let task = state
        .store
        .claim_next_task(&now(), &timestamp_after_seconds(300), "fixture")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(task.id, id);
    conversations::execute_task(state, task).await;
}

async fn run(app: &Router, token: &str, id: &str) -> Value {
    request(
        app,
        "GET",
        &format!("/api/v1/runs/{id}"),
        token,
        Value::Null,
        StatusCode::OK,
    )
    .await
}
