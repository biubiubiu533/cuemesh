use super::*;
use cuemesh_persist::SqliteStore;
use std::{fs, path::PathBuf, process::Command as Process};

mod isolated_projects;
mod project_contract;

struct Fixture {
    state: AppState,
    scope: Scope,
    repo: PathBuf,
    project_id: String,
    dir: tempfile::TempDir,
}

fn git(repo: &FsPath, args: &[&str]) {
    let mut command = Process::new("git");
    command.current_dir(repo).args(args);
    #[cfg(windows)]
    {
        use std::os::windows::process::CommandExt;
        command.creation_flags(0x0800_0000);
    }
    let result = command.output().unwrap();
    assert!(
        result.status.success(),
        "git {args:?}: {}",
        String::from_utf8_lossy(&result.stderr)
    );
}

async fn open(root: &FsPath) -> AppState {
    let manifests = root.join("manifests");
    let directory = Directory::new(cuemesh_manifest::ManifestSet::load(&manifests).unwrap());
    let store = Arc::new(SqliteStore::open(&root.join("state.db")).unwrap());
    store.migrate().await.unwrap();
    AppState::new(directory, store, "local", "127.0.0.1:0", None)
        .unwrap()
        .with_personal_directory(root.join("personal"))
        .with_artifact_directory(root.join("artifacts"))
        .with_manifest_directory(manifests)
}

async fn claim(state: &AppState) -> TaskRecord {
    state
        .store
        .claim_next_task(&now(), &timestamp_after_seconds(1200), "local-worker")
        .await
        .unwrap()
        .unwrap()
}

fn scope(state: &AppState, task: &TaskRecord) -> Scope {
    Scope {
        state: state.clone(),
        agent: task.agent_id.clone(),
        run: task.id.clone(),
        session_id: task.session_id.clone(),
        lease_generation: task.lease_generation,
        active: Arc::new(AtomicBool::new(true)),
        session_meta: Arc::new(std::sync::Mutex::new(SessionMeta::default())),
    }
}

async fn live_turn(state: &AppState, session: &SessionRecord) -> Scope {
    scope(state, &claim_live_turn(state, session).await)
}

async fn claim_live_turn(state: &AppState, session: &SessionRecord) -> TaskRecord {
    let mut request = prompt_request("private original conversation", "live", None);
    request.context = Some(json!({
        "kind":"voice","app":"live_voice","attrs":{"input_modality":"voice_live_call","call_id":"original-call"}
    }));
    let entry = &state.directory.agent("buddy").unwrap().entrypoints["acp"];
    request.options.permission_mode = Some(
        if session_runtime::managed_stdio(entry) {
            "workspace-write"
        } else {
            "read-only"
        }
        .into(),
    );
    let original = enqueue_turn(state, session, request).await.unwrap();
    let task = claim(state).await;
    assert_eq!(task.id, original.id);
    task
}

impl Fixture {
    async fn new() -> Self {
        Self::with_protocol(None).await
    }

    async fn with_protocol(protocol: Option<&str>) -> Self {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        let manifests = root.join("manifests");
        fs::create_dir(&manifests).unwrap();
        let repo = root.join("selected project");
        fs::create_dir(&repo).unwrap();
        let peer = root.join("peer.cjs");
        fs::write(&peer, include_str!("peer.cjs")).unwrap();
        let mut entry = json!({"command":["node",peer],"cwd":root});
        if let Some(protocol) = protocol {
            entry["protocol"] = json!(protocol);
        }
        fs::write(
            manifests.join("cuemesh.json"),
            json!({
                "apiVersion":"cuemesh.dev/v1","kind":"Team","metadata":{"name":"coding-test"},
                "agents":[{"id":"buddy","type":"generic","entrypoints":{
                    "acp":entry
                }}]
            })
            .to_string(),
        )
        .unwrap();
        let state = open(root).await;
        let session = open_session_for_agent(&state, "buddy").await.unwrap();
        let scope = live_turn(&state, &session).await;
        let registered = create_project_tool(&scope, json!({"name":"Selected","path":repo}))
            .await
            .unwrap();
        let project_id = registered["project"]["id"].as_str().unwrap().to_owned();
        Self {
            state,
            scope,
            repo,
            project_id,
            dir,
        }
    }

    fn request(&self) -> Value {
        json!({
            "project_id": self.project_id, "thread":{"title":"Implement export"},
            "task":"Add an export command", "allowed_context":["Approved specification","token=example-secret"],
            "idempotency_key":"export-v1"
        })
    }

    fn init_repo(&self) {
        git(&self.repo, &["init", "-q"]);
        fs::write(self.repo.join("README.md"), "original").unwrap();
        git(&self.repo, &["add", "README.md"]);
        git(
            &self.repo,
            &[
                "-c",
                "user.name=Fixture",
                "-c",
                "user.email=fixture@example.invalid",
                "-c",
                "commit.gpgsign=false",
                "commit",
                "-qm",
                "initial",
            ],
        );
    }

    async fn summaries(&self) -> Vec<MessageRecord> {
        self.state
            .store
            .list_messages(self.scope.session_id.as_deref().unwrap())
            .await
            .unwrap()
    }
}

async fn call(conn: &Connection, name: &str, input: Value) -> Value {
    let response: Value = reqwest::Client::builder()
        .no_proxy()
        .build()
        .unwrap()
        .post(&conn.url)
        .json(&json!({"jsonrpc":"2.0","id":1,"method":"tools/call",
            "params":{"name":name,"arguments":input}}))
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(response["result"]["isError"], false, "{response}");
    serde_json::from_str(response["result"]["content"][0]["text"].as_str().unwrap()).unwrap()
}

async fn connect(state: &AppState, run: &str) -> Connection {
    let task = state.store.get_task(run).await.unwrap().unwrap();
    let entry = &state.directory.agent(&task.agent_id).unwrap().entrypoints["acp"];
    Connection::open(state, &task, entry)
        .await
        .unwrap()
        .unwrap()
}

#[tokio::test]
async fn concurrent_mcp_delivery_and_reconnect_share_one_thread_and_run() {
    let f = Fixture::new().await;
    let selected = create_project_tool(&f.scope, json!({"name":"Another","select":true}))
        .await
        .unwrap();
    let conn = connect(&f.state, &f.scope.run).await;
    let (a, b) = tokio::join!(
        call(&conn, "start_coding_thread", f.request()),
        call(&conn, "start_coding_thread", f.request())
    );
    assert_ne!(a["deduplicated"], b["deduplicated"]);
    assert_eq!(a["runId"], b["runId"]);
    assert_eq!(a["sessionId"], b["sessionId"]);
    assert_eq!(a["status"], "queued");
    let events = f
        .state
        .store
        .event_page(f.scope.session_id.as_deref().unwrap(), None, 0)
        .await
        .unwrap();
    let queued: Vec<_> = events
        .iter()
        .filter(|e| e.event_type == "coding.queued")
        .collect();
    assert_eq!(queued.len(), 1);
    assert_eq!(queued[0].data["run_id"], a["runId"]);
    assert_eq!(queued[0].data["session_id"], a["sessionId"]);
    assert_eq!(queued[0].data["title"], "Implement export");
    assert!(!queued[0]
        .data
        .to_string()
        .contains("Approved specification"));
    assert_ne!(a["sessionId"], f.scope.session_id.as_deref().unwrap());
    let child = f
        .state
        .store
        .get_task(a["runId"].as_str().unwrap())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(child.execution_dir.as_deref(), f.repo.to_str());
    assert_eq!(child.thread_id, child.session_id);
    assert!(child.prompt.contains("Approved specification"));
    assert!(!child.prompt.contains("example-secret"));
    assert!(!child.prompt.contains("private original"));
    assert!(!child
        .context
        .as_ref()
        .unwrap()
        .to_string()
        .contains("original-call"));
    let parent = f.state.store.get_task(&f.scope.run).await.unwrap().unwrap();
    assert_eq!(parent.status, "running");
    assert_eq!(parent.context.unwrap()["attrs"]["call_id"], "original-call");
    assert_eq!(
        f.state
            .store
            .run_children(&f.scope.run)
            .await
            .unwrap()
            .len(),
        1
    );
    assert_eq!(f.state.store.list_sessions().await.unwrap().len(), 2);
    assert!(f.state.surface_bridge.history_snapshot().await.is_empty());
    assert_eq!(
        list_projects_tool(&f.scope, json!({})).await.unwrap()["activeProjectId"],
        selected["project"]["id"]
    );
    drop(conn);

    let fresh = open(f.dir.path()).await;
    let next = connect(&fresh, &f.scope.run).await;
    let replay = call(&next, "start_coding_thread", f.request()).await;
    assert_eq!(replay["runId"], a["runId"]);
    assert_eq!(replay["deduplicated"], true);
    assert_eq!(fresh.store.list_tasks().await.unwrap().len(), 2);
    let mut changed = f.request();
    changed["allowed_context"] = json!([]);
    assert!(start(&f.scope, changed).await.is_err());
    request_cancel(&fresh, &f.scope.run).await.unwrap();
    let child = fresh.store.get_task(&child.id).await.unwrap().unwrap();
    assert_eq!(child.status, "queued");
    assert!(start(&f.scope, f.request()).await.is_err());
}

#[tokio::test]
async fn empty_thread_from_create_thread_is_consumed_once_and_cancellation_is_scoped() {
    let f = Fixture::new().await;
    let other = open_session_for_agent(&f.state, "buddy").await.unwrap();
    let outsider = live_turn(&f.state, &other).await;
    let empty = create_thread_tool(&f.scope, json!({"title":"Ready","project_dir":f.repo}))
        .await
        .unwrap();
    let mut input = f.request();
    input["thread"] = json!({"session_id":empty["sessionId"]});
    let started = start(&f.scope, input.clone()).await.unwrap();
    assert_eq!(started["sessionId"], empty["sessionId"]);
    let id = json!({"run_id":started["runId"]});
    input["idempotency_key"] = json!("other-intent");
    assert!(start(&f.scope, input).await.is_err());
    for cancel in [true, false] {
        assert!(track(&outsider, id.clone(), cancel).await.is_err());
        assert!(track(&f.scope, json!({"run_id":f.scope.run}), cancel)
            .await
            .is_err());
    }
    let cancelled = track(&f.scope, id.clone(), true).await.unwrap();
    assert_eq!(cancelled["status"], "cancelled");
    assert_eq!(cancelled, track(&f.scope, id, true).await.unwrap());
    assert_eq!(f.summaries().await.len(), 1);
    assert!(f
        .state
        .store
        .list_messages(&other.id)
        .await
        .unwrap()
        .is_empty());
    assert_eq!(
        f.state
            .store
            .get_task(&f.scope.run)
            .await
            .unwrap()
            .unwrap()
            .status,
        "running"
    );
}

#[tokio::test]
async fn parallel_runs_use_separate_worktrees_and_report_once_through_normal_history() {
    let f = Fixture::new().await;
    f.init_repo();
    let first = start(&f.scope, f.request()).await.unwrap();
    let mut second_request = f.request();
    second_request["idempotency_key"] = json!("second-feature");
    let second = start(&f.scope, second_request).await.unwrap();
    assert_ne!(first["sessionId"], second["sessionId"]);
    let (one, two) = (claim(&f.state).await, claim(&f.state).await);
    assert_ne!(one.session_id, two.session_id);
    tokio::join!(
        execute_task(&f.state, one.clone()),
        execute_task(&f.state, two.clone())
    );
    let mut paths = Vec::new();
    for task in [&one, &two] {
        let id = json!({"run_id":task.id});
        let status = track(&f.scope, id.clone(), false).await.unwrap();
        assert_eq!(status["status"], "completed", "{status}");
        assert_eq!(status["workspace"]["mode"], "worktree");
        let summary = status["summary"].as_str().unwrap();
        assert!(summary.contains("Implement export"));
        assert!(summary.contains("Export command added"), "{summary}");
        assert!(!summary.contains("masked-by-server"));
        let cwd = PathBuf::from(status["workspace"]["cwd"].as_str().unwrap());
        let prompt = fs::read_to_string(cwd.join("export.txt")).unwrap();
        assert!(prompt.contains("Approved specification"));
        assert!(!prompt.contains("example-secret"));
        assert!(!prompt.contains("private original"));
        paths.push(cwd);
        assert_eq!(track(&f.scope, id, true).await.unwrap(), status);
        // A stale completion must not emit another message or overwrite the result.
        let mut stale = task.clone();
        stale.status = "failed".into();
        stale.updated_at = now();
        stale.completed_at = Some(stale.updated_at.clone());
        assert!(!f
            .state
            .store
            .finish_claimed_task(&stale, None, None)
            .await
            .unwrap());
    }
    assert_ne!(paths[0], paths[1]);
    assert!(!f.repo.join("export.txt").exists());
    assert!(!f.dir.path().join("export.txt").exists());
    let messages = f.summaries().await;
    assert_eq!(messages.len(), 2);
    let events = f
        .state
        .store
        .event_page(f.scope.session_id.as_deref().unwrap(), None, 0)
        .await
        .unwrap();
    assert_eq!(
        events
            .iter()
            .filter(|e| e.event_type == "message.created")
            .count(),
        2
    );
    assert_eq!(f.state.store.list_tasks().await.unwrap().len(), 3);
    assert_eq!(
        f.state
            .store
            .get_task(&f.scope.run)
            .await
            .unwrap()
            .unwrap()
            .status,
        "running"
    );
}

#[tokio::test]
async fn lost_project_after_creation_fails_closed_and_the_failure_replays() {
    let f = Fixture::new().await;
    let first = start(&f.scope, f.request()).await.unwrap();
    let child = claim(&f.state).await;
    fs::remove_dir(&f.repo).unwrap();
    execute_task(&f.state, child.clone()).await;
    let fresh = open(f.dir.path()).await;
    let conn = connect(&fresh, &f.scope.run).await;
    let replay = call(&conn, "start_coding_thread", f.request()).await;
    assert_eq!(replay["deduplicated"], true);
    assert_eq!(replay["sessionId"], first["sessionId"]);
    assert_eq!(replay["runId"], child.id);
    assert_eq!(replay["status"], "failed", "{replay}");
    assert_eq!(replay["workspace"]["mode"], "blocked");
    assert!(replay["summary"]
        .as_str()
        .unwrap()
        .contains("selected project"));
    assert_eq!(f.summaries().await.len(), 1);
    assert!(fresh
        .store
        .list_messages(child.session_id.as_deref().unwrap())
        .await
        .unwrap()
        .is_empty());
    assert!(!f.dir.path().join("export.txt").exists());
    assert_eq!(fresh.store.list_tasks().await.unwrap().len(), 2);
}

#[tokio::test]
async fn malformed_scope_private_context_and_forged_sources_never_create_work() {
    let f = Fixture::new().await;
    let mut requests = Vec::new();
    for field in [
        "project_id",
        "task",
        "allowed_context",
        "thread",
        "idempotency_key",
    ] {
        let mut input = f.request();
        input.as_object_mut().unwrap().remove(field);
        requests.push(input);
    }
    for (field, value) in [
        ("project_id", json!("Selected")),
        ("project_id", json!(f.repo)),
        (
            "thread",
            json!({"title":"ambiguous","session_id":"another"}),
        ),
        ("thread", json!({"title":"  "})),
        ("thread", json!({"session_id":f.scope.session_id})),
        ("task", json!(" ")),
        (
            "allowed_context",
            json!({"kind":"dcc","attrs":{"gateway_session":"forged"}}),
        ),
        ("allowed_context", json!(["z".repeat(8193)])),
        ("permission_mode", json!("auto")),
        ("agent_id", json!("other")),
    ] {
        let mut input = f.request();
        input[field] = value;
        requests.push(input);
    }
    for input in requests {
        assert!(
            start(&f.scope, input.clone()).await.is_err(),
            "accepted {input}"
        );
    }
    let mut stale = f.scope.clone();
    stale.lease_generation += 1;
    assert!(start(&stale, f.request()).await.is_err());
    let session = ensure_session(&f.state, f.scope.session_id.as_deref().unwrap())
        .await
        .unwrap();
    assert!(
        enqueue_prompt(&f.state, &session, "spoofed", ledger::SOURCE, None)
            .await
            .is_err()
    );

    let root = workspace_root(&f.state, "buddy");
    let mut store = load_projects_store(&root).unwrap();
    store.projects.push(store.projects[0].clone());
    save_projects_store(&root, &store).unwrap();
    assert!(start(&f.scope, f.request()).await.is_err());
    assert_eq!(f.state.store.list_sessions().await.unwrap().len(), 1);
    assert_eq!(f.state.store.list_tasks().await.unwrap().len(), 1);
    assert!(f.summaries().await.is_empty());
}

#[tokio::test]
async fn uncertain_dispatch_on_restart_is_reported_without_a_second_attempt() {
    let f = Fixture::new().await;
    let first = start(&f.scope, f.request()).await.unwrap();
    // The original turn returned its receipt normally. Only the independent
    // run loses its worker after the provider dispatch boundary.
    let mut parent = f.state.store.get_task(&f.scope.run).await.unwrap().unwrap();
    parent.status = "completed".into();
    parent.updated_at = now();
    parent.completed_at = Some(parent.updated_at.clone());
    assert!(f
        .state
        .store
        .finish_claimed_task(&parent, None, None)
        .await
        .unwrap());
    let task = claim(&f.state).await;
    let message = message_record(task.session_id.as_deref().unwrap(), "user", &task.prompt);
    assert!(f
        .state
        .store
        .start_prompt_attempt(&task, &message)
        .await
        .unwrap());
    let fresh = open(f.dir.path()).await;
    fresh
        .store
        .recover_running_tasks(&timestamp_after_seconds(1300))
        .await
        .unwrap();
    fresh
        .store
        .recover_running_tasks(&timestamp_after_seconds(1350))
        .await
        .unwrap();
    let origin = ensure_session(&fresh, f.scope.session_id.as_deref().unwrap())
        .await
        .unwrap();
    let later = live_turn(&fresh, &origin).await;
    let replay = start(&later, f.request()).await.unwrap();
    assert_eq!(replay["runId"], first["runId"]);
    assert_eq!(replay["status"], "failed");
    assert_eq!(replay["needsReconciliation"], true);
    assert!(replay["summary"].as_str().unwrap().contains("unconfirmed"));
    assert_eq!(f.summaries().await.len(), 1);
    assert_eq!(
        fresh
            .store
            .get_task(&task.id)
            .await
            .unwrap()
            .unwrap()
            .attempts,
        1
    );
}

#[tokio::test]
async fn a_nested_project_cannot_expand_access_to_the_surrounding_checkout() {
    let f = Fixture::with_protocol(Some("codex-app-server")).await;
    f.init_repo();
    let nested = f.repo.join("subproject");
    fs::create_dir(&nested).unwrap();
    let project = create_project_tool(
        &f.scope,
        json!({"name":"Nested","path":nested,"select":true}),
    )
    .await
    .unwrap();
    let mut input = f.request();
    input["project_id"] = project["project"]["id"].clone();
    start(&f.scope, input).await.unwrap();
    let child = claim(&f.state).await;
    let entry = &f.state.directory.agent("buddy").unwrap().entrypoints["acp"];
    let child_error = task_workspace::prepare(&f.state, &child, entry)
        .await
        .unwrap_err();
    assert!(child_error.to_string().contains("repository root"));
    let origin = open_session_for_agent(&f.state, "buddy").await.unwrap();
    let call = live_turn(&f.state, &origin).await;
    let task = f.state.store.get_task(&call.run).await.unwrap().unwrap();
    assert_eq!(task.execution_dir.as_deref(), nested.to_str());
    let caller_error = task_workspace::prepare(&f.state, &task, entry)
        .await
        .unwrap_err();
    assert!(caller_error.to_string().contains("repository root"));
    assert!(!task_workspace::worktree_root(&f.state).exists());
}

#[tokio::test]
async fn selected_project_live_turn_can_dispatch_before_it_finishes() {
    let f = Fixture::with_protocol(Some("codex-app-server")).await;
    f.init_repo();
    select_project_tool(&f.scope, json!({"id":f.project_id}))
        .await
        .unwrap();
    let origin = open_session_for_agent(&f.state, "buddy").await.unwrap();
    // Execute the actual claim, including its private deployment admission.
    let parent = claim_live_turn(&f.state, &origin).await;
    let call = scope(&f.state, &parent);
    assert_eq!(parent.execution_dir.as_deref(), f.repo.to_str());
    execute_task(&f.state, parent.clone()).await;
    let completed = f.state.store.get_task(&call.run).await.unwrap().unwrap();
    assert_eq!(completed.status, "completed", "{:?}", completed.last_error);
    let result: Value =
        serde_json::from_str(&run_output(&f.state, &completed).await.unwrap().unwrap()).unwrap();
    assert_eq!(result["status"], "queued");
    assert_eq!(result["projectId"], f.project_id);
    let child = claim(&f.state).await;
    assert_eq!(result["runId"], child.id);
    assert_ne!(result["sessionId"], origin.id);
    execute_task(&f.state, child.clone()).await;
    let done = f.state.store.get_task(&child.id).await.unwrap().unwrap();
    assert_eq!(done.status, "completed", "{:?}", done.last_error);
    assert_ne!(
        completed.context.unwrap()["workspace"]["cwd"],
        done.context.unwrap()["workspace"]["cwd"]
    );
    let messages = f.state.store.list_messages(&origin.id).await.unwrap();
    assert_eq!(messages.len(), 3);
    assert_eq!(messages[2].id, ledger::summary_id(&child.id));
    assert!(f.state.surface_bridge.history_snapshot().await.is_empty());
}

#[tokio::test]
async fn native_adapters_receive_the_private_directory_and_inherited_restrictions() {
    for protocol in ["codex-app-server", "claude-cli"] {
        let f = Fixture::with_protocol(Some(protocol)).await;
        f.init_repo();
        let conn = connect(&f.state, &f.scope.run).await;
        let started = call(&conn, "start_coding_thread", f.request()).await;
        let child = claim(&f.state).await;
        let entry = &f.state.directory.agent("buddy").unwrap().entrypoints["acp"];
        assert!(Connection::open(&f.state, &child, entry)
            .await
            .unwrap()
            .is_none());
        execute_task(&f.state, child.clone()).await;
        let status = call(&conn, "get_coding_run", json!({"run_id":started["runId"]})).await;
        assert_eq!(status["status"], "completed", "{protocol} {status}");
        let output = run_output(&f.state, &child).await.unwrap().unwrap();
        let observed: Value = serde_json::from_str(&output).unwrap();
        assert!(
            task_workspace::verify_native_workspace(
                f.state.store.as_ref(),
                &child,
                f.repo.to_str(),
                false
            )
            .await
            .is_err(),
            "never accept the original checkout as the isolated cwd"
        );
        assert!(worktree_reclaim::same_path(
            FsPath::new(observed["cwd"].as_str().unwrap()),
            FsPath::new(status["workspace"]["cwd"].as_str().unwrap())
        ));
        assert_eq!(observed["private"], false);
        if protocol == "codex-app-server" {
            assert!(worktree_reclaim::same_path(
                FsPath::new(observed["processCwd"].as_str().unwrap()),
                FsPath::new(status["workspace"]["cwd"].as_str().unwrap()),
            ));
            assert_eq!(observed["sandbox"], "read-only");
            assert_eq!(observed["approval"], "on-request");
        } else {
            assert_eq!(observed["permission"], "plan");
        }
        assert_eq!(f.summaries().await.len(), 1);
    }
}

#[tokio::test]
async fn a_running_child_keeps_its_own_approval_until_explicit_cancellation() {
    let f = Fixture::new().await;
    let first = start(&f.scope, f.request()).await.unwrap();
    let mut child = claim(&f.state).await;
    let id = json!({"run_id":first["runId"]});
    let privacy = stream_privacy::Stream::new(&f.state);
    {
        let sink = DeltaSink {
            store: f.state.store.as_ref(),
            task: &child,
            approvals: &f.state.pending_run_approvals,
            media: None,
            privacy: &privacy,
            receipts: None,
        };
        let params = json!({"title":"Approve export?", "options":[
            {"optionId":"allow","kind":"allow_once","name":"Allow once"},
            {"optionId":"reject","kind":"reject_once","name":"Reject"}
        ]});
        let approval = run_approvals::request_acp_permission(sink, &params, None);
        tokio::pin!(approval);
        assert!(futures_util::poll!(&mut approval).is_pending());
        let pending = track(&f.scope, id.clone(), false).await.unwrap();
        assert_eq!(pending["pendingApprovalIds"].as_array().unwrap().len(), 1);
        assert!(f
            .state
            .pending_run_approvals
            .for_session(f.scope.session_id.as_deref().unwrap())
            .await
            .is_empty());
        let card = f
            .state
            .pending_run_approvals
            .peek_for_call(child.session_id.as_deref().unwrap(), None)
            .await
            .unwrap();
        assert!(card.bound_call.is_none());
        assert!(
            track(&f.scope, json!({"run_id":child.id,"approve":true}), false)
                .await
                .is_err()
        );
        let cancelled = track(&f.scope, id.clone(), true).await.unwrap();
        assert_eq!(cancelled["status"], "cancel_requested");
        assert_eq!(cancelled["pendingApprovalIds"], json!([]));
        assert!(approval.await.is_err());
    }
    // A concurrent success must lose to the durable cancellation decision.
    child.status = "completed".into();
    child.updated_at = now();
    child.completed_at = Some(child.updated_at.clone());
    assert!(f
        .state
        .store
        .finish_claimed_task(&child, None, None)
        .await
        .unwrap());
    let final_status = track(&f.scope, id, false).await.unwrap();
    assert_eq!(final_status["status"], "cancelled");
    assert!(final_status["summary"]
        .as_str()
        .unwrap()
        .contains("cancelled"));
    assert_eq!(f.summaries().await.len(), 1);
}

#[tokio::test]
async fn a_queued_run_cannot_outlive_the_originating_grant_or_target_binding() {
    for change in ["revoked", "archived", "moved"] {
        let f = Fixture::new().await;
        let started = start(&f.scope, f.request()).await.unwrap();
        let origin = f.scope.session_id.as_deref().unwrap();
        let child = ensure_session(&f.state, started["sessionId"].as_str().unwrap())
            .await
            .unwrap();
        if change == "revoked" {
            let policy = json!({"policy":{
                "session_id":origin,"account_id":f.state.account_id,"revision":1,
                "sync_state":"revoked","provider":"generic-acp","revoked":true,
                "proven_callable":false,"updated_at":now()
            }});
            f.state
                .store
                .replace_settings(&runtime_policy::policy_key(origin), 0, policy)
                .await
                .unwrap();
            assert!(start(&f.scope, f.request()).await.is_err());
        } else {
            let update = UpdateSessionRequest {
                archived: (change == "archived").then_some(true),
                project_dir: (change == "moved")
                    .then(|| f.dir.path().to_string_lossy().into_owned()),
                ..Default::default()
            };
            apply_session_meta_patch(&f.state, &child, update)
                .await
                .unwrap();
        }
        let task = claim(&f.state).await;
        execute_task(&f.state, task.clone()).await;
        let failed = f.state.store.get_task(&task.id).await.unwrap().unwrap();
        assert_eq!(failed.status, "failed", "{change}");
        let failure = failed.last_error.unwrap();
        assert!(
            failure.contains(if change == "revoked" {
                "revoked"
            } else {
                "target"
            }),
            "{failure}"
        );
        assert_eq!(f.summaries().await.len(), 1);
        assert!(f
            .state
            .store
            .list_messages(&child.id)
            .await
            .unwrap()
            .is_empty());
    }
}

#[tokio::test]
async fn late_admission_error_rolls_back_the_thread_and_receipt() {
    let f = Fixture::new().await;
    // Fail after session creation and checkpoint insertion, before publishing
    // the runnable task. The caller can safely retry after storage recovers.
    let db = rusqlite::Connection::open(f.dir.path().join("state.db")).unwrap();
    db.execute_batch("CREATE TRIGGER fail_dispatch BEFORE INSERT ON tasks
        WHEN NEW.source='coding_thread' BEGIN SELECT RAISE(FAIL,'simulated admission failure'); END;").unwrap();
    assert!(start(&f.scope, f.request()).await.is_err());
    assert_eq!(f.state.store.list_sessions().await.unwrap().len(), 1);
    assert_eq!(f.state.store.list_tasks().await.unwrap().len(), 1);
    assert!(f
        .state
        .store
        .run_children(&f.scope.run)
        .await
        .unwrap()
        .is_empty());
    let (_, meta) = load_session_threads_meta(&f.state).await.unwrap();
    assert!(meta.as_object().unwrap().is_empty());
    db.execute_batch("DROP TRIGGER fail_dispatch").unwrap();
    let started = start(&f.scope, f.request()).await.unwrap();
    assert_eq!(started["deduplicated"], false);
    assert_eq!(started["status"], "queued");
    assert_eq!(f.state.store.list_sessions().await.unwrap().len(), 2);
}

#[tokio::test]
async fn stricter_target_approval_and_origin_sandbox_both_survive_dispatch() {
    let f = Fixture::with_protocol(Some("codex-app-server")).await;
    start(&f.scope, f.request()).await.unwrap();
    let task = claim(&f.state).await;
    let mut plan = runtime_policy::EffectivePolicyPlan {
        expected_sandbox: Some("danger-full-access".into()),
        expected_approval_policy: Some("untrusted".into()),
        explicit_sandbox: true,
        explicit_approval_policy: true,
        ..Default::default()
    };
    coding_run::constrain(&task, &mut plan).unwrap();
    assert_eq!(plan.expected_sandbox.as_deref(), Some("read-only"));
    assert_eq!(plan.expected_approval_policy.as_deref(), Some("untrusted"));
}

#[tokio::test]
#[ignore = "requires an isolated disposable PostgreSQL database"]
async fn postgres_coding_dispatch_and_delivery_are_durable_across_connections() {
    use cuemesh_persist::PostgresStore;
    let f = Fixture::new().await;
    select_project_tool(&f.scope, json!({"id":f.project_id}))
        .await
        .unwrap();
    let dsn = std::env::var("CUEMESH_TEST_POSTGRES_DSN").unwrap();
    let store = Arc::new(PostgresStore::open_with_pool_size(&dsn, 2).await.unwrap());
    store.migrate().await.unwrap();
    let dir = f.dir.path();
    let manifests = dir.join("manifests");
    let directory = Directory::new(cuemesh_manifest::ManifestSet::load(&manifests).unwrap());
    let state = AppState::new(directory, store, "local", "127.0.0.1:0", None)
        .unwrap()
        .with_personal_directory(dir.join("personal"))
        .with_manifest_directory(manifests);
    let session = open_session_for_agent(&state, "buddy").await.unwrap();
    let actor = cuemesh_core::platform::Principal::local_owner();
    let scope = cuemesh_persist::quota::Subject::authenticated(&actor)
        .unwrap()
        .scope(live_turn(&state, &session))
        .await;
    let (_, pinned) = load_session_threads_meta(&state).await.unwrap();
    assert_eq!(pinned[&session.id]["project_id"], f.project_id);
    assert_eq!(pinned[&session.id]["project_dir"], json!(f.repo));
    let (a, b) = tokio::join!(start(&scope, f.request()), start(&scope, f.request()));
    let a = a.unwrap();
    let b = b.unwrap();
    assert_eq!(a["runId"], b["runId"]);
    assert_eq!(a["sessionId"], b["sessionId"]);
    assert_ne!(a["deduplicated"], b["deduplicated"]);
    let (mut task, charged) = state
        .store
        .claim_scheduled(
            &now(),
            &timestamp_after_seconds(1200),
            "local-worker",
            &[],
            None,
        )
        .await
        .unwrap()
        .unwrap();
    assert_eq!(charged.as_str(), actor.subject_id);
    task.status = "completed".into();
    task.updated_at = now();
    task.completed_at = Some(task.updated_at.clone());
    let mut output = message_record(
        task.session_id.as_deref().unwrap(),
        "assistant",
        &"测试".repeat(900),
    );
    output.id = assistant_id(&task);
    assert!(state
        .store
        .finish_claimed_task(&task, Some(&output), None)
        .await
        .unwrap());
    let reader = PostgresStore::open_with_pool_size(&dsn, 1).await.unwrap();
    let (_, reopened) = reader.settings(ledger::THREADS_KEY).await.unwrap();
    assert_eq!(reopened[&session.id]["project_id"], f.project_id);
    assert_eq!(reopened[&session.id]["project_dir"], json!(f.repo));
    let summaries = reader.list_messages(&session.id).await.unwrap();
    assert_eq!(summaries.len(), 1);
    assert!(summaries[0].content.ends_with('…'));
    assert_eq!(
        summaries[0].content.lines().last().unwrap().chars().count(),
        1025
    );
    assert_eq!(reader.run_children(&scope.run).await.unwrap().len(), 1);
    assert_eq!(
        reader.get_task(&task.id).await.unwrap().unwrap().status,
        "completed"
    );
}
