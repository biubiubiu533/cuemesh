//! Real router, scheduler claims and SQLite transactions. Only the provider
//! and DCC gateway live behind an isolated loopback fixture.
use super::*;
use axum::body::{to_bytes, Body};
use cuemesh_manifest::ManifestSet;
use cuemesh_persist::SqliteStore;
use tokio::sync::{Mutex, Notify};
use tower::ServiceExt;

mod scheduler;

const INSTANCE: &str = "11111111-2222-3333-4444-555555555555";
const FIXTURE_OWNER: &str = "checkpoint-fixture-only";

#[derive(Default)]
struct Provider {
    calls: Mutex<Vec<Value>>,
    sent: Notify,
    release: Notify,
    offline: std::sync::atomic::AtomicBool,
    pause_load: std::sync::atomic::AtomicBool,
}

async fn chat(State(provider): State<Arc<Provider>>, Json(body): Json<Value>) -> Json<Value> {
    let text = body.to_string();
    let number = {
        let mut calls = provider.calls.lock().await;
        calls.push(body);
        calls.len()
    };
    if (text.contains("wait-for-release") && number == 1)
        || (text.contains("interrupt-replay") && number == 2)
    {
        provider.sent.notify_one();
        provider.release.notified().await;
    }
    Json(json!({
        "model":"local-model",
        "choices":[{"message":{"role":"assistant","content":format!("response-{number}")},"finish_reason":"stop"}],
        "usage":{"prompt_tokens":2,"completion_tokens":3}
    }))
}

async fn instances(State(provider): State<Arc<Provider>>) -> Json<Value> {
    let offline = provider.offline.load(std::sync::atomic::Ordering::Acquire);
    Json(json!({"instances":[{
        "instance_id":INSTANCE,"instance_short":"abc12345","dcc_type":"blender",
        "stale":offline,"status":"available"
    }]}))
}

async fn load_skill(State(provider): State<Arc<Provider>>) -> Json<Value> {
    if provider
        .pause_load
        .swap(false, std::sync::atomic::Ordering::AcqRel)
    {
        provider.sent.notify_one();
        provider.release.notified().await;
    }
    Json(json!({"loaded":true}))
}

async fn tool(State(provider): State<Arc<Provider>>, Json(body): Json<Value>) -> Json<Value> {
    let mut calls = provider.calls.lock().await;
    calls.push(body);
    let number = calls.len();
    Json(json!({
        "_meta":{"dcc":{"instance_id":INSTANCE}}, "request_id":format!("confirmed-{number}"),
        "success":true, "output":{"object":format!("object-{number}")}
    }))
}

struct Fixture {
    _dir: tempfile::TempDir,
    provider: Arc<Provider>,
    server: tokio::task::JoinHandle<()>,
    state: AppState,
    app: Router,
}

impl Drop for Fixture {
    fn drop(&mut self) {
        self.server.abort();
    }
}

impl Fixture {
    async fn new() -> Self {
        let provider = Arc::new(Provider::default());
        let app = Router::new()
            .route("/v1/chat/completions", post(chat))
            .route("/v1/instances", get(instances))
            .route("/v1/load_skill", post(load_skill))
            .route("/v1/call", post(tool))
            .with_state(provider.clone());
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let server = tokio::spawn(async move {
            axum::serve(listener, app).await.unwrap();
        });
        let dir = tempfile::tempdir().unwrap();
        let manifest = r#"
apiVersion: cuemesh.dev/v1
kind: Team
metadata: {name: checkpoint-tests}
agents:
  - id: writer
    type: model-api
    model: local-model
    entrypoints:
      model:
        base_url: FIXTURE_URL/v1
        protocol: chat
        stream: false
        allow_private_base_url: true
    capabilities: {sessions: supported}
  - id: dcc
    type: dcc-mcp
    entrypoints:
      mcp: {endpoint: FIXTURE_URL, dcc_type: blender}
    mcpServers:
      items: [{ref: dcc-blender}]
    skills:
      items: [{ref: blender-objects}]
catalogs:
  skills:
    - {id: blender-objects, name: Blender objects, source: dcc-mcp}
  mcpServers:
    - {id: dcc-blender, name: Blender, source: dcc-mcp}
workflows:
  - id: two-steps
    name: Two steps
    app: blender
    max_steps: 2
    steps:
      - id: create
        label: Create
        agent_id: dcc
        kind: tool
        server_id: dcc-blender
        tool: blender_objects__create_object
        arguments: {name: sample}
      - id: move
        label: Move
        agent_id: dcc
        kind: tool
        server_id: dcc-blender
        tool: blender_objects__move_object
        arguments: {name: {$ref: /steps/create/output/object}}
  - id: ask-writer
    name: Consult writer
    app: blender
    max_steps: 1
    steps:
      - id: ask
        label: Ask
        agent_id: writer
        kind: prompt
        instruction: Describe this scene
"#
        .replace("FIXTURE_URL", &url);
        std::fs::write(dir.path().join("cuemesh.yaml"), manifest).unwrap();
        let set = ManifestSet::load(dir.path()).unwrap();
        let store = Arc::new(SqliteStore::open(&dir.path().join("cue.db")).unwrap());
        store.migrate().await.unwrap();
        let state = AppState::new(
            Directory::new(set),
            store,
            "local",
            "127.0.0.1:0",
            Some(FIXTURE_OWNER.into()),
        )
        .unwrap()
        .with_personal_directory(dir.path().join("personal"))
        .with_accounts_directory(dir.path().join("accounts"))
        .with_dcc_mcp_url(&url)
        .unwrap();
        let app = router(state.clone());
        Self {
            _dir: dir,
            provider,
            server,
            state,
            app,
        }
    }

    async fn request(
        &self,
        method: &str,
        path: &str,
        body: Value,
        key: Option<&str>,
        expected: StatusCode,
    ) -> Value {
        let mut builder = Request::builder()
            .method(method)
            .uri(format!("/api/v1/{path}"))
            .header("authorization", format!("Bearer {FIXTURE_OWNER}"));
        if let Some(key) = key {
            builder = builder.header("idempotency-key", key);
        }
        let body = if body.is_null() {
            Body::empty()
        } else {
            builder = builder.header("content-type", "application/json");
            Body::from(body.to_string())
        };
        let response = self
            .app
            .clone()
            .oneshot(builder.body(body).unwrap())
            .await
            .unwrap();
        let status = response.status();
        let data = to_bytes(response.into_body(), 1024 * 1024).await.unwrap();
        assert_eq!(
            status,
            expected,
            "{method} {path}: {}",
            String::from_utf8_lossy(&data)
        );
        serde_json::from_slice(&data).unwrap()
    }

    async fn get(&self, path: &str) -> Value {
        self.request("GET", path, Value::Null, None, StatusCode::OK)
            .await
    }

    async fn list(&self, id: &str) -> Value {
        self.get(&format!("tasks/{id}/checkpoints")).await
    }

    async fn rewind(&self, id: &str, cp: &Value, key: &str) -> Value {
        self.request(
            "POST",
            &format!("tasks/{id}/rewind"),
            json!({"checkpoint_id":cp["checkpoint_id"]}),
            Some(key),
            StatusCode::ACCEPTED,
        )
        .await
    }

    async fn approve(&self, receipt: &Value) -> Value {
        let attempt = receipt["attempt_id"].as_str().unwrap();
        self.request(
            "POST",
            &format!("tasks/{attempt}/rewind/reconcile"),
            json!({"checkpoint_id":receipt["checkpoint_id"],"decision":"verified_safe_to_retry"}),
            None,
            StatusCode::OK,
        )
        .await
    }

    async fn claim(&self) -> TaskRecord {
        self.state
            .store
            .claim_next_task(
                &now(),
                &timestamp_after_seconds(120),
                &self.state.instance_id,
            )
            .await
            .unwrap()
            .unwrap()
    }

    async fn no_claim(&self) {
        assert!(self
            .state
            .store
            .claim_next_task(&now(), &timestamp_after_seconds(120), "unexpected")
            .await
            .unwrap()
            .is_none());
    }

    async fn execute(&self, expected: &str) -> TaskRecord {
        let claimed = self.claim().await;
        assert_eq!(claimed.id, expected);
        conversations::execute_task(&self.state, claimed).await;
        self.state.store.get_task(expected).await.unwrap().unwrap()
    }

    async fn turn(&self, session: &SessionRecord, content: &str) -> TaskRecord {
        let run = enqueue_prompt(&self.state, session, content, "api", None)
            .await
            .unwrap();
        let done = self.execute(&run.id).await;
        assert_eq!(done.status, "completed", "{:?}", done.last_error);
        done
    }
}

#[tokio::test]
async fn prompt_continuation_uses_the_selected_history_and_never_reissues_a_finished_turn() {
    let f = Fixture::new().await;
    let session = open_session_for_agent(&f.state, "writer").await.unwrap();
    f.turn(&session, "earlier instruction").await;
    let first = f.turn(&session, "checkpoint target").await;
    let later = f.turn(&session, "later unrelated instruction").await;
    let page = f.list(&first.id).await;
    let before = &page["checkpoints"][0];
    let end = &page["checkpoints"][1];
    assert_eq!(before["name"], "before_side_effect");
    assert_eq!(before["session_position"]["prompt_seq"], 2);
    assert_eq!(end["name"], "step_completed");
    assert_eq!(end["complete"], true);
    let restored = f.rewind(&first.id, end, "reuse").await;
    assert_eq!(restored["status"], "completed");
    let restored_id = restored["attempt_id"].as_str().unwrap();
    assert_eq!(
        f.get(&format!("runs/{restored_id}")).await["output"],
        "response-2"
    );
    f.no_claim().await;
    let receipt = f.rewind(&first.id, before, "again").await;
    assert_eq!(receipt["status"], "needs_reconciliation");
    assert_eq!(receipt["previous_attempt_id"], restored_id);
    assert_eq!(receipt, f.rewind(&first.id, before, "again").await);
    f.no_claim().await;
    assert_eq!(f.provider.calls.lock().await.len(), 3);
    assert_eq!(f.approve(&receipt).await["status"], "queued");
    let done = f.execute(receipt["attempt_id"].as_str().unwrap()).await;
    assert_eq!(done.status, "completed", "{:?}", done.last_error);
    assert_eq!(
        run_output(&f.state, &done).await.unwrap().as_deref(),
        Some("response-4")
    );
    assert_eq!(
        run_output(&f.state, &first).await.unwrap().as_deref(),
        Some("response-2")
    );
    assert_eq!(
        run_output(&f.state, &later).await.unwrap().as_deref(),
        Some("response-3")
    );
    let calls = f.provider.calls.lock().await;
    assert_eq!(calls.len(), 4);
    let submitted = calls[3]["messages"].to_string();
    assert!(submitted.contains("earlier instruction") && submitted.contains("response-1"));
    assert_eq!(submitted.matches("checkpoint target").count(), 1);
    assert!(
        !submitted.contains("response-2") && !submitted.contains("later unrelated instruction")
    );
    drop(calls);
    assert_eq!(
        f.rewind(&first.id, before, "again").await["attempt_id"],
        done.id
    );
    assert_eq!(f.approve(&receipt).await["status"], "completed");
    f.no_claim().await;
}

#[tokio::test]
async fn rewind_during_send_is_fenced_before_the_http_response() {
    let f = Fixture::new().await;
    let session = open_session_for_agent(&f.state, "writer").await.unwrap();
    let task = enqueue_prompt(&f.state, &session, "wait-for-release", "api", None)
        .await
        .unwrap();
    let claimed = f.claim().await;
    let worker = f.state.clone();
    let old = tokio::spawn(async move {
        conversations::execute_task(&worker, claimed).await;
    });
    timeout(Duration::from_secs(10), f.provider.sent.notified())
        .await
        .unwrap();
    let page = f.list(&task.id).await;
    let cp = &page["checkpoints"][0];
    assert_eq!(cp["name"], "before_side_effect");
    let next = f.rewind(&task.id, cp, "during-send").await;
    assert_eq!(next["reason"], "unconfirmed_effect");
    f.provider.release.notify_one();
    old.await.unwrap();
    assert_eq!(
        f.get(&format!("tasks/{}", task.id)).await["status"],
        "cancelled"
    );
    assert!(run_output(&f.state, &task).await.unwrap().is_none());
    f.no_claim().await;
    let id = next["attempt_id"].as_str().unwrap();
    let endpoint = format!("tasks/{id}/rewind/reconcile");
    let mut anonymous = f.state.clone();
    anonymous.token = None;
    let response=router(anonymous).oneshot(Request::builder()
        .method("POST").uri(format!("/api/v1/{endpoint}")).header("content-type","application/json")
        .body(Body::from(json!({"checkpoint_id":cp["checkpoint_id"],"decision":"verified_safe_to_retry"}).to_string())).unwrap()
    ).await.unwrap();
    assert_eq!(response.status(), StatusCode::UNAUTHORIZED);
    f.request(
        "POST",
        &endpoint,
        json!({"checkpoint_id":cp["checkpoint_id"],"decision":"allow"}),
        None,
        StatusCode::BAD_REQUEST,
    )
    .await;
    f.no_claim().await;
    f.approve(&next).await;
    assert_eq!(f.execute(id).await.status, "completed");
    assert_eq!(f.provider.calls.lock().await.len(), 2);
}

#[tokio::test]
async fn workflow_executes_only_the_remaining_steps_with_the_original_output() {
    let f = Fixture::new().await;
    let run = f
        .request(
            "POST",
            "team-workflows/two-steps/runs",
            json!({"instance_id":INSTANCE}),
            None,
            StatusCode::ACCEPTED,
        )
        .await;
    let id = run["id"].as_str().unwrap();
    let first = f.execute(id).await;
    assert_eq!(first.status, "completed", "{:?}", first.last_error);
    let page = f.list(id).await;
    assert_eq!(page["checkpoints"].as_array().unwrap().len(), 4);
    let cp = &page["checkpoints"][1];
    assert_eq!(cp["name"], "step_completed");
    assert_eq!(cp["step"], "create");
    assert_eq!(cp["receipts"][0]["request_id"], "confirmed-1");
    let next = f.rewind(id, cp, "resume-move").await;
    assert_eq!(next["status"], "needs_reconciliation");
    f.no_claim().await;
    assert_eq!(f.provider.calls.lock().await.len(), 2);
    let attempt = next["attempt_id"].as_str().unwrap();
    assert_eq!(
        f.get(&format!("team-runs/{attempt}")).await["steps"][1]["status"],
        "pending"
    );
    f.approve(&next).await;
    let last = f.execute(attempt).await;
    assert_eq!(last.status, "completed", "{:?}", last.last_error);
    let calls = f.provider.calls.lock().await;
    assert_eq!(calls.len(), 3);
    assert_eq!(calls[1]["tool_slug"], calls[2]["tool_slug"]);
    assert_eq!(calls[2]["arguments"]["name"], "object-1");
    drop(calls);
    let before = f.get(&format!("team-runs/{id}")).await;
    let after = f.get(&format!("team-runs/{attempt}")).await;
    assert_eq!(before["steps"][0], after["steps"][0]);
    assert_eq!(before["steps"][1]["result"]["request_id"], "confirmed-2");
    assert_eq!(after["steps"][1]["result"]["request_id"], "confirmed-3");
    let again = f.rewind(id, cp, "offline").await;
    f.approve(&again).await;
    f.provider
        .offline
        .store(true, std::sync::atomic::Ordering::Release);
    assert_eq!(
        f.execute(again["attempt_id"].as_str().unwrap())
            .await
            .status,
        "failed"
    );
    assert_eq!(f.provider.calls.lock().await.len(), 3);
}

#[tokio::test]
async fn a_clean_step_boundary_continues_without_an_external_decision() {
    let f = Fixture::new().await;
    let run = f
        .request(
            "POST",
            "team-workflows/two-steps/runs",
            json!({"instance_id":INSTANCE}),
            None,
            StatusCode::ACCEPTED,
        )
        .await;
    let id = run["id"].as_str().unwrap();
    let claimed = f.claim().await;
    let workflow = workflows::find(&f.state, "two-steps").unwrap();
    prepare_team(&f.state, &claimed, workflow, INSTANCE)
        .await
        .unwrap();
    // Pause the worker exactly after storing one result, before it reserves
    // the following effect. This deterministic interleaving has no timer.
    let progress = json!({"results":[{
        "id":"create","agent_id":"dcc","output":{"object":"saved"},"request_id":"original"
    }],"active":false,"child_run":null});
    f.state
        .store
        .checkpoint_team_task(&claimed, &now(), 0, progress.clone())
        .await
        .unwrap();
    let cp = f.list(id).await["checkpoints"][0].clone();
    let next = f.rewind(id, &cp, "safe").await;
    assert_eq!(next["status"], "queued");
    assert_eq!(next["needs_reconciliation"], false);
    assert!(f
        .state
        .store
        .checkpoint_team_task(&claimed, &now(), 1, progress)
        .await
        .is_err());
    let done = f.execute(next["attempt_id"].as_str().unwrap()).await;
    assert_eq!(done.status, "completed", "{:?}", done.last_error);
    let calls = f.provider.calls.lock().await;
    assert_eq!(calls.len(), 1);
    assert_eq!(calls[0]["arguments"]["name"], "saved");
}

#[tokio::test]
async fn invalid_requests_are_side_effect_free_and_policy_revocation_blocks_dispatch() {
    let f = Fixture::new().await;
    let session = open_session_for_agent(&f.state, "writer").await.unwrap();
    let original = f.turn(&session, "validate").await;
    let checkpoints = f.list(&original.id).await;
    let cp = &checkpoints["checkpoints"][0];
    let path = format!("tasks/{}/rewind", original.id);
    f.request(
        "POST",
        &path,
        json!({"checkpoint_id":cp["checkpoint_id"]}),
        None,
        StatusCode::BAD_REQUEST,
    )
    .await;
    f.request(
        "POST",
        &path,
        json!({"checkpoint_id":cp["checkpoint_id"],"idempotency_key":"mismatch"}),
        Some("key"),
        StatusCode::BAD_REQUEST,
    )
    .await;
    f.request(
        "POST",
        &path,
        json!({"checkpoint_id":"foreign"}),
        Some("key"),
        StatusCode::NOT_FOUND,
    )
    .await;
    f.request(
        "GET",
        "tasks/unknown/checkpoints",
        Value::Null,
        None,
        StatusCode::NOT_FOUND,
    )
    .await;
    assert_eq!(f.state.store.list_tasks().await.unwrap().len(), 1);
    let next = f
        .request(
            "POST",
            &path,
            json!({"checkpoint_id":cp["checkpoint_id"],"idempotency_key":"key"}),
            None,
            StatusCode::ACCEPTED,
        )
        .await;
    f.request(
        "POST",
        &path,
        json!({"checkpoint_id":checkpoints["checkpoints"][1]["checkpoint_id"]}),
        Some("key"),
        StatusCode::CONFLICT,
    )
    .await;
    let id = next["attempt_id"].as_str().unwrap();
    f.approve(&next).await;
    // Revoke after the decision, while the attempt is already queued.
    f.state
        .store
        .replace_settings(
            &runtime_policy::policy_key(&session.id),
            0,
            json!({"policy":{
                "revision":1,"session_id":session.id,"account_id":f.state.scope.account_id,
                "provider":"model-api","sync_state":"revoked","revoked":true,
                "proven_callable":false,"updated_at":now()
            }}),
        )
        .await
        .unwrap();
    let failed = f.execute(id).await;
    assert_eq!(failed.status, "failed");
    assert!(
        failed.last_error.as_deref().unwrap().contains("revoked"),
        "{:?}",
        failed.last_error
    );
    assert_eq!(f.provider.calls.lock().await.len(), 1);
}

#[tokio::test]
async fn changed_runtime_binding_stops_the_replacement_before_provider_io() {
    let f = Fixture::new().await;
    let session = open_session_for_agent(&f.state, "writer").await.unwrap();
    let original = f.turn(&session, "pinned target").await;
    let cp = f.list(&original.id).await["checkpoints"][0].clone();
    let next = f.rewind(&original.id, &cp, "changed").await;
    f.approve(&next).await;
    let mut restarted = f.state.clone();
    let mut set = restarted.directory.set().clone();
    let writer = set
        .team
        .agents
        .iter_mut()
        .find(|a| a.id == "writer")
        .unwrap();
    writer.model = Some("changed-model".into());
    restarted.directory = Arc::new(Directory::new(set));
    let claimed = f.claim().await;
    conversations::execute_task(&restarted, claimed).await;
    let id = next["attempt_id"].as_str().unwrap();
    let task = f.get(&format!("tasks/{id}")).await;
    assert_eq!(task["status"], "failed");
    assert!(
        task["last_error"]
            .as_str()
            .unwrap()
            .contains("checkpoint runtime"),
        "{task}"
    );
    assert_eq!(f.provider.calls.lock().await.len(), 1);
}

#[tokio::test]
async fn loss_of_an_approved_replacement_before_http_headers_never_redispatches() {
    let f = Fixture::new().await;
    let session = open_session_for_agent(&f.state, "writer").await.unwrap();
    let original = f.turn(&session, "interrupt-replay").await;
    let cp = f.list(&original.id).await["checkpoints"][0].clone();
    let next = f.rewind(&original.id, &cp, "single-send").await;
    f.approve(&next).await;
    let claimed = f.claim().await;
    let id = claimed.id.clone();
    let state = f.state.clone();
    let worker = tokio::spawn(async move {
        conversations::execute_task(&state, claimed).await;
    });
    timeout(Duration::from_secs(15), f.provider.sent.notified())
        .await
        .unwrap();
    worker.abort();
    assert!(worker.await.unwrap_err().is_cancelled());
    f.provider.release.notify_one();
    let expired = timestamp_after_seconds(240);
    assert_eq!(
        f.state.store.recover_running_tasks(&expired).await.unwrap(),
        1
    );
    let current = f.state.store.get_task(&id).await.unwrap().unwrap();
    assert!(current.needs_reconciliation());
    assert!(f
        .state
        .store
        .claim_next_task(&expired, &timestamp_after_seconds(360), "recover")
        .await
        .unwrap()
        .is_none());
    assert_eq!(f.provider.calls.lock().await.len(), 2);
}

#[tokio::test]
async fn a_team_wait_has_a_fenced_child_and_a_distinct_replacement_submission() {
    let f = Fixture::new().await;
    let run = f
        .request(
            "POST",
            "team-workflows/ask-writer/runs",
            json!({"instance_id":INSTANCE}),
            None,
            StatusCode::ACCEPTED,
        )
        .await;
    let id = run["id"].as_str().unwrap();
    let team = f.execute(id).await;
    assert_eq!(team.status, "queued", "{:?}", team.last_error);
    let page = f.list(id).await;
    let waiting = &page["checkpoints"][1];
    assert_eq!(waiting["name"], "waiting_for_child");
    let old_child_id = waiting["child_run_id"].as_str().unwrap();
    let old = f.state.store.get_task(old_child_id).await.unwrap().unwrap();
    // Claim inside the one-second parent poll interval using the child timestamp.
    let child = f
        .state
        .store
        .claim_next_task(&old.run_after, &timestamp_after_seconds(120), "child")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(child.id, old_child_id);
    let session = child.session_id.as_deref().unwrap();
    let mut user = conversations::message_record(session, "user", &child.prompt);
    user.id = format!("msg_{}_user", child.id);
    assert!(f
        .state
        .store
        .start_prompt_attempt(&child, &user)
        .await
        .unwrap());
    let request = event(
        session,
        "prompt.approval.requested",
        json!({
            "run_id":child.id,"attempt":child.attempts,"approval_id":"owner-action"
        }),
    );
    assert!(f
        .state
        .store
        .append_prompt_delta(&child, &request)
        .await
        .unwrap());
    let approval = f.list(id).await["checkpoints"][2].clone();
    assert_eq!(approval["name"], "waiting_for_approval");
    assert_eq!(approval["step"], "ask");
    assert_eq!(approval["session_position"]["session_id"], session);
    let next = f.rewind(id, &approval, "fresh-child").await;
    assert_eq!(next["status"], "needs_reconciliation");
    assert_eq!(
        f.get(&format!("tasks/{old_child_id}")).await["status"],
        "cancelled"
    );
    assert!(!f
        .state
        .store
        .append_prompt_delta(&child, &request)
        .await
        .unwrap());
    f.no_claim().await;
    f.approve(&next).await;
    let new_id = next["attempt_id"].as_str().unwrap();
    let team = f.execute(new_id).await;
    assert_eq!(team.status, "queued", "{:?}", team.last_error);
    let view = f.get(&format!("team-runs/{new_id}")).await;
    let new_child = view["steps"][0]["child_run_id"].as_str().unwrap();
    assert_ne!(new_child, old_child_id);
    let child = f.state.store.get_task(new_child).await.unwrap().unwrap();
    assert_ne!(child.session_id, old.session_id);
    let claim = f
        .state
        .store
        .claim_next_task(&child.run_after, &timestamp_after_seconds(120), "worker")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(claim.id, child.id);
    conversations::execute_task(&f.state, claim).await;
    let claim = f
        .state
        .store
        .claim_next_task(&team.run_after, &timestamp_after_seconds(120), "worker")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(claim.id, new_id);
    conversations::execute_task(&f.state, claim).await;
    let completed = f.get(&format!("team-runs/{new_id}")).await;
    assert_eq!(completed["status"], "completed", "{completed}");
    assert_eq!(completed["steps"][0]["result"]["run_id"], new_child);
    assert_eq!(
        f.get(&format!("tasks/{old_child_id}")).await["status"],
        "cancelled"
    );
}

#[tokio::test]
async fn superseded_team_worker_cannot_invoke_a_tool_after_skill_loading() {
    let f = Fixture::new().await;
    f.provider
        .pause_load
        .store(true, std::sync::atomic::Ordering::Release);
    let run = f
        .request(
            "POST",
            "team-workflows/two-steps/runs",
            json!({"instance_id":INSTANCE}),
            None,
            StatusCode::ACCEPTED,
        )
        .await;
    let id = run["id"].as_str().unwrap();
    let claimed = f.claim().await;
    let worker = f.state.clone();
    let prior = tokio::spawn(async move { conversations::execute_task(&worker, claimed).await });
    timeout(Duration::from_secs(15), f.provider.sent.notified())
        .await
        .unwrap();
    let cp = f.list(id).await["checkpoints"][0].clone();
    let next = f.rewind(id, &cp, "skill-loading").await;
    assert_eq!(next["reason"], "unconfirmed_effect");
    f.provider.release.notify_one();
    prior.await.unwrap();
    assert!(f.provider.calls.lock().await.is_empty());
    f.no_claim().await;
    f.approve(&next).await;
    assert_eq!(
        f.execute(next["attempt_id"].as_str().unwrap()).await.status,
        "completed"
    );
    assert_eq!(f.provider.calls.lock().await.len(), 2);
}

#[tokio::test]
async fn missing_workspace_cannot_silently_fall_back_to_the_default() {
    let f = Fixture::new().await;
    let session = open_session_for_agent(&f.state, "writer").await.unwrap();
    let mut original = enqueue_prompt(&f.state, &session, "workspace", "api", None)
        .await
        .unwrap();
    let workspace = tempfile::tempdir_in(f._dir.path()).unwrap();
    original.execution_dir = Some(workspace.path().to_string_lossy().into_owned());
    f.state.store.upsert_task(&original).await.unwrap();
    assert_eq!(f.execute(&original.id).await.status, "completed");
    let cp = f.list(&original.id).await["checkpoints"][0].clone();
    assert_eq!(
        cp["workspace_ref"]["execution_dir"],
        json!(original.execution_dir)
    );
    let next = f.rewind(&original.id, &cp, "changed-directory").await;
    f.approve(&next).await;
    workspace.close().unwrap();
    let failed = f.execute(next["attempt_id"].as_str().unwrap()).await;
    assert_eq!(failed.status, "failed");
    assert!(failed.last_error.unwrap().contains("workspace"));
    assert_eq!(f.provider.calls.lock().await.len(), 1);
}
