use super::*;
use crate::{bots, now, personal, router, timestamp_after_seconds};
use axum::body::{to_bytes, Body};
use axum::http::{Request, StatusCode};
use axum::{routing::post, Json, Router};
use cuemesh_core::Directory;
use cuemesh_manifest::ManifestSet;
use cuemesh_persist::{SqliteStore, Store};
use std::sync::Arc;
use tower::ServiceExt;

struct Fixture {
    state: AppState,
    model: tokio::task::JoinHandle<()>,
    _dir: tempfile::TempDir,
}

impl Drop for Fixture {
    fn drop(&mut self) {
        self.model.abort();
    }
}

impl Fixture {
    async fn new() -> Self {
        let dir = tempfile::tempdir().unwrap();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = Router::new()
            .route("/v1/instances", axum::routing::get(|| async { Json(json!({"instances":[{
                "instance_id":"test","instance_short":"fixture","dcc_type":"cuemesh",
                "status":"available","stale":false
            }]})) }))
            .route("/v1/call", post(|Json(request): Json<Value>| async move {
                assert_eq!(request["tool_slug"],"cuemesh.fixture.dcc_diagnostics__get_instance_info");
                Json(json!({"success":true,"request_id":"local","_meta":{"dcc":{"instance_id":"test"}}}))
            }))
            .route("/v1/chat/completions", post(|| async {
            Json(json!({
                "model":"fixture",
                "choices":[{"message":{"role":"assistant","content":"all clear"},"finish_reason":"stop"}],
                "usage":{"prompt_tokens":3,"completion_tokens":2,"total_tokens":5}
            }))
        }));
        let model = tokio::spawn(async move { axum::serve(listener, server).await.unwrap() });
        std::fs::write(
            dir.path().join("team.cuemesh.yaml"),
            format!(
                r#"
apiVersion: cuemesh.dev/v1
kind: Team
metadata: {{name: notifications}}
agents:
  - id: watch
    type: model-api
    provider: fixture
    model: fixture
    entrypoints:
      model:
        base_url: "http://{addr}/v1"
        protocol: chat
        stream: false
        allow_private_base_url: true
  - id: offline
    type: generic
    entrypoints:
      acp:
        command: ["cuemesh-notification-intentionally-missing"]
        protocol: cli
workflows:
  - id: check
    name: Check
    app: cuemesh
    max_steps: 1
    steps:
      - id: inspect
        agent_id: watch
        label: Inspect
        kind: prompt
        instruction: "Check"
"#
            ),
        )
        .unwrap();
        let db = Arc::new(SqliteStore::open(&dir.path().join("queue.sqlite")).unwrap());
        db.migrate().await.unwrap();
        let mut state = AppState::new(
            Directory::new(ManifestSet::load(dir.path()).unwrap()),
            db,
            "local",
            "127.0.0.1:0",
            None,
        )
        .unwrap()
        .with_personal_directory(dir.path().join("personal"));
        state.dcc_mcp_adapter =
            Arc::new(cuemesh_adapters::DccMcpAdapter::new(format!("http://{addr}")).unwrap());
        Self {
            state,
            model,
            _dir: dir,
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
        let mut request = Request::builder()
            .method(method)
            .uri(format!("/api/v1/{path}"));
        if let Some(key) = key {
            request = request.header("Idempotency-Key", key);
        }
        let payload = if body.is_null() {
            Body::empty()
        } else {
            request = request.header("Content-Type", "application/json");
            Body::from(body.to_string())
        };
        let response = router(self.state.clone())
            .oneshot(request.body(payload).unwrap())
            .await
            .unwrap();
        let status = response.status();
        let bytes = to_bytes(response.into_body(), 1024 * 1024).await.unwrap();
        assert_eq!(
            status,
            expected,
            "{path} {}",
            String::from_utf8_lossy(&bytes)
        );
        serde_json::from_slice(&bytes).unwrap_or(Value::Null)
    }

    async fn get(&self, path: &str) -> Value {
        self.request("GET", path, Value::Null, None, StatusCode::OK)
            .await
    }

    async fn save(&self, path: &str, body: Value) -> Value {
        self.request("POST", path, body, None, StatusCode::OK).await
    }

    async fn claim(&self) -> TaskRecord {
        // Advance only to the next due task. Jumping over the parent's defer
        // interval would make it block its younger child in the shared lane.
        let next = self
            .state
            .store
            .list_tasks()
            .await
            .unwrap()
            .into_iter()
            .filter(|task| task.status == "queued")
            .map(|task| task.run_after)
            .min()
            .expect("expected a queued task");
        self.state
            .store
            .claim_next_task(&next, &timestamp_after_seconds(120), "fixture")
            .await
            .unwrap()
            .expect("expected a queued task")
    }

    async fn execute(&self) -> TaskRecord {
        let task = self.claim().await;
        conversations::execute_task(&self.state, task.clone()).await;
        self.state.store.get_task(&task.id).await.unwrap().unwrap()
    }
}

#[tokio::test]
async fn minute_tick_uses_the_saved_policy_without_inference() {
    let f = Fixture::new().await;
    let path = "personal/watch/schedules";
    f.save(
        path,
        json!({
            "name":"tick","schedule_expr":"* * * * *","prompt":"check","notification":"silent"
        }),
    )
    .await;
    let base = personal::workspace::personal_base_dir(&f.state);
    std::fs::write(
        base.join("_ecosystem_update_policy.json"),
        r#"{"auto_upgrade_enabled":false}"#,
    )
    .unwrap();
    assert!(!personal::ecosystem::load_update_policy(&base).auto_upgrade_enabled);
    // Give the fixture an independent scheduler throttle key. The only probes
    // go to this fixture's loopback server and the updater is disabled.
    let mut clock = f.state.clone();
    clock.scope = crate::accounts::AccountScope::new_root(
        f.state.store.clone(),
        uuid::Uuid::new_v4(),
        "notification-clock",
    );
    let clock = clock.with_personal_directory(base);
    personal::tick_scheduler_for(&clock).await;
    // The scheduler admitted this task under the clock's account. Running
    // it under the fixture owner's identity must not be permitted.
    let task = f.claim().await;
    assert!(crate::deployment::for_attempt(&f.state, &task)
        .await
        .is_err());
    conversations::execute_task(&clock, task.clone()).await;
    let run = clock.store.get_task(&task.id).await.unwrap().unwrap();
    assert_eq!(run.source, "schedule");
    assert_eq!(run.status, "completed", "{:?}", run.last_error);
    assert_eq!(serde_json::to_value(run.notification()).unwrap(), "silent");
    assert_eq!(f.get(path).await["schedules"][0]["last_run_id"], run.id);
    assert_eq!(f.get("inbox").await["items"], json!([]));
}

#[tokio::test]
async fn scheduled_silent_turn_retains_the_real_reply_and_usage_without_inbox_activity() {
    let f = Fixture::new().await;
    let path = "personal/watch/schedules";
    let mut body = json!({"name":"check","schedule_expr":"* * * * *","prompt":"check","notification":"silent"});
    let saved = f.save(path, body.clone()).await;
    let id = saved["schedules"][0]["id"].as_str().unwrap();
    body["id"] = json!(id);
    body.as_object_mut().unwrap().remove("notification");
    let edited = f.save(path, body.clone()).await;
    assert_eq!(edited["schedules"][0]["notification"], "silent");
    let triggered = f.save(&format!("{path}/{id}/run"), json!({})).await;
    let run = triggered["run_id"].as_str().unwrap();
    // Clear the schedule before execution. The admitted run keeps its original policy.
    body["notification"] = Value::Null;
    assert!(f.save(path, body).await["schedules"][0]
        .get("notification")
        .is_none());
    let completed = f.execute().await;
    assert_eq!(completed.id, run);
    let history = f.get(&format!("runs/{run}")).await;
    assert_eq!(history["status"], "completed", "{history}");
    assert_eq!(history["notification"], "silent");
    assert_eq!(history["output"], "all clear");
    assert_eq!(f.get("inbox").await["sync_cursor"], 0);
    assert_eq!(f.get("inbox").await["items"], json!([]));
    assert_eq!(f.state.store.list_usage().await.unwrap().len(), 1);
    let page = f
        .state
        .store
        .event_page(completed.session_id.as_deref().unwrap(), Some(run), -1)
        .await
        .unwrap();
    assert!(page
        .iter()
        .any(|item| item.event_type == "prompt.completed"));

    f.save(&format!("{path}/{id}/run"), json!({})).await;
    assert_eq!(f.execute().await.status, "completed");
    assert_eq!(f.get("inbox").await["counts"]["active_unread"], 2);
}

#[tokio::test]
async fn silent_schedule_failure_is_actionable() {
    let f = Fixture::new().await;
    let saved = f
        .save(
            "personal/offline/schedules",
            json!({
                "name":"check","schedule_expr":"* * * * *","prompt":"check","notification":"silent"
            }),
        )
        .await;
    let id = saved["schedules"][0]["id"].as_str().unwrap();
    f.save(&format!("personal/offline/schedules/{id}/run"), json!({}))
        .await;
    let task = f.execute().await;
    assert_eq!(task.status, "failed");
    let page = f.get("inbox").await;
    assert_eq!(page["items"].as_array().unwrap().len(), 1);
    assert_eq!(page["items"][0]["kind"], "run_outcome");
    assert_eq!(page["items"][0]["target"]["run_id"], task.id);
}

#[tokio::test]
async fn tasks_validate_policy_and_replay_only_the_same_configuration() {
    let f = Fixture::new().await;
    let session = personal::ensure_personal_session(&f.state, "watch")
        .await
        .unwrap();
    let mut body = json!({"agent_id":"watch","session_id":session.id,"prompt":"check",
        "notification":{"mode":"on_condition","conditions":["failed"]}});
    let run = f
        .request(
            "POST",
            "tasks",
            body.clone(),
            Some("one"),
            StatusCode::ACCEPTED,
        )
        .await;
    let replay = f
        .request(
            "POST",
            "tasks",
            body.clone(),
            Some("one"),
            StatusCode::ACCEPTED,
        )
        .await;
    assert_eq!(run["id"], replay["id"]);
    body["notification"] = json!("always");
    f.request(
        "POST",
        "tasks",
        body.clone(),
        Some("one"),
        StatusCode::CONFLICT,
    )
    .await;
    body["notification"] = json!({"mode":"on_condition","conditions":[]});
    f.request(
        "POST",
        "tasks",
        body,
        None,
        StatusCode::UNPROCESSABLE_ENTITY,
    )
    .await;
    assert_eq!(f.execute().await.status, "completed");
    assert_eq!(f.get("inbox").await["items"], json!([]));
    let route = format!("sessions/{}/runs", session.id);
    f.request(
        "POST",
        &route,
        json!({"content":"check","notification":"silent","options":{"notification":"always"}}),
        None,
        StatusCode::BAD_REQUEST,
    )
    .await;
    f.request(
        "POST",
        &route,
        json!({"content":"check","run_after":now(),"options":{
            "notification":{"mode":"on_condition","conditions":[{"result_contains":"clear"}]}
        }}),
        None,
        StatusCode::ACCEPTED,
    )
    .await;
    let hit = f.execute().await;
    assert_eq!(f.get("inbox").await["items"][0]["target"]["run_id"], hit.id);
}

#[tokio::test]
async fn bot_schedule_overrides_the_bot_and_filters_workflow_steps() {
    let f = Fixture::new().await;
    f.request(
        "PUT",
        "bots/checker",
        json!({"revision":0,"config":{
            "name":"Checker","agent_id":"watch","workflow_id":"check","instance_id":"test",
            "enabled":true,"notification":"always","ignore_rate_limit_hold":true
        }}),
        None,
        StatusCode::OK,
    )
    .await;
    let path = "bots/checker/schedules/every_minute";
    let mut config =
        json!({"interval_seconds":60,"start_at_unix":60,"enabled":true,"notification":"silent"});
    f.request(
        "PUT",
        path,
        json!({"revision":0,"config":config}),
        None,
        StatusCode::OK,
    )
    .await;
    assert_eq!(
        f.get("bots/checker/schedules").await["schedules"][0]["config"]["notification"],
        "silent"
    );
    bots::dispatch_due(&f.state, 60).await.unwrap();
    let parent = f.execute().await;
    assert_eq!(parent.kind, "team");
    assert_eq!(parent.status, "queued", "{:?}", parent.last_error);
    assert_eq!(
        serde_json::to_value(parent.notification()).unwrap(),
        "silent"
    );
    assert!(crate::rate_limit_hold::ignores_hold(&parent.options_json));
    let child = f.execute().await;
    assert_eq!(child.source, "team-workflow");
    assert_eq!(child.status, "completed", "{:?}", child.last_error);
    let done = f.execute().await;
    assert_eq!(done.status, "completed");
    let view = f.get(&format!("team-runs/{}", parent.id)).await;
    assert_eq!(view["notification"], "silent");
    let history = f.get(&format!("runs/{}", parent.id)).await;
    assert_eq!(history["kind"], "team");
    assert_eq!(history["output"], view["steps"]);
    assert_eq!(view["steps"][0]["result"]["output"]["text"], "all clear");
    assert_eq!(f.get("inbox").await["items"], json!([]));

    config["notification"] =
        json!({"mode":"on_condition","conditions":[{"result_contains":"clear"}]});
    let saved = f
        .request(
            "PUT",
            path,
            json!({"revision":1,"config":config}),
            None,
            StatusCode::OK,
        )
        .await;
    assert_eq!(saved["next_run_at_unix"], 120);
    bots::dispatch_due(&f.state, 120).await.unwrap();
    let team = f.execute().await;
    f.execute().await;
    assert_eq!(f.execute().await.status, "completed");
    let inbox = f.get("inbox").await;
    assert_eq!(inbox["items"].as_array().unwrap().len(), 1);
    assert_eq!(inbox["items"][0]["target"]["team_run_id"], team.id);
}

#[tokio::test]
async fn autonomous_work_and_watcher_turns_take_configuration_only_from_their_owner() {
    let f = Fixture::new().await;
    let path = "personal/watch/autonomy/tasks";
    let saved = f
        .save(
            path,
            json!({"title":"report","goal":"check","notification":"silent"}),
        )
        .await;
    let id = saved["tasks"][0]["id"].as_str().unwrap();
    f.save(&format!("{path}/{id}/run"), json!({})).await;
    let run = f.execute().await;
    assert_eq!(run.source, "autonomy");
    assert_eq!(serde_json::to_value(run.notification()).unwrap(), "silent");

    let watcher: personal::ScriptWatcherItem = serde_json::from_value(
        f.save(
            "personal/watch/watchers",
            json!({
                "name":"fixture","command":"not-executed","notification":"silent","wake_agent":true
            }),
        )
        .await,
    )
    .unwrap();
    personal::scheduler::dispatch_script_watch_event(
        &f.state,
        "watch",
        &watcher,
        &json!({"event_type":"changed","id":"event-one","notification":"always"}),
    )
    .await;
    let run = f.execute().await;
    assert_eq!(run.source, "script_watcher");
    assert_eq!(serde_json::to_value(run.notification()).unwrap(), "silent");

    f.request(
        "PUT",
        "personal/watch/proactive",
        json!({"notification":"silent","enabled":true}),
        None,
        StatusCode::OK,
    )
    .await;
    f.request(
        "POST",
        "personal/watch/proactive/pulse",
        json!({}),
        None,
        StatusCode::ACCEPTED,
    )
    .await;
    let run = f.execute().await;
    assert_eq!(run.source, "proactive");
    assert_eq!(serde_json::to_value(run.notification()).unwrap(), "silent");
    assert_eq!(f.get("inbox").await["items"], json!([]));
}

#[tokio::test]
async fn a_channel_question_arrives_before_completion_even_under_failure_only_rules() {
    let f = Fixture::new().await;
    let session = personal::ensure_personal_session(&f.state, "watch")
        .await
        .unwrap();
    let mut request = conversations::prompt_request("check", "wecom", None);
    request.options.notification = Some(
        serde_json::from_value(json!({
            "mode":"on_condition","conditions":["failed"]
        }))
        .unwrap(),
    );
    let run = conversations::enqueue_turn(&f.state, &session, request)
        .await
        .unwrap();
    let mut task = f.claim().await;
    let policy = run.notification().unwrap();
    let (send, mut messages) = tokio::sync::mpsc::unbounded_channel();
    let relay = deliver_filtered(&f.state, &run, &policy, "local", |text| {
        std::future::ready(send.send(text).is_ok())
    });
    let worker = async {
        let request = event(
            &session.id,
            "prompt.approval.requested",
            json!({"run_id":task.id,"approval_id":"question","title":"Select an option","detail":"private argument"}),
        );
        assert!(f
            .state
            .store
            .append_prompt_delta(&task, &request)
            .await
            .unwrap());
        let notice = messages.recv().await.unwrap();
        assert!(notice.contains("approval") && !notice.contains("private argument"));
        assert_eq!(f.get("inbox").await["counts"]["pending_approvals"], 1);
        task.status = "failed".into();
        task.updated_at = now();
        task.completed_at = Some(task.updated_at.clone());
        assert!(f
            .state
            .store
            .finish_claimed_task(&task, None, None)
            .await
            .unwrap());
        assert!(messages.recv().await.unwrap().contains("failed"));
    };
    let (delivery, ()) = tokio::time::timeout(std::time::Duration::from_secs(15), async {
        tokio::join!(relay, worker)
    })
    .await
    .unwrap();
    delivery.unwrap();
    assert_eq!(f.get("inbox").await["counts"]["pending_approvals"], 0);
}

#[tokio::test(start_paused = true)]
async fn wecom_requires_the_matching_transport_acknowledgement() {
    let f = Fixture::new().await;
    let state = &f.state;
    let route = Channel {
        id: "events".into(),
        channel_type: "wecom".into(),
        ..Default::default()
    };
    let (sender, mut writer) = tokio::sync::mpsc::unbounded_channel();
    let (stale, _other) = tokio::sync::mpsc::unbounded_channel();
    let key = crate::wecom_connection_key(&state.account_id, &route.id);
    state.wecom_connections.lock().await.insert(
        key.clone(),
        crate::WecomConnection {
            sender: sender.clone(),
            reply: None,
            pending_notifications: Default::default(),
        },
    );
    for code in [0, 123] {
        let send = wecom::send(state, &route.id, &sender, "r", json!({"text":"test"}));
        let reply = async {
            assert_eq!(writer.recv().await.unwrap()["text"], "test");
            let ack = |errcode: i32| json!({"headers":{"req_id":"r"},"errcode":errcode});
            crate::handle_wecom_frame(state, &route, &stale, ack(123)).await;
            crate::handle_wecom_frame(state, &route, &sender, ack(code)).await;
        };
        let (accepted, ()) = tokio::join!(send, reply);
        assert_eq!(accepted, code == 0);
    }
    let unacknowledged = wecom::send(state, &route.id, &sender, "expired", json!({}));
    let expire = async {
        writer.recv().await.unwrap();
        tokio::time::advance(std::time::Duration::from_secs(11)).await;
    };
    let (accepted, ()) = tokio::join!(unacknowledged, expire);
    assert!(!accepted);
    assert!(state.wecom_connections.lock().await[&key]
        .pending_notifications
        .is_empty());
    let send = wecom::send(state, &route.id, &sender, "r", json!({}));
    let disconnect = async {
        writer.recv().await.unwrap();
        state.wecom_connections.lock().await.remove(&key);
    };
    let (accepted, ()) = tokio::join!(send, disconnect);
    assert!(!accepted);
}

#[tokio::test]
async fn filtered_channels_skip_routine_delivery_and_record_failed_attempts() {
    let f = Fixture::new().await;
    let session = personal::ensure_personal_session(&f.state, "watch")
        .await
        .unwrap();
    let mut channel = Channel {
        id: "events".into(),
        channel_type: "feishu".into(),
        ..Default::default()
    };
    for (config, expected) in [
        (json!("silent"), 0),
        (json!({"mode":"on_condition","conditions":["failed"]}), 0),
        (
            json!({"mode":"on_condition","conditions":[{"result_contains":"clear"}]}),
            1,
        ),
    ] {
        channel.route.insert("notification".into(), config);
        let mut request = conversations::prompt_request("check", "feishu", None);
        request.options.notification = channel_policy(&channel).unwrap();
        let run = conversations::enqueue_turn(&f.state, &session, request)
            .await
            .unwrap();
        assert_eq!(f.execute().await.status, "completed");
        let mut attempts = Vec::new();
        deliver_filtered(
            &f.state,
            &run,
            &run.notification().unwrap(),
            &channel.id,
            |text| {
                attempts.push(text);
                std::future::ready(false)
            },
        )
        .await
        .unwrap();
        assert_eq!(attempts.len(), expected);
        let issues = f.get("inbox?kind=delivery_issue").await;
        assert_eq!(issues["items"].as_array().unwrap().len(), expected);
        if expected > 0 {
            assert_eq!(attempts, ["all clear"]);
            assert_eq!(issues["items"][0]["target"]["run_id"], run.id);
        }
    }
}
