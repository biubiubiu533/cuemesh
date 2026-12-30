//! Real router, disk-backed SQLite, offline JSON-RPC peer and both transports.
use super::*;

async fn mcp(f: &Fixture, args: Value) -> Value {
    let response = f
        .app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/mcp/super-agent")
                .header("content-type", "application/json")
                .body(Body::from(
                    json!({"jsonrpc":"2.0","id":1,"method":"tools/call",
            "params":{"name":"sa_run","arguments":args}})
                    .to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let body = axum::body::to_bytes(response.into_body(), 1024 * 1024)
        .await
        .unwrap();
    let frame: Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(frame["result"]["isError"], false, "{frame}");
    frame["result"]["structuredContent"].clone()
}

async fn begin(f: &Fixture, scenario: &str) -> (TaskRecord, tokio::task::JoinHandle<()>) {
    let run = f.run("codex", scenario).await;
    let task = f.claim().await;
    assert_eq!(task.id, run);
    let worker = f.state.clone();
    let claim = task.clone();
    let execution = tokio::spawn(async move { execute_task(&worker, claim).await });
    (task, execution)
}

#[tokio::test]
async fn slow_codex_stop_preserves_a_queued_follow_up() {
    for (case, waiting) in [
        ("stream-fixture", "prompt.delta"),
        ("gateway-fixture", "prompt.approval.requested"),
    ] {
        let dir = tempfile::tempdir().unwrap();
        let f = Fixture::open(dir.path()).await;
        let (task, execution) = begin(&f, &format!("confirmed-stop slow-stop {case}")).await;
        f.wait_event(&task, waiting).await;
        f.api(&format!("runs/{}/cancel", task.id), json!({})).await;
        let next = f.run("codex", "continue").await;
        timeout(Duration::from_secs(8), execution)
            .await
            .unwrap()
            .unwrap();
        let stopped = f.state.store.get_task(&task.id).await.unwrap().unwrap();
        assert_eq!(stopped.status, "cancelled");
        assert!(!stopped.needs_reconciliation(), "{case}");
        let claimed = f.claim().await;
        assert_eq!(claimed.id, next);
        assert_eq!(claimed.session_id, task.session_id);
        assert_eq!(claimed.attempts, 1);
    }
}

#[tokio::test]
async fn codex_stop_requires_the_matching_terminal_receipt_before_resend() {
    for (case, confirmed) in [
        ("approval-fixture", true),
        ("stream-fixture", true),
        ("gateway-fixture", true),
        ("wrong-request gateway-fixture", false),
        ("wrong-args gateway-fixture", false),
        ("parallel gateway-fixture", false),
        ("notify-first approval-fixture", true),
        ("wrong-turn approval-fixture", false),
        ("wrong-thread approval-fixture", false),
        ("no-ack approval-fixture", false),
        ("ack-only approval-fixture", false),
    ] {
        let dir = tempfile::tempdir().unwrap();
        let f = Fixture::open(dir.path()).await;
        let (task, execution) = begin(&f, &format!("confirmed-stop {case}")).await;
        let waiting = if case == "stream-fixture" {
            "prompt.delta"
        } else {
            "prompt.approval.requested"
        };
        f.wait_event(&task, waiting).await;
        f.api(&format!("runs/{}/cancel", task.id), json!({})).await;
        timeout(Duration::from_secs(8), execution)
            .await
            .unwrap()
            .unwrap();
        let stopped = f.state.store.get_task(&task.id).await.unwrap().unwrap();
        assert_eq!(stopped.status, "cancelled");
        assert_eq!(stopped.needs_reconciliation(), !confirmed, "{case}");
        let (status, _) = f
            .request(
                "personal/codex/runs",
                json!({"content":"continue","lane":"worker"}),
            )
            .await;
        if confirmed {
            assert!(status.is_success(), "{case}: {status}");
            assert_eq!(f.state.store.list_tasks().await.unwrap().len(), 2);
        } else {
            assert_eq!(status, StatusCode::CONFLICT, "{case}");
            assert_eq!(f.state.store.list_tasks().await.unwrap().len(), 1);
        }
    }
}

fn answer(id: &str) -> Value {
    json!({"kind":"answer","idempotency_key":"respond",
    "payload":{"request_id":id,"content":{
        "project":"private-project","frames":4,"overwrite":false,"quality":"high","views":["left","right"]
    }}})
}

#[tokio::test]
async fn all_six_signals_share_one_inbox_across_http_mcp_and_restart() {
    let dir = tempfile::tempdir().unwrap();
    let f = Fixture::open(dir.path()).await;
    let (task, execution) = begin(&f, "chain form-fixture").await;
    let id = &task.id;
    let path = format!("runs/{id}/control");
    f.wait_event(&task, "prompt.input.requested").await;
    let run = f.api(&format!("runs/{id}"), Value::Null).await;
    assert_eq!(run["waiting_reason"], "waiting_for_input");
    let request = &run["questions"][0];
    let question = request["request_id"].as_str().unwrap();
    assert_eq!(request["session_id"], "personal_codex");
    assert_eq!(request["run_id"], *id);
    assert_eq!(request["question"], "Where should the result go?");
    assert_eq!(
        request["requested_schema"]["properties"]["frames"]["maximum"],
        20
    );
    assert!(!request.to_string().contains("private-prefill"));
    let needs = mcp(&f, json!({"action":"needs_you"})).await;
    assert_eq!(needs["counts"]["input_requests"], 1);
    assert_eq!(needs["items"][0]["request_id"], question);
    assert_eq!(needs["items"][0]["kind"], "input_request");
    let pending = mcp(&f, json!({"action":"controls","run_id":id})).await;
    assert_eq!(pending["questions"][0], *request);

    for invalid in [
        json!({}),
        json!({"project":"a"}),
        json!(false),
        json!({"project":"test","frames":0,"overwrite":true}),
        json!({"project":"test","frames":1.4,"overwrite":true}),
        json!({"project":"test","frames":1,"overwrite":"yes"}),
        json!({"project":"test","frames":1,"overwrite":true,"more":"unexpected"}),
        json!({"project":"test","frames":1,"overwrite":true,"quality":"medium"}),
        json!({"project":"test","frames":1,"overwrite":true,"views":["left","left"]}),
    ] {
        let mut invalid_answer = answer(question);
        invalid_answer["payload"]["content"] = invalid;
        assert_eq!(
            f.request(&path, invalid_answer).await.0,
            StatusCode::BAD_REQUEST
        );
    }
    let note = f.input(id, "I am not an approval").await;
    assert_eq!(note["reason"], "waiting_for_input");
    let mut command = answer(question);
    command["action"] = json!("control");
    command["run_id"] = json!(id);
    let accepted = mcp(&f, command).await;
    assert_eq!(accepted["outcome"], "answered");
    assert_eq!(accepted["source"], "mcp");
    assert_eq!(f.api(&path, answer(question)).await, accepted);
    f.wait_event(&task, "prompt.approval.requested").await;
    assert_eq!(
        f.api("inbox/needs-you", Value::Null).await["counts"]["input_requests"],
        0
    );
    let held = f
        .api(
            &path,
            json!({"kind":"takeover","source":"web-chat","idempotency_key":"hold"}),
        )
        .await;
    assert_eq!(held["outcome"], "taken_over");
    let cards = f
        .api("sessions/personal_codex/approvals", Value::Null)
        .await;
    let approval = cards["approvals"][0]["approval_id"].as_str().unwrap();
    let decision_path = format!("runs/{id}/approvals/{approval}");
    let wrong = f
        .request(
            &decision_path,
            json!({
                "session_id":"foreign", "option_id":"accept", "idempotency_key":"choice"
            }),
        )
        .await;
    assert_eq!(wrong.0, StatusCode::CONFLICT);
    assert_eq!(
        f.api("sessions/personal_codex/approvals", Value::Null)
            .await["approvals"][0]["approval_id"],
        approval
    );
    let result = f
        .api(
            &decision_path,
            json!({"session_id":"personal_codex","option_id":"accept","idempotency_key":"choice"}),
        )
        .await;
    assert_eq!(result["session_id"], "personal_codex");
    assert_eq!(result["run_id"], *id);
    assert_eq!(result["approval_id"], approval);
    assert_eq!(result["option_id"], "accept");
    assert_eq!(result["status"], "resolved");
    assert_eq!(result["control"]["actor"], "local-owner");
    assert!(timeout(
        Duration::from_millis(250),
        f.wait_event(&task, "prompt.delta")
    )
    .await
    .is_err());
    let resumed = mcp(
        &f,
        json!({"action":"control","run_id":id,"kind":"hand_back","idempotency_key":"resume"}),
    )
    .await;
    assert_eq!(resumed["outcome"], "handed_back");
    f.wait_event(&task, "prompt.delta").await;
    let cancel = f.api(&format!("tasks/{id}/cancel"), json!({})).await;
    assert!(matches!(
        cancel["status"].as_str(),
        Some("cancel_requested" | "cancelled")
    ));
    timeout(Duration::from_secs(12), execution)
        .await
        .unwrap()
        .unwrap();
    let page = f.api(&path, Value::Null).await;
    assert_eq!(page["status"], "cancelled");
    assert_eq!(page["taken_over"], false);
    assert_eq!(page["questions"], json!([]));
    let events = page["events"].as_array().unwrap();
    assert_eq!(events.len(), 6, "{page}");
    for (index, kind) in [
        "steer",
        "answer",
        "takeover",
        "approval_decision",
        "hand_back",
        "cancel",
    ]
    .iter()
    .enumerate()
    {
        let event = &events[index];
        assert_eq!(event["kind"], *kind);
        assert_eq!(event["seq"], index + 1);
        assert_eq!(event["actor"], "local-owner");
        for field in [
            "source",
            "outcome",
            "reason",
            "received_at",
            "id",
            "idempotency_key_hash",
        ] {
            assert!(event[field].as_str().is_some_and(|v| !v.is_empty()));
        }
    }
    assert_eq!(events[0], note["control"]);
    assert_eq!(events[1], accepted);
    assert_eq!(events[3], result["control"]);
    assert_eq!(
        f.api(&format!("{path}?after=2&limit=2"), Value::Null).await["events"],
        json!(&events[2..4])
    );
    let stream = f
        .app
        .clone()
        .oneshot(
            Request::builder()
                .uri(format!("/api/v1/runs/{id}/events"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    let body = axum::body::to_bytes(stream.into_body(), 1024 * 1024)
        .await
        .unwrap();
    let wire = std::str::from_utf8(&body).unwrap();
    assert_eq!(wire.matches("event: prompt.control").count(), 6, "{wire}");
    assert!(!wire.contains("private-project"));
    assert!(!wire.contains("private-prefill"));
    let peer = Fixture::open(dir.path()).await;
    assert_eq!(peer.api(&path, answer(question)).await, accepted);
    let mut conflict = answer(question);
    conflict["payload"]["content"]["frames"] = json!(7);
    assert_eq!(peer.request(&path, conflict).await.0, StatusCode::CONFLICT);
    assert_eq!(peer.api(&path, Value::Null).await, page);
    let late = peer
        .api(&path, json!({"kind":"cancel","idempotency_key":"late"}))
        .await;
    assert_eq!(late["outcome"], "refused");
    assert_eq!(late["reason"], "terminal_run");
    f.state.codex_warm.close_all().await;
}

#[tokio::test]
async fn super_run_long_poll_surfaces_the_child_question_and_cancel_uses_its_inbox() {
    let dir = tempfile::tempdir().unwrap();
    let f = Fixture::open(dir.path()).await;
    let started = f
        .api(
            "super/runs",
            json!({
                "agent_id":"acp","mode":"fast","goal":"collect inputs","record_evidence":false
            }),
        )
        .await;
    let super_id = started["id"].as_str().unwrap();
    let child = f.claim().await;
    f.state.store.ask_question(&child,cuemesh_persist::run_control::Question {
        request_id:"input_super".into(),run_id:child.id.clone(),session_id:child.session_id.clone().unwrap(),
        attempt:child.attempts,question:"Select a region".into(),
        requested_schema:json!({"type":"object","properties":{"region":{"type":"string"}}}),
        created_at:now(),expires_at:timestamp_after_seconds(60),
    }).await.unwrap();
    let waiting = timeout(
        Duration::from_secs(5),
        mcp(&f, json!({"action":"status","id":super_id,"wait_secs":60})),
    )
    .await
    .unwrap();
    assert_eq!(waiting["waiting_for_input"], true);
    assert_eq!(
        waiting["runs"][0]["questions"][0]["request_id"],
        "input_super"
    );
    let cancelled = f
        .api(&format!("super/runs/{super_id}/cancel"), json!({}))
        .await;
    assert_eq!(cancelled["status"], "cancelled");
    let page = f
        .api(&format!("runs/{}/control", child.id), Value::Null)
        .await;
    assert_eq!(page["events"][0]["kind"], "cancel");
    assert_eq!(page["events"][0]["actor"], "local-owner");
    assert_eq!(page["events"][0]["source"], "super");
    assert_eq!(page["questions"], json!([]));
}

#[tokio::test]
async fn channel_controls_require_the_preexisting_conversation_and_never_parse_chat() {
    let dir = tempfile::tempdir().unwrap();
    let f = Fixture::open(dir.path()).await;
    let original = f
        .api(
            "channels/bridge/ingress",
            json!({"event_id":"event-1","conversation_id":"chat-1","text":"start"}),
        )
        .await;
    let id = original["id"].as_str().unwrap();
    let path = format!("runs/{id}/control");
    let next = f
        .api(
            "channels/bridge/ingress",
            json!({"event_id":"event-2","conversation_id":"chat-1","text":"stop"}),
        )
        .await;
    assert_ne!(next["id"], id);
    assert_eq!(f.api(&path, Value::Null).await["events"], json!([]));
    let control = format!("channels/bridge/runs/{id}/control");
    let action =
        json!({"kind":"steer","payload":{"content":"new direction"},"idempotency_key":"event-3"});
    assert_eq!(
        f.request(&format!("{control}?conversation_id=chat-2"), action.clone())
            .await
            .0,
        StatusCode::NOT_FOUND
    );
    assert_eq!(f.api(&path, Value::Null).await["events"], json!([]));
    let result = f
        .api(&format!("{control}?conversation_id=chat-1"), action.clone())
        .await;
    assert_eq!(result["source"], "channel:bridge");
    assert_eq!(result["actor"], "local-owner");
    assert_eq!(f.api(&path, action).await, result);
    assert_eq!(f.api(&path, Value::Null).await["events"], json!([result]));
    assert_eq!(f.state.store.list_tasks().await.unwrap().len(), 2);
}

#[tokio::test]
async fn cancelling_a_form_withdraws_the_question_and_will_never_accept_a_late_answer() {
    let dir = tempfile::tempdir().unwrap();
    let f = Fixture::open(dir.path()).await;
    let (task, execution) = begin(&f, "cancel form-fixture").await;
    f.wait_event(&task, "prompt.input.requested").await;
    let id = &task.id;
    let path = format!("runs/{id}/control");
    let pending = f.api(&path, Value::Null).await;
    let question = pending["questions"][0]["request_id"].as_str().unwrap();
    let other = f.run("acp", "different run").await;
    let refused = f
        .api(&format!("runs/{other}/control"), answer(question))
        .await;
    assert_eq!(refused["reason"], "question_not_pending");
    assert_eq!(f.api(&path, Value::Null).await, pending);
    let peer = Fixture::open(dir.path()).await;
    assert_eq!(peer.api(&path, Value::Null).await, pending);
    assert_eq!(
        peer.request(&path, answer(question)).await.0,
        StatusCode::CONFLICT
    );
    f.api(&format!("runs/{id}/cancel"), json!({})).await;
    timeout(Duration::from_secs(12), execution)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(peer.api(&path, Value::Null).await["questions"], json!([]));
    assert_eq!(
        peer.api(&path, answer(question)).await["outcome"],
        "refused"
    );
    let events = peer
        .state
        .store
        .list_events(task.session_id.as_ref().unwrap(), -1)
        .await
        .unwrap();
    assert_eq!(
        events
            .iter()
            .filter(|e| e.event_type == "prompt.input.resolved")
            .count(),
        1
    );
    assert!(events
        .iter()
        .any(|e| e.event_type == "prompt.input.resolved" && e.data["outcome"] == "cancelled"));
    f.state.codex_warm.close_all().await;
}

#[tokio::test]
async fn expired_form_declines_without_content_and_provider_resumes() {
    let dir = tempfile::tempdir().unwrap();
    let f = Fixture::open(dir.path()).await;
    let (task, execution) = begin(&f, "expire form-fixture").await;
    timeout(Duration::from_secs(15), execution)
        .await
        .unwrap()
        .unwrap();
    let run = f.api(&format!("runs/{}", task.id), Value::Null).await;
    assert_eq!(run["status"], "completed", "{run}");
    assert_eq!(run["output"], "expired without an answer");
    assert!(run["waiting_reason"].is_null());
    let events = f
        .state
        .store
        .list_events(task.session_id.as_ref().unwrap(), -1)
        .await
        .unwrap();
    assert!(events
        .iter()
        .any(|e| e.event_type == "prompt.input.requested"
            && e.data["expiry_policy"] == "decline_and_resume"));
    assert!(events
        .iter()
        .any(|e| e.event_type == "prompt.input.resolved" && e.data["outcome"] == "expired"));
    assert!(f
        .state
        .store
        .pending_questions(None, 10)
        .await
        .unwrap()
        .is_empty());
    let refused = f
        .api(
            &format!("runs/{}/control", task.id),
            json!({"kind":"takeover","idempotency_key":"late"}),
        )
        .await;
    assert_eq!(refused["reason"], "terminal_run");
    f.state.codex_warm.close_all().await;
}

#[tokio::test]
async fn personal_preemption_retries_exactly_one_cancel_and_one_replacement() {
    let dir = tempfile::tempdir().unwrap();
    let f = Fixture::open(dir.path()).await;
    let run = f.run("acp", "old").await;
    let path = format!("personal/acp/runs/{run}/steer");
    let request = json!({"mode":"preempt","note":"replace","idempotency_key":"preempt-1"});
    let first = f.api(&path, request.clone()).await;
    assert_eq!(first["control"]["kind"], "cancel");
    assert_eq!(first["outcome"], "preempt");
    let peer = Fixture::open(dir.path()).await;
    let duplicate = peer.api(&path, request).await;
    assert_eq!(first["id"], duplicate["id"]);
    assert_eq!(first["control"], duplicate["control"]);
    assert_eq!(peer.state.store.list_tasks().await.unwrap().len(), 2);
    let other = json!({"mode":"preempt","note":"changed","idempotency_key":"preempt-1"});
    assert_eq!(peer.request(&path, other).await.0, StatusCode::CONFLICT);
    let late = peer
        .api(&path, json!({"mode":"stop","idempotency_key":"late-stop"}))
        .await;
    assert_eq!(late["outcome"], "refused");
    assert_eq!(late["cancelled_previous"], false);
    assert_eq!(peer.claim().await.id, first["id"]);
}

#[tokio::test]
async fn immutable_steering_receipt_and_provider_delivery_are_both_observable() {
    let dir = tempfile::tempdir().unwrap();
    let f = Fixture::open(dir.path()).await;
    let (task, execution) = begin(&f, "accept-fixture").await;
    let path = format!("runs/{}/control", task.id);
    f.wait_event(&task, "prompt.tool.started").await;
    let signal = json!({"kind":"steer","idempotency_key":"adjust","payload":{"content":"adjust"}});
    let receipt = f.api(&path, signal.clone()).await;
    assert_eq!(receipt["outcome"], "queued");
    timeout(Duration::from_secs(12), execution)
        .await
        .unwrap()
        .unwrap();
    let page = f.api(&path, Value::Null).await;
    assert_eq!(page["events"], json!([receipt]));
    assert_eq!(page["deliveries"][0]["outcome"], "steered");
    assert_eq!(f.api(&path, signal).await, receipt);
    let events = f
        .state
        .store
        .list_events(task.session_id.as_deref().unwrap(), -1)
        .await
        .unwrap();
    assert!(events
        .iter()
        .any(|e| e.event_type == "prompt.steer.delivery" && e.data == page["deliveries"][0]));
    f.state.codex_warm.close_all().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn duplicate_keys_race_once_across_stores_and_sources() {
    let dir = tempfile::tempdir().unwrap();
    let f = Fixture::open(dir.path()).await;
    let run = f.run("acp", "work").await;
    let peer = Fixture::open(dir.path()).await;
    let path = format!("runs/{run}/control");
    let note =
        json!({"kind":"steer","idempotency_key":"note","payload":{"content":"token=private-note"}});
    let mut from_desktop = note.clone();
    from_desktop["source"] = json!("desktop");
    let (one, two) = tokio::join!(f.api(&path, note), peer.api(&path, from_desktop));
    assert_eq!(one, two);
    assert!(!one.to_string().contains("private-note"));
    assert_eq!(f.api(&path, Value::Null).await["events"], json!([one]));
    let other =
        json!({"kind":"steer","idempotency_key":"note","payload":{"content":"token=changed"}});
    assert_eq!(peer.request(&path, other).await.0, StatusCode::CONFLICT);
    assert_eq!(
        f.request(&path, json!({"kind":"cancel","idempotency_key":"note"}))
            .await
            .0,
        StatusCode::CONFLICT
    );
    let task = f.claim().await;
    f.finish(task).await;
    let followup = f.claim().await;
    assert_eq!(followup.prompt, "token=[REDACTED]");
    assert_eq!(f.state.store.list_tasks().await.unwrap().len(), 2);
}
