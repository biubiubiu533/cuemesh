//! Cross-branch contracts: a dispatcher intake, run control, live delivery
//! and provider continuation must not compete for each other's keys.
use super::*;

#[tokio::test]
async fn held_adjustment_resumes_after_the_tool_and_records_both_delivery_phases() {
    let dir = tempfile::tempdir().unwrap();
    let f = Fixture::with_automation(dir.path(), true).await;
    std::fs::write(
        dir.path().join("steer_fixture.cjs"),
        include_str!("../steer/tests/codex.cjs"),
    )
    .unwrap();
    let id = f.run("codex", "mismatch-fixture").await;
    let task = f.claim().await;
    let runner = f.state.clone();
    let claim = task.clone();
    let execution = tokio::spawn(async move { execute_task(&runner, claim).await });
    f.wait_event(&task, "prompt.tool.started").await;
    let path = format!("runs/{id}/control");
    let hold = f
        .api(&path, json!({"kind":"takeover","idempotency_key":"hold"}))
        .await;
    let forward = format!("personal/codex/runs/{id}/steer");
    let input = json!({"mode":"forward","note":"adjust","idempotency_key":"n"});
    let admitted = f.api(&forward, input.clone()).await;
    assert_eq!(admitted["reason"], "taken_over");
    assert_eq!(admitted["delivery"], "queued");
    std::fs::write(dir.path().join("release"), b"ok").unwrap();
    f.wait_event(&task, "prompt.tool.completed").await;
    assert!(!f.state.store.runtime_ready(&task).await.unwrap());
    assert!(f.state.store.reserve_input(&task).await.unwrap().is_none());
    assert!(f
        .state
        .store
        .reserve_next_turn(&task, None)
        .await
        .unwrap()
        .is_none());
    let waiting = f.api(&path, Value::Null).await;
    assert_eq!(waiting["events"], json!([hold, admitted["control"]]));
    assert!(waiting["deliveries"][0]["delivered_run_id"].is_null());
    let resume = f
        .api(
            &path,
            json!({"kind":"hand_back","idempotency_key":"release"}),
        )
        .await;
    timeout(Duration::from_secs(12), execution)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        run_output(&f.state, &task).await.unwrap().as_deref(),
        Some("received once")
    );
    let finished = f.api(&path, Value::Null).await;
    assert_eq!(
        finished["events"],
        json!([hold, admitted["control"], resume])
    );
    let current = f.api(&forward, input).await;
    assert_eq!(current["control"], admitted["control"]);
    assert_eq!(current["input_id"], admitted["input_id"]);
    assert_eq!(current["reason"], "next_turn_accepted");
    assert_eq!(current["delivered_run_id"], id);
    assert_eq!(finished["deliveries"][0]["delivered_run_id"], id);
    let events = f
        .state
        .store
        .list_events(task.session_id.as_deref().unwrap(), -1)
        .await
        .unwrap();
    let phases: Vec<_> = events
        .iter()
        .filter(|e| e.event_type == "prompt.steer.delivery")
        .collect();
    assert_eq!(phases.len(), 2);
    assert_ne!(phases[0].id, phases[1].id);
    assert_eq!(phases[0].data["reason"], "next_turn");
    assert_eq!(phases[1].data, finished["deliveries"][0]);
    let released = events
        .iter()
        .find(|e| e.event_type == "prompt.control" && e.data["kind"] == "hand_back")
        .unwrap();
    assert!(released.seq < phases[0].seq && phases[0].seq < phases[1].seq);
    assert_eq!(f.state.store.list_tasks().await.unwrap().len(), 1);
    f.state.codex_warm.close_all().await;
}

#[tokio::test]
async fn ordinary_dispatch_while_a_form_is_open_is_intake_and_cannot_answer_it() {
    let dir = tempfile::tempdir().unwrap();
    let f = Fixture::open(dir.path()).await;
    let worker = f.run("codex", "work").await;
    let _background = f.claim().await;
    let path = format!("personal/codex/runs/{worker}/steer");
    let started = f
        .api(
            &path,
            json!({"note":"form-fixture","idempotency_key":"start"}),
        )
        .await;
    let dispatcher = f.claim().await;
    assert_eq!(started["id"], dispatcher.id);
    let runner = f.state.clone();
    let claim = dispatcher.clone();
    let execution = tokio::spawn(async move { execute_task(&runner, claim).await });
    let question = wait_for_runtime_event(&f.state, &dispatcher, "prompt.input.requested").await;
    let note = json!({"note":"allow","idempotency_key":"shared"});
    let queued = f.api(&path, note.clone()).await;
    assert_eq!(queued["reason"], "waiting_for_input");
    assert_eq!(queued["id"], dispatcher.id);
    let controls = format!("runs/{}/control", dispatcher.id);
    let waiting = f.api(&controls, Value::Null).await;
    assert_eq!(waiting["events"], json!([]));
    assert_eq!(
        waiting["questions"][0]["request_id"],
        question["request_id"]
    );
    let answer=f.api(&controls,json!({
        "kind":"answer","idempotency_key":"shared",
        "payload":{"request_id":question["request_id"],"content":{
            "project":"private-project","frames":4,"overwrite":false,"quality":"high","views":["left","right"]
        }}
    })).await;
    assert_eq!(answer["outcome"], "answered");
    timeout(Duration::from_secs(12), execution)
        .await
        .unwrap()
        .unwrap();
    let next = f.claim().await;
    assert!(next.prompt.ends_with("User message: allow"));
    let replay = f.api(&path, note).await;
    assert_eq!(replay["input_id"], queued["input_id"]);
    assert_eq!(replay["next_run_id"], next.id);
    assert_eq!(
        f.api(&controls, Value::Null).await["events"],
        json!([answer])
    );
    assert_eq!(
        f.state.store.control_page(&worker, 0, 10).await.unwrap()["events"],
        json!([])
    );
    assert_eq!(
        f.state
            .store
            .get_task(&worker)
            .await
            .unwrap()
            .unwrap()
            .status,
        "running"
    );
    f.state.codex_warm.close_all().await;
}

#[tokio::test]
async fn schema_upgrade_adopts_a_prior_fifo_receipt_without_a_second_send() {
    let dir = tempfile::tempdir().unwrap();
    let f = Fixture::open(dir.path()).await;
    let run = f.run("codex", "work").await;
    let task = f.claim().await;
    let key = "upgrade-note";
    let input = cuemesh_persist::SteerInput {
        id: "prior".into(),
        content: "adjust".into(),
        state: "queued".into(),
        fingerprint: Some(steer::fingerprint(key, &run, "adjust")),
    };
    f.state
        .store
        .submit_input(&run, &digest(&json!(key)), input)
        .await
        .unwrap()
        .unwrap();
    let reserved = f.state.store.reserve_input(&task).await.unwrap().unwrap();
    f.state
        .store
        .resolve_input(&task, &reserved.id, true)
        .await
        .unwrap();
    f.finish(task).await;
    drop(f);
    // Recreate the v3 storage shape with a populated pre-control FIFO.
    let raw = rusqlite::Connection::open(dir.path().join("steer.db")).unwrap();
    raw.execute_batch("DROP TABLE run_controls; DROP TABLE run_takeovers; DROP TABLE run_questions; PRAGMA user_version=3;").unwrap();
    drop(raw);
    let f = Fixture::open(dir.path()).await;
    let api = format!("runs/{run}/inputs");
    let request = json!({"content":"adjust","idempotency_key":key});
    let first = f.api(&api, request.clone()).await;
    assert_eq!(first["input_id"], "prior");
    assert_eq!(first["outcome"], "steered");
    let page = f.state.store.control_page(&run, 0, 10).await.unwrap();
    assert_eq!(page["events"], json!([first["control"]]));
    assert_eq!(f.api(&api, request).await, first);
    assert_eq!(
        f.request(&api, json!({"content":"changed","idempotency_key":key}))
            .await
            .0,
        StatusCode::CONFLICT
    );
    assert_eq!(f.state.store.list_tasks().await.unwrap().len(), 1);
    assert_eq!(
        f.state
            .store
            .list_messages("personal_codex")
            .await
            .unwrap()
            .iter()
            .filter(|m| m.content == "adjust")
            .count(),
        1
    );
}

#[tokio::test]
async fn a_nonsteerable_delivery_tracks_the_hold_without_mutating_admission() {
    let dir = tempfile::tempdir().unwrap();
    let f = Fixture::open(dir.path()).await;
    let run = f.run("acp", "in progress").await;
    let _claim = f.claim().await;
    let path = format!("runs/{run}/control");
    let before = f.input(&run, "before").await;
    assert_eq!(before["reason"], "runtime_has_no_steering");
    f.api(&path, json!({"kind":"takeover","idempotency_key":"hold"}))
        .await;
    let held = f.input(&run, "during").await;
    assert_eq!(held["reason"], "taken_over");
    assert_eq!(held["control"]["reason"], "taken_over");
    assert_eq!(f.input(&run, "before").await["reason"], "taken_over");
    let waiting = f.api(&path, Value::Null).await;
    assert!(waiting["deliveries"]
        .as_array()
        .unwrap()
        .iter()
        .all(|d| d["reason"] == "taken_over"));
    f.api(
        &path,
        json!({"kind":"hand_back","idempotency_key":"resume"}),
    )
    .await;
    let resumed = f.input(&run, "during").await;
    assert_eq!(resumed["control"], held["control"]);
    assert_eq!(resumed["reason"], "next_turn");
    assert_eq!(f.input(&run, "before").await, before);
    let page = f.api(&path, Value::Null).await;
    assert_eq!(page["events"].as_array().unwrap().len(), 4);
    assert_eq!(page["deliveries"][1]["reason"], resumed["reason"]);
}

#[tokio::test]
async fn invalid_preemption_and_a_revoked_grant_leave_no_new_control_or_delivery() {
    let dir = tempfile::tempdir().unwrap();
    let f = Fixture::open(dir.path()).await;
    let run = f.run("codex", "work").await;
    let _task = f.claim().await;
    let bad = json!({"mode":"preempt","note":"x".repeat(256*1024),"idempotency_key":"k"});
    assert_eq!(
        f.request(&format!("personal/codex/runs/{run}/steer"), bad)
            .await
            .0,
        StatusCode::BAD_REQUEST
    );
    let path = format!("runs/{run}/control");
    assert_eq!(f.api(&path, Value::Null).await["events"], json!([]));
    let note = json!({"kind":"steer","idempotency_key":"k","payload":{"content":"adjust"}});
    let admitted = f.api(&path, note.clone()).await;
    f.api(
        "sessions/personal_codex/policy/revoke",
        json!({"expected_revision":0}),
    )
    .await;
    assert_eq!(f.api(&path, note).await, admitted);
    let next = json!({"kind":"steer","idempotency_key":"different","payload":{"content":"adjust"}});
    assert_eq!(f.request(&path, next).await.0, StatusCode::CONFLICT);
    assert_eq!(f.api(&path, Value::Null).await["events"], json!([admitted]));
    assert_eq!(
        f.state.store.get_task(&run).await.unwrap().unwrap().status,
        "running"
    );
}
