use super::*;

async fn connect(app: &Router, session: &str, greeting: bool) -> Value {
    let (status, value) = json_request(
        app,
        "POST",
        "/api/v1/live/sessions",
        Some(json!({
            "sdp":"v=0\r\n","sessionId":session,"reconnectGreeting":greeting,"replaceExisting":true
        })),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{value}");
    value
}

#[tokio::test]
async fn personal_replay_uses_original_lane_and_keeps_reusable_preferences_separate() {
    let (backend, _, _) = StubBackend::ok("v=0\r\n");
    let dir = tempfile::tempdir().unwrap();
    let state = test_state(backend)
        .await
        .with_personal_directory(dir.path().to_owned());
    let app = router(state.clone());
    let path = "/api/v1/personal/voxy/runs";
    for lane in ["auto", "parallel", "worker", "serial"] {
        let headers = [("idempotency-key", lane)];
        let body = json!({"content":"Summarize a result","lane":lane,"source":"desktop"});
        let (status, first) = json_request(&app, "POST", path, Some(body.clone()), &headers).await;
        assert_eq!(status, StatusCode::ACCEPTED, "{first}");
        let (status, replayed) = json_request(&app, "POST", path, Some(body), &headers).await;
        assert_eq!(status, StatusCode::ACCEPTED, "{replayed}");
        assert_eq!(first["lane_id"], replayed["lane_id"]);
        assert_eq!(first["user_task_id"], replayed["user_task_id"]);
        assert!(first["user_task_id"].is_string());
        let (status, _) = json_request(
            &app,
            "POST",
            path,
            Some(json!({"content":"Changed","lane":lane})),
            &headers,
        )
        .await;
        assert_eq!(status, StatusCode::CONFLICT);
    }
    let (status, pref) = json_request(
        &app,
        "POST",
        path,
        Some(json!({"content":"Remember: prefer compact summaries"})),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::ACCEPTED, "{pref}");
    assert!(pref.get("user_task_id").is_none());
    let (_, tasks) = json_request(&app, "GET", "/api/v1/user-tasks", None, &[]).await;
    assert_eq!(tasks["items"].as_array().unwrap().len(), 4);
}

async fn utter(app: &Router, call: &str, req: Value) -> (StatusCode, Value) {
    json_request(
        app,
        "POST",
        &format!("/api/v1/live/sessions/{call}/utterances"),
        Some(req),
        &[],
    )
    .await
}

#[tokio::test]
async fn typed_and_spoken_requests_correct_by_alias_and_isolate_accounts() {
    let (backend, _, _) = StubBackend::ok("v=0\r\n");
    let dir = tempfile::tempdir().unwrap();
    let state = test_state(backend)
        .await
        .with_accounts_directory(dir.path().to_owned());
    let (session, call, _) = open_call(&state).await;
    let app = router(state.clone());
    let typed = json!({"content":"Write a long original outline","user_task":{"alias":"A","summary":"Draft outline"}});
    let path = format!("/api/v1/sessions/{session}/runs");
    let (status, a) = json_request(
        &app,
        "POST",
        &path,
        Some(typed.clone()),
        &[("idempotency-key", "typed-a")],
    )
    .await;
    assert_eq!(status, StatusCode::ACCEPTED, "{a}");
    let (_, replay) = json_request(
        &app,
        "POST",
        &path,
        Some(typed),
        &[("idempotency-key", "typed-a")],
    )
    .await;
    assert_eq!(a["id"], replay["id"]);
    assert_eq!(a["user_task_id"], replay["user_task_id"]);
    let a_id = a["user_task_id"].as_str().unwrap();
    let a_uri = format!("/api/v1/user-tasks/{a_id}");
    let (status, note) = json_request(
        &app,
        "PATCH",
        &a_uri,
        Some(json!({"revision":1,
        "change":{"op":"note","kind":"next_step","text":"Verify the dry run"}})),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{note}");
    let (status, b) = utter(
        &app,
        &call,
        json!({"text":"Read the scene","utteranceId":"b"}),
    )
    .await;
    assert_eq!(status, StatusCode::ACCEPTED, "{b}");
    assert_ne!(b["userTaskId"], a_id);
    for req in [
        json!({"text":"people nearby","utteranceId":"bg1","addressedToAgent":false}),
        json!({"text":"stop","utteranceId":"bg2","background":true}),
        json!({"text":"[noise]","utteranceId":"bg3"}),
    ] {
        let (_, ignored) = utter(&app, &call, req).await;
        assert_eq!(ignored["ignored"], true);
    }
    let (status, ambiguous) = utter(
        &app,
        &call,
        json!({"text":"change it to blue","utteranceId":"ambiguous"}),
    )
    .await;
    assert_eq!(status, StatusCode::CONFLICT, "{ambiguous}");
    assert_eq!(state.store.list_tasks().await.unwrap().len(), 2);
    let (status, corrected) = utter(
        &app,
        &call,
        json!({"text":"Correct task A: shorten to one page","utteranceId":"c"}),
    )
    .await;
    assert_eq!(status, StatusCode::ACCEPTED, "{corrected}");
    assert_eq!(corrected["userTaskId"], a_id);
    assert_eq!(
        state
            .store
            .get_task(b["runId"].as_str().unwrap())
            .await
            .unwrap()
            .unwrap()
            .status,
        "queued"
    );
    let (_, results) = json_request(
        &app,
        "GET",
        "/api/v1/user-tasks?status=queued&q=shorten",
        None,
        &[],
    )
    .await;
    assert_eq!(results["items"].as_array().unwrap().len(), 1);
    let (_, record) = json_request(&app, "GET", &a_uri, None, &[]).await;
    assert_eq!(record["runs"].as_array().unwrap().len(), 2);
    assert_eq!(record["history"][0]["detail"]["summary_source"], "supplied");
    assert_eq!(record["history"][1]["detail"]["text"], "Verify the dry run");
    assert_eq!(record["history"][3]["detail"]["call_id"], call);
    assert!(!record.to_string().contains("long original"));
    let original_uri = format!("{a_uri}/requests/{}", a["id"].as_str().unwrap());
    let (_, original) = json_request(&app, "GET", &original_uri, None, &[]).await;
    assert_eq!(
        original["redacted_request"],
        "Write a long original outline"
    );
    let (_, export) = json_request(&app, "GET", &format!("{a_uri}/export"), None, &[]).await;
    assert_eq!(export["record"], record);
    let (_, temporary) = state
        .accounts
        .create_account("other-user", None, BTreeMap::new(), false)
        .unwrap();
    for path in [&a_uri, &original_uri, &format!("{a_uri}/export")] {
        let (status, body) =
            json_request(&app, "GET", path, None, &[("x-cuemesh-token", &temporary)]).await;
        assert_eq!(status, StatusCode::NOT_FOUND, "{body}");
        assert!(!body.to_string().contains("outline"));
    }
    let (_, list) = json_request(
        &app,
        "GET",
        "/api/v1/user-tasks",
        None,
        &[("x-cuemesh-token", &temporary)],
    )
    .await;
    assert_eq!(list["items"], json!([]));
}

#[tokio::test]
async fn echo_and_provider_events_share_a_receipt_across_reconnects() {
    let (backend, _, _) = StubBackend::ok("v=0\r\n");
    let state = test_state(backend).await;
    let (session, call, _) = open_call(&state).await;
    let app = router(state.clone());
    let first = json!({"text":"Check lighting","utteranceId":"srv_provider"});
    let second = json!({"text":"Check lighting","utteranceId":"client-1"});
    let (a, b) = tokio::join!(
        utter(&app, &call, first.clone()),
        utter(&app, &call, second.clone())
    );
    assert_eq!(a.0, StatusCode::ACCEPTED, "{}", a.1);
    assert_eq!(b.0, StatusCode::ACCEPTED, "{}", b.1);
    assert_eq!(a.1["runId"], b.1["runId"]);
    let next = connect(&app, &session, false).await;
    let id = next["callId"].as_str().unwrap();
    for replay in [first, second] {
        let (_, reply) = utter(&app, id, replay).await;
        assert_eq!(reply["replayed"], true, "{reply}");
        assert_eq!(reply["runId"], a.1["runId"]);
    }
    assert_eq!(state.store.list_tasks().await.unwrap().len(), 1);
    let one = admit_voice_turn(&app, id, "next-1", "Next page").await;
    let two = admit_voice_turn(&app, id, "next-2", "Next page").await;
    assert_ne!(one, two);
}

#[tokio::test]
async fn resume_requires_one_matching_task_and_rehydrates_only_its_evidence() {
    let (backend, _, _) = StubBackend::ok("v=0\r\n");
    let state = test_state(backend).await;
    let (session, call, _) = open_call(&state).await;
    let app = router(state.clone());
    let run = admit_voice_turn(&app, &call, "first", "Prepare a report").await;
    state.store.cancel_task(&run, &now()).await.unwrap();
    let task = state.store.task_for_run(&run).await.unwrap().unwrap();
    let (_,note)=json_request(&app,"PATCH",&format!("/api/v1/user-tasks/{}",task.id),Some(json!({
        "revision":task.revision,"change":{"op":"note","kind":"next_step","text":"Check receipt 17"}
    })),&[]).await;
    assert_eq!(note["id"], task.id);
    let next = connect(&app, &session, true).await;
    assert_eq!(next["recovery"]["can_offer_resume"], true);
    let id = next["callId"].as_str().unwrap();
    let (_, resumed) = utter(&app, id, json!({"text":"Continue","utteranceId":"second"})).await;
    assert_eq!(resumed["userTaskId"], task.id);
    let record = state
        .store
        .get_task(resumed["runId"].as_str().unwrap())
        .await
        .unwrap()
        .unwrap();
    let checkpoint = user_tasks::turn_checkpoint(&state, &record)
        .await
        .unwrap()
        .unwrap();
    assert!(checkpoint.contains("Check receipt 17"));
    assert!(checkpoint.contains("Prepare a report"));
    assert!(!checkpoint.contains("gateway_session"));
    let (status, _) = utter(&app, id, json!({"text":"Resume","utteranceId":"third"})).await;
    assert_eq!(status, StatusCode::CONFLICT);
    assert_eq!(state.store.list_tasks().await.unwrap().len(), 2);
}

#[tokio::test]
async fn reconnect_preserves_uncertainty_and_never_resubmits_the_original() {
    let (backend, _, _) = StubBackend::ok("v=0\r\n");
    let state = test_state(backend).await;
    let (session, call, _) = open_call(&state).await;
    let app = router(state.clone());
    let input = json!({"text":"Apply setting once","utteranceId":"clip-1"});
    let (_, first) = utter(&app, &call, input.clone()).await;
    let run = first["runId"].as_str().unwrap();
    let id = first["userTaskId"].as_str().unwrap();
    let active = claim_and_start(&state, &session, run).await;
    let detail = state.store.user_task(id).await.unwrap();
    assert_eq!(detail.task.status, "active");
    let (_,note)=json_request(&app,"PATCH",&format!("/api/v1/user-tasks/{id}"),Some(json!({
        "revision":detail.task.revision,"change":{"op":"note","kind":"evidence","text":"receipt-42"}
    })),&[]).await;
    assert_eq!(note["id"], id);
    json_request(
        &app,
        "DELETE",
        &format!("/api/v1/live/sessions/{call}"),
        None,
        &[],
    )
    .await;
    let expired = (Utc::now() + ChronoDuration::hours(1)).to_rfc3339();
    state.store.recover_running_tasks(&expired).await.unwrap();
    assert!(state
        .store
        .get_task(&active.id)
        .await
        .unwrap()
        .unwrap()
        .needs_reconciliation());
    let (status, reset) = json_request(
        &app,
        "POST",
        &format!("/api/v1/sessions/{session}/reset"),
        None,
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{reset}");
    assert_eq!(reset["acknowledged_runs"], 0);
    assert_eq!(reset["task_recovery"]["needs_reconciliation"], true);
    assert_eq!(reset["task_recovery"]["checkpoints"][0]["task"]["id"], id);
    let next = connect(&app, &session, true).await;
    assert_eq!(next["reconnected"], true);
    assert_eq!(next["recovery"]["can_offer_resume"], false);
    assert_eq!(next["recovery"]["needs_reconciliation"], true);
    assert_eq!(next["recovery"]["unresolved_run_ids"][0], run);
    assert_eq!(
        next["recovery"]["checkpoints"][0]["notes"][0]["detail"]["text"],
        "receipt-42"
    );
    assert!(state
        .store
        .reconciliation_receipt(&session, run)
        .await
        .is_err());
    let next_call = next["callId"].as_str().unwrap();
    let (_, retry) = utter(&app, next_call, input).await;
    assert_eq!(retry["runId"], run);
    assert_eq!(retry["userTaskId"], id);
    assert_eq!(retry["replayed"], true);
    let (status, _) = utter(
        &app,
        next_call,
        json!({"text":"Different change","utteranceId":"clip-1"}),
    )
    .await;
    assert_eq!(status, StatusCode::CONFLICT);
    let (status, _) = utter(
        &app,
        next_call,
        json!({"text":"Please try again","utteranceId":"clip-2"}),
    )
    .await;
    assert_eq!(status, StatusCode::CONFLICT);
    assert_eq!(state.store.list_tasks().await.unwrap().len(), 1);
    assert!(state
        .store
        .reconciliation_receipt(&session, run)
        .await
        .is_err());
    state
        .store
        .acknowledge_uncertain(&session, run, "verified against receipt-42")
        .await
        .unwrap();
    let current = state.store.user_task(id).await.unwrap();
    assert_eq!(current.history.last().unwrap().kind, "reconciled");
    assert!(!current.runs[0].needs_reconciliation);
    assert_eq!(
        current.task.blocker.as_deref(),
        Some("review_before_resume")
    );
    let req = json!({"revision":current.task.revision,"change":{"op":"complete","outcome":"confirmed receipt-42"}});
    let (status, done) = json_request(
        &app,
        "PATCH",
        &format!("/api/v1/user-tasks/{id}"),
        Some(req),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{done}");
    let last = connect(&app, &session, false).await;
    assert_eq!(last["recovery"]["checkpoints"], json!([]));
    assert_eq!(state.store.user_task(id).await.unwrap().task.status, "done");
    assert_eq!(state.store.list_tasks().await.unwrap().len(), 1);
    let (status, reopened) = utter(
        &app,
        last["callId"].as_str().unwrap(),
        json!({
            "text":"Open this task again for review","utteranceId":"review",
            "userTask":{"intent":"reopen","targetId":id}
        }),
    )
    .await;
    assert_eq!(status, StatusCode::ACCEPTED, "{reopened}");
    assert_eq!(reopened["userTaskId"], id);
    assert_eq!(
        state.store.user_task(id).await.unwrap().task.status,
        "queued"
    );
}

#[tokio::test(start_paused = true)]
async fn greeting_is_opt_in_and_yields_to_partial_speech_while_reconnecting_observers() {
    let (backend, _, _) = StubBackend::ok("v=0\r\n");
    let state = test_state(backend).await;
    let (session, call, _) = open_call(&state).await;
    let app = router(state.clone());
    let run = admit_voice_turn(
        &app,
        &call,
        "open",
        "Read current status of the repository files and compare all details",
    )
    .await;
    let next = connect(&app, &session, true).await;
    let next_id = next["callId"].as_str().unwrap();
    let active = state.live_calls.calls.lock().await[next_id].clone();
    assert_eq!(active.active_run.lock().await.as_ref().unwrap().run_id, run);
    assert_eq!(next["recovery"]["can_offer_resume"], false);
    tokio::task::yield_now().await;
    tokio::time::advance(Duration::from_secs(1)).await;
    tokio::task::yield_now().await;
    assert!(active
        .history
        .lock()
        .await
        .1
        .iter()
        .any(|e| e.event == "live.greeting" && e.data["canOfferResume"] == false));
    utter(
        &app,
        next_id,
        json!({"text":"hello","utteranceId":"partial","final":false}),
    )
    .await;
    assert!(active
        .history
        .lock()
        .await
        .1
        .iter()
        .any(|e| e.event == "live.greeting.cancelled"));
    let next = connect(&app, &session, true).await;
    let early = next["callId"].as_str().unwrap();
    utter(
        &app,
        early,
        json!({"text":"hello","utteranceId":"partial","final":false}),
    )
    .await;
    tokio::time::advance(Duration::from_secs(1)).await;
    tokio::task::yield_now().await;
    let active = state.live_calls.calls.lock().await[early].clone();
    assert!(!active
        .history
        .lock()
        .await
        .1
        .iter()
        .any(|e| e.event == "live.greeting"));
    let (status, stopped) = json_request(
        &app,
        "POST",
        &format!("/api/v1/live/sessions/{early}/interrupt"),
        None,
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::ACCEPTED);
    assert_eq!(stopped["runId"], run);
    assert_eq!(state.store.list_tasks().await.unwrap().len(), 1);
}

#[test]
fn provider_event_ids_survive_reconnect_without_leaking_provider_values() {
    let (tx, mut rx) = mpsc::unbounded_channel();
    let previous = reconnect::TranscriptIds::default();
    let next = reconnect::TranscriptIds::default();
    let meta = json!({"itemId":"provider-item-123"});
    previous.send(&tx, "noise", &json!({"background":true}));
    previous.send(&tx, "noise", &json!({"addressedToAgent":false}));
    assert!(rx.try_recv().is_err());
    previous.send(&tx, "read the scene", &meta);
    next.send(&tx, "read the scene", &meta);
    let id = previous.take().unwrap();
    assert_eq!(next.take().as_deref(), Some(id.as_str()));
    assert!(!id.contains("provider-item-123"));
    next.send(&tx, "read the scene", &json!({"itemId":"new-message"}));
    assert_ne!(id, next.take().unwrap());
}
