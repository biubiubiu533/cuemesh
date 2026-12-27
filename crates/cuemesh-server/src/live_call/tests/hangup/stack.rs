//! Cross-feature regressions exercise the actual Live Call routes and the
//! isolated account stores. No provider process or desktop is started.
use super::*;

async fn call_input(app: &Router, call: &str, request: Value) -> Value {
    let (status, result) = json_request(
        app,
        "POST",
        &format!("/api/v1/live/sessions/{call}/utterances"),
        Some(request),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::ACCEPTED, "{result}");
    result
}

async fn replace(app: &Router, session: &str) -> Value {
    let (status, reply) = json_request(
        app,
        "POST",
        "/api/v1/live/sessions",
        Some(json!({
            "sessionId":session,"replaceExisting":true,"sdp":"v=0\r\n"
        })),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{reply}");
    reply
}

async fn completed_with_output(state: &AppState, mut run: TaskRecord, text: &str) {
    let mut reply =
        conversations::message_record(run.session_id.as_deref().unwrap(), "assistant", text);
    reply.id = conversations::assistant_id(&run);
    run.status = "completed".into();
    run.updated_at = now();
    run.completed_at = Some(run.updated_at.clone());
    assert!(state
        .store
        .finish_claimed_task(&run, Some(&reply), None)
        .await
        .unwrap());
}

async fn next(events: &mut broadcast::Receiver<LiveEvent>, name: &str) -> Value {
    timeout(Duration::from_secs(5), async {
        loop {
            let event = events.recv().await.unwrap();
            if event.event == name {
                return event.data;
            }
        }
    })
    .await
    .expect("expected live event")
}

#[tokio::test]
async fn interrupt_retry_cannot_target_the_next_run() {
    let (backend, spoken, _) = StubBackend::ok("v=0\r\n");
    let state = test_state(backend).await;
    let (session, id, _) = open_call(&state).await;
    let app = router(state.clone());
    let first = admit_voice_turn(&app, &id, "first", "First request").await;
    let second = admit_voice_turn(&app, &id, "second", "Second request").await;
    let key = [("idempotency-key", "interrupt-one")];
    let path = format!("/api/v1/live/sessions/{id}/interrupt");
    let (status, stopped) = json_request(&app, "POST", &path, None, &key).await;
    assert_eq!(status, StatusCode::ACCEPTED, "{stopped}");
    assert_eq!(stopped["runId"], first);
    assert_eq!(
        json_request(&app, "POST", &path, None, &key).await.1,
        stopped
    );
    let replacement = replace(&app, &session).await;
    let path = format!(
        "/api/v1/live/sessions/{}/interrupt",
        replacement["callId"].as_str().unwrap()
    );
    let (_, replay) = json_request(&app, "POST", &path, None, &key).await;
    assert_eq!(replay["runId"], first);
    assert_eq!(replay["replayed"], true);
    assert_eq!(
        state.store.get_task(&second).await.unwrap().unwrap().status,
        "queued"
    );
    assert!(
        state.store.control_page(&second, 0, 10).await.unwrap()["events"]
            .as_array()
            .unwrap()
            .is_empty()
    );
    assert!(spoken.lock().await.is_empty());
    state.live_calls.stop_all().await;
}

#[tokio::test]
async fn pending_form_remains_explicit_and_visible_on_reconnect() {
    let (backend, spoken, _) = StubBackend::ok("v=0\r\n");
    let state = test_state(backend).await;
    let (session, id, call) = open_call(&state).await;
    let app = router(state.clone());
    let first = admit_voice_turn(&app, &id, "request", "Review the current settings").await;
    let task = claim_and_start(&state, &session, &first).await;
    let mut events = call.events_tx.subscribe();
    let question = cuemesh_persist::run_control::Question {
        request_id: "form-1".into(),
        run_id: first.clone(),
        session_id: session.clone(),
        attempt: task.attempts,
        question: "Choose a version".into(),
        requested_schema: json!({"type":"object","properties":{"version":{"type":"string"}}}),
        created_at: now(),
        expires_at: timestamp_after_seconds(60),
    };
    state.store.ask_question(&task, question).await.unwrap();
    let requested = next(&mut events, "live.input.requested").await;
    assert_eq!(requested["request_id"], "form-1");
    let answer = call_input(
        &app,
        &id,
        json!({"text":"yes","utteranceId":"not-an-answer"}),
    )
    .await;
    assert!(answer.get("runId").is_none());
    let next_call = replace(&app, &session).await;
    assert_eq!(next_call["recovery"]["can_offer_resume"], false);
    assert_eq!(next_call["recovery"]["waiting_for_input"], true);
    assert_eq!(
        next_call["recovery"]["pending_inputs"][0]["request_id"],
        "form-1"
    );
    assert_eq!(
        state
            .store
            .pending_questions(Some(&first), 1)
            .await
            .unwrap()
            .len(),
        1
    );
    assert_eq!(state.store.list_tasks().await.unwrap().len(), 1);
    assert!(spoken.lock().await.is_empty());
    state.live_calls.stop_all().await;
}

#[tokio::test]
async fn controls_have_receipts_without_dispatch_speech_or_grants_on_reconnect() {
    let (backend, spoken, _) = StubBackend::ok("v=0\r\n");
    let state = test_state(backend).await;
    let (session, call, _) = open_call(&state).await;
    let app = router(state.clone());
    let change = json!({"text":"switch model to gpt-5.4","utteranceId":"choose"});
    let selection = call_input(&app, &call, change.clone()).await;
    assert_eq!(selection["control"], "model");
    assert_eq!(selection["modelRevision"], 1);
    assert!(selection.get("userTaskId").is_none());
    assert!(
        !state
            .live_calls
            .owns_utterance_run(&session, "choose")
            .await
    );
    let query = call_input(&app, &call, json!({"text":"status","utteranceId":"query"})).await;
    assert_eq!(query["control"], "status");
    assert_eq!(query["statusSnapshot"], true);
    let orphan = call_input(&app, &call, json!({"text":"yes","utteranceId":"late"})).await;
    assert_eq!(orphan["reason"], "no_pending_approval");
    assert!(state.store.list_tasks().await.unwrap().is_empty());
    assert!(state
        .store
        .list_messages(&session)
        .await
        .unwrap()
        .is_empty());
    let (_, tasks) = json_request(&app, "GET", "/api/v1/user-tasks", None, &[]).await;
    assert_eq!(tasks["items"], json!([]));

    let a = call_input(
        &app,
        &call,
        json!({"text":"Write draft","utteranceId":"first"}),
    )
    .await;
    let request = json!({"text":"Review materials","utteranceId":"second"});
    let b = call_input(&app, &call, request.clone()).await;
    let b_id = b["runId"].as_str().unwrap();
    assert_eq!(b["model"], "gpt-5.4");
    assert_eq!(b["modelRevision"], 1);
    assert!(state.live_calls.owns_utterance_run(&session, b_id).await);
    let stop = json!({"text":"stop","utteranceId":"stop-once"});
    let stopped = call_input(&app, &call, stop.clone()).await;
    assert_eq!(stopped["cancelledRunId"], a["runId"]);
    assert_eq!(stopped["control"], "stop");
    let echoed = call_input(
        &app,
        &call,
        json!({"text":"stop","utteranceId":"srv_stop_echo"}),
    )
    .await;
    assert_eq!(echoed["deduplicated"], true);
    assert_eq!(echoed["cancelledRunId"], a["runId"]);
    let current = replace(&app, &session).await;
    let new_id = current["callId"].as_str().unwrap();
    assert_eq!(current["modelRevision"], 0);
    for input in [
        change,
        stop,
        json!({"text":"stop","utteranceId":"srv_stop_echo"}),
    ] {
        let replay = call_input(&app, new_id, input).await;
        assert_eq!(replay["replayed"], true, "{replay}");
        assert_eq!(replay["sourceCallId"], call);
        assert!(replay.get("userTaskId").is_none());
    }
    let replay = call_input(&app, new_id, request).await;
    for key in ["model", "modelRevision", "userTaskId", "runId"] {
        assert_eq!(replay[key], b[key], "{key}");
    }
    assert_eq!(
        state.store.get_task(b_id).await.unwrap().unwrap().status,
        "queued"
    );
    assert!(!state.live_calls.owns_utterance_run(&session, b_id).await);
    assert_eq!(state.store.list_tasks().await.unwrap().len(), 2);
    assert!(spoken.lock().await.is_empty());
    let active = state.live_calls.calls.lock().await[new_id].clone();
    assert_eq!(active.execution.lock().await.revision, 0);
    let mut events = active.events_tx.subscribe();
    let claimed = claim_and_start(&state, &session, b_id).await;
    assert!(state
        .store
        .append_prompt_delta(
            &claimed,
            &event(
                &session,
                "prompt.options.accepted",
                json!({"run_id":b_id,"model":"gpt-5.4"})
            )
        )
        .await
        .unwrap());
    let model = next(&mut events, "live.run.model").await;
    assert_eq!(model["sourceCallId"], call);
    assert_eq!(model["status"], "verified");
    assert!(active.execution.lock().await.last_model_receipt.is_none());
    finish_completed(&state, claimed).await;
    state.live_calls.stop_all().await;
}

#[tokio::test]
async fn silent_and_conditional_voice_outcomes_keep_history_and_obey_final_receipts() {
    for (policy, result, notify) in [
        (json!("silent"), "Completed quietly", false),
        (
            json!({"mode":"on_condition","conditions":[{"result_contains":"ALERT"}]}),
            "No action",
            false,
        ),
        (
            json!({"mode":"on_condition","conditions":[{"result_contains":"ALERT"}]}),
            "ALERT: review",
            true,
        ),
    ] {
        let (backend, spoken, _) = StubBackend::ok("v=0\r\n");
        let state = test_state(backend).await;
        let (session, id, _) = open_call(&state).await;
        let app = router(state.clone());
        let input =
            json!({"text":"Confidential report","utteranceId":"quiet","notification":policy});
        let receipt = call_input(&app, &id, input.clone()).await;
        let run = receipt["runId"].as_str().unwrap();
        let user_task = receipt["userTaskId"].as_str().unwrap();
        let next_call = replace(&app, &session).await;
        let next_id = next_call["callId"].as_str().unwrap();
        let active = state.live_calls.calls.lock().await[next_id].clone();
        let mut events = active.events_tx.subscribe();
        assert_eq!(
            next_call["recovery"]["checkpoints"][0]["notification_filtered"],
            true
        );
        let mut recovery_prompt = String::new();
        reconnect::instructions(&mut recovery_prompt, &next_call["recovery"]);
        assert!(!recovery_prompt.contains("Confidential report"));
        let mut conflicting = input.clone();
        conflicting["notification"] = json!("always");
        let (status, _) = json_request(
            &app,
            "POST",
            &format!("/api/v1/live/sessions/{next_id}/utterances"),
            Some(conflicting),
            &[],
        )
        .await;
        assert_eq!(status, StatusCode::CONFLICT);
        let claim = claim_and_start(&state, &session, run).await;
        assert_eq!(json!(claim.notification()), policy);
        let delta = event(
            &session,
            "prompt.delta",
            json!({"run_id":run,"delta":"ALERT only in draft."}),
        );
        state
            .store
            .append_prompt_delta(&claim, &delta)
            .await
            .unwrap();
        completed_with_output(&state, claim, result).await;
        let done = next(&mut events, "live.reply.done").await;
        assert_eq!(done["notificationSuppressed"], !notify);
        assert_eq!(done["text"], result);
        if notify {
            timeout(Duration::from_secs(3), async {
                while spoken.lock().await.is_empty() {
                    tokio::task::yield_now().await;
                }
            })
            .await
            .unwrap();
        }
        assert_eq!(spoken.lock().await.len(), usize::from(notify));
        assert_eq!(
            state.store.user_task(user_task).await.unwrap().task.status,
            "done"
        );
        assert_eq!(state.store.list_messages(&session).await.unwrap().len(), 2);
        state.live_calls.stop_all().await;
    }
}

#[tokio::test]
async fn same_session_and_voice_event_id_in_two_accounts_never_share_receipts() {
    let home = tempfile::tempdir().unwrap();
    let (backend, _, _) = StubBackend::ok("v=0\r\n");
    let root = test_state_with_accounts_dir(backend, home.path().to_owned()).await;
    let (session, id, _) = open_call(&root).await;
    let app = router(root.clone());
    let owner = call_input(
        &app,
        &id,
        json!({"text":"Owner private request","utteranceId":"shared"}),
    )
    .await;
    accounts::set_test_live_call_backend(StubBackend::ok("v=0\r\n").0);
    let (_, token) = root
        .accounts
        .create_account("reader", None, BTreeMap::new(), false)
        .unwrap();
    let scoped = root.for_account_id("reader").await.unwrap();
    scoped
        .store
        .upsert_session(&root.store.get_session(&session).await.unwrap().unwrap())
        .await
        .unwrap();
    let headers = [("x-cuemesh-token", token.as_str())];
    let (status, call) = json_request(
        &app,
        "POST",
        "/api/v1/live/sessions",
        Some(json!({"sdp":"v=0\r\n","sessionId":session})),
        &headers,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{call}");
    assert_eq!(call["reconnected"], false);
    assert_eq!(call["recovery"]["checkpoints"], json!([]));
    let (status, guest) = json_request(
        &app,
        "POST",
        &format!(
            "/api/v1/live/sessions/{}/utterances",
            call["callId"].as_str().unwrap()
        ),
        Some(json!({"text":"Guest private request","utteranceId":"shared"})),
        &headers,
    )
    .await;
    assert_eq!(status, StatusCode::ACCEPTED, "{guest}");
    assert_ne!(guest["userTaskId"], owner["userTaskId"]);
    let owner_path = format!(
        "/api/v1/user-tasks/{}",
        owner["userTaskId"].as_str().unwrap()
    );
    for method in ["GET", "DELETE"] {
        assert_eq!(
            json_request(&app, method, &owner_path, None, &headers)
                .await
                .0,
            StatusCode::NOT_FOUND
        );
    }
    let (status, list) = json_request(&app, "GET", "/api/v1/user-tasks", None, &headers).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(list["items"].as_array().unwrap().len(), 1);
    assert!(!list.to_string().contains("Owner private"));
    root.accounts.revoke_account("reader", false).await.unwrap();
    assert_eq!(
        json_request(&app, "GET", "/api/v1/user-tasks", None, &headers)
            .await
            .0,
        StatusCode::UNAUTHORIZED
    );
    assert_eq!(root.store.list_tasks().await.unwrap().len(), 1);
    root.live_calls.stop_all().await;
}
