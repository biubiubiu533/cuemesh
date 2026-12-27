use super::*;

#[tokio::test]
async fn rewound_child_has_a_live_cancel_target_and_an_immutable_assignment_receipt() {
    let dir = fixture().await;
    let state = open(&dir).await;
    let parent = open_session_for_agent(&state, "local").await.unwrap().id;
    let child = assign(&state, &parent, "render").await;
    let session = child["session_id"].as_str().unwrap();
    let task = claim(&state).await;
    let original = task.id.clone();
    let input = conversations::message_record(session, "user", &task.prompt);
    assert!(state
        .store
        .start_prompt_attempt(&task, &input)
        .await
        .unwrap());
    finish(&state, task, "completed").await;
    let checkpoint = api(&state, &format!("tasks/{original}/checkpoints"), None).await
        ["checkpoints"][0]["checkpoint_id"]
        .clone();
    let rewind = api(
        &state,
        &format!("tasks/{original}/rewind"),
        Some(json!({"checkpoint_id":checkpoint,"idempotency_key":"replacement"})),
    )
    .await;
    let attempt = rewind["attempt_id"].as_str().unwrap();
    assert_eq!(rewind["status"], "needs_reconciliation");
    state
        .store
        .reconcile_rewind(attempt, checkpoint.as_str().unwrap(), &now())
        .await
        .unwrap();
    drop(state);
    let state = open(&dir).await;
    let list = api(&state, &format!("sessions/{parent}/subagents"), None).await;
    assert_eq!(list["children"][0]["run_id"], attempt);
    assert_eq!(list["children"][0]["status"], "queued");
    assert_eq!(assign(&state, &parent, "render").await["run_id"], original);
    let cancelled = api(
        &state,
        &format!("sessions/{parent}/subagents/{session}/cancel"),
        Some(json!({})),
    )
    .await;
    assert_eq!(cancelled["run_id"], attempt);
    assert_eq!(cancelled["status"], "cancelled");
    assert_eq!(
        state
            .store
            .get_task(&original)
            .await
            .unwrap()
            .unwrap()
            .status,
        "completed"
    );
    let replacement = state
        .store
        .handoff(&format!("handoff_{attempt}"))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(replacement.status, "cancelled");
    assert_eq!(replacement.root_id, format!("handoff_{original}"));
}

#[tokio::test]
async fn cancelling_a_child_includes_a_recovering_run_and_its_queued_followup() {
    let dir = fixture().await;
    let state = open(&dir).await;
    let parent = open_session_for_agent(&state, "local").await.unwrap().id;
    let child = assign(&state, &parent, "one").await;
    let target = child["session_id"].as_str().unwrap();
    let path = format!("sessions/{parent}/subagents/{target}");
    let first = state
        .store
        .claim_next_task(&now(), &timestamp_after_seconds(5), "expired")
        .await
        .unwrap()
        .unwrap();
    let second = api(
        &state,
        &format!("{path}/messages"),
        Some(json!({"message":"next"})),
    )
    .await;
    let at = timestamp_after_seconds(6);
    assert_eq!(state.store.recover_running_tasks(&at).await.unwrap(), 1);
    assert_eq!(
        state
            .store
            .get_task(&first.id)
            .await
            .unwrap()
            .unwrap()
            .status,
        "retry_wait"
    );
    api(&state, &format!("{path}/cancel"), Some(json!({}))).await;
    let rows = state.store.handoffs(&parent).await.unwrap();
    assert_eq!(rows.len(), 2);
    assert!(rows
        .iter()
        .all(|row| row.status == "cancelled" && row.result_ref.is_some()));
    dispatch_pending(&state).await.unwrap();
    let report = claim(&state).await;
    assert_eq!(report.source, WAKE_SOURCE);
    assert!(
        report.prompt.contains(&first.id)
            && report.prompt.contains(second["run_id"].as_str().unwrap())
    );
    finish(&state, report, "completed").await;
    assert!(state
        .store
        .claim_next_task(&at, &timestamp_after_seconds(120), "later")
        .await
        .unwrap()
        .is_none());
}

#[tokio::test]
async fn http_and_mcp_share_followup_receipts_only_within_the_addressed_child() {
    let dir = fixture().await;
    let state = open(&dir).await;
    let profile = cuemesh_manifest::profile::resolve_profile(
        "superagent",
        &state.directory.team().plugins,
        &[],
        &[],
    )
    .unwrap();
    let state = state.with_resolved_profile(profile);
    let parent = open_session_for_agent(&state, "local").await.unwrap().id;
    let mut runs = Vec::new();
    for key in ["one", "two"] {
        let child = assign(&state, &parent, key).await;
        let target = child["session_id"].as_str().unwrap();
        let path = format!("/api/v1/sessions/{parent}/subagents/{target}/messages");
        let request = |body: Value| {
            Request::builder()
                .method("POST")
                .uri(&path)
                .header("content-type", "application/json")
                .header("idempotency-key", "shared")
                .body(Body::from(body.to_string()))
                .unwrap()
        };
        let app = router(state.clone());
        let conflict = app
            .clone()
            .oneshot(request(json!({
                "message":"inspect","idempotency_key":"different"
            })))
            .await
            .unwrap();
        assert_eq!(conflict.status(), StatusCode::BAD_REQUEST);
        let response = app
            .clone()
            .oneshot(request(json!({"message":"inspect"})))
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        let http: Value = serde_json::from_slice(
            &axum::body::to_bytes(response.into_body(), 65536)
                .await
                .unwrap(),
        )
        .unwrap();
        let rpc = Request::builder()
            .method("POST")
            .uri("/mcp")
            .header("content-type", "application/json")
            .body(Body::from(
                json!({
                    "jsonrpc":"2.0","id":1,"method":"tools/call",
                    "params":{"name":"cuemesh_subagent","arguments":{
                        "action":"send","child_session_id":target,
                        "message":"inspect","idempotency_key":"shared"
                    }}
                })
                .to_string(),
            ))
            .unwrap();
        let response = app.oneshot(rpc).await.unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        let payload: Value = serde_json::from_slice(
            &axum::body::to_bytes(response.into_body(), 65536)
                .await
                .unwrap(),
        )
        .unwrap();
        let mcp: Value = serde_json::from_str(
            payload["result"]["content"][0]["text"]
                .as_str()
                .unwrap_or_else(|| panic!("{payload}")),
        )
        .unwrap();
        assert_eq!(http["run_id"], mcp["run_id"]);
        runs.push(http["run_id"].as_str().unwrap().to_owned());
    }
    assert_ne!(runs[0], runs[1]);
    assert_eq!(state.store.list_tasks().await.unwrap().len(), 4);
    assert_eq!(state.store.handoffs(&parent).await.unwrap().len(), 4);
}

#[tokio::test]
async fn standalone_spawn_never_dispatches_without_its_durable_parent_key() {
    let dir = fixture().await;
    let state = open(&dir).await;
    let db = rusqlite::Connection::open(dir.path().join("test.db")).unwrap();
    db.execute_batch(
        "CREATE TRIGGER fail_parent_key BEFORE INSERT ON workspace_settings
         WHEN NEW.key = 'subagent:implicit_key:stable'
         BEGIN SELECT RAISE(ABORT, 'injected binding failure'); END;",
    )
    .unwrap();
    let request = subagents::SpawnNamedSubagentRequest {
        key: Some("stable".into()),
        agent_id: "worker".into(),
        label: "worker".into(),
        task: "inspect".into(),
        ..Default::default()
    };
    let error = subagents::spawn_named_subagent(&state, request.clone())
        .await
        .unwrap_err();
    assert!(error.to_string().contains("injected binding failure"));
    assert!(state.store.list_tasks().await.unwrap().is_empty());
    db.execute_batch("DROP TRIGGER fail_parent_key").unwrap();
    drop(db);
    let first = subagents::spawn_named_subagent(&state, request.clone())
        .await
        .unwrap();
    drop(state);
    let state = open(&dir).await;
    let retry = subagents::spawn_named_subagent(&state, request)
        .await
        .unwrap();
    assert_eq!(first["parent_session_id"], retry["parent_session_id"]);
    assert_eq!(first["subagent"]["run_id"], retry["subagent"]["run_id"]);
    assert_eq!(state.store.list_tasks().await.unwrap().len(), 1);
}

#[tokio::test]
async fn parent_approval_during_preflight_defers_the_same_wake_without_a_provider_send() {
    let dir = fixture().await;
    let state = open(&dir).await;
    let parent = open_session_for_agent(&state, "local").await.unwrap().id;
    assign(&state, &parent, "result").await;
    finish(&state, claim(&state).await, "completed").await;
    dispatch_pending(&state).await.unwrap();
    let report = claim(&state).await;
    let message = conversations::message_record(&parent, "user", &report.prompt);
    assert!(state
        .store
        .prepare_prompt_attempt(&report, &message)
        .await
        .unwrap());
    let mut approval = ApprovalRecord {
        id: "preflight".into(),
        session_id: Some(parent.clone()),
        run_id: None,
        status: "pending".into(),
        summary: "review".into(),
        created_at: now(),
        decided_at: None,
        decided_by: None,
    };
    state.store.upsert_approval(&approval).await.unwrap();
    assert!(!state
        .store
        .start_prompt_attempt(&report, &message)
        .await
        .unwrap());
    assert_eq!(
        state
            .store
            .get_approval("preflight")
            .await
            .unwrap()
            .unwrap()
            .status,
        "pending"
    );
    assert!(!state
        .store
        .list_events(&parent, -1)
        .await
        .unwrap()
        .iter()
        .any(|event| event.event_type == "prompt.started"));
    assert!(state
        .store
        .claim_next_task(&now(), &timestamp_after_seconds(120), "held")
        .await
        .unwrap()
        .is_none());
    approval.status = "denied".into();
    assert!(state
        .store
        .decide_pending_approval(&approval)
        .await
        .unwrap());
    let next = claim(&state).await;
    assert_eq!(next.id, report.id);
    assert!(next.lease_generation > report.lease_generation);
    assert!(!state
        .store
        .start_prompt_attempt(&report, &message)
        .await
        .unwrap());
    assert!(state
        .store
        .start_prompt_attempt(&next, &message)
        .await
        .unwrap());
    finish(&state, next, "completed").await;
    dispatch_pending(&state).await.unwrap();
    assert_eq!(reports(&state).await.len(), 1);
    assert_eq!(state.store.list_messages(&parent).await.unwrap().len(), 1);
}

#[tokio::test]
async fn resolving_a_claimed_question_stops_only_an_unsent_report() {
    for sent in [false, true] {
        let dir = fixture().await;
        let state = open(&dir).await;
        let parent = open_session_for_agent(&state, "local").await.unwrap().id;
        assign(&state, &parent, "question").await;
        let child = claim(&state).await;
        let approval = |kind| {
            event(
                child.session_id.as_deref().unwrap(),
                kind,
                json!({"run_id":child.id,"approval_id":"question"}),
            )
        };
        assert!(state
            .store
            .append_prompt_delta(&child, &approval("prompt.approval.requested"))
            .await
            .unwrap());
        dispatch_pending(&state).await.unwrap();
        let report = claim(&state).await;
        let message = conversations::message_record(&parent, "user", &report.prompt);
        if sent {
            assert!(state
                .store
                .start_prompt_attempt(&report, &message)
                .await
                .unwrap());
        }
        assert!(state
            .store
            .append_prompt_delta(&child, &approval("prompt.approval.resolved"))
            .await
            .unwrap());
        if !sent {
            assert!(
                !state
                    .store
                    .start_prompt_attempt(&report, &message)
                    .await
                    .unwrap(),
                "claimed worker sent an obsolete question"
            );
        }
        finish(&state, report.clone(), "completed").await;
        let stored = state.store.get_task(&report.id).await.unwrap().unwrap();
        assert_eq!(stored.status, if sent { "completed" } else { "cancelled" });
        assert_eq!(
            state
                .store
                .get_task(&child.id)
                .await
                .unwrap()
                .unwrap()
                .status,
            "running"
        );
        dispatch_pending(&state).await.unwrap();
        assert_eq!(reports(&state).await.len(), 1);
    }
}

#[tokio::test]
async fn keyed_followup_replays_its_receipt_without_replacing_a_newer_child_turn() {
    let dir = fixture().await;
    let state = open(&dir).await;
    let parent = open_session_for_agent(&state, "local").await.unwrap().id;
    let child = assign(&state, &parent, "assignment").await;
    let target = child["session_id"].as_str().unwrap();
    let path = format!("sessions/{parent}/subagents/{target}/messages");
    let body = json!({"message":"second","idempotency_key":"shared"});
    let second = api(&state, &path, Some(body.clone())).await;
    let third = api(
        &state,
        &path,
        Some(json!({"message":"third","model":"fixture"})),
    )
    .await;
    assert_ne!(second["run_id"], third["run_id"]);
    assert!(second["subagent"]["requested_model"].is_null());
    assert_eq!(third["subagent"]["requested_model"], "fixture");
    drop(state);
    let state = open(&dir).await;
    let replay = api(&state, &path, Some(body)).await;
    assert_eq!(replay["run_id"], second["run_id"]);
    assert_eq!(replay["subagent"]["run_id"], second["run_id"]);
    assert_eq!(
        replay["subagent"]["requested_model"],
        second["subagent"]["requested_model"]
    );
    request_json(
        &state,
        &path,
        Some(json!({"message":"changed","idempotency_key":"shared"})),
        StatusCode::CONFLICT,
    )
    .await;
    let blocked = json!({"message":"another","idempotency_key":"blocked"});
    let first = request_json(&state, &path, Some(blocked.clone()), StatusCode::CONFLICT).await;
    let retry = request_json(&state, &path, Some(blocked), StatusCode::CONFLICT).await;
    assert_eq!(first["return_reason"], "round_trip_limit");
    assert_eq!(first["handoff_id"], retry["handoff_id"]);
    let list = api(&state, &format!("sessions/{parent}/subagents"), None).await;
    assert_eq!(list["children"][0]["run_id"], third["run_id"]);
    assert_eq!(list["children"][0]["requested_model"], "fixture");
    assert_eq!(state.store.handoffs(&parent).await.unwrap().len(), 4);
    assert_eq!(state.store.list_tasks().await.unwrap().len(), 3);
    assert_eq!(state.store.list_messages(&parent).await.unwrap().len(), 1);
}

#[tokio::test]
async fn a_late_approval_blocks_claim_and_is_not_decided_by_the_wake() {
    let dir = fixture().await;
    let state = open(&dir).await;
    let parent = open_session_for_agent(&state, "local").await.unwrap().id;
    assign(&state, &parent, "answer").await;
    finish(&state, claim(&state).await, "completed").await;
    dispatch_pending(&state).await.unwrap();
    let report = reports(&state).await.pop().unwrap();
    let mut approval = ApprovalRecord {
        id: "late".into(),
        session_id: Some(parent.clone()),
        run_id: None,
        status: "pending".into(),
        summary: "review".into(),
        created_at: now(),
        decided_at: None,
        decided_by: None,
    };
    state.store.upsert_approval(&approval).await.unwrap();
    drop(state);
    let state = open(&dir).await;
    assert!(state
        .store
        .claim_next_task(&now(), &timestamp_after_seconds(120), "held")
        .await
        .unwrap()
        .is_none());
    assert_eq!(
        state
            .store
            .get_approval("late")
            .await
            .unwrap()
            .unwrap()
            .status,
        "pending"
    );
    approval.status = "denied".into();
    assert!(state
        .store
        .decide_pending_approval(&approval)
        .await
        .unwrap());
    assert_eq!(claim(&state).await.id, report.id);
    assert_eq!(reports(&state).await.len(), 1);
}

#[tokio::test]
async fn resolved_question_supersedes_an_unsent_recovered_report() {
    let dir = fixture().await;
    let state = open(&dir).await;
    let parent = open_session_for_agent(&state, "local").await.unwrap().id;
    let completed = assign(&state, &parent, "answer").await;
    finish(&state, claim(&state).await, "completed").await;
    assign(&state, &parent, "question").await;
    let child = claim(&state).await;
    let approval = |kind| {
        event(
            child.session_id.as_deref().unwrap(),
            kind,
            json!({"run_id":child.id,"approval_id":"approval"}),
        )
    };
    assert!(state
        .store
        .append_prompt_delta(&child, &approval("prompt.approval.requested"))
        .await
        .unwrap());
    dispatch_pending(&state).await.unwrap();
    // The worker dies before prompt.started. Only the report lease expires.
    let before = state
        .store
        .claim_next_task(&now(), &timestamp_after_seconds(5), "crashed")
        .await
        .unwrap()
        .unwrap();
    assert!(before.prompt.contains("needs_input"));
    drop(state);

    let state = open(&dir).await;
    let recovered_at = timestamp_after_seconds(6);
    assert_eq!(
        state
            .store
            .recover_running_tasks(&recovered_at)
            .await
            .unwrap(),
        1
    );
    assert!(state
        .store
        .append_prompt_delta(&child, &approval("prompt.approval.resolved"))
        .await
        .unwrap());
    dispatch_pending(&state).await.unwrap();
    let after = state
        .store
        .claim_next_task(&recovered_at, &timestamp_after_seconds(120), "replacement")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(after.source, WAKE_SOURCE);
    assert!(!after.prompt.contains("needs_input"), "{}", after.prompt);
    assert!(after.prompt.contains(completed["run_id"].as_str().unwrap()));
    assert_eq!(
        state
            .store
            .get_task(&before.id)
            .await
            .unwrap()
            .unwrap()
            .status,
        "cancelled"
    );
    finish(&state, after, "completed").await;
    dispatch_pending(&state).await.unwrap();
    assert!(state
        .store
        .pending_handoff_sessions()
        .await
        .unwrap()
        .is_empty());
}

#[tokio::test]
async fn promoted_corrections_share_the_pair_limit_and_return_once_after_restart() {
    let dir = fixture().await;
    let state = open(&dir).await;
    let parent = open_session_for_agent(&state, "local").await.unwrap().id;
    assign(&state, &parent, "assignment").await;
    let original = claim(&state).await;
    let mut last = Value::Null;
    for key in ["first", "second", "blocked"] {
        last = steer::submit(&state, &original, key, key).await.unwrap();
        assert_eq!(last["outcome"], "queued");
    }
    finish(&state, original.clone(), "completed").await;
    for key in ["first", "second"] {
        let followup = claim(&state).await;
        assert_eq!(followup.prompt, key);
        finish(&state, followup, "completed").await;
    }
    let next = state
        .store
        .claim_next_task(&now(), &timestamp_after_seconds(120), "fixture")
        .await
        .unwrap();
    assert!(next.is_none(), "an over-limit correction was dispatched");
    drop(state);

    let state = open(&dir).await;
    let replay = steer::submit(&state, &original, "blocked", "blocked")
        .await
        .unwrap();
    assert_eq!(replay["input_id"], last["input_id"]);
    assert_eq!(replay["outcome"], "refused");
    assert_eq!(replay["reason"], "round_trip_limit");
    assert!(replay["next_run_id"].is_null());
    let id = replay["handoff_id"].as_str().unwrap();
    let inbox = api(&state, &format!("runs/{}/control", original.id), None).await;
    assert_eq!(inbox["events"].as_array().unwrap().len(), 3);
    assert_eq!(inbox["events"][2], last["control"]);
    assert_eq!(inbox["deliveries"][2]["outcome"], "refused");
    assert_eq!(inbox["deliveries"][2]["reason"], "round_trip_limit");
    assert_eq!(inbox["deliveries"][2]["handoff_id"], id);
    assert!(inbox["deliveries"][2]["next_run_id"].is_null());
    let item = api(&state, &format!("handoffs/{id}"), None).await;
    assert_eq!(item["returned_to"], parent);
    assert_eq!(item["audit"][0]["return_reason"], "round_trip_limit");
    assert!(item.get("target_run_id").is_none());
    let rows = state.store.handoffs(&parent).await.unwrap();
    assert_eq!(rows.len(), 4);
    assert!(rows
        .iter()
        .all(|row| row.root_id == rows[0].root_id && row.depth == 0));
    assert_eq!(state.store.list_tasks().await.unwrap().len(), 3);
    assert_eq!(state.store.list_messages(&parent).await.unwrap().len(), 1);
    dispatch_pending(&state).await.unwrap();
    let report = claim(&state).await;
    assert!(report.prompt.contains(id) && report.prompt.contains("round_trip_limit"));
    finish(&state, report, "completed").await;
    dispatch_pending(&state).await.unwrap();
    assert_eq!(reports(&state).await.len(), 1);
}

#[tokio::test]
async fn named_spawn_binds_to_the_source_run_and_rejects_a_foreign_session() {
    let dir = fixture().await;
    let state = open(&dir).await;
    let main = open_session_for_agent(&state, "local").await.unwrap();
    let foreign = open_session_for_agent(&state, "worker").await.unwrap();
    let run = conversations::enqueue_prompt(&state, &main, "work", "web", None)
        .await
        .unwrap();
    let request = subagents::SpawnNamedSubagentRequest {
        parent_run_id: Some(run.id.clone()),
        key: Some("work".into()),
        agent_id: "worker".into(),
        label: "worker".into(),
        task: "inspect".into(),
        ..Default::default()
    };
    let mismatch = subagents::spawn_named_subagent(
        &state,
        subagents::SpawnNamedSubagentRequest {
            parent_session_id: Some(foreign.id.clone()),
            ..request.clone()
        },
    )
    .await;
    assert!(matches!(mismatch, Err(ServerError::NotFound(_))));
    assert!(state.store.handoffs(&foreign.id).await.unwrap().is_empty());
    let missing = subagents::spawn_named_subagent(
        &state,
        subagents::SpawnNamedSubagentRequest {
            key: Some("missing".into()),
            agent_id: String::new(),
            ..request.clone()
        },
    )
    .await
    .unwrap_err();
    assert!(matches!(
        missing,
        ServerError::Persist(PersistError::HandoffReturned {
            reason: cuemesh_persist::ReturnReason::MissingOwner,
            ..
        })
    ));
    let child = subagents::spawn_named_subagent(&state, request.clone())
        .await
        .unwrap();
    let replay = subagents::spawn_named_subagent(&state, request)
        .await
        .unwrap();
    assert_eq!(child["parent_session_id"], main.id);
    assert_eq!(child["subagent"]["run_id"], replay["subagent"]["run_id"]);
    let rows = state.store.handoffs(&main.id).await.unwrap();
    assert_eq!(rows.len(), 2);
    assert!(rows
        .iter()
        .all(|h| h.source_run_id.as_deref() == Some(&run.id)));
    assert_eq!(rows[0].root_id, rows[1].root_id);
    assert_eq!(state.store.list_messages(&main.id).await.unwrap().len(), 1);
    assert_eq!(state.store.list_tasks().await.unwrap().len(), 2);
}
