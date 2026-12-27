//! Dispatcher delivery must survive both changes to the live snapshot and
//! transitions between a queued, running and completed coordination turn.
use super::*;

#[tokio::test]
async fn an_uncertain_dispatcher_input_is_readable_but_new_messages_remain_fenced() {
    let dir = tempfile::tempdir().unwrap();
    let f = Fixture::open(dir.path()).await;
    let worker = f.run("codex", "background").await;
    let _background = f.claim().await;
    let path = format!("personal/codex/runs/{worker}/steer");
    f.api(&path, json!({"note":"status"})).await;
    let mut dispatcher = f.claim().await;
    let note = json!({"note":"detail","idempotency_key":"second"});
    let receipt = f.api(&path, note.clone()).await;
    let input = f
        .state
        .store
        .reserve_input(&dispatcher)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(receipt["input_id"], input.id);
    dispatcher.status = "failed".into();
    dispatcher.last_error = Some(cuemesh_core::RECONCILIATION_REQUIRED_ERROR.into());
    dispatcher.updated_at = now();
    dispatcher.completed_at = Some(now());
    assert!(f
        .state
        .store
        .finish_claimed_task(&dispatcher, None, None)
        .await
        .unwrap());
    drop(f);
    let f = Fixture::open(dir.path()).await;
    let replay = f.api(&path, note).await;
    assert_eq!(replay["input_id"], receipt["input_id"]);
    assert_eq!(replay["reason"], "provider_outcome_unconfirmed");
    assert_eq!(
        f.request(&path, json!({"note":"more","idempotency_key":"third"}))
            .await
            .0,
        StatusCode::CONFLICT
    );
    assert_eq!(f.state.store.list_tasks().await.unwrap().len(), 2);
}

#[tokio::test]
async fn invalid_preempt_replacement_does_not_stop_the_worker() {
    let dir = tempfile::tempdir().unwrap();
    let f = Fixture::open(dir.path()).await;
    let worker = f.run("acp", "background").await;
    let _active = f.claim().await;
    let path = format!("personal/acp/runs/{worker}/steer");
    // The note itself fits. The prefixed restart prompt exceeds the limit.
    let (status, _) = f
        .request(
            &path,
            json!({"mode":"preempt", "note":"x".repeat(256 * 1024)}),
        )
        .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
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
    assert_eq!(f.state.store.list_tasks().await.unwrap().len(), 1);
}

#[tokio::test]
async fn unavailable_frontdesk_does_not_hold_the_dispatcher_or_consume_its_key() {
    let dir = tempfile::tempdir().unwrap();
    let f = Fixture::open(dir.path()).await;
    let desk = f
        .api(
            "personal/acp/runs",
            json!({"lane":"frontdesk","content":"answering"}),
        )
        .await;
    let desk_run = f.claim().await;
    assert_eq!(desk["id"], desk_run.id);
    // A targeted adjustment to the frontdesk is independent of dispatch.
    assert_eq!(f.input(&desk_run.id, "direct").await["outcome"], "queued");
    let worker = f.run("acp", "work").await;
    let _worker = f.claim().await;
    let path = format!("personal/acp/runs/{worker}/steer");
    let message = json!({"note":"status", "idempotency_key":"shared"});
    let result = f.api(&path, message.clone()).await;
    assert_eq!(result["outcome"], "dispatcher_turn");
    let dispatcher = f.claim().await;
    assert_eq!(result["id"], dispatcher.id);
    assert_ne!(dispatcher.thread_id, desk_run.thread_id);
    let forward = f
        .api(
            &path,
            json!({"mode":"forward","note":"adjust","idempotency_key":"shared"}),
        )
        .await;
    assert_eq!(forward["id"], worker);
    assert_eq!(forward["outcome"], "queued");
    let direct = f
        .api(
            &format!("runs/{worker}/inputs"),
            json!({"content":"adjust","idempotency_key":"shared"}),
        )
        .await;
    assert_eq!(direct["input_id"], forward["input_id"]);
    assert_eq!(f.api(&path, message).await["id"], dispatcher.id);
    assert_eq!(
        f.state
            .store
            .get_task(&desk_run.id)
            .await
            .unwrap()
            .unwrap()
            .status,
        "running"
    );
}

#[tokio::test]
async fn an_approval_note_is_a_queued_dispatcher_message_and_never_a_decision() {
    let dir = tempfile::tempdir().unwrap();
    let f = Fixture::open(dir.path()).await;
    let worker = f.run("codex", "background").await;
    let _background = f.claim().await;
    let path = format!("personal/codex/runs/{worker}/steer");
    f.api(&path, json!({"note":"approval-fixture"})).await;
    let dispatcher = f.claim().await;
    let state = f.state.clone();
    let task = dispatcher.clone();
    let exec = tokio::spawn(async move { execute_task(&state, task).await });
    f.wait_event(&dispatcher, "prompt.approval.requested").await;
    let note = json!({"note":"accept","idempotency_key":"unrelated-message"});
    let queued = f.api(&path, note.clone()).await;
    assert_eq!(queued["outcome"], "queued");
    assert_eq!(queued["reason"], "pending_approval");
    let approvals = f
        .api("sessions/personal_codex/approvals", Value::Null)
        .await;
    let approval = &approvals["approvals"][0];
    assert_eq!(approval["run_id"], dispatcher.id);
    let id = approval["approval_id"].as_str().unwrap();
    f.api(
        &format!("runs/{}/approvals/{id}", dispatcher.id),
        json!({"option_id":"decline"}),
    )
    .await;
    timeout(Duration::from_secs(12), exec)
        .await
        .unwrap()
        .unwrap();
    let next = f.claim().await;
    assert!(next.prompt.ends_with("User message: accept"));
    assert_eq!(f.api(&path, note).await["next_run_id"], next.id);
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
async fn dispatch_retries_reuse_the_original_turn_and_input_across_restart() {
    let dir = tempfile::tempdir().unwrap();
    let f = Fixture::open(dir.path()).await;
    let worker = f.run("acp", "background").await;
    let background = f.claim().await;
    let path = format!("personal/acp/runs/{worker}/steer");
    let first = json!({"note":"progress?", "idempotency_key":"first"});
    let (a, b) = tokio::join!(f.api(&path, first.clone()), f.api(&path, first.clone()));
    assert_eq!(a["id"], b["id"]);
    let dispatcher = f.claim().await;
    assert_eq!(dispatcher.id, a["id"]);
    assert_eq!(
        f.api(&path, first.clone()).await["outcome"],
        "dispatcher_turn"
    );

    let note = json!({"note":"more detail", "idempotency_key":"second"});
    let queued = f.api(&path, note.clone()).await;
    assert!(queued["input_id"].is_string());
    // A receipt identifies the owner's request, not a server-generated snapshot.
    f.finish(background).await;
    assert_eq!(
        f.api(&path, note.clone()).await["input_id"],
        queued["input_id"]
    );
    f.finish(dispatcher).await;
    drop(f);

    let f = Fixture::open(dir.path()).await;
    let next = f.claim().await;
    assert!(next.prompt.ends_with("more detail"));
    f.finish(next.clone()).await;
    assert_eq!(f.api(&path, first).await["id"], a["id"]);
    let receipt = f.api(&path, note).await;
    assert_eq!(receipt["input_id"], queued["input_id"]);
    assert_eq!(receipt["next_run_id"], next.id);
    assert_eq!(
        f.request(
            &path,
            json!({"note":"different", "idempotency_key":"second"})
        )
        .await
        .0,
        StatusCode::CONFLICT
    );
    assert_eq!(f.state.store.list_tasks().await.unwrap().len(), 3);
}

#[tokio::test]
async fn dispatcher_cannot_overtake_messages_waiting_for_promotion() {
    let dir = tempfile::tempdir().unwrap();
    let f = Fixture::open(dir.path()).await;
    let worker = f.run("acp", "original").await;
    let _background = f.claim().await;
    let path = format!("personal/acp/runs/{worker}/steer");
    f.api(&path, json!({"note":"start"})).await;
    let dispatcher = f.claim().await;
    for note in ["one", "two"] {
        f.api(&path, json!({"note": note})).await;
    }
    f.finish(dispatcher.clone()).await;
    drop(f);

    let f = Fixture::open(dir.path()).await;
    // The scheduler has not yet promoted "one". Starting a fresh dispatcher
    // here would allow "three" to run before it.
    f.api(&path, json!({"note":"three"})).await;
    for note in ["one", "two", "three", "four"] {
        let turn = f.claim().await;
        assert!(
            turn.prompt.ends_with(note),
            "expected {note}: {}",
            turn.prompt
        );
        assert_eq!(turn.thread_id, dispatcher.thread_id);
        if note == "one" {
            f.api(&path, json!({"note":"four"})).await;
        }
        f.finish(turn).await;
    }
    assert_eq!(f.state.store.list_tasks().await.unwrap().len(), 6);
}

#[tokio::test]
async fn stopping_a_dispatched_turn_preserves_independent_personal_lanes_behind_the_fence() {
    let dir = tempfile::tempdir().unwrap();
    let f = Fixture::open(dir.path()).await;
    let seed = f.run("acp", "previous").await;
    f.finish(f.claim().await).await;
    f.api(
        &format!("personal/acp/runs/{seed}/steer"),
        json!({"note":"coordinate"}),
    )
    .await;
    let dispatcher = f.claim().await;
    let session = dispatcher.session_id.as_deref().unwrap();
    let user = MessageRecord {
        id: format!("msg_{}_user", dispatcher.id),
        session_id: session.into(),
        role: "user".into(),
        content: dispatcher.prompt.clone(),
        seq: 0,
        created_at: now(),
        context: dispatcher.context.clone(),
    };
    assert!(f
        .state
        .store
        .start_prompt_attempt(&dispatcher, &user)
        .await
        .unwrap());
    let worker = f
        .api(
            "personal/acp/runs",
            json!({
                "lane":"worker","content":"work","parent_run_id":dispatcher.id
            }),
        )
        .await;
    let id = worker["id"].as_str().unwrap();
    let unrelated = f.run("acp", "independent").await;
    let linked = f.run("acp", "stop with parent").await;
    f.state
        .store
        .link_run(
            &linked,
            &dispatcher.id,
            cuemesh_persist::REQUEST_CANCEL,
            &now(),
        )
        .await
        .unwrap();

    f.api(&format!("runs/{}/cancel", dispatcher.id), json!({}))
        .await;
    f.finish(dispatcher.clone()).await;
    let stopped = f
        .state
        .store
        .get_task(&dispatcher.id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(stopped.status, "cancelled");
    assert!(stopped.needs_reconciliation());
    assert_eq!(
        f.state
            .store
            .get_task(&linked)
            .await
            .unwrap()
            .unwrap()
            .status,
        "cancelled"
    );
    for run in [id, &unrelated] {
        assert_eq!(
            f.state.store.get_task(run).await.unwrap().unwrap().status,
            "queued"
        );
    }
    assert!(f
        .state
        .store
        .claim_next_task(&now(), &timestamp_after_seconds(120), "test")
        .await
        .unwrap()
        .is_none());
    f.state
        .store
        .acknowledge_uncertain(session, &dispatcher.id, "verified local fixture")
        .await
        .unwrap();
    let mut claimed = vec![f.claim().await.id, f.claim().await.id];
    claimed.sort();
    let mut expected = vec![id.to_owned(), unrelated];
    expected.sort();
    assert_eq!(claimed, expected);
}
