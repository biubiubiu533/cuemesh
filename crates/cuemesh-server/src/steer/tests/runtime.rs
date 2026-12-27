use super::*;

#[tokio::test]
async fn an_uncertain_native_continuation_is_not_replayed_after_lease_recovery() {
    let dir = tempfile::tempdir().unwrap();
    let f = Fixture::open(dir.path()).await;
    let id = f.run("codex", "original").await;
    let run = f.claim().await;
    let session = run.session_id.as_deref().unwrap();
    let user = conversations::message_record(session, "user", &run.prompt);
    assert!(f
        .state
        .store
        .start_prompt_attempt(&run, &user)
        .await
        .unwrap());
    let receipt = f.input(&id, "adjust").await;
    let reserved = f
        .state
        .store
        .reserve_next_turn(&run, None)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(receipt["input_id"], reserved.id);
    assert!(f.state.store.reserve_input(&run).await.unwrap().is_none());
    f.input(&id, "later").await;
    drop(f);
    let f = Fixture::open(dir.path()).await;
    assert_eq!(
        f.state
            .store
            .recover_running_tasks(&timestamp_after_seconds(121))
            .await
            .unwrap(),
        1
    );
    let receipt = f.input(&id, "adjust").await;
    assert_eq!(receipt["reason"], "provider_outcome_unconfirmed");
    assert!(f
        .state
        .store
        .resolve_input(&run, &reserved.id, true)
        .await
        .is_err());
    f.state
        .store
        .acknowledge_uncertain(session, &id, "verified fixture")
        .await
        .unwrap();
    let next = f.claim().await;
    assert_eq!(next.prompt, "later");
    f.finish(next).await;
    assert_eq!(f.state.store.list_tasks().await.unwrap().len(), 2);
}

#[tokio::test]
async fn a_native_continuation_cannot_bypass_a_run_budget() {
    let dir = tempfile::tempdir().unwrap();
    let f = Fixture::open(dir.path()).await;
    let id = f.run("codex", "original").await;
    let limits = cuemesh_persist::GoalLimits {
        max_runs: Some(1),
        ..Default::default()
    };
    f.state
        .store
        .set_goal(&id, "one run", &limits, &now())
        .await
        .unwrap();
    let run = f.claim().await;
    f.input(&id, "adjust").await;
    let input = f.state.store.reserve_input(&run).await.unwrap().unwrap();
    f.state
        .store
        .resolve_input(&run, &input.id, false)
        .await
        .unwrap();
    assert!(f
        .state
        .store
        .reserve_next_turn(&run, Some(&input.id))
        .await
        .unwrap()
        .is_none());
    f.finish(run).await;
    assert!(f
        .state
        .store
        .claim_next_task(&now(), &timestamp_after_seconds(120), "test")
        .await
        .unwrap()
        .is_none());
    let child = f
        .state
        .store
        .get_task(&format!("run_steer_{}", input.id))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(child.status, "cancelled");
    assert!(child
        .last_error
        .as_deref()
        .unwrap()
        .starts_with("goal_limit:"));
}

#[tokio::test]
async fn claude_uses_the_matching_replay_only_if_the_result_omits_uuids() {
    let dir = tempfile::tempdir().unwrap();
    let f = Fixture::open(dir.path()).await;
    std::fs::write(
        dir.path().join("steer_fixture.cjs"),
        r#"
const assert = require('node:assert/strict')
assert(process.argv.includes('--replay-user-messages'))
const send = value => console.log(JSON.stringify(value))
const session_id = 'cli'
require('node:readline').createInterface({input:process.stdin}).on('line', line => {
  const msg = JSON.parse(line)
  if (!msg.uuid) {
    send({type:'system',subtype:'init',session_id,permissionMode:'default'})
    return send({type:'assistant',message:{content:[{type:'text',text:'ready'}]}})
  }
  assert.equal(msg.priority,'next')
  assert.equal(msg.message.content[0].text,'adjust')
  const replay = {...msg,isReplay:true,session_id}
  const answer = result => send({type:'result',session_id,result})
  send({...replay,uuid:'another-message'})
  send({...replay,session_id:'different-session'})
  send({...replay,parent_tool_use_id:'child'})
  send({...replay,message:{role:'user',content:[{type:'tool_result',tool_use_id:'unrelated'}]}})
  answer('earlier')
  send(replay)
  send({type:'result',session_id,result:'wrong uuid',user_message_uuids:['other']})
  answer('adjusted')
})
"#,
    )
    .unwrap();
    let id = f.run("claude", "original").await;
    let run = f.claim().await;
    let state = f.state.clone();
    let task = run.clone();
    let exec = tokio::spawn(async move { execute_task(&state, task).await });
    f.wait_event(&run, "prompt.delta").await;
    let receipt = f.input(&id, "adjust").await;
    timeout(Duration::from_secs(12), exec)
        .await
        .unwrap()
        .unwrap();
    let replay = f.input(&id, "adjust").await;
    assert_eq!(receipt["input_id"], replay["input_id"]);
    assert_eq!(replay["outcome"], "steered");
    assert_eq!(
        run_output(&f.state, &run).await.unwrap().as_deref(),
        Some("adjusted")
    );
    assert_eq!(f.state.store.list_tasks().await.unwrap().len(), 1);
}

#[tokio::test]
async fn a_readable_stream_cannot_starve_the_input_poll_or_lose_a_buffered_frame() {
    let dir = tempfile::tempdir().unwrap();
    let f = Fixture::open(dir.path()).await;
    let id = f.run("codex", "original").await;
    let task = f.claim().await;
    let peer = serde_json::from_value(json!({
        "command":["node","-e",r#"process.stdin.resume(); process.stdout.write('{"frame":1}\n{"frame":2}\n')"#]
    })).unwrap();
    let mut process = spawn_agent_process(
        &agent_env::Launch::default(),
        &peer,
        None,
        None,
        None,
        None,
        None,
    )
    .await
    .unwrap();
    let mut inbox = steer::Inbox::new(&f.state.scope.account_id);
    let sink = DeltaSink {
        store: f.state.store.as_ref(),
        task: &task,
        approvals: &f.state.pending_run_approvals,
        media: None,
        privacy: &stream_privacy::Stream::new(&f.state),
        receipts: None,
    };
    let read = async {
        assert!(
            matches!(inbox.read(&mut process,Some(sink),false).await.unwrap(),
            steer::Frame::Provider(value) if value["frame"] == 1)
        );
        // submit's bounded wait runs past the first queue poll. Frame 2
        // remains ready on stdout for the entire wait.
        let receipt = f.input(&id, "adjust").await;
        assert!(
            matches!(inbox.read(&mut process, Some(sink),true).await.unwrap(),
            steer::Frame::Input(input) if input.id == receipt["input_id"])
        );
        f.state
            .store
            .resolve_input(&task, receipt["input_id"].as_str().unwrap(), true)
            .await
            .unwrap();
        // Revoke between admission and delivery. The next poll must leave
        // the note out of the running process and still drain frame 2.
        f.input(&id, "revoked").await;
        f.api(
            "sessions/personal_codex/policy/revoke",
            json!({"expected_revision":0}),
        )
        .await;
        assert!(
            matches!(inbox.read(&mut process,Some(sink),true).await.unwrap(),
            steer::Frame::Provider(value) if value["frame"] == 2)
        );
        assert_eq!(f.input(&id, "revoked").await["reason"], "next_turn");
    };
    let result = timeout(Duration::from_secs(12), read).await;
    process.terminate().await;
    result.unwrap();
}

#[tokio::test]
async fn revoked_policy_blocks_new_inputs_but_preserves_receipts() {
    let dir = tempfile::tempdir().unwrap();
    let f = Fixture::open(dir.path()).await;
    let id = f.run("codex", "original").await;
    let receipt = f.input(&id, "adjust").await;
    f.api(
        "sessions/personal_codex/policy/revoke",
        json!({"expected_revision":0,"reason":"fixture"}),
    )
    .await;
    assert_eq!(
        f.input(&id, "adjust").await["input_id"],
        receipt["input_id"]
    );
    let path = format!("runs/{id}/inputs");
    for key in ["adjust", "new"] {
        assert_eq!(
            f.request(&path, json!({"idempotency_key":key,"content":"different"}))
                .await
                .0,
            StatusCode::CONFLICT
        );
    }
    assert!(f
        .state
        .store
        .steer_input(&id, &digest(&json!("new")))
        .await
        .unwrap()
        .is_none());
}

#[tokio::test]
async fn codex_routes_forward_to_one_worker_after_all_tools_and_reuses_the_thread_on_rejection() {
    for (scenario, automation) in [
        ("overlap-fixture", true),
        ("mismatch-fixture", true),
        ("ended-fixture", true),
        ("late-accept-fixture", true),
        ("unconfirmed-fixture", true),
        ("reject-fixture", true),
        ("mismatch-fixture", false),
    ] {
        let dir = tempfile::tempdir().unwrap();
        let f = Fixture::with_automation(dir.path(), automation).await;
        std::fs::write(
            dir.path().join("steer_fixture.cjs"),
            include_str!("codex.cjs"),
        )
        .unwrap();
        let worker = f.run("codex", scenario).await;
        let run = f.claim().await;
        let other = f.run("codex", "another worker").await;
        let background = f.claim().await;
        assert_eq!(background.id, other);
        let state = f.state.clone();
        let task = run.clone();
        let exec = tokio::spawn(async move { execute_task(&state, task).await });
        f.wait_event(&run, "prompt.tool.started").await;
        let path = format!("personal/codex/runs/{worker}/steer");
        let body = json!({"mode":"forward", "note":"adjust", "idempotency_key":"adjust-1"});
        let receipt = f.api(&path, body.clone()).await;
        std::fs::write(dir.path().join("release"), b"ok").unwrap();
        timeout(Duration::from_secs(12), exec)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(receipt["outcome"], "queued", "{scenario}: {receipt}");
        assert_eq!(receipt["reason"], "waiting_for_step");
        let refreshed = f.api(&path, body.clone()).await;
        assert_eq!(receipt["input_id"], refreshed["input_id"]);
        assert_eq!(refreshed["id"], worker);
        if matches!(scenario, "overlap-fixture" | "late-accept-fixture") {
            assert_eq!(refreshed["outcome"], "forwarded_to_run");
            assert_eq!(
                run_output(&f.state, &run).await.unwrap().as_deref(),
                Some("adjusted")
            );
        } else if scenario == "unconfirmed-fixture" {
            assert_eq!(refreshed["outcome"], "refused");
            assert_eq!(refreshed["reason"], "provider_outcome_unconfirmed");
            assert_eq!(
                run_output(&f.state, &run).await.unwrap().as_deref(),
                Some("original completed")
            );
        } else if automation {
            assert_eq!(refreshed["outcome"], "queued");
            assert_eq!(
                refreshed["reason"], "next_turn_accepted",
                "{scenario} {refreshed}"
            );
            assert_eq!(refreshed["delivered_run_id"], run.id);
            assert_eq!(
                run_output(&f.state, &run).await.unwrap().as_deref(),
                Some("received once")
            );
            let events = f
                .state
                .store
                .list_events(run.session_id.as_deref().unwrap(), -1)
                .await
                .unwrap();
            let continued: Vec<_> = events
                .iter()
                .filter(|e| e.event_type == "prompt.input.continued")
                .collect();
            assert_eq!(continued.len(), 1);
            assert_eq!(continued[0].data["input_id"], receipt["input_id"]);
            assert_eq!(continued[0].data["previous_turn_id"], "original");
            assert_eq!(continued[0].data["turn_id"], "fallback");
        } else {
            assert_eq!(refreshed["outcome"], "queued");
            assert_eq!(
                run_output(&f.state, &run).await.unwrap().as_deref(),
                Some("original completed")
            );
            let followup = f.claim().await;
            assert_eq!(followup.thread_id, run.thread_id);
            assert_eq!(followup.prompt, "adjust");
            timeout(
                Duration::from_secs(12),
                execute_task(&f.state, followup.clone()),
            )
            .await
            .unwrap();
            assert_eq!(
                run_output(&f.state, &followup).await.unwrap().as_deref(),
                Some("received once")
            );
            assert_eq!(f.api(&path, body).await["next_run_id"], followup.id);
        }
        let messages = f
            .state
            .store
            .list_messages(run.session_id.as_deref().unwrap())
            .await
            .unwrap();
        assert_eq!(
            messages
                .iter()
                .filter(|message| message.role == "user" && message.content == "adjust")
                .count(),
            usize::from(scenario != "unconfirmed-fixture")
        );
        assert_eq!(
            f.state
                .store
                .get_task(&other)
                .await
                .unwrap()
                .unwrap()
                .status,
            "running"
        );
        assert!(f
            .state
            .store
            .claim_next_task(&now(), &timestamp_after_seconds(120), "test")
            .await
            .unwrap()
            .is_none());
        f.state.codex_warm.close_all().await;
    }
}

#[tokio::test]
async fn live_admission_uses_the_current_runtime_after_fallback() {
    for (configured, effective, expected) in
        [("acp", "codex", "steer"), ("codex", "model", "queue")]
    {
        let dir = tempfile::tempdir().unwrap();
        let f = Fixture::open(dir.path()).await;
        let id = f.run(configured, "original").await;
        let mut run = f.claim().await;
        run.agent_id = effective.into();
        f.state.store.upsert_task(&run).await.unwrap();
        let receipt = f.api(&format!("runs/{id}"), Value::Null).await;
        assert_eq!(
            receipt["steer"],
            if expected == "steer" {
                "native"
            } else {
                "none"
            }
        );
        let admission = f
            .api(
                &format!("sessions/personal_{configured}/admit"),
                json!({
                    "message":{"engine_can_steer":expected != "steer"}
                }),
            )
            .await;
        assert_eq!(admission["decision"]["action"], expected);
    }
}
