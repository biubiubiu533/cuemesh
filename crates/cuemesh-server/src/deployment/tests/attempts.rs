use super::*;

#[tokio::test]
async fn startup_mode_is_explicit_and_a_fresh_store_reads_the_original_admission() {
    let f = Fixture::new("{}").await;
    for (mode, pid, kind) in [
        ("local", Some(42), "desktop_owned"),
        ("local", None, "shared_service"),
        ("remote", None, "remote_service"),
    ] {
        let mut state = f.state.clone().with_owner_pid(pid);
        state.mode = mode.to_owned();
        let app = router(state.clone());
        let sid = create(&app, OWNER, "worker").await;
        let queued = queue(&app, OWNER, &sid).await;
        let contract = &queued["deployment_contract"];
        assert_eq!(contract["deployment_mode"], mode);
        assert_eq!(contract["host_kind"], kind);
        assert_eq!(contract["permission_boundary"]["scope"], "owner");
        let next = Fixture::build(f.root.path()).await;
        let fresh = run(&router(next.clone()), OWNER, queued["id"].as_str().unwrap()).await;
        assert_eq!(fresh["deployment_contract"], *contract);
        if pid.is_some() {
            execute(&next, queued["id"].as_str().unwrap()).await;
            let rejected = run(&app, OWNER, queued["id"].as_str().unwrap()).await;
            assert_eq!(rejected["status"], "failed");
            assert!(rejected["error"]
                .as_str()
                .unwrap()
                .contains("deployment contract"));
        }
    }
    let mut invalid = f.state.clone();
    invalid.mode.clear();
    let app = router(invalid);
    let sid = create(&app, OWNER, "worker").await;
    let denied = request(
        &app,
        "POST",
        &format!("/api/v1/sessions/{sid}/runs"),
        OWNER,
        json!({"content":"assume local"}),
        StatusCode::FORBIDDEN,
    )
    .await;
    assert!(denied["error"].as_str().unwrap().contains("startup mode"));
}

#[tokio::test]
async fn absent_admission_is_terminal_and_a_new_plugin_grant_cannot_expand_the_run() {
    let f = Fixture::with_server(
        "mcp_servers: {fixture-reader: disabled}",
        Some("http://127.0.0.1:1/mcp"),
    )
    .await;
    let sid = create(&f.app, OWNER, "worker").await;
    let queued = queue(&f.app, OWNER, &sid).await;
    let id = queued["id"].as_str().unwrap();
    assert_eq!(
        queued["deployment_contract"]["accessible_resources"]["mcp_servers"],
        json!({})
    );
    fs::write(&f.policy, "{}").unwrap();
    execute(&f.state, id).await;
    let failed = run(&f.app, OWNER, id).await;
    assert_eq!(failed["status"], "failed");
    assert!(failed["error"]
        .as_str()
        .unwrap()
        .contains("changed after admission"));
    let mut old = f.state.store.get_task(id).await.unwrap().unwrap();
    old.id = "legacy-unbound".into();
    old.status = "queued".into();
    old.attempts = 0;
    old.completed_at = None;
    old.last_error = None;
    old.deployment_admission = None;
    f.state.store.enqueue_task(&old, None).await.unwrap();
    execute(&f.state, &old.id).await;
    let blocked = run(&f.app, OWNER, &old.id).await;
    assert_eq!(blocked["status"], "failed");
    assert!(blocked["error"]
        .as_str()
        .unwrap()
        .contains("missing admission"));
    assert!(blocked["deployment_contract"].is_null());
    assert!(!f
        .state
        .runtime_home()
        .unwrap()
        .unwrap()
        .workspace
        .join("receipt.json")
        .exists());
}

#[tokio::test]
async fn retry_preserves_the_first_receipt_and_never_accepts_forged_adapter_metadata() {
    let f = Fixture::new("{}").await;
    request(&f.app, "POST", "/api/v1/agents/worker/acp", OWNER,
        json!({"method":"initialize","params":{"_meta":{"cuemesh/deployment_contract":{"execution_node":"fake"}}}}),
        StatusCode::FORBIDDEN).await;
    let created = request(
        &f.app,
        "POST",
        "/api/v1/tasks",
        OWNER,
        json!({
            "agent_id":"worker","prompt":"test retry","max_attempts":2,
            "context":{"kind":"other","app":"test","task_class":"other"}
        }),
        StatusCode::ACCEPTED,
    )
    .await;
    let id = created["id"].as_str().unwrap();
    let mut first = f
        .state
        .store
        .claim_next_task(&now(), &timestamp_after_seconds(300), "fixture")
        .await
        .unwrap()
        .unwrap();
    let original = run(&f.app, OWNER, id).await;
    first.status = "retry_wait".into();
    first.run_after = now();
    first.updated_at = now();
    assert!(f
        .state
        .store
        .finish_claimed_task(&first, None, None)
        .await
        .unwrap());
    execute(&f.state, id).await;
    let finished = run(&f.app, OWNER, id).await;
    assert_eq!(finished["status"], "completed", "{finished}");
    let attempts = finished["deployment_attempts"].as_array().unwrap();
    assert_eq!(attempts.len(), 2);
    assert_eq!(attempts[0], original["deployment_attempts"][0]);
    assert_ne!(attempts[0]["generation"], attempts[1]["generation"]);
    assert_eq!(
        attempts[1]["deployment_contract"],
        finished["deployment_contract"]
    );
    let sid = first.session_id.as_deref().unwrap();
    let handle = f.state.runtime_sessions.get(sid).await;
    handle
        .session
        .lock()
        .await
        .disconnect(&f.state, "worker", sid)
        .await;
}
