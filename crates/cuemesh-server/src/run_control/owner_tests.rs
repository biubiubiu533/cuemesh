use super::*;

async fn post_as(app: &axum::Router, token: &str, path: &str, body: Value) -> (StatusCode, Value) {
    let response = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri(path)
                .header(header::AUTHORIZATION, format!("Bearer {token}"))
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(body.to_string()))
                .unwrap(),
        )
        .await
        .unwrap();
    let status = response.status();
    let bytes = to_bytes(response.into_body(), 1_048_576).await.unwrap();
    (
        status,
        serde_json::from_slice(&bytes).unwrap_or(Value::Null),
    )
}

#[tokio::test]
async fn agent_cannot_impersonate_the_owner_or_use_another_scope() {
    let (_dir, state) = fixture().await;
    let app = router(state.clone());
    let (account, token) = state
        .accounts
        .create_account("agent", None, Default::default(), false)
        .unwrap();
    let scoped = state.for_account_id(&account.id).await.unwrap();
    insert_running_task(&scoped, "run_guard").await;
    let mut waiting = scoped
        .pending_run_approvals
        .register_test_approval("run_guard", "permission")
        .await;
    let list = mcp_call(
        &app,
        "/mcp/super-agent",
        &token,
        "sa_run",
        json!({"action":"approvals","session_id":"session_gate"}),
    )
    .await;
    assert_eq!(list["result"]["isError"], false, "{list}");
    assert_eq!(
        list["result"]["structuredContent"]["pending_run_approvals"][0]["approval_id"],
        "permission"
    );
    let path = "/api/v1/runs/run_guard/control";
    let command = json!({"kind":"approval_decision","payload":{"approval_id":"permission","decision":"allow"},
        "source":"desktop","idempotency_key":"k"});
    for denied in [
        command.clone(),
        json!({"kind":"approval_decision","payload":{"approval_id":"permission","decision":"deny"},"idempotency_key":"deny"}),
        json!({"kind":"takeover","idempotency_key":"take"}),
        json!({"kind":"hand_back","idempotency_key":"resume"}),
        json!({"kind":"answer","payload":{"request_id":"q","content":{"confirmed":true}},"idempotency_key":"input"}),
        json!({"kind":"cancel","account_id":"default","idempotency_key":"elsewhere"}),
    ] {
        assert_eq!(
            post_as(&app, &token, path, denied).await.0,
            StatusCode::FORBIDDEN
        );
    }
    let result=mcp_call(&app,"/mcp/super-agent",&token,"sa_run",json!({
        "action":"control","run_id":"run_guard","kind":"approval_decision","idempotency_key":"k",
        "payload":{"approval_id":"permission","decision":"allow"}
    })).await;
    assert_eq!(result["result"]["isError"], true);
    assert!(result.to_string().contains("forbidden"));
    assert!(waiting.try_recv().is_err());
    assert_eq!(
        scoped.store.control_page("run_guard", 0, 10).await.unwrap()["events"],
        json!([])
    );
    let mut forged = command.clone();
    forged["actor"] = json!("local-owner");
    assert!(post_as(&app, &token, path, forged)
        .await
        .0
        .is_client_error());
    assert_eq!(
        post_as(&app, OWNER_TOKEN, path, command.clone()).await.0,
        StatusCode::NOT_FOUND
    );
    let mut authorized = command.clone();
    authorized["account_id"] = json!(account.id);
    let (status, receipt) = post_as(&app, OWNER_TOKEN, path, authorized.clone()).await;
    assert_eq!(status, StatusCode::OK, "{receipt}");
    assert_eq!(receipt["actor"], "local-owner");
    assert_eq!(receipt["option_id"], "allow_once");
    assert_eq!(waiting.await.unwrap().option_id, "allow_once");
    assert_eq!(
        post_as(&app, OWNER_TOKEN, path, authorized).await.1,
        receipt
    );
    assert_eq!(
        post_as(&app, &token, path, command).await.0,
        StatusCode::FORBIDDEN
    );
    let (status, cancel) = post_as(
        &app,
        &token,
        path,
        json!({"kind":"cancel","idempotency_key":"stop"}),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(cancel["actor"], format!("account:{}", account.id));
}

#[tokio::test]
async fn durable_approval_route_and_control_enforce_run_binding_and_share_receipts() {
    let (_dir, state) = fixture().await;
    let app = router(state.clone());
    insert_running_task(&state, "run_two").await;
    state
        .store
        .upsert_run(&cuemesh_core::RunRecord {
            id: "run_one".into(),
            session_id: Some("session_gate".into()),
            agent_id: "default".into(),
            kind: "mcp-tool".into(),
            status: "running".into(),
            skill_id: None,
            server_id: None,
            tool: None,
            created_at: crate::now(),
            updated_at: crate::now(),
            finished_at: None,
        })
        .await
        .unwrap();
    let approval = ApprovalRecord {
        id: "policy".into(),
        session_id: Some("session_gate".into()),
        run_id: Some("run_one".into()),
        status: "pending".into(),
        summary: "Verify".into(),
        created_at: crate::now(),
        decided_at: None,
        decided_by: None,
    };
    state.store.upsert_approval(&approval).await.unwrap();
    let signal = json!({"kind":"approval_decision","idempotency_key":"approve",
        "payload":{"approval_id":"policy","decision":"allow"}});
    let (_, wrong) = post_as(
        &app,
        OWNER_TOKEN,
        "/api/v1/runs/run_two/control",
        signal.clone(),
    )
    .await;
    assert_eq!(wrong["outcome"], "refused");
    assert_eq!(
        state
            .store
            .get_approval("policy")
            .await
            .unwrap()
            .unwrap()
            .status,
        "pending"
    );
    let (status, result) = post_as(
        &app,
        OWNER_TOKEN,
        "/api/v1/approvals/policy",
        json!({
            "decision":"allow","decided_by":"forged","idempotency_key":"approve"
        }),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{result}");
    assert_eq!(result["status"], "approved");
    assert_eq!(result["decided_by"], "local-owner");
    let (_, replay) = post_as(&app, OWNER_TOKEN, "/api/v1/runs/run_one/control", signal).await;
    assert_eq!(replay["outcome"], "approved");
    assert_eq!(replay["actor"], "local-owner");
    let page = state.store.control_page("run_one", 0, 10).await.unwrap();
    assert_eq!(page["events"], json!([replay]));
    assert!(!page.to_string().contains("forged"));

    let mut run = state.store.get_run("run_one").await.unwrap().unwrap();
    run.status = "succeeded".into();
    run.finished_at = Some(crate::now());
    state.store.upsert_run(&run).await.unwrap();
    let late = ApprovalRecord {
        id: "too-late".into(),
        ..approval
    };
    state.store.upsert_approval(&late).await.unwrap();
    let (status, _) = post_as(
        &app,
        OWNER_TOKEN,
        "/api/v1/approvals/too-late",
        json!({"decision":"allow","idempotency_key":"expired"}),
    )
    .await;
    assert_eq!(status, StatusCode::CONFLICT);
    assert_eq!(
        state
            .store
            .get_approval("too-late")
            .await
            .unwrap()
            .unwrap()
            .status,
        "pending"
    );
    assert_eq!(
        state.store.control_page("run_one", 1, 2).await.unwrap()["events"][0]["reason"],
        "terminal_run"
    );
}
