use super::*;

#[tokio::test]
async fn workspace_device_cannot_inherit_owner_privileges_or_bypass_revocation() {
    let f = Fixture::new("{}").await;
    let workspace = "/api/v1/workspaces/edit";
    request(
        &f.app,
        "PUT",
        workspace,
        OWNER,
        json!({"name":"Edit"}),
        StatusCode::OK,
    )
    .await;
    let grants = format!("{workspace}/grants");
    let invite = request(
        &f.app,
        "POST",
        &grants,
        OWNER,
        json!({"label":"test client","role":"operator","kind":"device"}),
        StatusCode::CREATED,
    )
    .await;
    let pair = request(
        &f.app,
        "POST",
        "/api/v1/work/pair",
        OWNER,
        json!({"code":invite["code"]}),
        StatusCode::OK,
    )
    .await;
    let token = pair["token"].as_str().unwrap();
    let id = pair["grant"]["id"].as_str().unwrap();
    let device = format!("work:{id}");
    request(
        &f.app,
        "GET",
        "/api/v1/work/me",
        token,
        Value::Null,
        StatusCode::OK,
    )
    .await;
    fs::write(&f.policy, json!({"revoked_devices":[device]}).to_string()).unwrap();
    let listing = request(&f.app, "GET", &grants, OWNER, Value::Null, StatusCode::OK).await;
    assert_eq!(listing["items"][0]["device_id"], device);
    assert_eq!(listing["items"][0]["access_mode"], "disabled");
    request(
        &f.app,
        "GET",
        "/api/v1/work/me",
        token,
        Value::Null,
        StatusCode::FORBIDDEN,
    )
    .await;
    let mut local = Fixture::build(f.root.path()).await;
    local.token = None;
    let app = router(local);
    request(
        &app,
        "GET",
        "/api/v1/work/me",
        token,
        Value::Null,
        StatusCode::FORBIDDEN,
    )
    .await;
    request(
        &app,
        "POST",
        "/api/v1/sessions",
        token,
        json!({"agent_id":"worker"}),
        StatusCode::UNAUTHORIZED,
    )
    .await;
    request(
        &app,
        "POST",
        "/mcp",
        token,
        json!({"jsonrpc":"2.0","id":1,"method":"tools/list"}),
        StatusCode::UNAUTHORIZED,
    )
    .await;
    fs::write(&f.policy, "{}").unwrap();
    let revoked = raw(
        &f.app,
        "DELETE",
        &format!("{grants}/{id}"),
        OWNER,
        Value::Null,
    )
    .await;
    assert_eq!(revoked.status(), StatusCode::NO_CONTENT);
    request(
        &router(Fixture::build(f.root.path()).await),
        "GET",
        "/api/v1/work/me",
        token,
        Value::Null,
        StatusCode::UNAUTHORIZED,
    )
    .await;
}

async fn pair(app: &Router) -> (String, String) {
    let ticket = request(
        app,
        "POST",
        "/api/v1/web-auth/pair",
        OWNER,
        json!({"label":"fixture"}),
        StatusCode::CREATED,
    )
    .await;
    let path = format!(
        "/api/v1/web-auth/pair/redeem?ticket={}",
        ticket["ticket"].as_str().unwrap()
    );
    let resp = raw(app, "GET", &path, OWNER, Value::Null).await;
    assert!(resp.status().is_redirection());
    let cookie = resp.headers()[header::SET_COOKIE]
        .to_str()
        .unwrap()
        .split(';')
        .next()
        .unwrap();
    (ticket["device_id"].as_str().unwrap().into(), cookie.into())
}

#[tokio::test]
async fn revocation_is_per_signed_device_and_survives_router_restart() {
    let f = Fixture::new("{}").await;
    let (id, cookie) = pair(&f.app).await;
    let (other_id, other) = pair(&f.app).await;
    assert_ne!(id, other_id);
    assert!(cookie != other);
    let sid = create(&f.app, &cookie, "worker").await;
    let queued = queue(&f.app, &cookie, &sid).await;
    fs::write(
        &f.policy,
        json!({"allowed_devices":[other_id],"revoked_devices":[id,"relay:default/lab"]})
            .to_string(),
    )
    .unwrap();
    let uri = format!("/api/v1/sessions/{sid}/runs");
    request(
        &f.app,
        "POST",
        &uri,
        &cookie,
        json!({"content":"revoked"}),
        StatusCode::FORBIDDEN,
    )
    .await;
    request(
        &f.app,
        "POST",
        "/api/v1/agents/worker/acp",
        &cookie,
        json!({"method":"initialize"}),
        StatusCode::FORBIDDEN,
    )
    .await;
    request(
        &f.app,
        "GET",
        "/api/v1/runtime",
        &other,
        Value::Null,
        StatusCode::OK,
    )
    .await;
    let run_id = queued["id"].as_str().unwrap();
    execute(&f.state, run_id).await;
    assert_eq!(run(&f.app, OWNER, run_id).await["status"], "failed");
    let rebuilt = router(Fixture::build(f.root.path()).await);
    request(
        &rebuilt,
        "POST",
        &uri,
        &cookie,
        json!({"content":"revoked"}),
        StatusCode::UNAUTHORIZED,
    )
    .await;
    for app in [&f.app, &rebuilt] {
        let refusal = request(
            app,
            "GET",
            "/r/t/default/lab/api/v1/runtime",
            OWNER,
            Value::Null,
            StatusCode::FORBIDDEN,
        )
        .await;
        assert!(refusal["error"]
            .as_str()
            .unwrap()
            .contains("revoked_devices"));
    }
}
