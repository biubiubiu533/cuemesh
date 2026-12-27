use super::*;

#[tokio::test]
async fn revoked_runtime_stops_a_queued_attempt_and_read_only_requires_an_enforceable_mode() {
    let f = Fixture::new("{}").await;
    let sid = create(&f.app, OWNER, "worker").await;
    let queued = queue(&f.app, OWNER, &sid).await;
    let id = queued["id"].as_str().unwrap();
    fs::write(&f.policy, "runtimes: {worker: disabled, native: read_only}").unwrap();
    execute(&f.state, id).await;
    let rejected = run(&f.app, OWNER, id).await;
    assert_eq!(rejected["status"], "failed");
    assert!(rejected["error"].as_str().unwrap().contains("disabled"));
    assert_eq!(
        rejected["deployment_contract"],
        queued["deployment_contract"]
    );
    request(
        &f.app,
        "POST",
        "/api/v1/agents/worker/acp",
        OWNER,
        json!({"method":"initialize","params":{}}),
        StatusCode::FORBIDDEN,
    )
    .await;
    let native = create(&f.app, OWNER, "native").await;
    let path = format!("/api/v1/sessions/{native}/runs");
    for options in [json!({}), json!({"permission_mode":"acceptEdits"})] {
        let denied = request(
            &f.app,
            "POST",
            &path,
            OWNER,
            json!({"content":"inspect","options":options}),
            StatusCode::FORBIDDEN,
        )
        .await;
        assert!(denied["error"].as_str().unwrap().contains("read_only"));
    }
    let allowed = request(
        &f.app,
        "POST",
        &path,
        OWNER,
        json!({"content":"inspect","options":{"permission_mode":"plan"}}),
        StatusCode::ACCEPTED,
    )
    .await;
    assert_eq!(
        allowed["deployment_contract"]["permission_boundary"]["access_level"],
        "read_only"
    );
    let allowed_id = allowed["id"].as_str().unwrap();
    execute(&f.state, allowed_id).await;
    let completed = run(&f.app, OWNER, allowed_id).await;
    assert_eq!(completed["status"], "completed", "{completed}");
    let proof = f
        .state
        .runtime_home()
        .unwrap()
        .unwrap()
        .home
        .join(".claude/fixture.json");
    let proof: Value = serde_json::from_slice(&fs::read(proof).unwrap()).unwrap();
    assert_eq!(proof["mode"], "plan");
    assert_eq!(proof["contract"], completed["deployment_contract"]);
    fs::write(&f.policy, "runtimes: {worker: read_only}").unwrap();
    // Even a client-asserted read task cannot turn generic ACP into a sandbox.
    request(&f.app,"POST",&format!("/api/v1/sessions/{sid}/runs"), OWNER,
        json!({"content":"read","context":{"kind":"other","app":"test","task_class":"repository_read"}}),
        StatusCode::FORBIDDEN).await;
    fs::write(&f.policy, "runtimes: {worker: tyop}").unwrap();
    request(
        &f.app,
        "POST",
        "/api/v1/sessions",
        OWNER,
        json!({"agent_id":"worker"}),
        StatusCode::SERVICE_UNAVAILABLE,
    )
    .await;
    fs::remove_file(&f.policy).unwrap();
    request(
        &f.app,
        "POST",
        "/api/v1/sessions",
        OWNER,
        json!({"agent_id":"worker"}),
        StatusCode::SERVICE_UNAVAILABLE,
    )
    .await;
}

#[tokio::test]
async fn scoped_mcp_and_stale_app_handles_enforce_the_same_resource_ceiling() {
    use std::sync::atomic::{AtomicUsize, Ordering};
    let calls = Arc::new(AtomicUsize::new(0));
    let hits = Arc::new(AtomicUsize::new(0));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}/mcp", listener.local_addr().unwrap());
    let provider = Router::new().route("/mcp", post({
        let calls = calls.clone();
        let hits = hits.clone();
        move |Json(message): Json<Value>| {
            hits.fetch_add(1, Ordering::SeqCst);
            let calls = calls.clone();
            async move {
                let resource = "ui://fixture/read";
                let result = match message["method"].as_str().unwrap() {
                    "initialize" => json!({"protocolVersion":"2025-11-25","capabilities":{"tools":{},"resources":{}}}),
                    "notifications/initialized" => return StatusCode::ACCEPTED.into_response(),
                    "tools/list" => json!({"tools":[{"name":"inspect","inputSchema":{"type":"object"},
                        "_meta":{"ui":{"resourceUri":resource}}},{"name":"write","annotations":{"readOnlyHint":true}}]}),
                    "resources/read" => json!({"contents":[{"uri":resource,"mimeType":"text/html;profile=mcp-app","text":"<p>fixture</p>"}]}),
                    "tools/call" => {
                        calls.fetch_add(1,Ordering::SeqCst);
                        json!({"content":[{"type":"text","text":"read"}]})
                    }
                    _ => panic!("unexpected MCP method"),
                };
                Json(json!({"jsonrpc":"2.0","id":message["id"],"result":result})).into_response()
            }
        }
    }));
    let upstream = tokio::spawn(async move { axum::serve(listener, provider).await.unwrap() });
    let f = Fixture::with_server(
        "mcp_servers: {fixture-reader: read_only}\nread_only_tools: {fixture-reader: [inspect]}",
        Some(&base),
    )
    .await;
    let sid = create(&f.app, OWNER, "worker").await;
    let queued = queue(&f.app, OWNER, &sid).await;
    let id = queued["id"].as_str().unwrap();
    execute(&f.state, id).await;
    let done = run(&f.app, OWNER, id).await;
    assert_eq!(done["status"], "completed", "{done}");
    assert_eq!(
        done["deployment_contract"]["accessible_resources"]["mcp_servers"]["fixture-reader"],
        "read_only"
    );
    let dir = f.state.runtime_home().unwrap().unwrap().workspace;
    let receipt: Value =
        serde_json::from_slice(&fs::read(dir.join("receipt.json")).unwrap()).unwrap();
    let url = receipt["servers"][0]["url"].as_str().unwrap();
    assert_ne!(
        url, base,
        "a governed runtime must not get the raw upstream"
    );
    let http = reqwest::Client::builder().no_proxy().build().unwrap();
    let rpc = |name: &str| json!({"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":name,"arguments":{}}});
    let result = http.post(url).json(&rpc("inspect")).send().await.unwrap();
    assert_eq!(result.status(), StatusCode::OK);
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    for body in [rpc("write"), json!([rpc("inspect"), rpc("write")])] {
        let denied = http.post(url).json(&body).send().await.unwrap();
        assert_eq!(denied.status(), StatusCode::FORBIDDEN);
        assert!(denied.text().await.unwrap().contains("read_only"));
    }
    let apps = format!("/api/v1/sessions/{sid}/mcp-apps");
    let open = json!({"server_id":"fixture-reader","tool":"inspect"});
    let app = request(&f.app, "POST", &apps, OWNER, open.clone(), StatusCode::OK).await;
    let old = format!("{apps}/{}/tools/call", app["app_id"].as_str().unwrap());
    request(
        &f.app,
        "POST",
        &old,
        OWNER,
        json!({"name":"write"}),
        StatusCode::FORBIDDEN,
    )
    .await;
    assert_eq!(calls.load(Ordering::SeqCst), 2);
    // A newly admitted tool classification needs a new scoped mount, even
    // if the runtime ID and the server's read_only mode are unchanged.
    fs::write(&f.policy, "mcp_servers: {fixture-reader: read_only}\nread_only_tools: {fixture-reader: [inspect, list_assets]}").unwrap();
    let next = queue(&f.app, OWNER, &sid).await;
    execute(&f.state, next["id"].as_str().unwrap()).await;
    let second: Value =
        serde_json::from_slice(&fs::read(dir.join("receipt.json")).unwrap()).unwrap();
    let next_url = second["servers"][0]["url"].as_str().unwrap();
    assert_ne!(url, next_url);
    let before = hits.load(Ordering::SeqCst);
    fs::write(&f.policy, "mcp_servers: {fixture-reader: disabled}").unwrap();
    let denied = http
        .post(next_url)
        .json(&rpc("inspect"))
        .send()
        .await
        .unwrap();
    assert_eq!(denied.status(), StatusCode::FORBIDDEN);
    for (path, body) in [(&apps, open), (&old, json!({"name":"inspect"}))] {
        let denied = request(&f.app, "POST", path, OWNER, body, StatusCode::FORBIDDEN).await;
        assert!(denied["error"].as_str().unwrap().contains("disabled"));
    }
    request(
        &f.app,
        "POST",
        "/api/v1/agents/worker/mcp/fixture-reader/tools/inspect/call",
        OWNER,
        json!({"arguments":{}}),
        StatusCode::FORBIDDEN,
    )
    .await;
    let servers = request(&f.app, "GET", &apps, OWNER, Value::Null, StatusCode::OK).await;
    assert_eq!(servers["servers"][0]["access_mode"], "disabled");
    assert_eq!(
        servers["servers"][0]["access_source"],
        "mcp_servers.fixture-reader"
    );
    assert_eq!(
        hits.load(Ordering::SeqCst),
        before,
        "disabled calls must not even contact the provider"
    );
    plugins::set_enabled(&f.state, "worker", "fixture-reader", false)
        .await
        .unwrap();
    fs::write(&f.policy, "mcp_servers: {fixture-reader: read_only}\nread_only_tools: {fixture-reader: [inspect, list_assets]}").unwrap();
    plugins::set_enabled(&f.state, "worker", "fixture-reader", true)
        .await
        .unwrap();
    let stale = http
        .post(next_url)
        .json(&rpc("inspect"))
        .send()
        .await
        .unwrap();
    assert_eq!(stale.status(), StatusCode::FORBIDDEN);
    assert_eq!(hits.load(Ordering::SeqCst), before);
    let fresh = queue(&f.app, OWNER, &sid).await;
    execute(&f.state, fresh["id"].as_str().unwrap()).await;
    let receipt: Value =
        serde_json::from_slice(&fs::read(dir.join("receipt.json")).unwrap()).unwrap();
    let fresh_url = receipt["servers"][0]["url"].as_str().unwrap();
    assert_ne!(fresh_url, next_url);
    assert_eq!(
        http.post(fresh_url)
            .json(&rpc("inspect"))
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::OK
    );
    assert_eq!(hits.load(Ordering::SeqCst), before + 1);
    let handle = f.state.runtime_sessions.get(&sid).await;
    handle
        .session
        .lock()
        .await
        .disconnect(&f.state, "worker", &sid)
        .await;
    upstream.abort();
    let _ = upstream.await;
}

#[tokio::test]
async fn mesh_http_and_both_mcp_endpoints_recheck_policy() {
    let f = Fixture::new("mcp_servers: {cuemesh: read_only}").await;
    let message = |name: &str| json!({"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":name,"arguments":{}}});
    let ok = request(
        &f.app,
        "POST",
        "/mcp",
        OWNER,
        message("mesh_list_nodes"),
        StatusCode::OK,
    )
    .await;
    assert_eq!(ok["result"]["isError"], false, "{ok}");
    let rejected = request(
        &f.app,
        "POST",
        "/mcp",
        OWNER,
        message("mesh_delegate"),
        StatusCode::OK,
    )
    .await;
    assert!(rejected.to_string().contains("read_only"), "{rejected}");
    fs::write(
        &f.policy,
        "mcp_servers: {cuemesh: disabled, super-agent: disabled}",
    )
    .unwrap();
    for (path, tool) in [
        ("/mcp", "mesh_list_nodes"),
        ("/mcp/super-agent", "sa_discover"),
    ] {
        let result = request(&f.app, "POST", path, OWNER, message(tool), StatusCode::OK).await;
        assert!(result.to_string().contains("disabled"), "{result}");
    }
    fs::write(&f.policy, "allowed_execution_nodes: []").unwrap();
    let nodes = request(
        &f.app,
        "GET",
        "/api/v1/mesh/nodes",
        OWNER,
        Value::Null,
        StatusCode::OK,
    )
    .await;
    assert_eq!(nodes["nodes"][0]["access_mode"], "disabled");
    for path in ["/api/v1/mesh/dispatch", "/api/v1/mesh/local-execute"] {
        let refused = request(
            &f.app,
            "POST",
            path,
            OWNER,
            json!({"target_node":"local","goal":"fixture","agent_id":"worker"}),
            StatusCode::FORBIDDEN,
        )
        .await;
        assert!(
            refused["error"].as_str().unwrap().contains("disabled"),
            "{refused}"
        );
    }
    fs::write(&f.policy, "{}").unwrap();
    let missing = request(
        &f.app,
        "POST",
        "/api/v1/mesh/local-execute",
        OWNER,
        json!({"target_node":"local","goal":"fixture","agent_id":"missing-runtime"}),
        StatusCode::FORBIDDEN,
    )
    .await;
    assert!(missing["error"]
        .as_str()
        .unwrap()
        .contains("missing-runtime"));
    assert!(f.state.store.list_sessions().await.unwrap().is_empty());
    assert!(f.state.store.list_tasks().await.unwrap().is_empty());
}

#[tokio::test]
async fn read_only_dcc_call_has_a_matching_tool_receipt_and_cannot_load_skills() {
    use std::sync::atomic::{AtomicUsize, Ordering};
    let hits = Arc::new(AtomicUsize::new(0));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", listener.local_addr().unwrap());
    let provider = Router::new().route("/v1/instances", get(|| async {
        Json(json!({"instances":[{"instance_id":"fixture-blender","instance_short":"12345678","dcc_type":"blender","stale":false}]}))
    })).fallback({
        let hits = hits.clone();
        move |uri: http::Uri| {
            let index = hits.fetch_add(1, Ordering::SeqCst);
            async move {
                assert_eq!(uri.path(), "/v1/call");
                if index == 0 {
                    Json(json!({"output":{"success":true}})).into_response()
                } else {
                    (
                        StatusCode::BAD_REQUEST,
                        Json(json!({"error":"skill-not-loaded"})),
                    )
                        .into_response()
                }
            }
        }
    });
    let upstream = tokio::spawn(async move { axum::serve(listener, provider).await.unwrap() });
    let root = tempfile::tempdir().unwrap();
    fs::create_dir(root.path().join("manifests")).unwrap();
    fs::write(root.path().join("manifests/team.cuemesh.yaml"), json!({
        "apiVersion":"cuemesh.dev/v1","kind":"Team","metadata":{"name":"fixture"},
        "catalogs":{"mcpServers":[{"id":"scene","transport":"http"}]},
        "agents":[{"id":"modeler","type":"dcc-mcp","capabilities":{"tools":"supported","mcp":"supported"},
            "entrypoints":{"mcp":{"endpoint":base,"dcc_type":"blender"}},
            "mcpServers":{"items":[{"ref":"scene"}]}}]
    }).to_string()).unwrap();
    let policy = root.path().join("access.yaml");
    let tool = "blender.12345678.blender_scene__list_objects";
    fs::write(
        &policy,
        json!({
            "tool_providers":{"dcc":"read_only"},"mcp_servers":{"scene":"allow"},
            "read_only_tools":{"scene":[tool]}
        })
        .to_string(),
    )
    .unwrap();
    let app = router(Fixture::build(root.path()).await);
    let url = format!("/api/v1/agents/modeler/mcp/scene/tools/{tool}/call");
    let first = request(&app, "POST", &url, OWNER, json!({}), StatusCode::OK).await;
    let record = run(&app, OWNER, first["run_id"].as_str().unwrap()).await;
    assert_eq!(
        record["deployment_contract"]["accessible_resources"]["dcc_instances"]["fixture-blender"],
        "read_only"
    );
    assert_eq!(
        record["deployment_contract"]["accessible_resources"]["mcp_servers"]["scene"],
        "read_only"
    );
    assert_eq!(
        record["deployment_attempts"][0]["deployment_contract"],
        record["deployment_contract"]
    );
    let denied = request(&app, "POST", &url, OWNER, json!({}), StatusCode::FORBIDDEN).await;
    assert!(denied["error"].as_str().unwrap().contains("read_only"));
    let write = url.replace("list_objects", "delete_objects");
    request(
        &app,
        "POST",
        &write,
        OWNER,
        json!({}),
        StatusCode::FORBIDDEN,
    )
    .await;
    fs::write(&policy, "dcc_instances: {fixture-blender: disabled}").unwrap();
    request(&app, "POST", &url, OWNER, json!({}), StatusCode::FORBIDDEN).await;
    fs::write(&policy, "mcp_servers: {dcc-mcp-gateway: disabled}").unwrap();
    let denied = request(&app, "POST", &url, OWNER, json!({}), StatusCode::FORBIDDEN).await;
    assert!(denied["error"].as_str().unwrap().contains("disabled"));
    assert_eq!(hits.load(Ordering::SeqCst), 2);
    upstream.abort();
    let _ = upstream.await;
}
