use super::*;
use std::fs;

fn policy(f: &Fixture, contents: &str) -> std::path::PathBuf {
    let path = f.dir().join("access.yaml");
    fs::write(&path, contents).unwrap();
    path
}

#[tokio::test]
async fn isolated_nodes_reject_external_targets_before_task_or_transport() {
    for target in ["ssh:fixture", "sandbox:fixture", "local"] {
        let mut f = Fixture::new(target);
        if target.starts_with("sandbox:") {
            f.node.sandbox_seed = Some(f.dir().join("absent-seed"));
        } else if target.starts_with("ssh:") {
            f.node.ssh_config = Some(f.dir().join("absent-config"));
        }
        f.registry();
        let state = f
            .state(Some(OWNER))
            .await
            .with_isolation_root(f.dir().join("isolated"))
            .unwrap();
        let app = router(state.clone());
        let (status, denied) = http(
            &app,
            "POST",
            "/api/v1/mesh/dispatch",
            Some(OWNER),
            dispatch_body(target, json!({"action":"prepare"}), Some("denied")),
        )
        .await;
        assert_eq!(status, StatusCode::FORBIDDEN, "{denied}");
        assert_eq!(denied["status"], "isolation_required");
        assert_eq!(denied["local_fallback"], false);
        assert!(state.store.list_tasks().await.unwrap().is_empty());
        assert!(!f.dir().join("node-state").exists());
        f.check_original();
    }
}

#[tokio::test]
async fn node_admission_checks_runtime_and_instance_even_before_prepare() {
    let mut f = Fixture::new("ssh:fixture");
    f.node.ssh_config = Some(f.dir().join("absent-config"));
    f.registry();
    let path = policy(&f, "{}");
    let state = f
        .state(Some(OWNER))
        .await
        .with_resource_policy(path)
        .unwrap();
    let app = router(state.clone());
    for (rule, mode, expected) in [
        (
            "runtimes: {cuemesh.node.v1: disabled}",
            "disabled",
            "resource_disabled",
        ),
        (
            "allowed_execution_nodes: [local]",
            "disabled",
            "resource_disabled",
        ),
        (
            "revoked_devices: ['execution:ssh:fixture/test-worker']",
            "disabled",
            "resource_disabled",
        ),
        (
            "execution_nodes: {'ssh:fixture': read_only}",
            "read_only",
            "resource_read_only",
        ),
    ] {
        policy(&f, rule);
        let (_, roster) = http(&app, "GET", "/api/v1/mesh/nodes", Some(OWNER), Value::Null).await;
        let target = roster["nodes"]
            .as_array()
            .unwrap()
            .iter()
            .find(|node| node["node_id"] == "ssh:fixture")
            .unwrap();
        assert_eq!(target["device_id"], "execution:ssh:fixture/test-worker");
        assert_eq!(target["access_mode"], mode);
        let (status, result) = http(
            &app,
            "POST",
            "/api/v1/mesh/dispatch",
            Some(OWNER),
            dispatch_body("ssh:fixture", json!({"action":"prepare"}), Some("once")),
        )
        .await;
        assert_eq!(status, StatusCode::FORBIDDEN, "{result}");
        assert_eq!(result["status"], expected);
    }
    assert!(state.store.list_tasks().await.unwrap().is_empty());
    assert!(!f.dir().join("node-state").exists());
}

#[tokio::test]
async fn local_command_sees_the_persisted_contract_and_private_home_after_reopen() {
    let mut f = Fixture::new("local");
    let isolation = f.dir().join("isolated");
    let path = policy(&f, "{}");
    let scoped = |state: AppState| {
        state
            .with_isolation_root(isolation.clone())
            .unwrap()
            .with_resource_policy(path.clone())
            .unwrap()
    };
    let state = scoped(f.state(Some(OWNER)).await);
    let home = state.runtime_home().unwrap().unwrap();
    let project = home.workspace.join("node checkout");
    fs::rename(&f.node.binding.repository, &project).unwrap();
    f.node.binding.repository = project.display().to_string();
    f.registry();
    let app = router(state);
    let prepared = dispatch_local(&app, json!({"action":"prepare"}), Some("init")).await;
    assert_eq!(prepared["status"], "ready", "{prepared}");
    let id = prepared["task_id"].as_str().unwrap();
    let work = Path::new(prepared["output"]["workspace"]["cwd"].as_str().unwrap());
    assert!(work.canonicalize().unwrap().starts_with(&home.workspace));
    drop(app);
    let state = scoped(f.state(Some(OWNER)).await);
    let app = router(state.clone());
    let (_, run) = http(
        &app,
        "GET",
        &format!("/api/v1/runs/{id}"),
        Some(OWNER),
        Value::Null,
    )
    .await;
    let contract = &run["deployment_contract"];
    assert_eq!(contract["execution_node"], "local", "{run}");
    assert_eq!(
        contract["accessible_resources"]["runtimes"][PROTOCOL],
        "allow"
    );
    assert_eq!(
        contract["accessible_resources"]["workspace_roots"][0],
        json!(home.workspace)
    );
    assert_eq!(run["deployment_attempts"].as_array().unwrap().len(), 1);
    assert_eq!(
        run["deployment_attempts"][0]["deployment_contract"],
        *contract
    );
    let args = json!({"action":"command","run_id":id,"attempt":1,"argv":["node","-e",
        "const e=process.env;require('fs').writeFileSync('scope.json',JSON.stringify({contract:JSON.parse(e.CUEMESH_DEPLOYMENT_CONTRACT),home:e.HOME,codex:e.CODEX_HOME,owner:e.CUEMESH_TOKEN,accounts:e.CUEMESH_ACCOUNTS_DIR}))"]});
    policy(&f, "execution_nodes: {local: read_only}");
    let denied = dispatch_local(&app, args.clone(), Some("check")).await;
    assert_eq!(denied["status"], "resource_read_only");
    assert!(!work.join("scope.json").exists());
    let read = json!({"action":"read_file","run_id":id,"attempt":1,"path":"tracked.txt"});
    assert_eq!(dispatch_local(&app, read.clone(), None).await["ok"], true);
    policy(&f, "revoked_devices: ['execution:local/test-worker']");
    assert_eq!(
        dispatch_local(&app, read.clone(), None).await["status"],
        "resource_disabled"
    );
    policy(&f, "{}");
    let result = dispatch_local(&app, args, Some("check")).await;
    assert_eq!(result["ok"], true, "{result}");
    let observed: Value =
        serde_json::from_slice(&fs::read(work.join("scope.json")).unwrap()).unwrap();
    assert_eq!(
        observed,
        json!({"contract":contract,"home":home.home,"codex":home.home.join(".codex")})
    );
    assert!(!project.join("scope.json").exists());
    let key = cuemesh_persist::deployment_key(id);
    let (revision, _) = state.store.settings(&key).await.unwrap();
    state
        .store
        .replace_settings(&key, revision, json!({}))
        .await
        .unwrap();
    let denied = dispatch_local(&app, read, None).await;
    assert_eq!(denied["status"], "node_contract_mismatch");
}

#[tokio::test]
async fn worker_requires_original_admission_and_rejects_widened_mcp_grants() {
    let mut f = Fixture::new("ssh:fixture");
    let endpoint = "http://127.0.0.1:1/mcp";
    f.node.binding.mcp_endpoint = Some(endpoint.into());
    f.node.binding.dcc_instance_id = Some("dcc-one".into());
    let path = policy(&f, "dcc_instances: {dcc-one: read_only}");
    let state = f
        .state(Some(OWNER))
        .await
        .with_resource_policy(path)
        .unwrap();
    let mut request = f.request().await;
    request.admission = access::Admission::new(&state, &f.node.binding).unwrap();
    let worker = f.dir().join("worker");
    let snapshot = worker::handle(&f.node, &worker, &request).await.unwrap();
    request.workspace = Some(snapshot.workspace);
    request.operation = Action::McpTool {
        name: "write".into(),
        arguments: json!({}),
    };
    request.operation_id = Some("write".into());
    policy(&f, "{}");
    assert_eq!(
        access::check(&state, &request, true),
        Err(Fault::ResourceReadOnly)
    );
    assert_eq!(
        worker::handle(&f.node, &worker, &request)
            .await
            .unwrap_err(),
        Fault::ResourceReadOnly
    );
    let mut forged = request.clone();
    forged.admission = access::Admission::new(&state, &f.node.binding).unwrap();
    assert_eq!(
        worker::handle(&f.node, &worker, &forged).await.unwrap_err(),
        Fault::NodeContractMismatch
    );
    request.operation = Action::McpTool {
        name: "inspect_instance".into(),
        arguments: json!({}),
    };
    policy(&f, &format!("mcp_servers: {{'{endpoint}': disabled}}"));
    assert_eq!(
        access::check(&state, &request, true),
        Err(Fault::ResourceDisabled)
    );
    policy(&f, "{}");
    assert!(access::check(&state, &request, true).is_ok());
    // Even a now-allowed operation cannot acquire a grant absent at prepare.
    f.node.mcp = Some(McpGrant {
        token_env: "FIXTURE_ONLY".into(),
        tools: vec!["inspect_instance".into()],
    });
    assert_eq!(
        worker::handle(&f.node, &worker, &request)
            .await
            .unwrap_err(),
        Fault::McpUnavailable
    );
    f.node.mcp.as_mut().unwrap().token_env = "CUEMESH_TOKEN".into();
    fs::write(f.dir().join("worker.json"), json!(f.node).to_string()).unwrap();
    assert!(Node::worker(&f.dir().join("worker.json")).is_err());
    f.check_original();
}
