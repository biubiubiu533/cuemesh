use super::*;
use crate::{deployment, resource_access::Mode};

#[tokio::test]
async fn disabled_and_read_only_collaboration_grants_bound_discovery_and_exchanges() {
    let upstream = Upstream::open().await;
    let root = tempfile::tempdir().unwrap();
    let path = root.path().join("access.yaml");
    std::fs::write(&path, "tool_providers: {github: read_only}").unwrap();
    let mut scope = turn(
        state().await.with_resource_policy(path.clone()).unwrap(),
        "buddy",
    )
    .await;
    upstream.setup(&scope, &["film"]);
    let policy = scope.state.policy().unwrap();
    let mut contract = deployment::contract_for(&scope.state, Mode::Allow).unwrap();
    contract
        .accessible_resources
        .runtimes
        .insert("buddy".into(), Mode::Allow);
    contract
        .accessible_resources
        .mcp_servers
        .insert("cuemesh_automation".into(), Mode::Allow);
    contract.accessible_resources.tool_providers = super::super::admitted(
        &scope.state,
        &scope.agent,
        &policy,
        &policy.mcp("cuemesh_automation"),
    );
    assert_eq!(contract.accessible_resources.tool_providers.len(), 1);
    scope.state.deployment = Some(Arc::new(contract));
    let choice = &call(&scope, DISCOVER, json!({}), false).await["providers"][1]["choices"][0];
    assert_eq!(choice["access_mode"], "read_only");
    assert_eq!(choice["supported_actions"], json!([PREVIEW]));
    let plan = preview(&scope, &upstream.profile("film")).await;
    let before = upstream.count("/user");
    // A policy relaxation and a new profile cannot widen the active turn.
    std::fs::write(&path, "{}").unwrap();
    upstream.setup(&scope, &["film", "next"]);
    let denied = call(&scope, SAVE, plan, true).await;
    assert_eq!(denied["state"], "resource_read_only");
    let newly_added = json!({"target":upstream.profile("next")["target"]});
    assert_eq!(
        call(&scope, PREVIEW, newly_added, true).await["state"],
        "resource_disabled"
    );
    std::fs::write(&path, "tool_providers: {github: disabled}").unwrap();
    let denied = call(
        &scope,
        PREVIEW,
        json!({"target":upstream.profile("film")["target"]}),
        true,
    )
    .await;
    assert_eq!(denied["state"], "resource_disabled");
    let report = call(&scope, DISCOVER, json!({"refresh":true}), false).await;
    assert_eq!(
        report["providers"][1]["choices"][0]["supported_actions"],
        json!([])
    );
    assert_eq!(upstream.count("/user"), before);
}

#[tokio::test]
async fn read_only_automation_lists_only_tools_it_can_dispatch() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("access.yaml");
    std::fs::write(&path, "mcp_servers: {cuemesh_automation: read_only}").unwrap();
    let scope = turn(state().await.with_resource_policy(path).unwrap(), "buddy").await;
    let listing = invoke(&scope, "tools/list", json!({})).await;
    let names = listing["tools"]
        .as_array()
        .unwrap()
        .iter()
        .map(|row| row["name"].as_str().unwrap())
        .collect::<Vec<_>>();
    for read in [
        DISCOVER,
        "list_plugins",
        "list_projects",
        "get_coding_run",
        "get_workspace_environment",
    ] {
        assert!(names.contains(&read), "{read}");
    }
    for change in [
        SAVE,
        DISCONNECT,
        "create_project",
        "create_thread",
        "start_coding_thread",
        "control_desktop_ui",
    ] {
        assert!(!names.contains(&change), "{change}");
        let result = invoke(&scope, "tools/call", json!({"name":change, "arguments":{}})).await;
        assert_eq!(result["isError"], true);
        assert!(result.to_string().contains("read_only"));
    }
    let view = call(&scope, CAPS, json!({}), false).await;
    for domain in ["projects", "coding_threads", "schedules", "workspace"] {
        assert_eq!(view["domains"][domain]["write"], false);
    }
}
