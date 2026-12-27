mod fixture;
mod grants;
mod persistence;
mod resilience;

use super::tools::{DISCONNECT, DISCOVER, NAMES, PREVIEW, SAVE, VERIFY};
use super::{bindings, profiles::Workspace, Scope};
use crate::automation_mcp::Connection;
use crate::context_recall::tests::state;
use axum::http::StatusCode;
use fixture::*;
use serde_json::{json, Value};
use std::sync::Arc;
use uuid::Uuid;

const LIST: &str = "list_collaboration_items";
const GET: &str = "get_collaboration_item";
const CAPS: &str = "get_effective_capabilities";

#[tokio::test]
async fn turn_endpoint_discovers_registered_providers_and_reports_verified_actions() {
    let upstream = Upstream::open().await;
    let scope = turn(state().await, "buddy").await;
    upstream.setup(&scope, &[]);
    let request = scope
        .state
        .store
        .get_task(&scope.run)
        .await
        .unwrap()
        .unwrap();
    let entry = serde_json::from_value(json!({"command":["echo"]})).unwrap();
    let connection = Connection::open(&scope.state, &request, &entry)
        .await
        .unwrap()
        .unwrap();
    let client = reqwest::Client::builder().no_proxy().build().unwrap();
    let listed: Value = client
        .post(&connection.url)
        .json(&json!({"jsonrpc":"2.0", "id":1, "method":"tools/list"}))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let tools = listed["result"]["tools"].as_array().unwrap();
    for name in NAMES {
        let tool = tools.iter().find(|t| t["name"] == name).unwrap();
        assert_eq!(tool["inputSchema"]["additionalProperties"], false);
    }
    let absent = call(&scope, DISCOVER, json!({}), false).await;
    assert_eq!(absent["providers"].as_array().unwrap().len(), 3);
    for provider in absent["providers"].as_array().unwrap() {
        assert_eq!(provider["state"], "adapter_absent");
        assert_eq!(provider["adapter_present"], false);
    }
    upstream.setup(&scope, &["film"]);
    let empty = call(&scope, DISCOVER, json!({}), false).await;
    let choice = &empty["providers"][1]["choices"][0];
    assert_eq!(choice["state"], "not_connected");
    assert_eq!(upstream.count("/user"), 0);
    let plan = preview(&scope, choice).await;
    let workspace: Workspace =
        serde_json::from_value(json!({"provider":"github","workspace_id":"alpha"})).unwrap();
    let (revision, binding) = bindings::current(&scope, &workspace).await.unwrap();
    assert!(binding.is_none());
    assert_eq!(revision, 0);
    let result: Value = client.post(&connection.url)
        .json(&json!({"jsonrpc":"2.0","id":2,"method":"tools/call","params":{"name":SAVE,"arguments":plan}}))
        .send().await.unwrap().json().await.unwrap();
    clean(&result);
    let receipt = &result["result"]["structuredContent"];
    assert_eq!(receipt["verified"], true, "{result}");
    assert_eq!(receipt["changed"], true);
    assert_eq!(receipt["resolution"]["identity"]["login"], "editor");
    assert_eq!(receipt["resolution"]["canonical_project_id"], "41");
    assert_eq!(upstream.count(GH_ITEMS), 1);
    let (revision, saved) = bindings::current(&scope, &workspace).await.unwrap();
    assert_eq!(receipt["revision"], revision);
    let saved = saved.unwrap();
    clean(&json!(saved));
    assert_eq!(receipt["handle"], json!(saved.handle()));

    let cached = call(&scope, CAPS, json!({}), false).await;
    let domain = &cached["domains"]["collaboration"];
    assert_eq!(domain["read"], false);
    assert_eq!(domain["state"], "verification_required");
    assert_eq!(upstream.count(GH_ITEMS), 1);
    let live = call(&scope, CAPS, json!({"refresh":true}), false).await;
    let domain = &live["domains"]["collaboration"];
    assert_eq!(domain["read"], true);
    assert_eq!(domain["provider_write"], false);
    assert!(domain["supported_actions"]
        .as_array()
        .unwrap()
        .contains(&json!(LIST)));
    assert_eq!(upstream.count(GH_ITEMS), 2);
    assert_eq!(
        live["tools"]["available"],
        json!(tools.iter().map(|t| &t["name"]).collect::<Vec<_>>())
    );
    let page = call(
        &scope,
        LIST,
        json!({"handle":receipt["handle"],"limit":1}),
        false,
    )
    .await;
    assert_eq!(
        page["items"],
        json!([{"title":"Alpha","external_id":"7","status":"open"}])
    );
    assert_eq!(upstream.count(GH_ITEMS), 3);
}

#[tokio::test]
async fn multica_checks_the_installation_workspace_project_and_canonical_issue_on_every_read() {
    let upstream = Upstream::open().await;
    let scope = turn(state().await, "buddy").await;
    upstream.setup(&scope, &["studio"]);
    let receipt = connect(&scope, &upstream.profile("studio")).await;
    assert_eq!(
        receipt["resolution"]["identity"]["kind"],
        "multica_installation"
    );
    assert_eq!(receipt["resolution"]["identity"]["probe_issue_id"], ISSUE);
    assert_eq!(receipt["access"], json!([GET]));
    let handle = &receipt["handle"];
    let result = call(
        &scope,
        GET,
        json!({"handle":handle,"issue_ref":"ART-1"}),
        false,
    )
    .await;
    assert_eq!(result["items"][0]["external_id"], ISSUE);
    assert_eq!(
        call(&scope, LIST, json!({"handle":handle}), true).await["state"],
        "unsupported"
    );
    assert_eq!(upstream.count("/v1/issues"), 0);
    for key in ["workspace_id", "project_id", "identifier"] {
        let mut row = multica_row();
        row[key] = json!("foreign");
        upstream.force("/v1/issues/ART-1", StatusCode::OK, row);
        let report = call(&scope, VERIFY, json!({"handle":handle}), true).await;
        assert_eq!(report["state"], "scope_mismatch");
    }
    let mut row = multica_row();
    row["id"] = json!(Uuid::new_v4());
    upstream.force("/v1/issues/ART-1", StatusCode::OK, row);
    assert_eq!(
        call(&scope, VERIFY, json!({"handle":handle}), true).await["state"],
        "identity_changed"
    );
    upstream.clear();
    let mut row = multica_row();
    row["identifier"] = json!("ART-2");
    row["project_id"] = json!(Uuid::new_v4());
    upstream.force("/v1/issues/ART-2", StatusCode::OK, row);
    assert_eq!(
        call(
            &scope,
            GET,
            json!({"handle":handle,"issue_ref":"ART-2"}),
            true
        )
        .await["state"],
        "scope_mismatch"
    );
}

#[tokio::test]
async fn flow_exchanges_script_credentials_and_rejects_a_single_foreign_task() {
    let upstream = Upstream::open().await;
    let scope = turn(state().await, "buddy").await;
    upstream.setup(&scope, &["fx"]);
    let receipt = connect(&scope, &upstream.profile("fx")).await;
    assert_eq!(receipt["resolution"]["identity"]["kind"], "shotgrid_script");
    assert_eq!(receipt["resolution"]["identity"]["name"], "reviewer");
    let args = json!({"handle":receipt["handle"]});
    let result = call(&scope, LIST, args.clone(), false).await;
    assert_eq!(result["items"][0]["external_id"], "Task:83");
    assert!(upstream.count("/api/v1/auth/access_token") >= 3);
    let rows: Vec<_> = [42, 99]
        .iter()
        .map(|id| {
            json!({
                "id":1,"type":"Task","attributes":{"content":"foreign","sg_status_list":"ip"},
                "relationships":{"project":{"data":{"id":id,"type":"Project"}}}
            })
        })
        .collect();
    upstream.force("/api/v1/entity/tasks", StatusCode::OK, json!({"data":rows}));
    let blocked = call(
        &scope,
        LIST,
        json!({"handle":receipt["handle"],"limit":1}),
        true,
    )
    .await;
    assert_eq!(blocked["state"], "scope_mismatch");
    assert!(blocked.get("items").is_none());
    upstream.force(
        "/api/v1/auth/access_token",
        StatusCode::BAD_REQUEST,
        json!({"error":SCRIPT}),
    );
    assert_eq!(
        call(&scope, VERIFY, args, true).await["state"],
        "missing_authorization"
    );
}

#[tokio::test]
async fn two_workspaces_and_two_accounts_do_not_share_bindings_or_credentials() {
    let upstream = Upstream::open().await;
    let dir = tempfile::tempdir().unwrap();
    let mut root = state().await;
    root.accounts = Arc::new(crate::accounts::AccountRegistry::new(
        Some(dir.path().to_owned()),
        Uuid::new_v4(),
    ));
    root.accounts
        .create_account("isolated", None, Default::default(), true)
        .unwrap();
    let scope = turn(root.clone(), "buddy").await;
    upstream.setup(&scope, &["film", "beta"]);
    let a = connect(&scope, &upstream.profile("film")).await;
    let b = connect(&scope, &upstream.profile("beta")).await;
    let reads = |receipt: &Value| json!({"handle":receipt["handle"]});
    assert_ne!(a["handle"], b["handle"]);
    assert_eq!(
        call(&scope, LIST, reads(&a), false).await["items"][0]["title"],
        "Alpha"
    );
    assert_eq!(
        call(&scope, LIST, reads(&b), false).await["items"][0]["title"],
        "Beta"
    );
    let mut swapped = reads(&b);
    swapped["handle"]["connection_id"] = a["handle"]["connection_id"].clone();
    assert_eq!(
        call(&scope, VERIFY, swapped, true).await["state"],
        "not_connected"
    );

    let other_agent = turn(root.clone(), "other").await;
    let isolated = turn(root.for_account_id("isolated").await.unwrap(), "buddy").await;
    for foreign in [&isolated, &other_agent] {
        let discovery = call(foreign, DISCOVER, json!({}), false).await;
        assert!(!discovery.to_string().contains("alpha"));
        assert_eq!(
            call(foreign, LIST, reads(&a), true).await["state"],
            "not_connected"
        );
        assert_eq!(
            call(foreign, PREVIEW, json!({"target":a["target"]}), true).await["state"],
            "adapter_absent"
        );
    }
    upstream.setup(&isolated, &["film"]);
    let other = connect(&isolated, &upstream.profile("film")).await;
    assert_ne!(a["handle"], other["handle"]);
    root.accounts
        .revoke_account("isolated", false)
        .await
        .unwrap();
    assert_eq!(
        call(&isolated, VERIFY, reads(&other), true).await["state"],
        "forbidden"
    );
    assert_eq!(
        call(&scope, DISCONNECT, reads(&a), false).await["changed"],
        true
    );
    assert_eq!(
        call(&scope, VERIFY, reads(&b), false).await["verified"],
        true
    );
}
