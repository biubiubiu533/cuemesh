//! Integration tests for MCP `resources/templates/list` and `completion/complete`
//! across both `/mcp/super-agent` and `/mcp`:
//! - `capabilities.completions` advertised in `initialize`.
//! - RFC 6570 URI templates for `artifact://{artifact_id}` and `skill://{skill_id}/{path}`.
//! - Prefix-matched completions for `skill_id`, `path`, and `artifact_id`.
//! - 100-item cap with accurate `total` and `hasMore`.
//! - Strict `-32602` validation for invalid `ref`, unknown template URIs, and unknown arguments.
//! - Multi-account isolation for `artifact_id` completion.

use axum::body::Body;
use axum::http::{Method, Request, StatusCode};
use cuemesh_core::Directory;
use cuemesh_manifest::profile::resolve_profile;
use cuemesh_manifest::ManifestSet;
use cuemesh_persist::{SqliteStore, Store};
use cuemesh_server::{router, AppState};
use serde_json::{json, Value};
use std::fs;
use std::sync::Arc;
use tempfile::tempdir;
use tower::ServiceExt;

const TEST_TEAM_YAML: &str = r#"
apiVersion: cuemesh.dev/v1
kind: Team
metadata:
  name: mcp-templates-completion-test
agents:
  - id: generalist
    type: generic
    role: general-coder
    tags: [coding]
    entrypoints:
      acp:
        command: ["codex", "app-server"]
        protocol: codex-app-server
    capabilities:
      sessions: supported
      acp: supported
"#;

async fn build_app(token: Option<&str>) -> (axum::Router, tempfile::TempDir) {
    let dir = tempdir().expect("tempdir");
    let manifest_dir = dir.path().join("manifests");
    let accounts_dir = dir.path().join("accounts");
    let skills_dir = manifest_dir.join("skills").join("demo-skill");
    fs::create_dir_all(skills_dir.join("references")).unwrap();
    fs::write(manifest_dir.join("team.cuemesh.yaml"), TEST_TEAM_YAML).unwrap();
    fs::write(
        skills_dir.join("SKILL.md"),
        "---\nname: demo-skill\ndescription: Demo local skill for completion tests.\n---\n\n# Demo\n",
    )
    .unwrap();
    fs::write(skills_dir.join("references").join("guide.md"), "# Guide\n").unwrap();
    fs::write(
        skills_dir.join("references").join("checklist.md"),
        "# Checklist\n",
    )
    .unwrap();

    let set = ManifestSet::load(&manifest_dir).expect("load manifests");
    let resolved = resolve_profile("superagent", &set.team.plugins, &[], &[]).expect("profile");
    let db_path = dir.path().join("cuemesh.db");
    let store = Arc::new(SqliteStore::open(&db_path).expect("open sqlite"));
    store.migrate().await.expect("migrate");

    let skills_root = manifest_dir.join("skills");
    let mut state = AppState::new(
        Directory::new(set),
        store,
        "local",
        "127.0.0.1:4318",
        token.map(str::to_owned),
    )
    .expect("state")
    .with_resolved_profile(resolved)
    .with_manifest_directory(manifest_dir)
    .with_skills_dirs(vec![skills_root]);
    if token.is_some() {
        state = state.with_accounts_directory(accounts_dir);
    }

    (router(state), dir)
}

async fn send_rpc(
    app: &axum::Router,
    endpoint: &str,
    auth: Option<&str>,
    method: &str,
    params: Value,
) -> Value {
    let mut builder = Request::builder()
        .method(Method::POST)
        .uri(endpoint)
        .header("content-type", "application/json");
    if let Some(a) = auth {
        builder = builder.header("authorization", a);
    }
    let req = builder
        .body(Body::from(
            json!({
                "jsonrpc": "2.0",
                "id": 1,
                "method": method,
                "params": params,
            })
            .to_string(),
        ))
        .unwrap();
    let resp = app.clone().oneshot(req).await.unwrap();
    assert_eq!(resp.status(), StatusCode::OK, "POST {endpoint} {method}");
    let bytes = axum::body::to_bytes(resp.into_body(), 2 * 1024 * 1024)
        .await
        .unwrap();
    serde_json::from_slice(&bytes).expect("json body")
}

async fn rpc_ok(
    app: &axum::Router,
    endpoint: &str,
    auth: Option<&str>,
    method: &str,
    params: Value,
) -> Value {
    let body = send_rpc(app, endpoint, auth, method, params).await;
    assert!(
        body.get("error").is_none(),
        "unexpected error for {endpoint} {method}: {body}"
    );
    body["result"].clone()
}

async fn publish_artifact(app: &axum::Router, auth: Option<&str>, id: &str, title: &str) {
    let res = rpc_ok(
        app,
        "/mcp/super-agent",
        auth,
        "tools/call",
        json!({
            "name": "sa_library",
            "arguments": {
                "action": "publish_space",
                "id": id,
                "title": title,
                "html": format!("<html><title>{title}</title><body>{id}</body></html>")
            }
        }),
    )
    .await;
    assert_eq!(res["isError"], json!(false), "publish {id} failed: {res}");
}

#[tokio::test]
async fn both_endpoints_advertise_completions_and_templates() {
    let (app, _dir) = build_app(None).await;

    for endpoint in ["/mcp/super-agent", "/mcp"] {
        let init = rpc_ok(
            &app,
            endpoint,
            None,
            "initialize",
            json!({ "protocolVersion": "2025-11-25" }),
        )
        .await;
        assert!(
            init["capabilities"]["completions"].is_object(),
            "{endpoint} missing capabilities.completions: {init}"
        );

        let templates = rpc_ok(&app, endpoint, None, "resources/templates/list", json!({})).await;
        let arr = templates["resourceTemplates"]
            .as_array()
            .expect("resourceTemplates array");
        let uris: Vec<&str> = arr
            .iter()
            .filter_map(|t| t["uriTemplate"].as_str())
            .collect();
        assert!(
            uris.contains(&"artifact://{artifact_id}"),
            "{endpoint} missing artifact template: {templates}"
        );
        assert!(
            uris.contains(&"skill://{skill_id}/{path}"),
            "{endpoint} missing skill template: {templates}"
        );
        for item in arr {
            assert!(item["name"].as_str().is_some_and(|s| !s.is_empty()));
            assert!(item["description"].as_str().is_some_and(|s| !s.is_empty()));
            assert!(item["mimeType"].as_str().is_some_and(|s| !s.is_empty()));
        }
    }
}

#[tokio::test]
async fn completion_supports_skills_paths_100_cap_and_rejects_invalid_refs() {
    let (app, _dir) = build_app(None).await;

    // 1. skill_id completion
    let skill_res = rpc_ok(
        &app,
        "/mcp/super-agent",
        None,
        "completion/complete",
        json!({
            "ref": { "type": "ref/resource", "uri": "skill://{skill_id}/{path}" },
            "argument": { "name": "skill_id", "value": "demo-" }
        }),
    )
    .await;
    assert_eq!(skill_res["completion"]["values"], json!(["demo-skill"]));
    assert_eq!(skill_res["completion"]["total"], json!(1));
    assert_eq!(skill_res["completion"]["hasMore"], json!(false));

    // 2. path completion scoped by context.arguments.skill_id (local + dynamic)
    let path_res = rpc_ok(
        &app,
        "/mcp",
        None,
        "completion/complete",
        json!({
            "ref": { "type": "ref/resource", "uri": "skill://{skill_id}/{path}" },
            "argument": { "name": "path", "value": "references/" },
            "context": { "arguments": { "skill_id": "demo-skill" } }
        }),
    )
    .await;
    assert_eq!(
        path_res["completion"]["values"],
        json!(["references/checklist.md", "references/guide.md"])
    );
    assert_eq!(path_res["completion"]["total"], json!(2));
    assert_eq!(path_res["completion"]["hasMore"], json!(false));

    let dyn_path_res = rpc_ok(
        &app,
        "/mcp/super-agent",
        None,
        "completion/complete",
        json!({
            "ref": { "type": "ref/resource", "uri": "skill://{skill_id}/{path}" },
            "argument": { "name": "path", "value": "SK" },
            "context": { "arguments": { "skill_id": "cuemesh-harness" } }
        }),
    )
    .await;
    assert_eq!(dyn_path_res["completion"]["values"], json!(["SKILL.md"]));

    // 3. Publish 105 artifacts to verify 100-item cap, total, and hasMore.
    for i in 0..105 {
        publish_artifact(&app, None, &format!("cap-{i:03}"), &format!("Cap {i:03}")).await;
    }

    let capped = rpc_ok(
        &app,
        "/mcp/super-agent",
        None,
        "completion/complete",
        json!({
            "ref": { "type": "ref/resource", "uri": "artifact://{artifact_id}" },
            "argument": { "name": "artifact_id", "value": "cap-" }
        }),
    )
    .await;
    let values = capped["completion"]["values"].as_array().expect("values");
    assert_eq!(values.len(), 100);
    assert_eq!(capped["completion"]["total"], json!(105));
    assert_eq!(capped["completion"]["hasMore"], json!(true));
    assert_eq!(values[0], json!("cap-000"));
    assert_eq!(values[99], json!("cap-099"));

    let narrow = rpc_ok(
        &app,
        "/mcp",
        None,
        "completion/complete",
        json!({
            "ref": { "type": "ref/resource", "uri": "artifact://{artifact_id}" },
            "argument": { "name": "artifact_id", "value": "cap-10" }
        }),
    )
    .await;
    assert_eq!(
        narrow["completion"]["values"],
        json!(["cap-100", "cap-101", "cap-102", "cap-103", "cap-104"])
    );
    assert_eq!(narrow["completion"]["total"], json!(5));
    assert_eq!(narrow["completion"]["hasMore"], json!(false));

    // 4. Invalid ref type, unknown template URI, unknown argument -> -32602
    let bad_cases = vec![
        json!({
            "ref": { "type": "ref/prompt", "name": "some-prompt" },
            "argument": { "name": "arg", "value": "" }
        }),
        json!({
            "ref": { "type": "ref/resource", "uri": "unknown://{id}" },
            "argument": { "name": "id", "value": "" }
        }),
        json!({
            "ref": { "type": "ref/resource", "uri": "artifact://{artifact_id}" },
            "argument": { "name": "wrong_name", "value": "" }
        }),
        json!({
            "ref": { "type": "ref/resource", "uri": "skill://{skill_id}/{path}" },
            "argument": { "name": "wrong_name", "value": "" }
        }),
        json!({}),
    ];
    for params in bad_cases {
        let err = send_rpc(
            &app,
            "/mcp/super-agent",
            None,
            "completion/complete",
            params,
        )
        .await;
        assert_eq!(
            err["error"]["code"],
            json!(-32602),
            "expected -32602, got: {err}"
        );
    }
}

#[tokio::test]
async fn completion_artifact_id_is_strictly_account_isolated() {
    let owner_token = "owner-secret-token-for-mcp-completion-isolation";
    let (app, _dir) = build_app(Some(owner_token)).await;
    let owner_auth = format!("Bearer {owner_token}");

    let create_account = |id: &'static str| {
        let app = app.clone();
        let owner_auth = owner_auth.clone();
        async move {
            let req = Request::builder()
                .method(Method::POST)
                .uri("/api/v1/accounts")
                .header("content-type", "application/json")
                .header("authorization", owner_auth)
                .body(Body::from(json!({ "id": id }).to_string()))
                .unwrap();
            let resp = app.oneshot(req).await.unwrap();
            assert_eq!(resp.status(), StatusCode::CREATED);
            let bytes = axum::body::to_bytes(resp.into_body(), 1024 * 1024)
                .await
                .unwrap();
            let val: Value = serde_json::from_slice(&bytes).unwrap();
            format!("Bearer {}", val["token"].as_str().unwrap())
        }
    };

    let tok_a = create_account("acct-alpha").await;
    let tok_b = create_account("acct-beta").await;

    publish_artifact(&app, Some(&tok_a), "shared-alpha-secret", "Alpha Report").await;
    publish_artifact(&app, Some(&tok_b), "shared-beta-secret", "Beta Report").await;

    for endpoint in ["/mcp/super-agent", "/mcp"] {
        let res_a = rpc_ok(
            &app,
            endpoint,
            Some(&tok_a),
            "completion/complete",
            json!({
                "ref": { "type": "ref/resource", "uri": "artifact://{artifact_id}" },
                "argument": { "name": "artifact_id", "value": "shared-" }
            }),
        )
        .await;
        assert_eq!(
            res_a["completion"]["values"],
            json!(["shared-alpha-secret"]),
            "{endpoint} leaked account B artifact to account A: {res_a}"
        );

        let res_b = rpc_ok(
            &app,
            endpoint,
            Some(&tok_b),
            "completion/complete",
            json!({
                "ref": { "type": "ref/resource", "uri": "artifact://{artifact_id}" },
                "argument": { "name": "artifact_id", "value": "shared-" }
            }),
        )
        .await;
        assert_eq!(
            res_b["completion"]["values"],
            json!(["shared-beta-secret"]),
            "{endpoint} leaked account A artifact to account B: {res_b}"
        );
    }
}
