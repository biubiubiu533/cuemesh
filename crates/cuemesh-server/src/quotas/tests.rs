use super::*;
use axum::body::Body;
use cuemesh_persist::{PostgresStore, SqliteStore};
use sha2::Digest;
use std::sync::atomic::{AtomicUsize, Ordering};
use tower::ServiceExt;

fn member_token(name: &str) -> String {
    format!("cm_acct_u.{}", hex::encode(Sha256::digest(name)))
}

fn members() -> Members {
    let grants: Vec<_> = [
        ("red", "alice", true),
        ("red", "bob", false),
        ("blue", "alice", true),
        ("blue", "bob", false),
    ]
    .iter()
    .map(|(account, id, approver)| {
        let token = member_token(&format!("{account}-{id}"));
        json!({"account":account,"id":id,"approver":approver,
               "token_sha256":hex::encode(Sha256::digest(token))})
    })
    .collect();
    Members::parse(json!({"members":grants}).to_string().as_bytes()).unwrap()
}

async fn fixture(store: Arc<dyn Store>, url: &str) -> (tempfile::TempDir, AppState, String) {
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(
        dir.path().join("team.cuemesh.yaml"),
        format!(
            r#"
apiVersion: cuemesh.dev/v1
kind: Team
metadata:
  name: studio
agents:
  - id: maya
    type: model-api
    model: test
    max_concurrent_runs: 6
    entrypoints:
      model:
        base_url: {url}
        protocol: responses
        allow_private_base_url: true
        stream: true
    capabilities:
      sessions: supported
"#
        ),
    )
    .unwrap();
    store.migrate().await.unwrap();
    let set = cuemesh_manifest::ManifestSet::load(dir.path()).unwrap();
    let mut state = AppState::new(
        Directory::new(set),
        store.clone(),
        "local",
        "127.0.0.1:0",
        Some("owner-test".into()),
    )
    .unwrap()
    .with_manifest_directory(dir.path().to_owned())
    .with_personal_directory(dir.path().join("personal"))
    .with_artifact_directory(dir.path().join("artifacts"));
    let accounts =
        accounts::AccountRegistry::new(Some(dir.path().join("accounts")), state.web_session_key)
            .with_backend(store, members());
    let (_, token) = accounts
        .create_account("red", None, Default::default(), false)
        .unwrap();
    accounts
        .create_account("blue", None, Default::default(), false)
        .unwrap();
    state.accounts = Arc::new(accounts);
    // The CLI applies this builder after choosing the database. Reopen the
    // registry here too, so the test exercises its backend and member grants.
    state = state.with_accounts_directory(dir.path().join("accounts"));
    state.quotas = Some(Policy::testing(Limits {
        tenant: 100,
        user: 50,
    }));
    (dir, state, token)
}

async fn call(app: &Router, token: &str, uri: &str, body: Option<Value>) -> (StatusCode, Value) {
    let request = Request::builder()
        .method(if body.is_some() { "POST" } else { "GET" })
        .uri(uri)
        .header(header::AUTHORIZATION, format!("Bearer {token}"))
        .header("x-cuemesh-tenant-id", "spoofed")
        .header("x-cuemesh-user-id", Uuid::new_v4().to_string())
        .header(header::CONTENT_TYPE, "application/json")
        .body(Body::from(body.map(|v| v.to_string()).unwrap_or_default()))
        .unwrap();
    let response = app.clone().oneshot(request).await.unwrap();
    let status = response.status();
    if status == StatusCode::TOO_MANY_REQUESTS {
        assert_eq!(response.headers()[header::RETRY_AFTER], "15");
    }
    let bytes = axum::body::to_bytes(response.into_body(), 1024 * 1024)
        .await
        .unwrap();
    (
        status,
        serde_json::from_slice(&bytes).unwrap_or(Value::Null),
    )
}

#[tokio::test]
async fn independent_http_limits_are_bound_to_authenticated_members() {
    let (_dir, mut state, _) = fixture(
        Arc::new(SqliteStore::open_memory().unwrap()),
        "http://127.0.0.1:1/v1",
    )
    .await;
    state.quotas.as_mut().unwrap().requests = Limits { tenant: 3, user: 2 };
    let app = router(state.clone());
    let alice = member_token("red-alice");
    let bob = member_token("red-bob");
    let other = member_token("blue-alice");
    let path = "/api/v1/accounts/me";
    assert_eq!(
        call(&app, &member_token("unknown"), path, None).await.0,
        StatusCode::UNAUTHORIZED
    );
    for _ in 0..2 {
        let (status, me) = call(&app, &alice, path, None).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(me["account_id"], "red");
    }
    let (status, reason) = call(&app, &alice, path, None).await;
    assert_eq!(status, StatusCode::TOO_MANY_REQUESTS);
    assert_eq!(reason["code"], "user_rate_limited");
    assert_eq!(call(&app, &bob, path, None).await.0, StatusCode::OK);
    let (status, reason) = call(&app, &bob, path, None).await;
    assert_eq!(status, StatusCode::TOO_MANY_REQUESTS);
    assert_eq!(reason["code"], "tenant_rate_limited");
    assert_eq!(call(&app, &other, path, None).await.0, StatusCode::OK);
    state.accounts.revoke_account("blue", false).await.unwrap();
    assert_eq!(
        call(&app, &other, path, None).await.0,
        StatusCode::UNAUTHORIZED
    );
}

#[tokio::test]
async fn a_different_registry_never_inherits_old_members_or_account_credentials() {
    let (dir, original, token) = fixture(
        Arc::new(SqliteStore::open_memory().unwrap()),
        "http://127.0.0.1:1/v1",
    )
    .await;
    let member = member_token("red-alice");
    let old = original.for_account_id("red").await.unwrap();
    let other = original
        .clone()
        .with_accounts_directory(dir.path().join("other"));
    let (_, new_token) = other
        .accounts
        .create_account("red", None, Default::default(), false)
        .unwrap();
    assert!(original.accounts.authenticate_token(&member).is_some());
    assert!(original.accounts.authenticate_token(&token).is_some());
    assert!(original.accounts.authenticate_token(&new_token).is_none());
    assert!(other.accounts.authenticate_token(&member).is_none());
    assert!(other.accounts.authenticate_token(&token).is_none());
    assert!(other.accounts.authenticate_token(&new_token).is_some());
    let fresh = other.for_account_id("red").await.unwrap();
    assert!(!Arc::ptr_eq(&old.scope, &fresh.scope));
}

#[tokio::test]
async fn model_attempts_use_the_queued_identity_before_sending() {
    let hits = Arc::new(AtomicUsize::new(0));
    let calls = hits.clone();
    let mock = Router::new().route("/v1/responses",post(move || {
        calls.fetch_add(1, Ordering::SeqCst);
        async {
            ([(header::CONTENT_TYPE, "text/event-stream")],
             concat!("data: {\"type\":\"response.output_text.delta\",\"delta\":\"OK\"}\n\n",
                     "data: {\"type\":\"response.completed\",\"response\":{\"model\":\"test\",\"usage\":{\"input_tokens\":2,\"output_tokens\":1}}}\n\n"))
        }
    }));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}/v1", listener.local_addr().unwrap());
    let server = tokio::spawn(async move { axum::serve(listener, mock).await.unwrap() });
    let (_dir, root, _) = fixture(Arc::new(SqliteStore::open_memory().unwrap()), &url).await;
    for (identity, expected) in [
        ("red-alice", None),
        ("red-alice", Some("user")),
        ("red-bob", None),
        ("red-bob", Some("tenant")),
        ("blue-alice", None),
    ] {
        let principal = root
            .accounts
            .authenticate_token(&member_token(identity))
            .unwrap();
        let state = root.for_principal(&principal).await.unwrap();
        let session = open_session_for_agent(&state, "maya").await.unwrap();
        let subject = Subject::authenticated(&principal).unwrap();
        let task = subject
            .scope(enqueue_prompt(&state, &session, "test", "api", None))
            .await
            .unwrap();
        let (claimed, actor) = state
            .store
            .claim_scheduled(
                &now(),
                &timestamp_after_seconds(60),
                &state.instance_id,
                &[],
                lane_limits(&state),
            )
            .await
            .unwrap()
            .unwrap();
        assert_eq!(claimed.id, task.id);
        assert_eq!(actor.as_str(), principal.subject_id);
        actor
            .scope(conversations::execute_task(&state, claimed))
            .await;
        let result = state.store.get_task(&task.id).await.unwrap().unwrap();
        if let Some(scope) = expected {
            assert!(
                result
                    .last_error
                    .as_deref()
                    .is_some_and(|e| e.contains(&format!("429 {scope} model-api"))),
                "{result:?}"
            );
            assert!(!state
                .store
                .list_events(&session.id, 0)
                .await
                .unwrap()
                .iter()
                .any(|e| e.event_type == "prompt.started"));
        } else {
            assert_eq!(result.status, "completed", "{:?}", result.last_error);
        }
    }
    assert_eq!(hits.load(Ordering::SeqCst), 3);
    server.abort();
    let _ = server.await;
}

#[test]
fn member_file_rejects_ambiguous_grants_and_owner_escalation() {
    let grant = json!({"id":"alice","account":"red","token_sha256":"a".repeat(64)});
    for invalid in [
        json!({"members":[grant,grant]}),
        json!({"members":[grant,{"id":"alice","account":"red","token_sha256":"b".repeat(64)}]}),
        json!({"members":[grant,{"id":"bob","account":"blue","token_sha256":"a".repeat(64)}]}),
        json!({"members":[{"id":"alice","account":"default","token_sha256":"a".repeat(64)}]}),
        json!({"members":[{"id":"alice","account":"red","token_sha256":"a".repeat(64),"owner":true}]}),
    ] {
        assert!(Members::parse(invalid.to_string().as_bytes()).is_err());
    }
}

#[tokio::test]
async fn gateway_uses_authenticated_app_and_shares_the_account_budget() {
    let (dir, mut root, _) = fixture(
        Arc::new(SqliteStore::open_memory().unwrap()),
        "http://127.0.0.1:1/v1",
    )
    .await;
    root.quotas.as_mut().unwrap().requests = Limits { tenant: 3, user: 2 };
    let keys = [
        format!("cmgw_{}", "a".repeat(40)),
        format!("cmgw_{}", "b".repeat(40)),
    ];
    let apps: Vec<_> = keys.iter().enumerate().map(|(i,key)| json!({
        "id":format!("app{i}"),"account":"red","tenant":"billing","workspace":"team",
        "key_sha256":hex::encode(Sha256::digest(key)),
        "bindings":[{"alias":"agent","connection":"fake","capabilities":["chat.completions"]}]
    })).collect();
    let registry = json!({
        "version":1, "apps":apps,
        "connections":[{"id":"fake","protocol":"openai","version":"v1",
            "origin":"http://127.0.0.1:1","secret_ref":"env:MOCK_GATEWAY","model":"unit"}]
    });
    let path = dir.path().join("gateway.json");
    std::fs::write(&path, registry.to_string()).unwrap();
    let root = root.with_gateway_file(path);
    let red = root.for_account_id("red").await.unwrap();
    red.account_secrets
        .write()
        .unwrap()
        .insert("MOCK_GATEWAY".into(), "test-only".into());
    let actor = Principal {
        tenant_id: "red".into(),
        subject_id: "gateway:app0".into(),
        ..Principal::local_owner()
    };
    Subject::authenticated(&actor)
        .unwrap()
        .scope(model_attempt(&red))
        .await
        .unwrap();
    let app = router(root);
    let (status, body) = call(
        &app,
        &keys[0],
        "/v1/chat/completions",
        Some(json!({
            "model":"agent","messages":[{"role":"user","content":"unit"}]
        })),
    )
    .await;
    assert_eq!(status, StatusCode::TOO_MANY_REQUESTS, "{body}");
    assert_eq!(body["resource"], "model-api");
    assert_eq!(body["code"], "user_rate_limited");
    assert_eq!(
        call(&app, &keys[0], "/v1/models", None).await.0,
        StatusCode::OK
    );
    assert_eq!(
        call(&app, &keys[0], "/v1/models", None).await.1["code"],
        "user_rate_limited"
    );
    assert_eq!(
        call(&app, &keys[1], "/v1/models", None).await.0,
        StatusCode::OK
    );
    assert_eq!(
        call(
            &app,
            &member_token("red-alice"),
            "/api/v1/accounts/me",
            None
        )
        .await
        .1["code"],
        "tenant_rate_limited"
    );
    assert_eq!(
        call(
            &app,
            &member_token("blue-alice"),
            "/api/v1/accounts/me",
            None
        )
        .await
        .0,
        StatusCode::OK
    );
}

#[tokio::test]
async fn scheduler_reserves_capacity_across_backlogged_accounts_and_users() {
    // Hold each actual provider call until every available lane is occupied.
    // No sleeps or assumptions about the relative speed of the two accounts.
    let (started, mut arrivals) = tokio::sync::mpsc::channel(16);
    let gate = Arc::new(tokio::sync::Semaphore::new(0));
    let permits = gate.clone();
    let mock = Router::new().route(
        "/v1/responses",
        post(move || {
            let started = started.clone();
            let permits = permits.clone();
            async move {
                let _ = started.send(()).await;
                let _ = permits.acquire().await;
                StatusCode::NO_CONTENT
            }
        }),
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}/v1", listener.local_addr().unwrap());
    let server = tokio::spawn(async move { axum::serve(listener, mock).await.unwrap() });
    let (_dir, mut root, _) = fixture(Arc::new(SqliteStore::open_memory().unwrap()), &url).await;
    root.quotas.as_mut().unwrap().models = Limits {
        tenant: 50,
        user: 20,
    };
    for identity in ["red-alice", "red-bob", "blue-alice", "blue-bob"] {
        let principal = root
            .accounts
            .authenticate_token(&member_token(identity))
            .unwrap();
        let state = root.for_principal(&principal).await.unwrap();
        for _ in 0..4 {
            let session = open_session_for_agent(&state, "maya").await.unwrap();
            Subject::authenticated(&principal)
                .unwrap()
                .scope(enqueue_prompt(&state, &session, identity, "api", None))
                .await
                .unwrap();
        }
    }
    let (stop, stopping) = tokio::sync::watch::channel(false);
    let scheduler = scheduler::start(&root, stopping);
    let occupied = tokio::time::timeout(Duration::from_secs(60), async {
        for _ in 0..scheduler::MAX_CONCURRENT_LANES {
            arrivals.recv().await.unwrap();
        }
    })
    .await;
    let mut counts = Vec::new();
    for tenant in ["red", "blue"] {
        let scoped = root.for_account_id(tenant).await.unwrap();
        let tasks = scoped.store.list_tasks().await.unwrap();
        let running: Vec<_> = tasks.iter().filter(|t| t.status == "running").collect();
        counts.push((
            running.len(),
            running
                .iter()
                .filter(|t| t.prompt.ends_with("alice"))
                .count(),
        ));
    }
    let _ = stop.send(true);
    scheduler.shutdown().await;
    gate.close();
    server.abort();
    let _ = server.await;
    assert!(
        occupied.is_ok(),
        "provider calls did not fill all lanes: {counts:?}"
    );
    for (running, alice) in counts {
        assert_eq!(running, 3);
        assert!((1..=2).contains(&alice), "no user may own all tenant lanes");
    }
}

#[tokio::test]
#[ignore = "requires disposable PostgreSQL with a non-bypass role"]
async fn postgres_tenant_http_contract() {
    let dsn = std::env::var("CUEMESH_TEST_POSTGRES_DSN").unwrap();
    let root = Arc::new(PostgresStore::open_with_pool_size(&dsn, 1).await.unwrap());
    let (dir, state, agent) = fixture(root, "http://127.0.0.1:1/v1").await;
    let app = router(state.clone());
    let alice = member_token("red-alice");
    let other = member_token("blue-alice");
    let red = state.for_account_id("red").await.unwrap();
    let blue = state.for_account_id("blue").await.unwrap();
    assert_eq!(red.store.database_backend(), "postgresql");
    assert_eq!(blue.store.database_backend(), "postgresql");
    assert!(!dir.path().join("accounts/red/cuemesh.db").exists());
    let (code, session) = call(
        &app,
        &alice,
        "/api/v1/sessions",
        Some(json!({"agent_id":"maya"})),
    )
    .await;
    assert_eq!(code, StatusCode::CREATED, "{session}");
    let id = session["id"].as_str().unwrap();
    assert!(red.store.get_session(id).await.unwrap().is_some());
    assert!(blue.store.get_session(id).await.unwrap().is_none());
    assert!(state.store.get_session(id).await.unwrap().is_none());
    let (code, _) = call(&app, &other, &format!("/api/v1/sessions/{id}"), None).await;
    assert_eq!(code, StatusCode::NOT_FOUND);
    // Both credentials address the same agent and immutable source key.
    // The tenant is determined before any path or JSON field is processed.
    let memory = "/api/v1/agents/maya/memory";
    for (token, text) in [(&alice, "red-secret"), (&other, "blue-secret")] {
        let (code, record) = call(
            &app,
            token,
            memory,
            Some(json!({
                "source":"local","event_key":"shared","content":text
            })),
        )
        .await;
        assert_eq!(code, StatusCode::OK, "{record}");
        assert_eq!(record["id"], 1);
        let (code, page) = call(&app, token, "/api/v1/agents/maya/memory/hot", None).await;
        assert_eq!(code, StatusCode::OK, "{page}");
        assert_eq!(page["items"][0]["content"], text);
        let (code, rows) = call(
            &app,
            token,
            "/api/v1/personal/maya/memory/query",
            Some(json!({"sql":"SELECT content FROM agent_memories"})),
        )
        .await;
        assert_eq!(code, StatusCode::OK, "{rows}");
        assert_eq!(rows["result"]["rows"], json!([{"content":text}]));
    }
    let (code, _) = call(
        &app,
        &alice,
        &format!("/api/v1/sessions/{id}/messages"),
        Some(json!({"role":"user","content":"quasaralpha"})),
    )
    .await;
    assert_eq!(code, StatusCode::CREATED);
    for (token, total) in [(&alice, 1), (&other, 0)] {
        let (code, hits) = call(
            &app,
            token,
            "/api/v1/personal/maya/memory/search?q=quasaralpha&all_sessions=true",
            None,
        )
        .await;
        assert_eq!(code, StatusCode::OK, "{hits}");
        assert_eq!(hits["total"], total);
    }
    let (code, artifact) = call(
        &app,
        &alice,
        "/api/v1/artifacts",
        Some(json!({"title":"private","html":"<h1>Review</h1>"})),
    )
    .await;
    assert_eq!(code, StatusCode::CREATED, "{artifact}");
    let artifact_id = artifact["id"].as_str().unwrap();
    assert!(!dir
        .path()
        .join("accounts/red/artifacts/artifacts.sqlite3")
        .exists());
    assert_eq!(
        red.artifact_store()
            .unwrap()
            .read(artifact_id, None, true, "")
            .unwrap()
            .html
            .as_deref(),
        Some("<h1>Review</h1>")
    );
    assert!(red
        .tool_output_store()
        .unwrap()
        .read(artifact_id, None, false, "")
        .is_err());
    assert!(!dir
        .path()
        .join("accounts/red/artifacts/tool-outputs/artifacts.sqlite3")
        .exists());
    assert_eq!(
        call(
            &app,
            &other,
            &format!("/api/v1/artifacts/{artifact_id}"),
            None
        )
        .await
        .0,
        StatusCode::NOT_FOUND
    );
    red.store
        .upsert_approval(&ApprovalRecord {
            id: "pending".into(),
            session_id: Some(id.into()),
            run_id: None,
            status: "pending".into(),
            summary: "release".into(),
            created_at: now(),
            decided_by: None,
            decided_at: None,
        })
        .await
        .unwrap();
    let path = "/api/v1/approvals/pending";
    for (token, account) in [
        ("owner-test", "red"),
        (&other, "red"),
        (&agent, "red"),
        (&member_token("red-bob"), "red"),
        (&alice, "blue"),
    ] {
        let (code, _) = call(
            &app,
            token,
            path,
            Some(json!({"account_id":account,"decision":"allow"})),
        )
        .await;
        assert_eq!(code, StatusCode::FORBIDDEN);
    }
    assert_eq!(
        call(&app, &other, path, Some(json!({"decision":"deny"})))
            .await
            .0,
        StatusCode::NOT_FOUND
    );
    let rpc = json!({"jsonrpc":"2.0","id":1,"method":"tools/call","params":{
        "name":"cuemesh_approve","arguments":{"action":"decide","account_id":"red","approval_id":"pending","decision":"allow"}
    }});
    let (_, body) = call(&app, "owner-test", "/mcp", Some(rpc)).await;
    assert_eq!(body["result"]["isError"], true, "{body}");
    assert_eq!(
        red.store
            .get_approval("pending")
            .await
            .unwrap()
            .unwrap()
            .status,
        "pending"
    );
    let (code, result) = call(
        &app,
        &alice,
        path,
        Some(json!({"decision":"allow","decided_by":"forged"})),
    )
    .await;
    assert_eq!(code, StatusCode::OK, "{result}");
    assert_eq!(result["decided_by"], "member:alice");
    assert_eq!(result["status"], "approved");
    assert_eq!(
        call(&app, &alice, "/api/v1/accounts", None).await.0,
        StatusCode::FORBIDDEN
    );

    let mut reply = red
        .pending_run_approvals
        .register_test_approval_for_call("interactive", "permission", Some(id), None)
        .await;
    let run_path = "/api/v1/runs/interactive/approvals/permission";
    for token in [&other, "owner-test", &agent] {
        let (status, _) = call(
            &app,
            token,
            run_path,
            Some(json!({"option_id":"allow_once","account_id":"red"})),
        )
        .await;
        assert_eq!(status, StatusCode::FORBIDDEN);
        assert!(matches!(
            reply.try_recv(),
            Err(tokio::sync::oneshot::error::TryRecvError::Empty)
        ));
    }
    let ts = now();
    let task: TaskRecord = serde_json::from_value(json!({
        "id":"interactive","agent_id":"maya","session_id":id,"kind":"prompt","source":"api",
        "status":"running","attempts":1,"max_attempts":1,"lease_until":timestamp_after_seconds(300),
        "lease_owner":state.instance_id,"prompt":"test","created_at":ts,"updated_at":ts,"run_after":ts
    })).unwrap();
    red.store.upsert_task(&task).await.unwrap();
    let (status, result) = call(
        &app,
        &alice,
        run_path,
        Some(json!({"option_id":"allow_once"})),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{result}");
    assert_eq!(result["decided_by"], "member:alice");
    assert_eq!(reply.await.unwrap().option_id, "allow_once");
}
