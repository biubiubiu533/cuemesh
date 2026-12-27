use super::*;

const MEMORY: &str = "/api/v1/sync/memory/agents/maya";
const RECALL: &str = "/api/v1/sync/memory/agents/maya/recall";
const PROMOTE: &str = "/api/v1/sync/memory/agents/maya/promote";
const RETIRE: &str = "/api/v1/sync/memory/agents/maya/retire";
const ENABLE: &str = "/api/v1/sync/memory/enabled";
const ACCOUNT_STATUS: &str = "/api/v1/sync/memory/status";
const HANDSHAKE: &str = "/api/v1/sync/hub/memory/hello";
const UPLOAD: &str = "/api/v1/sync/hub/memory/push";
const DOWNLOAD: &str = "/api/v1/sync/hub/memory/changes";
const SEARCH: &str = "/api/v1/sync/hub/memory/recall";
const BOB_TOKEN: &str = "cm_node_0123456789abcdef0123456789abcdef";
const OTHER_TOKEN: &str = "cm_node_9876543210abcdef9876543210abcdef";

fn binding(account: &str, tenant: &str) -> Value {
    json!({"account_id": account, "tenant_id": tenant, "user_id": format!("user-{account}")})
}

fn config(addr: SocketAddr, account: &str, remote: &str, team: &str) -> Value {
    json!({
        "local_account":account, "hub_url":format!("http://{addr}"),
        "binding":binding(remote,"studio"), "team":team,
        "token_env":format!("CUEMESH_SYNC_TOKEN_{}", account.to_ascii_uppercase())
    })
}

fn runtime(addr: SocketAddr) -> SyncRuntime {
    let mut runtime = SyncRuntime::from_values(None, None, None, os("100"), os("200")).unwrap();
    runtime.memories = memory::parse_peers(
        &runtime.role,
        json!([
            config(addr, "work", "alice", "write"),
            config(addr, "home", "bob", "read")
        ])
        .to_string()
        .as_bytes(),
        |key| match key {
            "CUEMESH_SYNC_TOKEN_WORK" => Some(NODE_TOKEN.to_owned()),
            "CUEMESH_SYNC_TOKEN_HOME" => Some(BOB_TOKEN.to_owned()),
            _ => None,
        },
    )
    .unwrap();
    runtime
}

fn register(instance: &Instance, account: &str) -> String {
    instance
        .state
        .accounts
        .create_account(account, None, Default::default(), false)
        .unwrap()
        .1
}

fn grant_row(node_id: &str, token: &str, account: &str, tenant: &str, team: &str) -> Value {
    json!({
        "node_id":node_id, "token_sha256":hex::encode(Sha256::digest(token.as_bytes())),
        "memory":{"binding":binding(account, tenant), "team":team}
    })
}

fn note(key: &str, content: &str, scope: &str) -> Value {
    json!({"scope":scope, "memory":{"source":"test", "event_key":key, "content":content}})
}

async fn recall_at(instance: &Instance, token: &str, scope: &str) -> Value {
    ok(
        &instance.app,
        "POST",
        RECALL,
        token,
        Some(&json!({"scope":scope})),
    )
    .await
}

fn contents(page: &Value) -> Vec<&str> {
    let mut items: Vec<_> = page["items"]
        .as_array()
        .unwrap()
        .iter()
        .map(|i| i["content"].as_str().unwrap())
        .collect();
    items.sort();
    items
}

struct Lab {
    hub: Instance,
    node: Instance,
    addr: SocketAddr,
    work: String,
    home: String,
    alice: String,
    bob: String,
    foreign: String,
    grants: Value,
}

impl Lab {
    async fn new() -> Self {
        Self::with_hub(Arc::new(SqliteStore::open_memory().unwrap())).await
    }

    async fn with_hub(store: Arc<dyn Store>) -> Self {
        let addr = free_addr().await;
        let node = instance(Some(NODE_OWNER), runtime(addr)).await;
        node.state
            .accounts
            .set_base_dir(node._dir.path().join("desktop"));
        let work = register(&node, "work");
        let home = register(&node, "home");
        configure(&node.state).await.unwrap();
        let work_status = ok(&node.app, "GET", ACCOUNT_STATUS, &work, None).await;
        let home_status = ok(&node.app, "GET", ACCOUNT_STATUS, &home, None).await;
        assert_ne!(work_status["node_id"], home_status["node_id"]);
        assert_ne!(work_status["node_id"], status(&node).await["node_id"]);
        assert_eq!(
            work_status["mapping"]["binding"]["remote"],
            binding("alice", "studio")
        );
        assert!(!work_status.to_string().contains(NODE_TOKEN));
        let grants = json!([
            grant_row(
                work_status["node_id"].as_str().unwrap(),
                NODE_TOKEN,
                "alice",
                "studio",
                "write"
            ),
            grant_row(
                home_status["node_id"].as_str().unwrap(),
                BOB_TOKEN,
                "bob",
                "studio",
                "read"
            ),
            grant_row(
                &Uuid::new_v4().to_string(),
                OTHER_TOKEN,
                "eve",
                "another",
                "write"
            )
        ]);
        let file = node._dir.path().join("nodes.json");
        std::fs::write(&file, grants.to_string()).unwrap();
        let hub = instance_with_store(Some(HUB_OWNER), hub_runtime(&file), store).await;
        hub.state.accounts.set_base_dir(hub._dir.path().join("hub"));
        let alice = register(&hub, "alice");
        let bob = register(&hub, "bob");
        let foreign = register(&hub, "eve");
        configure(&hub.state).await.unwrap();
        Self {
            hub,
            node,
            addr,
            work,
            home,
            alice,
            bob,
            foreign,
            grants,
        }
    }

    fn replace_grants(&self, rows: &Value) {
        std::fs::write(self.node._dir.path().join("nodes.json"), rows.to_string()).unwrap();
    }

    async fn cycle(&self, account: &str) -> Result<bool, node::Fault> {
        let state = self.node.state.for_account_id(account).await.unwrap();
        let target = HubTarget::parse(&format!("http://{}", self.addr)).unwrap();
        let http = node::client(&target).unwrap();
        memory::cycle(&state, &state.sync.memories[account], &http).await
    }

    async fn pending(&self, token: &str) -> i64 {
        ok(&self.node.app, "GET", ACCOUNT_STATUS, token, None).await["status"]["pending"]
            .as_i64()
            .unwrap()
    }
}

#[test]
fn account_configuration_is_explicit_bounded_and_does_not_expose_tokens() {
    let addr = "127.0.0.1:7474".parse().unwrap();
    let row = config(addr, "work", "alice", "write");
    let parse = |value: Value| {
        memory::parse_peers(&config::Role::Off, value.to_string().as_bytes(), |_| {
            Some(NODE_TOKEN.to_owned())
        })
    };
    assert_eq!(parse(json!([row])).unwrap().len(), 1);
    assert!(parse(json!([row, row])).is_err());
    assert!(parse(json!([row, config(addr, "home", "bob", "none")])).is_err());
    for (field, value) in [
        ("local_account", json!("")),
        ("token_env", json!("SOME_UNRELATED_SECRET")),
        ("token", json!(NODE_TOKEN)),
        ("hub_url", json!("http://public.example")),
        (
            "binding",
            json!({"account_id":"default","tenant_id":"a","user_id":"b"}),
        ),
        ("team", json!("owner")),
    ] {
        let mut bad = row.clone();
        bad[field] = value;
        let error = parse(json!([bad])).err().unwrap();
        assert!(!error.contains(NODE_TOKEN));
    }
    let mut disabled = row;
    disabled["enabled"] = json!(false);
    assert!(memory::parse_peers(
        &config::Role::Off,
        json!([disabled]).to_string().as_bytes(),
        |_| panic!("a disabled mapping must not require a credential")
    )
    .unwrap()
    .is_empty());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn offline_promotion_hybrid_recall_and_retirement_are_scoped_end_to_end() {
    scoped_cycle(Lab::new().await).await;
}

async fn postgres_lab() -> Lab {
    let dsn = std::env::var("CUEMESH_TEST_POSTGRES_DSN").unwrap();
    let hub = cuemesh_persist::PostgresStore::open_with_pool_size(&dsn, 1)
        .await
        .unwrap();
    let lab = Lab::with_hub(Arc::new(hub)).await;
    assert_eq!(
        lab.hub
            .state
            .for_account_id("alice")
            .await
            .unwrap()
            .store
            .database_backend(),
        "postgresql"
    );
    assert_eq!(
        lab.node
            .state
            .for_account_id("work")
            .await
            .unwrap()
            .store
            .database_backend(),
        "sqlite"
    );
    lab
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires a fresh disposable non-bypass PostgreSQL hub"]
async fn postgres_hub_and_sqlite_accounts_converge() {
    scoped_cycle(postgres_lab().await).await;
}

async fn scoped_cycle(lab: Lab) {
    let node = &lab.node.app;
    let hub = &lab.hub.app;
    let private =
        json!({"memory":{"source":"test","event_key":"private","content":"never uploaded"}});
    ok(node, "POST", MEMORY, &lab.work, Some(&private)).await;
    let draft = ok(
        node,
        "POST",
        MEMORY,
        &lab.work,
        Some(&note("draft", "desktop", "local_only")),
    )
    .await;
    assert_eq!(lab.pending(&lab.work).await, 0);
    let local_id = draft["memory"]["id"].as_i64().unwrap();
    let promote = json!({"local_id":local_id});
    for _ in 0..2 {
        ok(node, "POST", PROMOTE, &lab.work, Some(&promote)).await;
    }
    assert_eq!(lab.pending(&lab.work).await, 1);
    assert_eq!(lab.pending(&lab.home).await, 0);
    let offline = recall_at(&lab.node, &lab.work, "personal_cloud").await;
    assert_eq!(contents(&offline), ["desktop", "never uploaded"]);
    assert_eq!(offline["remote_status"], "remote_unavailable");
    assert_eq!(offline["complete"], false);
    let private_recall = recall_at(&lab.node, &lab.work, "local_only").await;
    assert_eq!(contents(&private_recall), ["never uploaded"]);
    assert_eq!(private_recall["remote_status"], "not_requested");

    ok(
        hub,
        "POST",
        MEMORY,
        &lab.alice,
        Some(&note("hub", "central", "personal_cloud")),
    )
    .await;
    ok(
        hub,
        "POST",
        MEMORY,
        &lab.bob,
        Some(&note("hub", "bob only", "personal_cloud")),
    )
    .await;
    ok(
        hub,
        "POST",
        MEMORY,
        &lab.foreign,
        Some(&note("hub", "foreign", "personal_cloud")),
    )
    .await;
    let server = serve_hub(lab.addr, &lab.hub).await;
    let merged = recall_at(&lab.node, &lab.work, "personal_cloud").await;
    assert_eq!(merged["complete"], true, "{merged}");
    assert_eq!(merged["remote_status"], "available");
    assert_eq!(contents(&merged), ["central", "desktop", "never uploaded"]);
    assert!(merged["items"]
        .as_array()
        .unwrap()
        .iter()
        .any(|hit| hit["origin"] == "remote" && hit["content"] == "central"));
    assert!(merged["items"]
        .as_array()
        .unwrap()
        .iter()
        .any(|hit| hit["origin"] == "local" && hit["content"] == "desktop"));
    lab.cycle("work").await.unwrap();
    lab.cycle("home").await.unwrap();
    assert_eq!(lab.pending(&lab.work).await, 0);
    assert_eq!(
        contents(&recall_at(&lab.hub, &lab.alice, "personal_cloud").await),
        ["central", "desktop"]
    );
    assert_eq!(
        contents(&recall_at(&lab.node, &lab.home, "personal_cloud").await),
        ["bob only"]
    );
    assert_eq!(
        contents(&recall_at(&lab.node, &lab.work, "personal_cloud").await),
        ["central", "desktop", "never uploaded"]
    );
    assert!(lab
        .node
        .state
        .store
        .hot_memories("maya", 32)
        .await
        .unwrap()
        .items
        .is_empty());
    assert!(lab
        .hub
        .state
        .store
        .hot_memories("maya", 32)
        .await
        .unwrap()
        .items
        .is_empty());

    // Neither side's stale recall can resurrect a retirement before polling.
    ok(
        node,
        "DELETE",
        &format!("{MEMORY}/local/{local_id}"),
        &lab.work,
        None,
    )
    .await;
    assert_eq!(
        contents(&recall_at(&lab.node, &lab.work, "personal_cloud").await),
        ["central", "never uploaded"]
    );
    ok(
        hub,
        "POST",
        RETIRE,
        &lab.alice,
        Some(&json!({"scope":"personal_cloud","source":"test","event_key":"hub"})),
    )
    .await;
    assert_eq!(
        contents(&recall_at(&lab.node, &lab.work, "personal_cloud").await),
        ["never uploaded"]
    );
    lab.cycle("work").await.unwrap();
    assert!(contents(&recall_at(&lab.hub, &lab.alice, "personal_cloud").await).is_empty());
    let account = lab.node.state.for_account_id("work").await.unwrap();
    assert_eq!(
        account
            .store
            .hot_memories("maya", 32)
            .await
            .unwrap()
            .items
            .len(),
        1
    );
    server.abort();
    let _ = server.await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn node_grants_disallow_foreign_bindings_legacy_routes_and_unauthorized_team_changes() {
    grant_isolation(Lab::new().await).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires a fresh disposable non-bypass PostgreSQL hub"]
async fn postgres_hub_separates_personal_team_and_foreign_grants() {
    grant_isolation(postgres_lab().await).await;
}

async fn grant_isolation(lab: Lab) {
    let hub = &lab.hub.app;
    let node = &lab.node.app;
    let auth = bearer(NODE_TOKEN);
    let bob_auth = bearer(BOB_TOKEN);
    let target = ok(hub, "GET", HANDSHAKE, NODE_TOKEN, None).await;
    let bob_target = ok(hub, "GET", HANDSHAKE, BOB_TOKEN, None).await;
    let other_target = ok(hub, "GET", HANDSHAKE, OTHER_TOKEN, None).await;
    for path in [HELLO, CHANGES, ACCOUNT_STATUS, STATUS] {
        assert_eq!(
            call(hub, "GET", path, &[("authorization", &auth)], None)
                .await
                .0,
            StatusCode::UNAUTHORIZED
        );
    }
    for token in [HUB_OWNER, &lab.alice] {
        assert_eq!(
            call(
                hub,
                "GET",
                HANDSHAKE,
                &[("authorization", &bearer(token))],
                None
            )
            .await
            .0,
            StatusCode::UNAUTHORIZED
        );
    }

    ok(
        node,
        "POST",
        MEMORY,
        &lab.work,
        Some(&note("one", "alice value", "personal_cloud")),
    )
    .await;
    ok(
        node,
        "POST",
        MEMORY,
        &lab.work,
        Some(&note("one", "team note", "team_shared")),
    )
    .await;
    let work = lab.node.state.for_account_id("work").await.unwrap();
    let rows = work.store.outbox_batch(0, 32).await.unwrap();
    assert_eq!(rows.len(), 2);
    let pull = json!({"scope":"personal_cloud","after":0,"limit":10});
    let query = json!({"scope":"personal_cloud","search":{"agent_id":"maya","query":"","limit":5},"known":[]});
    for foreign in [&bob_target, &other_target] {
        for (endpoint, request) in [
            (DOWNLOAD, pull.clone()),
            (SEARCH, query.clone()),
            (UPLOAD, json!(rows)),
        ] {
            let body = json!({"target":foreign,"request":request});
            assert_eq!(
                call(
                    hub,
                    "POST",
                    endpoint,
                    &[("authorization", &auth)],
                    Some(&body)
                )
                .await
                .0,
                StatusCode::FORBIDDEN
            );
        }
    }
    for row in &rows {
        let forged = json!({"target":bob_target,"request":[row]});
        assert_eq!(
            call(
                hub,
                "POST",
                UPLOAD,
                &[("authorization", &bob_auth)],
                Some(&forged)
            )
            .await
            .0,
            StatusCode::FORBIDDEN
        );
    }
    let body = json!({"target":target,"request":rows});
    let original = ok(hub, "POST", UPLOAD, NODE_TOKEN, Some(&body)).await;
    assert_eq!(
        ok(hub, "POST", UPLOAD, NODE_TOKEN, Some(&body)).await,
        original
    );
    let page = ok(
        hub,
        "POST",
        DOWNLOAD,
        BOB_TOKEN,
        Some(&json!({"target":bob_target,"request":pull})),
    )
    .await;
    assert!(page["changes"].as_array().unwrap().is_empty());
    assert_eq!(
        contents(&recall_at(&lab.hub, &lab.bob, "team_shared").await),
        ["team note"]
    );
    assert!(contents(&recall_at(&lab.hub, &lab.foreign, "team_shared").await).is_empty());
    assert_eq!(
        call(
            node,
            "POST",
            MEMORY,
            &[("authorization", &bearer(&lab.home))],
            Some(&note("denied", "forbidden", "team_shared"))
        )
        .await
        .0,
        StatusCode::FORBIDDEN
    );
    let server = serve_hub(lab.addr, &lab.hub).await;
    lab.cycle("home").await.unwrap();
    assert_eq!(
        contents(&recall_at(&lab.node, &lab.home, "team_shared").await),
        ["team note"]
    );
    assert!(lab
        .node
        .state
        .for_account_id("home")
        .await
        .unwrap()
        .store
        .hot_memories("maya", 32)
        .await
        .unwrap()
        .items
        .is_empty());
    // Removing the grant immediately blocks hello and recall. Existing queued
    // uploads stay in the account database, with no switch to a default store.
    lab.replace_grants(&json!([]));
    assert_eq!(
        lab.cycle("work").await,
        Err(node::Fault::Retry("unauthorized"))
    );
    assert_eq!(lab.pending(&lab.work).await, 2);
    let partial = recall_at(&lab.node, &lab.work, "personal_cloud").await;
    assert_eq!(partial["remote_status"], "remote_unavailable");
    assert_eq!(contents(&partial), ["alice value"]);
    let mut malformed = lab.grants.clone();
    malformed[0]["memory"] = Value::Null;
    lab.replace_grants(&malformed);
    assert_eq!(
        call(hub, "GET", HELLO, &[("authorization", &auth)], None)
            .await
            .0,
        StatusCode::UNAUTHORIZED
    );
    lab.replace_grants(&lab.grants);
    lab.cycle("work").await.unwrap();
    assert_eq!(lab.pending(&lab.work).await, 0);
    lab.hub
        .state
        .accounts
        .revoke_account("alice", false)
        .await
        .unwrap();
    assert_eq!(
        call(hub, "GET", HANDSHAKE, &[("authorization", &auth)], None)
            .await
            .0,
        StatusCode::UNAUTHORIZED
    );
    server.abort();
    let _ = server.await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn grant_changes_between_handshake_and_upload_fail_closed_for_the_affected_space() {
    let lab = Lab::new().await;
    let hub = &lab.hub.app;
    let node = &lab.node.app;
    let original = ok(hub, "GET", HANDSHAKE, NODE_TOKEN, None).await;
    ok(
        node,
        "POST",
        MEMORY,
        &lab.work,
        Some(&note("team", "pending team", "team_shared")),
    )
    .await;
    ok(
        node,
        "POST",
        MEMORY,
        &lab.work,
        Some(&note("cloud", "pending personal", "personal_cloud")),
    )
    .await;
    let work = lab.node.state.for_account_id("work").await.unwrap();
    let pending = work.store.outbox_batch(0, 100).await.unwrap();
    let mut reassigned = lab.grants.clone();
    reassigned[0]["memory"]["binding"]["user_id"] = json!("new-user");
    lab.replace_grants(&reassigned);
    let stale = json!({"target":original,"request":pending});
    assert_eq!(
        call(
            hub,
            "POST",
            UPLOAD,
            &[("authorization", &bearer(NODE_TOKEN))],
            Some(&stale)
        )
        .await
        .0,
        StatusCode::FORBIDDEN
    );
    let server = serve_hub(lab.addr, &lab.hub).await;
    assert_eq!(
        lab.cycle("work").await,
        Err(node::Fault::Stop("memory_binding_mismatch"))
    );
    assert_eq!(lab.pending(&lab.work).await, 2);
    assert!(contents(&recall_at(&lab.hub, &lab.alice, "personal_cloud").await).is_empty());

    let mut downgraded = lab.grants.clone();
    downgraded[0]["memory"]["team"] = json!("read");
    lab.replace_grants(&downgraded);
    assert!(lab.cycle("work").await.unwrap());
    lab.cycle("work").await.unwrap();
    assert_eq!(lab.pending(&lab.work).await, 0);
    assert!(contents(&recall_at(&lab.hub, &lab.alice, "team_shared").await).is_empty());
    assert_eq!(
        contents(&recall_at(&lab.hub, &lab.alice, "personal_cloud").await),
        ["pending personal"]
    );
    let conflicts = "/api/v1/sync/memory/conflicts";
    let denied = ok(node, "GET", conflicts, &lab.work, None).await;
    assert_eq!(denied[0]["code"], "team_write_denied");
    assert_eq!(ok(node, "GET", conflicts, &lab.home, None).await, json!([]));
    let path = format!("{conflicts}/{}", denied[0]["id"]);
    ok(node, "POST", &path, &lab.work, None).await;
    assert_eq!(ok(node, "GET", conflicts, &lab.work, None).await, json!([]));
    server.abort();
    let _ = server.await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_paused_or_revoked_account_does_not_stop_another_background_worker() {
    let lab = Lab::new().await;
    let node = &lab.node.app;
    ok(
        node,
        "PUT",
        ENABLE,
        &lab.work,
        Some(&json!({"enabled":false})),
    )
    .await;
    ok(
        node,
        "POST",
        MEMORY,
        &lab.work,
        Some(&note("shared", "paused", "personal_cloud")),
    )
    .await;
    ok(
        node,
        "POST",
        MEMORY,
        &lab.home,
        Some(&note("shared", "active", "personal_cloud")),
    )
    .await;
    let work = lab.node.state.for_account_id("work").await.unwrap();
    assert_eq!(lab.cycle("work").await, Err(node::Fault::Retry("paused")));
    let server = serve_hub(lab.addr, &lab.hub).await;
    let workers = spawn(&lab.node.state).unwrap();
    let deadline = Deadline::new();
    while lab.pending(&lab.home).await != 0 {
        deadline.tick("independent home sync").await;
    }
    assert_eq!(lab.pending(&lab.work).await, 1);
    assert_eq!(
        contents(&recall_at(&lab.hub, &lab.bob, "personal_cloud").await),
        ["active"]
    );
    assert!(contents(&recall_at(&lab.hub, &lab.alice, "personal_cloud").await).is_empty());
    let paused = recall_at(&lab.node, &lab.work, "personal_cloud").await;
    assert_eq!(paused["remote_status"], "disabled");
    assert_eq!(paused["complete"], false);
    assert_eq!(contents(&paused), ["paused"]);
    ok(
        node,
        "PUT",
        ENABLE,
        &lab.work,
        Some(&json!({"enabled":true})),
    )
    .await;
    while lab.pending(&lab.work).await != 0 {
        deadline.tick("resumed work sync").await;
    }
    assert_eq!(
        contents(&recall_at(&lab.hub, &lab.alice, "personal_cloud").await),
        ["paused"]
    );
    lab.node
        .state
        .accounts
        .revoke_account("work", false)
        .await
        .unwrap();
    let target = HubTarget::parse(&format!("http://{}", lab.addr)).unwrap();
    let http = node::client(&target).unwrap();
    assert_eq!(
        memory::cycle(&work, &work.sync.memories["work"], &http).await,
        Err(node::Fault::Stop("account_revoked"))
    );
    assert_eq!(
        work.store
            .hot_memories("maya", 10)
            .await
            .unwrap()
            .items
            .len(),
        1
    );
    assert_eq!(
        call(
            node,
            "GET",
            ACCOUNT_STATUS,
            &[("authorization", &bearer(&lab.work))],
            None
        )
        .await
        .0,
        StatusCode::UNAUTHORIZED
    );
    workers.abort();
    let _ = workers.await;
    server.abort();
    let _ = server.await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn hybrid_recall_drops_foreign_and_changed_results_and_never_sends_private_keys() {
    let lab = Lab::new().await;
    let private = note("sensitive-key", "private", "local_only");
    ok(&lab.node.app, "POST", MEMORY, &lab.work, Some(&private)).await;
    let target = ok(&lab.hub.app, "GET", HANDSHAKE, NODE_TOKEN, None).await;
    let valid = ok(
        &lab.hub.app,
        "POST",
        MEMORY,
        &lab.alice,
        Some(&note("valid", "verified", "personal_cloud")),
    )
    .await;
    let changed = ok(
        &lab.hub.app,
        "POST",
        MEMORY,
        &lab.alice,
        Some(&note("other", "original", "personal_cloud")),
    )
    .await;
    let foreign = ok(
        &lab.hub.app,
        "POST",
        MEMORY,
        &lab.bob,
        Some(&note("foreign", "bob", "personal_cloud")),
    )
    .await;
    let mut altered = changed["envelope"].clone();
    altered["record"]["content"] = json!("changed");
    let reply = json!({"items":[foreign["envelope"],altered,valid["envelope"]],"known":[]});
    let edge = Router::new()
        .route(HANDSHAKE, get(move || async move { Json(target) }))
        .route(
            SEARCH,
            post(move |Json(request): Json<Value>| async move {
                assert_eq!(request["request"]["known"], json!([]));
                assert!(!request.to_string().contains("sensitive-key"));
                assert!(!request.to_string().contains("private"));
                Json(reply)
            }),
        );
    let listener = tokio::net::TcpListener::bind(lab.addr).await.unwrap();
    let server = tokio::spawn(async move { axum::serve(listener, edge).await.unwrap() });
    let result = recall_at(&lab.node, &lab.work, "personal_cloud").await;
    assert_eq!(contents(&result), ["private", "verified"]);
    assert_eq!(result["remote_status"], "invalid_results");
    assert_eq!(result["complete"], false);
    assert_eq!(lab.pending(&lab.work).await, 0);
    server.abort();
    let _ = server.await;
}
