//! Check the real issuer, auth middleware and database together.
use super::*;
use crate::{quotas::Policy as LimitsPolicy, ApprovalRecord};
use cuemesh_persist::{quota::Limits, PostgresStore, Store};

#[tokio::test]
async fn external_role_labels_are_not_human_approval_credentials() {
    verify_mappings(Fixture::new().await).await;
}

#[tokio::test]
#[ignore = "requires a fresh disposable non-bypass PostgreSQL database"]
async fn postgres_maps_external_users_to_their_account() {
    let dsn = std::env::var("CUEMESH_TEST_POSTGRES_DSN").unwrap();
    let store = Arc::new(PostgresStore::open_with_pool_size(&dsn, 1).await.unwrap());
    store.migrate().await.unwrap();
    let directory = cuemesh_core::Directory::new(cuemesh_manifest::ManifestSet {
        team: Default::default(),
        files: vec![],
    });
    let state =
        AppState::new(directory, store, "local", "127.0.0.1:0", Some(OWNER.into())).unwrap();
    let fixture = Fixture::with_state(state).await;
    for account in ["alice", "bob"] {
        assert_eq!(
            fixture
                .state
                .for_account_id(account)
                .await
                .unwrap()
                .store
                .database_backend(),
            "postgresql"
        );
        assert!(!fixture
            ._dir
            .path()
            .join("accounts")
            .join(account)
            .join("cuemesh.db")
            .exists());
    }
    verify_mappings(fixture).await;
}

async fn verify_mappings(f: Fixture) {
    f.seed().await;
    let mut config = policy(&f.issuer);
    let first = &mut config["mappings"][0];
    first["roles"] = json!(["approver"]);
    first["user_id"] = json!("one");
    let mut second = first.clone();
    second["external_subject"] = json!("id-8");
    second["user_id"] = json!("two");
    let mut other = second.clone();
    other["external_subject"] = json!("id-9");
    other["account_id"] = json!("bob");
    config["mappings"]
        .as_array_mut()
        .unwrap()
        .extend([second, other]);
    f.configure(&config);
    let jwt = f.jwt();
    let issue = |sub: &str| {
        let mut data = claims(&f.issuer);
        data["sub"] = json!(sub);
        f.key.issue(&data)
    };
    let two = issue("id-8");
    let bob = issue("id-9");

    // The account is alice, the tenant label is studio, and the user has
    // an explicit stable identity. Neither the external claims nor arbitrary
    // headers may select another storage schema or a new rate bucket.
    let mut limited = f.state.clone();
    limited.quotas = Some(LimitsPolicy::testing(Limits { tenant: 2, user: 1 }));
    let app = router(limited);
    let me = read(&app, ME, &jwt, StatusCode::OK).await;
    assert_eq!(me["account_id"], "alice");
    assert_eq!(me["tenant_id"], "studio");
    assert_eq!(me["subject_id"], "account:alice:user:one");
    let held = call(
        &app,
        bearer(Request::get(ME), &jwt).header("x-cuemesh-user-id", "other"),
        None,
        StatusCode::TOO_MANY_REQUESTS,
    )
    .await;
    assert_eq!(held["code"], "user_rate_limited");
    assert_eq!(
        read(&app, ME, &two, StatusCode::OK).await["subject_id"],
        "account:alice:user:two"
    );
    assert_eq!(
        read(&app, ME, &f.alice, StatusCode::TOO_MANY_REQUESTS).await["code"],
        "tenant_rate_limited"
    );
    assert_eq!(
        read(&app, ME, &bob, StatusCode::OK).await["account_id"],
        "bob"
    );

    for (token, own, foreign) in [
        (&jwt, "aliceprivate", "bobprivate"),
        (&bob, "bobprivate", "aliceprivate"),
    ] {
        let page = call(
            &f.app,
            bearer(Request::post("/api/v1/personal/maya/memory/query"), token)
                .header("x-cuemesh-tenant-id", "default"),
            Some(json!({"sql":"SELECT content FROM messages"})),
            StatusCode::OK,
        )
        .await;
        assert!(page.to_string().contains(own));
        assert!(!page.to_string().contains(foreign));
        assert!(!page.to_string().contains("defaultprivate"));
        for path in [
            "/api/v1/accounts",
            "/api/v1/backups",
            "/api/v1/sync/memory/status",
            "/api/v1/inbox",
        ] {
            read(&f.app, path, token, StatusCode::FORBIDDEN).await;
        }
    }
    let alice = f.state.for_account_id("alice").await.unwrap();
    alice
        .store
        .upsert_approval(&ApprovalRecord {
            id: "pending".into(),
            session_id: Some("personal_maya".into()),
            run_id: None,
            status: "pending".into(),
            summary: "requires human".into(),
            created_at: crate::now(),
            decided_at: None,
            decided_by: None,
        })
        .await
        .unwrap();
    for token in [&jwt, &two, &bob, &f.alice] {
        call(
            &f.app,
            bearer(Request::post("/api/v1/approvals/pending"), token),
            Some(json!({"decision":"allow","account_id":"alice"})),
            StatusCode::FORBIDDEN,
        )
        .await;
    }
    assert_eq!(
        alice
            .store
            .get_approval("pending")
            .await
            .unwrap()
            .unwrap()
            .status,
        "pending"
    );
    config["mappings"][0]["enabled"] = json!(false);
    f.configure(&config);
    read(&f.app, ME, &jwt, StatusCode::UNAUTHORIZED).await;
    read(&f.app, ME, &two, StatusCode::OK).await;
    f.state.accounts.rotate_token("alice").unwrap();
    read(&f.app, ME, &two, StatusCode::UNAUTHORIZED).await;
    read(&f.app, ME, &f.alice, StatusCode::UNAUTHORIZED).await;
    read(&f.app, ME, &bob, StatusCode::OK).await;
}
