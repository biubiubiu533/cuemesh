use cuemesh_core::{platform::Principal, TaskRecord};
use cuemesh_persist::{
    artifact_catalog::{Catalog, Space},
    quota::{Exhausted, Limits, Resource, Subject},
    NewMemory, PostgresStore, SqliteStore, Store, TenantStorage,
};
use serde_json::json;

fn principal(tenant: &str, user: &str) -> Principal {
    Principal {
        tenant_id: tenant.into(),
        subject_id: user.into(),
        roles: vec!["account-user".into()],
        ..Principal::local_owner()
    }
}

fn task(id: &str, at: &str) -> TaskRecord {
    serde_json::from_value(json!({
        "id":id, "agent_id":"maya","kind":"prompt","source":"api",
        "prompt":"work","status":"queued","attempts":0,"max_attempts":1,
        "run_after":at,"created_at":at,"updated_at":at,
        "context":{"attrs":{"quota_subject":id,"tenant_id":"forged"}}
    }))
    .unwrap()
}

async fn fair_dispatch(store: &dyn Store) {
    let a = Subject::authenticated(&principal("studio-a", "alice")).unwrap();
    let b = Subject::authenticated(&principal("studio-a", "bob")).unwrap();
    let at = "2026-01-01T00:00:00Z";
    let until = "2099-01-01T00:00:00Z";
    for (id, actor) in [("a1", &a), ("a2", &a), ("a3", &a), ("b1", &b), ("b2", &b)] {
        actor
            .clone()
            .scope(store.enqueue_task(&task(id, at), None))
            .await
            .unwrap();
    }
    // An edit to an existing task must not transfer its charge to the editor.
    b.clone()
        .scope(store.upsert_task(&task("a2", at)))
        .await
        .unwrap();
    let claim = || {
        store.claim_scheduled(
            at,
            until,
            "worker",
            &[],
            Some(Limits { tenant: 3, user: 2 }),
        )
    };
    let (first, actor) = claim().await.unwrap().unwrap();
    assert_eq!((first.id.as_str(), actor.as_str()), ("a1", "alice"));
    let (second, actor) = claim().await.unwrap().unwrap();
    assert_eq!((second.id.as_str(), actor.as_str()), ("b1", "bob"));
    let (third, actor) = claim().await.unwrap().unwrap();
    assert_eq!((third.id.as_str(), actor.as_str()), ("a2", "alice"));
    assert!(
        claim().await.unwrap().is_none(),
        "total account limit must hold"
    );
    assert_eq!(
        store
            .get_task("a3")
            .await
            .unwrap()
            .unwrap()
            .waiting_reason
            .as_deref(),
        Some("waiting_for_tenant_capacity")
    );
    let mut done = second;
    done.status = "completed".into();
    done.completed_at = Some(at.into());
    assert!(store.finish_claimed_task(&done, None, None).await.unwrap());
    let (next, actor) = claim().await.unwrap().unwrap();
    assert_eq!((next.id.as_str(), actor.as_str()), ("b2", "bob"));
    let skipped = store.get_task("a3").await.unwrap().unwrap();
    assert_eq!(
        skipped.waiting_reason.as_deref(),
        Some("waiting_for_user_capacity")
    );
    assert_eq!(skipped.status, "queued");
    assert_eq!(skipped.attempts, 0);
    assert_eq!(skipped.lease_generation, 0);
    assert_eq!(Subject::current().as_str(), "system");
}

async fn rate_contract(store: &dyn Store, tenant: &str) {
    let a = Subject::authenticated(&principal(tenant, "alice")).unwrap();
    let b = Subject::authenticated(&principal(tenant, "bob")).unwrap();
    for resource in [Resource::Request, Resource::Model] {
        let limits = Limits { tenant: 3, user: 2 };
        for _ in 0..2 {
            assert!(store
                .admit_quota(&a, resource, limits, 65)
                .await
                .unwrap()
                .is_none());
        }
        let rejected = store
            .admit_quota(&a, resource, limits, 65)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(rejected.exhausted, Exhausted::User);
        assert_eq!(rejected.retry_after, 55);
        assert!(store
            .admit_quota(&b, resource, limits, 66)
            .await
            .unwrap()
            .is_none());
        assert_eq!(
            store
                .admit_quota(&b, resource, limits, 67)
                .await
                .unwrap()
                .unwrap()
                .exhausted,
            Exhausted::Tenant
        );
        assert!(store
            .admit_quota(&a, resource, limits, 120)
            .await
            .unwrap()
            .is_none());
        assert!(store
            .admit_quota(&a, resource, limits, 119)
            .await
            .unwrap()
            .is_none());
        assert_eq!(
            store
                .admit_quota(&a, resource, limits, 121)
                .await
                .unwrap()
                .unwrap()
                .exhausted,
            Exhausted::User,
            "an out-of-order request cannot restore the previous window"
        );
    }
}

async fn scheduled_identity(store: &dyn Store) {
    let bot = store.save_bot(&cuemesh_persist::Bot {
        id:"nightly".into(),revision:0,
        config:serde_json::from_value(json!({
            "name":"Nightly","agent_id":"maya","workflow_id":"unit","instance_id":"fixture","enabled":true
        })).unwrap()
    }).await.unwrap();
    let input = cuemesh_persist::BotSchedule {
        id: "default".into(),
        bot_id: bot.id.clone(),
        revision: 0,
        next_run_at_unix: 60,
        config: cuemesh_persist::ScheduleConfig {
            notification: None,
            interval_seconds: Some(60),
            start_at_unix: Some(60),
            calendar: None,
            enabled: true,
        },
        last_run_id: None,
        last_error: None,
    };
    let creator = Subject::authenticated(&principal("default", "creator")).unwrap();
    let editor = Subject::authenticated(&principal("default", "editor")).unwrap();
    let current = creator
        .scope(store.save_bot_schedule(&input))
        .await
        .unwrap();
    let current = editor
        .scope(store.save_bot_schedule(&current))
        .await
        .unwrap();
    let at = "2026-01-01T00:00:00Z";
    store
        .dispatch_bot_schedule(&bot, &current, 120, Ok(&task("scheduled", at)))
        .await
        .unwrap();
    let (fired, actor) = store
        .claim_scheduled(
            at,
            "2099-01-01T00:00:00Z",
            "worker",
            &[],
            Some(Limits { tenant: 3, user: 2 }),
        )
        .await
        .unwrap()
        .unwrap();
    assert_eq!(fired.id, "scheduled");
    assert_eq!(actor.as_str(), "editor");
}

async fn promoted_input_identity(store: &dyn Store) {
    let at = "2026-01-01T00:00:00Z";
    store
        .upsert_session(&cuemesh_core::SessionRecord {
            id: "steer-session".into(),
            agent_id: "maya".into(),
            status: "open".into(),
            created_at: at.into(),
            updated_at: at.into(),
            closed_at: None,
        })
        .await
        .unwrap();
    let mut parent = task("parent", at);
    parent.session_id = Some("steer-session".into());
    store.upsert_task(&parent).await.unwrap();
    let sender = Subject::authenticated(&principal("default", "sender")).unwrap();
    let input = cuemesh_persist::SteerInput {
        id: "followup".into(),
        content: "continue".into(),
        state: "next_turn".into(),
        fingerprint: None,
    };
    assert!(sender
        .scope(store.submit_input(&parent.id, "key", input))
        .await
        .unwrap()
        .is_some());
    parent.status = "completed".into();
    parent.completed_at = Some(at.into());
    store.upsert_task(&parent).await.unwrap();
    let (fired, actor) = store
        .claim_scheduled(
            at,
            "2099-01-01T00:00:00Z",
            "worker",
            &[],
            Some(Limits { tenant: 3, user: 2 }),
        )
        .await
        .unwrap()
        .unwrap();
    assert_eq!(fired.id, "run_steer_followup");
    assert_eq!(actor.as_str(), "sender");
}

#[tokio::test]
async fn sqlite_limits_and_authenticated_task_ownership() {
    let store = SqliteStore::open_memory().unwrap();
    store.migrate().await.unwrap();
    fair_dispatch(&store).await;
    rate_contract(&store, "studio-a").await;
    let scheduled = SqliteStore::open_memory().unwrap();
    scheduled.migrate().await.unwrap();
    scheduled_identity(&scheduled).await;
    promoted_input_identity(&scheduled).await;
}

fn memory(key: &str, text: &str) -> NewMemory {
    NewMemory {
        source: "test".into(),
        event_key: key.into(),
        content: text.into(),
        priority: 1,
    }
}

fn artifact_fixture(root: &std::path::Path) {
    for (dir, title) in [
        (root.to_owned(), "public version"),
        (root.join("tool-outputs"), "private output"),
    ] {
        std::fs::create_dir_all(&dir).unwrap();
        let file = dir.join("artifacts.sqlite3");
        Catalog::local(file.clone()).unwrap();
        let db = rusqlite::Connection::open(file).unwrap();
        db.execute(
            "INSERT INTO artifacts (id,head_version,title,created_at,updated_at)
                    VALUES ('versioned',1,?1,'1','1')",
            [title],
        )
        .unwrap();
        db.execute("INSERT INTO artifact_versions(id,version,title,capabilities_json,files_json,created_at)
                    VALUES ('versioned',1,?1,'{}','{}','1')",[title]).unwrap();
        db.execute("INSERT INTO artifact_comments(id,target_kind,target_id,version,author,surface,body,status,created_at)
                    VALUES ('note','artifact','versioned',1,'user','web',?1,'open','1')",[title]).unwrap();
        db.execute(
            "INSERT INTO artifact_kv VALUES ('versioned','notes','root',?1,'1')",
            [json!({"key":title}).to_string()],
        )
        .unwrap();
    }
}

async fn fixture(path: &std::path::Path, text: &str) {
    let source = SqliteStore::open(path).unwrap();
    source.migrate().await.unwrap();
    let memory_id = source
        .add_memory("maya", memory("key", text))
        .await
        .unwrap()
        .id;
    assert_eq!(memory_id, 1);
    let retired = source
        .add_memory("maya", memory("retired", "forgotten"))
        .await
        .unwrap();
    assert!(source.remove_memory("maya", retired.id).await.unwrap());
    drop(source);
    let db = rusqlite::Connection::open(path).unwrap();
    db.execute(
        "INSERT INTO sessions (id,agent_id,status,created_at,updated_at)
                VALUES ('thread','maya','open','1',?1)",
        [text],
    )
    .unwrap();
    db.execute(
        "INSERT INTO messages (id,session_id,role,content,seq,created_at)
                VALUES ('msg','thread','user',?1,1,'2')",
        [text],
    )
    .unwrap();
    db.execute(
        "INSERT INTO runs (id,session_id,agent_id,kind,status,created_at,updated_at,tool)
                VALUES ('run','thread','maya','mcp-tool','completed','3','4',?1)",
        [text],
    )
    .unwrap();
    db.execute(
        "INSERT INTO approvals(id,session_id,run_id,status,summary,created_at)
                VALUES ('approval','thread','run','pending',?1,'5')",
        [text],
    )
    .unwrap();
    db.execute_batch(
        "INSERT INTO workspaces VALUES('studio','A');
         INSERT INTO work_items(id,workspace_id,title,description,status,revision,created_at,updated_at)
         VALUES ('item','studio','review','','open',1,'1','1');
         INSERT INTO work_artifacts VALUES('art','item','scene');
         INSERT INTO work_artifact_versions VALUES('art',1,'digest',X'0001FF','user','1');
         INSERT INTO sync_log(seq,kind,entity_key,payload,payload_digest)
         VALUES (42,'event','removed','{}','test');
         DELETE FROM sync_log;
         INSERT INTO feed_entries(seq,agent_id,source,event_key,kind,title,body,created_at,observed_ms)
         VALUES(23,'maya','test','key','post','title','body','1',1);
         DROP INDEX tasks_by_subject;
         ALTER TABLE tasks DROP COLUMN quota_subject;
         ALTER TABLE steer_inputs DROP COLUMN quota_subject;
         ALTER TABLE bot_schedules DROP COLUMN quota_subject;
         DROP TABLE request_quotas;
         DROP TABLE task_dispatch;
         PRAGMA user_version=9;"
    ).unwrap();
}

async fn assert_content(store: &PostgresStore, own: &str, other: &str) {
    assert_eq!(
        store
            .get_session("thread")
            .await
            .unwrap()
            .unwrap()
            .updated_at,
        own
    );
    assert_eq!(
        store.get_run("run").await.unwrap().unwrap().tool.as_deref(),
        Some(own)
    );
    let approval = store.get_approval("approval").await.unwrap().unwrap();
    assert_eq!(approval.summary, own);
    assert_eq!(approval.status, "pending");
    assert_eq!(store.list_messages("thread").await.unwrap()[0].content, own);
    assert_eq!(
        store.hot_memories("maya", 10).await.unwrap().items[0]
            .memory
            .content,
        own
    );
    assert_eq!(
        store
            .search_messages_fts(None, own, 10)
            .await
            .unwrap()
            .len(),
        1
    );
    assert!(store
        .search_messages_fts(Some("thread"), other, 10)
        .await
        .unwrap()
        .is_empty());
    assert!(store
        .search_context_history(None, None, other, 10)
        .await
        .unwrap()
        .is_empty());
    for sql in [
        "SELECT content FROM messages",
        "SELECT content FROM agent_memories WHERE event_key = 'key'",
        "SELECT tool FROM runs ORDER BY created_at DESC LIMIT 5",
        "SELECT summary FROM approvals",
        "SELECT updated_at FROM sessions",
    ] {
        let result = store.query_memory_readonly(sql, 10).await.unwrap();
        assert!(result.to_string().contains(own), "{result}");
        assert!(!result.to_string().contains(other));
    }
    for sql in [
        "SELECT * FROM public.sessions",
        "SELECT * FROM pg_catalog.pg_class",
        "SELECT set_config('cuemesh.tenant_schema', 'other', false) FROM messages",
        "SELECT * FROM messages UNION SELECT * FROM sessions",
        "SELECT * FROM messages WHERE content = 'a' OR 1=1",
        "WITH t AS (SELECT * FROM sessions) SELECT * FROM t",
    ] {
        assert!(store.query_memory_readonly(sql, 10).await.is_err(), "{sql}");
    }
}

#[tokio::test]
#[ignore = "requires the bootstrap role of the disposable PostgreSQL cluster"]
async fn postgres_rejects_bypass_role_for_shared_storage() {
    let dsn = std::env::var("CUEMESH_TEST_POSTGRES_DSN").unwrap();
    let root = PostgresStore::open_with_pool_size(&dsn, 1).await.unwrap();
    assert!(root.validate_role().is_err());
    assert!(root
        .for_principal(&principal("studio", "alice"))
        .await
        .is_err());
}

#[test]
#[ignore = "use feed-postgres.ps1 -TenantsOnly with a disposable non-bypass PostgreSQL login"]
fn postgres_tenant_isolation_and_import() {
    let dsn = std::env::var("CUEMESH_TEST_POSTGRES_DSN").unwrap();
    let mut raw = postgres::Client::connect(&dsn, postgres::NoTls).unwrap();
    let existing: std::collections::BTreeSet<String> = raw
        .query(
            "SELECT nspname::text FROM pg_namespace WHERE left(nspname,5)='cm_t_'",
            &[],
        )
        .unwrap()
        .into_iter()
        .map(|r| r.get(0))
        .collect();
    let bypass: bool = raw
        .query_one(
            "SELECT rolsuper OR rolbypassrls FROM pg_roles WHERE rolname=current_user",
            &[],
        )
        .unwrap()
        .get(0);
    assert!(!bypass, "tenant tests require an ordinary role");
    futures_executor::block_on(async {
        let root = PostgresStore::open_with_pool_size(&dsn, 1).await.unwrap();
        root.migrate().await.unwrap();
        let alice = principal("studio-a", "alice");
        let bob = principal("studio_a", "bob");
        assert!(root.for_principal(&principal("", "user")).await.is_err());
        assert!(root
            .for_principal(&principal("studio-a", ""))
            .await
            .is_err());
        assert!(root
            .for_principal(&principal("bad.tenant", "user"))
            .await
            .is_err());
        let a = root.for_principal(&alice).await.unwrap();
        let b = root.for_principal(&bob).await.unwrap();
        assert!(a.for_principal(&bob).await.is_err());
        let dir = tempfile::tempdir().unwrap();
        let path_a = dir.path().join("a.db");
        let path_b = dir.path().join("b.db");
        fixture(&path_a, "privateAlpha").await;
        fixture(&path_b, "privateBeta").await;
        // Exercise both the hybrid prefix (v9) and the last deployed control
        // schema (v8). Only the private backup can be upgraded by the importer.
        rusqlite::Connection::open(&path_b)
            .unwrap()
            .execute_batch(
                "DROP TABLE sync_memory_private;
             DROP TABLE sync_memory_inbox;
             DROP TABLE sync_memory_binding;
             DROP TABLE sync_memory_records;
             INSERT INTO external_event_receipts VALUES ('farm','job','digest',1);
             PRAGMA user_version=8;",
            )
            .unwrap();
        let sidecar = dir.path().join("artifacts");
        artifact_fixture(&sidecar);
        let before = std::fs::read(&path_a).unwrap();
        let report = a.import_account(&path_a, Some(&sidecar)).await.unwrap();
        assert_eq!(report.tables["agent_memories"], 2);
        assert_eq!(report.tables["work_artifact_versions"], 1);
        assert_eq!(report.tables["inbox_changes"], 1);
        assert_eq!(report.tables["tool_artifact_versions"], 1);
        assert_eq!(report.tables["artifact_comments"], 1);
        assert!(a.import_artifacts(&sidecar).await.is_err());
        assert_eq!(
            before,
            std::fs::read(&path_a).unwrap(),
            "never upgrade the source"
        );
        assert!(
            a.import_sqlite(&path_b).await.is_err(),
            "never overwrite a tenant"
        );
        // A late conversion error after copying sessions, runs and memories
        // must leave no partial data, no receipt and no disabled triggers.
        let bad = rusqlite::Connection::open(&path_b).unwrap();
        bad.execute("UPDATE agent_memories SET priority=2147483648", [])
            .unwrap();
        assert!(b.import_sqlite(&path_b).await.is_err());
        assert!(b.list_sessions().await.unwrap().is_empty());
        bad.execute("UPDATE agent_memories SET priority=1", [])
            .unwrap();
        drop(bad);
        let before = std::fs::read(&path_b).unwrap();
        let upgraded = b.import_sqlite(&path_b).await.unwrap();
        assert_eq!(upgraded.tables["external_event_receipts"], 1);
        assert_eq!(upgraded.tables["sync_memory_records"], 0);
        assert_eq!(before, std::fs::read(&path_b).unwrap());
        for (space, title) in [
            (Space::Workspace, "public version"),
            (Space::ToolOutputs, "private output"),
        ] {
            let origin = a.artifact_catalog(space).unwrap();
            let other = b.artifact_catalog(space).unwrap();
            let loaded = origin.get("versioned", None).unwrap().unwrap();
            assert_eq!(loaded.title, title);
            assert_eq!(loaded.comments, 1);
            assert_eq!(
                origin
                    .comments("artifact".into(), "versioned".into())
                    .unwrap()[0]
                    .body,
                title
            );
            assert_eq!(
                origin
                    .documents("versioned", "notes", Some("root"))
                    .unwrap()[0]
                    .data["key"],
                title
            );
            assert!(other.list(None, 10).unwrap().is_empty());
            assert!(other.get("versioned", None).unwrap().is_none());
            assert!(other
                .documents("versioned", "notes", None)
                .unwrap()
                .is_empty());
            assert_eq!(
                other.count("artifact".into(), "versioned".into()).unwrap(),
                0
            );
        }
        assert!(Subject::authenticated(&alice)
            .unwrap()
            .scope(root.list_sessions())
            .await
            .is_err());
        assert!(Subject::authenticated(&alice)
            .unwrap()
            .scope(b.list_sessions())
            .await
            .is_err());
        assert!(root.list_sessions().await.unwrap().is_empty());
        assert_content(&a, "privateAlpha", "privateBeta").await;
        assert_content(&b, "privateBeta", "privateAlpha").await;
        let mapped = Principal {
            subject_id: "account:studio-a:user:one".into(),
            tenant_id: "organization-label".into(),
            auth_method: cuemesh_core::platform::AuthMethod::OidcJwt,
            ..principal("studio-a", "one")
        };
        let alias = root.for_principal(&mapped).await.unwrap();
        Subject::authenticated(&mapped)
            .unwrap()
            .scope(assert_content(&alias, "privateAlpha", "privateBeta"))
            .await;
        let mut decision = a.get_approval("approval").await.unwrap().unwrap();
        decision.status = "approved".into();
        decision.decided_by = Some("alice".into());
        decision.decided_at = Some("7".into());
        assert!(a.decide_pending_approval(&decision).await.unwrap());
        assert!(a.remove_memory("maya", 1).await.unwrap());
        assert!(a.hot_memories("maya", 10).await.unwrap().items.is_empty());
        assert!(a
            .add_memory("maya", memory("retired", "new"))
            .await
            .is_err());
        assert_eq!(
            a.add_memory("maya", memory("next", "test"))
                .await
                .unwrap()
                .id,
            3
        );
        assert_eq!(
            a.append_feed(cuemesh_persist::NewFeedEntry {
                agent_id: Some("maya".into()),
                source: "test".into(),
                event_key: "new".into(),
                kind: "post".into(),
                style: None,
                title: "next".into(),
                body: String::new(),
            })
            .await
            .unwrap()
            .seq,
            24
        );
        assert_content(&b, "privateBeta", "privateAlpha").await;
        fair_dispatch(&a).await;
        rate_contract(&a, "studio-a").await;
        rate_contract(&b, "studio_a").await;

        let schemas: Vec<String> = raw.query(
            "SELECT nspname::text FROM pg_namespace WHERE left(nspname,5)='cm_t_' ORDER BY nspname", &[]
        ).unwrap().into_iter().map(|r| r.get::<_,String>(0)).filter(|name| !existing.contains(name)).collect();
        assert_eq!(schemas.len(), 2);
        for name in &schemas {
            let unprotected: i64 = raw
                .query_one(
                    "SELECT count(*) FROM pg_class WHERE relnamespace=$1::text::regnamespace
                 AND relkind='r' AND NOT (relrowsecurity AND relforcerowsecurity)",
                    &[name],
                )
                .unwrap()
                .get(0);
            assert_eq!(unprotected, 0);
            for table in [
                "agent_memories",
                "sessions",
                "approvals",
                "runs",
                "work_artifact_versions",
                "artifacts",
                "tool_artifact_versions",
            ] {
                let count: i64 = raw
                    .query_one(&format!("SELECT count(*) FROM {name}.{table}"), &[])
                    .unwrap()
                    .get(0);
                assert_eq!(count, 0, "unbound connection read {table}");
            }
            let denied = raw
                .execute(
                    &format!(
                        "INSERT INTO {name}.sessions(id,agent_id,status,created_at,updated_at)
                 VALUES ('unbound','maya','open','1','2')"
                    ),
                    &[],
                )
                .unwrap_err();
            assert_eq!(
                denied.code(),
                Some(&postgres::error::SqlState::INSUFFICIENT_PRIVILEGE)
            );
        }
        raw.query_one(
            "SELECT set_config('cuemesh.tenant_schema',$1,false)",
            &[&schemas[0]],
        )
        .unwrap();
        let seen: i64 = raw
            .query_one(
                &format!("SELECT count(*) FROM {}.sessions", schemas[0]),
                &[],
            )
            .unwrap()
            .get(0);
        assert_eq!(seen, 1);
        let other: i64 = raw
            .query_one(
                &format!("SELECT count(*) FROM {}.sessions", schemas[1]),
                &[],
            )
            .unwrap()
            .get(0);
        assert_eq!(other, 0);
        for sql in [
            "UPDATE {}.agent_memories SET content=NULL",
            "UPDATE {}.sessions SET status='closed'",
            "DELETE FROM {}.runs",
            "UPDATE {}.approvals SET status='approved'",
            "DELETE FROM {}.work_artifact_versions",
        ] {
            assert_eq!(
                raw.execute(&sql.replace("{}", &schemas[1]), &[]).unwrap(),
                0
            );
        }
        let bytes: Vec<u8> = raw
            .query_one(
                &format!("SELECT bytes FROM {}.work_artifact_versions", schemas[0]),
                &[],
            )
            .unwrap()
            .get(0);
        assert_eq!(bytes, vec![0, 1, 255]);
        let next: i64 = raw
            .query_one(
                "SELECT nextval(pg_get_serial_sequence($1,'seq'))",
                &[&format!("{}.sync_log", schemas[0])],
            )
            .unwrap()
            .get(0);
        assert_eq!(next, 43);
        let peer = PostgresStore::open_with_pool_size(&dsn, 2).await.unwrap();
        let reopened = peer.for_principal(&bob).await.unwrap();
        reopened.migrate().await.unwrap();
        assert_content(&reopened, "privateBeta", "privateAlpha").await;
        // Two independent worker pools must observe one admission budget.
        let actor = Subject::authenticated(&bob).unwrap();
        let admitted = std::thread::scope(|threads| {
            let barrier = std::sync::Arc::new(std::sync::Barrier::new(8));
            let attempts: Vec<_> = (0..8)
                .map(|index| {
                    let store = if index % 2 == 0 { &b } else { &reopened };
                    let actor = actor.clone();
                    let start = barrier.clone();
                    threads.spawn(move || {
                        start.wait();
                        futures_executor::block_on(store.admit_quota(
                            &actor,
                            Resource::Request,
                            Limits { tenant: 4, user: 2 },
                            600,
                        ))
                        .unwrap()
                    })
                })
                .collect();
            attempts
                .into_iter()
                .map(|job| job.join().unwrap())
                .filter(Option::is_none)
                .count()
        });
        assert_eq!(admitted, 2);
        for id in ["first", "second"] {
            actor
                .clone()
                .scope(b.enqueue_task(&task(id, "2026-01-01T00:00:00Z"), None))
                .await
                .unwrap();
        }
        let claims = std::thread::scope(|threads| {
            let barrier = std::sync::Arc::new(std::sync::Barrier::new(2));
            let jobs: Vec<_> = [&b, &reopened]
                .into_iter()
                .map(|store| {
                    let start = barrier.clone();
                    threads.spawn(move || {
                        start.wait();
                        futures_executor::block_on(store.claim_scheduled(
                            "2026-01-02T00:00:00Z",
                            "2099-01-01T00:00:00Z",
                            "peer",
                            &[],
                            Some(Limits { tenant: 3, user: 1 }),
                        ))
                        .unwrap()
                    })
                })
                .collect();
            jobs.into_iter()
                .filter_map(|job| job.join().unwrap())
                .count()
        });
        assert_eq!(claims, 1);
        let mut edited = a.get_session("thread").await.unwrap().unwrap();
        edited.updated_at = "after".into();
        a.upsert_session(&edited).await.unwrap();
        let mut run = a.get_run("run").await.unwrap().unwrap();
        run.tool = Some("after".into());
        a.upsert_run(&run).await.unwrap();
        assert_content(&reopened, "privateBeta", "privateAlpha").await;
        root.purge_tenant("studio-a").await.unwrap();
        assert!(a.list_sessions().await.is_err());
        assert_content(&b, "privateBeta", "privateAlpha").await;
        scheduled_identity(&root).await;
        promoted_input_identity(&root).await;
    });
}
