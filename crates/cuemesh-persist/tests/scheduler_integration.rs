//! Exercise the published notification schema, pending wake outbox and rewind
//! ledger together. All fixtures are disposable, including the PostgreSQL schema.
use cuemesh_core::{platform::Principal, EventRecord, MessageRecord, SessionRecord, TaskRecord};
use cuemesh_persist::{
    deployment_key,
    external_wakes::{ExternalEvent, ExternalWakeStore, NewExternalBinding},
    quota::{Limits, Subject},
    task_checkpoints::{Boundary, CheckpointStore, RewindRequest},
    work::{EventSource, Workspace},
    InboxFilter, PersistError, PostgresStore, SqliteStore, Store, SyncRole, TenantStorage,
};
use serde_json::json;

const AT: &str = "2025-01-01T00:00:00Z";
const UNTIL: &str = "2025-01-01T00:10:00Z";
// Reconstruct the actual historical prefix, including removal of later
// non-idempotent ALTERs. Never rewind just the schema version counter.
const AFTER_WAKES: &str = "
    DROP TABLE task_dispatch;
    DROP TABLE request_quotas;
    DROP INDEX tasks_by_subject;
    ALTER TABLE tasks DROP COLUMN quota_subject;
    ALTER TABLE steer_inputs DROP COLUMN quota_subject;
    ALTER TABLE bot_schedules DROP COLUMN quota_subject;
    DROP TABLE sync_memory_inbox;
    DROP TABLE sync_memory_records;
    DROP TABLE sync_memory_private;
    DROP TABLE sync_memory_binding;
    DROP TABLE run_questions;
    DROP TABLE run_takeovers;
    DROP TABLE run_controls;
    DROP TABLE user_task_actions;
    DROP TABLE live_control_receipts;
    DROP TABLE user_task_calls;
    DROP TABLE user_task_aliases;
    DROP TABLE user_task_runs;
    DROP TABLE user_task_events;
    DROP TABLE user_tasks;
    DROP TABLE task_rewinds;
    DROP TABLE task_step_receipts;
    DROP TABLE task_checkpoints;
    DROP TABLE task_checkpoint_bindings;";
const POSTGRES_CATALOGS: &str = "
    DROP TABLE tool_artifact_comments, tool_artifact_kv, tool_artifact_versions, tool_artifacts;
    DROP TABLE artifact_comments, artifact_kv, artifact_versions, artifacts;
    DROP TABLE cuemesh_sqlite_import;
    DROP INDEX messages_search;";

fn binding(id: &str) -> NewExternalBinding {
    NewExternalBinding {
        binding_id: id.into(),
        run_id: "origin".into(),
        source_id: "farm".into(),
        external_id: id.into(),
        terminal_events: vec!["finished".into()],
        claim: None,
    }
}

fn event(job: &str) -> ExternalEvent {
    ExternalEvent {
        source_id: "farm".into(),
        event_key: format!("event-{job}"),
        digest: format!("digest-{job}"),
        external_id: job.into(),
        event_type: "finished".into(),
    }
}

async fn seed_notification(db: &dyn Store) {
    db.save_workspace(&Workspace {
        id: "studio".into(),
        name: "Studio".into(),
    })
    .await
    .unwrap();
    db.create_event_source(&EventSource {
        id: "farm".into(),
        workspace_id: "studio".into(),
        secret_env: "CUEMESH_WEBHOOK_FIXTURE".into(),
        enabled: true,
    })
    .await
    .unwrap();
    db.upsert_session(&SessionRecord {
        id: "session".into(),
        agent_id: "artist".into(),
        status: "open".into(),
        created_at: AT.into(),
        updated_at: AT.into(),
        closed_at: None,
    })
    .await
    .unwrap();
    let mut task: TaskRecord = serde_json::from_value(json!({
        "id":"origin","kind":"prompt","source":"schedule","session_id":"session",
        "thread_id":"session","agent_id":"artist","status":"queued","prompt":"render",
        "attempts":0,"max_attempts":1,"run_after":AT,"created_at":AT,"updated_at":AT,
        "options_json":json!({"notification":"silent"}).to_string(),
    }))
    .unwrap();
    task.deployment_admission = Some(json!({"artist":{"version":"original"}}));
    db.enqueue_task(&task, None).await.unwrap();
}

async fn seed_wake(db: &dyn Store) {
    for id in ["job-1", "job-2"] {
        db.bind_external(binding(id)).await.unwrap();
    }
    assert_eq!(db.receive_external_event(event("job-1")).await.unwrap(), 1);
}

async fn prepare_report(db: &dyn Store) -> (TaskRecord, RewindRequest) {
    db.migrate().await.unwrap();
    assert_eq!(db.external_bindings("origin").await.unwrap().len(), 2);
    let mut original = db
        .claim_next_task(AT, UNTIL, "worker")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(json!(original.notification()), "silent");
    let input = MessageRecord {
        id: "input".into(),
        session_id: "session".into(),
        role: "user".into(),
        content: original.prompt.clone(),
        context: None,
        seq: 0,
        created_at: AT.into(),
    };
    assert!(db.start_prompt_attempt(&original, &input).await.unwrap());
    let approval = EventRecord {
        id: "approval".into(),
        session_id: "session".into(),
        seq: 0,
        created_at: AT.into(),
        data: json!({"run_id":"origin","approval_id":"request"}),
        event_type: "prompt.approval.requested".into(),
    };
    assert!(db.append_prompt_delta(&original, &approval).await.unwrap());
    let inbox = || {
        db.inbox_page(InboxFilter {
            limit: 50,
            ..Default::default()
        })
    };
    let items = inbox().await.unwrap()["items"]
        .as_array()
        .unwrap()
        .to_owned();
    assert_eq!(items.len(), 1);
    assert_eq!(items[0]["kind"], "approval");
    let resolved = EventRecord {
        id: "resolved".into(),
        event_type: "prompt.approval.resolved".into(),
        ..approval
    };
    db.append_prompt_delta(&original, &resolved).await.unwrap();
    original.status = "completed".into();
    original.completed_at = Some(AT.into());
    let output = MessageRecord {
        id: "msg_origin_assistant".into(),
        role: "assistant".into(),
        content: "ready".into(),
        ..input
    };
    assert!(db
        .finish_claimed_task(&original, Some(&output), None)
        .await
        .unwrap());
    let cps = db
        .task_checkpoints("origin", 0, 10)
        .await
        .unwrap()
        .checkpoints;
    assert_eq!(cps.len(), 3);
    assert_eq!(cps[1].name, Boundary::WaitingForApproval);
    assert_eq!(cps[1].event_id.as_deref(), Some("approval"));
    assert_eq!(cps[2].receipts[0]["message_id"], output.id);
    let pending = db.pending_external_wakes().await.unwrap().pop().unwrap();
    let mut report: TaskRecord = serde_json::from_value(json!({
        "id":"report","kind":"prompt","source":"handoff_wake","session_id":"session",
        "thread_id":"session","agent_id":"artist","status":"queued","prompt":"render complete",
        "attempts":0,"max_attempts":1,"run_after":AT,"created_at":AT,"updated_at":AT,
        "options_json":original.options_json,
        "context":{"kind":"other","app":"external_task","attrs":{
            "external_binding_id":pending.binding_id,"parent_run_id":"origin"}}
    }))
    .unwrap();
    report.deployment_admission = Some(json!({"artist":{"version":"report"}}));
    assert!(db
        .admit_external_wake(&pending, &report, "fixture")
        .await
        .unwrap());
    let command = RewindRequest {
        task_id: "origin".into(),
        checkpoint_id: cps[2].checkpoint_id.clone(),
        key_digest: "same".into(),
        new_run_id: "rewind_done".into(),
        at: AT.into(),
    };
    (report, command)
}

async fn check_rewind(db: &dyn Store) {
    let (_, command) = prepare_report(db).await;
    let inbox = || {
        db.inbox_page(InboxFilter {
            limit: 50,
            ..Default::default()
        })
    };
    let receipt = db.rewind_task(command.clone()).await.unwrap();
    assert_eq!(receipt.status, "completed");
    assert_eq!(db.rewind_task(command).await.unwrap(), receipt);
    let ledger = db
        .settings(&deployment_key(&receipt.attempt_id))
        .await
        .unwrap()
        .1;
    assert_eq!(ledger["snapshots"]["artist"]["version"], "original");
    assert_eq!(ledger["attempts"], json!([]));
    assert_eq!(
        db.get_task("origin").await.unwrap().unwrap().status,
        "completed"
    );
    assert_eq!(
        db.get_task("report").await.unwrap().unwrap().status,
        "cancelled"
    );
    assert_eq!(db.receive_external_event(event("job-2")).await.unwrap(), 0);
    assert!(db
        .external_bindings(&receipt.attempt_id)
        .await
        .unwrap()
        .is_empty());
    assert!(matches!(
        db.bind_external(binding("new")).await,
        Err(PersistError::Conflict(_))
    ));
    assert!(db.pending_external_wakes().await.unwrap().is_empty());
    assert!(db
        .claim_next_task(AT, UNTIL, "unexpected")
        .await
        .unwrap()
        .is_none());
    assert_eq!(db.list_messages("session").await.unwrap().len(), 2);
    assert!(inbox().await.unwrap()["items"]
        .as_array()
        .unwrap()
        .iter()
        .all(|item| item["kind"] == "approval"));
}

#[tokio::test]
#[ignore = "requires a disposable non-bypass PostgreSQL schema"]
async fn postgres_import_keeps_wakes_rewinds_and_sync() {
    let owner = Principal {
        tenant_id: "studio".into(),
        subject_id: "author".into(),
        ..Principal::local_owner()
    };
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("scheduler.db");
    let local = SqliteStore::open(&path).unwrap();
    local.migrate().await.unwrap();
    local
        .set_sync_role(SyncRole::Node, Some("https://hub.invalid"))
        .await
        .unwrap();
    Subject::authenticated(&owner)
        .unwrap()
        .scope(seed_notification(&local))
        .await;
    seed_wake(&local).await;
    let (report, command) = prepare_report(&local).await;
    let records = local.outbox_batch(0, 100).await.unwrap();
    drop(local);
    let dsn = std::env::var("CUEMESH_TEST_POSTGRES_DSN").unwrap();
    let root = PostgresStore::open_with_pool_size(&dsn, 1).await.unwrap();
    root.validate_role().unwrap();
    root.migrate().await.unwrap();
    let db = root.for_principal(&owner).await.unwrap();
    let imported = db.import_sqlite(&path).await.unwrap();
    assert_eq!(imported.tables["external_bindings"], 2);
    assert_eq!(imported.tables["external_event_receipts"], 1);
    assert_eq!(imported.tables["task_checkpoints"], 3);
    assert_eq!(db.outbox_batch(0, 100).await.unwrap(), records);
    assert!(root.external_bindings("origin").await.unwrap().is_empty());
    assert!(root.pending_external_wakes().await.unwrap().is_empty());
    assert_eq!(db.receive_external_event(event("job-1")).await.unwrap(), 1);
    assert!(db.pending_external_wakes().await.unwrap().is_empty());
    let (mut wake, subject) = db
        .claim_scheduled(
            AT,
            UNTIL,
            "worker",
            &[],
            Some(Limits { tenant: 1, user: 1 }),
        )
        .await
        .unwrap()
        .unwrap();
    assert_eq!(wake.id, report.id);
    assert_eq!(wake.deployment_admission, report.deployment_admission);
    assert_eq!(subject.as_str(), "author");
    assert!(subject.scope(root.get_task("origin")).await.is_err());
    wake.status = "completed".into();
    wake.completed_at = Some(AT.into());
    db.finish_claimed_task(&wake, None, None).await.unwrap();
    let done = db.rewind_task(command.clone()).await.unwrap();
    assert_eq!(done.status, "completed");
    assert_eq!(db.rewind_task(command).await.unwrap(), done);
    assert_eq!(db.list_messages("session").await.unwrap().len(), 2);
    let records = db.outbox_batch(0, 100).await.unwrap();
    for id in ["origin", "report", "rewind_done"] {
        assert_eq!(
            records
                .iter()
                .filter(|r| r.kind == "run.receipt" && r.key == id)
                .count(),
            1
        );
    }
    let page = db
        .inbox_page(InboxFilter {
            limit: 50,
            ..Default::default()
        })
        .await
        .unwrap();
    assert!(page["items"]
        .as_array()
        .unwrap()
        .iter()
        .all(|item| item["kind"] == "approval"));
    assert!(root.task_checkpoints("origin", 0, 10).await.is_err());
}

#[tokio::test]
async fn sqlite_scheduler_upgrade_and_rewind() {
    const LATEST: i64 = SqliteStore::SCHEMA_VERSION as i64;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("scheduler.sqlite");
    let db = SqliteStore::open(&path).unwrap();
    db.migrate().await.unwrap();
    seed_notification(&db).await;
    drop(db);
    let raw = rusqlite::Connection::open(&path).unwrap();
    let version = || {
        raw.query_row("PRAGMA user_version", [], |row| row.get::<_, i64>(0))
            .unwrap()
    };
    assert_eq!(version(), LATEST);
    raw.execute_batch(AFTER_WAKES).unwrap();
    raw.execute_batch(
        "DROP TABLE external_event_receipts; DROP TABLE external_bindings;
        PRAGMA user_version=4;",
    )
    .unwrap();
    let db = SqliteStore::open(&path).unwrap();
    db.migrate().await.unwrap();
    assert_eq!(version(), LATEST);
    seed_wake(&db).await;
    drop(db);
    raw.execute_batch(AFTER_WAKES).unwrap();
    raw.execute_batch("PRAGMA user_version=5;").unwrap();
    check_rewind(&SqliteStore::open(&path).unwrap()).await;
    assert_eq!(version(), LATEST);
}

#[test]
#[ignore = "requires a disposable PostgreSQL database"]
fn postgres_scheduler_upgrade_and_rewind() {
    let dsn = std::env::var("CUEMESH_TEST_POSTGRES_DSN").unwrap();
    let schema = format!("scheduler_{}", std::process::id());
    let mut raw = postgres::Client::connect(&dsn, postgres::NoTls).unwrap();
    raw.batch_execute(&format!(
        "CREATE SCHEMA {schema}; SET search_path TO {schema};
         SET cuemesh.tenant_schema TO '{schema}'"
    ))
    .unwrap();
    let mut url = url::Url::parse(&dsn).unwrap();
    url.query_pairs_mut()
        .append_pair("options", &format!("-csearch_path={schema}"));
    let current = |client: &mut postgres::Client| {
        let rows = client
            .query(
                "SELECT version FROM cuemesh_schema_migrations ORDER BY version",
                &[],
            )
            .unwrap();
        assert_eq!(
            rows.iter()
                .map(|row| row.get::<_, i64>(0))
                .collect::<Vec<_>>(),
            (1..=PostgresStore::SCHEMA_VERSION as i64).collect::<Vec<_>>()
        );
    };
    let connect =
        || futures_executor::block_on(PostgresStore::open_with_pool_size(url.as_str(), 2)).unwrap();
    let db = connect();
    futures_executor::block_on(db.migrate()).unwrap();
    current(&mut raw);
    futures_executor::block_on(seed_notification(&db));
    drop(db);
    raw.batch_execute(POSTGRES_CATALOGS).unwrap();
    raw.batch_execute(AFTER_WAKES).unwrap();
    raw.batch_execute(
        "DROP TABLE external_event_receipts; DROP TABLE external_bindings;
        DELETE FROM cuemesh_schema_migrations WHERE version>18;",
    )
    .unwrap();
    let db = connect();
    futures_executor::block_on(db.migrate()).unwrap();
    current(&mut raw);
    futures_executor::block_on(seed_wake(&db));
    drop(db);
    raw.batch_execute(POSTGRES_CATALOGS).unwrap();
    raw.batch_execute(AFTER_WAKES).unwrap();
    raw.batch_execute("DELETE FROM cuemesh_schema_migrations WHERE version>19;")
        .unwrap();
    futures_executor::block_on(check_rewind(&connect()));
    current(&mut raw);
}
