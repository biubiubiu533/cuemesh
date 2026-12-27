use super::*;
use crate::hybrid::HybridStore;

#[tokio::test]
#[ignore = "requires a disposable non-bypass PostgreSQL schema"]
async fn postgres_upgrades_notification_history_and_guards_new_tables() {
    let dsn = std::env::var("CUEMESH_TEST_POSTGRES_DSN").unwrap();
    let store = PostgresStore::open_with_pool_size(&dsn, 1).await.unwrap();
    store.validate_role().unwrap();
    // The existing notification migration is version 18. Do not renumber
    // this prefix when appending later features.
    assert_eq!(
        MIGRATIONS[17],
        include_str!("../postgres/010_notification_policy.sql")
    );
    assert_eq!(MIGRATIONS[21], include_str!("../run_control.sql"));
    assert_eq!(MIGRATIONS[22], include_str!("../hybrid.sql"));
    store.execute(create_legacy_schema).await.unwrap();

    store.migrate().await.unwrap();
    store.migrate().await.unwrap();
    let receipt = store.settings("coding_request:first").await.unwrap();
    assert_eq!(receipt.1["run_id"], "coding");
    assert_eq!(
        store.settings(&deployment_key("coding")).await.unwrap().1["snapshots"]["maya"]["version"],
        3
    );
    assert_eq!(
        store.hot_memories("maya", 1).await.unwrap().items[0]
            .memory
            .content,
        "private"
    );
    assert!(store.memory_mapping().await.unwrap().is_none());
    store.execute(check_guarded_tables).await.unwrap();
    store.migrate().await.unwrap();
}

fn create_legacy_schema(engine: &RelationalStore) -> Result<(), PersistError> {
    let db = engine.connection()?;
    let tx = db.begin(true)?;
    apply_steps(&tx, &MIGRATIONS[..18])?;
    tx.execute_batch(r#"
        CREATE TABLE unrelated_service (n BIGINT);
        INSERT INTO sessions(id,agent_id,status,created_at,updated_at)
             VALUES ('thread','maya','open','1','1');
        INSERT INTO tasks(id,session_id,agent_id,kind,source,prompt,status,attempts,max_attempts,
                          run_after,created_at,updated_at,notify_outcome)
             VALUES ('coding','thread','maya','prompt','coding_thread','task','completed',1,1,'1','1','1',0);
        INSERT INTO workspace_settings(key,revision,value)
             VALUES ('coding_request:first',1,'{"run_id":"coding","fingerprint":"prior"}');
        INSERT INTO bots(id,revision,config) VALUES ('bot',1,'{}');
        INSERT INTO bot_schedules(id,bot_id,revision,interval_seconds,start_at,enabled,next_run_at,notification_json)
             VALUES ('daily','bot',1,60,60,1,60,'"silent"');
        INSERT INTO agent_memories(agent_id,source,event_key,content,priority,created_at)
             VALUES ('maya','test','prior','private',1,'1');"#)?;
    // Reproduce an already-deployed v22 store. The new tenant migration
    // must protect these pre-existing tables as well as the ones it adds.
    apply_steps(&tx, &MIGRATIONS[..22])?;
    tx.execute_batch(r#"
        INSERT INTO external_event_receipts VALUES ('farm','event','digest',1);
        INSERT INTO task_checkpoint_bindings VALUES ('coding',1,1,'{}');
        INSERT INTO user_tasks (id,session_id,summary,status,last_run_id,revision,created_at,updated_at)
            VALUES ('request','thread','review','done','coding',1,'1','1');
        INSERT INTO user_task_runs (run_id,task_id) VALUES ('coding','request');
        INSERT INTO run_controls (run_id,task_id,seq,key_hash,fingerprint,receipt_json)
            VALUES ('coding','coding',1,'key','fingerprint','{"outcome":"refused"}');
        INSERT INTO workspace_settings (key,revision,value)
            VALUES ('deployment:v1:coding',1,'{"snapshots":{"maya":{"version":3}},"attempts":[]}');"#)?;
    tx.commit()?;
    Ok(())
}

fn check_guarded_tables(engine: &RelationalStore) -> Result<(), PersistError> {
    let db = engine.connection()?;
    let version: i64 = db.query_row(
        "SELECT count(*) FROM cuemesh_schema_migrations",
        params![],
        |r| r.get(0),
    )?;
    assert_eq!(version, PostgresStore::SCHEMA_VERSION as i64);
    let untouched:bool=db.query_row(r#"SELECT
        (SELECT notify_outcome=0 AND quota_subject='system' FROM tasks WHERE id='coding')
        AND (SELECT notification_json='"silent"' AND quota_subject='system' FROM bot_schedules WHERE id='daily')
        AND (SELECT matched=1 FROM external_event_receipts WHERE event_key='event')
        AND (SELECT attempt=1 FROM task_checkpoint_bindings WHERE run_id='coding')
        AND (SELECT task_id='request' FROM user_task_runs WHERE run_id='coding')
        AND (SELECT fingerprint='fingerprint' FROM run_controls WHERE run_id='coding')
        AND (SELECT count(*)=0 FROM sync_memory_records)
        AND NOT (SELECT relrowsecurity FROM pg_class WHERE oid='unrelated_service'::regclass)"#,
        params![],|r|r.get(0))?;
    assert!(untouched);
    // Keep the transfer manifest exhaustive, even for an empty table.
    // A later migration must declare its import behavior explicitly.
    let guarded = db
        .prepare(
            "SELECT relname::text FROM pg_class WHERE relnamespace=current_schema()::regnamespace
         AND relkind IN ('r','p') AND relrowsecurity AND relforcerowsecurity
         AND EXISTS (SELECT FROM pg_policy WHERE polrelid=pg_class.oid AND polname='cuemesh_scope')
         AND EXISTS (SELECT FROM pg_policy WHERE polrelid=pg_class.oid AND polname='cuemesh_hub')",
        )?
        .query_map(params![], |r| r.get::<String>(0))?
        .collect::<rusqlite::Result<std::collections::BTreeSet<_>>>()?;
    let expected = [
        tenant::TABLES,
        tenant::ARTIFACTS,
        tenant::OUTPUTS,
        &["cuemesh_schema_migrations", "cuemesh_sqlite_import"],
    ]
    .concat()
    .into_iter()
    .map(str::to_owned)
    .collect();
    assert_eq!(guarded, expected);
    // Simulate the next release extending the history with a table that
    // isn't in this version's import manifest. Never commit the fixture.
    let tx = db.begin(true)?;
    let before = tenant::existing_tables(&tx)?;
    let mut next = MIGRATIONS.to_vec();
    next.push("CREATE TABLE future_feature_receipts (id TEXT PRIMARY KEY)");
    apply_steps(&tx, &next)?;
    tenant::protect_tables(&tx, &before)?;
    let guarded: bool = tx.query_row(
        "SELECT relrowsecurity AND relforcerowsecurity AND EXISTS(
            SELECT FROM pg_policy WHERE polrelid=c.oid AND polname='cuemesh_scope')
         FROM pg_class c WHERE oid='future_feature_receipts'::regclass",
        params![],
        |r| r.get(0),
    )?;
    assert!(guarded);
    Ok(())
}
