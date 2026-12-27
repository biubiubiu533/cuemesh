use super::*;
use crate::AppState;
use cuemesh_core::Directory;
use cuemesh_manifest::ManifestSet;
use cuemesh_persist::{SqliteStore, Store};
use rusqlite::Connection as SqliteConnection;
use std::path::Path;
use tokio::time::{timeout, Duration};

async fn disk_turn(path: &Path, upstream: &Upstream) -> Scope {
    let store = Arc::new(SqliteStore::open(path).unwrap());
    store.migrate().await.unwrap();
    let directory = Directory::new(ManifestSet {
        team: Default::default(),
        files: vec![],
    });
    let server = AppState::new(
        directory,
        store,
        "local",
        "127.0.0.1:0",
        Some("owner-fixture".into()),
    )
    .unwrap();
    let scope = turn(server, "buddy").await;
    upstream.setup(&scope, &["film", "next"]);
    scope
}

#[tokio::test]
async fn interrupted_staging_is_never_activated_by_restart() {
    let temp = tempfile::tempdir().unwrap();
    let path = temp.path().join("work.db");
    let upstream = Upstream::open().await;
    let old = {
        let scope = disk_turn(&path, &upstream).await;
        let old = connect(&scope, &upstream.profile("film")).await;
        let plan = preview(&scope, &upstream.profile("next")).await;
        let block = upstream.block_once("/repos/alpha/next/issues");
        timeout(Duration::from_secs(10), async {
            tokio::select! {
                _ = block.entered.notified() => {},
                _ = call(&scope, SAVE, plan, false) => panic!("save did not wait for the scoped probe"),
            }
        }).await.unwrap();
        block.resume.notify_one();
        old
    };
    {
        let conn = SqliteConnection::open(&path).unwrap();
        let mut stmt = conn
            .prepare(
                "SELECT key, value FROM workspace_settings WHERE key LIKE 'collaboration:v1:%'",
            )
            .unwrap();
        let rows = stmt
            .query_map([], |row| {
                Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?))
            })
            .unwrap()
            .collect::<rusqlite::Result<Vec<_>>>()
            .unwrap();
        assert_eq!(rows.len(), 2);
        for (key, raw) in rows {
            let row: Value = serde_json::from_str(&raw).unwrap();
            clean(&row);
            assert!(!raw.contains(&upstream.origin));
            assert!(!raw.contains("preview_id"));
            assert_eq!(
                row["target"]["project_id"],
                if key.ends_with(":pending") {
                    "next"
                } else {
                    "film"
                }
            );
        }
    }
    let reopened = disk_turn(&path, &upstream).await;
    let receipt = call(&reopened, VERIFY, json!({"handle":old["handle"]}), false).await;
    assert_eq!(receipt["revision"], old["revision"]);
    assert_eq!(receipt["verified"], true);
    let new = connect(&reopened, &upstream.profile("next")).await;
    assert_ne!(new["handle"], old["handle"]);
}

#[tokio::test]
async fn corrupted_readback_aborts_activation_and_restores_the_previous_binding() {
    let temp = tempfile::tempdir().unwrap();
    let path = temp.path().join("work.db");
    let upstream = Upstream::open().await;
    let scope = disk_turn(&path, &upstream).await;
    let old = connect(&scope, &upstream.profile("film")).await;
    let next = upstream.profile("next");
    let conn = SqliteConnection::open(&path).unwrap();
    // Change the value after the write, in the same SQLite transaction.
    // No injected store double can accidentally return the original candidate.
    for (predicate, probes) in [("LIKE", 0), ("NOT LIKE", 1)] {
        conn.execute_batch(&format!(
            r#"
            CREATE TRIGGER corrupt_readback AFTER UPDATE ON workspace_settings
            WHEN NEW.key LIKE 'collaboration:v1:%' AND NEW.key {predicate} '%:pending'
                 AND NEW.value LIKE '%"next"%'
            BEGIN
              UPDATE workspace_settings SET value='{{}}' WHERE key=NEW.key;
            END;
        "#
        ))
        .unwrap();
        let plan = preview(&scope, &next).await;
        let report = call(&scope, SAVE, plan, true).await;
        assert_eq!(report["state"], "storage");
        conn.execute_batch("DROP TRIGGER corrupt_readback").unwrap();
        assert_eq!(upstream.count("/repos/alpha/next/issues"), probes);
        let receipt = call(&scope, VERIFY, json!({"handle":old["handle"]}), false).await;
        assert_eq!(receipt["target"], old["target"]);
    }
}
