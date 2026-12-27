use cuemesh_core::platform::Principal;
use cuemesh_persist::{NewMemory, PostgresStore, SqliteStore, Store};
use serde_json::{json, Value};
use std::{fs, path::Path, process::Command};

async fn seed(path: &Path, text: &str) {
    fs::create_dir_all(path.parent().unwrap()).unwrap();
    let db = SqliteStore::open(path).unwrap();
    db.migrate().await.unwrap();
    db.add_memory(
        "maya",
        NewMemory {
            source: "operator".into(),
            event_key: "common".into(),
            content: text.into(),
            priority: 1,
        },
    )
    .await
    .unwrap();
}

fn invoke(home: &Path, dsn: &str, account: &str, expected_success: bool) {
    let mut cmd = Command::new(env!("CARGO_BIN_EXE_cuemesh"));
    #[cfg(windows)]
    {
        use std::os::windows::process::CommandExt;
        cmd.creation_flags(0x08000000);
    }
    let output = cmd
        .env("CUEMESH_HOME", home)
        .env("CUEMESH_ACCOUNTS_DIR", home.join("accounts"))
        .env("CUEMESH_ARTIFACTS_DIR", home.join("artifacts"))
        .env("CUEMESH_DATABASE_URL", dsn)
        .args(["backup", "import-postgres", "--account", account])
        .output()
        .unwrap();
    for bytes in [&output.stdout, &output.stderr] {
        assert!(!String::from_utf8_lossy(bytes).contains(dsn));
    }
    assert_eq!(
        output.status.success(),
        expected_success,
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    if expected_success {
        let result: Value = serde_json::from_slice(&output.stdout).unwrap();
        assert_eq!(result["account"], account);
        assert_eq!(result["imported"]["tables"]["agent_memories"], 1);
    }
}

#[tokio::test]
#[ignore = "requires a disposable PostgreSQL root with an ordinary service role"]
async fn postgres_offline_import_uses_registered_sources() {
    let dsn = std::env::var("CUEMESH_TEST_POSTGRES_DSN").unwrap();
    let dir = tempfile::tempdir().unwrap();
    let home = dir.path();
    seed(&home.join("data/cuemesh.db"), "default data").await;
    seed(&home.join("accounts/studio-cli/cuemesh.db"), "studio data").await;
    fs::write(
        home.join("accounts/accounts.json"),
        json!([{
            "id":"studio-cli","token_hash":"0".repeat(64),"created_at":"1","updated_at":"2",
            "revoked":false
        }])
        .to_string(),
    )
    .unwrap();
    invoke(home, &dsn, "unregistered", false);
    invoke(home, &dsn, "default", true);
    invoke(home, &dsn, "studio-cli", true);
    invoke(home, &dsn, "studio-cli", false);
    let root = PostgresStore::open_with_pool_size(&dsn, 1).await.unwrap();
    root.migrate().await.unwrap();
    let studio = root
        .for_principal(&Principal {
            tenant_id: "studio-cli".into(),
            subject_id: "account:studio-cli".into(),
            ..Principal::local_owner()
        })
        .await
        .unwrap();
    assert_eq!(
        root.hot_memories("maya", 10).await.unwrap().items[0]
            .memory
            .content,
        "default data"
    );
    assert_eq!(
        studio.hot_memories("maya", 10).await.unwrap().items[0]
            .memory
            .content,
        "studio data"
    );
}
