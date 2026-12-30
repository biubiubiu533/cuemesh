//! Exercise the public federation routes against an isolated, synthetic home.
//! There is no listener, scheduler, installed client, or upstream model here.

use axum::body::{to_bytes, Body};
use axum::http::{Request, StatusCode};
use axum::Router;
use cuemesh_core::Directory;
use cuemesh_manifest::ManifestSet;
use cuemesh_persist::{SqliteStore, Store};
use cuemesh_server::{router, AppState};
use rusqlite::Connection;
use serde_json::{json, Value};
use std::env;
use std::fs;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::Arc;
use std::time::Duration;
use tokio::time::timeout;
use tower::ServiceExt;

const ROOT: &str = "/api/v1/external-sessions";
const REGISTRY_DB: &str = ".openmausbot/registry.db";
const TITLES_DB: &str = ".workbuddy/workbuddy.db";
const PROVIDERS: [(&str, &str, &str); 8] = [
    ("codex", "openai-codex", "acp_thread_resume"),
    ("claude-code", "claude", "cli_resume"),
    ("antigravity", "agy", "child_conversation"),
    ("codebuddy", "codebuddy-code", "fork_only"),
    ("workbuddy", "workbuddy-code", "fork_only"),
    ("openmausbot", "mausbot", "fork_only"),
    ("grok-bot", "grok", "fork_only"),
    ("dsh", "deepseek-harness", "fork_only"),
];

// The shipping HTTP handlers resolve USERPROFILE / HOME inside blocking tasks.
// Never change those process-wide variables in a parallel test runner.
#[tokio::test]
async fn external_session_routes() {
    if let Some(home) = env::var_os("CUEMESH_FEDERATION_TEST_HOME") {
        assert_eq!(env::var_os("USERPROFILE").as_ref(), Some(&home));
        assert_eq!(env::var_os("HOME").as_ref(), Some(&home));
        let home = Path::new(&home);
        fs::create_dir(home).unwrap();
        check_routes(home).await;
        return;
    }

    let temp = tempfile::tempdir().unwrap();
    let home = temp.path().join("home");
    let mut child = Command::new(env::current_exe().unwrap());
    child
        .args(["--exact", "external_session_routes"])
        .env_clear()
        .current_dir(temp.path())
        .env("CUEMESH_FEDERATION_TEST_HOME", &home)
        .env("USERPROFILE", &home)
        .env("HOME", &home)
        .env("TMPDIR", temp.path())
        .env("TEMP", temp.path())
        .env("TMP", temp.path());
    #[cfg(windows)]
    {
        use std::os::windows::process::CommandExt;
        const CREATE_NO_WINDOW: u32 = 0x0800_0000;
        child
            .env("SystemRoot", env::var_os("SystemRoot").unwrap())
            .creation_flags(CREATE_NO_WINDOW);
    }
    let output = child.output().unwrap();
    assert!(
        output.status.success() && home.is_dir(),
        "isolated federation test failed\n{}\n{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
}

async fn fixture() -> (Router, Arc<SqliteStore>) {
    let dir = Path::new("manifests");
    fs::create_dir_all(dir).unwrap();
    // Only the existence of the executable is checked. The router has no worker.
    let command = env::current_exe().unwrap();
    fs::write(
        dir.join("cuemesh.json"),
        json!({
            "apiVersion": "cuemesh.dev/v1",
            "kind": "Team",
            "metadata": { "name": "federation-test" },
            "agents": [
                {"id":"codex-test", "type":"generic",
                 "entrypoints":{"acp":{"protocol":"codex-app-server", "command":[command]}}},
                {"id":"claude-test", "type":"generic",
                 "entrypoints":{"acp":{"protocol":"claude-cli", "command":[command]}}}
            ]
        })
        .to_string(),
    )
    .unwrap();
    let store = Arc::new(SqliteStore::open(Path::new("fixture.db")).unwrap());
    store.migrate().await.unwrap();
    let state = AppState::new(
        Directory::new(ManifestSet::load(dir).unwrap()),
        store.clone(),
        "local",
        "127.0.0.1:0",
        Some("fixture-owner".into()),
    )
    .unwrap()
    .with_manifest_directory(dir.to_owned());
    (router(state), store)
}

async fn request(app: &Router, path: &str, body: Option<Value>, expected: StatusCode) -> Value {
    let mut request = Request::builder()
        .uri(path)
        .header("authorization", "Bearer fixture-owner");
    let body = if let Some(value) = body {
        request = request
            .method("POST")
            .header("content-type", "application/json");
        // All previews, rejected resumes and the committed request share a key.
        // Neither a preview nor a rejection may consume it.
        if path.ends_with("/continue") {
            request = request.header("idempotency-key", "fixture-continuation");
        }
        Body::from(value.to_string())
    } else {
        Body::empty()
    };
    let response = app
        .clone()
        .oneshot(request.body(body).unwrap())
        .await
        .unwrap();
    let status = response.status();
    let bytes = to_bytes(response.into_body(), 1024 * 1024).await.unwrap();
    assert_eq!(
        status,
        expected,
        "{path}: {}",
        String::from_utf8_lossy(&bytes)
    );
    serde_json::from_slice(&bytes).unwrap()
}

async fn get(app: &Router, path: &str) -> Value {
    request(app, path, None, StatusCode::OK).await
}

// Deliberately collide on the same ID. Resolving only by ID would leak a
// different client's history into a reference, a fork, or a resume binding.
fn seed_sources(home: &Path) -> Vec<(PathBuf, Vec<u8>)> {
    let mut paths = Vec::new();
    for (relative, lines) in [
        (
            ".codex/sessions/rollout-shared.jsonl",
            vec![
                json!({"type":"session_meta", "payload":{"id":"shared"}}),
                json!({"type":"response_item", "payload":{"type":"message", "role":"user",
                    "content":[{"type":"input_text","text":"Audit codex"},
                               {"type":"input_image","image_url":"data:image/png;base64,QUJDRA=="}]}}),
            ],
        ),
        (
            ".claude/projects/test/shared.jsonl",
            vec![
                json!({"type":"user","sessionId":"shared","message":{"content":[
                    {"type":"text","text":"Audit claude-code"},
                    {"type":"image","source":{"type":"base64","media_type":"image/png","data":"QUJDRA=="}}
                ]}}),
            ],
        ),
        (
            ".gemini/antigravity/brain/shared/.system_generated/logs/transcript.jsonl",
            vec![
                json!({"type":"USER_INPUT", "content":"<USER_REQUEST>Audit antigravity</USER_REQUEST>"}),
            ],
        ),
        (
            ".codebuddy/projects/test/shared.jsonl",
            vec![json!({"type":"message","role":"user","content":"Audit codebuddy"})],
        ),
        (
            ".workbuddy/projects/test/shared.jsonl",
            vec![json!({"type":"message","role":"user","content":"Audit workbuddy"})],
        ),
        (
            ".grokbot/shared.jsonl",
            vec![json!({"role":"user","content":"Audit grok-bot"})],
        ),
        (
            ".dsh/sessions/shared.jsonl",
            vec![json!({"message":{"role":"user","content":"Audit dsh"}})],
        ),
    ] {
        let path = home.join(relative);
        fs::create_dir_all(path.parent().unwrap()).unwrap();
        let content = lines
            .iter()
            .map(Value::to_string)
            .collect::<Vec<_>>()
            .join("\n")
            + "\n";
        fs::write(&path, &content).unwrap();
        paths.push((path, content.into_bytes()));
    }
    for (relative, schema) in [
        (
            REGISTRY_DB,
            r#"CREATE TABLE threads(thread_id TEXT, owner_kind TEXT, owner_id TEXT, record TEXT);
               INSERT INTO threads VALUES('shared', 'fixture', 'private-owner',
                   '{"title":"Audit openmausbot","messages":["private-payload"]}');"#,
        ),
        (
            TITLES_DB,
            "CREATE TABLE sessions(id TEXT, custom_title TEXT, title TEXT, cwd TEXT,
                                   deleted_at INTEGER, updated_at INTEGER);
             INSERT INTO sessions VALUES('shared', 'Audit indexed title', 'unused', NULL, NULL, 1);",
        ),
    ] {
        let db = home.join(relative);
        fs::create_dir_all(db.parent().unwrap()).unwrap();
        Connection::open(&db).unwrap().execute_batch(schema).unwrap();
        let original = fs::read(&db).unwrap();
        paths.push((db, original));
    }
    paths
}

async fn check_routes(home: &Path) {
    let originals = seed_sources(home);
    let (app, store) = fixture().await;
    let catalog = get(&app, &format!("{ROOT}/providers")).await;
    assert_eq!(catalog["contract_version"], "cuemesh.external-sessions.v1");
    let providers = catalog["providers"].as_array().unwrap();
    assert_eq!(
        providers.len(),
        PROVIDERS.len(),
        "review new providers in the audit"
    );
    let results = get(&app, &format!("{ROOT}?q=audit")).await;
    assert_eq!(
        results["sessions"].as_array().unwrap().len(),
        PROVIDERS.len()
    );
    for (source, alias, mode) in PROVIDERS {
        let provider = providers.iter().find(|row| row["id"] == source).unwrap();
        check_provider(&app, provider, source, alias, mode).await;
    }
    assert!(store.list_sessions().await.unwrap().is_empty());
    assert!(store.list_tasks().await.unwrap().is_empty());
    for (path, content) in originals {
        assert_eq!(
            fs::read(&path).unwrap(),
            content,
            "changed {}",
            path.display()
        );
    }
    for db in [REGISTRY_DB, TITLES_DB] {
        for suffix in ["-wal", "-shm", "-journal"] {
            assert!(!home.join(format!("{db}{suffix}")).exists(), "{db}{suffix}");
        }
    }
    check_snapshot_windows(&app, home).await;
    check_committed_replay(app, store).await;
}

async fn check_provider(app: &Router, provider: &Value, source: &str, alias: &str, mode: &str) {
    let native = matches!(source, "codex" | "claude-code");
    assert_eq!(provider["available"], true, "{source}");
    let caps = &provider["capabilities"];
    for flag in [
        "can_list",
        "can_search",
        "can_read",
        "can_digest",
        "can_fork",
    ] {
        assert_eq!(caps[flag], true, "{source} {flag}");
    }
    assert_eq!(caps["can_native_resume"], native, "{source}");
    assert_eq!(caps["native_resume_mode"], mode, "{source}");
    let matrix = provider["capability_matrix"]
        .as_array()
        .expect("capability_matrix array");
    assert!(!matrix.is_empty(), "{source} must expose capability_matrix");
    let listed = get(app, &format!("{ROOT}?source={alias}&q=audit")).await;
    assert_eq!(listed["sessions"].as_array().unwrap().len(), 1, "{source}");
    let path = format!("{ROOT}/{alias}/shared");
    let detail = get(app, &path).await;
    let summary = &detail["session"];
    assert_eq!(summary, &listed["sessions"][0]);
    assert_eq!(summary["source"], source);
    assert_eq!(summary["external_id"], "shared");
    if source == "workbuddy" {
        assert_eq!(summary["title"], "Audit indexed title");
    }
    assert_eq!(summary["can_native_resume"], native);
    assert_eq!(detail["resume_spec"].is_object(), native);
    let marker = format!("Audit {source}");
    assert_eq!(detail["messages"].as_array().unwrap().len(), 1);
    let message = &detail["messages"][0];
    if source == "openmausbot" {
        assert_eq!(message["id"], "openmausbot-meta-shared");
        assert!(message["text"].as_str().unwrap().contains(&marker));
    } else {
        assert_eq!(message["role"], "user");
        assert_eq!(message["text"], marker);
    }
    if native {
        assert_eq!(
            message["attachments"],
            json!([{"kind":"image","media_type":"image/png"}])
        );
    }
    let digest = request(
        app,
        &format!("{path}/digest"),
        Some(json!({})),
        StatusCode::OK,
    )
    .await;
    assert_eq!(digest["digest"]["source"], source);
    assert!(digest["digest"]["prompt_context"]
        .as_str()
        .unwrap()
        .contains(&marker));
    let preview = request(
        app,
        &format!("{path}/continue"),
        Some(json!({"prompt":"Preview only","plan_only":true})),
        StatusCode::OK,
    )
    .await;
    assert_eq!(preview["executed"], false);
    assert_eq!(
        preview["plan"]["mode"],
        if native { "resume" } else { "fork" }
    );
    assert_eq!(preview["plan"]["bidirectional"], native);
    if native {
        assert_eq!(preview["composed_prompt"], "Preview only");
        assert_eq!(preview["run_context"]["external_resume"]["source"], source);
    } else {
        assert_eq!(preview["run_context"]["forked_from"]["source"], source);
        assert!(preview["composed_prompt"]
            .as_str()
            .unwrap()
            .contains(&marker));
        let rejected = request(
            app,
            &format!("{path}/continue"),
            Some(json!({"prompt":"No silent fork","mode":"resume"})),
            StatusCode::BAD_REQUEST,
        )
        .await;
        assert!(rejected["error"]
            .as_str()
            .unwrap()
            .contains("refusing silent fork"));
    }
    for payload in [&listed, &detail, &digest, &preview] {
        let serialized = payload.to_string();
        for forbidden in ["QUJDRA==", "private-owner", "private-payload"] {
            assert!(
                !serialized.contains(forbidden),
                "{source} leaked {forbidden}"
            );
        }
    }
}

async fn check_snapshot_windows(app: &Router, home: &Path) {
    let path = format!("{ROOT}/claude-code/shared");
    let before = get(app, &path).await;
    assert_eq!(before["messages"].as_array().unwrap().len(), 1);
    // Simulate new native log records between reads, without invoking a runtime.
    let file = home.join(".claude/projects/test/shared.jsonl");
    let mut records = fs::read_to_string(&file).unwrap();
    for index in 1..=81 {
        let record = json!({"type":"assistant","sessionId":"shared",
            "message":{"content":format!("Reply {index}")}});
        records.push_str(&format!("{record}\n"));
    }
    fs::write(&file, &records).unwrap();
    for (mode, count) in [("recent", 20), ("full", 80)] {
        let page = get(app, &format!("{path}?mode={mode}")).await;
        assert_eq!(page["session"]["message_count"], 82);
        let turns = page["messages"].as_array().unwrap();
        assert_eq!(turns.len(), count);
        assert_eq!(turns[0]["text"], format!("Reply {}", 82 - count));
        assert_eq!(turns[count - 1]["text"], "Reply 81");
    }
    let digest = get(app, &format!("{path}?mode=digest")).await;
    let turns = digest["digest"]["recent_turns"].as_array().unwrap();
    assert_eq!(turns.len(), 6);
    assert_eq!(turns[0]["text"], "Reply 76");
    assert_eq!(turns[5]["text"], "Reply 81");
    assert_eq!(fs::read_to_string(file).unwrap(), records);
}

async fn check_committed_replay(app: Router, store: Arc<SqliteStore>) {
    let path = format!("{ROOT}/claude/shared/continue");
    let body = json!({"prompt":"Continue once","mode":"resume"});
    let submit = || request(&app, &path, Some(body.clone()), StatusCode::ACCEPTED);
    let (accepted, concurrent) = tokio::join!(submit(), submit());
    assert_ne!(
        accepted["replayed"].as_bool().unwrap(),
        concurrent["replayed"].as_bool().unwrap()
    );
    let sid = accepted["cuemesh_session"]["id"].as_str().unwrap();
    let rid = accepted["run"]["id"].as_str().unwrap();
    assert_eq!(concurrent["cuemesh_session"]["id"], sid);
    assert_eq!(concurrent["run"]["id"], rid);
    let events = format!("/api/v1/sessions/{sid}/events.json");
    let initial = get(&app, &events).await;
    let cursor = initial["next_after"].as_i64().unwrap();
    assert!(cursor >= 0);
    drop(app);
    drop(store);

    // A new router and a freshly opened SQLite store must agree on the receipt.
    let (app, store) = fixture().await;
    let replay = request(&app, &path, Some(body.clone()), StatusCode::ACCEPTED).await;
    assert_eq!(replay["replayed"], true);
    assert_eq!(replay["cuemesh_session"]["id"], sid);
    assert_eq!(replay["run"]["id"], rid);
    assert_eq!(
        replay["run_context"]["external_resume"]["source"],
        "claude-code"
    );
    assert_eq!(
        replay["run_context"]["external_resume"]["external_id"],
        "shared"
    );
    request(
        &app,
        &format!("{ROOT}/codex/shared/continue"),
        Some(body),
        StatusCode::CONFLICT,
    )
    .await;
    assert_eq!(store.list_sessions().await.unwrap().len(), 1);
    let tasks = store.list_tasks().await.unwrap();
    assert_eq!(tasks.len(), 1);
    assert_eq!(tasks[0].id, rid);
    assert_eq!(tasks[0].status, "queued");
    assert_eq!(get(&app, &events).await, initial);

    // A queued cancellation produces a new event without launching a client.
    let cancel = format!("/api/v1/runs/{rid}/cancel");
    let cancelled = request(&app, &cancel, Some(json!({})), StatusCode::OK).await;
    assert_eq!(cancelled["status"], "cancelled");
    let missed = get(&app, &format!("{events}?after={cursor}")).await;
    let next = missed["next_after"].as_i64().unwrap();
    assert!(next > cursor);
    let resumed = get(&app, &format!("{events}?after={next}")).await;
    assert_eq!(resumed["events"], json!([]));
    let complete = get(&app, &events).await;
    let mut joined = initial["events"].as_array().unwrap().clone();
    joined.extend_from_slice(missed["events"].as_array().unwrap());
    assert_eq!(complete["events"], json!(joined));
    check_sse_replay(&app, rid, cursor, &missed).await;
}

async fn check_sse_replay(app: &Router, rid: &str, cursor: i64, missed: &Value) {
    // The run stream closes when the cancelled run's remaining events drain.
    // Use a stale query cursor so ignoring Last-Event-ID would replay the queue.
    let request = Request::builder()
        .uri(format!("/api/v1/runs/{rid}/events?after=-1"))
        .header("authorization", "Bearer fixture-owner")
        .header("last-event-id", cursor)
        .body(Body::empty())
        .unwrap();
    let response = app.clone().oneshot(request).await.unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let bytes = timeout(
        Duration::from_secs(10),
        to_bytes(response.into_body(), 64 * 1024),
    )
    .await
    .expect("terminal run stream did not close")
    .unwrap();
    let stream = std::str::from_utf8(&bytes).unwrap();
    let ids: Vec<i64> = stream
        .lines()
        .filter_map(|line| line.strip_prefix("id:"))
        .map(|id| id.trim().parse().unwrap())
        .collect();
    let expected: Vec<i64> = missed["events"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|event| event["data"]["run_id"] == rid)
        .map(|event| event["seq"].as_i64().unwrap())
        .collect();
    assert!(!expected.is_empty());
    assert_eq!(ids, expected);
    assert!(stream.contains("prompt.cancelled"));
}
