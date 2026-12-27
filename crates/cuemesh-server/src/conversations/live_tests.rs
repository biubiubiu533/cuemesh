use super::*;
use axum::body::Body;
use cuemesh_core::Directory;
use cuemesh_core::SessionRecord;
use cuemesh_manifest::{ManifestSet, TeamManifest};
use cuemesh_persist::{SqliteStore, Store};
use std::sync::{
    atomic::{AtomicUsize, Ordering},
    Arc,
};
use tower::ServiceExt;

async fn fixture() -> AppState {
    fixture_with_store(SqliteStore::open_memory().unwrap()).await
}

async fn fixture_with_store(store: SqliteStore) -> AppState {
    let store = Arc::new(store);
    store.migrate().await.unwrap();
    store
        .upsert_session(&SessionRecord {
            id: "session".into(),
            agent_id: "agent".into(),
            status: "active".into(),
            created_at: now(),
            updated_at: now(),
            closed_at: None,
        })
        .await
        .unwrap();
    AppState::new(
        Directory::new(ManifestSet {
            team: TeamManifest::default(),
            files: vec![],
        }),
        store,
        "local",
        "127.0.0.1:7474",
        None,
    )
    .unwrap()
}

#[tokio::test(start_paused = true)]
async fn live_idle_sse_reads_once_then_wakes_on_commit_and_releases_on_disconnect() {
    let state = fixture().await;
    let topics = state.store.event_topics().unwrap();
    let reads = Arc::new(AtomicUsize::new(0));
    let counter = reads.clone();
    let mut stream = subscribe_with_reads(state.clone(), "session".into(), None, -1, move || {
        counter.fetch_add(1, Ordering::SeqCst);
    });
    assert!(tokio::time::timeout(Duration::from_secs(14), stream.next())
        .await
        .is_err());
    // The old 200 ms loop would have read the ledger about 70 times here.
    assert_eq!(reads.load(Ordering::SeqCst), 1);
    assert_eq!(topics.viewers(), 1);
    state
        .store
        .append_event(&EventRecord {
            id: "event".into(),
            session_id: "session".into(),
            seq: 0,
            event_type: "prompt.delta".into(),
            data: json!({"run_id": "run", "delta": "hello"}),
            created_at: now(),
        })
        .await
        .unwrap();
    // The 15 s reconciliation tick cannot satisfy this deadline.
    let event = tokio::time::timeout(Duration::from_millis(100), stream.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert_eq!(event.id, "event");
    assert_eq!(event.seq, 0);
    drop(stream);
    tokio::time::sleep(Duration::from_millis(1)).await;
    assert_eq!(topics.viewers(), 0);
    // Reconnect from the durable cursor without depending on a previous viewer.
    let mut replay = subscribe(state, "session".into(), None, -1);
    assert_eq!(replay.next().await.unwrap().unwrap().id, "event");
}

#[tokio::test(start_paused = true)]
async fn live_idle_tick_reconciles_an_independent_writer() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("live.db");
    let state = fixture_with_store(SqliteStore::open(&path).unwrap()).await;
    let external = SqliteStore::open(&path).unwrap();
    let mut stream = subscribe(state, "session".into(), None, -1);
    assert!(timeout(Duration::from_secs(1), stream.next())
        .await
        .is_err());
    external
        .append_event(&EventRecord {
            id: "external".into(),
            session_id: "session".into(),
            seq: 0,
            event_type: "session.imported".into(),
            data: json!({}),
            created_at: now(),
        })
        .await
        .unwrap();
    assert!(timeout(Duration::from_secs(13), stream.next())
        .await
        .is_err());
    let found = timeout(Duration::from_secs(2), stream.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert_eq!(found.id, "external");
    drop(stream);
    tokio::task::yield_now().await;
}

#[tokio::test(start_paused = true)]
async fn live_artifact_runtime_never_fans_out_to_other_subjects_or_catalog() {
    let state = fixture().await;
    let mut first = state.subscribe_artifact_runtime_events("one");
    let mut other = state.subscribe_artifact_runtime_events("two");
    let mut catalog = state.subscribe_artifact_events(None);
    state.broadcast_artifact_runtime_event("one", json!({"kind": "log"}));
    assert_eq!(first.recv().await.unwrap()["kind"], "log");
    assert!(
        tokio::time::timeout(Duration::from_millis(20), other.recv())
            .await
            .is_err()
    );
    assert!(
        tokio::time::timeout(Duration::from_millis(20), catalog.recv())
            .await
            .is_err()
    );
    state.broadcast_artifact_event(json!({"artifact_id": "two", "kind": "artifact_updated"}));
    assert_eq!(other.recv().await.unwrap()["kind"], "artifact_updated");
    assert_eq!(catalog.recv().await.unwrap()["kind"], "artifact_updated");
    assert!(
        tokio::time::timeout(Duration::from_millis(20), first.recv())
            .await
            .is_err()
    );
    drop((first, other, catalog));
    assert_eq!(state.artifact_topics.viewers(), 0);
}

async fn get(state: &AppState, path: &str) -> Response {
    router(state.clone())
        .oneshot(Request::get(path).body(Body::empty()).unwrap())
        .await
        .unwrap()
}

async fn next_frame(stream: &mut axum::body::BodyDataStream) -> String {
    let frame = timeout(Duration::from_secs(2), stream.next())
        .await
        .expect("missing SSE frame")
        .unwrap()
        .unwrap();
    String::from_utf8(frame.to_vec()).unwrap()
}

#[tokio::test]
async fn live_session_deltas_are_opt_in_and_apply_history_privacy() {
    let state = fixture().await;
    let mut message = message_record("session", "user", "hello password=fixture-private");
    message.context = Some(json!({"attrs":{"composer_text":"secret=fixture-private"}}));
    let saved = state.store.append_message(&message).await.unwrap();
    let history = images::publication::history(&state, "session", &[saved]).await;
    let large = message_record("session", "assistant", &"x".repeat(64 * 1024 + 1));
    state.store.append_message(&large).await.unwrap();
    for deltas in [true, false] {
        let path = format!("/api/v1/sessions/session/events?after=-1&message_deltas={deltas}");
        let response = get(&state, &path).await;
        assert_eq!(response.status(), StatusCode::OK);
        let mut stream = response.into_body().into_data_stream();
        let config = next_frame(&mut stream).await;
        assert!(config.contains("event: live.config"));
        assert!(config.contains("retry: 1000"));
        assert!(config.contains("\"keepalive_ms\":15000"));
        assert!(!config.contains("id: "));
        let event = next_frame(&mut stream).await;
        assert!(event.contains("event: message.created"));
        assert!(event.contains("id: 0"));
        assert!(!event.contains("fixture-private"));
        let data: Value = serde_json::from_str(
            event
                .lines()
                .find_map(|line| line.strip_prefix("data: "))
                .unwrap(),
        )
        .unwrap();
        assert_eq!(data["message_id"], message.id);
        if deltas {
            assert_eq!(data["message"], history[0]);
        } else {
            assert!(data.get("message").is_none());
        }
        let metadata = next_frame(&mut stream).await;
        assert!(metadata.contains(&large.id));
        assert!(!metadata.contains("\"message\":"));
    }
    let response = get(&state, "/api/v1/sessions/session/events.json?after=-1").await;
    let data = axum::body::to_bytes(response.into_body(), 4096)
        .await
        .unwrap();
    let page: Value = serde_json::from_slice(&data).unwrap();
    assert_eq!(page["events"][0]["data"]["message_id"], message.id);
    assert!(!page.to_string().contains("fixture-private"));
}

#[tokio::test]
async fn live_artifact_filter_cannot_fall_back_to_the_catalog() {
    let state = fixture().await;
    for id in ["", "bad%2Fid"] {
        let response = get(
            &state,
            &format!("/api/v1/artifacts/events?artifact_id={id}"),
        )
        .await;
        assert_eq!(response.status(), StatusCode::BAD_REQUEST);
    }
    let response = get(&state, "/api/v1/artifacts/events?artifact_id=one").await;
    assert_eq!(response.status(), StatusCode::OK);
    let mut stream = response.into_body().into_data_stream();
    assert!(next_frame(&mut stream).await.contains("event: live.config"));
    state.broadcast_artifact_runtime_event("two", json!({"kind":"unrelated"}));
    state.broadcast_artifact_runtime_event("one", json!({"kind":"room"}));
    assert!(next_frame(&mut stream).await.contains("\"kind\":\"room\""));
    drop(stream);
    assert_eq!(state.artifact_topics.viewers(), 0);
}

#[tokio::test(start_paused = true)]
async fn live_bridge_pacing_uses_bounded_peer_hints_and_skips_missed_ticks() {
    use crate::live_updates::{bridge_heartbeat, bridge_interval};
    for (ack, seconds) in [
        (json!({}), 30),
        (json!({"keepalive_ms":"bad"}), 30),
        (json!({"keepalive_ms":0}), 30),
        (json!({"keepalive_ms":1}), 5),
        (json!({"body":{"keepalive_ms":12000}}), 12),
        (json!({"keepalive_ms":90000}), 60),
    ] {
        assert_eq!(bridge_interval(&ack), Duration::from_secs(seconds));
    }
    let start = Instant::now();
    let mut heartbeat = bridge_heartbeat(Duration::from_secs(12));
    heartbeat.tick().await;
    assert_eq!(start.elapsed(), Duration::from_secs(12));
    tokio::time::advance(Duration::from_secs(50)).await;
    heartbeat.tick().await;
    assert!(timeout(Duration::from_secs(1), heartbeat.tick())
        .await
        .is_err());
}

#[tokio::test]
async fn live_lagged_wakes_drain_multiple_pages_in_order() {
    let state = fixture().await;
    let mut stream = subscribe(state.clone(), "session".into(), None, -1);
    // Stay on this task until both the wake buffer and one ledger page overflow.
    for seq in 0..260 {
        state
            .store
            .append_event(&EventRecord {
                id: format!("event-{seq}"),
                session_id: "session".into(),
                seq: 0,
                event_type: "prompt.delta".into(),
                data: json!({"run_id":"one","delta":"ok"}),
                created_at: now(),
            })
            .await
            .unwrap();
    }
    timeout(Duration::from_secs(3), async {
        for seq in 0..260 {
            assert_eq!(stream.next().await.unwrap().unwrap().seq, seq);
        }
    })
    .await
    .unwrap();
}

#[tokio::test(start_paused = true)]
async fn live_run_ignores_unrelated_commits_and_releases_idle_protocol_viewers() {
    let state = fixture().await;
    let at = now();
    let task: TaskRecord = serde_json::from_value(json!({
        "id":"watched", "session_id":"session", "agent_id":"agent", "source":"fixture",
        "kind":"prompt", "status":"queued", "prompt":"test", "attempts":0,
        "max_attempts":1, "run_after":at, "created_at":at, "updated_at":at
    }))
    .unwrap();
    state.store.enqueue_task(&task, None).await.unwrap();
    let cursor = state.store.event_cursor("session").await.unwrap();
    let reads = Arc::new(AtomicUsize::new(0));
    let counter = reads.clone();
    let mut stream = subscribe_with_reads(
        state.clone(),
        "session".into(),
        Some(task.id.clone()),
        cursor,
        move || {
            counter.fetch_add(1, Ordering::SeqCst);
        },
    );
    tokio::task::yield_now().await;
    let delta = |run| EventRecord {
        id: format!("delta-{run}"),
        session_id: "session".into(),
        seq: 0,
        event_type: "prompt.delta".into(),
        data: json!({"run_id":run,"delta":"ok"}),
        created_at: now(),
    };
    state.store.append_event(&delta("other")).await.unwrap();
    assert!(timeout(Duration::from_secs(2), stream.next())
        .await
        .is_err());
    assert_eq!(reads.load(Ordering::SeqCst), 1);
    state.store.append_event(&delta("watched")).await.unwrap();
    let item = timeout(Duration::from_secs(1), stream.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert_eq!(item.id, "delta-watched");
    drop(stream);
    let response = a2a_stream(state.clone(), task, item.seq);
    let mut body = response.into_body().into_data_stream();
    assert!(next_frame(&mut body).await.contains("status-update"));
    let topics = state.store.event_topics().unwrap();
    assert_eq!(topics.viewers(), 1);
    drop(body);
    tokio::time::sleep(Duration::from_millis(1)).await;
    assert_eq!(topics.viewers(), 0);
}
