use super::*;
use crate::{turns, RelationalStore, Store};
use cuemesh_core::{EventRecord, MessageRecord, SessionRecord};
use serde_json::json;

#[tokio::test]
async fn live_topics_retain_release_and_isolate_viewers() {
    let topics = Topics::default();
    let mut first = topics.subscribe("one".into());
    let second = topics.subscribe("one".into());
    let mut other = topics.subscribe("two".into());
    assert_eq!(topics.viewers(), 3);
    topics.publish("one", 7);
    assert_eq!(first.recv().await.unwrap(), 7);
    assert!(other.receiver.try_recv().is_err());
    drop(first);
    assert_eq!(topics.viewers(), 2);
    drop(second);
    assert!(!topics.inner.lock().unwrap().entries.contains_key("one"));
    drop(other);
    topics.publish("unobserved", 9);
    assert!(topics.inner.lock().unwrap().entries.is_empty());
}

#[tokio::test]
async fn live_notifications_only_follow_commits_and_target_the_matching_run() {
    let store = RelationalStore::open_memory().unwrap();
    store.migrate().await.unwrap();
    store
        .upsert_session(&SessionRecord {
            id: "session".into(),
            agent_id: "agent".into(),
            status: "active".into(),
            created_at: "2026-01-01T00:00:00Z".into(),
            updated_at: "2026-01-01T00:00:00Z".into(),
            closed_at: None,
        })
        .await
        .unwrap();
    let topics = store.event_topics().unwrap();
    let mut session = topics.subscribe(event_topic("session", None));
    let mut run = topics.subscribe(event_topic("session", Some("run")));
    let mut other = topics.subscribe(event_topic("session", Some("other")));
    let event = EventRecord {
        id: "event".into(),
        session_id: "session".into(),
        seq: 0,
        event_type: "prompt.delta".into(),
        data: json!({"run_id": "run", "delta": "hello"}),
        created_at: "2026-01-01T00:00:00Z".into(),
    };
    {
        let connection = store.connection().unwrap();
        let transaction = connection.begin(true).unwrap();
        turns::write_event(&transaction, &event).unwrap();
        assert!(session.receiver.try_recv().is_err());
        // Dropping the transaction rolls it back and discards its notifications.
    }
    assert!(session.receiver.try_recv().is_err());
    {
        let connection = store.connection().unwrap();
        let transaction = connection.begin(true).unwrap();
        turns::write_event(&transaction, &event).unwrap();
        assert!(session.receiver.try_recv().is_err());
        transaction.commit().unwrap();
    }
    session.recv().await.unwrap();
    run.recv().await.unwrap();
    assert!(other.receiver.try_recv().is_err());
    assert_eq!(
        store
            .event_page("session", Some("run"), -1)
            .await
            .unwrap()
            .len(),
        1
    );
    assert!(store
        .event_page("session", Some("other"), -1)
        .await
        .unwrap()
        .is_empty());
    // A failed append cannot manufacture a wakeup.
    assert!(store.append_event(&event).await.is_err());
    assert!(session.receiver.try_recv().is_err());
}

#[test]
fn live_keepalive_backs_off_under_viewer_load() {
    let topics = Topics::<()>::default();
    let mut subscriptions = Vec::new();
    assert_eq!(topics.keepalive().as_secs(), 15);
    for _ in 0..256 {
        subscriptions.push(topics.subscribe("busy".into()));
    }
    assert_eq!(topics.keepalive().as_secs(), 60);
    subscriptions.truncate(64);
    assert_eq!(topics.keepalive().as_secs(), 30);
    subscriptions.clear();
    assert_eq!(topics.keepalive().as_secs(), 15);
}

async fn message_contract(store: &dyn Store) {
    store.migrate().await.unwrap();
    let session = SessionRecord {
        id: "live_session".into(),
        agent_id: "agent".into(),
        status: "active".into(),
        created_at: "2026-01-01T00:00:00Z".into(),
        updated_at: "2026-01-01T00:00:00Z".into(),
        closed_at: None,
    };
    store.upsert_session(&session).await.unwrap();
    let topics = store.event_topics().unwrap();
    let mut watcher = topics.subscribe(event_topic(&session.id, None));
    let message = MessageRecord {
        id: "live_message".into(),
        session_id: session.id.clone(),
        seq: 0,
        role: "user".into(),
        content: "private message text".into(),
        created_at: session.created_at.clone(),
        context: None,
    };
    store.append_message(&message).await.unwrap();
    watcher
        .receiver
        .try_recv()
        .expect("commit must wake the viewer");
    let page = store.event_page(&session.id, None, -1).await.unwrap();
    assert_eq!(page.len(), 1);
    assert_eq!(page[0].data["message_id"], message.id);
    assert!(!page[0].data.to_string().contains(&message.content));
    store.append_message(&message).await.unwrap();
    assert!(
        watcher.receiver.try_recv().is_err(),
        "idempotent replay must stay silent"
    );
}

#[tokio::test]
async fn live_message_wakes_without_copying_text_into_durable_events() {
    let store = RelationalStore::open_memory().unwrap();
    message_contract(&store).await;
}

#[tokio::test]
#[ignore = "requires a fresh disposable PostgreSQL database"]
async fn live_postgres_workers_share_notifications() {
    let dsn = std::env::var("CUEMESH_TEST_POSTGRES_DSN").unwrap();
    let store = crate::PostgresStore::open_with_pool_size(&dsn, 2)
        .await
        .unwrap();
    message_contract(&store).await;
}

#[tokio::test]
#[ignore = "requires a disposable non-bypass PostgreSQL schema"]
async fn postgres_shared_pool_isolates_account_wakes() {
    use cuemesh_core::platform::Principal;
    let dsn = std::env::var("CUEMESH_TEST_POSTGRES_DSN").unwrap();
    let pool = crate::PostgresStore::open_with_pool_size(&dsn, 1)
        .await
        .unwrap();
    pool.migrate().await.unwrap();
    let principal = |id: &str| Principal {
        subject_id: format!("account:{id}"),
        tenant_id: id.into(),
        ..Principal::local_owner()
    };
    let alice = pool.for_principal(&principal("live-a")).await.unwrap();
    let bob = pool.for_principal(&principal("live-b")).await.unwrap();
    for store in [&alice, &bob] {
        store.migrate().await.unwrap();
        store
            .upsert_session(&SessionRecord {
                id: "same".into(),
                agent_id: "maya".into(),
                status: "open".into(),
                created_at: "1".into(),
                updated_at: "1".into(),
                closed_at: None,
            })
            .await
            .unwrap();
    }
    let mut first = alice
        .event_topics()
        .unwrap()
        .subscribe(event_topic("same", None));
    let mut second = bob
        .event_topics()
        .unwrap()
        .subscribe(event_topic("same", None));
    let mut owner = pool
        .event_topics()
        .unwrap()
        .subscribe(event_topic("same", None));
    for store in [&alice, &bob] {
        store
            .append_event(&EventRecord {
                id: "shared-id".into(),
                session_id: "same".into(),
                seq: 0,
                event_type: "prompt.delta".into(),
                data: json!({"run_id":"one"}),
                created_at: "1".into(),
            })
            .await
            .unwrap();
        let (expected, other) = if std::ptr::eq(store, &alice) {
            (&mut first, &mut second)
        } else {
            (&mut second, &mut first)
        };
        expected.receiver.try_recv().unwrap();
        assert!(matches!(
            other.receiver.try_recv(),
            Err(broadcast::error::TryRecvError::Empty)
        ));
        assert!(matches!(
            owner.receiver.try_recv(),
            Err(broadcast::error::TryRecvError::Empty)
        ));
    }
}

#[tokio::test]
async fn live_join_during_a_write_observes_the_commit_without_waiting_on_the_writer() {
    let dir = tempfile::tempdir().unwrap();
    let store = RelationalStore::open(&dir.path().join("session.db")).unwrap();
    store.migrate().await.unwrap();
    store
        .upsert_session(&SessionRecord {
            id: "one".into(),
            agent_id: "agent".into(),
            status: "active".into(),
            created_at: "2026-01-01T00:00:00Z".into(),
            updated_at: "2026-01-01T00:00:00Z".into(),
            closed_at: None,
        })
        .await
        .unwrap();
    let mut watcher = {
        let writer = store.connection().unwrap();
        let tx = writer.begin(true).unwrap();
        turns::write_event(
            &tx,
            &EventRecord {
                id: "written".into(),
                session_id: "one".into(),
                seq: 0,
                event_type: "prompt.delta".into(),
                data: json!({"run_id":"first"}),
                created_at: "2026-01-01T00:00:00Z".into(),
            },
        )
        .unwrap();
        // A blocked reader must fail this test rather than deadlock the runner.
        let reader = store.clone();
        let (tx_ready, rx_ready) = std::sync::mpsc::channel();
        let worker = std::thread::spawn(move || {
            let topics = reader.event_topics().unwrap();
            let mut watcher = topics.subscribe(event_topic("one", None));
            let events =
                crate::read_events(&reader.read_connection().unwrap(), "one", None, -1, 128)
                    .unwrap();
            assert!(events.is_empty());
            assert!(watcher.receiver.try_recv().is_err());
            tx_ready.send(watcher).unwrap();
        });
        let watcher = rx_ready.recv_timeout(Duration::from_secs(5)).unwrap();
        worker.join().unwrap();
        tx.commit().unwrap();
        watcher
    };
    watcher.receiver.try_recv().unwrap();
    assert_eq!(
        store.event_page("one", None, -1).await.unwrap()[0].id,
        "written"
    );
}
