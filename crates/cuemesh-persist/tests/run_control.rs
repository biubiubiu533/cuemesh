//! The same contract runs against independent connections on both backends.
use cuemesh_core::{ApprovalRecord, SessionRecord, TaskRecord};
use cuemesh_persist::live::event_topic;
use cuemesh_persist::run_control::{Control, ControlStore, Effect, Question, TAKEN_OVER};
use cuemesh_persist::{
    now, PersistError, PostgresStore, SqliteStore, SteerInput, SteerStore, Store,
};
use serde_json::json;
use tokio::time::{timeout, Duration};

#[path = "run_control/import.rs"]
mod import;

const FUTURE: &str = "2099-01-01T00:00:00+00:00";

fn signal(kind: &'static str, key: &str) -> Control {
    Control {
        run_id: "run".into(),
        id: format!("control_{key}"),
        actor: "owner".into(),
        source: "test".into(),
        kind,
        key_hash: key.into(),
        fingerprint: format!("{kind}_{key}"),
        payload: json!({}),
        received_at: now(),
    }
}

async fn prepare(store: &dyn Store) -> TaskRecord {
    store.migrate().await.unwrap();
    let at = now();
    store
        .upsert_session(&SessionRecord {
            id: "session".into(),
            agent_id: "agent".into(),
            status: "open".into(),
            created_at: at.clone(),
            updated_at: at.clone(),
            closed_at: None,
        })
        .await
        .unwrap();
    let task: TaskRecord = serde_json::from_value(json!({
        "id":"run","session_id":"session","agent_id":"agent","kind":"prompt",
        "source":"test","prompt":"work","status":"queued","attempts":0,"max_attempts":1,
        "run_after":at,"created_at":at,"updated_at":at
    }))
    .unwrap();
    task
}

async fn seed(store: &dyn Store) {
    let task = prepare(store).await;
    store.enqueue_task(&task, None).await.unwrap();
}

fn steer() -> Effect {
    Effect::Steer {
        input: SteerInput {
            id: "input".into(),
            content: "note".into(),
            state: "queued".into(),
            fingerprint: Some("fingerprint".into()),
        },
        capability: json!("native"),
        reason: "waiting_for_step",
    }
}

fn question(id: &str) -> Question {
    Question {
        request_id: id.into(),
        run_id: "run".into(),
        session_id: "session".into(),
        attempt: 1,
        question: "Choose a region".into(),
        requested_schema: json!({"properties":{"region":{"type":"string"}}}),
        created_at: now(),
        expires_at: FUTURE.into(),
    }
}

async fn contract(first: &dyn Store, peer: &dyn Store) {
    seed(first).await;
    assert!(matches!(
        first
            .apply_control(signal("steer", "bad"), Effect::Cancel)
            .await,
        Err(PersistError::InvalidInput(_))
    ));
    let topics = first.event_topics().unwrap();
    let mut run = topics.subscribe(event_topic("session", Some("run")));
    let mut session = topics.subscribe(event_topic("session", None));
    let mut unrelated = topics.subscribe(event_topic("session", Some("other")));
    let hold = signal("takeover", "hold");
    let saved = first
        .apply_control(hold.clone(), Effect::Takeover)
        .await
        .unwrap();
    timeout(Duration::from_secs(2), run.recv())
        .await
        .unwrap()
        .unwrap();
    timeout(Duration::from_secs(2), session.recv())
        .await
        .unwrap()
        .unwrap();
    assert!(peer.taken_over("run").await.unwrap());
    let again = first
        .apply_control(hold.clone(), Effect::Takeover)
        .await
        .unwrap();
    assert!(again.replay);
    assert!(timeout(Duration::from_millis(20), run.recv())
        .await
        .is_err());
    assert!(timeout(Duration::from_millis(20), session.recv())
        .await
        .is_err());
    assert!(timeout(Duration::from_millis(20), unrelated.recv())
        .await
        .is_err());
    drop((run, session, unrelated));
    assert_eq!(topics.viewers(), 0);
    assert!(peer
        .claim_next_task(&now(), FUTURE, "worker")
        .await
        .unwrap()
        .is_none());
    let retry = peer.apply_control(hold, Effect::Takeover).await.unwrap();
    assert!(retry.replay);
    assert_eq!(retry.receipt, saved.receipt);
    assert!(matches!(
        first
            .apply_control(signal("cancel", "hold"), Effect::Cancel)
            .await,
        Err(PersistError::Conflict(_))
    ));
    peer.apply_control(signal("hand_back", "return"), Effect::HandBack)
        .await
        .unwrap();
    let task = first
        .claim_next_task(&now(), FUTURE, "worker")
        .await
        .unwrap()
        .unwrap();
    first
        .apply_control(signal("takeover", "running"), Effect::Takeover)
        .await
        .unwrap();
    let note = cuemesh_core::MessageRecord {
        id: "message".into(),
        session_id: "session".into(),
        role: "user".into(),
        content: "work".into(),
        seq: 0,
        created_at: now(),
        context: None,
    };
    assert!(matches!(
        peer.start_prompt_attempt(&task, &note).await,
        Err(PersistError::Conflict(TAKEN_OVER))
    ));
    first
        .apply_control(signal("steer", "adjust"), steer())
        .await
        .unwrap();
    let held = peer.control_page("run", 0, 100).await.unwrap();
    assert_eq!(held["deliveries"][0]["reason"], "taken_over");
    assert!(peer.reserve_input(&task).await.unwrap().is_none());
    assert!(peer.reserve_next_turn(&task, None).await.unwrap().is_none());
    assert!(!peer.runtime_ready(&task).await.unwrap());
    peer.apply_control(signal("hand_back", "resume"), Effect::HandBack)
        .await
        .unwrap();
    assert!(peer.runtime_ready(&task).await.unwrap());
    let resumed = first.control_page("run", 0, 100).await.unwrap();
    assert_eq!(resumed["deliveries"][0]["reason"], "waiting_for_step");
    assert_eq!(resumed["events"][3], held["events"][3]);
    assert!(first.start_prompt_attempt(&task, &note).await.unwrap());
    let input = first.reserve_input(&task).await.unwrap().unwrap();
    peer.resolve_input(&task, &input.id, true).await.unwrap();
    let mut stale = task.clone();
    stale.lease_generation += 1;
    assert!(first.ask_question(&stale, question("stale")).await.is_err());
    first.ask_question(&task, question("q1")).await.unwrap();
    // The form, parent notification, and rewind boundary must all identify
    // the same pending request before any client can answer it.
    let page = peer
        .inbox_page(cuemesh_persist::InboxFilter {
            limit: 100,
            ..Default::default()
        })
        .await
        .unwrap();
    assert!(page["items"].as_array().unwrap().iter().any(|item| {
        item["target"]["run_id"] == task.id
            && item["target"]["input_id"] == "q1"
            && item["pending"] == true
    }));
    let checkpoints = peer.task_checkpoints(&task.id, 0, 100).await.unwrap();
    assert!(checkpoints.checkpoints.iter().any(|cp| {
        cp.name == cuemesh_persist::task_checkpoints::Boundary::WaitingForInput && cp.step == "q1"
    }));
    let pending = peer.pending_questions(None, 10).await.unwrap();
    assert_eq!(pending.len(), 1);
    assert_eq!(
        pending[0].requested_schema["properties"]["region"]["type"],
        "string"
    );
    assert_eq!(
        peer.get_task("run")
            .await
            .unwrap()
            .unwrap()
            .waiting_reason
            .as_deref(),
        Some("waiting_for_input")
    );
    assert!(!peer.expire_question(&stale, "q1").await.unwrap());
    let answer = signal("answer", "answer1");
    let answered = peer
        .apply_control(
            answer.clone(),
            Effect::Answer {
                request_id: "q1".into(),
            },
        )
        .await
        .unwrap();
    assert_eq!(answered.receipt["outcome"], "answered");
    let page = first
        .inbox_page(cuemesh_persist::InboxFilter {
            limit: 100,
            ..Default::default()
        })
        .await
        .unwrap();
    assert!(!page["items"]
        .as_array()
        .unwrap()
        .iter()
        .any(|item| { item["target"]["input_id"] == "q1" && item["pending"] == true }));
    assert_eq!(
        first.control_receipt(&answer).await.unwrap().unwrap(),
        answered.receipt
    );
    assert!(!first.expire_question(&task, "q1").await.unwrap());
    assert!(first.pending_questions(None, 10).await.unwrap().is_empty());
    first.ask_question(&task, question("q2")).await.unwrap();
    let result = peer
        .apply_control(signal("cancel", "stop"), Effect::Cancel)
        .await
        .unwrap();
    assert_eq!(result.receipt["outcome"], "cancel_requested");
    assert!(first.pending_questions(None, 10).await.unwrap().is_empty());
    let page = first.control_page("run", 0, 100).await.unwrap();
    assert_eq!(page["events"].as_array().unwrap().len(), 7);
    assert_eq!(page["next_after"], 7);
    assert_eq!(page["events"][6], result.receipt);
    assert_eq!(page["deliveries"][0]["outcome"], "steered");
    assert!(peer.runtime_ready(&task).await.is_err());
    let stream = peer.list_events("session", -1).await.unwrap();
    let receipts = stream
        .iter()
        .filter(|e| e.event_type == "prompt.control")
        .map(|e| &e.data)
        .collect::<Vec<_>>();
    assert_eq!(json!(receipts), page["events"]);
    assert!(stream
        .iter()
        .any(|e| e.event_type == "prompt.input.resolved"
            && e.data["request_id"] == "q2"
            && e.data["outcome"] == "cancelled"));
}

#[tokio::test]
async fn dispatcher_preserves_the_request_summary_and_sender() {
    use cuemesh_core::platform::Principal;
    use cuemesh_persist::{
        quota::{Limits, Subject},
        user_tasks::{Intent, Registration, UserTaskStore},
    };
    let store = SqliteStore::open_memory().unwrap();
    let mut task = prepare(&store).await;
    task.thread_id = Some("session:lane:frontdesk_active".into());
    let registration = Registration {
        intent: Intent::New,
        summary: "Original request".into(),
        summary_supplied: true,
        target_id: None,
        target_alias: None,
        alias: None,
        call_id: None,
        source_digest: None,
    };
    store
        .admit_request(&task, None, &Default::default(), registration)
        .await
        .unwrap();
    let mut active = store
        .claim_next_task(&now(), FUTURE, "worker")
        .await
        .unwrap()
        .unwrap();
    let dispatcher = TaskRecord {
        id: "dispatcher".into(),
        thread_id: Some("session:lane:dispatcher".into()),
        ..task
    };
    let input = SteerInput {
        id: "coordinator".into(),
        content: "Generated lane snapshot".into(),
        state: "next_turn".into(),
        fingerprint: Some("coordinator".into()),
    };
    for sender in ["author", "retry"] {
        let subject = Subject::authenticated(&Principal {
            subject_id: sender.into(),
            ..Principal::local_owner()
        })
        .unwrap();
        let (target, delivery) = subject
            .scope(store.dispatch_message(
                &dispatcher,
                "dispatch:key",
                input.clone(),
                Some(&active.id),
            ))
            .await
            .unwrap();
        assert_eq!(target.id, active.id);
        assert_eq!(delivery.unwrap().id, input.id);
    }
    assert_eq!(
        store.user_task("ut_run").await.unwrap().task.summary,
        "Original request"
    );
    active.status = "completed".into();
    active.completed_at = Some(now());
    assert!(store
        .finish_claimed_task(&active, None, None)
        .await
        .unwrap());
    let (followup, subject) = store
        .claim_scheduled(
            &now(),
            FUTURE,
            "worker",
            &[],
            Some(Limits { tenant: 2, user: 1 }),
        )
        .await
        .unwrap()
        .unwrap();
    assert_eq!(followup.id, "run_steer_coordinator");
    assert_eq!(subject.as_str(), "author");
    let journal = store.user_task("ut_run").await.unwrap();
    assert_eq!(journal.task.summary, "Original request");
    assert_eq!(journal.runs.len(), 2);
}

#[tokio::test]
async fn sqlite_control_contract() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("controls.db");
    let open = || SqliteStore::open(&path).unwrap();
    contract(&open(), &open()).await;
    let fresh = open();
    fresh.migrate().await.unwrap();
    let replay = fresh
        .apply_control(signal("cancel", "stop"), Effect::Cancel)
        .await
        .unwrap();
    assert!(replay.replay);
    assert_eq!(replay.receipt["seq"], 7);
}

#[tokio::test]
async fn a_takeover_during_http_io_never_loses_the_providers_dispatch_fence() {
    let store = SqliteStore::open_memory().unwrap();
    seed(&store).await;
    let task = store
        .claim_next_task(&now(), FUTURE, "worker")
        .await
        .unwrap()
        .unwrap();
    let user = cuemesh_core::MessageRecord {
        id: "model-user".into(),
        session_id: "session".into(),
        role: "user".into(),
        content: "work".into(),
        seq: 0,
        created_at: now(),
        context: None,
    };
    assert!(store.prepare_prompt_attempt(&task, &user).await.unwrap());
    store
        .apply_control(signal("takeover", "held"), Effect::Takeover)
        .await
        .unwrap();
    assert!(!store.runtime_ready(&task).await.unwrap());
    assert!(store.record_sent_prompt(&task, &user).await.unwrap());
    assert!(!store.record_sent_prompt(&task, &user).await.unwrap());
    store.recover_running_tasks(FUTURE).await.unwrap();
    assert!(store
        .get_task("run")
        .await
        .unwrap()
        .unwrap()
        .needs_reconciliation());
}

#[tokio::test]
async fn recovery_fences_an_abandoned_question_and_preserves_its_audit_trail() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("abandoned.db");
    {
        let first = SqliteStore::open(&path).unwrap();
        seed(&first).await;
        let task = first
            .claim_next_task(&now(), FUTURE, "old-worker")
            .await
            .unwrap()
            .unwrap();
        let user = cuemesh_core::MessageRecord {
            id: "original".into(),
            session_id: "session".into(),
            role: "user".into(),
            content: "work".into(),
            seq: 0,
            created_at: now(),
            context: None,
        };
        assert!(first.start_prompt_attempt(&task, &user).await.unwrap());
        first.ask_question(&task, question("lost")).await.unwrap();
        first
            .apply_control(signal("takeover", "held"), Effect::Takeover)
            .await
            .unwrap();
    }
    let fresh = SqliteStore::open(&path).unwrap();
    fresh.migrate().await.unwrap();
    let view = fresh.control_page("run", 0, 10).await.unwrap();
    assert_eq!(view["taken_over"], true);
    assert_eq!(view["questions"][0]["request_id"], "lost");
    assert_eq!(fresh.recover_running_tasks(FUTURE).await.unwrap(), 1);
    let finished = fresh.get_task("run").await.unwrap().unwrap();
    assert!(finished.needs_reconciliation());
    assert!(finished.waiting_reason.is_none());
    assert!(!fresh.taken_over("run").await.unwrap());
    assert!(fresh.pending_questions(None, 10).await.unwrap().is_empty());
    let refused = fresh
        .apply_control(
            signal("answer", "late"),
            Effect::Answer {
                request_id: "lost".into(),
            },
        )
        .await
        .unwrap();
    assert_eq!(refused.receipt["reason"], "terminal_run");
    let events = fresh.list_events("session", -1).await.unwrap();
    assert!(events
        .iter()
        .any(|e| e.event_type == "prompt.input.resolved" && e.data["outcome"] == "interrupted"));
}

#[tokio::test]
async fn cancelled_run_notifies_viewers_once_and_only_after_both_events_commit() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("wakes.db");
    let store = SqliteStore::open(&path).unwrap();
    seed(&store).await;
    let topics = store.event_topics().unwrap();
    let mut run = topics.subscribe(event_topic("session", Some("run")));
    let mut session = topics.subscribe(event_topic("session", None));
    let cursor = store.event_cursor("session").await.unwrap();
    let raw = rusqlite::Connection::open(&path).unwrap();
    raw.execute_batch(
        "CREATE TRIGGER fail_stop BEFORE INSERT ON events
      WHEN NEW.event_type='prompt.cancelled'
      BEGIN SELECT RAISE(ABORT,'injected lifecycle failure'); END;",
    )
    .unwrap();
    let cancel = signal("cancel", "cancel-key");
    assert!(store
        .apply_control(cancel.clone(), Effect::Cancel)
        .await
        .is_err());
    assert!(timeout(Duration::from_millis(20), run.recv())
        .await
        .is_err());
    assert!(timeout(Duration::from_millis(20), session.recv())
        .await
        .is_err());
    assert!(store.control_receipt(&cancel).await.unwrap().is_none());
    assert_eq!(
        store.get_task("run").await.unwrap().unwrap().status,
        "queued"
    );
    assert_eq!(store.event_cursor("session").await.unwrap(), cursor);

    raw.execute_batch("DROP TRIGGER fail_stop").unwrap();
    let committed = store
        .apply_control(cancel.clone(), Effect::Cancel)
        .await
        .unwrap();
    timeout(Duration::from_secs(2), run.recv())
        .await
        .unwrap()
        .unwrap();
    timeout(Duration::from_secs(2), session.recv())
        .await
        .unwrap()
        .unwrap();
    let events = store
        .event_page("session", Some("run"), cursor)
        .await
        .unwrap();
    assert_eq!(events.len(), 2);
    assert_eq!(events[0].event_type, "prompt.control");
    assert_eq!(events[0].data, committed.receipt);
    assert_eq!(events[1].event_type, "prompt.cancelled");
    assert_eq!(
        store
            .apply_control(cancel, Effect::Cancel)
            .await
            .unwrap()
            .receipt,
        committed.receipt
    );
    assert!(timeout(Duration::from_millis(20), run.recv())
        .await
        .is_err());
    assert!(timeout(Duration::from_millis(20), session.recv())
        .await
        .is_err());
}

#[tokio::test]
async fn receipt_failure_rolls_back_steering_approval_and_cancellation() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("atomic.db");
    let store = SqliteStore::open(&path).unwrap();
    seed(&store).await;
    store
        .upsert_run(&cuemesh_core::RunRecord {
            id: "tool".into(),
            session_id: Some("session".into()),
            agent_id: "agent".into(),
            kind: "mcp-tool".into(),
            status: "running".into(),
            skill_id: None,
            server_id: None,
            tool: None,
            created_at: now(),
            updated_at: now(),
            finished_at: None,
        })
        .await
        .unwrap();
    let mut approval = ApprovalRecord {
        id: "approval".into(),
        session_id: Some("session".into()),
        run_id: Some("tool".into()),
        status: "pending".into(),
        summary: "Proceed?".into(),
        created_at: now(),
        decided_at: None,
        decided_by: None,
    };
    store.upsert_approval(&approval).await.unwrap();
    approval.status = "approved".into();
    let raw = rusqlite::Connection::open(&path).unwrap();
    raw.execute_batch("CREATE TRIGGER fail_control BEFORE INSERT ON run_controls BEGIN SELECT RAISE(ABORT,'injected'); END;").unwrap();
    for (kind, effect) in [
        ("steer", steer()),
        ("approval_decision", Effect::Approval(approval)),
        ("cancel", Effect::Cancel),
    ] {
        let mut event = signal(kind, "k");
        if kind == "approval_decision" {
            event.run_id = "tool".into();
        }
        let result = store.apply_control(event, effect).await;
        assert!(result
            .err()
            .is_some_and(|e| e.to_string().contains("injected")));
    }
    let peer = SqliteStore::open(&path).unwrap();
    assert!(peer.steer_input("run", "k").await.unwrap().is_none());
    assert_eq!(
        peer.get_approval("approval").await.unwrap().unwrap().status,
        "pending"
    );
    assert_eq!(
        peer.get_task("run").await.unwrap().unwrap().status,
        "queued"
    );
    assert_eq!(
        peer.control_page("run", 0, 5).await.unwrap()["events"],
        json!([])
    );
    assert!(!peer
        .list_events("session", -1)
        .await
        .unwrap()
        .iter()
        .any(|e| e.event_type == "prompt.cancelled"));
}

#[test]
#[ignore = "requires a disposable PostgreSQL database"]
fn postgres_control_contract() {
    let dsn = std::env::var("CUEMESH_TEST_POSTGRES_DSN").unwrap();
    let mut raw = postgres::Client::connect(&dsn, postgres::NoTls).unwrap();
    let schema = format!("control_{}", std::process::id());
    raw.batch_execute(&format!("CREATE SCHEMA {schema}"))
        .unwrap();
    let mut url = url::Url::parse(&dsn).unwrap();
    url.query_pairs_mut()
        .append_pair("options", &format!("-csearch_path={schema}"));
    tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .build()
        .unwrap()
        .block_on(async {
            let first = PostgresStore::open_with_pool_size(url.as_str(), 1)
                .await
                .unwrap();
            let second = PostgresStore::open_with_pool_size(url.as_str(), 1)
                .await
                .unwrap();
            contract(&first, &second).await;
        });
}
