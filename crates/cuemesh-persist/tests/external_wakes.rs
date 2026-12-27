//! Shared relational contract, plus SQLite races over independent connections.
use cuemesh_core::{ApprovalRecord, EventRecord, SessionRecord, TaskRecord};
use cuemesh_persist::{
    external_wakes::{
        BindingClaim, ExternalBinding, ExternalEvent, ExternalWakeStore, NewExternalBinding,
    },
    work::{EventSource, Workspace},
    PersistError, PostgresStore, SqliteStore, Store, REQUEST_CANCEL,
};
use serde_json::json;

const START: &str = "2020-01-01T00:00:00Z";
const END: &str = "2020-01-01T00:01:00Z";
const RUN: &str = "render-origin";
const SESSION: &str = "studio-session";

fn task(id: &str) -> TaskRecord {
    serde_json::from_value(json!({
        "id":id,"session_id":SESSION,"thread_id":"origin-lane","source":"web","kind":"prompt",
        "agent_id":"artist","prompt":"render","status":"queued","attempts":0,"max_attempts":1,
        "created_at":START,"updated_at":START,"run_after":START
    }))
    .unwrap()
}

fn wake(id: &str, item: &ExternalBinding) -> TaskRecord {
    let mut task = task(id);
    task.source = "handoff_wake".into();
    task.context = Some(json!({"kind":"other","app":"external_task",
        "attrs":{"external_binding_id":item.binding_id,"parent_run_id":item.run_id}}));
    task
}

fn binding(id: &str) -> NewExternalBinding {
    NewExternalBinding {
        binding_id: id.into(),
        claim: None,
        run_id: RUN.into(),
        source_id: "renderer".into(),
        external_id: "job-123".into(),
        terminal_events: vec!["render.stable".into(), "render.failed".into()],
    }
}

fn event(key: &str) -> ExternalEvent {
    ExternalEvent {
        event_key: key.into(),
        source_id: "renderer".into(),
        external_id: "job-123".into(),
        event_type: "render.stable".into(),
        digest: "digest".into(),
    }
}

async fn setup(db: &dyn Store) {
    db.migrate().await.unwrap();
    db.migrate().await.unwrap();
    db.save_workspace(&Workspace {
        id: "studio".into(),
        name: "Studio".into(),
    })
    .await
    .unwrap();
    for id in ["renderer", "other"] {
        db.create_event_source(&EventSource {
            id: id.into(),
            workspace_id: "studio".into(),
            secret_env: "CUEMESH_WEBHOOK_FIXTURE".into(),
            enabled: true,
        })
        .await
        .unwrap();
    }
    db.upsert_session(&SessionRecord {
        id: SESSION.into(),
        agent_id: "artist".into(),
        status: "open".into(),
        created_at: START.into(),
        updated_at: START.into(),
        closed_at: None,
    })
    .await
    .unwrap();
    db.enqueue_task(&task(RUN), None).await.unwrap();
}

async fn complete_origin(db: &dyn Store) {
    let mut task = db
        .claim_next_task(START, END, "owner")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(task.id, RUN);
    task.status = "completed".into();
    task.completed_at = Some(START.into());
    assert!(db.finish_claimed_task(&task, None, None).await.unwrap());
}

async fn contract(db: &dyn Store) {
    setup(db).await;
    let original = db.bind_external(binding("first")).await.unwrap();
    let mut retry = binding("ignored");
    retry.terminal_events.reverse();
    assert_eq!(db.bind_external(retry).await.unwrap(), original);
    let mut changed = binding("changed");
    changed.terminal_events.pop();
    assert!(matches!(
        db.bind_external(changed).await,
        Err(PersistError::Conflict(_))
    ));

    for unrelated in [
        ExternalEvent {
            event_type: "render.progress".into(),
            ..event("progress")
        },
        ExternalEvent {
            external_id: "job-124".into(),
            ..event("other-job")
        },
        ExternalEvent {
            source_id: "other".into(),
            ..event("e1")
        },
    ] {
        assert_eq!(db.receive_external_event(unrelated).await.unwrap(), 0);
    }
    assert_eq!(db.external_bindings(RUN).await.unwrap(), vec![original]);
    for _ in 0..2 {
        assert_eq!(db.receive_external_event(event("e1")).await.unwrap(), 1);
    }
    assert_eq!(
        db.receive_external_event(ExternalEvent {
            event_type: "render.failed".into(),
            ..event("e2")
        })
        .await
        .unwrap(),
        0
    );
    assert!(matches!(
        db.receive_external_event(ExternalEvent {
            digest: "different".into(),
            ..event("e1")
        })
        .await,
        Err(PersistError::Conflict(_))
    ));
    assert!(db.pending_external_wakes().await.unwrap().is_empty());
    complete_origin(db).await;
    let item = db.pending_external_wakes().await.unwrap().pop().unwrap();
    assert_eq!(item.event_type.as_deref(), Some("render.stable"));
    let report = wake("report-one", &item);

    // An approval arriving after preparation must block admission too.
    let mut approval = ApprovalRecord {
        id: "late".into(),
        session_id: Some(SESSION.into()),
        run_id: None,
        status: "pending".into(),
        summary: "review".into(),
        created_at: START.into(),
        decided_at: None,
        decided_by: None,
    };
    db.upsert_approval(&approval).await.unwrap();
    assert!(!db
        .admit_external_wake(&item, &report, "digest")
        .await
        .unwrap());
    assert!(db.get_task(&report.id).await.unwrap().is_none());
    approval.status = "denied".into();
    assert!(db.decide_pending_approval(&approval).await.unwrap());

    // Reject a stale snapshot, including after a new binding replaces it.
    assert!(matches!(
        db.unbind_external("other-run", "first", None).await,
        Err(PersistError::NotFound(_))
    ));
    db.unbind_external(RUN, "first", None).await.unwrap();
    db.bind_external(binding("second")).await.unwrap();
    assert!(!db
        .admit_external_wake(&item, &report, "digest")
        .await
        .unwrap());
    assert_eq!(db.receive_external_event(event("e1")).await.unwrap(), 1);
    assert!(
        db.pending_external_wakes().await.unwrap().is_empty(),
        "old receipt delivered to replacement"
    );
    assert_eq!(db.receive_external_event(event("e3")).await.unwrap(), 1);
    let item = db.pending_external_wakes().await.unwrap().pop().unwrap();
    let report = wake("report-two", &item);
    let mut wrong = report.clone();
    wrong.thread_id = Some("foreign".into());
    assert!(matches!(
        db.admit_external_wake(&item, &wrong, "digest").await,
        Err(PersistError::InvalidInput(_))
    ));
    assert!(db
        .admit_external_wake(&item, &report, "digest")
        .await
        .unwrap());
    assert!(!db
        .admit_external_wake(&item, &report, "digest")
        .await
        .unwrap());
    let link = db.run_parent(&report.id).await.unwrap().unwrap();
    assert_eq!(link.parent_run_id, RUN);
    assert_eq!(link.on_parent_cancel, REQUEST_CANCEL);
    assert_eq!(
        db.external_bindings(RUN).await.unwrap()[0]
            .wake_run_id
            .as_ref(),
        Some(&report.id)
    );
    for _ in 0..2 {
        db.unbind_external(RUN, "second", None).await.unwrap();
    }
    assert_eq!(
        db.get_task(&report.id).await.unwrap().unwrap().status,
        "cancelled"
    );
    assert!(db.external_bindings(RUN).await.unwrap().is_empty());
    assert!(db
        .claim_next_task(START, END, "worker")
        .await
        .unwrap()
        .is_none());

    // The third binding is revoked at the source between admission and claim.
    db.bind_external(binding("third")).await.unwrap();
    db.receive_external_event(event("e4")).await.unwrap();
    let item = db.pending_external_wakes().await.unwrap().pop().unwrap();
    let report = wake("report-three", &item);
    assert!(db
        .admit_external_wake(&item, &report, "digest")
        .await
        .unwrap());
    db.disable_event_source("studio", "renderer").await.unwrap();
    assert!(db
        .claim_next_task(START, END, "worker")
        .await
        .unwrap()
        .is_none());
    assert_eq!(
        db.get_task(&report.id).await.unwrap().unwrap().status,
        "cancelled"
    );
    assert!(matches!(
        db.bind_external(binding("invalid")).await,
        Err(PersistError::NotFound(_))
    ));
}

#[tokio::test]
async fn sqlite_external_wake_contract() {
    contract(&SqliteStore::open_memory().unwrap()).await;
}

#[tokio::test]
async fn sqlite_v4_upgrade_preserves_a_queued_origin_and_existing_source() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("v4.db");
    let db = SqliteStore::open(&path).unwrap();
    setup(&db).await;
    drop(db);
    rusqlite::Connection::open(&path)
        .unwrap()
        .execute_batch(
            "DROP TABLE external_bindings;
         DROP TABLE external_event_receipts;
         PRAGMA user_version=4;",
        )
        .unwrap();
    let upgraded = SqliteStore::open(&path).unwrap();
    upgraded.migrate().await.unwrap();
    upgraded.bind_external(binding("upgraded")).await.unwrap();
    assert_eq!(
        upgraded
            .receive_external_event(event("event"))
            .await
            .unwrap(),
        1
    );
    complete_origin(&upgraded).await;
    drop(upgraded);
    let reopened = SqliteStore::open(&path).unwrap();
    reopened.migrate().await.unwrap();
    assert_eq!(
        reopened.pending_external_wakes().await.unwrap()[0].binding_id,
        "upgraded"
    );
}

#[tokio::test]
async fn independent_bindings_drain_separately_and_recheck_late_approvals() {
    let db = SqliteStore::open_memory().unwrap();
    setup(&db).await;
    complete_origin(&db).await;
    for job in ["a", "b"] {
        db.bind_external(NewExternalBinding {
            external_id: job.into(),
            ..binding(job)
        })
        .await
        .unwrap();
        db.receive_external_event(ExternalEvent {
            external_id: job.into(),
            ..event(job)
        })
        .await
        .unwrap();
    }
    let mut ready = db.pending_external_wakes().await.unwrap();
    assert_eq!(ready.len(), 1);
    let first = ready.pop().unwrap();
    assert!(db
        .admit_external_wake(&first, &wake("first", &first), "a")
        .await
        .unwrap());
    assert!(db.pending_external_wakes().await.unwrap().is_empty());
    db.unbind_external(RUN, &first.binding_id, None)
        .await
        .unwrap();
    let other = db.pending_external_wakes().await.unwrap().pop().unwrap();
    assert_ne!(first.binding_id, other.binding_id);
    assert!(db
        .admit_external_wake(&other, &wake("second", &other), "b")
        .await
        .unwrap());
    let mut approval = ApprovalRecord {
        id: "after-admit".into(),
        session_id: Some(SESSION.into()),
        run_id: None,
        status: "pending".into(),
        summary: "Review".into(),
        created_at: START.into(),
        decided_at: None,
        decided_by: None,
    };
    db.upsert_approval(&approval).await.unwrap();
    assert!(db
        .claim_next_task(START, END, "worker")
        .await
        .unwrap()
        .is_none());
    assert_eq!(db.get_task("second").await.unwrap().unwrap().attempts, 0);
    approval.status = "denied".into();
    db.decide_pending_approval(&approval).await.unwrap();
    assert_eq!(
        db.claim_next_task(START, END, "worker")
            .await
            .unwrap()
            .unwrap()
            .id,
        "second"
    );
}

#[tokio::test]
async fn stale_mcp_writes_fail_under_the_admission_lock() {
    let db = SqliteStore::open_memory().unwrap();
    setup(&db).await;
    let active = db
        .claim_next_task(START, "2099-01-01T00:00:00Z", "owner")
        .await
        .unwrap()
        .unwrap();
    let claim = BindingClaim {
        run_id: RUN.into(),
        agent_id: active.agent_id,
        session_id: SESSION.into(),
        generation: active.lease_generation,
    };
    let request = NewExternalBinding {
        claim: Some(claim.clone()),
        ..binding("first")
    };
    db.bind_external(request.clone()).await.unwrap();
    let foreign = BindingClaim {
        run_id: "another-turn".into(),
        ..claim.clone()
    };
    assert!(matches!(
        db.unbind_external(RUN, "first", Some(foreign)).await,
        Err(PersistError::Conflict(_))
    ));
    let stale = BindingClaim {
        generation: claim.generation + 1,
        ..claim
    };
    let invalid = NewExternalBinding {
        claim: Some(stale.clone()),
        ..request
    };
    assert!(matches!(
        db.bind_external(invalid).await,
        Err(PersistError::Conflict(_))
    ));
    assert!(matches!(
        db.unbind_external(RUN, "first", Some(stale)).await,
        Err(PersistError::Conflict(_))
    ));
    assert_eq!(db.external_bindings(RUN).await.unwrap().len(), 1);
}

#[test]
#[ignore = "requires an isolated disposable PostgreSQL database"]
fn postgres_external_wake_contract() {
    let dsn = std::env::var("CUEMESH_TEST_POSTGRES_DSN").unwrap();
    // Keep the shared PostgreSQL suite's global feed and scheduler empty.
    let schema = format!("wake_{}", std::process::id());
    postgres::Client::connect(&dsn, postgres::NoTls)
        .unwrap()
        .batch_execute(&format!("CREATE SCHEMA {schema}"))
        .unwrap();
    let mut url = url::Url::parse(&dsn).unwrap();
    url.query_pairs_mut()
        .append_pair("options", &format!("-csearch_path={schema}"));
    futures_executor::block_on(async {
        let store = PostgresStore::open_with_pool_size(url.as_str(), 2)
            .await
            .unwrap();
        contract(&store).await;
    });
}

#[tokio::test]
async fn target_is_rechecked_after_admission_even_if_the_session_id_survives() {
    for change in [
        "closed",
        "agent",
        "deleted",
        "reset",
        "failed",
        "lost_marker",
    ] {
        let db = SqliteStore::open_memory().unwrap();
        setup(&db).await;
        complete_origin(&db).await;
        db.bind_external(binding("first")).await.unwrap();
        db.receive_external_event(event("e1")).await.unwrap();
        let item = db.pending_external_wakes().await.unwrap().pop().unwrap();
        let report = wake("wake", &item);
        assert!(db
            .admit_external_wake(&item, &report, "digest")
            .await
            .unwrap());
        match change {
            "lost_marker" => db
                .patch_task_context("wake", "attrs", &json!({}))
                .await
                .unwrap(),
            "deleted" => {
                db.replace_settings("session_threads", 0, json!({(SESSION):{"deleted":true}}))
                    .await
                    .unwrap();
            }
            "reset" => db
                .append_event(&EventRecord {
                    id: "reset".into(),
                    session_id: SESSION.into(),
                    event_type: "session.fresh_start".into(),
                    created_at: END.into(),
                    data: json!({}),
                    seq: 0,
                })
                .await
                .unwrap(),
            "failed" => {
                let mut parent = db.get_task(RUN).await.unwrap().unwrap();
                parent.status = "failed".into();
                db.upsert_task(&parent).await.unwrap();
            }
            _ => {
                let mut session = db.get_session(SESSION).await.unwrap().unwrap();
                if change == "closed" {
                    session.status = "closed".into();
                } else {
                    session.agent_id = "new-agent".into();
                }
                db.upsert_session(&session).await.unwrap();
            }
        }
        assert!(
            db.claim_next_task(START, END, "worker")
                .await
                .unwrap()
                .is_none(),
            "{change}"
        );
        assert_eq!(
            db.get_task("wake").await.unwrap().unwrap().status,
            "cancelled",
            "{change}"
        );
    }
}

#[test]
fn competing_dispatchers_commit_only_one_wake_and_one_lineage_link() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("races.db");
    let db = SqliteStore::open(&path).unwrap();
    let pending = futures_executor::block_on(async {
        setup(&db).await;
        complete_origin(&db).await;
        db.bind_external(binding("one")).await.unwrap();
        db.receive_external_event(event("result")).await.unwrap();
        db.pending_external_wakes().await.unwrap().pop().unwrap()
    });
    let barrier = std::sync::Barrier::new(2);
    std::thread::scope(|scope| {
        let dispatch = |id| {
            let peer = SqliteStore::open(&path).unwrap();
            let task = wake(id, &pending);
            barrier.wait();
            futures_executor::block_on(peer.admit_external_wake(&pending, &task, "digest")).unwrap()
        };
        let a = scope.spawn(move || dispatch("report-a"));
        let b = scope.spawn(move || dispatch("report-b"));
        assert_ne!(a.join().unwrap(), b.join().unwrap());
    });
    drop(db);
    let reopened = SqliteStore::open(&path).unwrap();
    futures_executor::block_on(async {
        assert_eq!(reopened.run_children(RUN).await.unwrap().len(), 1);
        assert!(reopened.pending_external_wakes().await.unwrap().is_empty());
        let report = reopened
            .claim_next_task(START, END, "worker")
            .await
            .unwrap()
            .unwrap();
        reopened.unbind_external(RUN, "one", None).await.unwrap();
        assert_eq!(
            reopened.get_task(&report.id).await.unwrap().unwrap().status,
            "running"
        );
    });
}

#[tokio::test]
async fn stopping_a_completed_origin_covers_both_sides_of_wake_admission() {
    for admitted in [false, true] {
        let db = SqliteStore::open_memory().unwrap();
        setup(&db).await;
        complete_origin(&db).await;
        db.bind_external(binding("waiting")).await.unwrap();
        db.receive_external_event(event("result")).await.unwrap();
        let item = db.pending_external_wakes().await.unwrap().pop().unwrap();
        let report = wake("wake", &item);
        if admitted {
            assert!(db
                .admit_external_wake(&item, &report, "digest")
                .await
                .unwrap());
        }
        db.cancel_task(RUN, END).await.unwrap();
        assert_eq!(db.get_task(RUN).await.unwrap().unwrap().status, "completed");
        assert!(!db
            .admit_external_wake(&item, &report, "digest")
            .await
            .unwrap());
        assert!(db.pending_external_wakes().await.unwrap().is_empty());
        if admitted {
            assert_eq!(
                db.get_task("wake").await.unwrap().unwrap().status,
                "cancelled"
            );
        } else {
            assert!(db.get_task("wake").await.unwrap().is_none());
        }
    }
}
