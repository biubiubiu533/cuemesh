//! Exercise the same claim/dispatch/recovery paths against both relational stores.
use cuemesh_core::{platform::Principal, EventRecord, MessageRecord, SessionRecord, TaskRecord};
use cuemesh_persist::{
    deployment_key,
    quota::{Limits, Subject},
    task_checkpoints::{Boundary, CheckpointStore, RewindRequest, RuntimeBinding, HELD},
    user_tasks::{Intent, Registration},
    PersistError, PostgresStore, SqliteStore, Store, TenantStorage,
};
use serde_json::{json, Value};

const AT: &str = "2026-01-01T00:00:00Z";
const LATER: &str = "2026-01-01T00:00:01Z";
const END: &str = "2026-01-01T00:01:00Z";
const AFTER: &str = "2026-01-01T00:03:00Z";

fn actor(id: &str) -> Subject {
    Subject::authenticated(&Principal {
        subject_id: id.into(),
        ..Principal::local_owner()
    })
    .unwrap()
}

fn snapshots() -> Value {
    json!({"agent":{"deployment":"pinned","version":4}})
}

fn prompt(id: &str) -> TaskRecord {
    serde_json::from_value(json!({
        "id":id,"agent_id":"agent","session_id":"session","kind":"prompt","source":"api",
        "prompt":"carry out the task","status":"queued","attempts":0,"max_attempts":2,
        "run_after":AT,"created_at":AT,"updated_at":AT
    }))
    .unwrap()
}

async fn setup(db: &dyn Store) {
    db.migrate().await.unwrap();
    db.upsert_session(&SessionRecord {
        id: "session".into(),
        agent_id: "agent".into(),
        status: "open".into(),
        created_at: AT.into(),
        updated_at: AT.into(),
        closed_at: None,
    })
    .await
    .unwrap();
}

async fn claim(db: &dyn Store, at: &str) -> TaskRecord {
    db.claim_next_task(at, END, "worker")
        .await
        .unwrap()
        .unwrap()
}

fn binding() -> RuntimeBinding {
    RuntimeBinding {
        fingerprint: "runtime-a".into(),
        execution_node: json!({"kind":"local"}),
    }
}

fn request(task: &str, cp: &str, suffix: &str) -> RewindRequest {
    RewindRequest {
        task_id: task.into(),
        checkpoint_id: cp.into(),
        key_digest: suffix.into(),
        new_run_id: format!("rewind_{suffix}"),
        at: LATER.into(),
    }
}

fn message(task: &TaskRecord) -> MessageRecord {
    MessageRecord {
        id: format!("msg_{}_user", task.id),
        session_id: "session".into(),
        role: "user".into(),
        content: task.prompt.clone(),
        seq: 0,
        created_at: LATER.into(),
        context: None,
    }
}

fn progress(task: &TaskRecord, kind: &str, id: &str) -> EventRecord {
    EventRecord {
        id: id.into(),
        session_id: "session".into(),
        seq: 0,
        event_type: kind.into(),
        data: json!({"run_id":task.id,"attempt":1,"tool_id":"command","status":"done","detail":"private detail"}),
        created_at: LATER.into(),
    }
}

async fn running_prompt(db: &dyn Store) -> TaskRecord {
    let mut run = prompt("original");
    run.deployment_admission = Some(snapshots());
    actor("author")
        .scope(db.admit_request(
            &run,
            None,
            &Default::default(),
            Registration {
                intent: Intent::New,
                summary: "Checkpoint".into(),
                summary_supplied: true,
                target_id: None,
                target_alias: None,
                alias: None,
                call_id: None,
                source_digest: None,
            },
        ))
        .await
        .unwrap();
    let task = claim(db, AT).await;
    db.bind_checkpoint_runtime(&task, AT, binding())
        .await
        .unwrap();
    assert!(db
        .start_prompt_attempt(&task, &message(&task))
        .await
        .unwrap());
    task
}

async fn verify_prompt(db: &dyn Store) {
    setup(db).await;
    let mut old = running_prompt(db).await;
    for (kind, id) in [
        ("prompt.tool.started", "begin"),
        ("prompt.tool.completed", "confirmed"),
        ("prompt.input.requested", "question"),
        ("prompt.approval.requested", "approval"),
    ] {
        assert!(db
            .append_prompt_delta(&old, &progress(&old, kind, id))
            .await
            .unwrap());
    }
    let page = db.task_checkpoints(&old.id, 0, 3).await.unwrap();
    assert_eq!(page.current_attempt_id, old.id);
    assert_eq!(page.next_after, Some(3));
    assert_eq!(page.checkpoints[0].name, Boundary::BeforeSideEffect);
    assert_eq!(page.checkpoints[1].step, "command");
    assert_eq!(page.checkpoints[2].name, Boundary::StepCompleted);
    let rest = db.task_checkpoints(&old.id, 3, 3).await.unwrap();
    assert_eq!(rest.next_after, None);
    assert_eq!(rest.checkpoints[0].name, Boundary::WaitingForInput);
    let cp = &rest.checkpoints[1];
    assert_eq!(cp.name, Boundary::WaitingForApproval);
    assert_eq!(cp.receipts[0]["event_id"], "confirmed");
    assert_eq!(cp.session_position.as_ref().unwrap().prompt_seq, Some(0));
    assert!(!serde_json::to_string(cp)
        .unwrap()
        .contains("private detail"));
    let mut neighbor = prompt("neighbor");
    neighbor.run_after = "2027-01-01T00:00:00Z".into();
    db.enqueue_task(&neighbor, None).await.unwrap();
    assert!(matches!(
        db.rewind_task(request("neighbor", &cp.checkpoint_id, "foreign"))
            .await,
        Err(PersistError::NotFound(_))
    ));
    let cmd = request(&old.id, &cp.checkpoint_id, "first");
    let result = actor("reviewer")
        .scope(db.rewind_task(cmd.clone()))
        .await
        .unwrap();
    assert_eq!(result.previous_attempt_id, old.id);
    assert_eq!(result.status, HELD);
    let ledger = db
        .settings(&deployment_key(&result.attempt_id))
        .await
        .unwrap()
        .1;
    assert_eq!(ledger["snapshots"], snapshots());
    assert_eq!(ledger["attempts"], json!([]));
    let request_task = db.task_for_run(&result.attempt_id).await.unwrap().unwrap();
    assert_eq!(request_task.id, "ut_original");
    assert_eq!(request_task.blocker.as_deref(), Some(HELD));
    let held = db.user_task(&request_task.id).await.unwrap();
    assert!(held
        .runs
        .iter()
        .any(|run| run.run_id == result.attempt_id && run.needs_reconciliation));
    assert_eq!(result.reason.as_deref(), Some("unconfirmed_effect"));
    assert_eq!(db.rewind_task(cmd.clone()).await.unwrap(), result);
    assert!(matches!(
        db.rewind_task(request(
            &old.id,
            &page.checkpoints[0].checkpoint_id,
            "first"
        ))
        .await,
        Err(PersistError::Conflict(_))
    ));
    assert_eq!(
        db.get_task("neighbor").await.unwrap().unwrap().status,
        "queued"
    );
    assert_eq!(db.list_tasks().await.unwrap().len(), 3);
    let previous = db.get_task(&old.id).await.unwrap().unwrap();
    assert!(previous.needs_reconciliation());
    assert_eq!(previous.status, "cancelled");
    assert!(previous.lease_owner.is_none());
    assert!(!db.renew_task_lease(&old, LATER, AFTER).await.unwrap());
    assert!(!db
        .append_prompt_delta(&old, &progress(&old, "prompt.tool.completed", "late"))
        .await
        .unwrap());
    old.status = "completed".into();
    old.updated_at = LATER.into();
    old.completed_at = Some(LATER.into());
    assert!(!db.finish_claimed_task(&old, None, None).await.unwrap());
    assert_eq!(db.recover_running_tasks(AFTER).await.unwrap(), 0);
    assert!(db
        .claim_next_task(AFTER, AFTER, "worker")
        .await
        .unwrap()
        .is_none());
    assert!(db
        .reconcile_rewind(&result.attempt_id, "wrong", LATER)
        .await
        .is_err());
    let approved = db
        .reconcile_rewind(&result.attempt_id, &cp.checkpoint_id, LATER)
        .await
        .unwrap();
    assert_eq!(approved.status, "queued");
    assert!(!approved.needs_reconciliation);
    assert_eq!(
        approved,
        db.reconcile_rewind(&result.attempt_id, &cp.checkpoint_id, END)
            .await
            .unwrap()
    );
    let journal = db.user_task("ut_original").await.unwrap();
    assert_eq!(journal.runs.len(), 2);
    assert!(journal.runs.iter().all(|run| !run.needs_reconciliation));
    assert_eq!(journal.task.last_run_id, result.attempt_id);
    assert!(journal.task.blocker.is_none());
    for kind in ["rewind", "rewind_reconciled"] {
        assert_eq!(journal.history.iter().filter(|e| e.kind == kind).count(), 1);
    }
    let (replacement, subject) = db
        .claim_scheduled(
            LATER,
            END,
            "worker",
            &[],
            Some(Limits { tenant: 2, user: 1 }),
        )
        .await
        .unwrap()
        .unwrap();
    assert_eq!(subject.as_str(), "author");
    assert_eq!(replacement.deployment_admission, Some(snapshots()));
    assert_eq!(replacement.id, result.attempt_id);
    assert_eq!(replacement.attempts, 1);
    assert_eq!(
        db.run_parent(&replacement.id)
            .await
            .unwrap()
            .unwrap()
            .parent_run_id,
        old.id
    );
    let mut changed = binding();
    changed.execution_node = json!({"kind":"remote"});
    assert!(db
        .bind_checkpoint_runtime(&replacement, LATER, changed)
        .await
        .is_err());
    // A claim and even an explicit decision do not replace the runtime check.
    assert!(matches!(
        db.start_prompt_attempt(&replacement, &message(&replacement))
            .await,
        Err(PersistError::Conflict(_))
    ));
    assert_eq!(db.list_messages("session").await.unwrap().len(), 1);
    db.bind_checkpoint_runtime(&replacement, LATER, binding())
        .await
        .unwrap();
    assert!(db
        .start_prompt_attempt(&replacement, &message(&replacement))
        .await
        .unwrap());
    assert!(!db
        .start_prompt_attempt(&replacement, &message(&replacement))
        .await
        .unwrap());
    assert!(db
        .rewind_history(&replacement.id, "session")
        .await
        .unwrap()
        .is_empty());
    assert!(db.rewind_history(&replacement.id, "foreign").await.is_err());
    assert_eq!(db.recover_running_tasks(AFTER).await.unwrap(), 1);
    assert!(db
        .get_task(&replacement.id)
        .await
        .unwrap()
        .unwrap()
        .needs_reconciliation());
    assert_eq!(
        db.rewind_task(cmd).await.unwrap().attempt_id,
        replacement.id
    );
    let events = db.list_events("session", 0).await.unwrap();
    assert!(events.iter().any(|e| e.id == "confirmed"));
    assert!(!events.iter().any(|e| e.id == "late"));
    assert_eq!(
        events
            .iter()
            .filter(|e| e.event_type == "task.rewind_reconciled")
            .count(),
        1
    );
}

fn workflow() -> TaskRecord {
    let mut team = prompt("team");
    team.session_id = None;
    team.kind = "team".into();
    team.thread_id = Some(team.id.clone());
    team.context = Some(json!({"instance_id":"blender-a","workflow":{"steps":[
        {"id":"a","agent_id":"agent"},{"id":"b","agent_id":"agent"},{"id":"c","agent_id":"agent"}
    ]}}));
    team
}

fn state(results: Vec<Value>, active: bool) -> Value {
    json!({"results":results,"active":active,"child_run":null})
}

async fn verify_team(db: &dyn Store) {
    db.migrate().await.unwrap();
    db.enqueue_task(&workflow(), None).await.unwrap();
    let team = claim(db, AT).await;
    db.bind_checkpoint_runtime(&team, AT, binding())
        .await
        .unwrap();
    let first =
        json!({"id":"a","agent_id":"agent","request_id":"receipt-a","output":{"path":"retained"}});
    let second =
        json!({"id":"b","agent_id":"agent","request_id":"receipt-b","output":{"path":"discarded"}});
    let snapshots = [
        state(vec![], true),
        state(vec![first.clone()], false),
        state(vec![first.clone()], true),
        state(vec![first.clone(), second.clone()], false),
        state(vec![first.clone(), second], true),
    ];
    for (rev, snapshot) in snapshots.iter().enumerate() {
        db.checkpoint_team_task(&team, AT, rev as i64, snapshot.clone())
            .await
            .unwrap();
    }
    let page = db.task_checkpoints("team", 0, 20).await.unwrap();
    assert_eq!(page.checkpoints.len(), 5);
    let cp = &page.checkpoints[1];
    assert_eq!(cp.name, Boundary::StepCompleted);
    assert_eq!(cp.step, "a");
    assert_eq!(cp.created_at, AT);
    assert_eq!(cp.receipts.len(), 1);
    assert_eq!(cp.receipts[0]["request_id"], "receipt-a");
    assert_eq!(
        cp.workspace_ref.as_ref().unwrap()["instance_id"],
        "blender-a"
    );
    assert!(!serde_json::to_string(&page).unwrap().contains("retained"));
    let result = db
        .rewind_task(request("team", &cp.checkpoint_id, "team"))
        .await
        .unwrap();
    assert_eq!(result.status, HELD);
    assert_eq!(
        db.settings("team-run:team").await.unwrap(),
        (5, snapshots[4].clone())
    );
    assert_eq!(
        db.settings("team-run:rewind_team").await.unwrap(),
        (1, snapshots[1].clone())
    );
    assert!(db
        .checkpoint_team_task(&team, LATER, 5, state(vec![], false))
        .await
        .is_err());
    assert!(db
        .claim_next_task(LATER, END, "worker")
        .await
        .unwrap()
        .is_none());
    db.reconcile_rewind(&result.attempt_id, &cp.checkpoint_id, LATER)
        .await
        .unwrap();
    let next = claim(db, LATER).await;
    assert_eq!(next.id, result.attempt_id);
    db.bind_checkpoint_runtime(&next, LATER, binding())
        .await
        .unwrap();
    db.checkpoint_team_task(&next, LATER, 1, state(vec![first], true))
        .await
        .unwrap();
    let after = db.task_checkpoints("team", 5, 10).await.unwrap();
    assert_eq!(after.current_attempt_id, next.id);
    assert_eq!(after.checkpoints[0].step, "b");
    assert_eq!(after.checkpoints[0].receipts, cp.receipts);
}

#[tokio::test]
async fn sqlite_rewind_fences_stale_workers_and_preserves_receipts() {
    verify_prompt(&SqliteStore::open_memory().unwrap()).await;
}

#[tokio::test]
async fn sqlite_team_restores_only_the_selected_prefix() {
    verify_team(&SqliteStore::open_memory().unwrap()).await;
}

async fn held_team(db: &dyn Store) -> RewindRequest {
    db.migrate().await.unwrap();
    let mut task = workflow();
    task.deployment_admission = Some(snapshots());
    actor("author")
        .scope(db.enqueue_task(&task, None))
        .await
        .unwrap();
    let team = claim(db, AT).await;
    db.bind_checkpoint_runtime(&team, AT, binding())
        .await
        .unwrap();
    let step = json!({"id":"a","agent_id":"agent","request_id":"receipt-a","output":"kept"});
    for (revision, active) in [(0, false), (1, true)] {
        db.checkpoint_team_task(&team, AT, revision, state(vec![step.clone()], active))
            .await
            .unwrap();
    }
    let cp = &db
        .task_checkpoints("team", 0, 20)
        .await
        .unwrap()
        .checkpoints[0];
    let cmd = request("team", &cp.checkpoint_id, "held");
    let held = actor("reviewer")
        .scope(db.rewind_task(cmd.clone()))
        .await
        .unwrap();
    assert_eq!(held.status, HELD);
    cmd
}

async fn resume_team(db: &dyn Store, cmd: RewindRequest) {
    let saved = db.rewind_task(cmd.clone()).await.unwrap();
    assert_eq!(saved.status, HELD);
    assert_eq!(
        db.settings("team-run:rewind_held").await.unwrap().1["results"][0]["output"],
        "kept"
    );
    db.reconcile_rewind(&saved.attempt_id, &cmd.checkpoint_id, LATER)
        .await
        .unwrap();
    let (next, subject) = db
        .claim_scheduled(
            LATER,
            END,
            "replacement",
            &[],
            Some(Limits { tenant: 1, user: 1 }),
        )
        .await
        .unwrap()
        .unwrap();
    assert_eq!(subject.as_str(), "author");
    assert_eq!(next.deployment_admission, Some(snapshots()));
    assert_eq!(next.id, saved.attempt_id);
    assert_eq!(
        db.settings(&deployment_key(&next.id)).await.unwrap().1["attempts"]
            .as_array()
            .unwrap()
            .len(),
        1
    );
    // Rewind to the same first step after release with no new side effects.
    // The selected source is still the initial attempt.
    let cmd = request("team", &cmd.checkpoint_id, "again");
    let reviewer = Subject::authenticated(&Principal {
        tenant_id: "team".into(),
        subject_id: "reviewer".into(),
        ..Principal::local_owner()
    })
    .unwrap();
    let again = reviewer.scope(db.rewind_task(cmd)).await.unwrap();
    assert_eq!(
        db.settings(&deployment_key(&again.attempt_id))
            .await
            .unwrap()
            .1["snapshots"],
        snapshots()
    );
}

#[tokio::test]
async fn sqlite_rewind_preserves_origin_admission() {
    let db = SqliteStore::open_memory().unwrap();
    let command = held_team(&db).await;
    resume_team(&db, command).await;
}

#[tokio::test]
#[ignore = "requires a fresh disposable non-bypass PostgreSQL schema"]
async fn postgres_import_keeps_held_team_receipts() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("team.db");
    let source = SqliteStore::open(&path).unwrap();
    let command = held_team(&source).await;
    drop(source);
    let dsn = std::env::var("CUEMESH_TEST_POSTGRES_DSN").unwrap();
    let root = PostgresStore::open_with_pool_size(&dsn, 1).await.unwrap();
    root.validate_role().unwrap();
    root.migrate().await.unwrap();
    let db = root
        .for_principal(&Principal {
            tenant_id: "team".into(),
            ..Principal::local_owner()
        })
        .await
        .unwrap();
    let report = db.import_sqlite(&path).await.unwrap();
    assert_eq!(report.tables["task_rewinds"], 1);
    assert_eq!(report.tables["task_step_receipts"], 2);
    assert_eq!(report.tables["task_checkpoint_bindings"], 1);
    assert!(root.task_checkpoints("team", 0, 10).await.is_err());
    resume_team(&db, command).await;
}

#[test]
#[ignore = "requires a disposable PostgreSQL database"]
fn postgres_checkpoint_rewind_and_reconciliation() {
    let dsn = std::env::var("CUEMESH_TEST_POSTGRES_DSN").unwrap();
    // A claim can consume any eligible run in its schema. The shared
    // PostgreSQL suite also exercises independent recovery queues.
    let mut admin = postgres::Client::connect(&dsn, postgres::NoTls).unwrap();
    let schema = format!("checkpoint_contract_{}", std::process::id());
    admin
        .batch_execute(&format!("CREATE SCHEMA {schema}"))
        .unwrap();
    let mut scoped = url::Url::parse(&dsn).unwrap();
    scoped
        .query_pairs_mut()
        .append_pair("options", &format!("-csearch_path={schema}"));
    futures_executor::block_on(async {
        let db = PostgresStore::open(scoped.as_str()).await.unwrap();
        verify_prompt(&db).await;
        verify_team(&db).await;
    });
    admin
        .batch_execute(&format!("DROP SCHEMA {schema} CASCADE"))
        .unwrap();
}

#[tokio::test]
async fn recovery_never_approves_a_held_attempt_and_cancellation_is_final() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("restart.sqlite");
    let db = SqliteStore::open(&path).unwrap();
    setup(&db).await;
    let old = running_prompt(&db).await;
    let cp = db
        .task_checkpoints(&old.id, 0, 1)
        .await
        .unwrap()
        .checkpoints
        .remove(0);
    let cmd = request(&old.id, &cp.checkpoint_id, "restart");
    let result = db.rewind_task(cmd.clone()).await.unwrap();
    drop(db);
    let db = SqliteStore::open(&path).unwrap();
    db.migrate().await.unwrap();
    assert_eq!(db.recover_running_tasks(AFTER).await.unwrap(), 0);
    assert_eq!(db.rewind_task(cmd).await.unwrap(), result);
    db.acknowledge_uncertain("session", &old.id, "Verified the previous request")
        .await
        .unwrap();
    assert!(db
        .claim_next_task(AFTER, AFTER, "worker")
        .await
        .unwrap()
        .is_none());
    assert_eq!(
        db.cancel_task(&result.attempt_id, AFTER)
            .await
            .unwrap()
            .unwrap()
            .status,
        "cancelled"
    );
    assert!(db
        .reconcile_rewind(&result.attempt_id, &cp.checkpoint_id, AFTER)
        .await
        .is_err());
    assert!(db
        .claim_next_task(AFTER, AFTER, "worker")
        .await
        .unwrap()
        .is_none());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn simultaneous_rewind_requests_have_one_commit_and_one_lease() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("concurrent.sqlite");
    let db = SqliteStore::open(&path).unwrap();
    db.migrate().await.unwrap();
    let mut original = workflow();
    original.deployment_admission = Some(snapshots());
    actor("author")
        .scope(db.enqueue_task(&original, None))
        .await
        .unwrap();
    let old = claim(&db, AT).await;
    db.bind_checkpoint_runtime(&old, AT, binding())
        .await
        .unwrap();
    let first =
        json!({"id":"a","agent_id":"agent","request_id":"receipt","output":{"name":"retained"}});
    db.checkpoint_team_task(&old, AT, 0, state(vec![first], false))
        .await
        .unwrap();
    let cp = db
        .task_checkpoints(&old.id, 0, 1)
        .await
        .unwrap()
        .checkpoints
        .remove(0);
    let barrier = std::sync::Arc::new(tokio::sync::Barrier::new(2));
    let race = |id: &str| {
        let peer = SqliteStore::open(&path).unwrap();
        let mut cmd = request(&old.id, &cp.checkpoint_id, "same-key");
        cmd.new_run_id = format!("rewind_{id}");
        let barrier = barrier.clone();
        tokio::spawn(async move {
            barrier.wait().await;
            peer.rewind_task(cmd).await.unwrap()
        })
    };
    let (a, b) = tokio::join!(race("left"), race("right"));
    let receipt = a.unwrap();
    assert_eq!(receipt, b.unwrap());
    assert_eq!(receipt.status, "queued");
    assert!(receipt.reason.is_none());
    assert_eq!(db.list_tasks().await.unwrap().len(), 2);
    let (claimed, subject) = db
        .claim_scheduled(
            LATER,
            END,
            "worker",
            &[],
            Some(Limits { tenant: 1, user: 1 }),
        )
        .await
        .unwrap()
        .unwrap();
    assert_eq!(claimed.id, receipt.attempt_id);
    assert_eq!(subject.as_str(), "author");
    assert_eq!(claimed.deployment_admission, Some(snapshots()));
    assert!(db
        .claim_next_task(LATER, END, "second")
        .await
        .unwrap()
        .is_none());
}

#[tokio::test]
async fn failed_reconstruction_rolls_back_cancellation_and_the_key() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("rollback.sqlite");
    let db = SqliteStore::open(&path).unwrap();
    db.migrate().await.unwrap();
    db.enqueue_task(&workflow(), None).await.unwrap();
    let old = claim(&db, AT).await;
    let first =
        json!({"id":"a","agent_id":"agent","request_id":"receipt","output":{"name":"saved"}});
    db.checkpoint_team_task(&old, AT, 0, state(vec![first.clone()], false))
        .await
        .unwrap();
    let cp = db
        .task_checkpoints(&old.id, 0, 1)
        .await
        .unwrap()
        .checkpoints
        .remove(0);
    let cmd = request(&old.id, &cp.checkpoint_id, "rollback");
    let raw = rusqlite::Connection::open(&path).unwrap();
    raw.execute("DELETE FROM task_step_receipts WHERE run_id='team'", [])
        .unwrap();
    assert!(matches!(
        db.rewind_task(cmd.clone()).await,
        Err(PersistError::Conflict(_))
    ));
    assert_eq!(
        db.get_task(&old.id).await.unwrap().unwrap().status,
        "running"
    );
    assert!(db.get_task(&cmd.new_run_id).await.unwrap().is_none());
    assert!(db.renew_task_lease(&old, LATER, AFTER).await.unwrap());
    raw.execute(
        "INSERT INTO task_step_receipts(run_id,step_index,result_json) VALUES('team',0,?1)",
        [first.to_string()],
    )
    .unwrap();
    assert_eq!(db.rewind_task(cmd).await.unwrap().status, "queued");
}

#[tokio::test]
async fn explicit_rewind_does_not_reset_the_original_goal_budget() {
    let db = SqliteStore::open_memory().unwrap();
    setup(&db).await;
    let admission = cuemesh_persist::Admission {
        goal: Some((
            "one dispatch".into(),
            cuemesh_persist::GoalLimits {
                max_runs: Some(1),
                ..Default::default()
            },
        )),
        parent: None,
    };
    db.admit_task(&prompt("goal"), None, &admission)
        .await
        .unwrap();
    let first = claim(&db, AT).await;
    db.bind_checkpoint_runtime(&first, AT, binding())
        .await
        .unwrap();
    db.start_prompt_attempt(&first, &message(&first))
        .await
        .unwrap();
    let cp = db
        .task_checkpoints(&first.id, 0, 1)
        .await
        .unwrap()
        .checkpoints
        .remove(0);
    let next = db
        .rewind_task(request(&first.id, &cp.checkpoint_id, "budget"))
        .await
        .unwrap();
    db.reconcile_rewind(&next.attempt_id, &cp.checkpoint_id, LATER)
        .await
        .unwrap();
    assert!(db
        .claim_next_task(LATER, END, "worker")
        .await
        .unwrap()
        .is_none());
    let stopped = db.get_task(&next.attempt_id).await.unwrap().unwrap();
    assert_eq!(stopped.status, "cancelled");
    assert_eq!(stopped.last_error.as_deref(), Some("goal_limit:max_runs"));
}

#[tokio::test]
async fn a_session_reset_cannot_resurrect_pre_reset_input() {
    let db = SqliteStore::open_memory().unwrap();
    setup(&db).await;
    let original = running_prompt(&db).await;
    let cp = db
        .task_checkpoints(&original.id, 0, 1)
        .await
        .unwrap()
        .checkpoints
        .remove(0);
    db.append_event(&progress(&original, "session.fresh_start", "reset"))
        .await
        .unwrap();
    assert!(matches!(
        db.rewind_task(request(&original.id, &cp.checkpoint_id, "after-reset"))
            .await,
        Err(PersistError::Conflict(_))
    ));
    assert_eq!(db.list_tasks().await.unwrap().len(), 1);
    assert!(db.renew_task_lease(&original, LATER, END).await.unwrap());
}

#[tokio::test]
async fn a_new_team_lease_cannot_reuse_the_previous_claims_validation() {
    let db = SqliteStore::open_memory().unwrap();
    db.migrate().await.unwrap();
    db.enqueue_task(&workflow(), None).await.unwrap();
    let first = claim(&db, AT).await;
    db.bind_checkpoint_runtime(&first, AT, binding())
        .await
        .unwrap();
    let result = json!({"id":"a","agent_id":"agent","request_id":"receipt","output":{}});
    db.checkpoint_team_task(&first, AT, 0, state(vec![result.clone()], false))
        .await
        .unwrap();
    let cp = db
        .task_checkpoints(&first.id, 0, 1)
        .await
        .unwrap()
        .checkpoints
        .remove(0);
    let next = db
        .rewind_task(request(&first.id, &cp.checkpoint_id, "deferred"))
        .await
        .unwrap();
    let claimed = claim(&db, LATER).await;
    assert_eq!(claimed.id, next.attempt_id);
    db.bind_checkpoint_runtime(&claimed, LATER, binding())
        .await
        .unwrap();
    assert!(db.defer_team_task(&claimed, LATER, LATER).await.unwrap());
    let resumed = claim(&db, LATER).await;
    assert_ne!(resumed.lease_generation, claimed.lease_generation);
    assert_eq!(resumed.attempts, claimed.attempts);
    let reserve = state(vec![result], true);
    assert!(matches!(
        db.checkpoint_team_task(&resumed, LATER, 1, reserve.clone())
            .await,
        Err(PersistError::Conflict(_))
    ));
    db.bind_checkpoint_runtime(&resumed, LATER, binding())
        .await
        .unwrap();
    db.checkpoint_team_task(&resumed, LATER, 1, reserve)
        .await
        .unwrap();
}
