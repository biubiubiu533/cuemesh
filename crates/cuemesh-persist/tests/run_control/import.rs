//! A provider is waiting for input during an offline database move. Replaying
//! the same user commands must neither notify twice nor charge the importer.
use super::*;
use cuemesh_core::{platform::Principal, MessageRecord};
use cuemesh_persist::{
    deployment_key,
    quota::{Limits, Resource, Subject},
    task_checkpoints::{CheckpointStore, RuntimeBinding},
    user_tasks::{
        ActionChange, ActionState, ControlEvent, ControlStep, Intent, NewAction, Registration,
        RunClaim, UserTaskStore,
    },
    InboxFilter, SyncRole, TenantStorage,
};

fn actor(account: &str, id: &str) -> Principal {
    Principal {
        tenant_id: account.into(),
        subject_id: id.into(),
        ..Principal::local_owner()
    }
}

fn voice() -> ControlEvent {
    ControlEvent {
        session_id: "session".into(),
        call_id: "call".into(),
        event_id: "model-choice".into(),
        digest: "choice".into(),
    }
}

const LIMITS: Limits = Limits { tenant: 2, user: 1 };

async fn start(db: &dyn Store, owner: Subject, editor: Subject) -> TaskRecord {
    db.migrate().await.unwrap();
    db.set_sync_role(SyncRole::Node, Some("https://hub.invalid"))
        .await
        .unwrap();
    let mut run = prepare(db).await;
    run.deployment_admission = Some(json!({"agent":{"revision":42}}));
    run.options_json = Some(json!({"notification":"silent"}).to_string());
    db.connect_call("session", "call").await.unwrap();
    db.voice_control(voice(), ControlStep::Reserve)
        .await
        .unwrap();
    db.voice_control(
        voice(),
        ControlStep::Finish(json!({
            "accepted":true, "control":"model", "model":"fixture", "modelRevision":7,
            "text":"private choice"
        })),
    )
    .await
    .unwrap();
    let registration = Registration {
        intent: Intent::New,
        summary: "Review".into(),
        summary_supplied: true,
        target_id: None,
        target_alias: None,
        alias: Some("draft".into()),
        call_id: Some("call".into()),
        source_digest: Some("digest".into()),
    };
    assert!(
        owner
            .clone()
            .scope(db.admit_request(
                &run,
                Some(("voice", "fingerprint")),
                &Default::default(),
                registration
            ))
            .await
            .unwrap()
            .1
    );
    assert!(db
        .admit_quota(&owner, Resource::Request, LIMITS, 60)
        .await
        .unwrap()
        .is_none());
    let (run, subject) = db
        .claim_scheduled(&now(), FUTURE, "worker", &[], Some(LIMITS))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(subject.as_str(), owner.as_str());
    db.bind_checkpoint_runtime(
        &run,
        &now(),
        RuntimeBinding {
            fingerprint: "runtime".into(),
            execution_node: json!({"kind":"local"}),
        },
    )
    .await
    .unwrap();
    let input = MessageRecord {
        id: "input-message".into(),
        session_id: "session".into(),
        role: "user".into(),
        content: run.prompt.clone(),
        context: None,
        seq: 0,
        created_at: now(),
    };
    assert!(db.start_prompt_attempt(&run, &input).await.unwrap());
    let (action, created) = db
        .reserve_action(NewAction {
            id: "action".into(),
            task_id: "ut_run".into(),
            actor: RunClaim {
                run_id: run.id.clone(),
                lease_generation: run.lease_generation,
            },
            kind: "inspect_application".into(),
            fingerprint: "inspect".into(),
            details: json!({"name":"fixture"}),
        })
        .await
        .unwrap();
    assert!(created);
    db.change_action(ActionChange {
        id: action.id,
        expected: ActionState::Running,
        state: ActionState::Completed,
        result: "confirmed".into(),
        evidence: Some("receipt".into()),
    })
    .await
    .unwrap();
    db.ask_question(&run, question("region")).await.unwrap();
    assert!(
        !editor
            .scope(db.apply_control(signal("steer", "edit"), steer()))
            .await
            .unwrap()
            .replay
    );
    db.apply_control(signal("takeover", "hold"), Effect::Takeover)
        .await
        .unwrap();
    run
}

#[tokio::test]
#[ignore = "requires a fresh non-bypass PostgreSQL schema"]
async fn postgres_import_keeps_control_and_journal_receipts() {
    let dsn = std::env::var("CUEMESH_TEST_POSTGRES_DSN").unwrap();
    let owner = actor("studio", "owner");
    let editor = Subject::authenticated(&actor("studio", "editor")).unwrap();
    let user = Subject::authenticated(&owner).unwrap();
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("source.db");
    let local = SqliteStore::open(&path).unwrap();
    let mut run = start(&local, user.clone(), editor.clone()).await;
    let journal = serde_json::to_value(local.user_task("ut_run").await.unwrap()).unwrap();
    let outbox = local.outbox_batch(0, 100).await.unwrap();
    let inbox = || InboxFilter {
        limit: 100,
        ..Default::default()
    };
    let notifications = local.inbox_page(inbox()).await.unwrap();
    let checkpoints = local.task_checkpoints("run", 0, 100).await.unwrap();
    drop(local);
    {
        let root = PostgresStore::open_with_pool_size(&dsn, 1).await.unwrap();
        root.validate_role().unwrap();
        root.migrate().await.unwrap();
        let account = root.for_principal(&owner).await.unwrap();
        let report = account.import_sqlite(&path).await.unwrap();
        for table in [
            "user_tasks",
            "user_task_events",
            "user_task_runs",
            "user_task_aliases",
            "user_task_calls",
            "live_control_receipts",
            "user_task_actions",
            "run_controls",
            "run_takeovers",
            "run_questions",
            "task_checkpoints",
            "task_checkpoint_bindings",
            "steer_inputs",
            "steer_receipts",
            "task_dispatch",
            "request_quotas",
            "sync_log",
        ] {
            assert!(report.tables[table] > 0, "missing {table}");
        }
    }
    let root = PostgresStore::open_with_pool_size(&dsn, 1).await.unwrap();
    let db = root.for_principal(&owner).await.unwrap();
    db.migrate().await.unwrap();
    let other = root.for_principal(&actor("other", "owner")).await.unwrap();
    other.migrate().await.unwrap();
    assert!(other.pending_questions(None, 10).await.unwrap().is_empty());
    assert!(!other.taken_over("run").await.unwrap());
    assert!(other.user_task("ut_run").await.is_err());
    assert!(other
        .control_receipt(&signal("takeover", "hold"))
        .await
        .unwrap()
        .is_none());
    assert!(other.task_checkpoints("run", 0, 100).await.is_err());
    assert!(editor.scope(other.get_task("run")).await.is_err());
    assert!(db.taken_over("run").await.unwrap());
    assert_eq!(
        db.pending_questions(None, 10).await.unwrap()[0].request_id,
        "region"
    );
    assert!(
        db.apply_control(signal("takeover", "hold"), Effect::Takeover)
            .await
            .unwrap()
            .replay
    );
    assert!(
        db.apply_control(signal("steer", "edit"), steer())
            .await
            .unwrap()
            .replay
    );
    let ack = db
        .voice_control(voice(), ControlStep::Read)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(ack["modelRevision"], 7);
    assert!(ack.get("text").is_none());
    assert_eq!(
        serde_json::to_value(db.user_task("ut_run").await.unwrap()).unwrap(),
        journal
    );
    assert_eq!(db.outbox_batch(0, 100).await.unwrap(), outbox);
    assert_eq!(db.inbox_page(inbox()).await.unwrap(), notifications);
    assert_eq!(
        serde_json::to_value(db.task_checkpoints("run", 0, 100).await.unwrap()).unwrap(),
        serde_json::to_value(checkpoints).unwrap()
    );
    assert!(db
        .admit_quota(&user, Resource::Request, LIMITS, 62)
        .await
        .unwrap()
        .is_some());
    db.apply_control(signal("hand_back", "resume"), Effect::HandBack)
        .await
        .unwrap();
    db.apply_control(
        signal("answer", "resolve"),
        Effect::Answer {
            request_id: "region".into(),
        },
    )
    .await
    .unwrap();
    run.status = "completed".into();
    run.updated_at = now();
    run.completed_at = Some(run.updated_at.clone());
    assert!(db.finish_claimed_task(&run, None, None).await.unwrap());
    let (followup, author) = db
        .claim_scheduled(&now(), FUTURE, "worker", &[], Some(LIMITS))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(followup.id, "run_steer_input");
    assert_eq!(author.as_str(), "editor");
    assert!(author.scope(other.get_task(&followup.id)).await.is_err());
    assert_eq!(followup.deployment_admission, run.deployment_admission);
    assert_eq!(
        db.settings(&deployment_key(&followup.id)).await.unwrap().1["attempts"][0]["attempt"],
        1
    );
    let request = db.user_task("ut_run").await.unwrap();
    assert_eq!(request.task.last_run_id, followup.id);
    assert_eq!(request.runs.len(), 2);
    assert_eq!(request.actions.len(), 1);
    assert_eq!(
        request
            .history
            .iter()
            .filter(|e| e.kind == "followup")
            .count(),
        1
    );
    assert_eq!(
        request.history.iter().filter(|e| e.kind == "steer").count(),
        1
    );
    assert!(db.pending_questions(None, 10).await.unwrap().is_empty());
    assert!(db.inbox_page(inbox()).await.unwrap()["items"]
        .as_array()
        .unwrap()
        .iter()
        .all(|item| item["kind"] == "approval" && item["pending"] == false));
    let records = db.outbox_batch(0, 100).await.unwrap();
    assert_eq!(
        records
            .iter()
            .filter(|r| r.kind == "run.receipt" && r.key == "run")
            .count(),
        1
    );
    assert!(!serde_json::to_string(&records)
        .unwrap()
        .contains("private choice"));
}
