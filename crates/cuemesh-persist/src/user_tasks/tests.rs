use super::*;

fn run(id: &str, session: &str) -> TaskRecord {
    let at = now();
    serde_json::from_value(json!({
        "id":id,"session_id":session,"agent_id":"writer","kind":"prompt","prompt":"full original request",
        "source":"web","status":"queued","attempts":0,"max_attempts":1,"created_at":at,"updated_at":at,"run_after":at
    })).unwrap()
}

fn registration(summary: &str) -> Registration {
    Registration {
        intent: Intent::New,
        target_id: None,
        target_alias: None,
        alias: None,
        summary: summary.into(),
        summary_supplied: true,
        call_id: None,
        source_digest: None,
    }
}

async fn register_one(db: &dyn Store, id: &str, registration: Registration) -> UserTask {
    let (_, created) = db
        .admit_request(
            &run(id, "chat"),
            Some((id, "fingerprint")),
            &Admission::default(),
            registration,
        )
        .await
        .unwrap();
    assert!(created);
    db.task_for_run(id).await.unwrap().unwrap()
}

async fn setup(db: &dyn Store) {
    db.migrate().await.unwrap();
    for id in ["chat", "other"] {
        db.upsert_session(&SessionRecord {
            id: id.into(),
            agent_id: "writer".into(),
            status: "open".into(),
            created_at: now(),
            updated_at: now(),
            closed_at: None,
        })
        .await
        .unwrap();
    }
}

async fn start(db: &dyn Store) -> TaskRecord {
    let lease = (Utc::now() + chrono::Duration::minutes(1)).to_rfc3339();
    let run = db
        .claim_next_task(&now(), &lease, "worker")
        .await
        .unwrap()
        .unwrap();
    let message = MessageRecord {
        id: format!("msg_{}_user", run.id),
        session_id: "chat".into(),
        role: "user".into(),
        content: "full original request".into(),
        context: None,
        created_at: now(),
        seq: 0,
    };
    assert!(db.start_prompt_attempt(&run, &message).await.unwrap());
    run
}

async fn finish(db: &dyn Store, mut task: TaskRecord) {
    task.status = "completed".into();
    task.completed_at = Some(now());
    task.updated_at = now();
    assert!(db.finish_claimed_task(&task, None, None).await.unwrap());
}

#[tokio::test]
async fn revised_voice_request_and_notes_survive_restart_without_moving_another_task() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("tasks.db");
    let db = SqliteStore::open(&path).unwrap();
    setup(&db).await;
    let mut first = registration("First draft");
    first.alias = Some("a".into());
    let a = register_one(&db, "run-a", first).await;
    let b = register_one(&db, "run-b", registration("Make a copy")).await;
    let note = TaskEdit {
        task_id: a.id.clone(),
        revision: a.revision,
        edit: Edit::Note {
            kind: NoteKind::Constraint,
            text: "Keep 100%_original".into(),
        },
        actor: None,
    };
    db.edit_user_task(note.clone()).await.unwrap();
    assert!(matches!(
        db.edit_user_task(note).await,
        Err(PersistError::StaleRevision)
    ));
    let mut revision = registration("Second draft");
    revision.intent = Intent::Correct;
    revision.target_alias = Some("a".into());
    revision.call_id = Some("call-1".into());
    revision.source_digest = Some("source-1".into());
    let corrected = register_one(&db, "run-c", revision.clone()).await;
    assert_eq!(corrected.id, a.id);
    assert_eq!(
        db.get_task("run-a").await.unwrap().unwrap().status,
        "cancelled"
    );
    let (receipt, created) = db
        .admit_request(
            &run("unused", "chat"),
            Some(("run-c", "fingerprint")),
            &Admission::default(),
            revision,
        )
        .await
        .unwrap();
    assert!(!created);
    assert_eq!(receipt.id, "run-c");
    drop(db);
    let db = SqliteStore::open(&path).unwrap();
    db.migrate().await.unwrap();
    assert_eq!(
        db.voice_receipt("chat", "run-c", "source-1").await.unwrap(),
        Some(("run-c".into(), a.id.clone()))
    );
    assert!(db
        .voice_receipt("other", "run-c", "source-1")
        .await
        .unwrap()
        .is_none());
    assert!(matches!(
        db.voice_receipt("chat", "run-c", "changed").await,
        Err(PersistError::Conflict(_))
    ));
    let detail = db.user_task(&a.id).await.unwrap();
    assert_eq!(detail.task.summary, "Second draft");
    assert_eq!(detail.history.len(), 4);
    assert_eq!(detail.history[0].detail["summary"], "First draft");
    assert_eq!(detail.history[3].detail["source"], "voice");
    assert!(!json!(detail).to_string().contains("full original request"));
    assert_eq!(detail.runs.len(), 2);
    let tasks = db
        .user_tasks(Filter {
            status: Some("queued".into()),
            query: Some("%_".into()),
            limit: 10,
            ..Default::default()
        })
        .await
        .unwrap();
    assert_eq!(tasks.len(), 1);
    assert_eq!(tasks[0].id, a.id);
    assert_eq!(
        db.get_task(&b.last_run_id).await.unwrap().unwrap().status,
        "queued"
    );
    assert_eq!(start(&db).await.id, b.last_run_id);
}

#[tokio::test]
async fn ambiguous_alias_expiry_and_foreign_session_roll_back_run_and_key() {
    let db = SqliteStore::open_memory().unwrap();
    setup(&db).await;
    let mut original = registration("Original");
    original.alias = Some("asset".into());
    let first = register_one(&db, "one", original.clone()).await;
    let admit = |session: &str, r: Registration| {
        let db = &db;
        let record = run("two", session);
        async move {
            db.admit_request(&record, Some(("k", "fp")), &Admission::default(), r)
                .await
        }
    };
    assert!(matches!(
        admit("chat", original).await,
        Err(PersistError::Conflict(_))
    ));
    let mut correction = registration("New");
    correction.intent = Intent::Correct;
    assert!(matches!(
        admit("chat", correction.clone()).await,
        Err(PersistError::Conflict(_))
    ));
    correction.target_id = Some(first.id.clone());
    assert!(matches!(
        admit("other", correction.clone()).await,
        Err(PersistError::NotFound(_))
    ));
    correction.target_alias = Some("asset".into());
    assert!(matches!(
        admit("chat", correction.clone()).await,
        Err(PersistError::Conflict(_))
    ));
    correction.target_id = None;
    db.connection()
        .unwrap()
        .execute(
            "UPDATE user_task_aliases SET expires_at='2000-01-01T00:00:00+00:00'",
            params![],
        )
        .unwrap();
    assert!(matches!(
        admit("chat", correction).await,
        Err(PersistError::Conflict(_))
    ));
    assert_eq!(db.list_tasks().await.unwrap().len(), 1);
    assert!(admit("chat", registration("Independent")).await.unwrap().1);
    assert_eq!(db.task_for_run("one").await.unwrap().unwrap().revision, 1);
}

#[tokio::test]
async fn retention_removes_only_completed_details_and_keeps_execution_replay_safe() {
    let db = SqliteStore::open_memory().unwrap();
    setup(&db).await;
    let original = register_one(&db, "one", registration("Finished")).await;
    let active = start(&db).await;
    assert!(matches!(
        db.delete_user_task(&original.id).await,
        Err(PersistError::Conflict(_))
    ));
    finish(&db, active).await;
    let done = db.user_task(&original.id).await.unwrap().task;
    assert_eq!(done.status, "done");
    let mut revision = registration("Try silently");
    revision.intent = Intent::Correct;
    revision.target_id = Some(original.id.clone());
    assert!(matches!(
        db.admit_request(&run("no", "chat"), None, &Admission::default(), revision)
            .await,
        Err(PersistError::Conflict(_))
    ));
    assert!(matches!(
        db.edit_user_task(TaskEdit {
            task_id: done.id.clone(),
            revision: done.revision,
            edit: Edit::Activate,
            actor: None
        })
        .await,
        Err(PersistError::Conflict(_))
    ));
    let keep = register_one(&db, "keep", registration("Keep this queued")).await;
    assert!(db.prune_user_tasks(0).await.is_err());
    assert_eq!(db.prune_user_tasks(1).await.unwrap(), 0);
    db.connection()
        .unwrap()
        .execute(
            "UPDATE user_tasks SET updated_at='2000-01-01T00:00:00+00:00'",
            params![],
        )
        .unwrap();
    assert_eq!(db.prune_user_tasks(1).await.unwrap(), 1);
    assert!(matches!(
        db.user_task(&original.id).await,
        Err(PersistError::NotFound(_))
    ));
    assert!(db.user_task(&keep.id).await.is_ok());
    let (replayed, created) = db
        .admit_request(
            &run("other-id", "chat"),
            Some(("one", "fingerprint")),
            &Admission::default(),
            registration("Finished"),
        )
        .await
        .unwrap();
    assert!(!created);
    assert_eq!(replayed.status, "completed");
    assert!(db.task_for_run("one").await.unwrap().is_none());
    db.cancel_task("keep", &now()).await.unwrap();
    db.delete_user_task(&keep.id).await.unwrap();
    for table in [
        "user_tasks",
        "user_task_events",
        "user_task_runs",
        "user_task_actions",
        "user_task_aliases",
    ] {
        assert_eq!(
            db.connection()
                .unwrap()
                .query_row(&format!("SELECT COUNT(*) FROM {table}"), params![], |r| r
                    .get::<i64>(
                    0
                ))
                .unwrap(),
            0
        );
    }
}

#[tokio::test]
async fn bounded_journal_keeps_original_reference_and_older_notes_without_tool_payloads() {
    let db = SqliteStore::open_memory().unwrap();
    setup(&db).await;
    let first = register_one(&db, "initial", registration("Begin")).await;
    let active = start(&db).await;
    let card = db.task_for_run("initial").await.unwrap().unwrap();
    db.edit_user_task(TaskEdit {
        task_id: card.id.clone(),
        revision: card.revision,
        actor: None,
        edit: Edit::Note {
            kind: NoteKind::Evidence,
            text: "source-21".into(),
        },
    })
    .await
    .unwrap();
    for seq in 0..40 {
        let event = EventRecord {
            id: format!("activity-{seq}"),
            session_id: "chat".into(),
            seq: 0,
            event_type: if seq % 2 == 0 {
                "prompt.tool.started"
            } else {
                "prompt.tool.completed"
            }
            .into(),
            data: json!({"run_id":active.id,"kind":"cua","arguments":{"text":"unretained-input"}}),
            created_at: now(),
        };
        assert!(db.append_prompt_delta(&active, &event).await.unwrap());
    }
    let preview = db.task_journal(&first.id, true).await.unwrap();
    assert!(preview.history.len() < 30);
    assert_eq!(preview.history[0].detail["request_ref"], "run:initial");
    assert!(preview
        .history
        .iter()
        .any(|e| e.detail["text"] == "source-21"));
    assert!(!json!(preview).to_string().contains("unretained-input"));
    assert_eq!(db.user_task(&first.id).await.unwrap().history.len(), 43);
    let mut change = registration("Revised");
    change.intent = Intent::Correct;
    change.target_id = Some(first.id.clone());
    let updated = register_one(&db, "adjustment", change).await;
    finish(&db, active).await;
    let checked = db.user_task(&updated.id).await.unwrap();
    assert_eq!(checked.task.status, "queued");
    assert_eq!(checked.task.summary, "Revised");
    assert_eq!(checked.runs.len(), 2);
}

#[tokio::test]
async fn uncertain_action_cannot_be_erased_reissued_or_reported_as_completed() {
    let db = SqliteStore::open_memory().unwrap();
    setup(&db).await;
    let user = register_one(&db, "one", registration("Install")).await;
    let active = start(&db).await;
    let new = NewAction {
        id: "op".into(),
        task_id: user.id.clone(),
        kind: "install_skill".into(),
        details: json!({}),
        fingerprint: "plan".into(),
        actor: RunClaim {
            run_id: active.id.clone(),
            lease_generation: active.lease_generation,
        },
    };
    let mut stale = new.clone();
    stale.actor.lease_generation += 1;
    assert!(matches!(
        db.reserve_action(stale).await,
        Err(PersistError::Conflict(_))
    ));
    assert!(db.reserve_action(new.clone()).await.unwrap().1);
    assert!(!db.reserve_action(new).await.unwrap().1);
    let claim = ActionChange {
        id: "op".into(),
        expected: ActionState::PendingApproval,
        state: ActionState::Running,
        result: "approved".into(),
        evidence: None,
    };
    db.change_action(claim.clone()).await.unwrap();
    assert!(matches!(
        db.change_action(claim).await,
        Err(PersistError::Conflict(_))
    ));
    db.change_action(ActionChange {
        id: "op".into(),
        expected: ActionState::Running,
        state: ActionState::Uncertain,
        result: "lost reply".into(),
        evidence: None,
    })
    .await
    .unwrap();
    finish(&db, active).await;
    assert!(db.delete_user_task(&user.id).await.is_err());
    assert_eq!(
        db.user_task(&user.id)
            .await
            .unwrap()
            .task
            .blocker
            .as_deref(),
        Some("action_unconfirmed")
    );
    let mut verify = ActionChange {
        id: "op".into(),
        expected: ActionState::Uncertain,
        state: ActionState::Completed,
        result: "confirmed".into(),
        evidence: None,
    };
    assert!(db.change_action(verify.clone()).await.is_err());
    verify.evidence = Some("receipt-1".into());
    db.change_action(verify).await.unwrap();
    assert_eq!(db.user_task(&user.id).await.unwrap().task.status, "done");
    assert!(db.pending_actions("chat").await.unwrap().is_empty());
}
