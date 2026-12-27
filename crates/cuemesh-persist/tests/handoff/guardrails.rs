use super::*;
use cuemesh_core::{ApprovalRecord, MessageRecord};
use cuemesh_persist::SteerInput;

/// An explicitly authorized replacement must not escape the original
/// delegation budget. The pending decision itself does not spend a slot.
pub(super) async fn rewind_obeys_original_branch(db: &dyn Store) {
    use cuemesh_persist::task_checkpoints::{RewindRequest, RuntimeBinding};

    let parent = "rewind-parent";
    let child = "rewind-child";
    let original = "delegation";
    session(db, parent, "main").await;
    session(db, child, "worker").await;
    delegate(db, parent, child, "worker", original, START)
        .await
        .unwrap();
    let mut next = original.to_owned();
    for round in 1..=3 {
        let mut task = db
            .claim_next_task(END, "2010-01-01T00:08:00Z", "worker")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(task.id, next);
        db.bind_checkpoint_runtime(
            &task,
            END,
            RuntimeBinding {
                fingerprint: "same-worker".into(),
                execution_node: json!({"kind":"local"}),
            },
        )
        .await
        .unwrap();
        let user = MessageRecord {
            id: format!("msg_{}_user", task.id),
            session_id: child.into(),
            role: "user".into(),
            content: task.prompt.clone(),
            context: None,
            seq: 0,
            created_at: END.into(),
        };
        assert!(db.start_prompt_attempt(&task, &user).await.unwrap());
        task.completed_at = Some(END.into());
        task.updated_at = END.into();
        task.status = "completed".into();
        assert!(db.finish_claimed_task(&task, None, None).await.unwrap());
        let item = db
            .handoff(&format!("handoff_{}", task.id))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(item.root_id, "handoff_delegation");
        assert_eq!(item.status, "completed");
        assert_eq!(item.depth, 0);
        let cp = db
            .task_checkpoints(original, 0, 1)
            .await
            .unwrap()
            .checkpoints
            .remove(0);
        next = format!("rewind_child_{round}");
        let receipt = db
            .rewind_task(RewindRequest {
                task_id: original.into(),
                checkpoint_id: cp.checkpoint_id.clone(),
                key_digest: format!("retry-{round}"),
                new_run_id: next.clone(),
                at: END.into(),
            })
            .await
            .unwrap();
        assert!(receipt.needs_reconciliation);
        assert_eq!(
            db.managed_attempt(original).await.unwrap(),
            Some((next.clone(), "needs_reconciliation".into()))
        );
        assert_eq!(db.handoffs(parent).await.unwrap().len(), round);
        let decision = db.reconcile_rewind(&next, &cp.checkpoint_id, END).await;
        if round < 3 {
            assert_eq!(decision.unwrap().status, "queued");
            assert_eq!(
                db.managed_attempt(original).await.unwrap(),
                Some((next.clone(), "queued".into()))
            );
            assert_eq!(
                db.reconcile_rewind(&next, &cp.checkpoint_id, END)
                    .await
                    .unwrap()
                    .status,
                "queued"
            );
        } else {
            let Err(PersistError::HandoffReturned { handoff_id, reason }) = decision else {
                panic!("fourth dispatch must be refused");
            };
            assert_eq!(reason, ReturnReason::RoundTripLimit);
            let refused = db.handoff(&handoff_id).await.unwrap().unwrap();
            assert_eq!(refused.returned_to.as_deref(), Some(parent));
            assert_eq!(refused.audit.len(), 1);
            assert_eq!(
                db.get_task(&next).await.unwrap().unwrap().status,
                "cancelled"
            );
        }
    }
    assert_eq!(db.handoff_batch(parent).await.unwrap().len(), 4);
    assert_eq!(db.list_messages(parent).await.unwrap().len(), 1);
}

pub(super) async fn approval_before_send(db: &dyn Store, wake: &TaskRecord) {
    let lease = "2010-01-01T00:04:00Z";
    let claimed = db
        .claim_next_task(END, lease, "report")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(claimed.id, wake.id);
    let mut approval = ApprovalRecord {
        id: "late-approval".into(),
        session_id: wake.session_id.clone(),
        run_id: None,
        status: "pending".into(),
        summary: "review".into(),
        created_at: END.into(),
        decided_at: None,
        decided_by: None,
    };
    db.upsert_approval(&approval).await.unwrap();
    let message = MessageRecord {
        id: "unsent".into(),
        session_id: wake.session_id.clone().unwrap(),
        role: "user".into(),
        content: wake.prompt.clone(),
        seq: 0,
        context: None,
        created_at: END.into(),
    };
    assert!(!db.start_prompt_attempt(&claimed, &message).await.unwrap());
    assert!(db
        .message_content(&message.session_id, &message.id)
        .await
        .unwrap()
        .is_none());
    assert_eq!(
        db.get_task(&wake.id).await.unwrap().unwrap().status,
        "queued"
    );
    assert!(db
        .claim_next_task(END, lease, "held")
        .await
        .unwrap()
        .is_none());
    approval.status = "denied".into();
    assert!(db.decide_pending_approval(&approval).await.unwrap());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn competing_writers_cannot_take_the_same_last_pair_slot() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("contended.db");
    let db = SqliteStore::open(&path).unwrap();
    db.migrate().await.unwrap();
    session(&db, "main", "owner").await;
    session(&db, "worker", "worker").await;
    for key in ["first", "second"] {
        delegate(&db, "main", "worker", "worker", key, START)
            .await
            .unwrap();
    }
    // Both connections have a valid candidate for slot three before admission.
    let start = std::sync::Arc::new(tokio::sync::Barrier::new(2));
    let contender = |key: &'static str| {
        let writer = SqliteStore::open(&path).unwrap();
        let start = start.clone();
        tokio::spawn(async move {
            start.wait().await;
            delegate(&writer, "main", "worker", "worker", key, START).await
        })
    };
    let (a, b) = tokio::join!(contender("left"), contender("right"));
    let outcomes = [a.unwrap(), b.unwrap()];
    assert_eq!(outcomes.iter().filter(|r| r.is_ok()).count(), 1);
    assert!(outcomes.iter().any(|r| matches!(
        r,
        Err(PersistError::HandoffReturned {
            reason: ReturnReason::RoundTripLimit,
            ..
        })
    )));
    drop(db);
    let fresh = SqliteStore::open(&path).unwrap();
    assert_eq!(fresh.list_tasks().await.unwrap().len(), 3);
    assert_eq!(fresh.list_messages("main").await.unwrap().len(), 1);
    let pending = fresh.handoff_batch("main").await.unwrap();
    assert_eq!(pending.len(), 1);
    assert_eq!(
        pending[0].return_reason.as_deref(),
        Some("round_trip_limit")
    );
}

/// Workflow steps use a run in place of a source conversation. Their target
/// sessions are still ancestors even when a different runtime owns them now.
pub(super) async fn workflow_session_ancestor(db: &dyn Store, link: &Admission) {
    let mut back = task("workflow-back", "handoff-step1", "team-workflow");
    back.agent_id = "replacement".into();
    let result = db.admit_task(&back, Some(("back", "digest")), link).await;
    assert!(
        matches!(
            result,
            Err(PersistError::HandoffReturned {
                reason: ReturnReason::Ancestor,
                ..
            })
        ),
        "workflow reused an ancestor session: {result:?}"
    );
    assert!(db.get_task(&back.id).await.unwrap().is_none());
    assert!(db.pending_handoff_sessions().await.unwrap().is_empty());
}

pub(super) async fn sender_and_sibling_identity(db: &dyn Store) {
    session(db, "origin", "owner").await;
    session(db, "target", "worker").await;
    session(db, "fresh", "owner").await;
    let mut source = task("source-run", "origin", "api");
    source.agent_id = "owner".into();
    db.enqueue_task(&source, None).await.unwrap();
    session(db, "origin", "replacement").await;
    let mut request = NewHandoff {
        source_session_id: "origin".into(),
        source_run_id: Some(source.id.clone()),
        key: "no-owner".into(),
        checkpoint: RunCheckpoint {
            key: "origin-index".into(),
            revision: 0,
            value: json!({}),
        },
    };
    let mut child = task("missing-owner", "target", "subagent");
    child.agent_id.clear();
    let missing = db
        .admit_handoff(&child, &Admission::default(), &request, "fp")
        .await;
    let Err(PersistError::HandoffReturned {
        reason: ReturnReason::MissingOwner,
        handoff_id,
    }) = missing
    else {
        panic!("expected a missing owner: {missing:?}")
    };
    child.id = "worker-run".into();
    child.agent_id = "worker".into();
    request.key = "with-owner".into();
    db.admit_handoff(&child, &Admission::default(), &request, "fp")
        .await
        .unwrap();
    let worker = db.handoff("handoff_worker-run").await.unwrap().unwrap();
    assert_eq!(
        worker.root_id, handoff_id,
        "one originating run must share one tree"
    );
    for _ in 0..2 {
        let result = delegate(db, "target", "fresh", "owner", "return", START).await;
        assert!(
            matches!(
                result,
                Err(PersistError::HandoffReturned {
                    reason: ReturnReason::Ancestor,
                    ..
                })
            ),
            "session reassignment lost the original sender: {result:?}"
        );
    }
    assert_eq!(db.list_messages("origin").await.unwrap().len(), 2);
    assert!(db.get_task("return").await.unwrap().is_none());
    assert!(db.handoff_batch("origin").await.unwrap().is_empty());
    db.cancel_task(&source.id, END).await.unwrap();
    assert_eq!(db.handoff_batch("origin").await.unwrap().len(), 2);
    correction_at_window_limit(db, &worker.root_id).await;
}

/// The first child has one slot. Fill the other fifteen on distinct pairs
/// while it runs. Cancelling those children must not refund the root window.
async fn correction_at_window_limit(db: &dyn Store, root: &str) {
    let lease = "2010-01-01T00:04:00Z";
    let mut worker = db
        .claim_next_task(END, lease, "worker")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(worker.id, "worker-run");
    db.submit_input(
        &worker.id,
        "correction",
        SteerInput {
            id: "window".into(),
            content: "inspect again".into(),
            state: "next_turn".into(),
            fingerprint: Some("fixture".into()),
        },
    )
    .await
    .unwrap()
    .unwrap();
    for index in 1..=15 {
        let sibling = format!("extra-{index}");
        session(db, &sibling, &sibling).await;
        delegate(db, "target", &sibling, &sibling, &sibling, END)
            .await
            .unwrap();
        db.cancel_task(&sibling, END).await.unwrap();
    }
    worker.status = "completed".into();
    worker.completed_at = Some(END.into());
    assert!(db.finish_claimed_task(&worker, None, None).await.unwrap());
    for _ in 0..2 {
        assert!(db
            .claim_next_task(END, lease, "worker")
            .await
            .unwrap()
            .is_none());
    }
    let receipt = db
        .steer_input(&worker.id, "correction")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(receipt.state, "handoff_returned");
    assert!(db.get_task("run_steer_window").await.unwrap().is_none());
    let item = db
        .handoff("handoff_run_steer_window")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(item.root_id, root);
    assert_eq!(item.returned_to.as_deref(), Some("origin"));
    assert_eq!(item.return_reason.as_deref(), Some("total_limit"));
    assert_eq!(json!(item)["audit"][0]["return_reason"], "total_limit");
    assert_eq!(db.list_messages("origin").await.unwrap().len(), 3);
}
