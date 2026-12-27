//! The request key, old lease fence, restored cursor, lineage and replacement
//! are a single commit. No server callback or provider I/O under this lock.
use super::*;

pub(crate) fn current(db: &Connection, task: &str) -> Result<(String, i64), PersistError> {
    let latest = db
        .query_row(
            "SELECT run_id, generation FROM task_rewinds
         WHERE task_id=?1 ORDER BY generation DESC LIMIT 1",
            [task],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .optional()?;
    Ok(latest.unwrap_or_else(|| (task.into(), 0)))
}

pub(super) fn receipt(db: &Connection, id: &str) -> Result<RewindReceipt, PersistError> {
    db.query_row(
        "SELECT w.task_id, w.previous_run_id, w.run_id, w.checkpoint_id,
                w.created_at, t.status, w.reason, w.decided_at
         FROM task_rewinds w JOIN tasks t ON w.run_id=t.id WHERE w.run_id=?1",
        [id],
        |r| {
            let status: String = r.get(5)?;
            Ok(RewindReceipt {
                task_id: r.get(0)?,
                previous_attempt_id: r.get(1)?,
                attempt_id: r.get(2)?,
                checkpoint_id: r.get(3)?,
                created_at: r.get(4)?,
                needs_reconciliation: status == HELD,
                status,
                reason: r.get(6)?,
                decided_at: r.get(7)?,
            })
        },
    )
    .optional()?
    .ok_or_else(|| PersistError::NotFound(id.into()))
}

fn task(db: &Connection, id: &str) -> Result<TaskRecord, PersistError> {
    turns::task_by_id(db, id)?.ok_or_else(|| PersistError::NotFound(id.into()))
}

pub(super) fn validate_session(db: &Connection, cp: &TaskCheckpoint) -> Result<(), PersistError> {
    let source = task(db, &cp.attempt_id)?;
    // A team may name a child's session as evidence. That session is never
    // reused for a new child. Only a prompt needs its own transcript.
    if source.kind == "team" {
        return Ok(());
    }
    let pos = cp
        .session_position
        .as_ref()
        .filter(|p| Some(&p.session_id) == source.session_id.as_ref())
        .ok_or(PersistError::Conflict("missing checkpoint session"))?;
    let open = db.query_row(
        "SELECT EXISTS(SELECT 1 FROM sessions s WHERE s.id=?1 AND s.status='open' AND s.agent_id=?2
         AND NOT EXISTS (SELECT 1 FROM events e WHERE e.session_id=s.id AND e.event_type='session.fresh_start' AND e.seq>?3))",
        params![pos.session_id,cp.agent_id,pos.event_seq.unwrap_or(-1)], |r| r.get::<bool>(0),
    )?;
    if !open {
        return Err(PersistError::Conflict(
            "checkpoint session is closed, reset or rebound",
        ));
    }
    if !cp.complete
        && !db.query_row(
            "SELECT EXISTS(SELECT 1 FROM messages WHERE session_id=?1 AND seq=?2 AND role='user' AND content=?3)",
            params![pos.session_id, pos.prompt_seq, source.prompt],
            |r| r.get::<bool>(0),
        )?
    {
        return Err(PersistError::Conflict("missing checkpoint input"));
    }
    if let Some(id) = cp.receipts.last().and_then(|r| r["message_id"].as_str()) {
        if !db.query_row(
            "SELECT EXISTS(SELECT 1 FROM messages WHERE session_id=?1 AND id=?2 AND role='assistant')",
            params![pos.session_id, id], |r| r.get::<bool>(0),
        )? {
            return Err(PersistError::Conflict("missing checkpoint output"));
        }
    }
    Ok(())
}

/// Retire exactly this attempt. A lost response fences the session in the
/// usual way, but rewind must not cancel unrelated queued turns in it.
fn stop(db: &Connection, previous: &mut TaskRecord, at: &str) -> Result<(), PersistError> {
    // A completed turn can still have a pending result or a queued report.
    // Never transfer an old job to the new attempt or wake a retired attempt.
    external_wakes::retire_origin(db, &previous.id, at)?;
    match previous.status.as_str() {
        "completed" | "failed" | "cancelled" => return Ok(()),
        "running" | "cancel_requested" | "queued" | "retry_wait" => {}
        _ => {
            return Err(PersistError::Conflict(
                "resolve or cancel the pending rewind first",
            ))
        }
    }
    db.execute(
        "UPDATE steer_inputs SET state='stopped' WHERE run_id=?1 AND state IN ('queued','next_turn')",
        [&previous.id],
    )?;
    // A model HTTP request may be in flight before the transport has
    // acknowledged prompt.started. Its reservation is already durable.
    let in_flight = previous.kind == "prompt"
        && matches!(previous.status.as_str(), "running" | "cancel_requested")
        && db.query_row(
            "SELECT EXISTS(SELECT 1 FROM task_checkpoints
             WHERE run_id=?1 AND boundary='before_side_effect')",
            [&previous.id],
            |r| r.get::<bool>(0),
        )?;
    previous.status = "cancelled".into();
    previous.completed_at = Some(at.into());
    previous.updated_at = at.into();
    previous.waiting_reason = None;
    previous.last_error = (in_flight || turns::started(db, previous)?)
        .then(|| cuemesh_core::RECONCILIATION_REQUIRED_ERROR.into());
    turns::settle_one(db, previous, None)
}

fn stop_team_child(db: &Connection, previous: &TaskRecord, at: &str) -> Result<(), PersistError> {
    // Admission commits the link before the parent saves child_run. Inspect
    // that exact ownership edge too, closing the gap between those commits.
    let children = db
        .prepare(
            "SELECT t.id FROM run_lineage l JOIN tasks t ON t.id=l.run_id
         WHERE l.parent_run_id=?1 AND l.on_parent_cancel='request_cancel'
          AND t.thread_id=?1 AND t.source='team-workflow' AND t.kind='prompt'
          AND t.status IN ('running','cancel_requested','queued','retry_wait')",
        )?
        .query_map([&previous.id], |r| r.get::<String>(0))?
        .collect::<Result<Vec<_>, _>>()?;
    for child in children {
        stop(db, &mut task(db, &child)?, at)?;
    }
    Ok(())
}

fn restore_steps(db: &Connection, cp: &TaskCheckpoint, id: &str) -> Result<(), PersistError> {
    let count = cp.receipts.len() as i64;
    let rows = db.prepare(
        "SELECT result_json FROM task_step_receipts WHERE run_id=?1 AND step_index<?2 ORDER BY step_index",
    )?.query_map(params![cp.attempt_id,count], |r|r.get::<String>(0))?.collect::<Result<Vec<_>,_>>()?;
    let results = rows
        .iter()
        .map(|raw| serde_json::from_str::<Value>(raw))
        .collect::<Result<Vec<_>, _>>()?;
    if results.len() != cp.receipts.len()
        || results.iter().zip(&cp.receipts).any(|(r, receipt)| {
            !r["error"].is_null()
                || r["id"] != receipt["step"]
                || r["request_id"] != receipt["request_id"]
                || r["run_id"] != receipt["run_id"]
        })
    {
        return Err(PersistError::Conflict(
            "missing or inconsistent checkpoint receipts",
        ));
    }
    // Never transfer an in-flight reservation or an old child's dispatch key.
    // The workflow resumes at results.len() with fresh, run-scoped child ids.
    write_checkpoint(
        db,
        &RunCheckpoint {
            key: format!("team-run:{id}"),
            revision: 0,
            value: json!({"results":results,"active":false,"child_run":null}),
        },
    )?;
    db.execute(
        "INSERT INTO task_step_receipts(run_id,step_index,result_json)
         SELECT ?1,step_index,result_json FROM task_step_receipts WHERE run_id=?2 AND step_index<?3",
        params![id,cp.attempt_id,count],
    )?;
    Ok(())
}

fn risk(
    db: &Connection,
    cp: &TaskCheckpoint,
    previous: &TaskRecord,
) -> Result<Option<&'static str>, PersistError> {
    let active_team = previous.kind == "team"
        && read_settings(db, &format!("team-run:{}", previous.id))?.1["active"] == true;
    if previous.needs_reconciliation() || active_team {
        return Ok(Some("unconfirmed_effect"));
    }
    // A boundary is recorded BEFORE the call. Selecting the reservation
    // itself crosses it too. Even a successful receipt cannot undo a write.
    let crossed = db.query_row(
        "SELECT EXISTS(SELECT 1 FROM task_checkpoints WHERE task_id=?1 AND seq>=?2
         AND (seq>?2 OR boundary<>'step_completed'))",
        params![cp.task_id, cp.seq],
        |r| r.get::<bool>(0),
    )?;
    // The scheduler can restart a prompt, not splice into a provider's opaque
    // reasoning loop after a tool call or replay a previous approval.
    Ok((crossed || (previous.kind == "prompt" && !cp.complete))
        .then_some("external_state_may_have_changed"))
}

fn replacement(mut source: TaskRecord, request: &RewindRequest, status: &str) -> TaskRecord {
    source.id.clone_from(&request.new_run_id);
    if source.kind == "team" {
        source.thread_id = Some(source.id.clone());
    }
    source.worker_id = None;
    source.status = status.into();
    source.attempts = 0;
    source.run_after.clone_from(&request.at);
    source.lease_owner = None;
    source.lease_until = None;
    source.lease_generation = 0;
    source.last_error = None;
    source.waiting_reason = (status == HELD).then(|| HELD.into());
    source.created_at.clone_from(&request.at);
    source.updated_at.clone_from(&request.at);
    source.completed_at = None;
    source.context = continuation_context(source.context);
    source
}

fn event(
    db: &Connection,
    r: &RewindReceipt,
    session: Option<&str>,
    kind: &str,
    at: &str,
) -> Result<(), PersistError> {
    if let Some(session) = session {
        turns::write_event(
            db,
            &EventRecord {
                id: format!("evt_{}_{kind}", r.attempt_id),
                session_id: session.into(),
                seq: 0,
                event_type: kind.into(),
                created_at: at.into(),
                data: json!({"run_id":r.attempt_id,"task_id":r.task_id,"previous_attempt_id":r.previous_attempt_id,
                "checkpoint_id":r.checkpoint_id,"status":r.status,"reason":r.reason}),
            },
        )?;
    }
    Ok(())
}

/// Both immediate and owner-released replacements commit their projections
/// here. A restored final result is a receipt, never a second provider call,
/// handoff delivery, usage charge or copy of the assistant's message.
fn publish(
    tx: &Connection,
    mut next: TaskRecord,
    cp: &TaskCheckpoint,
    at: &str,
    released: bool,
) -> Result<RewindReceipt, PersistError> {
    if released || (cp.complete && next.status != HELD) {
        let previous = if released { HELD } else { "queued" };
        next.status = if cp.complete { "completed" } else { "queued" }.into();
        next.waiting_reason = None;
        next.updated_at = at.into();
        next.run_after = at.into();
        next.completed_at = cp.complete.then(|| at.into());
        // Team notifications inspect restored step results. A prompt's
        // result match was already evaluated against its original output.
        let notify = if cp.complete && next.kind == "prompt" {
            tx.query_row(
                "SELECT notify_outcome FROM tasks WHERE id=?1",
                [&cp.attempt_id],
                |row| row.get::<Option<i64>>(0),
            )?
        } else {
            notification::outcome(tx, &next, None)?.map(i64::from)
        };
        if tx.execute(
            "UPDATE tasks SET status=?2,waiting_reason=NULL,updated_at=?3,run_after=?3,
             completed_at=?4,notify_outcome=?5 WHERE id=?1 AND status=?6",
            params![
                next.id,
                next.status,
                at,
                next.completed_at,
                notify,
                previous
            ],
        )? != 1
        {
            return Err(PersistError::Conflict("rewind is no longer pending"));
        }
    }
    let saved = receipt(tx, &next.id)?;
    user_tasks::on_rewind(tx, &saved, at)?;
    event(
        tx,
        &saved,
        next.session_id.as_deref(),
        if released {
            "task.rewind_reconciled"
        } else {
            "task.rewound"
        },
        at,
    )?;
    if !saved.needs_reconciliation {
        let kind = if cp.complete {
            feed::project_terminal(tx, &next)?;
            sync::capture_run(tx, &next.id)?;
            "prompt.completed"
        } else {
            "prompt.queued"
        };
        turns::task_event(tx, &next, kind, at)?;
    }
    Ok(saved)
}

pub(super) fn create(
    db: &Connection,
    request: RewindRequest,
) -> Result<RewindReceipt, PersistError> {
    if request.key_digest.is_empty() || !request.new_run_id.starts_with(REWIND_PREFIX) {
        return Err(PersistError::InvalidInput(
            "expected a rewind id and idempotency key",
        ));
    }
    let tx = db.begin(true)?;
    let task_id = root(&tx, &request.task_id)?;
    // Resolve the key before checking the current lease, cursor or target.
    // A lost response remains recoverable after completion or another rewind.
    if let Some(id) = tx
        .query_row(
            "SELECT run_id FROM task_rewinds WHERE task_id=?1 AND key_digest=?2",
            params![task_id, request.key_digest],
            |r| r.get::<String>(0),
        )
        .optional()?
    {
        let saved = receipt(&tx, &id)?;
        if saved.checkpoint_id != request.checkpoint_id {
            return Err(PersistError::Conflict(
                "rewind key already used for another checkpoint",
            ));
        }
        tx.commit()?;
        return Ok(saved);
    }
    let raw = tx
        .query_row(
            "SELECT summary_json FROM task_checkpoints WHERE task_id=?1 AND checkpoint_id=?2",
            params![task_id, request.checkpoint_id],
            |r| r.get::<String>(0),
        )
        .optional()?
        .ok_or_else(|| PersistError::NotFound(request.checkpoint_id.clone()))?;
    let cp: TaskCheckpoint = serde_json::from_str(&raw)?;
    let (old_id, generation) = current(&tx, &task_id)?;
    if request.task_id != task_id && request.task_id != old_id {
        return Err(PersistError::Conflict("rewind attempt was superseded"));
    }
    let source = task(&tx, &cp.attempt_id)?;
    let mut previous = task(&tx, &old_id)?;
    if source.kind != previous.kind
        || source.agent_id != cp.agent_id
        || source.session_id != previous.session_id
    {
        return Err(PersistError::Conflict("checkpoint target changed"));
    }
    validate_session(&tx, &cp)?;
    stop(&tx, &mut previous, &request.at)?;
    if previous.kind == "team" {
        stop_team_child(&tx, &previous, &request.at)?;
    }
    let reason = risk(&tx, &cp, &previous)?;
    let status = if reason.is_some() { HELD } else { "queued" };
    let mut next = replacement(source, &request, status);
    // Task rows do not contain deployment snapshots. A rewind selects a
    // specific source attempt, which may predate the most recent replacement.
    next.deployment_admission = deployment::inherit(&tx, &cp.attempt_id)?;
    quota::Subject::for_run(&tx, &cp.attempt_id)?.sync_scope(|| {
        if status == HELD {
            turns::insert_task_row(&tx, &next)
        } else {
            turns::insert_task(&tx, &next)
        }
    })?;
    // Keep accounting on the original tree. A later cancel of the historical
    // attempt must not reach this independently authorized replacement.
    lineage::link_in(&tx, &next.id, &old_id, ABANDON, &request.at)?;
    if next.kind == "team" {
        restore_steps(&tx, &cp, &next.id)?;
    }
    let generation = generation
        .checked_add(1)
        .ok_or(PersistError::Conflict("rewind generation exhausted"))?;
    tx.execute(
        "INSERT INTO task_rewinds(task_id,generation,key_digest,previous_run_id,run_id,checkpoint_id,created_at,reason)
         VALUES(?1,?2,?3,?4,?5,?6,?7,?8)",
        params![task_id,generation,request.key_digest,old_id,next.id,cp.checkpoint_id,request.at,reason],
    )?;
    let saved = publish(&tx, next, &cp, &request.at, false)?;
    tx.commit()?;
    Ok(saved)
}

pub(super) fn reconcile(
    db: &Connection,
    attempt: &str,
    checkpoint: &str,
    at: &str,
) -> Result<RewindReceipt, PersistError> {
    let tx = db.begin(true)?;
    let saved = receipt(&tx, attempt)?;
    if saved.checkpoint_id != checkpoint {
        return Err(PersistError::Conflict(
            "decision does not match the selected checkpoint",
        ));
    }
    if saved.decided_at.is_some() {
        tx.commit()?;
        return Ok(saved);
    }
    if !saved.needs_reconciliation || current(&tx, &saved.task_id)?.0 != attempt {
        return Err(PersistError::Conflict(
            "attempt is not awaiting reconciliation",
        ));
    }
    let cp = origin(&tx, attempt)?.ok_or(PersistError::Conflict("missing rewind checkpoint"))?;
    validate_session(&tx, &cp)?;
    // A held attempt spends no delegation slot. Reapply the original branch's
    // limits only when an owner authorizes a new child dispatch. A restored
    // final receipt needs neither another handoff nor another parent report.
    if !cp.complete {
        let next = task(&tx, attempt)?;
        if let Err(error) =
            handoff::inherit(&tx, &cp.attempt_id, &next, &format!("rewind:{attempt}"), at)
        {
            if matches!(error, PersistError::HandoffReturned { .. }) {
                turns::cancel_one(&tx, attempt, at)?;
                tx.commit()?;
            }
            return Err(error);
        }
    }
    let previous = task(&tx, &saved.previous_attempt_id)?;
    if let Some(session) = previous.session_id.as_deref() {
        if previous.needs_reconciliation()
            && !tx.query_row(
                "SELECT EXISTS(SELECT 1 FROM prompt_reconciliations
                 WHERE run_id=?1 AND session_id=?2)",
                params![previous.id, session],
                |r| r.get::<bool>(0),
            )?
        {
            reconciliation::acknowledge_in(
                &tx,
                session,
                &previous.id,
                "Owner verified the checkpoint replacement is safe",
            )?;
        }
        if turns::session_fenced(&tx, session)? {
            return Err(PersistError::Conflict(
                "another unresolved run fences this session",
            ));
        }
    }
    tx.execute(
        "UPDATE task_rewinds SET decided_at=?2 WHERE run_id=?1 AND decided_at IS NULL",
        params![attempt, at],
    )?;
    let next = task(&tx, attempt)?;
    let result = publish(&tx, next, &cp, at, true)?;
    tx.commit()?;
    Ok(result)
}
