use super::*;

const ALIAS_MINUTES: i64 = 30;

fn bind_alias(db: &Connection, task: &UserTask, alias: &str) -> Result<(), PersistError> {
    let expires = (Utc::now() + chrono::Duration::minutes(ALIAS_MINUTES)).to_rfc3339();
    let changed = db.execute(
        "INSERT INTO user_task_aliases(session_id,alias,task_id,expires_at) VALUES(?1,?2,?3,?4)
         ON CONFLICT(session_id,alias) DO UPDATE SET task_id=excluded.task_id,expires_at=excluded.expires_at
         WHERE user_task_aliases.task_id=excluded.task_id OR user_task_aliases.expires_at<=?5",
        params![task.session_id,alias,task.id,expires,now()],
    )?;
    if changed == 0 {
        return Err(PersistError::Conflict(
            "alias is already in use in this conversation",
        ));
    }
    Ok(())
}

fn resolve(db: &Connection, session: &str, reg: &Registration) -> Result<UserTask, PersistError> {
    let id = match (&reg.target_id,&reg.target_alias) {
        (Some(id),None) => id.clone(),
        (None,Some(alias)) => db.query_row(
            "SELECT task_id FROM user_task_aliases WHERE session_id=?1 AND alias=?2 AND expires_at>?3",
            params![session,alias,now()], |r|r.get(0)
        ).optional()?.ok_or(PersistError::Conflict("unknown or expired task alias; ask which task"))?,
        _ => return Err(PersistError::Conflict("choose one explicit task ID or alias")),
    };
    let task = query::get(db, &id)?;
    if task.session_id != session {
        return Err(PersistError::NotFound("user task".into()));
    }
    if (task.status == "done") != (reg.intent == Intent::Reopen) {
        return Err(PersistError::Conflict(
            "only explicit reopen can change a completed task",
        ));
    }
    if actions::has_pending(db, &id)? || coding::outstanding(db, &id)? {
        return Err(PersistError::Conflict(
            "inspect and resolve the pending action before continuing",
        ));
    }
    Ok(task)
}

pub(crate) fn register(
    db: &Connection,
    run: &TaskRecord,
    reg: &Registration,
) -> Result<(), PersistError> {
    let session = run
        .session_id
        .as_deref()
        .ok_or(PersistError::InvalidInput("missing task conversation"))?;
    let at = &run.created_at;
    let mut task = if reg.intent == Intent::New {
        if reg.target_id.is_some() || reg.target_alias.is_some() {
            return Err(PersistError::InvalidInput(
                "new task cannot target an existing task",
            ));
        }
        let id = format!("ut_{}", run.id);
        db.execute("INSERT INTO user_tasks(id,session_id,summary,status,last_run_id,revision,created_at,updated_at)
            VALUES(?1,?2,?3,'queued',?4,0,?5,?5)",params![id,session,reg.summary,run.id,at])?;
        query::get(db, &id)?
    } else {
        let mut current = resolve(db, session, reg)?;
        let previous = turns::task_by_id(db, &current.last_run_id)?;
        if let Some(previous) = previous {
            // A mutable active selection must never redirect an existing request.
            if previous.execution_dir != run.execution_dir {
                return Err(PersistError::Conflict(
                    "restore the original project before continuing this request",
                ));
            }
            if previous.status == "queued"
                && previous.attempts == 0
                && reg.intent == Intent::Correct
            {
                // Supersede only a still-unsent request, never a different queued task.
                turns::cancel_one(db, &previous.id, at)?;
                current = query::get(db, &current.id)?;
            } else if matches!(
                previous.status.as_str(),
                "queued" | "running" | "retry_wait" | "cancel_requested" | task_checkpoints::HELD
            ) && !(previous.status == "running"
                && reg.intent == Intent::Correct
                && previous.thread_id == run.thread_id)
            {
                // Only a correction on the same serialized lane can queue
                // behind a running version without dispatching concurrently.
                return Err(PersistError::Conflict(
                    "task already in progress; steer or stop that run first",
                ));
            }
        }
        if reg.intent == Intent::Correct || reg.summary_supplied {
            current.summary = reg.summary.clone();
        }
        current.status = "queued".into();
        current.blocker = None;
        current.outcome = None;
        current.last_run_id = run.id.clone();
        current
    };
    if let Some(alias) = &reg.alias {
        bind_alias(db, &task, alias)?;
    }
    db.execute(
        "INSERT INTO user_task_runs(run_id,task_id,call_id,source_digest) VALUES(?1,?2,?3,?4)",
        params![run.id, task.id, reg.call_id, reg.source_digest],
    )?;
    let summary_source = match (&reg.intent, reg.summary_supplied) {
        (_, true) => "supplied",
        (Intent::Resume | Intent::Reopen, false) => "preserved",
        _ => "excerpt",
    };
    let detail = json!({
        "intent":reg.intent, "source":if reg.call_id.is_some() {"voice"} else {"text"},
        "run_id":run.id,"call_id":reg.call_id,"summary":task.summary,
        "summary_source":summary_source,
        "request_ref":format!("run:{}",run.id)
    });
    write(db, &mut task, "request", detail, at)
}

pub(super) fn write(
    db: &Connection,
    task: &mut UserTask,
    kind: &str,
    mut detail: Value,
    at: &str,
) -> Result<(), PersistError> {
    task.revision += 1;
    task.updated_at = at.into();
    db.execute(
        "UPDATE user_tasks SET summary=?2,status=?3,blocker=?4,outcome=?5,last_run_id=?6,
        revision=?7,updated_at=?8 WHERE id=?1",
        params![
            task.id,
            task.summary,
            task.status,
            task.blocker,
            task.outcome,
            task.last_run_id,
            task.revision,
            at
        ],
    )?;
    detail["status"] = json!(task.status);
    detail["blocker"] = json!(task.blocker);
    detail["outcome"] = json!(task.outcome);
    db.execute("INSERT INTO user_task_events(task_id,revision,kind,detail_json,created_at) VALUES(?1,?2,?3,?4,?5)",
        params![task.id,task.revision,kind,detail.to_string(),at])?;
    Ok(())
}

pub(super) fn edit(db: &Connection, update: TaskEdit) -> Result<UserTask, PersistError> {
    let mut task = query::get(db, &update.task_id)?;
    if let Some(actor) = &update.actor {
        actor.check(db, &update.task_id)?;
        if !matches!(update.edit, Edit::Note { .. } | Edit::Queue { .. }) {
            return Err(PersistError::Conflict(
                "only a user may make this task decision",
            ));
        }
    }
    if task.revision != update.revision {
        return Err(PersistError::StaleRevision);
    }
    let mut detail = json!(&update.edit);
    detail["actor"] = json!(update.actor.as_ref().map_or("user", |_| "agent"));
    if task.status == "done"
        && !matches!(
            update.edit,
            Edit::Reopen | Edit::Note { .. } | Edit::BindAlias { .. }
        )
    {
        return Err(PersistError::Conflict(
            "explicitly reopen the completed task first",
        ));
    }
    let event = match update.edit {
        Edit::Note { .. } => "note",
        Edit::BindAlias { alias } => {
            bind_alias(db, &task, &alias)?;
            // Do not retain a temporary voice name in the permanent journal.
            detail = json!({"valid_minutes":ALIAS_MINUTES});
            "alias_bound"
        }
        Edit::Queue { blocker } => {
            task.status = "queued".into();
            task.blocker = blocker;
            "queued"
        }
        Edit::Activate => {
            task.status = "active".into();
            task.blocker = None;
            "activated"
        }
        Edit::Complete { outcome } => {
            if !query::deletable(db, &task.id)? {
                return Err(PersistError::Conflict(
                    "task has outstanding work; reconcile first",
                ));
            }
            task.status = "done".into();
            task.outcome = Some(outcome);
            task.blocker = None;
            "completed"
        }
        Edit::Reopen => {
            if task.status != "done" {
                return Err(PersistError::Conflict("task is already open"));
            }
            task.status = "queued".into();
            task.outcome = None;
            "reopened"
        }
    };
    write(db, &mut task, event, detail, &now())?;
    Ok(task)
}

pub(crate) fn on_run_event(
    db: &Connection,
    run: &TaskRecord,
    kind: &str,
    at: &str,
) -> Result<(), PersistError> {
    if run.source == coding_thread::SOURCE {
        return coding::observe(db, run, kind, at);
    }
    if kind == "prompt.queued" {
        return Ok(());
    }
    let Some(mut task) = query::by_run(db, &run.id)? else {
        return Ok(());
    };
    if task.status != "done" && task.last_run_id == run.id {
        match kind {
            "prompt.started" => {
                task.status = "active".into();
                task.blocker = None;
            }
            "prompt.completed" if task.blocker.is_none() && task.status == "active" => {
                if pending_steer(db, &task.id)? {
                    task.status = "queued".into();
                    task.blocker = Some("followup_queued".into());
                } else if coding::outstanding(db, &task.id)? {
                    task.blocker = Some("coding_in_progress".into());
                } else if actions::has_pending(db, &task.id)? {
                    task.blocker = Some("action_pending".into());
                } else {
                    task.status = "done".into();
                    // The execution result is a reference, never a claim that a particular
                    // external change was verified.
                    task.outcome = Some(format!("run_completed:{}", run.id));
                }
            }
            "prompt.cancel_requested" => task.blocker = Some("stopping".into()),
            "prompt.failed" | "prompt.cancelled" => {
                task.status = "queued".into();
                task.blocker = Some(
                    if run.needs_reconciliation() {
                        "needs_reconciliation"
                    } else if run
                        .last_error
                        .as_deref()
                        .is_some_and(|e| e.starts_with("blocked_by_uncertain_predecessor"))
                    {
                        "blocked_by_uncertain_predecessor"
                    } else if run.status == "cancelled" {
                        "cancelled"
                    } else {
                        "run_failed"
                    }
                    .into(),
                );
            }
            _ => {}
        }
    }
    write(
        db,
        &mut task,
        kind,
        json!({"run_id":run.id,"attempt":run.attempts,"run_status":run.status}),
        at,
    )
}

pub(crate) fn on_reconciliation(db: &Connection, run: &str, at: &str) -> Result<(), PersistError> {
    if let Some(child) = turns::task_by_id(db, run)?.filter(|t| t.source == coding_thread::SOURCE) {
        return coding::observe(db, &child, "reconciled", at);
    }
    if let Some(mut task) = query::by_run(db, run)? {
        if task.last_run_id == run && task.blocker.as_deref() == Some("needs_reconciliation") {
            task.blocker = Some("review_before_resume".into());
        }
        write(
            db,
            &mut task,
            "reconciled",
            json!({"run_id":run,"receipt_ref":format!("reconciliation:{run}")}),
            at,
        )?;
    }
    Ok(())
}

/// Store links to the provider event, never a second copy of tool input or
/// output. Non-terminal updates and token deltas stay in the run stream.
pub(crate) fn on_activity(
    db: &Connection,
    run: &TaskRecord,
    event: &EventRecord,
) -> Result<(), PersistError> {
    let status = match event.event_type.as_str() {
        "prompt.tool.started" => "running",
        "prompt.tool.completed" if event.data["status"] == "failed" => "failed",
        "prompt.tool.completed" => "completed",
        "prompt.tool.failed" => "failed",
        "prompt.approval.requested" => "approval_required",
        "prompt.approval.resolved" => "approval_resolved",
        "prompt.input.requested" => "input_required",
        "prompt.input.resolved" => "input_resolved",
        _ => return Ok(()),
    };
    let Some(mut task) = query::by_run(db, &run.id)? else {
        return Ok(());
    };
    let elapsed = chrono::DateTime::parse_from_rfc3339(&event.created_at)
        .ok()
        .zip(chrono::DateTime::parse_from_rfc3339(&run.created_at).ok())
        .map(|(at, start)| (at - start).num_milliseconds().max(0));
    let category = match event.data["kind"].as_str() {
        Some("cua") => "cua",
        Some("mcp") => "mcp",
        Some("fileChange") => "file_change",
        Some("commandExecution") => "command",
        Some("webSearch") => "search",
        _ => "runtime",
    };
    let detail = json!({"event_id":event.id,"run_id":run.id,"attempt":run.attempts,
        "category":category,"state":status,"elapsed_ms":elapsed});
    write(db, &mut task, &event.event_type, detail, &event.created_at)
}

fn pending_steer(db: &Connection, id: &str) -> Result<bool, PersistError> {
    Ok(db.query_row(
        "SELECT EXISTS(SELECT 1 FROM steer_inputs s JOIN user_task_runs m ON m.run_id=s.run_id
        WHERE m.task_id=?1 AND s.state IN ('queued','next_turn','sending','unconfirmed'))",
        [id],
        |r| r.get(0),
    )?)
}

pub(crate) fn on_steer(db: &Connection, run: &str, input: &SteerInput) -> Result<(), PersistError> {
    let Some(mut task) = query::by_run(db, run)? else {
        return Ok(());
    };
    if task.status == "done" || task.last_run_id != run {
        return Err(PersistError::Conflict("steering target no longer active"));
    }
    task.summary = input
        .content
        .split_whitespace()
        .collect::<Vec<_>>()
        .join(" ")
        .chars()
        .take(160)
        .collect();
    let detail = json!({"intent":"correct","request_ref":format!("steer:{}",input.id),
        "summary":task.summary,"summary_source":"excerpt","run_id":run});
    write(db, &mut task, "steer", detail, &now())
}

/// Keep the request attached to all its replacement runs without transferring
/// the original voice idempotency key, control receipts or action ownership.
pub(crate) fn on_rewind(
    db: &Connection,
    receipt: &task_checkpoints::RewindReceipt,
    at: &str,
) -> Result<(), PersistError> {
    let Some(mut task) = query::by_run(db, &receipt.previous_attempt_id)? else {
        return Ok(());
    };
    let released = receipt.decided_at.is_some();
    if !released {
        db.execute(
            "INSERT INTO user_task_runs(run_id,task_id) VALUES(?1,?2)",
            params![receipt.attempt_id, task.id],
        )?;
        // A later correction can already own the request. A historical
        // rewind must never grant its worker authority over that run.
        if task.last_run_id == receipt.previous_attempt_id {
            task.last_run_id.clone_from(&receipt.attempt_id);
        }
    }
    if task.last_run_id == receipt.attempt_id && task.status != "done" {
        task.status = if receipt.status == "completed" {
            "active"
        } else {
            "queued"
        }
        .into();
        task.blocker = receipt
            .needs_reconciliation
            .then(|| task_checkpoints::HELD.into());
    }
    write(
        db,
        &mut task,
        if released {
            "rewind_reconciled"
        } else {
            "rewind"
        },
        json!({"run_id":receipt.attempt_id,"previous_run_id":receipt.previous_attempt_id,
               "checkpoint_id":receipt.checkpoint_id,"run_status":receipt.status}),
        at,
    )
}

pub(crate) fn on_followup(
    db: &Connection,
    parent: &str,
    run: &TaskRecord,
    input: &str,
) -> Result<(), PersistError> {
    let Some(mut task) = query::by_run(db, parent)? else {
        return Ok(());
    };
    db.execute(
        "INSERT INTO user_task_runs(run_id,task_id) VALUES(?1,?2)",
        params![run.id, task.id],
    )?;
    task.last_run_id = run.id.clone();
    if task.status != "done" {
        task.status = "queued".into();
        task.blocker = None;
    }
    write(
        db,
        &mut task,
        "followup",
        json!({"parent_run_id":parent,"run_id":run.id,"request_ref":format!("steer:{input}")}),
        &run.created_at,
    )
}
