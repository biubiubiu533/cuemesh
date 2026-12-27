//! Hooks run under the existing lease check and writer reservation. In
//! particular a dispatch and its before-effect boundary commit together.
use super::*;

fn position(
    db: &Connection,
    session: &str,
    prompt_seq: Option<i64>,
) -> Result<SessionPosition, PersistError> {
    let (message_seq, event_seq) = db.query_row(
        "SELECT (SELECT MAX(seq) FROM messages WHERE session_id=?1),
                (SELECT MAX(seq) FROM events WHERE session_id=?1)",
        [session],
        |r| Ok((r.get(0)?, r.get(1)?)),
    )?;
    Ok(SessionPosition {
        session_id: session.into(),
        message_seq,
        event_seq,
        prompt_seq,
    })
}

fn workspace(db: &Connection, task: &TaskRecord) -> Result<Option<Value>, PersistError> {
    let (_, recorded) = read_settings(db, &format!("task_workspace:{}", task.id))?;
    let mut fields = serde_json::Map::new();
    if let Some(directory) = &task.execution_dir {
        fields.insert("execution_dir".into(), json!(directory));
    }
    // Do not expose the task context, free-form diagnostics or tool payloads.
    for key in ["mode", "checkout", "base_commit", "cwd", "class"] {
        if let Some(v) = recorded["workspace_mode"][key].as_str() {
            fields.insert(key.into(), json!(v));
        }
    }
    if task.kind == "team" {
        if let Some(instance) = task
            .context
            .as_ref()
            .and_then(|c| c["instance_id"].as_str())
        {
            fields.insert("instance_id".into(), json!(instance));
        }
    }
    Ok((!fields.is_empty()).then_some(Value::Object(fields)))
}

fn next_seq(db: &Connection, task_id: &str) -> Result<i64, PersistError> {
    let seq = db
        .query_row(
            "SELECT COALESCE(MAX(seq),0) FROM task_checkpoints WHERE task_id=?1",
            [task_id],
            |row| row.get::<i64>(0),
        )?
        .checked_add(1)
        .ok_or(PersistError::Conflict("checkpoint sequence exhausted"))?;
    Ok(seq)
}

fn new_checkpoint(
    db: &Connection,
    task: &TaskRecord,
    at: &str,
    name: Boundary,
    step: &str,
) -> Result<TaskCheckpoint, PersistError> {
    let task_id = root(db, &task.id)?;
    let seq = next_seq(db, &task_id)?;
    Ok(TaskCheckpoint {
        checkpoint_id: format!("cp_{task_id}_{seq}"),
        task_id,
        seq,
        attempt_id: task.id.clone(),
        attempt: task.attempts,
        agent_id: task.agent_id.clone(),
        worker_id: task.worker_id.clone(),
        name,
        step: step.into(),
        created_at: at.into(),
        session_position: None,
        workspace_ref: workspace(db, task)?,
        execution_node: binding(db, &task.id, task.attempts)?.map(|b| b.execution_node),
        receipts: Vec::new(),
        child_run_id: None,
        event_id: None,
        complete: false,
    })
}

fn append(db: &Connection, cp: TaskCheckpoint) -> Result<(), PersistError> {
    let boundary = serde_json::to_value(&cp.name)?;
    db.execute(
        "INSERT INTO task_checkpoints(task_id,seq,checkpoint_id,run_id,boundary,summary_json)
         VALUES(?1,?2,?3,?4,?5,?6)",
        params![
            cp.task_id,
            cp.seq,
            cp.checkpoint_id,
            cp.attempt_id,
            boundary.as_str(),
            serde_json::to_string(&cp)?
        ],
    )?;
    Ok(())
}

fn last(db: &Connection, run: &str) -> Result<Option<TaskCheckpoint>, PersistError> {
    let raw: Option<String> = db
        .query_row(
            "SELECT summary_json FROM task_checkpoints WHERE run_id=?1 ORDER BY seq DESC LIMIT 1",
            [run],
            |r| r.get(0),
        )
        .optional()?;
    Ok(raw.map(|s| serde_json::from_str(&s)).transpose()?)
}

/// A claim alone is insufficient. Other Store clients must pass the same
/// validation boundary as the server, including on a recovered lease.
fn require_validated_claim(db: &Connection, task: &TaskRecord) -> Result<(), PersistError> {
    if !task.id.starts_with(REWIND_PREFIX) {
        return Ok(());
    }
    let ready = db.query_row(
        "SELECT EXISTS(SELECT 1 FROM task_rewinds w
         JOIN task_checkpoint_bindings b ON b.run_id=w.run_id
         WHERE w.run_id=?1 AND b.attempt=?2 AND b.lease_generation=?3
           AND (w.reason IS NULL OR w.decided_at IS NOT NULL))",
        params![task.id, task.attempts, task.lease_generation],
        |r| r.get::<bool>(0),
    )?;
    if !ready {
        return Err(PersistError::Conflict(
            "rewind claim has not been validated",
        ));
    }
    Ok(())
}

pub(crate) fn record_dispatch(
    db: &Connection,
    task: &TaskRecord,
    user: &MessageRecord,
) -> Result<(), PersistError> {
    require_validated_claim(db, task)?;
    if last(db, &task.id)?.is_some_and(|cp| cp.attempt == task.attempts) {
        return Ok(());
    }
    let mut cp = new_checkpoint(
        db,
        task,
        &user.created_at,
        Boundary::BeforeSideEffect,
        "prompt",
    )?;
    let cutoff = origin(db, &task.id)?
        .and_then(|c| c.session_position)
        .and_then(|p| p.prompt_seq)
        .unwrap_or(user.seq);
    cp.session_position = Some(position(db, &user.session_id, Some(cutoff))?);
    append(db, cp)
}

pub(crate) fn record_progress(
    db: &Connection,
    task: &TaskRecord,
    event: &EventRecord,
) -> Result<(), PersistError> {
    let name = match event.event_type.as_str() {
        "prompt.approval.requested" | "openmausbot.needs_approval" => Boundary::WaitingForApproval,
        "prompt.input.requested" | "prompt.needs_input" => Boundary::WaitingForInput,
        "prompt.tool.started" => Boundary::BeforeSideEffect,
        "prompt.tool.completed"
            if matches!(
                event.data["status"].as_str(),
                Some("done" | "completed" | "success")
            ) =>
        {
            Boundary::StepCompleted
        }
        "dcc.mcp.tool" if event.data["success"] == true => Boundary::StepCompleted,
        _ => return Ok(()),
    };
    if Some(event.session_id.as_str()) != task.session_id.as_deref()
        || event.data["run_id"].as_str() != Some(&task.id)
    {
        return Err(PersistError::Conflict(
            "checkpoint event belongs to another run",
        ));
    }
    let step = event.data["tool_id"]
        .as_str()
        .or_else(|| event.data["tool_call_id"].as_str())
        .or_else(|| event.data["approval_id"].as_str())
        .or_else(|| event.data["request_id"].as_str())
        .or_else(|| event.data["tool"].as_str())
        .unwrap_or(&event.event_type);
    let mut cp = new_checkpoint(db, task, &event.created_at, name, step)?;
    let previous = last(db, &task.id)?;
    let prompt_seq = previous
        .as_ref()
        .and_then(|c| c.session_position.as_ref())
        .and_then(|p| p.prompt_seq);
    cp.session_position = Some(position(db, &event.session_id, prompt_seq)?);
    cp.receipts = previous.map(|c| c.receipts).unwrap_or_default();
    cp.event_id = Some(event.id.clone());
    if cp.name == Boundary::StepCompleted {
        cp.receipts.push(json!({"event_id":event.id,"step":step}));
    }
    if matches!(
        cp.name,
        Boundary::WaitingForApproval | Boundary::WaitingForInput
    ) && task.source == "team-workflow"
    {
        record_parent_wait(db, task, &cp)?;
    }
    append(db, cp)
}

/// The team has released its lease while the child waits. Only propagate a
/// wait through the recorded edge if the parent is still polling this child.
fn record_parent_wait(
    db: &Connection,
    child: &TaskRecord,
    wait: &TaskCheckpoint,
) -> Result<(), PersistError> {
    let Some(link) = lineage::parent(db, &child.id)? else {
        return Ok(());
    };
    let Some(mut parent) = last(db, &link.parent_run_id)? else {
        return Ok(());
    };
    if parent.child_run_id.as_deref() != Some(child.id.as_str())
        || !turns::task_by_id(db, &link.parent_run_id)?.is_some_and(|t| {
            t.kind == "team" && matches!(t.status.as_str(), "running" | "queued" | "retry_wait")
        })
    {
        return Ok(());
    }
    parent.seq = next_seq(db, &parent.task_id)?;
    parent.checkpoint_id = format!("cp_{}_{}", parent.task_id, parent.seq);
    parent.name.clone_from(&wait.name);
    parent.created_at.clone_from(&wait.created_at);
    parent.event_id.clone_from(&wait.event_id);
    parent.session_position.clone_from(&wait.session_position);
    append(db, parent)
}

pub(crate) fn record_completion(
    db: &Connection,
    task: &TaskRecord,
    output: Option<&MessageRecord>,
) -> Result<(), PersistError> {
    let Some(session) = task.session_id.as_deref() else {
        return Ok(());
    };
    let mut cp = new_checkpoint(
        db,
        task,
        &task.updated_at,
        Boundary::StepCompleted,
        "prompt",
    )?;
    let previous = last(db, &task.id)?;
    let prompt_seq = previous
        .as_ref()
        .and_then(|c| c.session_position.as_ref())
        .and_then(|p| p.prompt_seq);
    cp.session_position = Some(position(db, session, prompt_seq)?);
    cp.receipts = previous.map(|c| c.receipts).unwrap_or_default();
    cp.receipts
        .push(json!({"step":"prompt","run_id":task.id,"message_id":output.map(|m| &m.id)}));
    cp.complete = true;
    append(db, cp)
}

pub(crate) fn record_team(
    db: &Connection,
    task: &TaskRecord,
    at: &str,
    state: &Value,
) -> Result<(), PersistError> {
    require_validated_claim(db, task)?;
    // Older store consumers can persist opaque checkpoints. Only the version
    // with a workflow and ordered step results is safe to offer for rewind.
    let Some(steps) = task
        .context
        .as_ref()
        .and_then(|c| c["workflow"]["steps"].as_array())
    else {
        return Ok(());
    };
    let Some(results) = state["results"].as_array() else {
        return Ok(());
    };
    if results.iter().any(|result| !result["error"].is_null()) {
        // An assertion failure is not a completed step. Its reservation still
        // protects every rewind across the failed or ambiguous call.
        return Ok(());
    }
    let child = state["child_run"].as_str();
    let (name, index) = if state["active"] == true {
        (
            if child.is_some() {
                Boundary::WaitingForChild
            } else {
                Boundary::BeforeSideEffect
            },
            results.len(),
        )
    } else if !results.is_empty() {
        (Boundary::StepCompleted, results.len() - 1)
    } else {
        return Ok(());
    };
    let step = steps
        .get(index)
        .and_then(|s| s["id"].as_str())
        .ok_or(PersistError::Conflict(
            "invalid workflow checkpoint position",
        ))?;
    let mut cp = new_checkpoint(db, task, at, name, step)?;
    cp.child_run_id = child.map(str::to_owned);
    cp.complete = results.len() == steps.len();
    let recorded: i64 = db.query_row(
        "SELECT COUNT(*) FROM task_step_receipts WHERE run_id=?1",
        [&task.id],
        |r| r.get(0),
    )?;
    if recorded > results.len() as i64 {
        return Err(PersistError::Conflict(
            "workflow cannot discard committed steps",
        ));
    }
    for (i, result) in results.iter().enumerate() {
        if steps
            .get(i)
            .is_none_or(|s| s["id"] != result["id"] || s["agent_id"] != result["agent_id"])
        {
            return Err(PersistError::Conflict(
                "workflow receipt does not match step",
            ));
        }
        // A run upgraded mid-workflow can have more than one earlier result.
        if i >= recorded as usize {
            db.execute(
                "INSERT INTO task_step_receipts(run_id,step_index,result_json) VALUES(?1,?2,?3)",
                params![task.id, i as i64, result.to_string()],
            )?;
        }
        cp.receipts.push(json!({"step":result["id"],"request_id":result["request_id"],"run_id":result["run_id"]}));
    }
    let related = child.or_else(|| results.last().and_then(|r| r["run_id"].as_str()));
    if let Some(run) = related {
        if let Some(session) = turns::task_by_id(db, run)?.and_then(|t| t.session_id) {
            cp.session_position = Some(position(db, &session, None)?);
        }
    }
    append(db, cp)
}
