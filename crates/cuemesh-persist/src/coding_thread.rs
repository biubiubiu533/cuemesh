//! A coding request is owned by the originating conversation, even when a
//! reconnect attaches a different turn to it. Keep its first run, thread
//! metadata, lineage and receipt under the same database write reservation.
use super::*;
use serde_json::json;

pub const SOURCE: &str = "coding_thread";
pub const THREADS_KEY: &str = "session_threads";

#[derive(Clone)]
pub struct Admission {
    pub origin_session_id: String,
    pub origin_run_id: String,
    pub lease_generation: i64,
    pub request_key: String,
    pub fingerprint: String,
    pub new_thread: bool,
    /// New thread metadata, or the exact preflight snapshot of the empty target.
    pub thread_meta: Value,
    pub task: TaskRecord,
    pub binding: provenance::SessionProvenance,
}

pub fn receipt_key(request_key: &str) -> String {
    format!("coding_request:{request_key}")
}

pub fn replay_id<'a>(receipt: &'a Value, fingerprint: &str) -> Result<&'a str, PersistError> {
    if receipt["fingerprint"] != fingerprint {
        return Err(PersistError::Conflict(
            "idempotency key already used for a different coding request",
        ));
    }
    receipt["run_id"].as_str().ok_or(PersistError::Conflict(
        "coding request receipt is incomplete",
    ))
}

pub fn summary_id(run: &str) -> String {
    format!("msg_{run}_coding_result")
}

pub(super) fn verify_receipt(db: &Connection, task: &TaskRecord) -> Result<(), PersistError> {
    let key = task
        .context
        .as_ref()
        .and_then(|ctx| ctx["coding_request"].as_str())
        .ok_or(PersistError::InvalidInput("reserved coding task source"))?;
    let (_, receipt) = read_settings(db, &receipt_key(key))?;
    if receipt["run_id"] != task.id {
        return Err(PersistError::InvalidInput("invalid coding task receipt"));
    }
    Ok(())
}

pub(super) fn admit(db: &Connection, req: &Admission) -> Result<TaskRecord, PersistError> {
    let tx = db.begin(true)?;
    let task = &req.task;
    let target = task
        .session_id
        .as_deref()
        .ok_or(PersistError::InvalidInput("missing coding thread"))?;
    let origin = turns::task_by_id(&tx, &req.origin_run_id)?
        .ok_or(PersistError::Conflict("missing originating turn"))?;
    if origin.agent_id != task.agent_id
        || origin.session_id.as_deref() != Some(&req.origin_session_id)
        || origin.lease_generation != req.lease_generation
        || turns::active_task(&tx, &origin, &now())?.as_deref() != Some("running")
        || task.source != SOURCE
        || target == req.origin_session_id
    {
        return Err(PersistError::Conflict("invalid or stale coding dispatch"));
    }

    let key = receipt_key(&req.request_key);
    let (revision, receipt) = read_settings(&tx, &key)?;
    if revision != 0 {
        let id = replay_id(&receipt, &req.fingerprint)?;
        return turns::task_by_id(&tx, id)?.ok_or_else(|| PersistError::NotFound(id.into()));
    }

    let (_, mut threads) = read_settings(&tx, THREADS_KEY)?;
    if req.new_thread {
        tx.execute(
            "INSERT INTO sessions(id,agent_id,status,created_at,updated_at,closed_at)
             VALUES (?1,?2,'open',?3,?3,NULL)",
            params![target, task.agent_id, task.created_at],
        )?;
        sync::capture_session(&tx, target)?;
        turns::write_event(
            &tx,
            &EventRecord {
                id: format!("evt_{}_thread", task.id),
                session_id: target.to_owned(),
                seq: 0,
                event_type: "session.created".into(),
                data: json!({"session_id":target}),
                created_at: task.created_at.clone(),
            },
        )?;
        threads
            .as_object_mut()
            .ok_or(PersistError::Conflict("invalid thread metadata"))?
            .insert(target.into(), req.thread_meta.clone());
        write_settings(&tx, THREADS_KEY, &threads)?;
    } else {
        // Another dispatch, user message, archive or project change may have
        // raced the preflight. Never queue behind work on a supposedly empty thread.
        let available = tx.query_row(
            "SELECT EXISTS(SELECT 1 FROM sessions s WHERE s.id=?1 AND s.agent_id=?2
                AND s.status='open'
                AND NOT EXISTS(SELECT 1 FROM messages WHERE session_id=s.id)
                AND NOT EXISTS(SELECT 1 FROM tasks WHERE session_id=s.id))",
            params![target, task.agent_id],
            |r| r.get::<bool>(0),
        )?;
        if !available || threads.get(target) != Some(&req.thread_meta) {
            return Err(PersistError::Conflict(
                "coding thread has changed or is already in use",
            ));
        }
    }
    write_checkpoint(
        &tx,
        &RunCheckpoint {
            key,
            revision: 0,
            value: json!({"run_id":task.id,"fingerprint":req.fingerprint}),
        },
    )?;
    // This dispatch may arrive through a later MCP request. Attribute the
    // child to the verified origin lease, never to its caller's metadata.
    let origin_subject = quota::Subject::for_run(&tx, &origin.id)?;
    let admission = super::Admission {
        goal: None,
        // A voice interruption may cancel the originating turn. Explicit
        // cancellation of this independent run is still available by ID.
        parent: Some((origin.id, ABANDON.into())),
    };
    origin_subject.sync_scope(|| turns::admit_new(&tx, task, Some(&admission)))?;
    provenance::bind_in(&tx, task, &req.binding)?;
    // An origin client can recover the references from its normal event
    // cursor even when it disconnected before the MCP response arrived.
    let context = task.context.as_ref().unwrap_or(&Value::Null);
    turns::write_event(
        &tx,
        &EventRecord {
            id: format!("evt_{}_coding_queued", task.id),
            session_id: req.origin_session_id.clone(),
            seq: 0,
            event_type: "coding.queued".into(),
            data: json!({
                "run_id":task.id, "session_id":target, "origin_run_id":req.origin_run_id,
                "project_id":context["project_id"], "title":context["coding_title"]
            }),
            created_at: task.created_at.clone(),
        },
    )?;
    tx.commit()?;
    Ok(task.clone())
}

/// Called inside every terminal transition, including queue cancellation,
/// goal exhaustion and expired-lease recovery. No second model invocation
/// or client connection is required. write_message deduplicates by ID and
/// emits a normal message.created event only on the first delivery.
pub(super) fn report(
    db: &Connection,
    task: &TaskRecord,
    output: Option<&str>,
) -> Result<(), PersistError> {
    let Some(link) = lineage::parent(db, &task.id)? else {
        return Ok(());
    };
    let Some(origin) = turns::task_by_id(db, &link.parent_run_id)?
        .filter(|parent| parent.agent_id == task.agent_id)
        .and_then(|parent| parent.session_id)
    else {
        return Ok(());
    };
    let Some(target) = task.session_id.as_deref() else {
        return Ok(());
    };
    let text = match (task.status.as_str(), output) {
        ("completed", Some(id)) => db
            .query_row(
                "SELECT substr(content,1,1025) FROM messages WHERE session_id=?1 AND id=?2 AND role='assistant'",
                params![target, id],
                |r| r.get::<String>(0),
            )
            .optional()?,
        _ => task.last_error.clone(),
    };
    // Provider text and errors have already passed through the stream privacy
    // filter. Never include the original prompt, context or command logs.
    let title = task
        .context
        .as_ref()
        .and_then(|c| c["coding_title"].as_str())
        .unwrap_or("Coding task");
    let mut content = format!(
        "{title} — {} (thread {}, run {}).",
        task.status, target, task.id
    );
    if let Some(detail) = text.as_deref().map(str::trim).filter(|s| !s.is_empty()) {
        content.push('\n');
        let mut chars = detail.chars();
        content.extend(chars.by_ref().take(1024));
        if chars.next().is_some() {
            content.push('…');
        }
    }
    turns::write_message(
        db,
        &MessageRecord {
            id: summary_id(&task.id),
            session_id: origin,
            role: "assistant".into(),
            content,
            seq: 0,
            created_at: task.updated_at.clone(),
            context: Some(json!({
                "kind":"other", "app":"cuemesh", "coding_result":{
                    "session_id":target, "run_id":task.id, "origin_run_id":link.parent_run_id,
                    "status":task.status, "needs_reconciliation":task.needs_reconciliation(),
                    "message_id":output.filter(|_| task.status == "completed")
                }
            })),
        },
        None,
    )?;
    Ok(())
}
