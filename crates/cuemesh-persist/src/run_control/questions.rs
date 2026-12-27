//! A question is a durable notification fenced to a single prompt attempt.
//! Its answer goes directly to the waiting runtime. Never persist its values.
use super::*;
use serde::Serialize;

#[derive(Clone, Serialize)]
pub struct Question {
    pub request_id: String,
    pub run_id: String,
    pub session_id: String,
    pub attempt: i64,
    pub question: String,
    pub requested_schema: Value,
    pub created_at: String,
    pub expires_at: String,
}

pub(super) fn ask(tx: &Connection, task: &TaskRecord, q: &Question) -> Result<(), PersistError> {
    let at = now();
    if q.run_id != task.id
        || task.session_id.as_ref() != Some(&q.session_id)
        || task.attempts != q.attempt
        || q.expires_at <= q.created_at
        || turns::active_task(tx, task, &at)?.as_deref() != Some("running")
    {
        return Err(PersistError::Conflict(
            "input request has no active prompt attempt",
        ));
    }
    tx.execute(
        "INSERT INTO run_questions(request_id,run_id,session_id,attempt,lease_generation,
        question,schema_json,created_at,expires_at,status)
        VALUES(?1,?2,?3,?4,?5,?6,?7,?8,?9,'pending')",
        params![
            q.request_id,
            q.run_id,
            q.session_id,
            q.attempt,
            task.lease_generation,
            q.question,
            q.requested_schema.to_string(),
            q.created_at,
            q.expires_at
        ],
    )?;
    tx.execute(
        "UPDATE tasks SET waiting_reason='waiting_for_input' WHERE id=?1",
        [&q.run_id],
    )?;
    let mut data = serde_json::to_value(q)?;
    data["expiry_policy"] = json!("decline_and_resume");
    let event = EventRecord {
        id: format!("evt_{}_requested", q.request_id),
        session_id: q.session_id.clone(),
        seq: 0,
        event_type: "prompt.input.requested".into(),
        data,
        created_at: q.created_at.clone(),
    };
    turns::write_runtime_event(tx, task, &event)?;
    handoff::transition(tx, task, "needs_input", Some(&event.id), &q.created_at)
}

pub(super) fn pending(
    db: &Connection,
    run: Option<&str>,
    limit: i64,
) -> Result<Vec<Question>, PersistError> {
    let mut stmt = db.prepare(
        "SELECT q.request_id,q.run_id,q.session_id,q.attempt,q.question,q.schema_json,q.created_at,q.expires_at
         FROM run_questions q JOIN tasks t ON t.id=q.run_id
         WHERE q.status='pending' AND q.expires_at>?1 AND t.status='running' AND t.lease_until>?1
           AND q.attempt=t.attempts AND q.lease_generation=t.lease_generation
           AND (CAST(?2 AS TEXT) IS NULL OR q.run_id=?2)
         ORDER BY q.created_at DESC, q.request_id LIMIT ?3"
    )?;
    let rows = stmt.query_map(params![now(), run, limit.clamp(1, 100)], |r| {
        Ok(Question {
            request_id: r.get(0)?,
            run_id: r.get(1)?,
            session_id: r.get(2)?,
            attempt: r.get(3)?,
            question: r.get(4)?,
            requested_schema: r.get(5)?,
            created_at: r.get(6)?,
            expires_at: r.get(7)?,
        })
    })?;
    Ok(rows.collect::<Result<_, _>>()?)
}

pub(super) fn resolve(
    tx: &Connection,
    task: &TaskRecord,
    request: &str,
    outcome: &str,
    at: &str,
) -> Result<bool, PersistError> {
    let changed = tx.execute(
        "UPDATE run_questions SET status=?1,resolved_at=?2
         WHERE request_id=?3 AND run_id=?4 AND status='pending' AND attempt=?5
           AND lease_generation=?6 AND (?1<>'answered' OR expires_at>?2)",
        params![
            outcome,
            at,
            request,
            task.id,
            task.attempts,
            task.lease_generation
        ],
    )?;
    if changed == 0 {
        return Ok(false);
    }
    tx.execute(
        "UPDATE tasks SET waiting_reason=NULL WHERE id=?1 AND waiting_reason='waiting_for_input'",
        [&task.id],
    )?;
    let event = EventRecord {
        id: format!("evt_{request}_resolved"),
        session_id: task
            .session_id
            .clone()
            .ok_or(PersistError::InvalidInput("question requires session"))?,
        seq: 0,
        event_type: "prompt.input.resolved".into(),
        data: json!({"run_id":task.id,"attempt":task.attempts,"request_id":request,"outcome":outcome}),
        created_at: at.into(),
    };
    turns::write_runtime_event(tx, task, &event)?;
    // Retract a queued parent notification immediately on cancellation,
    // even when the child worker still needs to acknowledge the stop.
    if matches!(outcome, "answered" | "expired" | "cancelled") {
        handoff::transition(tx, task, "running", None, at)?;
    }
    Ok(true)
}

pub(super) fn interrupt(
    tx: &Connection,
    task: &TaskRecord,
    at: &str,
    reason: &str,
) -> Result<(), PersistError> {
    let pending = tx
        .query_row(
            "SELECT request_id FROM run_questions WHERE run_id=?1 AND status='pending'",
            [&task.id],
            |r| r.get::<String>(0),
        )
        .optional()?;
    if let Some(request) = pending {
        resolve(tx, task, &request, reason, at)?;
    }
    Ok(())
}
