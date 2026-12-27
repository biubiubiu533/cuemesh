//! Serialize routing with the scheduler. An ordinary message may create a turn
//! or join its FIFO, but a retry must never do both.
use super::*;

/// Prefer the oldest unconsumed coordination queue. A dispatcher can finish
/// before the next claim, or its first follow-up can be running while older
/// siblings are still waiting. In either gap new messages belong at the tail.
fn recipient(
    tx: &Connection,
    session: &str,
    agent: &str,
    live: Option<&str>,
) -> Result<Option<TaskRecord>, PersistError> {
    let lane = format!("{session}:lane:dispatcher");
    let frontdesk = format!("{session}:lane:frontdesk_");
    let backlog = tx
        .query_row(
            "SELECT t.id FROM steer_inputs i JOIN tasks t ON t.id=i.run_id
         WHERE i.state IN ('queued','sending','starting','next_turn')
           AND t.session_id=?1 AND t.agent_id=?2 AND t.kind='prompt'
           AND t.status IN ('queued','running','retry_wait','completed','failed')
           AND (t.thread_id=?3 OR (substr(t.thread_id,1,length(?4))=?4
                AND substr(i.key_hash,1,9)='dispatch:'))
         ORDER BY i.created_at,i.seq,t.id LIMIT 1",
            params![session, agent, lane, frontdesk],
            |r| r.get::<String>(0),
        )
        .optional()?;
    if let Some(id) = backlog {
        return Ok(turns::task_by_id(tx, &id)?);
    }
    // A non-steerable frontdesk must not block the dedicated dispatcher.
    // Only allow a live write to the exact turn checked by the server.
    Ok(tx
        .query_row(
            &format!(
                "SELECT {TASK_COLUMNS} FROM tasks
         WHERE session_id=?1 AND agent_id=?2 AND kind='prompt'
           AND status IN ('queued','running','retry_wait')
           AND (thread_id=?3 OR (id=?4 AND status='running' AND substr(thread_id,1,length(?5))=?5))
         ORDER BY (thread_id=?3) DESC,created_at,id LIMIT 1"
            ),
            params![session, agent, lane, live, frontdesk],
            task_from_row,
        )
        .optional()?)
}

pub(super) fn submit(
    db: &Connection,
    turn: &TaskRecord,
    key_hash: &str,
    mut input: SteerInput,
    live: Option<&str>,
) -> Result<(TaskRecord, Option<SteerInput>), PersistError> {
    let session = turn
        .session_id
        .as_deref()
        .ok_or(PersistError::InvalidInput("missing dispatcher session"))?;
    let fingerprint = input
        .fingerprint
        .clone()
        .ok_or(PersistError::InvalidInput("missing dispatcher fingerprint"))?;
    if turn.kind != "prompt"
        || turn.status != "queued"
        || turn.thread_id.as_deref() != Some(&format!("{session}:lane:dispatcher"))
    {
        return Err(PersistError::InvalidInput("invalid dispatcher turn"));
    }
    // prompt_requests already maps a session request to its durable run. The
    // control character is forbidden in public idempotency keys. The matching
    // steer_inputs row, when present, identifies delivery to an existing run.
    let receipt_key = format!("\u{1f}{key_hash}");
    let tx = db.begin(true)?;
    if let Some((id, previous)) = tx
        .query_row(
            "SELECT task_id,fingerprint FROM prompt_requests WHERE session_id=?1 AND key=?2",
            params![session, receipt_key],
            |r| Ok((r.get::<String>(0)?, r.get::<String>(1)?)),
        )
        .optional()?
    {
        if previous != fingerprint {
            return Err(PersistError::Conflict(
                "dispatcher key reused for a different message",
            ));
        }
        let stored =
            turns::task_by_id(&tx, &id)?.ok_or_else(|| PersistError::NotFound(id.clone()))?;
        let delivery = lookup(&tx, &id, key_hash)?;
        return Ok((stored, delivery));
    }
    if !session_open(&tx, session)? {
        return Err(PersistError::Conflict(
            "dispatcher session is closed or requires reconciliation",
        ));
    }
    let (task, delivery) = if let Some(task) = recipient(&tx, session, &turn.agent_id, live)? {
        if task.status != "running" || live != Some(task.id.as_str()) {
            input.state = "next_turn".into();
        }
        insert(&tx, &task.id, key_hash, &input)?;
        (task, Some(input))
    } else {
        turns::admit_new(&tx, turn, None)?;
        (turn.clone(), None)
    };
    tx.execute(
        "INSERT INTO prompt_requests(session_id,key,fingerprint,task_id) VALUES(?1,?2,?3,?4)",
        params![session, receipt_key, fingerprint, task.id],
    )?;
    tx.commit()?;
    Ok((task, delivery))
}
