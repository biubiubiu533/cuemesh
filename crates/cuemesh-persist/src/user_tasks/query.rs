use super::*;

const FIELDS: &str = "u.id,u.session_id,u.summary,u.status,u.blocker,u.outcome,u.last_run_id,u.revision,u.created_at,u.updated_at";

fn row(r: &db::Row<'_, '_>) -> rusqlite::Result<UserTask> {
    Ok(UserTask {
        id: r.get(0)?,
        session_id: r.get(1)?,
        summary: r.get(2)?,
        status: r.get(3)?,
        blocker: r.get(4)?,
        outcome: r.get(5)?,
        last_run_id: r.get(6)?,
        revision: r.get(7)?,
        created_at: r.get(8)?,
        updated_at: r.get(9)?,
    })
}

pub(super) fn get(db: &Connection, id: &str) -> Result<UserTask, PersistError> {
    db.query_row(
        &format!("SELECT {FIELDS} FROM user_tasks u WHERE u.id=?1"),
        [id],
        row,
    )
    .optional()?
    .ok_or_else(|| PersistError::NotFound("user task".into()))
}

pub(super) fn by_run(db: &Connection, run: &str) -> Result<Option<UserTask>, PersistError> {
    Ok(db
        .query_row(
            &format!(
                "SELECT {FIELDS} FROM user_tasks u JOIN user_task_runs r ON r.task_id=u.id
                  WHERE r.run_id=?1"
            ),
            [run],
            row,
        )
        .optional()?)
}

pub(super) fn list(db: &Connection, filter: Filter) -> Result<Vec<UserTask>, PersistError> {
    if !matches!(
        filter.status.as_deref(),
        None | Some("queued" | "active" | "done")
    ) {
        return Err(PersistError::InvalidInput("unknown user task status"));
    }
    let term = filter.query.as_deref().unwrap_or_default().trim();
    if term.len() > 256 || term.chars().any(char::is_control) {
        return Err(PersistError::InvalidInput("invalid user task search"));
    }
    let pattern = format!(
        "%{}%",
        term.replace('!', "!!")
            .replace('%', "!%")
            .replace('_', "!_")
    );
    let sql = format!(
        "SELECT {FIELDS} FROM user_tasks u
        WHERE (?1='' OR u.session_id=?1) AND (?2='' OR u.status=?2)
        AND (?3=0 OR u.status<>'done')
        AND (?4='%%' OR lower(u.summary) LIKE lower(?4) ESCAPE '!'
             OR lower(u.id) LIKE lower(?4) ESCAPE '!'
             OR EXISTS(SELECT 1 FROM user_task_events e WHERE e.task_id=u.id AND e.kind='note'
                       AND lower(e.detail_json) LIKE lower(?4) ESCAPE '!'))
        ORDER BY u.updated_at DESC,u.id LIMIT ?5 OFFSET ?6"
    );
    let items = db
        .prepare(&sql)?
        .query_map(
            params![
                filter.session_id.unwrap_or_default(),
                filter.status.unwrap_or_default(),
                i64::from(filter.open_only),
                pattern,
                filter.limit.clamp(1, 100),
                filter.offset.max(0)
            ],
            row,
        )?
        .collect::<Result<Vec<_>, _>>()?;
    Ok(items)
}

pub(super) fn detail(db: &Connection, id: &str, bounded: bool) -> Result<TaskDetail, PersistError> {
    let task = get(db, id)?;
    // Preserve the original reference and most recent notes even if the last
    // turn produced many tool events. Only explicit user reads load all rows.
    let floor = if bounded {
        task.revision.saturating_sub(24)
    } else {
        0
    };
    let history = db
        .prepare(
            "SELECT revision,kind,detail_json,created_at FROM user_task_events
             WHERE task_id=?1 AND (revision=1 OR revision>?2 OR revision IN
                (SELECT revision FROM user_task_events WHERE task_id=?1 AND kind='note'
                 ORDER BY revision DESC LIMIT 5))
             ORDER BY revision",
        )?
        .query_map(params![id, floor], |r| {
            Ok(TaskEvent {
                revision: r.get(0)?,
                kind: r.get(1)?,
                detail: r.get(2)?,
                created_at: r.get(3)?,
            })
        })?
        .collect::<Result<Vec<_>, _>>()?;
    let limit = if bounded { 10_i64 } else { i64::MAX };
    let sql =
        "SELECT t.id,m.call_id,t.status,t.last_error,a.acknowledged_at,t.created_at,t.updated_at
         FROM user_task_runs m JOIN tasks t ON m.run_id=t.id
         LEFT JOIN prompt_reconciliations a ON a.run_id=t.id AND a.session_id=t.session_id
         WHERE m.task_id=?1 ORDER BY t.created_at DESC,t.id DESC LIMIT ?2";
    let mut runs = db
        .prepare(sql)?
        .query_map(params![id, limit], |r| {
            let reconciled_at: Option<String> = r.get(4)?;
            let status: String = r.get(2)?;
            // A held rewind needs its own owner decision even if the
            // previous provider attempt has already been reconciled.
            let needs_reconciliation = status == task_checkpoints::HELD
                || (reconciled_at.is_none()
                    && r.get::<Option<String>>(3)?.as_deref()
                        == Some(cuemesh_core::RECONCILIATION_REQUIRED_ERROR));
            Ok(RunReceipt {
                run_id: r.get(0)?,
                call_id: r.get(1)?,
                status,
                needs_reconciliation,
                reconciled_at,
                created_at: r.get(5)?,
                updated_at: r.get(6)?,
            })
        })?
        .collect::<Result<Vec<_>, _>>()?;
    runs.reverse();
    Ok(TaskDetail {
        task,
        history,
        runs,
        actions: actions::list(db, id, limit)?,
        coding_runs: coding::list(db, id, limit)?,
    })
}

// A pending or unknown write must retain its deduplication record. Task erasure
// never alters the existing conversation, execution or reconciliation receipts.
const SAFE_TO_DELETE: &str = "NOT EXISTS (
    SELECT 1 FROM user_task_runs m JOIN tasks r ON r.id=m.run_id
    WHERE m.task_id=u.id AND (r.status NOT IN ('completed','failed','cancelled')
      OR (r.last_error=?1 AND NOT EXISTS (SELECT 1 FROM prompt_reconciliations p WHERE p.run_id=r.id))))
    AND NOT EXISTS (SELECT 1 FROM steer_inputs s JOIN user_task_runs m ON m.run_id=s.run_id
        WHERE m.task_id=u.id AND s.state IN ('queued','next_turn','sending','unconfirmed'))
    AND NOT EXISTS (SELECT 1 FROM user_task_runs m JOIN run_lineage l ON l.parent_run_id=m.run_id
        JOIN tasks c ON c.id=l.run_id WHERE m.task_id=u.id AND c.source='coding_thread'
        AND (c.status NOT IN ('completed','failed','cancelled') OR
            (c.last_error=?1 AND NOT EXISTS (SELECT 1 FROM prompt_reconciliations p WHERE p.run_id=c.id))))
    AND NOT EXISTS (SELECT 1 FROM user_task_actions a WHERE a.task_id=u.id
        AND a.state NOT IN ('completed','failed','cancelled'))";

pub(super) fn deletable(db: &Connection, id: &str) -> Result<bool, PersistError> {
    Ok(db.query_row(
        &format!("SELECT EXISTS(SELECT 1 FROM user_tasks u WHERE u.id=?2 AND {SAFE_TO_DELETE})"),
        params![cuemesh_core::RECONCILIATION_REQUIRED_ERROR, id],
        |r| r.get(0),
    )?)
}

pub(super) fn remove(db: &Connection, id: &str) -> Result<(), PersistError> {
    // Explicit deletion also covers in-memory SQLite connections without FK enforcement.
    for table in [
        "user_task_actions",
        "user_task_runs",
        "user_task_events",
        "user_task_aliases",
    ] {
        db.execute(&format!("DELETE FROM {table} WHERE task_id=?1"), [id])?;
    }
    db.execute("DELETE FROM user_tasks WHERE id=?1", [id])?;
    Ok(())
}

pub(super) fn prune(db: &Connection, cutoff: &str) -> Result<usize, PersistError> {
    let ids = db
        .prepare(&format!(
            "SELECT u.id FROM user_tasks u WHERE u.status='done' AND u.updated_at<?2
         AND {SAFE_TO_DELETE} ORDER BY u.updated_at LIMIT 500"
        ))?
        .query_map(
            params![cuemesh_core::RECONCILIATION_REQUIRED_ERROR, cutoff],
            |r| r.get::<String>(0),
        )?
        .collect::<Result<Vec<_>, _>>()?;
    for id in &ids {
        remove(db, id)?;
    }
    db.execute(
        "DELETE FROM user_task_aliases WHERE expires_at<=?1",
        [now()],
    )?;
    db.execute(
        "DELETE FROM user_task_calls WHERE connected_at<?1",
        [cutoff],
    )?;
    db.execute(
        "DELETE FROM live_control_receipts WHERE created_at<?1",
        [cutoff],
    )?;
    Ok(ids.len())
}
