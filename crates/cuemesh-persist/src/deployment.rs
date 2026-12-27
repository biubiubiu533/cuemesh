//! The scheduler stores opaque, server-authored admission snapshots. A
//! generation points at the exact snapshot selected for that claim, even if
//! recovery subsequently reuses an attempt number or changes the agent.
use super::*;
use serde_json::json;

pub fn deployment_key(id: &str) -> String {
    format!("deployment:v1:{id}")
}

/// An instruction on the private, server-created admission only. Consume it
/// on insert, after idempotency resolution. A claim, rewind or steer must
/// never replay the instruction or override an explicit session update.
const PIN: &str = "pin_session_project";

pub fn stage_session_project(
    task: &mut TaskRecord,
    project_id: String,
) -> Result<(), PersistError> {
    let snapshot = task
        .deployment_admission
        .as_mut()
        .and_then(|data| data.get_mut(&task.agent_id))
        .and_then(Value::as_object_mut)
        .ok_or(PersistError::InvalidInput(
            "missing deployment for session project",
        ))?;
    snapshot.insert(PIN.into(), Value::String(project_id));
    Ok(())
}

fn pin_project(db: &Connection, task: &TaskRecord, project_id: Value) -> Result<(), PersistError> {
    let conflict = || PersistError::Conflict("session project changed during admission");
    let id = task.session_id.as_deref().ok_or_else(conflict)?;
    let path = task
        .execution_dir
        .as_deref()
        .filter(|p| !p.is_empty())
        .ok_or_else(conflict)?;
    if task.kind != "prompt"
        || !project_id.as_str().is_some_and(|p| !p.is_empty())
        || !db.query_row(
            "SELECT EXISTS(SELECT 1 FROM sessions WHERE id=?1 AND agent_id=?2 AND status='open')",
            params![id, task.agent_id],
            |row| row.get::<bool>(0),
        )?
    {
        return Err(conflict());
    }
    let key = coding_thread::THREADS_KEY;
    let (revision, mut threads) = read_settings(db, key)?;
    let meta = threads
        .as_object_mut()
        .ok_or_else(conflict)?
        .entry(id)
        .or_insert_with(|| json!({}));
    if !meta.is_object() || meta["deleted"] == true || !meta["worktree_path"].is_null() {
        return Err(conflict());
    }
    if !meta["project_dir"].is_null() || !meta["project_id"].is_null() {
        if meta["project_dir"] == path && meta["project_id"] == project_id {
            return Ok(());
        }
        return Err(conflict());
    }
    meta["project_dir"] = json!(path);
    meta["project_id"] = project_id;
    write_checkpoint(
        db,
        &RunCheckpoint {
            key: key.into(),
            revision,
            value: threads,
        },
    )
}

pub(super) fn admit(db: &Connection, task: &TaskRecord) -> Result<(), PersistError> {
    let Some(snapshots) = &task.deployment_admission else {
        return Ok(());
    };
    if !snapshots.get(&task.agent_id).is_some_and(Value::is_object) {
        return Err(PersistError::InvalidInput(
            "missing deployment admission for runtime",
        ));
    }
    let mut ledger = json!({"snapshots": snapshots, "attempts": []});
    if let Some(project) = ledger["snapshots"][&task.agent_id]
        .as_object_mut()
        .and_then(|m| m.remove(PIN))
    {
        pin_project(db, task, project)?;
    }
    write_checkpoint(
        db,
        &RunCheckpoint {
            key: deployment_key(&task.id),
            revision: 0,
            value: ledger,
        },
    )
}

pub(super) fn inherit(db: &Connection, parent: &str) -> Result<Option<Value>, PersistError> {
    let (_, ledger) = read_settings(db, &deployment_key(parent))?;
    Ok(ledger.get("snapshots").cloned())
}

pub(super) fn claim(
    db: &Connection,
    task: &mut TaskRecord,
    attempt: i64,
    generation: i64,
) -> Result<(), PersistError> {
    let key = deployment_key(&task.id);
    let (revision, mut ledger) = read_settings(db, &key)?;
    // A pre-upgrade or third-party task can still be claimed. The server must
    // settle a missing contract explicitly, never dispatch an inferred one.
    if revision == 0 {
        return Ok(());
    }
    task.deployment_admission = ledger.get("snapshots").cloned();
    if let Some(attempts) = ledger.get_mut("attempts").and_then(Value::as_array_mut) {
        // A team may poll for a child once a second without consuming a
        // retry. These leases continue the same logical team attempt.
        if task.kind == "team"
            && attempts
                .last()
                .is_some_and(|last| last["attempt"] == attempt && last["runtime"] == task.agent_id)
        {
            return Ok(());
        }
        attempts.push(json!({
            "attempt": attempt, "generation": generation, "runtime": task.agent_id,
        }));
        write_checkpoint(
            db,
            &RunCheckpoint {
                key,
                revision,
                value: ledger,
            },
        )?;
    } else {
        task.deployment_admission = None;
    }
    Ok(())
}
