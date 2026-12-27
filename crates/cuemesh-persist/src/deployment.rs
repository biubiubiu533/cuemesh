//! The scheduler stores opaque, server-authored admission snapshots. A
//! generation points at the exact snapshot selected for that claim, even if
//! recovery subsequently reuses an attempt number or changes the agent.
use super::*;
use serde_json::json;

pub fn deployment_key(id: &str) -> String {
    format!("deployment:v1:{id}")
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
    write_checkpoint(
        db,
        &RunCheckpoint {
            key: deployment_key(&task.id),
            revision: 0,
            value: json!({"snapshots": snapshots, "attempts": []}),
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
