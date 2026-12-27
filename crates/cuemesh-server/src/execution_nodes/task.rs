//! Mirrored task identity. Neither service can claim the other side's work in
//! the local prompt scheduler, even after a crash or an expired prompt lease.
use super::{Binding, Fault, Result, TASK_KIND};
use crate::{now, AppState, SessionRecord, TaskRecord};
use serde_json::json;

pub(super) async fn load_or_create(
    state: &AppState,
    binding: &Binding,
    run_id: &str,
    attempt: i64,
    create: bool,
) -> Result<TaskRecord> {
    let session_id = format!("session_{run_id}");
    if let Some(task) = state.store.get_task(run_id).await? {
        if task.kind != TASK_KIND
            || task.attempts != attempt
            || task.session_id.as_deref() != Some(session_id.as_str())
        {
            return Err(Fault::AttemptMismatch);
        }
        let saved: Binding = serde_json::from_value(
            task.context
                .as_ref()
                .and_then(|v| v.get("node_binding"))
                .ok_or(Fault::JournalUnavailable)?
                .clone(),
        )
        .map_err(|_| Fault::JournalUnavailable)?;
        binding.verify(&saved)?;
        return Ok(task);
    }
    if !create || attempt != 1 {
        return Err(Fault::AttemptMismatch);
    }
    let ts = now();
    let session = SessionRecord {
        id: session_id.clone(),
        agent_id: TASK_KIND.into(),
        status: "open".into(),
        created_at: ts.clone(),
        updated_at: ts.clone(),
        closed_at: None,
    };
    state.store.upsert_session(&session).await?;
    let task = TaskRecord {
        id: run_id.into(),
        session_id: Some(session_id),
        agent_id: TASK_KIND.into(),
        kind: TASK_KIND.into(),
        source: "mesh".into(),
        thread_id: None,
        worker_id: Some(binding.node_id.clone()),
        execution_dir: None,
        options_json: None,
        context: Some(json!({"node_binding":binding})),
        prompt: "Execution node workspace".into(),
        // Explicit operations, never a prompt scheduler lease. A running
        // prompt with no lease would be reclaimed and potentially replayed.
        status: "waiting".into(),
        attempts: attempt,
        max_attempts: 1,
        run_after: ts.clone(),
        lease_until: None,
        lease_owner: None,
        lease_generation: 0,
        waiting_reason: Some("node_operation".into()),
        last_error: None,
        created_at: ts.clone(),
        updated_at: ts,
        completed_at: None,
    };
    state.store.upsert_task(&task).await?;
    Ok(task)
}

pub(super) async fn finish(state: &AppState, run_id: &str) -> Result<TaskRecord> {
    let mut task = state
        .store
        .get_task(run_id)
        .await?
        .ok_or(Fault::AttemptMismatch)?;
    if task.status == "completed" {
        return Ok(task);
    }
    if task.kind != TASK_KIND || task.status != "waiting" {
        return Err(Fault::RunStopped);
    }
    task.status = "completed".into();
    task.updated_at = now();
    task.completed_at = Some(task.updated_at.clone());
    task.waiting_reason = None;
    state.store.upsert_task(&task).await?;
    Ok(task)
}
