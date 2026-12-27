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
    supplied: Option<&super::access::Admission>,
) -> Result<TaskRecord> {
    let session_id = format!("session_{run_id}");
    if let Some(mut task) = state.store.get_task(run_id).await? {
        if task.kind != TASK_KIND
            || task.agent_id != TASK_KIND
            || task.worker_id.as_deref() != Some(&binding.node_id)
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
        let (_, ledger) = state
            .store
            .settings(&cuemesh_persist::deployment_key(run_id))
            .await?;
        if ledger["attempts"]
            != json!([{"attempt": attempt, "generation": 0, "runtime": TASK_KIND}])
        {
            return Err(Fault::NodeContractMismatch);
        }
        task.deployment_admission = ledger.get("snapshots").cloned();
        let saved = super::access::Admission::from_task(&task)?;
        if supplied.is_some_and(|admission| admission != &saved) {
            return Err(Fault::NodeContractMismatch);
        }
        return Ok(task);
    }
    if !create || attempt != 1 {
        return Err(Fault::AttemptMismatch);
    }
    let admission = match supplied {
        Some(admission) => admission.clone(),
        None => super::access::Admission::new(state, binding)?,
    };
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
        deployment_admission: Some(json!({(TASK_KIND): admission})),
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
