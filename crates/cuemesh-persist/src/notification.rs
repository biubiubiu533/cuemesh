//! Project a notification only after admission and lease checks, inside the
//! same transaction as the source event or outcome. Both stores use this code.

use super::{read_settings, Connection, EventRecord, MessageRecord, PersistError, TaskRecord};
use cuemesh_core::notification::NotificationPolicy;
use rusqlite::params;
use serde_json::{json, Value};

/// NULL means keep the original source-specific inbox behavior. While a run is
/// pending, false also prevents its message events from generating a second item.
pub(super) fn outcome(
    db: &Connection,
    task: &TaskRecord,
    output: Option<&MessageRecord>,
) -> Result<Option<bool>, PersistError> {
    let Some(policy) = task
        .notification()
        .filter(NotificationPolicy::filters_outcomes)
    else {
        return Ok(None);
    };
    let notify = if task.kind == "team" && task.status == "completed" && policy.checks_result() {
        // Only step outputs count, never the workflow name, instructions, or inputs.
        let (_, checkpoint) = read_settings(db, &format!("team-run:{}", task.id))?;
        checkpoint["results"].as_array().is_some_and(|steps| {
            steps
                .iter()
                .any(|step| matches_output(&policy, &step["output"]))
        })
    } else {
        policy.allows(&task.status, output.map(|message| message.content.as_str()))
    };
    Ok(Some(notify))
}

fn matches_output(policy: &NotificationPolicy, output: &Value) -> bool {
    match output {
        Value::String(text) => policy.allows("completed", Some(text)),
        Value::Array(items) => items.iter().any(|item| matches_output(policy, item)),
        Value::Object(fields) => fields.values().any(|item| matches_output(policy, item)),
        _ => false,
    }
}

/// Runtime questions (including Pi input dialogs) are events, separate from the
/// persistent approval records already projected by inbox_approval_insert.
pub(super) fn runtime_request(
    db: &Connection,
    task: &TaskRecord,
    event: &EventRecord,
) -> Result<(), PersistError> {
    let title = match event.event_type.as_str() {
        "prompt.approval.requested" => "Input or approval requested",
        "prompt.input.requested" => "Input requested",
        "openmausbot.needs_approval" => "Approval requested in OpenMausBot",
        "prompt.approval.resolved" | "prompt.input.resolved" => {
            return close_request(db, &request_id(task, event), &event.created_at);
        }
        _ => return Ok(()),
    };
    let preview: String = event.data["title"]
        .as_str()
        .unwrap_or(title)
        .chars()
        .take(240)
        .collect();
    let target = json!({
        "run_id": task.id, "session_id": task.session_id, "event_id": event.id,
        "event_type": event.event_type, "approval_id": event.data["approval_id"],
        "input_id": event.data.get("input_id").or_else(||event.data.get("request_id"))
    });
    db.execute(
        "INSERT INTO inbox_items
          (id, kind, agent_id, source, title, preview, updated_at, target, activity_revision, revision, pending)
         SELECT ?1, 'approval', ?2, ?3, ?4, ?5, ?6, ?7, n, n, 1
         FROM inbox_next_revision WHERE true ON CONFLICT(id) DO NOTHING",
        params![request_id(task, event), task.agent_id, task.source, title, preview, event.created_at, target],
    )?;
    Ok(())
}

fn request_id(task: &TaskRecord, event: &EventRecord) -> String {
    let request = event.data["approval_id"]
        .as_str()
        .or_else(|| event.data["input_id"].as_str())
        .or_else(|| event.data["request_id"].as_str())
        .unwrap_or("external");
    format!("runtime_request:{}:{}:{request}", task.id, task.attempts)
}

fn close_request(db: &Connection, id: &str, at: &str) -> Result<(), PersistError> {
    db.execute(
        "UPDATE inbox_items SET pending=0, read_through=activity_revision,
            title='Request closed', updated_at=?2, revision=(SELECT n FROM inbox_next_revision)
         WHERE id=?1 AND pending=1",
        params![id, at],
    )?;
    Ok(())
}

/// Cancellation, recovery or an interrupted runtime can skip the resolved event.
/// Allocate a distinct inbox revision for each outstanding request.
pub(super) fn close_requests(db: &Connection, task: &TaskRecord) -> Result<(), PersistError> {
    let ids = db
        .prepare(
            "SELECT id FROM inbox_items WHERE kind='approval' AND pending=1
         AND json_extract(target, '$.run_id')=?1 AND id LIKE 'runtime_request:%' ORDER BY id",
        )?
        .query_map([&task.id], |row| row.get::<String>(0))?
        .collect::<Result<Vec<_>, _>>()?;
    for id in ids {
        close_request(db, &id, &task.updated_at)?;
    }
    Ok(())
}
