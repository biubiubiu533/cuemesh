//! Human requests have their own lifecycle, independent of any execution
//! attempt or WebRTC connection. Only trusted entry points attach a registration.
use super::*;
use cuemesh_persist::user_tasks::{
    Action, ActionChange, ActionState, Edit, Filter, Intent, NewAction, Registration, RunClaim,
    TaskDetail, TaskEdit, UserTask,
};

mod admission;
mod api;
pub(crate) mod automation;
mod buddy;
mod recovery;

pub(crate) use admission::{attach_receipt, text_registration, RequestHint};
pub(crate) use api::routes;
pub(crate) use buddy::{interrupt_actions, retire_input, BuddyHost};
pub(crate) use recovery::{local_snapshot, recover, turn_checkpoint};

fn bounded_text(state: &AppState, raw: &str, max: usize) -> Result<String, ServerError> {
    let text = stream_privacy::Stream::new(state).complete(raw.trim());
    if text.trim().is_empty() || text.chars().count() > max || text.contains('\0') {
        return Err(ServerError::InvalidRequest(format!(
            "expected 1 to {max} characters"
        )));
    }
    Ok(text)
}

fn alias(state: &AppState, value: &str) -> Result<String, ServerError> {
    let value = bounded_text(state, value, 48)?.to_lowercase();
    if !value
        .chars()
        .all(|c| c.is_alphanumeric() || matches!(c, '-' | '_'))
    {
        return Err(ServerError::InvalidRequest("invalid voice alias".into()));
    }
    Ok(value)
}

fn sanitize_edit(state: &AppState, edit: &mut Edit) -> Result<(), ServerError> {
    match edit {
        Edit::Note { text, .. } => *text = bounded_text(state, text, 1024)?,
        Edit::Queue {
            blocker: Some(text),
        }
        | Edit::Complete { outcome: text } => *text = bounded_text(state, text, 512)?,
        Edit::BindAlias { alias: name } => *name = alias(state, name)?,
        _ => {}
    }
    Ok(())
}
