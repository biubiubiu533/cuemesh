//! Immutable scheduler boundaries and explicit, task-scoped rewind attempts.
//!
//! A run id is the fencing domain for a provider dispatch. Never reset its
//! dispatch marker, lease generation, user message, receipts or retry counter.
//! A rewind has a fresh run id, but stays in the original goal tree.
use super::*;
use serde::{Deserialize, Serialize};
use serde_json::json;

mod capture;
mod rewind;
pub(super) use capture::{record_completion, record_dispatch, record_progress, record_team};
pub(super) use rewind::current;

pub const HELD: &str = "needs_reconciliation";
pub const REWIND_PREFIX: &str = "rewind_";

/// Discard mutable per-run bookkeeping, preserving the original user input,
/// target and grants for comparison during the next admission.
pub fn continuation_context(context: Option<Value>) -> Option<Value> {
    let mut context = context?;
    if let Some(fields) = context.as_object_mut() {
        for key in ["workspace", "worktree_reclamation", "rate_limit_hold"] {
            fields.remove(key);
        }
        if fields.is_empty() {
            return None;
        }
    }
    Some(context)
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum Boundary {
    BeforeSideEffect,
    WaitingForChild,
    WaitingForApproval,
    WaitingForInput,
    StepCompleted,
}

/// The digest covers the effective runtime configuration, never credential values.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct RuntimeBinding {
    pub fingerprint: String,
    pub execution_node: Value,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct SessionPosition {
    pub session_id: String,
    pub message_seq: Option<i64>,
    pub event_seq: Option<i64>,
    /// The user message position in the source conversation. History before
    /// this position is the only transcript eligible for a replacement turn.
    pub prompt_seq: Option<i64>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct TaskCheckpoint {
    pub checkpoint_id: String,
    pub task_id: String,
    pub seq: i64,
    pub attempt_id: String,
    pub attempt: i64,
    pub agent_id: String,
    pub worker_id: Option<String>,
    pub name: Boundary,
    pub step: String,
    pub created_at: String,
    pub session_position: Option<SessionPosition>,
    pub workspace_ref: Option<Value>,
    pub execution_node: Option<Value>,
    pub receipts: Vec<Value>,
    pub child_run_id: Option<String>,
    pub event_id: Option<String>,
    /// The provider turn or final team step has already committed.
    pub complete: bool,
}

#[derive(Debug, Clone)]
pub struct RewindRequest {
    pub task_id: String,
    pub checkpoint_id: String,
    pub key_digest: String,
    pub new_run_id: String,
    pub at: String,
}

#[derive(Debug, Clone, Serialize, PartialEq, Eq)]
pub struct RewindReceipt {
    pub task_id: String,
    pub previous_attempt_id: String,
    pub attempt_id: String,
    pub checkpoint_id: String,
    pub created_at: String,
    pub status: String,
    pub needs_reconciliation: bool,
    pub reason: Option<String>,
    pub decided_at: Option<String>,
}

#[derive(Debug, Clone, Serialize)]
pub struct CheckpointPage {
    pub task_id: String,
    pub current_attempt_id: String,
    pub checkpoints: Vec<TaskCheckpoint>,
    pub next_after: Option<i64>,
    pub latest_rewind: Option<RewindReceipt>,
}

#[async_trait]
pub trait CheckpointStore: Send + Sync {
    /// Resolve a managed child for listing and cancellation without changing
    /// the original assignment receipt used for keyed retries.
    async fn managed_attempt(&self, run: &str) -> Result<Option<(String, String)>, PersistError>;

    async fn task_checkpoints(
        &self,
        id: &str,
        after: i64,
        limit: i64,
    ) -> Result<CheckpointPage, PersistError>;
    async fn rewind_task(&self, request: RewindRequest) -> Result<RewindReceipt, PersistError>;
    async fn reconcile_rewind(
        &self,
        attempt: &str,
        checkpoint: &str,
        at: &str,
    ) -> Result<RewindReceipt, PersistError>;
    async fn rewind_origin(&self, run: &str) -> Result<Option<TaskCheckpoint>, PersistError>;
    async fn rewind_history(
        &self,
        run: &str,
        session: &str,
    ) -> Result<Vec<MessageRecord>, PersistError>;
    /// Capture the effective target once, before the first effect. A replacement
    /// worker must agree with both the original and any earlier claim.
    async fn bind_checkpoint_runtime(
        &self,
        task: &TaskRecord,
        at: &str,
        binding: RuntimeBinding,
    ) -> Result<(), PersistError>;
}

pub(super) fn root(db: &Connection, id: &str) -> Result<String, PersistError> {
    db.query_row(
        "SELECT COALESCE(r.task_id, t.id) FROM tasks t LEFT JOIN task_rewinds r ON r.run_id=t.id WHERE t.id=?1",
        [id], |row| row.get(0),
    ).optional()?.ok_or_else(|| PersistError::NotFound(id.into()))
}

fn origin(db: &Connection, id: &str) -> Result<Option<TaskCheckpoint>, PersistError> {
    let raw: Option<String> = db.query_row(
        "SELECT c.summary_json FROM task_rewinds r JOIN task_checkpoints c ON c.checkpoint_id=r.checkpoint_id
         WHERE r.run_id=?1", [id], |row| row.get(0),
    ).optional()?;
    Ok(raw.map(|s| serde_json::from_str(&s)).transpose()?)
}

fn binding(
    db: &Connection,
    id: &str,
    attempt: i64,
) -> Result<Option<RuntimeBinding>, PersistError> {
    let raw: Option<String> = db
        .query_row(
            "SELECT binding_json FROM task_checkpoint_bindings WHERE run_id=?1 AND attempt=?2",
            params![id, attempt],
            |r| r.get(0),
        )
        .optional()?;
    Ok(raw.map(|s| serde_json::from_str(&s)).transpose()?)
}

#[async_trait]
impl CheckpointStore for RelationalStore {
    async fn managed_attempt(&self, run: &str) -> Result<Option<(String, String)>, PersistError> {
        // Restoring a final receipt does not execute a new child. Keep its
        // original model receipt visible until an actual replacement runs.
        Ok(self
            .read_connection()?
            .query_row(
                "SELECT id,status FROM tasks WHERE id=COALESCE((
                SELECT r.run_id FROM task_rewinds r JOIN tasks t ON t.id=r.run_id
                WHERE r.task_id=?1 AND (t.status=?2 OR EXISTS(
                    SELECT 1 FROM handoffs h WHERE h.target_run_id=r.run_id))
                ORDER BY r.generation DESC LIMIT 1),?1)",
                params![run, HELD],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .optional()?)
    }

    async fn task_checkpoints(
        &self,
        id: &str,
        after: i64,
        limit: i64,
    ) -> Result<CheckpointPage, PersistError> {
        if after < 0 || !(1..=200).contains(&limit) {
            return Err(PersistError::InvalidInput(
                "expected after >= 0 and limit from 1 to 200",
            ));
        }
        let db = self.read_connection()?;
        let tx = db.begin(false)?;
        let task_id = root(&tx, id)?;
        let (current_attempt_id, generation) = rewind::current(&tx, &task_id)?;
        let latest_rewind = (generation > 0)
            .then(|| rewind::receipt(&tx, &current_attempt_id))
            .transpose()?;
        let rows = tx.prepare(
            "SELECT summary_json FROM task_checkpoints WHERE task_id=?1 AND seq>?2 ORDER BY seq LIMIT ?3",
        )?.query_map(params![task_id,after,limit+1], |r| r.get::<String>(0))?
            .collect::<Result<Vec<_>,_>>()?;
        let mut checkpoints: Vec<TaskCheckpoint> = rows
            .iter()
            .map(|s| serde_json::from_str(s))
            .collect::<Result<_, _>>()?;
        let next_after = if checkpoints.len() > limit as usize {
            checkpoints.pop();
            checkpoints.last().map(|c| c.seq)
        } else {
            None
        };
        tx.commit()?;
        Ok(CheckpointPage {
            task_id,
            current_attempt_id,
            checkpoints,
            next_after,
            latest_rewind,
        })
    }

    async fn rewind_task(&self, request: RewindRequest) -> Result<RewindReceipt, PersistError> {
        rewind::create(&*self.connection()?, request)
    }

    async fn reconcile_rewind(
        &self,
        attempt: &str,
        checkpoint: &str,
        at: &str,
    ) -> Result<RewindReceipt, PersistError> {
        rewind::reconcile(&*self.connection()?, attempt, checkpoint, at)
    }

    async fn rewind_origin(&self, run: &str) -> Result<Option<TaskCheckpoint>, PersistError> {
        origin(&*self.read_connection()?, run)
    }

    async fn rewind_history(
        &self,
        run: &str,
        session: &str,
    ) -> Result<Vec<MessageRecord>, PersistError> {
        let db = self.read_connection()?;
        let position = origin(&db, run)?
            .and_then(|c| c.session_position)
            .filter(|p| p.session_id == session)
            .and_then(|p| p.prompt_seq)
            .ok_or(PersistError::Conflict("missing rewind transcript position"))?;
        let mut rows = db
            .prepare(
                "SELECT id, session_id, role, content, seq, created_at, context_json FROM messages
             WHERE session_id=?1 AND seq<?2 ORDER BY seq DESC LIMIT 128",
            )?
            .query_map(params![session, position], |row| {
                Ok(MessageRecord {
                    id: row.get(0)?,
                    session_id: row.get(1)?,
                    role: row.get(2)?,
                    content: row.get(3)?,
                    seq: row.get(4)?,
                    created_at: row.get(5)?,
                    context: row.get(6)?,
                })
            })?
            .collect::<Result<Vec<_>, _>>()?;
        rows.reverse();
        Ok(rows)
    }

    async fn bind_checkpoint_runtime(
        &self,
        task: &TaskRecord,
        at: &str,
        target: RuntimeBinding,
    ) -> Result<(), PersistError> {
        let db = self.connection()?;
        let tx = db.begin(true)?;
        if turns::active_task(&tx, task, at)?.as_deref() != Some("running") {
            return Err(PersistError::Conflict(
                "task lost its lease before runtime validation",
            ));
        }
        if let Some(checkpoint) = origin(&tx, &task.id)? {
            if binding(&tx, &checkpoint.attempt_id, checkpoint.attempt)?.as_ref() != Some(&target) {
                return Err(PersistError::Conflict(
                    "checkpoint runtime, workspace, permission or execution node changed",
                ));
            }
            rewind::validate_session(&tx, &checkpoint)?;
        }
        if let Some(saved) = binding(&tx, &task.id, task.attempts)? {
            if saved != target {
                return Err(PersistError::Conflict(
                    "task runtime changed during an attempt",
                ));
            }
            if task.id.starts_with(REWIND_PREFIX) {
                // Deferred teams restore their retry number when they give
                // up the worker. Validation belongs to this lease only.
                tx.execute(
                    "UPDATE task_checkpoint_bindings SET lease_generation=?3 WHERE run_id=?1 AND attempt=?2",
                    params![task.id, task.attempts, task.lease_generation],
                )?;
            }
        } else {
            tx.execute(
                "INSERT INTO task_checkpoint_bindings(run_id,attempt,binding_json,lease_generation)
                 VALUES(?1,?2,?3,?4)",
                params![
                    task.id,
                    task.attempts,
                    serde_json::to_string(&target)?,
                    task.lease_generation
                ],
            )?;
        }
        tx.commit()?;
        Ok(())
    }
}
