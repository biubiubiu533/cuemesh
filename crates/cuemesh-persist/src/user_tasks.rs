//! Account-local user requests. Several execution runs can belong to one
//! request. Neither a replay nor observation of a past turn starts new work.
use super::*;
use serde::{Deserialize, Serialize};
use serde_json::json;

mod actions;
mod coding;
pub use coding::CodingReceipt;
mod controls;
pub use controls::{ControlEvent, ControlStep};
mod journal;
mod query;
#[cfg(test)]
mod tests;
pub use actions::{Action, ActionChange, ActionState, NewAction};
pub(crate) use journal::{
    on_activity, on_followup, on_reconciliation, on_rewind, on_run_event, on_steer, register,
};

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum Intent {
    New,
    Correct,
    Resume,
    Reopen,
}

#[derive(Clone, Debug, Serialize)]
pub struct Registration {
    pub intent: Intent,
    pub target_id: Option<String>,
    pub target_alias: Option<String>,
    pub alias: Option<String>,
    pub summary: String,
    pub summary_supplied: bool,
    pub call_id: Option<String>,
    /// Digest of the original voice event, excluding transient connection data.
    pub source_digest: Option<String>,
}

#[derive(Clone, Debug, Serialize)]
pub struct UserTask {
    pub id: String,
    pub session_id: String,
    pub summary: String,
    pub status: String,
    pub blocker: Option<String>,
    pub outcome: Option<String>,
    pub last_run_id: String,
    pub revision: i64,
    pub created_at: String,
    pub updated_at: String,
}

#[derive(Clone, Debug, Default)]
pub struct Filter {
    pub session_id: Option<String>,
    pub status: Option<String>,
    pub query: Option<String>,
    pub open_only: bool,
    pub limit: i64,
    pub offset: i64,
}

#[derive(Clone, Debug, Serialize)]
pub struct TaskDetail {
    pub task: UserTask,
    pub history: Vec<TaskEvent>,
    pub runs: Vec<RunReceipt>,
    pub actions: Vec<Action>,
    pub coding_runs: Vec<CodingReceipt>,
}

#[derive(Clone, Debug, Serialize)]
pub struct TaskEvent {
    pub revision: i64,
    pub kind: String,
    pub detail: Value,
    pub created_at: String,
}

#[derive(Clone, Debug, Serialize)]
pub struct RunReceipt {
    pub run_id: String,
    pub call_id: Option<String>,
    pub status: String,
    pub needs_reconciliation: bool,
    pub reconciled_at: Option<String>,
    pub created_at: String,
    pub updated_at: String,
}

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum NoteKind {
    Progress,
    Constraint,
    Decision,
    Evidence,
    NextStep,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(tag = "op", rename_all = "snake_case", deny_unknown_fields)]
pub enum Edit {
    Note { kind: NoteKind, text: String },
    Queue { blocker: Option<String> },
    Activate,
    Complete { outcome: String },
    Reopen,
    BindAlias { alias: String },
}

#[derive(Clone, Debug)]
pub struct TaskEdit {
    pub task_id: String,
    pub revision: i64,
    pub edit: Edit,
    /// Bound by the server. A model may only edit its own current request.
    pub actor: Option<RunClaim>,
}

#[derive(Clone, Debug)]
pub struct RunClaim {
    pub run_id: String,
    pub lease_generation: i64,
}

impl RunClaim {
    fn check(&self, db: &Connection, task_id: &str) -> Result<(), PersistError> {
        let valid = db.query_row(
            "SELECT EXISTS(SELECT 1 FROM tasks r JOIN user_tasks u ON u.last_run_id=r.id
             WHERE u.id=?1 AND r.id=?2 AND r.status='running' AND r.lease_generation=?3
             AND r.lease_until > ?4 AND u.status <> 'done')",
            params![task_id, self.run_id, self.lease_generation, now()],
            |r| r.get::<bool>(0),
        )?;
        if !valid {
            return Err(PersistError::Conflict("run no longer owns this request"));
        }
        Ok(())
    }
}

/// All operations use the existing account store. The PostgreSQL worker calls
/// the same relational implementation with the same write reservation.
#[async_trait]
pub trait UserTaskStore: Send + Sync {
    async fn voice_control(
        &self,
        event: ControlEvent,
        step: ControlStep,
    ) -> Result<Option<Value>, PersistError>;
    async fn admit_request(
        &self,
        task: &TaskRecord,
        idempotency: Option<(&str, &str)>,
        admission: &Admission,
        registration: Registration,
    ) -> Result<(TaskRecord, bool), PersistError>;
    async fn task_for_run(&self, run: &str) -> Result<Option<UserTask>, PersistError>;
    async fn request_thread(
        &self,
        session: &str,
        key: &str,
    ) -> Result<Option<String>, PersistError>;
    async fn bind_voice_echo(
        &self,
        session: &str,
        key: &str,
        digest: &str,
        run: &str,
    ) -> Result<(), PersistError>;
    async fn voice_receipt(
        &self,
        session: &str,
        key: &str,
        digest: &str,
    ) -> Result<Option<(String, String)>, PersistError>;
    async fn connect_call(&self, session: &str, call: &str)
        -> Result<Option<String>, PersistError>;
    async fn user_tasks(&self, filter: Filter) -> Result<Vec<UserTask>, PersistError>;
    async fn user_task(&self, id: &str) -> Result<TaskDetail, PersistError> {
        self.task_journal(id, false).await
    }
    async fn task_journal(&self, id: &str, bounded: bool) -> Result<TaskDetail, PersistError>;
    async fn voice_call_for_run(&self, run: &str) -> Result<Option<String>, PersistError>;
    async fn edit_user_task(&self, update: TaskEdit) -> Result<UserTask, PersistError>;
    async fn delete_user_task(&self, id: &str) -> Result<(), PersistError>;
    async fn prune_user_tasks(&self, days: u32) -> Result<usize, PersistError>;
    async fn reserve_action(&self, new: NewAction) -> Result<(Action, bool), PersistError>;
    async fn change_action(&self, change: ActionChange) -> Result<Action, PersistError>;
    async fn user_action(&self, id: &str) -> Result<Action, PersistError>;
    async fn pending_actions(&self, session: &str) -> Result<Vec<Action>, PersistError>;
}

#[async_trait]
impl UserTaskStore for RelationalStore {
    async fn voice_control(
        &self,
        event: ControlEvent,
        step: ControlStep,
    ) -> Result<Option<Value>, PersistError> {
        if matches!(step, ControlStep::Read) {
            return controls::read(&*self.read_connection()?, &event);
        }
        let db = self.connection()?;
        let tx = db.begin(true)?;
        let previous = controls::apply(&tx, &event, step)?;
        tx.commit()?;
        Ok(previous)
    }

    async fn admit_request(
        &self,
        task: &TaskRecord,
        idempotency: Option<(&str, &str)>,
        admission: &Admission,
        registration: Registration,
    ) -> Result<(TaskRecord, bool), PersistError> {
        let db = self.connection()?;
        let tx = db.begin(true)?;
        if let (Some(session), Some((key, _))) = (task.session_id.as_deref(), idempotency) {
            controls::ensure_unused(&tx, session, key)?;
        }
        turns::enqueue_in(
            tx,
            task,
            idempotency,
            Some(admission),
            None,
            None,
            Some(&registration),
        )
    }

    async fn task_for_run(&self, run: &str) -> Result<Option<UserTask>, PersistError> {
        query::by_run(&*self.read_connection()?, run)
    }

    async fn request_thread(
        &self,
        session: &str,
        key: &str,
    ) -> Result<Option<String>, PersistError> {
        Ok(self
            .read_connection()?
            .query_row(
                "SELECT t.thread_id FROM prompt_requests p JOIN tasks t ON p.task_id=t.id
             WHERE p.session_id=?1 AND p.key=?2 AND t.thread_id IS NOT NULL",
                params![session, key],
                |r| r.get(0),
            )
            .optional()?)
    }

    async fn bind_voice_echo(
        &self,
        session: &str,
        key: &str,
        digest: &str,
        run: &str,
    ) -> Result<(), PersistError> {
        let db = self.connection()?;
        let tx = db.begin(true)?;
        let fingerprint = format!("voice-echo:{digest}");
        controls::ensure_unused(&tx, session, key)?;
        tx.execute(
            "INSERT INTO prompt_requests(session_id,key,fingerprint,task_id)
             SELECT u.session_id,?2,?3,m.run_id FROM user_task_runs m
             JOIN user_tasks u ON m.task_id=u.id WHERE u.session_id=?1
             AND m.run_id=?4 AND m.call_id IS NOT NULL
             ON CONFLICT(session_id,key) DO NOTHING",
            params![session, key, fingerprint, run],
        )?;
        if !tx.query_row(
            "SELECT EXISTS(SELECT 1 FROM prompt_requests WHERE session_id=?1 AND key=?2
                AND fingerprint=?3 AND task_id=?4)",
            params![session, key, fingerprint, run],
            |r| r.get::<bool>(0),
        )? {
            return Err(PersistError::Conflict(
                "voice event already belongs to a different request",
            ));
        }
        tx.commit()?;
        Ok(())
    }

    async fn voice_receipt(
        &self,
        session: &str,
        key: &str,
        digest: &str,
    ) -> Result<Option<(String, String)>, PersistError> {
        let db = self.read_connection()?;
        let receipt = db
            .query_row(
                "SELECT m.run_id, m.task_id, m.source_digest, p.fingerprint FROM prompt_requests p
             JOIN user_task_runs m ON p.task_id=m.run_id
             WHERE p.session_id=?1 AND p.key=?2 AND m.call_id IS NOT NULL",
                params![session, key],
                |r| {
                    Ok((
                        r.get::<String>(0)?,
                        r.get::<String>(1)?,
                        r.get::<String>(3)?
                            .strip_prefix("voice-echo:")
                            .map(str::to_owned)
                            .unwrap_or(r.get::<String>(2)?),
                    ))
                },
            )
            .optional()?;
        match receipt {
            Some((run, task, original)) if original == digest => Ok(Some((run, task))),
            Some(_) => Err(PersistError::Conflict(
                "utterance ID already used for different input",
            )),
            None => Ok(None),
        }
    }

    async fn connect_call(
        &self,
        session: &str,
        call: &str,
    ) -> Result<Option<String>, PersistError> {
        let db = self.connection()?;
        let tx = db.begin(true)?;
        let previous = tx
            .query_row(
                "SELECT call_id FROM user_task_calls WHERE session_id=?1",
                [session],
                |r| r.get(0),
            )
            .optional()?;
        tx.execute(
            "INSERT INTO user_task_calls(session_id,call_id,connected_at) VALUES(?1,?2,?3)
             ON CONFLICT(session_id) DO UPDATE SET call_id=excluded.call_id, connected_at=excluded.connected_at",
            params![session,call,now()],
        )?;
        tx.commit()?;
        Ok(previous)
    }

    async fn user_tasks(&self, filter: Filter) -> Result<Vec<UserTask>, PersistError> {
        query::list(&*self.read_connection()?, filter)
    }

    async fn voice_call_for_run(&self, run: &str) -> Result<Option<String>, PersistError> {
        Ok(self
            .read_connection()?
            .query_row(
                "SELECT call_id FROM user_task_runs WHERE run_id=?1 AND call_id IS NOT NULL",
                [run],
                |r| r.get(0),
            )
            .optional()?)
    }

    async fn task_journal(&self, id: &str, bounded: bool) -> Result<TaskDetail, PersistError> {
        let db = self.read_connection()?;
        let tx = db.begin(false)?;
        let detail = query::detail(&tx, id, bounded)?;
        tx.commit()?;
        Ok(detail)
    }

    async fn edit_user_task(&self, update: TaskEdit) -> Result<UserTask, PersistError> {
        let db = self.connection()?;
        let tx = db.begin(true)?;
        let result = journal::edit(&tx, update)?;
        tx.commit()?;
        Ok(result)
    }

    async fn delete_user_task(&self, id: &str) -> Result<(), PersistError> {
        let db = self.connection()?;
        let tx = db.begin(true)?;
        let task = query::get(&tx, id)?;
        if !query::deletable(&tx, &task.id)? {
            return Err(PersistError::Conflict(
                "resolve pending actions and runs before deletion",
            ));
        }
        query::remove(&tx, id)?;
        tx.commit()?;
        Ok(())
    }

    async fn prune_user_tasks(&self, days: u32) -> Result<usize, PersistError> {
        if !(1..=3650).contains(&days) {
            return Err(PersistError::InvalidInput(
                "retention must be 1 to 3650 days",
            ));
        }
        let cutoff = (Utc::now() - chrono::Duration::days(days.into())).to_rfc3339();
        let db = self.connection()?;
        let tx = db.begin(true)?;
        let count = query::prune(&tx, &cutoff)?;
        tx.commit()?;
        Ok(count)
    }

    async fn reserve_action(&self, new: NewAction) -> Result<(Action, bool), PersistError> {
        let db = self.connection()?;
        let tx = db.begin(true)?;
        let receipt = actions::reserve(&tx, new)?;
        tx.commit()?;
        Ok(receipt)
    }

    async fn change_action(&self, change: ActionChange) -> Result<Action, PersistError> {
        let db = self.connection()?;
        let tx = db.begin(true)?;
        let action = actions::change(&tx, change)?;
        tx.commit()?;
        Ok(action)
    }

    async fn user_action(&self, id: &str) -> Result<Action, PersistError> {
        actions::get(&*self.read_connection()?, id)
    }

    async fn pending_actions(&self, session: &str) -> Result<Vec<Action>, PersistError> {
        actions::pending(&*self.read_connection()?, session)
    }
}
