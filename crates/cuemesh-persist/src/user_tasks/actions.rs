//! Compare-and-set receipts for effects owned by the DCC Buddy host. A lost
//! reply can only be resolved by reading status, never by reissuing a write.
use super::*;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ActionState {
    PendingApproval,
    Running,
    Uncertain,
    Completed,
    Cancelled,
    Failed,
}

impl ActionState {
    pub fn terminal(self) -> bool {
        matches!(self, Self::Completed | Self::Cancelled | Self::Failed)
    }

    fn name(self) -> &'static str {
        match self {
            Self::PendingApproval => "pending_approval",
            Self::Running => "running",
            Self::Uncertain => "uncertain",
            Self::Completed => "completed",
            Self::Cancelled => "cancelled",
            Self::Failed => "failed",
        }
    }

    fn accepts(self, next: Self) -> bool {
        match self {
            Self::PendingApproval => matches!(
                next,
                Self::Running | Self::Cancelled | Self::Completed | Self::Failed
            ),
            Self::Running => next == Self::Uncertain || next.terminal(),
            Self::Uncertain => next.terminal(),
            _ => false,
        }
    }
}

#[derive(Clone, Debug, Serialize)]
pub struct Action {
    pub id: String,
    pub task_id: String,
    pub run_id: String,
    pub kind: String,
    pub fingerprint: String,
    pub state: ActionState,
    pub details: Value,
    pub result: Option<String>,
    pub evidence: Option<String>,
    pub created_at: String,
    pub updated_at: String,
}

#[derive(Clone, Debug)]
pub struct NewAction {
    pub id: String,
    pub task_id: String,
    pub actor: RunClaim,
    pub kind: String,
    pub fingerprint: String,
    pub details: Value,
}

#[derive(Clone, Debug)]
pub struct ActionChange {
    pub id: String,
    pub expected: ActionState,
    pub state: ActionState,
    pub result: String,
    pub evidence: Option<String>,
}

const FIELDS: &str="a.id,a.task_id,a.run_id,a.kind,a.fingerprint,a.state,a.details_json,a.result,a.evidence,a.created_at,a.updated_at";

fn row(r: &db::Row<'_, '_>) -> rusqlite::Result<Action> {
    let state = match r.get::<String>(5)?.as_str() {
        "pending_approval" => ActionState::PendingApproval,
        "running" => ActionState::Running,
        "uncertain" => ActionState::Uncertain,
        "completed" => ActionState::Completed,
        "cancelled" => ActionState::Cancelled,
        "failed" => ActionState::Failed,
        _ => return Err(rusqlite::Error::InvalidQuery),
    };
    Ok(Action {
        id: r.get(0)?,
        task_id: r.get(1)?,
        run_id: r.get(2)?,
        kind: r.get(3)?,
        fingerprint: r.get(4)?,
        state,
        details: r.get(6)?,
        result: r.get(7)?,
        evidence: r.get(8)?,
        created_at: r.get(9)?,
        updated_at: r.get(10)?,
    })
}

pub(super) fn get(db: &Connection, id: &str) -> Result<Action, PersistError> {
    db.query_row(
        &format!("SELECT {FIELDS} FROM user_task_actions a WHERE a.id=?1"),
        [id],
        row,
    )
    .optional()?
    .ok_or_else(|| PersistError::NotFound("action".into()))
}

pub(super) fn list(db: &Connection, id: &str, limit: i64) -> Result<Vec<Action>, PersistError> {
    let sql = format!(
        "SELECT {FIELDS} FROM user_task_actions a WHERE a.task_id=?1
        ORDER BY a.created_at DESC,a.id DESC LIMIT ?2"
    );
    let mut actions = db
        .prepare(&sql)?
        .query_map(params![id, limit], row)?
        .collect::<Result<Vec<_>, _>>()?;
    actions.reverse();
    Ok(actions)
}

pub(super) fn pending(db: &Connection, session: &str) -> Result<Vec<Action>, PersistError> {
    let sql = format!(
        "SELECT {FIELDS} FROM user_task_actions a JOIN user_tasks u ON u.id=a.task_id
        WHERE u.session_id=?1 AND a.state IN ('pending_approval','running','uncertain')
        ORDER BY a.created_at,a.id"
    );
    Ok(db
        .prepare(&sql)?
        .query_map([session], row)?
        .collect::<Result<Vec<_>, _>>()?)
}

pub(super) fn has_pending(db: &Connection, task: &str) -> Result<bool, PersistError> {
    Ok(db.query_row(
        "SELECT EXISTS(SELECT 1 FROM user_task_actions WHERE task_id=?1 AND
        state IN ('pending_approval','running','uncertain'))",
        [task],
        |r| r.get(0),
    )?)
}

fn record(db: &Connection, action: &Action) -> Result<(), PersistError> {
    let mut task = query::get(db, &action.task_id)?;
    if task.status != "done" && task.last_run_id == action.run_id {
        let blocker = match action.state {
            ActionState::PendingApproval => Some("approval_required"),
            ActionState::Running => Some("action_pending"),
            ActionState::Uncertain => Some("action_unconfirmed"),
            ActionState::Failed => Some("action_failed"),
            ActionState::Cancelled => Some("action_cancelled"),
            ActionState::Completed if has_pending(db, &task.id)? => Some("action_pending"),
            ActionState::Completed => None,
        };
        if matches!(
            task.blocker.as_deref(),
            None | Some("approval_required" | "action_pending" | "action_unconfirmed")
        ) {
            task.blocker = blocker.map(str::to_owned);
            if blocker.is_none()
                && task.status == "active"
                && turns::task_by_id(db, &action.run_id)?
                    .is_some_and(|run| run.status == "completed")
            {
                task.status = "done".into();
                task.outcome = Some(format!("action_verified:{}", action.id));
            }
        }
    }
    journal::write(
        db,
        &mut task,
        "action",
        json!({"action_id":action.id,"run_id":action.run_id,
        "kind":action.kind,"state":action.state,"result":action.result,"evidence":action.evidence}),
        &action.updated_at,
    )
}

pub(super) fn reserve(db: &Connection, new: NewAction) -> Result<(Action, bool), PersistError> {
    new.actor.check(db, &new.task_id)?;
    let existing = db
        .query_row(
            &format!("SELECT {FIELDS} FROM user_task_actions a WHERE a.id=?1"),
            [&new.id],
            row,
        )
        .optional()?;
    if let Some(action) = existing {
        if action.task_id != new.task_id
            || action.fingerprint != new.fingerprint
            || action.kind != new.kind
        {
            return Err(PersistError::Conflict(
                "different action already reserved for this key",
            ));
        }
        return Ok((action, false));
    }
    let initial = match new.kind.as_str() {
        "install_skill" => {
            // Different tasks cannot race a second install for the same agent.
            if db.query_row(
                "SELECT EXISTS(SELECT 1 FROM user_task_actions WHERE kind='install_skill'
                AND fingerprint=?1 AND state IN ('pending_approval','running','uncertain'))",
                [&new.fingerprint],
                |r| r.get::<bool>(0),
            )? {
                return Err(PersistError::Conflict(
                    "installation already pending; check its status",
                ));
            }
            ActionState::PendingApproval
        }
        "inspect_application" | "control_application" => {
            if has_pending(db, &new.task_id)? {
                return Err(PersistError::Conflict(
                    "reconcile the outstanding action first",
                ));
            }
            ActionState::Running
        }
        _ => return Err(PersistError::InvalidInput("unsupported action")),
    };
    let at = now();
    db.execute("INSERT INTO user_task_actions(id,task_id,run_id,kind,fingerprint,state,details_json,created_at,updated_at)
        VALUES(?1,?2,?3,?4,?5,?6,?7,?8,?8)",
        params![new.id,new.task_id,new.actor.run_id,new.kind,new.fingerprint,initial.name(),new.details.to_string(),at])?;
    let action = get(db, &new.id)?;
    record(db, &action)?;
    Ok((action, true))
}

pub(super) fn change(db: &Connection, change: ActionChange) -> Result<Action, PersistError> {
    if !change.expected.accepts(change.state)
        || (change.state == ActionState::Completed && change.evidence.is_none())
    {
        return Err(PersistError::Conflict(
            "invalid or unverified action transition",
        ));
    }
    if change.expected == ActionState::PendingApproval && change.state == ActionState::Running {
        let allowed = db.query_row(
            "SELECT EXISTS(SELECT 1 FROM user_task_actions a
             JOIN tasks r ON a.run_id=r.id JOIN user_tasks u ON a.task_id=u.id
             WHERE a.id=?1 AND a.kind='install_skill' AND u.last_run_id=a.run_id
               AND u.status<>'done' AND (r.status='completed'
                 OR (r.status='running' AND r.lease_until>?2)))",
            params![change.id, now()],
            |r| r.get::<bool>(0),
        )?;
        if !allowed {
            return Err(PersistError::Conflict(
                "installation is no longer authorized for this run",
            ));
        }
    }
    let changed = db.execute(
        "UPDATE user_task_actions SET state=?2,result=?3,evidence=?4,updated_at=?5
        WHERE id=?1 AND state=?6",
        params![
            change.id,
            change.state.name(),
            change.result,
            change.evidence,
            now(),
            change.expected.name()
        ],
    )?;
    if changed != 1 {
        return Err(PersistError::Conflict("action already resolved or changed"));
    }
    let action = get(db, &change.id)?;
    record(db, &action)?;
    Ok(action)
}
