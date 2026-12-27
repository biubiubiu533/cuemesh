//! One write reservation orders a run's signals against claims, expiry and
//! cancellation. No provider I/O or user wait happens in a transaction.
use super::*;
use serde_json::json;

mod questions;
pub use questions::Question;

pub const TAKEN_OVER: &str = "run taken over";

/// Constructed at the authenticated boundary. Only a privacy-filtered projection
/// belongs in payload. The fingerprint covers the original, unfiltered request.
#[derive(Clone)]
pub struct Control {
    pub run_id: String,
    pub id: String,
    pub actor: String,
    pub source: String,
    pub kind: &'static str,
    pub key_hash: String,
    pub fingerprint: String,
    pub payload: Value,
    pub received_at: String,
}

pub enum Effect {
    Steer {
        input: SteerInput,
        capability: Value,
        reason: &'static str,
    },
    Answer {
        request_id: String,
    },
    Approval(ApprovalRecord),
    RuntimeDecision {
        task: Box<TaskRecord>,
        event: EventRecord,
        expires_at_unix: i64,
    },
    Takeover,
    HandBack,
    Cancel,
    Refuse(&'static str),
}

impl Effect {
    fn matches_kind(&self, kind: &str) -> bool {
        match self {
            Self::Steer { .. } => kind == "steer",
            Self::Answer { .. } => kind == "answer",
            Self::Approval(_) | Self::RuntimeDecision { .. } => kind == "approval_decision",
            Self::Takeover => kind == "takeover",
            Self::HandBack => kind == "hand_back",
            Self::Cancel => kind == "cancel",
            Self::Refuse(_) => matches!(
                kind,
                "steer" | "answer" | "approval_decision" | "takeover" | "hand_back" | "cancel"
            ),
        }
    }
}

/// Only a new commit can release a live provider waiter.
pub struct Commit {
    pub receipt: Value,
    pub replay: bool,
}

#[async_trait]
pub trait ControlStore: Send + Sync {
    async fn control_receipt(&self, control: &Control) -> Result<Option<Value>, PersistError>;
    async fn apply_control(&self, control: Control, effect: Effect)
        -> Result<Commit, PersistError>;
    async fn control_page(&self, run: &str, after: i64, limit: i64) -> Result<Value, PersistError>;
    async fn taken_over(&self, run: &str) -> Result<bool, PersistError>;
    async fn runtime_ready(&self, task: &TaskRecord) -> Result<bool, PersistError>;
    async fn channel_owns_run(
        &self,
        channel: &str,
        conversation: &str,
        run: &str,
    ) -> Result<bool, PersistError>;
    async fn ask_question(&self, task: &TaskRecord, question: Question)
        -> Result<(), PersistError>;
    async fn pending_questions(
        &self,
        run: Option<&str>,
        limit: i64,
    ) -> Result<Vec<Question>, PersistError>;
    async fn expire_question(&self, task: &TaskRecord, request: &str)
        -> Result<bool, PersistError>;
}

pub(super) fn held(db: &Connection, run: &str) -> Result<bool, PersistError> {
    Ok(db.query_row(
        "SELECT EXISTS(SELECT 1 FROM run_takeovers WHERE run_id=?1)",
        [run],
        |r| r.get(0),
    )?)
}

fn lookup(db: &Connection, control: &Control) -> Result<Option<Value>, PersistError> {
    let found = db
        .query_row(
            "SELECT fingerprint, receipt_json FROM run_controls WHERE run_id=?1 AND key_hash=?2",
            params![control.run_id, control.key_hash],
            |row| Ok((row.get::<String>(0)?, row.get::<String>(1)?)),
        )
        .optional()?;
    let Some((fingerprint, receipt)) = found else {
        return Ok(None);
    };
    if fingerprint != control.fingerprint {
        return Err(PersistError::Conflict(
            "control key reused for a different actor, kind or payload",
        ));
    }
    Ok(Some(serde_json::from_str(&receipt)?))
}

// Scheduled prompts live in tasks. Standalone MCP tool calls and the
// durable approvals referencing them live in runs. Never synthesize a task
// or grant a tool call a worker lease just to attach an audit record.
struct Target {
    session_id: Option<String>,
    status: String,
    scheduled: Option<TaskRecord>,
}

fn target(db: &Connection, run: &str) -> Result<Target, PersistError> {
    if let Some(task) = turns::task_by_id(db, run)? {
        return Ok(Target {
            session_id: task.session_id.clone(),
            status: task.status.clone(),
            scheduled: Some(task),
        });
    }
    db.query_row(
        "SELECT session_id,status FROM runs WHERE id=?1",
        [run],
        |r| {
            Ok(Target {
                session_id: r.get(0)?,
                status: r.get(1)?,
                scheduled: None,
            })
        },
    )
    .optional()?
    .ok_or_else(|| PersistError::NotFound(run.to_owned()))
}

#[async_trait]
impl ControlStore for RelationalStore {
    async fn control_receipt(&self, control: &Control) -> Result<Option<Value>, PersistError> {
        lookup(&*self.read_connection()?, control)
    }

    async fn apply_control(
        &self,
        control: Control,
        effect: Effect,
    ) -> Result<Commit, PersistError> {
        if !effect.matches_kind(control.kind) {
            return Err(PersistError::InvalidInput(
                "control kind and effect disagree",
            ));
        }
        let db = self.connection()?;
        let tx = db.begin(true)?;
        // Check again after taking the cross-process write reservation.
        if let Some(receipt) = lookup(&tx, &control)? {
            return Ok(Commit {
                receipt,
                replay: true,
            });
        }
        let task = target(&tx, &control.run_id)?;
        let seq = tx.query_row(
            "SELECT COALESCE(MAX(seq),0)+1 FROM run_controls WHERE run_id=?1",
            [&control.run_id],
            |row| row.get::<i64>(0),
        )?;
        let mut receipt = json!({
            "id": control.id, "run_id": control.run_id, "seq": seq,
            "kind": control.kind, "actor": control.actor, "source": control.source,
            "received_at": control.received_at, "payload": control.payload,
            "idempotency_key_hash": control.key_hash,
        });
        let at = now();
        // A deployment can have a FIFO receipt from before run_controls.
        // Adopt it in-place. submit_in checks its original fingerprint first.
        let prior_input = matches!(effect, Effect::Steer { .. })
            && !matches!(task.status.as_str(), "running" | "queued" | "retry_wait")
            && steer::lookup(&tx, &control.run_id, &control.key_hash)?.is_some();
        let (outcome, reason) = match task.status.as_str() {
            _ if prior_input => apply(&tx, &task, &control, effect, seq, &at, &mut receipt)?,
            "running" | "queued" | "retry_wait" => {
                apply(&tx, &task, &control, effect, seq, &at, &mut receipt)?
            }
            "cancel_requested" => ("refused", "cancellation_pending"),
            _ if control.kind == "steer"
                && task
                    .scheduled
                    .as_ref()
                    .is_some_and(TaskRecord::needs_reconciliation) =>
            {
                ("refused", "needs_reconciliation")
            }
            _ => ("refused", "terminal_run"),
        };
        receipt["outcome"] = json!(outcome);
        receipt["reason"] = json!(reason);
        tx.execute(
            "INSERT INTO run_controls(run_id,seq,key_hash,fingerprint,receipt_json,task_id,tool_id)
             VALUES(?1,?2,?3,?4,?5,?6,?7)",
            params![
                control.run_id,
                seq,
                control.key_hash,
                control.fingerprint,
                receipt.to_string(),
                task.scheduled.is_some().then_some(&control.run_id),
                task.scheduled.is_none().then_some(&control.run_id)
            ],
        )?;
        if let Some(session) = task.session_id {
            turns::write_event(
                &tx,
                &EventRecord {
                    id: format!("evt_{}", control.id),
                    session_id: session,
                    seq: 0,
                    event_type: "prompt.control".into(),
                    data: receipt.clone(),
                    created_at: at.clone(),
                },
            )?;
        }
        // Terminal SSE consumers may close immediately. Keep the control
        // before its lifecycle event, both in the same write transaction.
        if matches!(outcome, "cancelled" | "cancel_requested") {
            let stopped = turns::cancel_in(&tx, &control.run_id, &at)?
                .ok_or_else(|| PersistError::NotFound(control.run_id.clone()))?;
            if receipt["status"] != stopped.status {
                return Err(PersistError::Conflict("cancellation status changed"));
            }
        }
        tx.commit()?;
        Ok(Commit {
            receipt,
            replay: false,
        })
    }

    async fn control_page(&self, run: &str, after: i64, limit: i64) -> Result<Value, PersistError> {
        let db = self.read_connection()?;
        let tx = db.begin(false)?;
        let task = target(&tx, run)?;
        let taken_over = held(&tx, run)?;
        let mut stmt = tx.prepare(
            "SELECT c.receipt_json,i.input_id,i.state,h.reason FROM run_controls c
             LEFT JOIN steer_inputs i ON i.run_id=c.run_id AND i.key_hash=c.key_hash
             LEFT JOIN handoff_returns h ON i.state='handoff_returned' AND h.handoff_id='handoff_run_steer_' || i.input_id
             WHERE c.run_id=?1 AND c.seq>?2 ORDER BY c.seq LIMIT ?3",
        )?;
        let mut events = Vec::new();
        let mut deliveries = Vec::new();
        let rows = stmt.query_map(params![run, after, limit.clamp(1, 100)], |r| {
            Ok((
                r.get::<String>(0)?,
                r.get::<Option<String>>(1)?,
                r.get::<Option<String>>(2)?,
                r.get::<Option<String>>(3)?,
            ))
        })?;
        for row in rows {
            let (raw, id, state, returned) = row?;
            let receipt: Value = serde_json::from_str(&raw)?;
            if let (Some(id), Some(state)) = (id, state) {
                if receipt["input_id"] == id {
                    deliveries.push(steer_delivery(
                        run,
                        &id,
                        &state,
                        &receipt,
                        taken_over,
                        returned.as_deref(),
                    ));
                }
            }
            events.push(receipt);
        }
        let cursor = events
            .last()
            .and_then(|e| e["seq"].as_i64())
            .unwrap_or(after);
        Ok(json!({
            "run_id":run, "status":task.status, "taken_over":taken_over,
            "questions":questions::pending(&tx, Some(run), 1)?,
            "events":events, "deliveries":deliveries, "next_after":cursor,
        }))
    }

    async fn channel_owns_run(
        &self,
        channel: &str,
        conversation: &str,
        run: &str,
    ) -> Result<bool, PersistError> {
        Ok(self.read_connection()?.query_row(
            "SELECT EXISTS(SELECT 1 FROM channel_sessions c JOIN tasks t ON t.session_id=c.session_id
             WHERE c.channel_id=?1 AND c.conversation_id=?2 AND t.id=?3 AND c.agent_id=t.agent_id)",
            params![channel,conversation,run], |r|r.get(0),
        )?)
    }

    async fn runtime_ready(&self, task: &TaskRecord) -> Result<bool, PersistError> {
        let db = self.read_connection()?;
        let tx = db.begin(false)?;
        if turns::active_task(&tx, task, &now())?.as_deref() != Some("running") {
            return Err(PersistError::Conflict("run stopped before runtime action"));
        }
        Ok(!held(&tx, &task.id)?)
    }

    async fn taken_over(&self, run: &str) -> Result<bool, PersistError> {
        held(&*self.read_connection()?, run)
    }

    async fn ask_question(
        &self,
        task: &TaskRecord,
        question: Question,
    ) -> Result<(), PersistError> {
        let db = self.connection()?;
        let tx = db.begin(true)?;
        questions::ask(&tx, task, &question)?;
        tx.commit()?;
        Ok(())
    }

    async fn pending_questions(
        &self,
        run: Option<&str>,
        limit: i64,
    ) -> Result<Vec<Question>, PersistError> {
        questions::pending(&*self.read_connection()?, run, limit)
    }

    async fn expire_question(
        &self,
        task: &TaskRecord,
        request: &str,
    ) -> Result<bool, PersistError> {
        let db = self.connection()?;
        let tx = db.begin(true)?;
        let changed = questions::resolve(&tx, task, request, "expired", &now())?;
        tx.commit()?;
        Ok(changed)
    }
}

fn apply(
    tx: &Connection,
    task: &Target,
    control: &Control,
    effect: Effect,
    seq: i64,
    at: &str,
    receipt: &mut Value,
) -> Result<(&'static str, &'static str), PersistError> {
    let run = &control.run_id;
    if task.scheduled.is_none() && !matches!(effect, Effect::Approval(_) | Effect::Refuse(_)) {
        return Ok(("refused", "unsupported_run"));
    }
    let prompt = task.scheduled.as_ref().is_some_and(|t| t.kind == "prompt");
    match effect {
        Effect::Refuse(reason) => Ok(("refused", reason)),
        Effect::Takeover if !prompt => Ok(("refused", "unsupported_run")),
        Effect::Takeover => {
            let changed = tx.execute(
                "INSERT INTO run_takeovers(run_id,control_seq) VALUES(?1,?2) ON CONFLICT(run_id) DO NOTHING",
                params![run, seq],
            )?;
            if changed == 0 {
                return Ok(("refused", "already_taken_over"));
            }
            Ok(("taken_over", "runtime_actions_paused"))
        }
        Effect::HandBack => {
            if tx.execute("DELETE FROM run_takeovers WHERE run_id=?1", [run])? == 0 {
                return Ok(("refused", "not_taken_over"));
            }
            Ok(("handed_back", "runtime_actions_resumed"))
        }
        Effect::Cancel => {
            let transition = if task.status == "running" {
                ("cancel_requested", "awaiting_worker")
            } else {
                ("cancelled", "stopped_before_dispatch")
            };
            receipt["status"] = json!(transition.0);
            Ok(transition)
        }
        Effect::Steer {
            input,
            capability,
            reason,
        } => {
            let Some(input) = steer::submit_in(tx, run, &control.key_hash, input)? else {
                let reason = match &task.session_id {
                    None => "missing_session",
                    Some(id) if turns::session_fenced(tx, id)? => "needs_reconciliation",
                    _ if !prompt => "unsupported_run",
                    _ => "inactive_run_or_session",
                };
                return Ok(("refused", reason));
            };
            receipt["input_id"] = json!(input.id);
            receipt["steer"] = capability;
            Ok(match input.state.as_str() {
                "steered" => ("steered", "runtime_accepted"),
                "stopped" | "unconfirmed" => ("refused", "input_unavailable"),
                _ if held(tx, run)? => ("queued", "taken_over"),
                _ => ("queued", reason),
            })
        }
        Effect::Answer { request_id } => {
            let task = task
                .scheduled
                .as_ref()
                .ok_or(PersistError::InvalidInput("question requires a task"))?;
            if turns::active_task(tx, task, at)?.as_deref() != Some("running")
                || !questions::resolve(tx, task, &request_id, "answered", at)?
            {
                return Ok(("refused", "question_not_pending"));
            }
            Ok(("answered", "input_accepted"))
        }
        Effect::Approval(mut approval) => {
            if !matches!(approval.status.as_str(), "approved" | "denied") {
                return Err(PersistError::InvalidInput("invalid approval decision"));
            }
            if approval.run_id.as_deref() != Some(run)
                || approval
                    .session_id
                    .as_ref()
                    .is_some_and(|id| Some(id) != task.session_id.as_ref())
            {
                return Ok(("refused", "approval_not_for_run"));
            }
            approval.decided_by = Some(control.actor.clone());
            approval.decided_at = Some(at.into());
            if !decide_pending_in(tx, &approval)? {
                return Ok(("refused", "approval_not_pending"));
            }
            receipt["decided_by"] = json!(control.actor);
            Ok(if approval.status == "approved" {
                ("approved", "owner_decision")
            } else {
                ("denied", "owner_decision")
            })
        }
        Effect::RuntimeDecision {
            task: expected,
            event,
            expires_at_unix,
        } => {
            if &expected.id != run
                || event.event_type != "prompt.approval.resolved"
                || event.data["run_id"] != control.run_id
                || event.data["decided_by"] != control.actor
                || Some(&event.session_id) != task.session_id.as_ref()
                || expires_at_unix <= Utc::now().timestamp()
                || !turns::append_delta(tx, &expected, &event, at)?
            {
                return Ok(("refused", "approval_not_pending"));
            }
            receipt["option_id"] = event.data["option_id"].clone();
            receipt["decided_by"] = json!(control.actor);
            Ok(("resolved", "owner_decision"))
        }
    }
}

/// Admission receipts stay immutable. Keep mutable adapter delivery views
/// identical across legacy input refreshes, control reads and stream events.
pub fn steer_delivery(
    run: &str,
    id: &str,
    state: &str,
    receipt: &Value,
    taken_over: bool,
    returned: Option<&str>,
) -> Value {
    let (outcome, reason) = match state {
        "steered" => ("steered", "runtime_accepted"),
        "stopped" => ("refused", "explicit_stop"),
        "unconfirmed" => ("refused", "provider_outcome_unconfirmed"),
        "scheduled" => ("queued", "next_turn_scheduled"),
        "continued" => ("queued", "next_turn_accepted"),
        "handoff_returned" => ("refused", returned.unwrap_or("handoff_returned")),
        "sending" | "starting" => ("queued", "awaiting_confirmation"),
        // A hold is dynamic. The immutable receipt describes admission, but
        // the FIFO might have become paused or resumed in the meantime.
        "queued" | "next_turn" if taken_over => ("queued", "taken_over"),
        "queued" if receipt["reason"] == "taken_over" => ("queued", "waiting_for_step"),
        "next_turn"
            if matches!(
                receipt["reason"].as_str(),
                Some("waiting_for_step" | "taken_over")
            ) =>
        {
            ("queued", "next_turn")
        }
        _ => (
            "queued",
            receipt["reason"].as_str().unwrap_or("waiting_for_step"),
        ),
    };
    let mut result = json!({
        "run_id": run, "input_id": id, "steer": receipt["steer"],
        "outcome": outcome, "reason": reason,
        "next_run_id": (state=="scheduled").then(||format!("run_steer_{id}")),
        "delivered_run_id": (state=="continued").then_some(run)
    });
    if state == "handoff_returned" {
        result["handoff_id"] = json!(format!("handoff_run_steer_{id}"));
    }
    result
}

pub(super) fn delivered(
    tx: &Connection,
    task: &TaskRecord,
    input: &SteerInput,
    phase: &str,
    at: &str,
) -> Result<(), PersistError> {
    let Some(session) = &task.session_id else {
        return Ok(());
    };
    let control = tx
        .query_row(
            "SELECT c.receipt_json FROM run_controls c
         JOIN steer_inputs i ON c.run_id=i.run_id AND c.key_hash=i.key_hash
         WHERE i.run_id=?1 AND i.input_id=?2",
            params![task.id, input.id],
            |r| r.get::<String>(0),
        )
        .optional()?;
    if let Some(raw) = control {
        let receipt: Value = serde_json::from_str(&raw)?;
        if receipt["input_id"] == input.id {
            turns::write_event(
                tx,
                &EventRecord {
                    id: format!("evt_steer_delivery_{}_{phase}", input.id),
                    session_id: session.clone(),
                    seq: 0,
                    event_type: "prompt.steer.delivery".into(),
                    data: steer_delivery(
                        &task.id,
                        &input.id,
                        &input.state,
                        &receipt,
                        held(tx, &task.id)?,
                        None,
                    ),
                    created_at: at.into(),
                },
            )?;
        }
    }
    Ok(())
}

pub(super) fn decide_pending_in(
    tx: &Connection,
    approval: &ApprovalRecord,
) -> Result<bool, PersistError> {
    let changed = tx.execute(
        "UPDATE approvals SET status=?1, decided_at=?2, decided_by=?3 WHERE id=?4 AND status='pending'
          AND (run_id=?5 OR (run_id IS NULL AND CAST(?5 AS TEXT) IS NULL))",
        params![approval.status, approval.decided_at, approval.decided_by, approval.id, approval.run_id],
    )?;
    if changed == 1 {
        tx.execute(
            "DELETE FROM issue_approval_links WHERE approval_id=?1",
            [&approval.id],
        )?;
    }
    Ok(changed == 1)
}

pub(super) fn end_attempt(
    tx: &Connection,
    task: &TaskRecord,
    at: &str,
    reason: &str,
) -> Result<(), PersistError> {
    if task.status != "retry_wait" || reason == "cancelled" {
        tx.execute("DELETE FROM run_takeovers WHERE run_id=?1", [&task.id])?;
    }
    questions::interrupt(tx, task, at, reason)
}
