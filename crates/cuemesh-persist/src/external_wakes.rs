//! Run-bound completions. A binding is its own one-shot outbox. Signed event
//! delivery, wake admission, unbinding and claiming share the store write lock.
use super::*;
use serde::Serialize;
use std::collections::HashSet;

/// Only an account request can manage a completed turn. A per-turn MCP
/// connection must still own its original live lease when the write commits.
#[derive(Clone, Debug)]
pub struct BindingClaim {
    pub run_id: String,
    pub session_id: String,
    pub agent_id: String,
    pub generation: i64,
}

impl BindingClaim {
    pub fn matches(&self, task: &TaskRecord) -> bool {
        self.generation > 0
            && task.id == self.run_id
            && task.lease_generation == self.generation
            && task.agent_id == self.agent_id
            && task.session_id.as_deref() == Some(&self.session_id)
            && task.kind == "prompt"
            && task.source != "handoff_wake"
            && task.status == "running"
            && task
                .lease_until
                .as_deref()
                .and_then(|until| chrono::DateTime::parse_from_rfc3339(until).ok())
                .is_some_and(|until| until > Utc::now())
    }
}

#[derive(Clone, Debug)]
pub struct NewExternalBinding {
    pub binding_id: String,
    pub run_id: String,
    pub source_id: String,
    pub external_id: String,
    pub terminal_events: Vec<String>,
    pub claim: Option<BindingClaim>,
}

/// Only verified, normalized routing fields enter the wake path. No event text,
/// approval, runtime options, target session or prompt can come from the sender.
#[derive(Clone, Debug)]
pub struct ExternalEvent {
    pub source_id: String,
    pub event_key: String,
    pub digest: String,
    pub external_id: String,
    pub event_type: String,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct ExternalBinding {
    pub binding_id: String,
    pub run_id: String,
    pub session_id: String,
    pub agent_id: String,
    pub thread_id: String,
    pub source_id: String,
    pub external_id: String,
    pub terminal_events: Vec<String>,
    pub created_at: String,
    pub event_type: Option<String>,
    pub received_at: Option<String>,
    pub wake_run_id: Option<String>,
}

impl ExternalBinding {
    pub fn admission(&self) -> Admission {
        Admission {
            parent: Some((self.run_id.clone(), REQUEST_CANCEL.into())),
            goal: None,
        }
    }

    pub fn wake_key(&self) -> String {
        format!("external:{}", self.binding_id)
    }

    fn matches_task(&self, task: &TaskRecord) -> bool {
        task.kind == "prompt"
            && task.source == "handoff_wake"
            && task.session_id.as_deref() == Some(&self.session_id)
            && task.agent_id == self.agent_id
            && task.thread_id.as_deref() == Some(&self.thread_id)
            && binding_marker(task) == Some(&self.binding_id)
    }
}

#[async_trait]
pub trait ExternalWakeStore: Send + Sync {
    async fn bind_external(&self, new: NewExternalBinding)
        -> Result<ExternalBinding, PersistError>;
    async fn external_bindings(&self, run: &str) -> Result<Vec<ExternalBinding>, PersistError>;
    async fn unbind_external(
        &self,
        run: &str,
        binding: &str,
        claim: Option<BindingClaim>,
    ) -> Result<(), PersistError>;
    async fn receive_external_event(&self, event: ExternalEvent) -> Result<i64, PersistError>;
    async fn pending_external_wakes(&self) -> Result<Vec<ExternalBinding>, PersistError>;
    async fn admit_external_wake(
        &self,
        expected: &ExternalBinding,
        task: &TaskRecord,
        fingerprint: &str,
    ) -> Result<bool, PersistError>;
}

const COLUMNS: &str = "binding_id,run_id,session_id,agent_id,thread_id,source_id,external_id,
    terminal_events,created_at,event_type,received_at,wake_run_id";

fn row(r: &db::Row<'_, '_>) -> rusqlite::Result<ExternalBinding> {
    Ok(ExternalBinding {
        binding_id: r.get(0)?,
        run_id: r.get(1)?,
        session_id: r.get(2)?,
        agent_id: r.get(3)?,
        thread_id: r.get(4)?,
        source_id: r.get(5)?,
        external_id: r.get(6)?,
        terminal_events: serde_json::from_str(&r.get::<String>(7)?)
            .map_err(|_| rusqlite::Error::InvalidQuery)?,
        created_at: r.get(8)?,
        event_type: r.get(9)?,
        received_at: r.get(10)?,
        wake_run_id: r.get(11)?,
    })
}

fn active_source(db: &Connection, id: &str) -> Result<(), PersistError> {
    if !db.query_row(
        "SELECT EXISTS(SELECT 1 FROM work_event_sources WHERE id=?1 AND enabled=1)",
        [id],
        |r| r.get::<bool>(0),
    )? {
        return Err(PersistError::NotFound(id.into()));
    }
    Ok(())
}

fn current_session(
    db: &Connection,
    threads: &Value,
    session: &str,
    created_at: &str,
) -> Result<bool, PersistError> {
    Ok(threads[session]["deleted"] != true
        && !turns::has_fresh_start_after(db, session, created_at)?)
}

// Use the originating lane and session, never a new agent chosen by ingress.
// The same target checks apply both before scheduling and at actual claim.
const TARGET: &str =
    "(SELECT b.*, b.session_id AS report_session_id, t.created_at AS run_created_at
    FROM external_bindings b
    JOIN work_event_sources e ON e.id=b.source_id AND e.enabled=1
    JOIN sessions s ON s.id=b.session_id AND s.agent_id=b.agent_id AND s.status='open'
    JOIN tasks t ON t.id=b.run_id AND t.session_id=b.session_id AND t.agent_id=b.agent_id
        AND COALESCE(t.thread_id,t.session_id)=b.thread_id
        AND t.kind='prompt' AND t.status='completed' AND t.source<>'handoff_wake'
    WHERE b.unbound_at IS NULL AND b.event_type IS NOT NULL
      AND NOT EXISTS(SELECT 1 FROM task_rewinds r WHERE r.previous_run_id=b.run_id)) d";

fn pending(db: &Connection, binding: Option<&str>) -> Result<Vec<ExternalBinding>, PersistError> {
    // Avoid planning joins against sessions and tasks on each idle scheduler tick.
    if binding.is_none()
        && !db.query_row(
            "SELECT EXISTS(SELECT 1 FROM external_bindings
         WHERE unbound_at IS NULL AND event_type IS NOT NULL AND wake_run_id IS NULL)",
            params![],
            |r| r.get::<bool>(0),
        )?
    {
        return Ok(Vec::new());
    }
    let mut stmt = db.prepare(&format!(
        "SELECT {COLUMNS},run_created_at FROM {TARGET} WHERE wake_run_id IS NULL
        AND (CAST(?2 AS TEXT) IS NULL OR binding_id=?2) AND {}
        ORDER BY received_at,binding_id",
        handoff::IDLE
    ))?;
    let candidates = stmt.query_map(
        params![cuemesh_core::RECONCILIATION_REQUIRED_ERROR, binding],
        |r| Ok((row(r)?, r.get::<String>(12)?)),
    )?;
    if candidates.len() == 0 {
        return Ok(Vec::new());
    }
    // The thread metadata is one account-wide document, read once per scan.
    let (_, threads) = read_settings(db, "session_threads")?;
    let mut seen = HashSet::new();
    let mut ready = Vec::new();
    for result in candidates {
        let (item, created_at) = result?;
        // Admit one report per idle session. Other completions remain durable.
        if !seen.contains(&item.session_id)
            && current_session(db, &threads, &item.session_id, &created_at)?
        {
            seen.insert(item.session_id.clone());
            ready.push(item);
        }
    }
    Ok(ready)
}

fn binding_marker(task: &TaskRecord) -> Option<&str> {
    task.context
        .as_ref()?
        .pointer("/attrs/external_binding_id")?
        .as_str()
}

pub(super) fn claimable(db: &Connection, task: &TaskRecord) -> Result<bool, PersistError> {
    if task.source != "handoff_wake" {
        return Ok(true);
    }
    // An explicitly authorized rewind is another attempt of the same report.
    // The one-shot binding always references the first admission.
    let report = if task.id.starts_with(task_checkpoints::REWIND_PREFIX) {
        task_checkpoints::root(db, &task.id)?
    } else {
        task.id.clone()
    };
    if binding_marker(task).is_none() {
        // A context patch must never turn a bound wake into an ordinary
        // delegation report and thereby skip the target checks.
        return Ok(!db.query_row(
            "SELECT EXISTS(SELECT 1 FROM external_bindings WHERE wake_run_id=?1)",
            [&report],
            |r| r.get::<bool>(0),
        )?);
    }
    let Some((binding, created_at)) = db
        .query_row(
            &format!("SELECT {COLUMNS},run_created_at FROM {TARGET} WHERE wake_run_id=?1"),
            [&report],
            |r| Ok((row(r)?, r.get::<String>(12)?)),
        )
        .optional()?
    else {
        return Ok(false);
    };
    let (_, threads) = read_settings(db, "session_threads")?;
    Ok(binding.matches_task(task)
        && current_session(db, &threads, &binding.session_id, &created_at)?)
}

/// A stop may arrive after the originating turn completed and before a wake
/// has a lineage edge. Admitted reports use the normal cancellation cascade.
pub(super) fn stop_pending(db: &Connection, run: &str, at: &str) -> Result<(), PersistError> {
    db.execute(
        "UPDATE external_bindings SET unbound_at=?2
         WHERE run_id=?1 AND unbound_at IS NULL AND wake_run_id IS NULL",
        params![run, at],
    )?;
    Ok(())
}

/// Only reports belonging to this binding are retired. A claimed turn must
/// pass the same target check again at the durable dispatch boundary.
fn detach(db: &Connection, run: &str, binding: &str, at: &str) -> Result<(), PersistError> {
    let report = db
        .query_row(
            "UPDATE external_bindings SET unbound_at=COALESCE(unbound_at,?3)
         WHERE run_id=?1 AND binding_id=?2 RETURNING wake_run_id",
            params![run, binding, at],
            |r| r.get::<Option<String>>(0),
        )
        .optional()?
        .ok_or_else(|| PersistError::NotFound(binding.into()))?;
    if let Some(report) = report {
        let (current, _) = task_checkpoints::current(db, &report)?;
        if turns::task_by_id(db, &current)?.is_some_and(|task| {
            task.source == "handoff_wake"
                && matches!(
                    task.status.as_str(),
                    "queued" | "retry_wait" | task_checkpoints::HELD
                )
        }) {
            turns::cancel_one(db, &current, at)?;
        }
    }
    Ok(())
}

pub(super) fn retire_origin(db: &Connection, run: &str, at: &str) -> Result<(), PersistError> {
    let ids = db
        .prepare("SELECT binding_id FROM external_bindings WHERE run_id=?1 AND unbound_at IS NULL")?
        .query_map([run], |r| r.get::<String>(0))?;
    for id in ids {
        detach(db, run, &id?, at)?;
    }
    Ok(())
}

fn validate(new: &mut NewExternalBinding) -> Result<(), PersistError> {
    let valid = |s: &str, max| {
        !s.is_empty() && s.len() <= max && s.trim() == s && !s.chars().any(char::is_control)
    };
    if !valid(&new.binding_id, 96)
        || !valid(&new.source_id, 96)
        || !valid(&new.external_id, 240)
        || !(1..=16).contains(&new.terminal_events.len())
        || new.terminal_events.iter().any(|name| !valid(name, 96))
    {
        return Err(PersistError::InvalidInput(
            "expected a source, external ID and 1 to 16 exact terminal event names",
        ));
    }
    new.terminal_events.sort();
    new.terminal_events.dedup();
    Ok(())
}

#[async_trait]
impl ExternalWakeStore for RelationalStore {
    async fn bind_external(
        &self,
        mut new: NewExternalBinding,
    ) -> Result<ExternalBinding, PersistError> {
        validate(&mut new)?;
        let db = self.connection()?;
        let tx = db.begin(true)?;
        let task = turns::task_by_id(&tx, &new.run_id)?
            .ok_or_else(|| PersistError::NotFound(new.run_id.clone()))?;
        if new
            .claim
            .as_ref()
            .is_some_and(|claim| !claim.matches(&task))
        {
            return Err(PersistError::Conflict("external binding lease expired"));
        }
        active_source(&tx, &new.source_id)?;
        let session = task.session_id.as_deref().ok_or(PersistError::Conflict(
            "an external binding requires a session prompt",
        ))?;
        let (_, threads) = read_settings(&tx, "session_threads")?;
        if task.kind != "prompt"
            || task.source == "handoff_wake"
            || !matches!(
                task.status.as_str(),
                "queued" | "running" | "retry_wait" | "completed"
            )
            || !tx.query_row(
                "SELECT EXISTS(SELECT 1 FROM sessions WHERE id=?1 AND agent_id=?2 AND status='open'
                 AND NOT EXISTS(SELECT 1 FROM task_rewinds WHERE previous_run_id=?3))",
                params![session, task.agent_id, task.id],
                |r| r.get::<bool>(0),
            )?
            || !current_session(&tx, &threads, session, &task.created_at)?
        {
            return Err(PersistError::Conflict(
                "external binding target is no longer valid",
            ));
        }
        if let Some(previous) = tx
            .query_row(
                &format!(
                    "SELECT {COLUMNS} FROM external_bindings WHERE run_id=?1
                AND source_id=?2 AND external_id=?3 AND unbound_at IS NULL"
                ),
                params![new.run_id, new.source_id, new.external_id],
                row,
            )
            .optional()?
        {
            if previous.terminal_events != new.terminal_events {
                return Err(PersistError::Conflict(
                    "unbind before changing terminal events",
                ));
            }
            return Ok(previous);
        }
        let thread = task.thread_id.as_deref().unwrap_or(session);
        let created_at = now();
        tx.execute(
            "INSERT INTO external_bindings(binding_id,run_id,session_id,agent_id,thread_id,
                source_id,external_id,terminal_events,created_at)
             VALUES(?1,?2,?3,?4,?5,?6,?7,?8,?9)",
            params![
                new.binding_id,
                new.run_id,
                session,
                task.agent_id,
                thread,
                new.source_id,
                new.external_id,
                serde_json::to_string(&new.terminal_events)?,
                created_at
            ],
        )?;
        let item = tx.query_row(
            &format!("SELECT {COLUMNS} FROM external_bindings WHERE binding_id=?1"),
            [&new.binding_id],
            row,
        )?;
        tx.commit()?;
        Ok(item)
    }

    async fn external_bindings(&self, run: &str) -> Result<Vec<ExternalBinding>, PersistError> {
        let db = self.read_connection()?;
        let mut stmt = db.prepare(&format!(
            "SELECT {COLUMNS} FROM external_bindings WHERE run_id=?1 AND unbound_at IS NULL
             ORDER BY created_at,binding_id"
        ))?;
        let rows = stmt.query_map([run], row)?.collect::<Result<Vec<_>, _>>()?;
        Ok(rows)
    }

    async fn unbind_external(
        &self,
        run: &str,
        binding: &str,
        claim: Option<BindingClaim>,
    ) -> Result<(), PersistError> {
        let db = self.connection()?;
        let tx = db.begin(true)?;
        if let Some(claim) = claim {
            if !turns::task_by_id(&tx, run)?.is_some_and(|task| claim.matches(&task)) {
                return Err(PersistError::Conflict("external binding lease expired"));
            }
        }
        detach(&tx, run, binding, &now())?;
        tx.commit()?;
        Ok(())
    }

    async fn receive_external_event(&self, event: ExternalEvent) -> Result<i64, PersistError> {
        let db = self.connection()?;
        let tx = db.begin(true)?;
        active_source(&tx, &event.source_id)?;
        if let Some((digest, matched)) = tx.query_row(
            "SELECT digest,matched FROM external_event_receipts WHERE source_id=?1 AND event_key=?2",
            params![event.source_id,event.event_key],
            |r| Ok((r.get::<String>(0)?, r.get::<i64>(1)?)),
        ).optional()? {
            if digest != event.digest {
                return Err(PersistError::Conflict("event ID reused with different content"));
            }
            return Ok(matched);
        }
        let at = now();
        let mut matched = 0_i64;
        let mut stmt = tx.prepare(
            "SELECT binding_id,terminal_events FROM external_bindings
             WHERE source_id=?1 AND external_id=?2 AND unbound_at IS NULL AND event_type IS NULL",
        )?;
        for result in stmt.query_map(params![event.source_id, event.external_id], |r| {
            Ok((r.get::<String>(0)?, r.get::<String>(1)?))
        })? {
            let (id, events) = result?;
            if serde_json::from_str::<Vec<String>>(&events)?.contains(&event.event_type) {
                matched += tx.execute(
                    "UPDATE external_bindings SET event_type=?2,received_at=?3
                     WHERE binding_id=?1 AND event_type IS NULL AND unbound_at IS NULL",
                    params![id, event.event_type, at],
                )? as i64;
            }
        }
        tx.execute(
            "INSERT INTO external_event_receipts(source_id,event_key,digest,matched)
             VALUES(?1,?2,?3,?4)",
            params![event.source_id, event.event_key, event.digest, matched],
        )?;
        tx.commit()?;
        Ok(matched)
    }

    async fn pending_external_wakes(&self) -> Result<Vec<ExternalBinding>, PersistError> {
        pending(&*self.read_connection()?, None)
    }

    async fn admit_external_wake(
        &self,
        expected: &ExternalBinding,
        task: &TaskRecord,
        fingerprint: &str,
    ) -> Result<bool, PersistError> {
        if !expected.matches_task(task) || task.status != "queued" || task.max_attempts != 1 {
            return Err(PersistError::InvalidInput("invalid external wake target"));
        }
        let db = self.connection()?;
        let tx = db.begin(true)?;
        if pending(&tx, Some(&expected.binding_id))?.first() != Some(expected) {
            return Ok(false);
        }
        // pending() just revalidated the stored binding and originating
        // task. Delivery can happen much later, outside any user request.
        quota::Subject::for_run(&tx, &expected.run_id)?.sync_scope(|| {
            handoff::admit_wake_in(
                &tx,
                task,
                Some(&expected.admission()),
                &expected.wake_key(),
                fingerprint,
            )
        })?;
        tx.execute(
            "UPDATE external_bindings SET wake_run_id=?1 WHERE binding_id=?2",
            params![task.id, expected.binding_id],
        )?;
        tx.commit()?;
        Ok(true)
    }
}
