//! Trusted attribution and transactional quotas. The task wire format is
//! intentionally not an authority for either the tenant or the subject.
use crate::{db::Connection, PersistError};
use cuemesh_core::platform::{AuthMethod, Principal};
use rusqlite::params;
use std::future::Future;

tokio::task_local! {
    static SUBJECT: Subject;
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Subject {
    id: String,
    // While serving an HTTP request, also fence a stale/unscoped handler
    // from accidentally running an operation through the root store.
    tenant: Option<String>,
}

pub(crate) fn storage_account(principal: &Principal) -> Result<&str, PersistError> {
    if principal.subject_id.trim().is_empty() || principal.tenant_id.trim().is_empty() {
        return Err(PersistError::InvalidInput("missing storage identity"));
    }
    match principal.auth_method {
        AuthMethod::OidcJwt | AuthMethod::ExternalGateway => principal
            .mapped_account_id()
            .ok_or(PersistError::InvalidInput("missing mapped account")),
        AuthMethod::StaticToken if principal.subject_id.starts_with("account:") => principal
            .mapped_account_id()
            .ok_or(PersistError::InvalidInput("invalid account binding")),
        _ => Ok(&principal.tenant_id),
    }
}

impl Subject {
    pub fn authenticated(principal: &Principal) -> Result<Self, PersistError> {
        Self::for_account(principal, storage_account(principal)?)
    }

    /// Use the server-mapped storage account. External tenant metadata may
    /// legitimately differ from it and must never choose a database schema.
    pub fn for_account(principal: &Principal, account: &str) -> Result<Self, PersistError> {
        if principal.subject_id.trim().is_empty()
            || principal.tenant_id.trim().is_empty()
            || account.is_empty()
        {
            return Err(PersistError::InvalidInput("missing quota identity"));
        }
        Ok(Self {
            id: principal.subject_id.clone(),
            tenant: Some(account.to_owned()),
        })
    }

    pub fn current() -> Self {
        SUBJECT
            .try_with(Clone::clone)
            .unwrap_or_else(|_| Self::restored("system".into()))
    }

    /// Limit the binding to one request or one claimed task. Children cannot
    /// change their identity using prompt options, metadata or HTTP headers.
    pub async fn scope<F: Future>(self, future: F) -> F::Output {
        SUBJECT.scope(self, future).await
    }

    pub(super) fn sync_scope<T>(self, f: impl FnOnce() -> T) -> T {
        SUBJECT.sync_scope(self, f)
    }

    pub(super) fn restored(subject: String) -> Self {
        Self {
            id: subject,
            tenant: None,
        }
    }

    /// Resolve a continuation inside the same account and write reservation
    /// as its parent. Never charge a recovering worker, webhook or approver.
    pub(super) fn for_run(db: &Connection, run: &str) -> Result<Self, PersistError> {
        let id = db.query_row(
            "SELECT quota_subject FROM tasks WHERE id=?1",
            [run],
            |row| row.get(0),
        )?;
        Ok(Self {
            id,
            tenant: Self::current().tenant,
        })
    }

    pub fn as_str(&self) -> &str {
        &self.id
    }

    pub(super) fn permits(&self, tenant: &str) -> bool {
        self.tenant
            .as_deref()
            .is_none_or(|expected| expected == tenant)
    }

    pub(super) fn in_tenant(mut self, tenant: &str) -> Self {
        self.tenant = Some(tenant.to_owned());
        self
    }
}

#[derive(Clone, Copy, Debug)]
pub struct Limits {
    pub tenant: u32,
    pub user: u32,
}

#[derive(Clone, Copy, Debug)]
pub enum Resource {
    Request,
    Model,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Exhausted {
    Tenant,
    User,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Rejection {
    pub exhausted: Exhausted,
    pub retry_after: u32,
}

/// One atomic admission under the account's existing write reservation.
/// Never charge a tenant for a request already denied by the user's bucket.
/// Only two rows per authenticated subject, independent of elapsed time.
pub(super) fn admit(
    db: &Connection,
    subject: &Subject,
    resource: Resource,
    limits: Limits,
    utc_seconds: i64,
) -> Result<Option<Rejection>, PersistError> {
    let tx = db.begin(true)?;
    let kind = match resource {
        Resource::Request => "request",
        Resource::Model => "model",
    };
    // A worker queued just before the boundary can run after another worker
    // has already advanced the minute. Never roll a budget back in time.
    let (tenant_minute, tenant, user_minute, user): (Option<i64>, i64, Option<i64>, i64) = tx
        .query_row(
            "SELECT MAX(CASE WHEN subject='' THEN minute END),
                COALESCE(MAX(CASE WHEN subject='' THEN used END),0),
                MAX(CASE WHEN subject=?2 THEN minute END),
                COALESCE(MAX(CASE WHEN subject=?2 THEN used END),0)
         FROM request_quotas WHERE resource=?1 AND subject IN ('',?2)",
            params![kind, subject.as_str()],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)),
        )?;
    let minute = tenant_minute
        .unwrap_or(i64::MIN)
        .max(utc_seconds.div_euclid(60));
    let tenant = if tenant_minute == Some(minute) {
        tenant
    } else {
        0
    };
    let user = if user_minute == Some(minute) { user } else { 0 };
    let exhausted = if tenant >= i64::from(limits.tenant) {
        Some(Exhausted::Tenant)
    } else if user >= i64::from(limits.user) {
        Some(Exhausted::User)
    } else {
        None
    };
    if exhausted.is_none() {
        tx.execute(
            "INSERT INTO request_quotas(resource,subject,minute,used)
             VALUES (?1,'',?2,?3), (?1,?4,?2,?5)
             ON CONFLICT(resource,subject) DO UPDATE SET minute=excluded.minute,used=excluded.used",
            params![kind, minute, tenant + 1, subject.as_str(), user + 1],
        )?;
    }
    tx.commit()?;
    Ok(exhausted.map(|exhausted| Rejection {
        exhausted,
        retry_after: minute
            .saturating_add(1)
            .saturating_mul(60)
            .saturating_sub(utc_seconds)
            .clamp(1, i64::from(u32::MAX)) as u32,
    }))
}

/// Shares the claim transaction with lease recovery and runtime fences.
/// A quota hold never claims a task or increments its attempt count. Leave
/// other subsystems' reasons intact, including waiting_for_runtime_capacity.
pub(super) fn refresh_waiting(
    tx: &Connection,
    now: &str,
    limits: Limits,
) -> Result<(), PersistError> {
    tx.execute(
        "WITH active AS (
            SELECT quota_subject,COUNT(*) AS n FROM tasks
            WHERE status IN ('running','cancel_requested') GROUP BY quota_subject
         ), reasons AS (
            SELECT ready.id,ready.waiting_reason,
              CASE WHEN (SELECT COALESCE(SUM(n),0) FROM active) >= CAST(?2 AS BIGINT)
                     THEN 'waiting_for_tenant_capacity'
                   WHEN COALESCE((SELECT n FROM active WHERE quota_subject=ready.quota_subject),0) >= CAST(?3 AS BIGINT)
                     THEN 'waiting_for_user_capacity'
              END AS reason
            FROM tasks ready WHERE ready.status IN ('queued','retry_wait')
              AND ready.run_after <= ?1 AND (ready.waiting_reason IS NULL OR
                ready.waiting_reason IN ('waiting_for_user_capacity','waiting_for_tenant_capacity'))
         )
         UPDATE tasks SET waiting_reason=(SELECT reason FROM reasons WHERE reasons.id=tasks.id)
         WHERE id IN (SELECT id FROM reasons WHERE waiting_reason IS DISTINCT FROM reason)",
        params![now,limits.tenant,limits.user],
    )?;
    Ok(())
}

/// Never-served subjects go first, then the least recently dispatched.
pub(super) fn fair_order(limits: Limits) -> String {
    // The human-readable reason is diagnostic only. Never trust a task's
    // waiting_reason (including other subsystems' holds) as the quota fence.
    format!(
        " AND (SELECT COUNT(*) FROM tasks active
                 WHERE active.status IN ('running','cancel_requested')) < {}
          AND (SELECT COUNT(*) FROM tasks active
                 WHERE active.status IN ('running','cancel_requested')
                   AND active.quota_subject=ready.quota_subject) < {}
          ORDER BY COALESCE((SELECT last_turn FROM task_dispatch
                             WHERE subject=ready.quota_subject),0), ",
        limits.tenant, limits.user
    )
}

pub(super) fn record_dispatch(tx: &Connection, subject: &Subject) -> Result<(), PersistError> {
    tx.execute(
        "INSERT INTO task_dispatch(subject,last_turn)
         VALUES (?1,(SELECT COALESCE(MAX(last_turn),0)+1 FROM task_dispatch))
         ON CONFLICT(subject) DO UPDATE SET last_turn=excluded.last_turn",
        [subject.as_str()],
    )?;
    Ok(())
}
