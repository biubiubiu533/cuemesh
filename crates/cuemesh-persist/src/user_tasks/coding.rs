//! Separate coding threads retain their own execution and approval scope.
//! Only references and state changes are projected onto the originating
//! request. A read, reconnect or parent cancellation never starts a child.
use super::*;

#[derive(Clone, Debug, Serialize)]
pub struct CodingReceipt {
    pub run_id: String,
    pub origin_run_id: String,
    pub session_id: String,
    pub project_id: String,
    pub status: String,
    pub needs_reconciliation: bool,
    pub updated_at: String,
}

const CHILDREN: &str = "FROM user_task_runs m
    JOIN run_lineage l ON l.parent_run_id=m.run_id
    JOIN tasks c ON c.id=l.run_id
    LEFT JOIN prompt_reconciliations ack ON ack.run_id=c.id AND ack.session_id=c.session_id
    WHERE m.task_id=?1 AND c.source='coding_thread'";

pub(super) fn outstanding(db: &Connection, task: &str) -> Result<bool, PersistError> {
    let sql = format!(
        "SELECT EXISTS(SELECT 1 {CHILDREN}
        AND (c.status NOT IN ('completed','failed','cancelled')
            OR (c.last_error=?2 AND ack.run_id IS NULL)))"
    );
    Ok(db.query_row(
        &sql,
        params![task, cuemesh_core::RECONCILIATION_REQUIRED_ERROR],
        |r| r.get(0),
    )?)
}

pub(super) fn list(
    db: &Connection,
    id: &str,
    limit: i64,
) -> Result<Vec<CodingReceipt>, PersistError> {
    let sql = format!(
        "SELECT c.id,l.parent_run_id,c.session_id,json_extract(c.context_json,'$.project_id'),
            c.status,c.last_error,ack.run_id,c.updated_at {CHILDREN}
            ORDER BY CASE WHEN c.last_error=?2 AND ack.run_id IS NULL THEN 0
                WHEN c.status NOT IN ('completed','failed','cancelled') THEN 1 ELSE 2 END,
                c.updated_at DESC,c.id LIMIT ?3"
    );
    let rows = db
        .prepare(&sql)?
        .query_map(
            params![id, cuemesh_core::RECONCILIATION_REQUIRED_ERROR, limit],
            |r| {
                Ok(CodingReceipt {
                    run_id: r.get(0)?,
                    origin_run_id: r.get(1)?,
                    session_id: r.get(2)?,
                    project_id: r.get(3)?,
                    status: r.get(4)?,
                    needs_reconciliation: r.get::<Option<String>>(5)?.as_deref()
                        == Some(cuemesh_core::RECONCILIATION_REQUIRED_ERROR)
                        && r.get::<Option<String>>(6)?.is_none(),
                    updated_at: r.get(7)?,
                })
            },
        )?
        .collect::<Result<Vec<_>, _>>()?;
    Ok(rows)
}

pub(super) fn observe(
    db: &Connection,
    child: &TaskRecord,
    kind: &str,
    at: &str,
) -> Result<(), PersistError> {
    let Some(link) = lineage::parent(db, &child.id)? else {
        return Ok(());
    };
    let Some(mut task) = query::by_run(db, &link.parent_run_id)? else {
        return Ok(());
    };
    let status = kind.strip_prefix("prompt.").unwrap_or(kind);
    if task.last_run_id == link.parent_run_id && task.status != "done" {
        if child.needs_reconciliation() && kind != "reconciled" {
            task.blocker = Some("coding_needs_reconciliation".into());
        } else if kind == "reconciled"
            && task.blocker.as_deref() == Some("coding_needs_reconciliation")
        {
            if !outstanding(db, &task.id)? {
                task.blocker = Some("review_before_resume".into());
            }
        } else if matches!(task.blocker.as_deref(), None | Some("coding_in_progress")) {
            if matches!(status, "failed" | "cancelled") {
                task.blocker = Some(format!("coding_{status}"));
            } else if outstanding(db, &task.id)? {
                task.blocker = Some("coding_in_progress".into());
            } else if status == "completed" {
                task.blocker = None;
                if task.status == "active"
                    && !actions::has_pending(db, &task.id)?
                    && query::deletable(db, &task.id)?
                    && turns::task_by_id(db, &task.last_run_id)?
                        .is_some_and(|parent| parent.status == "completed")
                {
                    task.status = "done".into();
                    task.outcome = Some(format!("coding_completed:{}", child.id));
                }
            }
        }
    }
    let project = child.context.as_ref().and_then(|v| v.get("project_id"));
    journal::write(
        db,
        &mut task,
        &format!("coding.{status}"),
        json!({
            "origin_run_id":link.parent_run_id, "run_id":child.id,
            "session_id":child.session_id, "project_id":project, "run_status":child.status,
            "result_ref":child.completed_at.as_ref().map(|_|coding_thread::summary_id(&child.id))
        }),
        at,
    )
}
