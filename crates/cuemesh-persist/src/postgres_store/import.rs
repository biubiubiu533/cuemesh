//! Offline, one-account SQLite to PostgreSQL import. Upgrade a private online
//! backup, never the original. Stream bounded batches into one transaction.
use super::{
    tenant::{ARTIFACTS, OUTPUTS, TABLES},
    *,
};
use rusqlite::{types::Value as Cell, OpenFlags};
use serde::Serialize;
use std::collections::BTreeSet;

#[derive(Debug, Serialize)]
pub struct ImportReport {
    pub tables: BTreeMap<String, u64>,
    pub rows: u64,
}

impl ImportReport {
    fn new() -> Self {
        Self {
            tables: BTreeMap::new(),
            rows: 0,
        }
    }

    fn record(&mut self, table: &str, rows: u64) {
        self.tables.insert(table.to_owned(), rows);
        self.rows += rows;
    }

    fn artifacts(&mut self, root: &Path, tx: &Connection) -> Result<(), PersistError> {
        for (dir, targets) in [
            (root.to_owned(), ARTIFACTS),
            (root.join("tool-outputs"), OUTPUTS),
        ] {
            let path = dir.join("artifacts.sqlite3");
            if !path.try_exists()? {
                continue;
            }
            let src =
                rusqlite::Connection::open_with_flags(path, OpenFlags::SQLITE_OPEN_READ_ONLY)?;
            src.execute_batch("PRAGMA trusted_schema=OFF; PRAGMA query_only=ON; BEGIN")?;
            for (source, target) in ARTIFACTS.iter().zip(targets) {
                self.record(target, copy_table(&src, tx, source, target)?);
            }
        }
        Ok(())
    }
}

impl PostgresStore {
    /// Import into this already-authorized account. Never merge an existing
    /// account or accept a caller-supplied schema. Stop external writers first.
    pub async fn import_sqlite(&self, source: &Path) -> Result<ImportReport, PersistError> {
        self.import_account(source, None).await
    }

    /// Migrate the two metadata catalogs for an existing PostgreSQL deployment
    /// without replacing its primary records or touching content-addressed files.
    pub async fn import_artifacts(&self, root: &Path) -> Result<ImportReport, PersistError> {
        let root = root.to_owned();
        self.execute(move |engine| {
            let db = engine.connection()?;
            super::migrate(&db)?;
            let tx = db.begin(true)?;
            require_empty_catalogs(&tx)?;
            let mut report = ImportReport::new();
            report.artifacts(&root, &tx)?;
            if report.tables.is_empty() {
                return Err(PersistError::InvalidInput(
                    "no SQLite artifact catalog found",
                ));
            }
            tx.commit()?;
            Ok(report)
        })
        .await
    }

    pub async fn import_account(
        &self,
        source: &Path,
        artifact_root: Option<&Path>,
    ) -> Result<ImportReport, PersistError> {
        let source = source.to_owned();
        let artifact_root = artifact_root.map(Path::to_owned);
        self.execute(move |engine| {
            let scratch = tempfile::tempdir()?;
            let staged = scratch.path().join("snapshot.db");
            stage(&source, &staged)?;
            let snapshot = RelationalStore::open(&staged)?;
            futures_executor::block_on(snapshot.migrate())?;
            let snapshot_db = snapshot.connection()?;
            let src = snapshot_db.sqlite().ok_or(PersistError::BackupBackend)?;
            let check: String = src.query_row("PRAGMA quick_check(1)", [], |row| row.get(0))?;
            let valid: bool = src.query_row(
                "SELECT NOT EXISTS (SELECT 1 FROM pragma_foreign_key_check)",
                [], |r| r.get(0),
            )?;
            if check != "ok" || !valid {
                return Err(PersistError::Conflict("SQLite source integrity check failed"));
            }
            let db = engine.connection()?;
            super::migrate(&db)?;
            let tx = db.begin(true)?;
            require_empty(&tx)?;
            require_empty_catalogs(&tx)?;
            // Inbox history and materialized counters are copied verbatim.
            // Re-firing the application triggers would duplicate those receipts.
            // FK constraints remain active. Transaction rollback restores all DDL.
            for table in ["events", "tasks", "approvals", "inbox_items"] {
                tx.execute_batch(&format!("ALTER TABLE {table} DISABLE TRIGGER USER"))?;
            }
            tx.execute_batch(
                "DELETE FROM sync_identity; DELETE FROM sync_state;
                 DELETE FROM issue_state; DELETE FROM feed_subscription_clock;
                 DELETE FROM inbox_counters;",
            )?;
            let mut report = ImportReport::new();
            for &table in TABLES {
                report.record(table, copy_table(src, &tx, table, table)?);
            }
            if let Some(dir) = artifact_root {
                report.artifacts(&dir, &tx)?;
            }
            for (table, field) in [
                ("work_runs", "rowid"), ("work_timeline", "seq"), ("feed_entries", "seq"),
                ("agent_memories", "id"), ("sync_log", "seq"), ("sync_conflicts", "id"),
            ] {
                restart_identity(src, &tx, table, field)?;
            }
            for table in ["events", "tasks", "approvals", "inbox_items"] {
                tx.execute_batch(&format!("ALTER TABLE {table} ENABLE TRIGGER USER"))?;
            }
            tx.execute(
                "INSERT INTO cuemesh_sqlite_import(singleton,imported_at,row_count) VALUES(1,?1,?2)",
                params![now(), i64::try_from(report.rows).map_err(|_| PersistError::Conflict("import too large"))?],
            )?;
            tx.commit()?;
            Ok(report)
        }).await
    }
}

fn stage(source: &Path, staged: &Path) -> Result<(), PersistError> {
    let src = rusqlite::Connection::open_with_flags(source, OpenFlags::SQLITE_OPEN_READ_ONLY)?;
    src.execute_batch("PRAGMA trusted_schema=OFF; PRAGMA query_only=ON;")?;
    let recognizable: i64 = src.query_row(
        "SELECT COUNT(*) FROM sqlite_schema WHERE type='table' AND name IN ('sessions','messages','tasks')",
        [], |r| r.get(0),
    )?;
    if recognizable != 3 {
        return Err(PersistError::InvalidInput(
            "expected a CueMesh SQLite database",
        ));
    }
    let mut destination = rusqlite::Connection::open(staged)?;
    let copy = rusqlite::backup::Backup::new(&src, &mut destination)?;
    copy.run_to_completion(256, Duration::from_millis(10), None)?;
    Ok(())
}

fn require_empty(tx: &Connection) -> Result<(), PersistError> {
    const NONEMPTY: PersistError =
        PersistError::Conflict("destination tenant is not empty; refusing to overwrite or merge");
    let mut tests = vec!["EXISTS (SELECT FROM cuemesh_sqlite_import)".to_owned()];
    for table in TABLES {
        let filter = match *table {
            "sync_identity" => " WHERE role <> 'off' OR hub_lineage IS NOT NULL OR hub_origin IS NOT NULL",
            "sync_state" => " WHERE pushed_through<>0 OR pull_after<>0 OR backfill_stage<>'' OR backfill_cursor<>'' OR backfill_done<>0 OR last_success_at IS NOT NULL OR last_error_code IS NOT NULL",
            "feed_subscription_clock" => " WHERE revision <> 0",
            "inbox_counters" => " WHERE active_unread<>0 OR pending_approvals<>0",
            "issue_state" => " WHERE revision<>0 OR next_seq<>100",
            _ => "",
        };
        tests.push(format!("EXISTS (SELECT FROM {table}{filter})"));
    }
    let occupied: bool =
        tx.query_row(&format!("SELECT {}", tests.join(" OR ")), params![], |r| {
            r.get(0)
        })?;
    if occupied {
        return Err(NONEMPTY);
    }
    Ok(())
}

fn require_empty_catalogs(tx: &Connection) -> Result<(), PersistError> {
    let tests = ARTIFACTS
        .iter()
        .chain(OUTPUTS)
        .map(|table| format!("EXISTS (SELECT FROM {table})"))
        .collect::<Vec<_>>();
    if tx.query_row(&format!("SELECT {}", tests.join(" OR ")), params![], |r| {
        r.get::<bool>(0)
    })? {
        return Err(PersistError::Conflict(
            "destination artifact catalog is not empty",
        ));
    }
    Ok(())
}

fn copy_table(
    src: &rusqlite::Connection,
    tx: &Connection,
    source: &str,
    table: &str,
) -> Result<u64, PersistError> {
    // Neither column order nor integer storage width is part of the contract.
    // Use only validated destination identifiers in SQL and bind all values.
    let columns = tx
        .prepare(
            "SELECT column_name::text FROM information_schema.columns
         WHERE table_schema=current_schema() AND table_name=?1::text ORDER BY ordinal_position",
        )?
        .query_map([table], |r| r.get::<String>(0))?
        .collect::<Result<Vec<_>, _>>()?;
    let mut local = src
        .prepare(&format!("SELECT * FROM {source} LIMIT 0"))?
        .column_names()
        .into_iter()
        .map(str::to_owned)
        .collect::<BTreeSet<_>>();
    if table == "work_runs" {
        local.insert("rowid".into());
    }
    if columns.is_empty()
        || columns.iter().cloned().collect::<BTreeSet<_>>() != local
        || columns.iter().any(|s| {
            !s.bytes()
                .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_')
        })
    {
        return Err(PersistError::Conflict(
            "incompatible SQLite and PostgreSQL table columns",
        ));
    }
    let fields = columns.join(",");
    let prefix = format!("INSERT INTO {table} ({fields}) OVERRIDING SYSTEM VALUE VALUES ");
    let mut select = src.prepare(&format!("SELECT {fields} FROM {source}"))?;
    let mut rows = select.query([])?;
    let mut count = 0_u64;
    let mut batch = Vec::new();
    let mut bytes = 0;
    while let Some(row) = rows.next()? {
        for index in 0..columns.len() {
            let cell: Cell = row.get(index)?;
            bytes += match &cell {
                Cell::Text(s) => s.len(),
                Cell::Blob(b) => b.len(),
                _ => 8,
            };
            batch.push(cell);
        }
        count += 1;
        if batch.len() >= 128 * columns.len() || bytes >= 1024 * 1024 {
            flush(tx, &prefix, &batch, columns.len())?;
            batch.clear();
            bytes = 0;
        }
    }
    if !batch.is_empty() {
        flush(tx, &prefix, &batch, columns.len())?;
    }
    let persisted: i64 =
        tx.query_row(&format!("SELECT COUNT(*) FROM {table}"), params![], |r| {
            r.get(0)
        })?;
    if persisted as u64 != count {
        return Err(PersistError::Conflict("PostgreSQL import count mismatch"));
    }
    Ok(count)
}

fn flush(tx: &Connection, prefix: &str, batch: &[Cell], width: usize) -> Result<(), PersistError> {
    let values = (0..batch.len())
        .step_by(width)
        .map(|i| format!("({})", crate::numbered_placeholders(i + 1, width)))
        .collect::<Vec<_>>()
        .join(",");
    let params: Vec<&dyn rusqlite::ToSql> = batch.iter().map(|v| v as _).collect();
    tx.execute(&format!("{prefix}{values}"), params.as_slice())?;
    Ok(())
}

fn restart_identity(
    src: &rusqlite::Connection,
    tx: &Connection,
    table: &str,
    column: &str,
) -> Result<(), PersistError> {
    // Acknowledged sync_log rows may already be gone. Reusing their sequence
    // would cause a hub to discard new changes as old receipts.
    let clock: i64 = src.query_row(
        "SELECT COALESCE(MAX(seq),0) FROM sqlite_sequence WHERE name=?1",
        [table],
        |r| r.get(0),
    )?;
    let (sequence, high): (String, i64) = tx.query_row(
        &format!("SELECT pg_get_serial_sequence(?1,?2),COALESCE(MAX({column}),0) FROM {table}"),
        params![table, column],
        |r| Ok((r.get(0)?, r.get(1)?)),
    )?;
    let next = high
        .max(clock)
        .checked_add(1)
        .ok_or(PersistError::Conflict("imported sequence exhausted"))?;
    // Unlike setval, ALTER SEQUENCE RESTART participates in the transaction.
    tx.execute_batch(&format!("ALTER SEQUENCE {sequence} RESTART WITH {next}"))?;
    Ok(())
}
