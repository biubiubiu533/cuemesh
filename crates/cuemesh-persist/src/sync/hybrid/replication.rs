use super::*;
use records::{Outcome, Source};

pub(super) fn push(
    db: &Connection,
    node: &str,
    binding: &Binding,
    can_share: bool,
    records: &[SyncRecord],
) -> Result<SyncPushOutcome> {
    require(db, SyncRole::Hub)?;
    if node.is_empty() || node.len() > 128 || !binding.valid() || records.len() > 100 {
        return Err(PersistError::InvalidInput("invalid memory push"));
    }
    let principal = binding.personal().storage_key()?;
    let mut results = Vec::with_capacity(records.len());
    let mut last = 0;
    for record in records {
        if record.origin_seq <= last {
            return Err(PersistError::InvalidInput("invalid memory sequence"));
        }
        last = record.origin_seq;
        let envelope = Envelope::decode(&record.kind, &record.key, &record.payload)?;
        let space = &envelope.record.space;
        // Check even on redelivery, before looking up an old receipt.
        if !space.belongs_to(binding) || (space.is_team() && !can_share) {
            return Err(PersistError::InvalidInput("memory_scope_mismatch"));
        }
        let stored: Option<(String, String)> = db
            .query_row(
                "SELECT digest,result FROM sync_memory_inbox
             WHERE principal=?1 AND node_id=?2 AND origin_seq=?3",
                params![principal, node, last],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .optional()?;
        let outcome = if let Some((digest, receipt)) = stored {
            if digest != envelope.digest {
                return Err(PersistError::Conflict("node_lineage_mismatch"));
            }
            serde_json::from_str(&receipt)?
        } else {
            let digest = envelope.digest.clone();
            let outcome = match records::apply(db, envelope, Source::Hub)? {
                Outcome::Changed(_) => result(last, APPLIED, None),
                Outcome::Duplicate(_) => result(last, DUPLICATE, None),
                Outcome::Retired => result(last, DUPLICATE, Some("retired")),
                // Do not copy cleartext into a permanent receipt. The authoritative
                // value is independently delivered by the scoped change feed.
                Outcome::Conflict(_) => result(last, CONFLICT, Some("content_mismatch")),
            };
            db.execute(
                "INSERT INTO sync_memory_inbox(principal,node_id,origin_seq,digest,result)
                 VALUES(?1,?2,?3,?4,?5)",
                params![
                    principal,
                    node,
                    last,
                    digest,
                    serde_json::to_string(&outcome)?
                ],
            )?;
            outcome
        };
        results.push(outcome);
    }
    Ok(SyncPushOutcome {
        results,
        acked_through: last,
    })
}

/// Reads only this space's index. The sequence can have gaps when a note was
/// retired before a poll. Only the tombstone needs to cross the wire then.
pub(super) fn changes(
    db: &Connection,
    space: &Space,
    after: i64,
    limit: usize,
) -> Result<SyncChangePage> {
    require(db, SyncRole::Hub)?;
    if after < 0 || !(1..=100).contains(&limit) {
        return Err(PersistError::InvalidInput("invalid memory change range"));
    }
    let sql = format!(
        "SELECT {} FROM sync_memory_records WHERE space=?1 AND seq>?2 ORDER BY seq LIMIT ?3",
        records::COLUMNS
    );
    let rows = db
        .prepare(&sql)?
        .query_map(
            params![space.storage_key()?, after, limit as i64 + 1],
            |r| Ok((r.get::<i64>(8)?, records::read(r, space)?.envelope)),
        )?
        .collect::<std::result::Result<Vec<_>, _>>()?;
    let has_more = rows.len() > limit;
    let mut next_after = after;
    let mut changes = Vec::with_capacity(rows.len().min(limit));
    for (seq, envelope) in rows.into_iter().take(limit) {
        if !envelope.verified(space) {
            return Err(PersistError::Conflict("memory_digest_mismatch"));
        }
        changes.push(SyncChange {
            seq,
            kind: envelope.record.kind().into(),
            key: envelope.record.entity_key()?,
            payload: serde_json::to_value(envelope)?,
        });
        next_after = seq;
    }
    Ok(SyncChangePage {
        changes,
        next_after,
        has_more,
    })
}

pub(super) fn apply(db: &Connection, space: &Space, page: SyncChangePage) -> Result<()> {
    require(db, SyncRole::Node)?;
    store::check_space(db, space)?;
    let (read_cursor, advance) = if space.is_team() {
        (
            "SELECT team_after FROM sync_memory_binding WHERE singleton=1",
            "UPDATE sync_memory_binding SET team_after=?1 WHERE singleton=1",
        )
    } else {
        (
            "SELECT pull_after FROM sync_state WHERE singleton=1",
            "UPDATE sync_state SET pull_after=?1 WHERE singleton=1",
        )
    };
    let mut cursor: i64 = db.query_row(read_cursor, params![], |r| r.get(0))?;
    if page.changes.len() > 100 || (page.changes.is_empty() && page.has_more) {
        return Err(PersistError::InvalidInput("invalid memory page"));
    }
    for change in page.changes {
        let envelope = Envelope::decode(&change.kind, &change.key, &change.payload)?;
        if change.seq <= cursor || envelope.record.space != *space {
            return Err(PersistError::InvalidInput("invalid memory change"));
        }
        cursor = change.seq;
        if let Outcome::Conflict(local) = records::apply(db, envelope, Source::Pull)? {
            record_conflict(
                db,
                &change.kind,
                &change.key,
                Some(&serde_json::to_value(local)?),
                Some(&change.payload),
                "content_mismatch",
            )?;
        }
    }
    if cursor != page.next_after {
        return Err(PersistError::InvalidInput("invalid memory cursor"));
    }
    db.execute(advance, [cursor])?;
    Ok(())
}
