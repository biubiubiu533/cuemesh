//! Scoped materialized state. The same immutable-key and retirement rules
//! govern node writes, hub writes and redelivery from the other side.
use super::*;

pub(super) const COLUMNS: &str =
    "agent_id,source,event_key,content,priority,created_at,digest,local_id,seq";

pub(super) fn read(row: &Row<'_, '_>, space: &Space) -> rusqlite::Result<StoredMemory> {
    Ok(StoredMemory {
        envelope: Envelope {
            record: MemoryState {
                space: space.clone(),
                key: MemoryKey {
                    agent_id: row.get(0)?,
                    source: row.get(1)?,
                    event_key: row.get(2)?,
                },
                content: row.get(3)?,
                priority: row.get(4)?,
                created_at: row.get(5)?,
            },
            digest: row.get(6)?,
        },
        local_id: row.get(7)?,
    })
}

pub(super) fn find(
    db: &Connection,
    space: &Space,
    key: &MemoryKey,
) -> Result<Option<StoredMemory>> {
    Ok(db
        .query_row(
            &format!(
                "SELECT {COLUMNS} FROM sync_memory_records
                  WHERE space=?1 AND agent_id=?2 AND source=?3 AND event_key=?4"
            ),
            params![
                space.storage_key()?,
                key.agent_id,
                key.source,
                key.event_key
            ],
            |row| read(row, space),
        )
        .optional()?)
}

pub(super) fn local_only(db: &Connection, search: &MemorySearch) -> Result<Vec<AgentMemory>> {
    search.validate()?;
    let sql = format!(
        "SELECT {} FROM agent_memories m
         WHERE m.agent_id=?1 AND m.content IS NOT NULL AND LOWER(m.content) LIKE LOWER(?2) ESCAPE '!'
         AND NOT EXISTS (SELECT 1 FROM sync_memory_records r WHERE r.local_id=m.id)
         ORDER BY priority DESC,id DESC LIMIT ?3",
        feed::MEMORY
    );
    Ok(db
        .prepare(&sql)?
        .query_map(
            params![search.agent_id, search.pattern(), search.limit as i64],
            feed::memory_row,
        )?
        .collect::<std::result::Result<_, _>>()?)
}

pub(super) fn search(
    db: &Connection,
    space: &Space,
    search: &MemorySearch,
) -> Result<Vec<StoredMemory>> {
    search.validate()?;
    Ok(db.prepare(&format!(
        "SELECT {COLUMNS} FROM sync_memory_records
         WHERE space=?1 AND agent_id=?2 AND content IS NOT NULL AND LOWER(content) LIKE LOWER(?3) ESCAPE '!'
         ORDER BY priority DESC,seq DESC LIMIT ?4"
    ))?.query_map(
        params![space.storage_key()?, search.agent_id, search.pattern(), search.limit as i64],
        |row| read(row, space),
    )?.collect::<std::result::Result<_, _>>()?)
}

pub(super) fn write(db: &Connection, space: Space, write: MemoryWrite) -> Result<StoredMemory> {
    let node = store::check_space(db, &space)? == SyncRole::Node;
    let (state, promote_id) = match write {
        MemoryWrite::Add { agent_id, memory } => (
            MemoryState::add(space, agent_id, memory, crate::now()),
            None,
        ),
        MemoryWrite::Promote { agent_id, id } => {
            if !node || space.is_team() || id <= 0 {
                return Err(PersistError::InvalidInput(
                    "invalid personal memory promotion",
                ));
            }
            db.execute("DELETE FROM sync_memory_private WHERE local_id=?1", [id])?;
            let note = db.query_row(
                &format!("SELECT {} FROM agent_memories WHERE agent_id=?1 AND id=?2 AND content IS NOT NULL", feed::MEMORY),
                params![agent_id, id],
                feed::memory_row,
            ).optional()?.ok_or_else(|| PersistError::NotFound("memory".into()))?;
            (
                MemoryState::add(space, agent_id, note.memory, note.created_at),
                Some(id),
            )
        }
        MemoryWrite::Retire(key) => (MemoryState::retire(space, key), None),
    };
    let incoming = Envelope::seal(state)?;
    match apply(
        db,
        incoming,
        if node {
            Source::Local(promote_id)
        } else {
            Source::Hub
        },
    )? {
        Outcome::Changed(note) | Outcome::Duplicate(note) => Ok(note),
        Outcome::Retired => Err(PersistError::Conflict("memory key was retired")),
        Outcome::Conflict(_) => Err(PersistError::Conflict(
            "memory key already used with different content",
        )),
    }
}

/// Only an explicit promotion links a pre-existing private row. A remote
/// collision lives independently in the scoped table, including its tombstone.
pub(super) enum Source {
    Hub,
    Pull,
    Local(Option<i64>),
}

pub(super) enum Outcome {
    Changed(StoredMemory),
    Duplicate(StoredMemory),
    Retired,
    Conflict(Envelope),
}

pub(super) fn apply(db: &Connection, incoming: Envelope, source: Source) -> Result<Outcome> {
    let state = &incoming.record;
    let key = &state.key;
    let previous = find(db, &state.space, key)?;
    let mut local_id = previous.as_ref().and_then(|note| note.local_id);
    if let Some(mut existing) = previous {
        let old = &existing.envelope.record;
        if !existing.envelope.verified(&state.space) {
            return Err(PersistError::Conflict("memory_digest_mismatch"));
        }
        if old.content.is_none() {
            return Ok(if state.content.is_some() {
                Outcome::Retired
            } else {
                Outcome::Duplicate(existing)
            });
        }
        if state.content.is_some() {
            if state.content != old.content || state.priority != old.priority {
                return Ok(Outcome::Conflict(existing.envelope));
            }
            // Two devices may have created the same immutable note offline.
            // Only the timestamp differs. Adopt the accepted hub timestamp
            // and digest without echoing the change or allocating a new ID.
            if matches!(source, Source::Pull) && incoming.digest != existing.envelope.digest {
                db.execute(
                    "UPDATE sync_memory_records SET created_at=?1,digest=?2 WHERE space=?3
                     AND agent_id=?4 AND source=?5 AND event_key=?6",
                    params![
                        state.created_at,
                        incoming.digest,
                        state.space.storage_key()?,
                        key.agent_id,
                        key.source,
                        key.event_key
                    ],
                )?;
                if let Some(id) = local_id {
                    db.execute(
                        "UPDATE agent_memories SET created_at=?1 WHERE id=?2 AND agent_id=?3",
                        params![state.created_at, id, key.agent_id],
                    )?;
                    feed::bump_revision(db, &key.agent_id)?;
                }
                return Ok(Outcome::Duplicate(StoredMemory {
                    envelope: incoming,
                    local_id,
                }));
            }
            if let Source::Local(Some(id)) = source {
                if local_id.is_none() {
                    db.execute(
                        "UPDATE sync_memory_records SET local_id=?1 WHERE space=?2
                         AND agent_id=?3 AND source=?4 AND event_key=?5",
                        params![
                            id,
                            state.space.storage_key()?,
                            key.agent_id,
                            key.source,
                            key.event_key
                        ],
                    )?;
                    existing.local_id = Some(id);
                }
            }
            return Ok(Outcome::Duplicate(existing));
        }
    }

    if !matches!(source, Source::Hub) && !state.space.is_team() {
        local_id = project(db, state, local_id, &source)?;
    }
    let space = state.space.storage_key()?;
    let seq: i64 = db.query_row(
        "SELECT COALESCE(MAX(seq),0)+1 FROM sync_memory_records WHERE space=?1",
        [&space],
        |r| r.get(0),
    )?;
    db.execute(
        "INSERT INTO sync_memory_records(space,agent_id,source,event_key,seq,content,priority,created_at,digest,local_id)
         VALUES(?1,?2,?3,?4,?5,?6,?7,?8,?9,?10)
         ON CONFLICT(space,agent_id,source,event_key) DO UPDATE SET
         seq=excluded.seq,content=excluded.content,priority=excluded.priority,
         created_at=excluded.created_at,digest=excluded.digest,local_id=excluded.local_id",
        params![space, key.agent_id, key.source, key.event_key, seq, state.content, state.priority,
                state.created_at, incoming.digest, local_id],
    )?;
    if matches!(source, Source::Local(_)) {
        log(
            db,
            state.kind(),
            &state.entity_key()?,
            &serde_json::to_value(&incoming)?,
            None,
        )?;
    }
    Ok(Outcome::Changed(StoredMemory {
        envelope: incoming,
        local_id,
    }))
}

/// Personal cloud notes participate in existing local recall, FTS, cache
/// invalidation and deletion. Team notes never enter the personal prompt.
fn project(
    db: &Connection,
    state: &MemoryState,
    previous: Option<i64>,
    source: &Source,
) -> Result<Option<i64>> {
    let key = &state.key;
    if let Source::Local(Some(id)) = source {
        return Ok(Some(*id));
    }
    if state.content.is_none() {
        if let Some(id) = previous {
            if db.execute(
                "UPDATE agent_memories SET content=NULL,priority=0
                 WHERE id=?1 AND agent_id=?2 AND content IS NOT NULL",
                params![id, key.agent_id],
            )? > 0
            {
                feed::bump_revision(db, &key.agent_id)?;
            }
        }
        return Ok(previous);
    }
    let id: Option<i64> = db
        .query_row(
            "INSERT INTO agent_memories(agent_id,source,event_key,content,priority,created_at)
         VALUES(?1,?2,?3,?4,?5,?6) ON CONFLICT(agent_id,source,event_key) DO NOTHING RETURNING id",
            params![
                key.agent_id,
                key.source,
                key.event_key,
                state.content,
                state.priority,
                state.created_at
            ],
            |row| row.get(0),
        )
        .optional()?;
    if id.is_some() {
        feed::bump_revision(db, &key.agent_id)?;
    } else if matches!(source, Source::Local(_)) {
        return Err(PersistError::Conflict("explicit_promotion_required"));
    }
    Ok(id)
}

/// Called inside the existing native forget transaction. A local-only row
/// has no link, hence no network-visible record (not even a key).
pub(in crate::sync) fn retire_linked(db: &Connection, agent_id: &str, id: i64) -> Result<()> {
    let linked = db.query_row(
        "SELECT space,source,event_key FROM sync_memory_records WHERE local_id=?1 AND agent_id=?2",
        params![id, agent_id],
        |r| Ok((r.get::<String>(0)?, r.get(1)?, r.get(2)?)),
    ).optional()?;
    if let Some((space, source, event_key)) = linked {
        let key = MemoryKey {
            agent_id: agent_id.to_owned(),
            source,
            event_key,
        };
        write(db, serde_json::from_str(&space)?, MemoryWrite::Retire(key))?;
    }
    Ok(())
}
