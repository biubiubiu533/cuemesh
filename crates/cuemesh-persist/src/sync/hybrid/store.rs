use super::*;

pub enum MemoryWrite {
    Add { agent_id: String, memory: NewMemory },
    Promote { agent_id: String, id: i64 },
    Retire(MemoryKey),
}

#[async_trait]
pub trait HybridStore: Send + Sync {
    async fn bind_memory_node(&self, binding: NodeBinding) -> Result<()>;
    async fn memory_mapping(&self) -> Result<Option<Mapping>>;
    async fn pause_memory_node(&self, paused: bool) -> Result<()>;
    async fn add_private_memory(&self, agent_id: String, memory: NewMemory) -> Result<AgentMemory>;
    async fn write_scoped_memory(&self, space: Space, write: MemoryWrite) -> Result<StoredMemory>;
    async fn local_only_memories(&self, search: MemorySearch) -> Result<Vec<AgentMemory>>;
    async fn scoped_memories(
        &self,
        space: Space,
        search: MemorySearch,
    ) -> Result<Vec<StoredMemory>>;
    async fn known_memories(&self, space: Space, keys: Vec<MemoryKey>) -> Result<Vec<Envelope>>;
    async fn push_memories(
        &self,
        node: String,
        binding: Binding,
        can_share: bool,
        records: Vec<SyncRecord>,
    ) -> Result<SyncPushOutcome>;
    async fn memory_changes(
        &self,
        space: Space,
        after: i64,
        limit: usize,
    ) -> Result<SyncChangePage>;
    async fn apply_memory_changes(&self, space: Space, page: SyncChangePage) -> Result<()>;
}

/// Keep the SQL and transaction boundaries identical for both engines. The
/// PostgreSQL driver always executes on the store's bounded worker pool.
#[async_trait]
trait Backend: Send + Sync {
    async fn transaction<T: Send + 'static>(
        &self,
        write: bool,
        operation: impl for<'db> FnOnce(&'db Connection) -> Result<T> + Send + 'static,
    ) -> Result<T>;
}

fn transact<T>(
    engine: &RelationalStore,
    write: bool,
    operation: impl for<'db> FnOnce(&'db Connection) -> Result<T>,
) -> Result<T> {
    let db = if write {
        engine.connection()?
    } else {
        engine.read_connection()?
    };
    let tx = db.begin(write)?;
    let result = operation(&tx)?;
    tx.commit()?;
    Ok(result)
}

#[async_trait]
impl Backend for RelationalStore {
    async fn transaction<T: Send + 'static>(
        &self,
        write: bool,
        operation: impl for<'db> FnOnce(&'db Connection) -> Result<T> + Send + 'static,
    ) -> Result<T> {
        transact(self, write, operation)
    }
}

#[async_trait]
impl Backend for PostgresStore {
    async fn transaction<T: Send + 'static>(
        &self,
        write: bool,
        operation: impl for<'db> FnOnce(&'db Connection) -> Result<T> + Send + 'static,
    ) -> Result<T> {
        self.execute(move |engine| transact(engine, write, operation))
            .await
    }
}

#[async_trait]
impl<B: Backend> HybridStore for B {
    async fn bind_memory_node(&self, binding: NodeBinding) -> Result<()> {
        self.transaction(true, move |db| bind(db, binding)).await
    }

    async fn memory_mapping(&self) -> Result<Option<Mapping>> {
        self.transaction(false, mapping).await
    }

    async fn pause_memory_node(&self, paused: bool) -> Result<()> {
        self.transaction(true, move |db| {
            if db.execute(
                "UPDATE sync_memory_binding SET paused=?1 WHERE singleton=1",
                [i64::from(paused)],
            )? != 1
            {
                return Err(PersistError::Conflict("memory_sync_not_bound"));
            }
            Ok(())
        })
        .await
    }

    async fn add_private_memory(&self, agent_id: String, memory: NewMemory) -> Result<AgentMemory> {
        self.transaction(true, move |db| {
            if role(db)? != SyncRole::Off && !is_bound(db)? {
                return Err(PersistError::Conflict("legacy_sync_enabled"));
            }
            let note = feed::add_memory_in(db, &agent_id, memory)?;
            let linked: bool = db.query_row(
                "SELECT EXISTS(SELECT 1 FROM sync_memory_records WHERE local_id=?1)",
                [note.id], |row| row.get(0),
            )?;
            if linked {
                return Err(PersistError::Conflict("memory_already_shared"));
            }
            db.execute(
                "INSERT INTO sync_memory_private(local_id) VALUES(?1) ON CONFLICT(local_id) DO NOTHING",
                [note.id],
            )?;
            Ok(note)
        }).await
    }

    async fn write_scoped_memory(&self, space: Space, write: MemoryWrite) -> Result<StoredMemory> {
        self.transaction(true, move |db| records::write(db, space, write))
            .await
    }

    async fn local_only_memories(&self, search: MemorySearch) -> Result<Vec<AgentMemory>> {
        self.transaction(false, move |db| records::local_only(db, &search))
            .await
    }

    async fn scoped_memories(
        &self,
        space: Space,
        search: MemorySearch,
    ) -> Result<Vec<StoredMemory>> {
        self.transaction(false, move |db| {
            check_space(db, &space)?;
            records::search(db, &space, &search)
        })
        .await
    }

    async fn known_memories(&self, space: Space, keys: Vec<MemoryKey>) -> Result<Vec<Envelope>> {
        self.transaction(false, move |db| {
            check_space(db, &space)?;
            if keys.len() > 32 {
                return Err(PersistError::InvalidInput("too many memory keys"));
            }
            let mut found = Vec::new();
            for key in keys {
                key.check(None)?;
                if let Some(stored) = records::find(db, &space, &key)? {
                    found.push(stored.envelope);
                }
            }
            Ok(found)
        })
        .await
    }

    async fn push_memories(
        &self,
        node: String,
        binding: Binding,
        can_share: bool,
        records: Vec<SyncRecord>,
    ) -> Result<SyncPushOutcome> {
        self.transaction(true, move |db| {
            replication::push(db, &node, &binding, can_share, &records)
        })
        .await
    }

    async fn memory_changes(
        &self,
        space: Space,
        after: i64,
        limit: usize,
    ) -> Result<SyncChangePage> {
        self.transaction(false, move |db| {
            replication::changes(db, &space, after, limit)
        })
        .await
    }

    async fn apply_memory_changes(&self, space: Space, page: SyncChangePage) -> Result<()> {
        self.transaction(true, move |db| replication::apply(db, &space, page))
            .await
    }
}

pub(in crate::sync) fn is_bound(db: &Connection) -> Result<bool> {
    Ok(db.query_row(
        "SELECT EXISTS(SELECT 1 FROM sync_memory_binding)",
        params![],
        |row| row.get(0),
    )?)
}

fn mapping(db: &Connection) -> Result<Option<Mapping>> {
    let row = db
        .query_row(
            "SELECT b.local_account,i.hub_origin,b.remote,b.paused,b.team_after
         FROM sync_memory_binding b JOIN sync_identity i ON b.singleton=i.singleton",
            params![],
            |row| {
                Ok((
                    row.get(0)?,
                    row.get(1)?,
                    row.get::<String>(2)?,
                    row.get(3)?,
                    row.get(4)?,
                ))
            },
        )
        .optional()?;
    let Some((local_account, hub_origin, remote, paused, team_after)) = row else {
        return Ok(None);
    };
    Ok(Some(Mapping {
        binding: NodeBinding {
            local_account,
            hub_origin,
            remote: serde_json::from_str(&remote)?,
        },
        paused,
        team_after,
    }))
}

fn bind(db: &Connection, binding: NodeBinding) -> Result<()> {
    if !binding.remote.valid()
        || binding.local_account.trim().is_empty()
        || binding.local_account.len() > 64
        || binding.hub_origin.trim().is_empty()
        || binding.hub_origin.len() > 2048
        || binding.hub_origin.contains('\0')
    {
        return Err(PersistError::InvalidInput("invalid memory binding"));
    }
    if let Some(current) = mapping(db)? {
        if current.binding != binding {
            return Err(PersistError::Conflict("memory_binding_mismatch"));
        }
        return require(db, SyncRole::Node);
    }
    require(db, SyncRole::Off)?;
    db.execute(
        "INSERT INTO sync_memory_binding(singleton,local_account,remote) VALUES(1,?1,?2)",
        params![
            binding.local_account,
            serde_json::to_string(&binding.remote)?
        ],
    )?;
    db.execute(
        "UPDATE sync_identity SET role='node',hub_origin=?1,hub_lineage=NULL WHERE singleton=1",
        [binding.hub_origin],
    )?;
    // No scan of existing data, even on first pairing. It is local-only.
    db.execute(
        "UPDATE sync_state SET backfill_done=1,pull_after=0,last_success_at=NULL,last_error_code=NULL
         WHERE singleton=1", params![],
    )?;
    Ok(())
}

/// The server selects the space from the grant. Independently check the
/// durable identity on every node read and write, including offline writes.
pub(super) fn check_space(db: &Connection, space: &Space) -> Result<SyncRole> {
    match role(db)? {
        SyncRole::Hub => Ok(SyncRole::Hub),
        SyncRole::Node if mapping(db)?.is_some_and(|m| space.belongs_to(&m.binding.remote)) => {
            Ok(SyncRole::Node)
        }
        _ => Err(PersistError::Conflict("memory_scope_mismatch")),
    }
}
