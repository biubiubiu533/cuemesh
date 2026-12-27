//! Storage contracts for account-bound sync. The PostgreSQL test uses the
//! same disposable loopback cluster as the ADR 0005 storage contract.
use cuemesh_persist::hybrid::{
    Binding, HybridStore, MemoryKey, MemorySearch, MemoryWrite, NodeBinding, Space,
};
use cuemesh_persist::{NewMemory, PersistError, PostgresStore, SqliteStore, Store, SyncRole};

fn binding(tenant: &str, user: &str) -> Binding {
    Binding {
        account_id: format!("hub-{user}"),
        tenant_id: tenant.into(),
        user_id: user.into(),
    }
}

fn mapping(remote: &Binding) -> NodeBinding {
    NodeBinding {
        local_account: "work".into(),
        hub_origin: "https://hub.example".into(),
        remote: remote.clone(),
    }
}

fn note(key: &str, text: &str) -> NewMemory {
    NewMemory {
        source: "diary".into(),
        event_key: key.into(),
        content: text.into(),
        priority: 2,
    }
}

fn add(key: &str, text: &str) -> MemoryWrite {
    MemoryWrite::Add {
        agent_id: "maya".into(),
        memory: note(key, text),
    }
}

fn promote(id: i64) -> MemoryWrite {
    MemoryWrite::Promote {
        agent_id: "maya".into(),
        id,
    }
}

fn retire(key: &str) -> MemoryWrite {
    MemoryWrite::Retire(MemoryKey {
        agent_id: "maya".into(),
        source: "diary".into(),
        event_key: key.into(),
    })
}

fn search(query: &str) -> MemorySearch {
    MemorySearch {
        agent_id: "maya".into(),
        query: query.into(),
        limit: 32,
    }
}

async fn node(remote: &Binding) -> SqliteStore {
    let node = SqliteStore::open_memory().unwrap();
    node.migrate().await.unwrap();
    node.bind_memory_node(mapping(remote)).await.unwrap();
    node
}

async fn texts(db: &dyn Store, space: &Space) -> Vec<String> {
    let mut values: Vec<_> = db
        .scoped_memories(space.clone(), search(""))
        .await
        .unwrap()
        .into_iter()
        .map(|m| m.envelope.record.content.unwrap())
        .collect();
    values.sort();
    values
}

#[tokio::test]
async fn an_explicit_private_choice_survives_later_legacy_backfill() {
    let db = SqliteStore::open_memory().unwrap();
    db.migrate().await.unwrap();
    let private = db
        .add_private_memory("maya".into(), note("private", "keep offline"))
        .await
        .unwrap();
    db.add_memory("maya", note("regular", "legacy value"))
        .await
        .unwrap();
    db.set_sync_role(SyncRole::Node, Some("https://hub.example"))
        .await
        .unwrap();
    while !db.backfill_step(1).await.unwrap() {}
    let rows = db.outbox_batch(0, 10).await.unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].payload["content"], "legacy value");
    let change = cuemesh_persist::SyncChange {
        seq: 1,
        kind: "memory.retire".into(),
        key: "private".into(),
        payload: serde_json::json!({"agent_id":"maya", "source":"diary", "event_key":"private"}),
    };
    db.node_apply_changes(&[change], 1).await.unwrap();
    assert!(db.remove_memory("maya", private.id).await.unwrap());
    assert_eq!(db.outbox_batch(0, 10).await.unwrap(), rows);
}

#[tokio::test]
async fn private_data_never_backfills_and_the_outbox_is_atomic_across_restarts() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("account.db");
    let db = SqliteStore::open(&path).unwrap();
    db.migrate().await.unwrap();
    let alice = binding("studio", "alice");
    let space = alice.personal();
    let prior = db
        .add_memory("maya", note("prior", "private"))
        .await
        .unwrap();
    db.bind_memory_node(mapping(&alice)).await.unwrap();
    let local = db
        .add_memory("maya", note("local", "offline"))
        .await
        .unwrap();
    db.remove_memory("maya", local.id).await.unwrap();
    assert!(db.backfill_step(1).await.unwrap());
    assert!(db.outbox_batch(0, 100).await.unwrap().is_empty());
    assert_eq!(
        db.local_only_memories(search("private")).await.unwrap(),
        std::slice::from_ref(&prior)
    );
    assert!(db
        .write_scoped_memory(space.clone(), add("prior", "private"))
        .await
        .is_err());

    let raw = rusqlite::Connection::open(&path).unwrap();
    raw.execute_batch(
        "CREATE TRIGGER reject_queue BEFORE INSERT ON sync_log
                       BEGIN SELECT RAISE(ABORT, 'injected outbox failure'); END;",
    )
    .unwrap();
    assert!(db
        .write_scoped_memory(space.clone(), add("new", "never committed"))
        .await
        .is_err());
    assert!(db
        .write_scoped_memory(space.clone(), promote(prior.id))
        .await
        .is_err());
    assert_eq!(
        db.hot_memories("maya", 10).await.unwrap().items,
        std::slice::from_ref(&prior)
    );
    assert!(texts(&db, &space).await.is_empty());
    raw.execute_batch("DROP TRIGGER reject_queue").unwrap();
    for _ in 0..2 {
        let record = db
            .write_scoped_memory(space.clone(), promote(prior.id))
            .await
            .unwrap();
        assert_eq!(record.local_id, Some(prior.id));
        assert!(record.envelope.verified(&space));
    }
    assert_eq!(db.sync_status().await.unwrap().pending, 1);
    assert!(matches!(
        db.add_private_memory("maya".into(), note("prior", "private"))
            .await,
        Err(PersistError::Conflict("memory_already_shared"))
    ));
    assert!(db.local_only_memories(search("")).await.unwrap().is_empty());

    raw.execute_batch(
        "CREATE TRIGGER reject_retire BEFORE INSERT ON sync_log
                       BEGIN SELECT RAISE(ABORT, 'injected retire failure'); END;",
    )
    .unwrap();
    assert!(db.remove_memory("maya", prior.id).await.is_err());
    assert_eq!(texts(&db, &space).await, ["private"]);
    assert_eq!(
        db.hot_memories("maya", 10).await.unwrap().items,
        std::slice::from_ref(&prior)
    );
    raw.execute_batch("DROP TRIGGER reject_retire").unwrap();
    assert!(db.remove_memory("maya", prior.id).await.unwrap());
    assert!(!db.remove_memory("maya", prior.id).await.unwrap());
    db.pause_memory_node(true).await.unwrap();
    let id = db.sync_identity().await.unwrap().node_id;
    drop(db);
    let reopened = SqliteStore::open(&path).unwrap();
    reopened.migrate().await.unwrap();
    reopened.bind_memory_node(mapping(&alice)).await.unwrap();
    let persisted = reopened.memory_mapping().await.unwrap().unwrap();
    assert!(persisted.paused);
    assert_eq!(persisted.binding, mapping(&alice));
    assert_eq!(reopened.sync_identity().await.unwrap().node_id, id);
    assert!(reopened
        .bind_memory_node(mapping(&binding("studio", "bob")))
        .await
        .is_err());
    let mut wrong_hub = mapping(&alice);
    wrong_hub.hub_origin = "https://other.example".into();
    assert!(reopened.bind_memory_node(wrong_hub).await.is_err());
    assert!(reopened
        .set_sync_role(SyncRole::Node, Some("https://other.example"))
        .await
        .is_err());
    reopened.set_sync_role(SyncRole::Off, None).await.unwrap();
    let rows = reopened.outbox_batch(0, 100).await.unwrap();
    assert_eq!(rows.len(), 2);
    assert_eq!(rows[0].kind, "memory.add");
    assert_eq!(rows[1].kind, "memory.retire");
    assert!(!rows[1].payload.to_string().contains("private"));
    assert!(reopened
        .write_scoped_memory(space, add("prior", "private"))
        .await
        .is_err());
    assert!(reopened
        .hot_memories("maya", 10)
        .await
        .unwrap()
        .items
        .is_empty());
}

async fn pull(db: &dyn Store, hub: &dyn Store, space: &Space) {
    loop {
        let after = if space.is_team() {
            db.memory_mapping().await.unwrap().unwrap().team_after
        } else {
            db.sync_status().await.unwrap().pull_after
        };
        let page = hub.memory_changes(space.clone(), after, 1).await.unwrap();
        let more = page.has_more;
        db.apply_memory_changes(space.clone(), page).await.unwrap();
        if !more {
            return;
        }
    }
}

async fn transfer(db: &dyn Store, hub: &dyn Store, user: &Binding) {
    let batch = db.outbox_batch(0, 100).await.unwrap();
    if !batch.is_empty() {
        let id = db.sync_identity().await.unwrap().node_id;
        let receipt = hub
            .push_memories(id.clone(), user.clone(), true, batch.clone())
            .await
            .unwrap();
        // Simulate loss of the first HTTP response.
        assert_eq!(
            hub.push_memories(id, user.clone(), true, batch)
                .await
                .unwrap(),
            receipt
        );
        db.ack_outbox(receipt.acked_through, &receipt.results)
            .await
            .unwrap();
    }
    pull(db, hub, &user.personal()).await;
    pull(db, hub, &user.team()).await;
}

async fn contract(hub: &dyn Store) {
    hub.migrate().await.unwrap();
    hub.set_sync_role(SyncRole::Hub, None).await.unwrap();
    let tenant = format!(
        "studio-{}",
        chrono::Utc::now().timestamp_nanos_opt().unwrap()
    );
    let alice = binding(&tenant, "alice");
    let bob = binding(&tenant, "bob");
    let foreign = binding("other", "alice");
    let personal = alice.personal();
    let team = alice.team();
    let first = node(&alice).await;
    let second = node(&alice).await;
    let before_hot = hub.hot_memories("maya", 32).await.unwrap();
    let before_feed = hub.hub_changes(0, 100, "other").await.unwrap();
    let id = first.sync_identity().await.unwrap().node_id;
    first
        .write_scoped_memory(personal.clone(), add("shared-key", "cloud"))
        .await
        .unwrap();
    first
        .write_scoped_memory(team.clone(), add("shared-key", "team"))
        .await
        .unwrap();
    let batch = first.outbox_batch(0, 100).await.unwrap();
    assert_eq!(batch.len(), 2);
    // A denied second row must roll back the first one and its receipt.
    for (principal, can_share) in [(&alice, false), (&bob, true), (&foreign, true)] {
        assert!(matches!(
            hub.push_memories(id.clone(), principal.clone(), can_share, batch.clone())
                .await,
            Err(PersistError::InvalidInput("memory_scope_mismatch"))
        ));
    }
    assert!(texts(hub, &personal).await.is_empty());
    assert!(texts(hub, &team).await.is_empty());
    let mut tampered = batch.clone();
    tampered[0].payload["record"]["content"] = "changed".into();
    assert!(hub
        .push_memories(id.clone(), alice.clone(), true, tampered)
        .await
        .is_err());
    hub.write_scoped_memory(personal.clone(), add("hub", "literal_100%"))
        .await
        .unwrap();
    hub.write_scoped_memory(bob.personal(), add("shared-key", "bob"))
        .await
        .unwrap();
    transfer(&first, hub, &alice).await;
    assert_eq!(texts(hub, &personal).await, ["cloud", "literal_100%"]);
    assert_eq!(texts(hub, &bob.personal()).await, ["bob"]);
    assert_eq!(texts(hub, &bob.team()).await, ["team"]);
    assert!(texts(hub, &foreign.team()).await.is_empty());
    assert!(texts(hub, &foreign.personal()).await.is_empty());
    assert_eq!(hub.hot_memories("maya", 32).await.unwrap(), before_hot);
    assert_eq!(hub.hub_changes(0, 100, "other").await.unwrap(), before_feed);
    assert!(hub
        .scoped_memories(personal.clone(), search("_1%"))
        .await
        .unwrap()
        .is_empty());
    assert_eq!(
        hub.scoped_memories(personal.clone(), search("_100%"))
            .await
            .unwrap()
            .len(),
        1
    );
    let mut replay = batch[1].clone();
    replay.origin_seq = batch[0].origin_seq;
    assert!(matches!(
        hub.push_memories(id.clone(), alice.clone(), true, vec![replay])
            .await,
        Err(PersistError::Conflict("node_lineage_mismatch"))
    ));
    assert!(hub
        .push_memories(id, alice.clone(), false, batch)
        .await
        .is_err());

    let page = hub.memory_changes(personal.clone(), 0, 10).await.unwrap();
    let mut tampered = page.clone();
    tampered.changes[1].payload["record"]["content"] = "injected".into();
    assert!(second
        .apply_memory_changes(personal.clone(), tampered)
        .await
        .is_err());
    assert!(second
        .apply_memory_changes(team.clone(), page)
        .await
        .is_err());
    assert!(second
        .scoped_memories(bob.personal(), search(""))
        .await
        .is_err());
    assert_eq!(second.sync_status().await.unwrap().pull_after, 0);
    assert!(second
        .hot_memories("maya", 10)
        .await
        .unwrap()
        .items
        .is_empty());
    transfer(&second, hub, &alice).await;
    assert_eq!(
        second.hot_memories("maya", 10).await.unwrap().items.len(),
        2
    );
    assert_eq!(texts(&second, &team).await, ["team"]);
    assert_eq!(
        second.memory_mapping().await.unwrap().unwrap().team_after,
        1
    );
    assert_eq!(second.sync_status().await.unwrap().pending, 0);
    // Concurrent offline changes, including stale adds from a third device.
    let late = node(&alice).await;
    late.write_scoped_memory(personal.clone(), add("hub", "literal_100%"))
        .await
        .unwrap();
    late.write_scoped_memory(personal.clone(), add("shared-key", "cloud"))
        .await
        .unwrap();
    first
        .write_scoped_memory(personal.clone(), retire("shared-key"))
        .await
        .unwrap();
    hub.write_scoped_memory(personal.clone(), retire("hub"))
        .await
        .unwrap();
    second
        .write_scoped_memory(personal.clone(), add("offline", "new note"))
        .await
        .unwrap();
    for db in [&first, &late, &second, &first, &late] {
        transfer(db, hub, &alice).await;
    }
    for db in [&first, &second, &late] {
        assert_eq!(texts(db, &personal).await, ["new note"]);
        assert_eq!(db.hot_memories("maya", 10).await.unwrap().items.len(), 1);
        assert_eq!(texts(db, &team).await, ["team"]);
        assert_eq!(db.sync_status().await.unwrap().pending, 0);
    }
    assert_eq!(texts(hub, &personal).await, ["new note"]);
    assert_eq!(texts(hub, &bob.personal()).await, ["bob"]);
    assert!(hub
        .write_scoped_memory(personal, add("hub", "resurrect"))
        .await
        .is_err());
}

#[tokio::test]
async fn sqlite_hybrid_memory_contract() {
    contract(&SqliteStore::open_memory().unwrap()).await;
}

#[tokio::test]
#[ignore = "requires a disposable PostgreSQL database"]
async fn postgres_hybrid_memory_contract() {
    let dsn = std::env::var("CUEMESH_TEST_POSTGRES_DSN").expect("set a disposable test database");
    let hub = PostgresStore::open_with_pool_size(&dsn, 2).await.unwrap();
    contract(&hub).await;
}

#[tokio::test]
#[ignore = "requires a fresh disposable non-bypass PostgreSQL database"]
async fn postgres_import_keeps_scoped_outbox_and_hub_rls() {
    use cuemesh_core::platform::Principal;
    use cuemesh_persist::hybrid::TeamAccess;
    use cuemesh_persist::TenantStorage;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("account.db");
    let alice = binding("studio", "alice");
    let bob = binding("studio", "bob");
    let eve = binding("other", "alice");
    let local = SqliteStore::open(&path).unwrap();
    local.migrate().await.unwrap();
    local.bind_memory_node(mapping(&alice)).await.unwrap();
    local
        .add_private_memory("maya".into(), note("private", "not shared"))
        .await
        .unwrap();
    local
        .write_scoped_memory(alice.personal(), add("personal", "alice only"))
        .await
        .unwrap();
    local
        .write_scoped_memory(alice.team(), add("team", "team note"))
        .await
        .unwrap();
    local.pause_memory_node(true).await.unwrap();
    let native_id = local.sync_identity().await.unwrap().node_id;
    let batch = local.outbox_batch(0, 100).await.unwrap();
    assert_eq!(batch.len(), 2);
    drop(local);

    let dsn = std::env::var("CUEMESH_TEST_POSTGRES_DSN").unwrap();
    let root = PostgresStore::open_with_pool_size(&dsn, 1).await.unwrap();
    root.migrate().await.unwrap();
    root.set_sync_role(SyncRole::Hub, None).await.unwrap();
    let account = root
        .for_principal(&Principal {
            tenant_id: "work".into(),
            subject_id: "account:work".into(),
            ..Principal::local_owner()
        })
        .await
        .unwrap();
    let report = account.import_sqlite(&path).await.unwrap();
    assert_eq!(report.tables["sync_memory_binding"], 1);
    assert_eq!(report.tables["sync_memory_records"], 2);
    assert_eq!(report.tables["sync_memory_private"], 1);
    assert_eq!(account.sync_identity().await.unwrap().node_id, native_id);
    let restored = account.memory_mapping().await.unwrap().unwrap();
    assert_eq!(restored.binding, mapping(&alice));
    assert!(restored.paused);
    assert_eq!(account.outbox_batch(0, 100).await.unwrap(), batch);
    assert!(account.bind_memory_node(mapping(&bob)).await.is_err());
    assert_eq!(texts(&account, &alice.personal()).await, ["alice only"]);

    // Deliberately request a space outside each grant directly at the
    // persistence seam. The row policies must hold even without HTTP checks.
    let writer = root.hub_memories(&alice, TeamAccess::Write).unwrap();
    let reader = root.hub_memories(&bob, TeamAccess::Read).unwrap();
    let foreign = root.hub_memories(&eve, TeamAccess::Write).unwrap();
    let receipt = writer
        .push_memories(native_id.clone(), alice.clone(), true, batch.clone())
        .await
        .unwrap();
    assert_eq!(receipt.acked_through, batch.last().unwrap().origin_seq);
    assert!(reader
        .scoped_memories(alice.personal(), search(""))
        .await
        .unwrap()
        .is_empty());
    assert!(foreign
        .scoped_memories(alice.team(), search(""))
        .await
        .unwrap()
        .is_empty());
    assert_eq!(
        reader
            .scoped_memories(alice.team(), search(""))
            .await
            .unwrap()
            .len(),
        1
    );
    assert!(reader
        .write_scoped_memory(alice.team(), retire("team"))
        .await
        .is_err());
    assert!(reader
        .write_scoped_memory(alice.personal(), add("new", "forged"))
        .await
        .is_err());
    assert!(foreign
        .write_scoped_memory(alice.team(), add("forged", "foreign"))
        .await
        .is_err());
    assert!(reader
        .push_memories(native_id, alice.clone(), true, batch)
        .await
        .is_err());
    assert_eq!(texts(&root, &alice.personal()).await, ["alice only"]);
    assert_eq!(texts(&root, &alice.team()).await, ["team note"]);
    assert!(texts(&root, &bob.personal()).await.is_empty());
}

#[tokio::test]
async fn a_hub_read_never_reissues_the_digest_for_corrupted_storage() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("hub.db");
    let hub = SqliteStore::open(&path).unwrap();
    hub.migrate().await.unwrap();
    hub.set_sync_role(SyncRole::Hub, None).await.unwrap();
    let space = binding("studio", "alice").personal();
    let original = hub
        .write_scoped_memory(space.clone(), add("note", "original"))
        .await
        .unwrap();
    rusqlite::Connection::open(&path)
        .unwrap()
        .execute(
            "UPDATE sync_memory_records SET content='tampered' WHERE event_key='note'",
            [],
        )
        .unwrap();
    let read = hub
        .scoped_memories(space.clone(), search(""))
        .await
        .unwrap();
    assert_eq!(read[0].envelope.digest, original.envelope.digest);
    assert!(!read[0].envelope.verified(&space));
    assert!(matches!(
        hub.memory_changes(space, 0, 10).await,
        Err(PersistError::Conflict("memory_digest_mismatch"))
    ));
}

#[tokio::test]
async fn independently_created_identical_notes_adopt_the_hub_digest() {
    let alice = binding("studio", "alice");
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("local.db");
    let local = SqliteStore::open(&path).unwrap();
    local.migrate().await.unwrap();
    local.bind_memory_node(mapping(&alice)).await.unwrap();
    let draft = local
        .add_private_memory("maya".into(), note("same", "identical"))
        .await
        .unwrap();
    // Fixture clock skew is intentional. Both devices independently wrote
    // this same immutable natural key and value.
    rusqlite::Connection::open(&path)
        .unwrap()
        .execute(
            "UPDATE agent_memories SET created_at='2020-01-01T00:00:00Z' WHERE id=?1",
            [draft.id],
        )
        .unwrap();
    let old = local
        .write_scoped_memory(alice.personal(), promote(draft.id))
        .await
        .unwrap();
    let hub = SqliteStore::open_memory().unwrap();
    hub.migrate().await.unwrap();
    hub.set_sync_role(SyncRole::Hub, None).await.unwrap();
    let accepted = hub
        .write_scoped_memory(alice.personal(), add("same", "identical"))
        .await
        .unwrap();
    assert_ne!(old.envelope.digest, accepted.envelope.digest);
    transfer(&local, &hub, &alice).await;
    let notes = local
        .scoped_memories(alice.personal(), search(""))
        .await
        .unwrap();
    assert_eq!(notes.len(), 1);
    assert_eq!(notes[0].envelope, accepted.envelope);
    assert_eq!(notes[0].local_id, Some(draft.id));
    assert_eq!(local.sync_status().await.unwrap().open_conflicts, 0);
}

#[tokio::test]
async fn a_private_key_collision_does_not_promote_or_retire_the_local_note() {
    let alice = binding("studio", "alice");
    let local = node(&alice).await;
    let hub = SqliteStore::open_memory().unwrap();
    hub.migrate().await.unwrap();
    hub.set_sync_role(SyncRole::Hub, None).await.unwrap();
    let private = local
        .add_memory("maya", note("same", "private"))
        .await
        .unwrap();
    hub.write_scoped_memory(alice.personal(), add("same", "remote"))
        .await
        .unwrap();
    transfer(&local, &hub, &alice).await;
    assert_eq!(texts(&local, &alice.personal()).await, ["remote"]);
    assert_eq!(
        local.hot_memories("maya", 32).await.unwrap().items,
        std::slice::from_ref(&private)
    );
    hub.write_scoped_memory(alice.personal(), retire("same"))
        .await
        .unwrap();
    transfer(&local, &hub, &alice).await;
    assert!(texts(&local, &alice.personal()).await.is_empty());
    assert_eq!(
        local.hot_memories("maya", 32).await.unwrap().items,
        std::slice::from_ref(&private)
    );
    local.remove_memory("maya", private.id).await.unwrap();
    assert_eq!(local.sync_status().await.unwrap().pending, 0);
}
