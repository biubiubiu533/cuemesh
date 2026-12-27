-- Scoped memory replication uses the existing node identity and transactional
-- outbox. A binding is pinned for the lifetime of an account database.
CREATE TABLE IF NOT EXISTS sync_memory_binding (
    singleton INTEGER PRIMARY KEY CHECK (singleton = 1),
    local_account TEXT NOT NULL,
    remote TEXT NOT NULL,
    paused INTEGER NOT NULL DEFAULT 0,
    team_after BIGINT NOT NULL DEFAULT 0
);

-- Explicitly private notes can predate pairing. A later single-owner
-- backfill must not reinterpret that choice as permission to upload.
CREATE TABLE IF NOT EXISTS sync_memory_private (
    local_id BIGINT PRIMARY KEY NOT NULL
);

-- One latest state per scoped natural key. Retirements replace the content
-- with a permanent tombstone and get a new sequence. The write reservation
-- serializes sequence allocation within each space on both engines.
CREATE TABLE IF NOT EXISTS sync_memory_records (
    space TEXT NOT NULL,
    agent_id TEXT NOT NULL,
    source TEXT NOT NULL,
    event_key TEXT NOT NULL,
    seq BIGINT NOT NULL,
    content TEXT,
    priority INTEGER NOT NULL,
    created_at TEXT NOT NULL,
    digest TEXT NOT NULL,
    local_id BIGINT UNIQUE,
    PRIMARY KEY (space, agent_id, source, event_key),
    UNIQUE (space, seq)
);
CREATE INDEX IF NOT EXISTS sync_memory_recall
    ON sync_memory_records(space, agent_id, priority DESC, seq DESC)
    WHERE content IS NOT NULL;

-- Separate from the legacy inbox. A grant can never replay a receipt for
-- a different principal, even if the same node ID is provisioned again.
CREATE TABLE IF NOT EXISTS sync_memory_inbox (
    principal TEXT NOT NULL,
    node_id TEXT NOT NULL,
    origin_seq BIGINT NOT NULL,
    digest TEXT NOT NULL,
    result TEXT NOT NULL,
    PRIMARY KEY (principal, node_id, origin_seq)
);
