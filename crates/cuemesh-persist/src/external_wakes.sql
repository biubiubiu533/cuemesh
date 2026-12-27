-- Account-local execution state. The first matching event is the durable outbox.
CREATE TABLE IF NOT EXISTS external_bindings (
    binding_id TEXT PRIMARY KEY,
    run_id TEXT NOT NULL,
    session_id TEXT NOT NULL,
    agent_id TEXT NOT NULL,
    thread_id TEXT NOT NULL,
    source_id TEXT NOT NULL,
    external_id TEXT NOT NULL,
    terminal_events TEXT NOT NULL,
    created_at TEXT NOT NULL,
    event_type TEXT,
    received_at TEXT,
    wake_run_id TEXT UNIQUE,
    unbound_at TEXT
);
CREATE UNIQUE INDEX IF NOT EXISTS external_bindings_active
    ON external_bindings(run_id, source_id, external_id) WHERE unbound_at IS NULL;
CREATE INDEX IF NOT EXISTS external_bindings_resource
    ON external_bindings(source_id, external_id)
    WHERE unbound_at IS NULL AND event_type IS NULL;
CREATE INDEX IF NOT EXISTS external_bindings_pending
    ON external_bindings(received_at, binding_id)
    WHERE unbound_at IS NULL AND event_type IS NOT NULL AND wake_run_id IS NULL;

-- A retry must not deliver an old completion to a replacement binding.
-- Store only the signed request's identifiers and digest, never the payload.
CREATE TABLE IF NOT EXISTS external_event_receipts (
    source_id TEXT NOT NULL,
    event_key TEXT NOT NULL,
    digest TEXT NOT NULL,
    matched BIGINT NOT NULL,
    PRIMARY KEY(source_id, event_key)
);
