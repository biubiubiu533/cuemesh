-- The writer transaction orders controls with respect to leases, dispatch,
-- cancellation and each other. Keys and private answer values never enter the log.
CREATE TABLE IF NOT EXISTS run_controls (
    run_id TEXT NOT NULL,
    task_id TEXT REFERENCES tasks(id) ON DELETE CASCADE,
    tool_id TEXT REFERENCES runs(id) ON DELETE CASCADE,
    seq BIGINT NOT NULL,
    key_hash TEXT NOT NULL,
    fingerprint TEXT NOT NULL,
    receipt_json TEXT NOT NULL,
    CHECK ((task_id IS NOT NULL AND task_id=run_id AND tool_id IS NULL)
        OR (tool_id IS NOT NULL AND tool_id=run_id AND task_id IS NULL)),
    PRIMARY KEY (run_id, seq),
    UNIQUE (run_id, key_hash)
);

CREATE TABLE IF NOT EXISTS run_takeovers (
    run_id TEXT PRIMARY KEY REFERENCES tasks(id) ON DELETE CASCADE,
    control_seq BIGINT NOT NULL
);

CREATE TABLE IF NOT EXISTS run_questions (
    request_id TEXT PRIMARY KEY,
    run_id TEXT NOT NULL REFERENCES tasks(id) ON DELETE CASCADE,
    session_id TEXT NOT NULL,
    attempt BIGINT NOT NULL,
    lease_generation BIGINT NOT NULL,
    question TEXT NOT NULL,
    schema_json TEXT NOT NULL,
    created_at TEXT NOT NULL,
    expires_at TEXT NOT NULL,
    status TEXT NOT NULL,
    resolved_at TEXT
);
CREATE UNIQUE INDEX IF NOT EXISTS run_question_active ON run_questions(run_id)
    WHERE status = 'pending';
CREATE INDEX IF NOT EXISTS run_question_expiry ON run_questions(status, expires_at);
