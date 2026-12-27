-- One account per store. A user request survives any individual execution attempt.
CREATE TABLE IF NOT EXISTS user_tasks (
    id TEXT PRIMARY KEY,
    session_id TEXT NOT NULL REFERENCES sessions(id) ON DELETE CASCADE,
    summary TEXT NOT NULL,
    status TEXT NOT NULL CHECK (status IN ('queued','active','done')),
    blocker TEXT,
    outcome TEXT,
    last_run_id TEXT NOT NULL,
    revision BIGINT NOT NULL,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS user_tasks_session ON user_tasks(session_id, updated_at DESC, id);
CREATE INDEX IF NOT EXISTS user_tasks_status ON user_tasks(status, updated_at DESC, id);

-- No transcript copies. The run and source event are references to original material.
CREATE TABLE IF NOT EXISTS user_task_events (
    task_id TEXT NOT NULL REFERENCES user_tasks(id) ON DELETE CASCADE,
    revision BIGINT NOT NULL,
    kind TEXT NOT NULL,
    detail_json TEXT NOT NULL,
    created_at TEXT NOT NULL,
    PRIMARY KEY(task_id, revision)
);
CREATE TABLE IF NOT EXISTS user_task_runs (
    run_id TEXT PRIMARY KEY REFERENCES tasks(id) ON DELETE CASCADE,
    task_id TEXT NOT NULL REFERENCES user_tasks(id) ON DELETE CASCADE,
    call_id TEXT,
    source_digest TEXT
);
CREATE INDEX IF NOT EXISTS user_task_notes ON user_task_events(task_id, revision DESC) WHERE kind='note';
CREATE INDEX IF NOT EXISTS user_task_runs_task ON user_task_runs(task_id);
CREATE INDEX IF NOT EXISTS user_task_runs_call ON user_task_runs(call_id);

CREATE TABLE IF NOT EXISTS user_task_aliases (
    session_id TEXT NOT NULL,
    alias TEXT NOT NULL,
    task_id TEXT NOT NULL REFERENCES user_tasks(id) ON DELETE CASCADE,
    expires_at TEXT NOT NULL,
    PRIMARY KEY(session_id, alias)
);
CREATE INDEX IF NOT EXISTS user_task_aliases_task ON user_task_aliases(task_id);

-- A reconnect is only recognized on the same account and explicitly selected session.
CREATE TABLE IF NOT EXISTS user_task_calls (
    session_id TEXT PRIMARY KEY REFERENCES sessions(id) ON DELETE CASCADE,
    call_id TEXT NOT NULL,
    connected_at TEXT NOT NULL
);

-- Control retries are independent of task registration and prompt delivery.
CREATE TABLE IF NOT EXISTS live_control_receipts (
    session_id TEXT NOT NULL REFERENCES sessions(id) ON DELETE CASCADE,
    event_id TEXT NOT NULL,
    call_id TEXT NOT NULL,
    digest TEXT NOT NULL,
    result_json TEXT,
    created_at TEXT NOT NULL,
    PRIMARY KEY(session_id, event_id)
);

-- Persist the external action *before* crossing the dispatch boundary.
CREATE TABLE IF NOT EXISTS user_task_actions (
    id TEXT PRIMARY KEY,
    task_id TEXT NOT NULL REFERENCES user_tasks(id) ON DELETE CASCADE,
    run_id TEXT NOT NULL,
    kind TEXT NOT NULL,
    fingerprint TEXT NOT NULL,
    state TEXT NOT NULL,
    details_json TEXT NOT NULL,
    result TEXT,
    evidence TEXT,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS user_task_actions_run ON user_task_actions(run_id);
CREATE INDEX IF NOT EXISTS user_task_actions_task ON user_task_actions(task_id, created_at, id);
CREATE INDEX IF NOT EXISTS user_task_actions_fingerprint ON user_task_actions(kind, fingerprint);
