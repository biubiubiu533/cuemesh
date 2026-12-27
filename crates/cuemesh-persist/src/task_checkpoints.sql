-- The root task stays stable across explicit attempts. Lease retry counters
-- remain local to a run. All reservations are made under the store writer lock.
CREATE TABLE IF NOT EXISTS task_checkpoint_bindings (
    run_id TEXT NOT NULL REFERENCES tasks(id),
    attempt BIGINT NOT NULL,
    lease_generation BIGINT NOT NULL,
    binding_json TEXT NOT NULL,
    PRIMARY KEY (run_id, attempt)
);

CREATE TABLE IF NOT EXISTS task_checkpoints (
    task_id TEXT NOT NULL REFERENCES tasks(id),
    seq BIGINT NOT NULL,
    checkpoint_id TEXT NOT NULL UNIQUE,
    run_id TEXT NOT NULL REFERENCES tasks(id),
    boundary TEXT NOT NULL,
    summary_json TEXT NOT NULL,
    PRIMARY KEY (task_id, seq)
);
CREATE INDEX IF NOT EXISTS task_checkpoints_run ON task_checkpoints(run_id, seq);

-- Keep each potentially large team result once per run, never in a listing.
CREATE TABLE IF NOT EXISTS task_step_receipts (
    run_id TEXT NOT NULL REFERENCES tasks(id),
    step_index BIGINT NOT NULL,
    result_json TEXT NOT NULL,
    PRIMARY KEY (run_id, step_index)
);

CREATE TABLE IF NOT EXISTS task_rewinds (
    task_id TEXT NOT NULL REFERENCES tasks(id),
    generation BIGINT NOT NULL,
    key_digest TEXT NOT NULL,
    previous_run_id TEXT NOT NULL UNIQUE REFERENCES tasks(id),
    run_id TEXT NOT NULL UNIQUE REFERENCES tasks(id),
    checkpoint_id TEXT NOT NULL REFERENCES task_checkpoints(checkpoint_id),
    created_at TEXT NOT NULL,
    reason TEXT,
    decided_at TEXT,
    PRIMARY KEY (task_id, generation),
    UNIQUE (task_id, key_digest)
);
