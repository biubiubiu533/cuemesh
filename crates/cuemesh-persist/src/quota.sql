CREATE TABLE IF NOT EXISTS task_dispatch (
    subject TEXT PRIMARY KEY NOT NULL,
    last_turn BIGINT NOT NULL
);
CREATE INDEX IF NOT EXISTS task_dispatch_turn ON task_dispatch(last_turn);
CREATE TABLE IF NOT EXISTS request_quotas (
    resource TEXT NOT NULL,
    subject TEXT NOT NULL,
    minute BIGINT NOT NULL,
    used BIGINT NOT NULL,
    PRIMARY KEY(resource, subject)
);
