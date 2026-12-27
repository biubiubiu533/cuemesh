CREATE TABLE IF NOT EXISTS inbox_items (
    id TEXT PRIMARY KEY,
    kind TEXT NOT NULL,
    agent_id TEXT,
    source TEXT NOT NULL,
    title TEXT NOT NULL,
    preview TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    target TEXT NOT NULL CHECK(json_valid(target)),
    activity_revision INTEGER NOT NULL,
    revision INTEGER NOT NULL,
    read_through INTEGER NOT NULL DEFAULT 0,
    pinned INTEGER NOT NULL DEFAULT 0,
    archived INTEGER NOT NULL DEFAULT 0,
    pending INTEGER NOT NULL DEFAULT 0
);
CREATE INDEX IF NOT EXISTS inbox_order ON inbox_items(archived, pinned DESC, activity_revision DESC);
CREATE TABLE IF NOT EXISTS inbox_changes (
    seq INTEGER PRIMARY KEY,
    payload TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS workspace_settings (
    key TEXT PRIMARY KEY,
    revision INTEGER NOT NULL,
    value TEXT NOT NULL CHECK(json_valid(value))
);
-- Materialized badge counters. Maintained by the inbox_items triggers below
-- inside the same write transaction as the item change that moves them. Both
-- the change-log snapshot view (`inbox_counts`) and the page read path resolve
-- counts from this single row in O(1) instead of scanning the whole inbox table.
DROP TRIGGER IF EXISTS inbox_change_insert;
DROP TRIGGER IF EXISTS inbox_change_update;
DROP TRIGGER IF EXISTS inbox_counters_delete;
DROP VIEW IF EXISTS inbox_counts;
CREATE TABLE IF NOT EXISTS inbox_counters (
    id INTEGER PRIMARY KEY CHECK (id = 1),
    active_unread INTEGER NOT NULL DEFAULT 0,
    pending_approvals INTEGER NOT NULL DEFAULT 0
);
-- Backfill exactly once: when the counter row is first created (fresh DB or
-- migration of an older DB). Later startups keep the transactionally
-- maintained values and skip this full-table scan.
INSERT INTO inbox_counters (id, active_unread, pending_approvals)
SELECT 1,
    (SELECT COUNT(*) FROM inbox_items WHERE archived = 0 AND read_through < activity_revision),
    (SELECT COUNT(*) FROM inbox_items WHERE kind = 'approval' AND pending = 1)
WHERE NOT EXISTS (SELECT 1 FROM inbox_counters WHERE id = 1);
CREATE VIEW inbox_counts AS
    SELECT json_object(
        'active_unread', active_unread,
        'pending_approvals', pending_approvals
    ) AS payload FROM inbox_counters WHERE id = 1;
CREATE VIEW IF NOT EXISTS inbox_payload AS
    SELECT *,
        json_object(
            'id', id, 'kind', kind, 'agent_id', agent_id, 'source', source,
            'title', title, 'preview', preview, 'updated_at', updated_at,
            'target', json(target), 'activity_revision', activity_revision,
            'revision', revision, 'read_through', read_through,
            'unread', json(CASE WHEN read_through < activity_revision THEN 'true' ELSE 'false' END),
            'pinned', json(CASE WHEN pinned THEN 'true' ELSE 'false' END),
            'archived', json(CASE WHEN archived THEN 'true' ELSE 'false' END),
            'pending', json(CASE WHEN pending THEN 'true' ELSE 'false' END)
        ) AS payload
    FROM inbox_items;
-- AFTER triggers compute the counter delta from OLD/NEW so every path
-- (plain INSERT, INSERT ... ON CONFLICT DO UPDATE, ON CONFLICT DO NOTHING,
-- direct UPDATE) adjusts the row exactly once, in the writer transaction.
-- active_unread = archived = 0 AND read_through < activity_revision;
-- pending_approvals = kind = 'approval' AND pending = 1 (independent of read state).
CREATE TRIGGER IF NOT EXISTS inbox_change_insert AFTER INSERT ON inbox_items BEGIN
    UPDATE inbox_counters SET
        active_unread = active_unread + (NEW.archived = 0 AND NEW.read_through < NEW.activity_revision),
        pending_approvals = pending_approvals + (NEW.kind = 'approval' AND NEW.pending = 1)
    WHERE id = 1;
    INSERT INTO inbox_changes
    SELECT NEW.revision, json_object('item', json(inbox_payload.payload), 'counts', json(inbox_counts.payload))
    FROM inbox_payload, inbox_counts WHERE id = NEW.id;
END;
CREATE TRIGGER IF NOT EXISTS inbox_change_update AFTER UPDATE ON inbox_items BEGIN
    UPDATE inbox_counters SET
        active_unread = active_unread
            + (NEW.archived = 0 AND NEW.read_through < NEW.activity_revision)
            - (OLD.archived = 0 AND OLD.read_through < OLD.activity_revision),
        pending_approvals = pending_approvals
            + (NEW.kind = 'approval' AND NEW.pending = 1)
            - (OLD.kind = 'approval' AND OLD.pending = 1)
    WHERE id = 1;
    INSERT INTO inbox_changes
    SELECT NEW.revision, json_object('item', json(inbox_payload.payload), 'counts', json(inbox_counts.payload))
    FROM inbox_payload, inbox_counts WHERE id = NEW.id;
END;
CREATE TRIGGER IF NOT EXISTS inbox_counters_delete AFTER DELETE ON inbox_items BEGIN
    UPDATE inbox_counters SET
        active_unread = active_unread - (OLD.archived = 0 AND OLD.read_through < OLD.activity_revision),
        pending_approvals = pending_approvals - (OLD.kind = 'approval' AND OLD.pending = 1)
    WHERE id = 1;
END;
CREATE VIEW IF NOT EXISTS inbox_next_revision AS
    SELECT COALESCE(MAX(seq), 0) + 1 AS n FROM inbox_changes;
CREATE TRIGGER IF NOT EXISTS inbox_approval_insert AFTER INSERT ON approvals BEGIN
    INSERT INTO inbox_items
        (id, kind, agent_id, source, title, preview, updated_at, target, activity_revision, revision, pending)
    SELECT 'approval:' || NEW.id, 'approval', (SELECT agent_id FROM sessions WHERE id=NEW.session_id), 'approval', 'Approval requested',
        substr(NEW.summary, 1, 240), NEW.created_at,
        json_object('approval_id', NEW.id, 'run_id', NEW.run_id, 'session_id', NEW.session_id),
        n, n, NEW.status = 'pending'
    FROM inbox_next_revision;
END;
CREATE TRIGGER IF NOT EXISTS inbox_approval_update AFTER UPDATE ON approvals
WHEN NEW.status <> OLD.status
BEGIN
    UPDATE inbox_items SET
        title='Approval ' || NEW.status,
        pending=NEW.status = 'pending',
        updated_at=COALESCE(NEW.decided_at, NEW.created_at),
        activity_revision=(SELECT n FROM inbox_next_revision),
        revision=(SELECT n FROM inbox_next_revision)
    WHERE id = 'approval:' || NEW.id;
END;
