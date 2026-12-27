ALTER TABLE tasks ADD COLUMN notify_outcome INTEGER;
ALTER TABLE bot_schedules ADD COLUMN notification_json TEXT;

-- NULL retains legacy routing. A filtered run starts at 0, then the store
-- evaluates its final output and sets 0 or 1 in the settlement transaction.
-- Never surface a second conversation notification for a filtered run.
CREATE INDEX IF NOT EXISTS inbox_pending_requests
    ON inbox_items(json_extract(target, '$.run_id')) WHERE kind = 'approval' AND pending = 1;
DROP TRIGGER inbox_conversation ON events;
DROP TRIGGER inbox_run_outcome ON events;
DROP TRIGGER inbox_team_outcome ON tasks;
CREATE OR REPLACE FUNCTION cuemesh_inbox_conversation() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    INSERT INTO inbox_items
        (id, kind, agent_id, source, title, preview, updated_at, target, activity_revision, revision, read_through)
    SELECT
        'conversation:' || s.id, 'conversation', s.agent_id, COALESCE(t.source, 'import'),
        COALESCE((SELECT substr(content, 1, 120) FROM messages
                  WHERE session_id = s.id AND role = 'user' ORDER BY seq LIMIT 1), 'Conversation'),
        substr(m.content, 1, 240), NEW.created_at,
        json_build_object('session_id', s.id, 'message_seq', m.seq, 'run_id', t.id)::text,
        n, n, CASE WHEN NEW.event_type = 'session.imported' THEN n ELSE 0 END
    FROM sessions s JOIN messages m ON m.session_id = s.id
    LEFT JOIN tasks t ON t.id = json_extract(NEW.data_json, '$.run_id')
    CROSS JOIN inbox_next_revision
    WHERE s.id = NEW.session_id AND (
        (NEW.event_type = 'session.imported' AND m.seq = (
            SELECT MAX(seq) FROM messages WHERE session_id = s.id))
        OR (NEW.event_type = 'message.created' AND m.id = json_extract(NEW.data_json, '$.message_id')
            AND t.source <> 'provider-check' AND t.notify_outcome IS NULL
            AND (m.role = 'assistant' OR t.source IN ('feishu', 'wecom', 'bridge')))
    )
    ON CONFLICT(id) DO UPDATE SET
        source=excluded.source, preview=excluded.preview, updated_at=excluded.updated_at,
        target=excluded.target, activity_revision=excluded.activity_revision,
        revision=excluded.revision, archived=0;
    RETURN NEW;
END;
$$;
CREATE TRIGGER inbox_conversation AFTER INSERT ON events FOR EACH ROW
    WHEN (NEW.event_type IN ('message.created', 'session.imported'))
    EXECUTE FUNCTION cuemesh_inbox_conversation();

CREATE OR REPLACE FUNCTION cuemesh_inbox_run_outcome() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    INSERT INTO inbox_items
        (id, kind, agent_id, source, title, preview, updated_at, target, activity_revision, revision)
    SELECT
        CASE WHEN NEW.event_type = 'channel.reply.failed' THEN 'delivery_issue:' || NEW.id ELSE 'run_outcome:' || t.id END,
        CASE WHEN NEW.event_type = 'channel.reply.failed' THEN 'delivery_issue' ELSE 'run_outcome' END,
        s.agent_id, COALESCE(t.source, json_extract(NEW.data_json, '$.channel_id'), 'channel'),
        CASE NEW.event_type WHEN 'prompt.completed' THEN 'Run completed'
             WHEN 'prompt.failed' THEN 'Run failed'
             WHEN 'prompt.cancelled' THEN 'Run cancelled' ELSE 'Channel reply failed' END,
        substr(COALESCE(json_extract(NEW.data_json, '$.error'),
            CASE WHEN t.notify_outcome = 1 AND NEW.event_type = 'prompt.completed'
                 THEN (SELECT content FROM messages
                       WHERE session_id=s.id AND id='msg_' || t.id || '_assistant') END,
            t.prompt, ''), 1, 240), NEW.created_at,
        json_build_object('session_id', s.id, 'run_id', t.id, 'channel_id', json_extract(NEW.data_json, '$.channel_id'))::text,
        n, n
    FROM sessions s LEFT JOIN tasks t ON t.id = json_extract(NEW.data_json, '$.run_id')
    CROSS JOIN inbox_next_revision
    WHERE s.id = NEW.session_id AND CASE
        WHEN NEW.event_type = 'channel.reply.failed' THEN true
        WHEN t.id IS NULL OR t.source = 'provider-check' THEN false
        WHEN t.notify_outcome IS NOT NULL THEN t.notify_outcome = 1
        WHEN NEW.event_type = 'prompt.failed' THEN true
        ELSE NEW.event_type = 'prompt.completed'
             AND t.source NOT IN ('web', 'feishu', 'wecom', 'bridge', 'ag-ui', 'a2a')
    END
    ON CONFLICT(id) DO NOTHING;
    RETURN NEW;
END;
$$;
CREATE TRIGGER inbox_run_outcome AFTER INSERT ON events FOR EACH ROW
    WHEN (NEW.event_type IN ('prompt.completed', 'prompt.failed', 'prompt.cancelled', 'channel.reply.failed'))
    EXECUTE FUNCTION cuemesh_inbox_run_outcome();

CREATE OR REPLACE FUNCTION cuemesh_inbox_team_outcome() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    INSERT INTO inbox_items
        (id, kind, agent_id, source, title, preview, updated_at, target, activity_revision, revision, pending)
    SELECT 'run_outcome:' || NEW.id, 'run_outcome', NEW.agent_id, NEW.source,
        CASE NEW.status WHEN 'completed' THEN 'Team run completed'
             WHEN 'cancelled' THEN 'Team run cancelled' ELSE 'Team run failed' END,
        substr(COALESCE(NEW.last_error, NEW.prompt), 1, 240), NEW.updated_at,
        json_build_object('team_run_id', NEW.id, 'instance_id', json_extract(NEW.context_json, '$.instance_id'))::text,
        n, n, 0
    FROM inbox_next_revision WHERE true
    ON CONFLICT(id) DO NOTHING;
    RETURN NEW;
END;
$$;
CREATE TRIGGER inbox_team_outcome AFTER UPDATE OF status ON tasks FOR EACH ROW
    WHEN (NEW.kind = 'team' AND OLD.status <> NEW.status
    AND (NEW.notify_outcome = 1 OR (NEW.notify_outcome IS NULL AND NEW.status IN ('completed', 'failed'))))
    EXECUTE FUNCTION cuemesh_inbox_team_outcome();
