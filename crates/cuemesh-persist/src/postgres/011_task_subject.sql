-- Never derive scheduling identity from the caller's task context or prompt.
ALTER TABLE tasks ADD COLUMN quota_subject TEXT NOT NULL DEFAULT 'system';
ALTER TABLE steer_inputs ADD COLUMN quota_subject TEXT NOT NULL DEFAULT 'system';
ALTER TABLE bot_schedules ADD COLUMN quota_subject TEXT NOT NULL DEFAULT 'system';
CREATE INDEX tasks_by_subject ON tasks(status, quota_subject, created_at, id);
