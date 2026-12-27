-- Prevent a second import even when an imported account contained only
-- initial clock rows. Never store the source path or connection string.
CREATE TABLE cuemesh_sqlite_import (
    singleton INTEGER PRIMARY KEY CHECK (singleton = 1),
    imported_at TEXT NOT NULL,
    row_count BIGINT NOT NULL
);
CREATE INDEX messages_search ON messages USING gin(to_tsvector('simple', content));
