CREATE TABLE IF NOT EXISTS artifacts (
    id TEXT PRIMARY KEY,
    head_version BIGINT NOT NULL,
    title TEXT NOT NULL,
    description TEXT,
    author_agent TEXT,
    project_id TEXT,
    job_id TEXT,
    gateway_review_id TEXT,
    deleted BIGINT NOT NULL DEFAULT 0,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS artifact_versions (
    id TEXT NOT NULL,
    version BIGINT NOT NULL,
    title TEXT NOT NULL,
    label TEXT,
    capabilities_json TEXT NOT NULL,
    files_json TEXT NOT NULL,
    created_at TEXT NOT NULL,
    PRIMARY KEY (id, version)
);
CREATE TABLE IF NOT EXISTS artifact_kv (
    artifact_id TEXT NOT NULL,
    collection TEXT NOT NULL,
    doc_id TEXT NOT NULL,
    value_json TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    PRIMARY KEY (artifact_id, collection, doc_id)
);
CREATE TABLE IF NOT EXISTS artifact_comments (
    id TEXT PRIMARY KEY,
    target_kind TEXT NOT NULL,
    target_id TEXT NOT NULL,
    version BIGINT,
    author TEXT NOT NULL,
    surface TEXT NOT NULL,
    anchor_json TEXT,
    body TEXT NOT NULL,
    status TEXT NOT NULL,
    created_at TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_comments_target
    ON artifact_comments(target_kind, target_id, created_at);
