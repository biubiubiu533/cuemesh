-- The tool log range API checks a separate read capability. Never make
-- these versions discoverable via the regular workspace catalog.
CREATE TABLE tool_artifacts (LIKE artifacts INCLUDING ALL);
CREATE TABLE tool_artifact_versions (LIKE artifact_versions INCLUDING ALL);
CREATE TABLE tool_artifact_kv (LIKE artifact_kv INCLUDING ALL);
CREATE TABLE tool_artifact_comments (LIKE artifact_comments INCLUDING ALL);
