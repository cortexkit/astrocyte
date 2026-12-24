-- What Goose does to a database of schema version 14 when a newer version opens it.
-- aaif-goose/goose at 250d77de, crates/goose/src/session/session_manager.rs, `apply_migration`.

ALTER TABLE sessions ADD COLUMN parent_session_id TEXT;

CREATE INDEX IF NOT EXISTS idx_sessions_parent ON sessions(parent_session_id);

CREATE TABLE IF NOT EXISTS usage_ledger (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    session_id TEXT NOT NULL REFERENCES sessions(id) ON DELETE CASCADE,
    created_timestamp INTEGER NOT NULL,
    model TEXT,
    input_tokens INTEGER,
    output_tokens INTEGER,
    total_tokens INTEGER,
    cache_read_tokens INTEGER,
    cache_write_tokens INTEGER,
    cost REAL,
    cost_source TEXT,
    is_compaction INTEGER DEFAULT 0
);

CREATE INDEX IF NOT EXISTS idx_usage_ledger_session ON usage_ledger(session_id);

INSERT INTO schema_version (version) VALUES (15);

CREATE INDEX IF NOT EXISTS idx_messages_session_created ON messages(session_id, created_timestamp, id);

INSERT INTO schema_version (version) VALUES (16);

ALTER TABLE sessions ADD COLUMN system_prompt_override TEXT;

ALTER TABLE sessions ADD COLUMN system_prompt_extras_json TEXT;

ALTER TABLE sessions ADD COLUMN container_id TEXT;

INSERT INTO schema_version (version) VALUES (17);

CREATE TABLE IF NOT EXISTS session_tags (
    session_id TEXT NOT NULL REFERENCES sessions(id) ON DELETE CASCADE,
    key TEXT NOT NULL,
    value TEXT NOT NULL,
    PRIMARY KEY (session_id, key)
);

CREATE INDEX IF NOT EXISTS idx_session_tags_key_value ON session_tags(key, value, session_id);

INSERT INTO schema_version (version) VALUES (18);
