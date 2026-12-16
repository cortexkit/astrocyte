pub(in crate::store) const V100: &str = r#"
CREATE TABLE charge_basis_cache (
    id INTEGER PRIMARY KEY CHECK(id=1),
    rates_version INTEGER NOT NULL,
    read_at_ms INTEGER NOT NULL CHECK(read_at_ms>=0),
    facts_json TEXT NOT NULL CHECK(json_valid(facts_json))
) STRICT, WITHOUT ROWID;
"#;

pub(in crate::store) const V101: &str = r#"
CREATE TABLE event_requested_mode (
    event_key INTEGER PRIMARY KEY REFERENCES usage_event(event_key) ON DELETE RESTRICT,
    mode TEXT NOT NULL CHECK (mode NOT IN ('', 'default', 'standard'))
) STRICT;
CREATE TRIGGER event_requested_mode_no_update BEFORE UPDATE ON event_requested_mode
BEGIN SELECT RAISE(ABORT, 'event_requested_mode_no_update'); END;
CREATE TRIGGER event_requested_mode_no_delete BEFORE DELETE ON event_requested_mode
BEGIN SELECT RAISE(ABORT, 'event_requested_mode_no_delete'); END;
CREATE TRIGGER event_requested_mode_insert_once BEFORE INSERT ON event_requested_mode
WHEN EXISTS (SELECT 1 FROM event_requested_mode WHERE event_key=NEW.event_key)
BEGIN SELECT RAISE(ABORT, 'event_requested_mode_insert_once'); END;
"#;
