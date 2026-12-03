//! Schema versions 80 and later.

pub(in crate::store) const V80: &str = r#"
-- The OpenCode 2 reader's verified sweep mark: every rowid at or below
-- sweep_mark_rowid was listed by a completed sweep, and sweep_mark_id is the
-- message stored there, which detects renumbered rowids. Existing cursors
-- start without a mark until their next completed sweep.
ALTER TABLE source_runtime ADD COLUMN sweep_mark_rowid INTEGER;
ALTER TABLE source_runtime ADD COLUMN sweep_mark_id TEXT;
ALTER TABLE declared_store_cursor ADD COLUMN sweep_mark_rowid INTEGER;
ALTER TABLE declared_store_cursor ADD COLUMN sweep_mark_id TEXT;
"#;

pub(in crate::store) const V81: &str = r#"
CREATE INDEX thalamus_payer_keep_warm_time
    ON thalamus_payer_record(harness, session, recorded_at_ms)
    WHERE request_kind = 'keep_warm';
"#;
