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

pub(in crate::store) const V82: &str = r#"
-- Index metered calls by budget date and keep budget state beside, not in, recorded facts.
CREATE INDEX usage_event_budget_occurred ON usage_event(occurred_at_ms)
    WHERE charge_basis = 'metered_api';
CREATE INDEX usage_event_budget_undated_recorded ON usage_event(recorded_at_ms)
    WHERE charge_basis = 'metered_api' AND occurred_at_ms IS NULL;

CREATE TABLE budget_event_stamp (
    event_id          INTEGER PRIMARY KEY REFERENCES usage_event(event_key),
    budget_request_id TEXT,
    agent_id          TEXT,
    project_id        TEXT
);

CREATE TABLE budget_event_link (
    event_id          INTEGER PRIMARY KEY REFERENCES usage_event(event_key),
    request_id        TEXT NOT NULL,
    agent_id          TEXT,
    project_id        TEXT,
    credential_id     TEXT,
    linked_at_ms      INTEGER NOT NULL
);
CREATE INDEX budget_event_link_request ON budget_event_link(request_id);

CREATE TABLE budget_hold (
    request_id         TEXT PRIMARY KEY NOT NULL,
    hold_id            TEXT NOT NULL UNIQUE,
    agent_id           TEXT,
    project_id         TEXT,
    credential_id      TEXT,
    placed_at_ms       INTEGER NOT NULL,
    last_granted_at_ms INTEGER NOT NULL,
    released_at_ms     INTEGER
);

CREATE TABLE budget_increment (
    request_id      TEXT PRIMARY KEY NOT NULL,
    hold_request_id TEXT NOT NULL REFERENCES budget_hold(request_id) ON DELETE CASCADE,
    estimated_nanos INTEGER NOT NULL CHECK (typeof(estimated_nanos) = 'integer' AND estimated_nanos >= 0),
    credential_id   TEXT,
    granted_at_ms   INTEGER NOT NULL
);
CREATE INDEX budget_increment_hold ON budget_increment(hold_request_id);

CREATE TABLE budget_card (
    card_id         TEXT PRIMARY KEY NOT NULL,
    request_id      TEXT NOT NULL,
    hold_request_id TEXT NOT NULL,
    hold_id         TEXT,
    scope           TEXT NOT NULL CHECK (scope IN ('overall', 'alfonso', 'project', 'sign_in')),
    scope_id        TEXT NOT NULL,
    period_kind     TEXT NOT NULL CHECK (period_kind IN ('day', 'month')),
    period_start_ms INTEGER NOT NULL,
    limit_nanos     INTEGER NOT NULL CHECK (typeof(limit_nanos) = 'integer' AND limit_nanos >= 0),
    estimated_nanos INTEGER NOT NULL CHECK (typeof(estimated_nanos) = 'integer' AND estimated_nanos >= 0),
    counted_nanos   INTEGER NOT NULL DEFAULT 0 CHECK (typeof(counted_nanos) = 'integer' AND counted_nanos >= 0),
    agent_id        TEXT,
    project_id      TEXT,
    credential_id   TEXT,
    created_at_ms   INTEGER NOT NULL,
    sent_state      TEXT NOT NULL CHECK (sent_state IN ('unsent', 'sent', 'unknown')),
    state           TEXT NOT NULL CHECK (state IN ('pending', 'approved', 'denied', 'dismissed', 'timed_out', 'abandoned')),
    answered_at_ms  INTEGER,
    require_presence INTEGER NOT NULL DEFAULT 0 CHECK (require_presence IN (0, 1)),
    explain_no_answer INTEGER NOT NULL DEFAULT 0 CHECK (explain_no_answer IN (0, 1)),
    elicitation_id  TEXT
);

CREATE TABLE spend_limit_event (
    cursor          INTEGER PRIMARY KEY AUTOINCREMENT,
    at_ms           INTEGER NOT NULL,
    scope           TEXT NOT NULL CHECK (scope IN ('overall', 'alfonso', 'project', 'sign_in')),
    scope_id        TEXT NOT NULL CHECK (scope <> 'overall' OR scope_id = 'overall'),
    period_kind     TEXT NOT NULL CHECK (period_kind IN ('day', 'month')),
    period_start_ms INTEGER NOT NULL,
    limit_nanos     INTEGER NOT NULL CHECK (typeof(limit_nanos) = 'integer' AND limit_nanos >= 0),
    spent_nanos     INTEGER NOT NULL CHECK (typeof(spent_nanos) = 'integer' AND spent_nanos >= 0),
    resets_at_ms    INTEGER NOT NULL,
    decision        TEXT NOT NULL CHECK (decision IN ('refuse', 'pending')),
    card_id         TEXT,
    request_id      TEXT NOT NULL,
    spender_module  TEXT NOT NULL,
    agent_id        TEXT,
    project_id      TEXT,
    UNIQUE (scope, scope_id, period_kind, period_start_ms, limit_nanos)
);
"#;

pub(in crate::store) const V83: &str = r#"
DROP INDEX usage_event_statement_match;
CREATE INDEX usage_event_statement_match ON usage_event (provider, account_ref, producer_ref)
    WHERE charge_basis <> 'subscription_included';
"#;

pub(in crate::store) const V84: &str = r#"
ALTER TABLE thalamus_payer_record ADD COLUMN admission_id TEXT;
"#;

pub(in crate::store) const V85: &str = r#"
CREATE TABLE measurement_estimate (
    event_key INTEGER NOT NULL,
    role      TEXT NOT NULL,
    unit      TEXT NOT NULL,
    PRIMARY KEY (event_key, role, unit),
    FOREIGN KEY (event_key, role, unit) REFERENCES measurement(event_key, role, unit)
        ON DELETE RESTRICT
) WITHOUT ROWID;

CREATE TRIGGER measurement_estimate_no_update BEFORE UPDATE ON measurement_estimate
BEGIN SELECT RAISE(ABORT, 'measurement_estimate_no_update'); END;

CREATE TRIGGER measurement_estimate_no_delete BEFORE DELETE ON measurement_estimate
BEGIN SELECT RAISE(ABORT, 'measurement_estimate_no_delete'); END;

-- INSERT OR REPLACE would delete and reinsert without firing the delete
-- trigger when recursive triggers are off, so refuse a second insert outright.
CREATE TRIGGER measurement_estimate_insert_once BEFORE INSERT ON measurement_estimate
WHEN EXISTS (SELECT 1 FROM measurement_estimate
             WHERE event_key = NEW.event_key AND role = NEW.role AND unit = NEW.unit)
BEGIN SELECT RAISE(ABORT, 'measurement_estimate_insert_once'); END;
"#;
