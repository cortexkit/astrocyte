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

pub(in crate::store) const V86: &str = r#"
CREATE TABLE run_event (
    event_key TEXT NOT NULL PRIMARY KEY,
    runner TEXT NOT NULL,
    kind TEXT NOT NULL CHECK (kind IN ('started', 'ended')),
    run_id TEXT,
    turn_id TEXT,
    session_ref TEXT NOT NULL,
    session TEXT,
    harness TEXT,
    epoch TEXT,
    seq INTEGER CHECK (seq >= 0),
    at_ms INTEGER NOT NULL,
    terminal TEXT,
    error_class TEXT,
    body BLOB NOT NULL CHECK (length(body) > 0),
    CHECK (
        (runner = 'broca' AND run_id IS NOT NULL AND turn_id IS NULL AND harness IS NULL)
        OR (runner = 'thalamus' AND turn_id IS NOT NULL AND run_id IS NULL AND session IS NULL)
    )
) STRICT, WITHOUT ROWID;

CREATE TRIGGER run_event_no_update BEFORE UPDATE ON run_event
BEGIN SELECT RAISE(ABORT, 'run_event is append-only'); END;

CREATE TRIGGER run_event_no_delete BEFORE DELETE ON run_event
BEGIN SELECT RAISE(ABORT, 'run_event is append-only'); END;

-- REPLACE can bypass delete triggers when recursive_triggers is off.
CREATE TRIGGER run_event_insert_once BEFORE INSERT ON run_event
WHEN EXISTS (SELECT 1 FROM run_event WHERE event_key = NEW.event_key)
BEGIN SELECT RAISE(ABORT, 'run_event key already exists'); END;
"#;

pub(in crate::store) const V87: &str = r#"
ALTER TABLE thalamus_payer_cursor ADD COLUMN link_through_seq INTEGER;

CREATE TABLE thalamus_payer_run_link (
    attempt_id TEXT PRIMARY KEY REFERENCES thalamus_payer_record(attempt_id),
    turn_id TEXT NOT NULL CHECK(length(turn_id)>0),
    run_id TEXT
) WITHOUT ROWID;
CREATE INDEX thalamus_payer_run_link_turn ON thalamus_payer_run_link(turn_id);
CREATE TRIGGER thalamus_payer_run_link_no_update BEFORE UPDATE ON thalamus_payer_run_link
    BEGIN SELECT RAISE(ABORT,'thalamus_payer_run_link is append-only'); END;
CREATE TRIGGER thalamus_payer_run_link_no_delete BEFORE DELETE ON thalamus_payer_run_link
    BEGIN SELECT RAISE(ABORT,'thalamus_payer_run_link is append-only'); END;
CREATE TRIGGER thalamus_payer_run_link_insert_once BEFORE INSERT ON thalamus_payer_run_link
    WHEN EXISTS (SELECT 1 FROM thalamus_payer_run_link WHERE attempt_id=NEW.attempt_id)
    BEGIN SELECT RAISE(ABORT,'thalamus_payer_run_link is append-only'); END;

-- A main payer row can arrive before its transcript call. Store the identity
-- rather than an event_key so the same link is usable in either read order.
CREATE TABLE thalamus_payer_call_identity (
    attempt_id TEXT NOT NULL REFERENCES thalamus_payer_run_link(attempt_id)
        DEFERRABLE INITIALLY DEFERRED,
    event_id TEXT NOT NULL,
    PRIMARY KEY(attempt_id,event_id)
) WITHOUT ROWID;
CREATE INDEX thalamus_payer_call_identity_event ON thalamus_payer_call_identity(event_id);
CREATE TRIGGER thalamus_payer_call_identity_no_update BEFORE UPDATE ON thalamus_payer_call_identity
    BEGIN SELECT RAISE(ABORT,'thalamus_payer_call_identity is append-only'); END;
CREATE TRIGGER thalamus_payer_call_identity_no_delete BEFORE DELETE ON thalamus_payer_call_identity
    BEGIN SELECT RAISE(ABORT,'thalamus_payer_call_identity is append-only'); END;
CREATE TRIGGER thalamus_payer_call_identity_before_link BEFORE INSERT ON thalamus_payer_call_identity
    WHEN EXISTS (SELECT 1 FROM thalamus_payer_run_link WHERE attempt_id=NEW.attempt_id)
    BEGIN SELECT RAISE(ABORT,'thalamus_payer_call_identity is append-only'); END;

-- Multiple payer claims for the same call must agree on its turn; matching
-- claims still count as only one call. A conflicting run id leaves the
-- transcript handle unknown without losing the agreed turn identity.
CREATE VIEW thalamus_payer_call_run AS
SELECT e.event_key, 'thalamus' AS runner, min(l.turn_id) AS turn_id,
       CASE WHEN min(l.run_id)=max(l.run_id) THEN min(l.run_id) END AS run_id
FROM usage_event AS e
JOIN thalamus_payer_call_identity AS i ON i.event_id=e.event_id
JOIN thalamus_payer_run_link AS l ON l.attempt_id=i.attempt_id
WHERE e.runner='thalamus'
GROUP BY e.event_key HAVING min(l.turn_id)=max(l.turn_id);
"#;

pub(in crate::store) const V88: &str = r#"
CREATE TABLE job_fact (
    fact_id TEXT PRIMARY KEY,
    job_kind TEXT NOT NULL CHECK(job_kind IN ('worker','seat','sidekick')),
    job_id TEXT NOT NULL,
    body TEXT NOT NULL CHECK(json_valid(body)),
    effective_from_ms INTEGER NOT NULL,
    recorded_at_ms INTEGER NOT NULL,
    supersedes TEXT
) WITHOUT ROWID;
CREATE INDEX job_fact_subject ON job_fact(job_kind,job_id,recorded_at_ms,effective_from_ms,fact_id);
CREATE INDEX job_fact_supersedes ON job_fact(supersedes) WHERE supersedes IS NOT NULL;
CREATE TRIGGER job_fact_no_update BEFORE UPDATE ON job_fact
BEGIN SELECT RAISE(ABORT, 'job_fact_no_update'); END;
CREATE TRIGGER job_fact_no_delete BEFORE DELETE ON job_fact
BEGIN SELECT RAISE(ABORT, 'job_fact_no_delete'); END;
CREATE TRIGGER job_fact_insert_once BEFORE INSERT ON job_fact
WHEN EXISTS (SELECT 1 FROM job_fact WHERE fact_id=NEW.fact_id)
BEGIN SELECT RAISE(ABORT, 'job_fact_insert_once'); END;

-- The first opt-in page and its resume cursor commit with this marker, so a
-- restart during the replay carries on from the last committed page.
CREATE TABLE job_fact_replay (id INTEGER PRIMARY KEY CHECK(id=1));
"#;

pub(in crate::store) const V89: &str = r#"
-- Atoms and unresolved execution inputs need identities before they have a
-- listable execution key. Negative IDs are reserved for ungrouped buckets.
CREATE TABLE execution_local_id (
    local_id INTEGER PRIMARY KEY, kind TEXT NOT NULL, name TEXT NOT NULL,
    UNIQUE(kind,name)
) STRICT;
INSERT INTO execution_local_id VALUES
    (0,'sum-execution',''),
    (-2,'earlier','not_a_run'),(-3,'earlier','recorded_before_run_data'),
    (-4,'unmanaged','claude-code'),(-5,'unmanaged','codex'),(-6,'unmanaged','opencode'),
    (-7,'unmanaged','opencode-v2'),(-8,'unmanaged','pi'),(-9,'unmanaged','gemini'),
    (-10,'unmanaged','goose'),(-11,'unmanaged','omp'),(-12,'unmanaged','kimi');
INSERT INTO execution_local_id
    SELECT local_id-16,'sum-'||kind,name FROM execution_local_id WHERE kind IN ('earlier','unmanaged');

-- The database belongs to one daemon. The wire key adds its attested computer
-- ID to this local identity; it is not guessed or taken from an input fact.
CREATE TABLE execution_key (
    execution_id INTEGER PRIMARY KEY REFERENCES execution_local_id(local_id),
    sort_start_ms INTEGER NOT NULL,
    state TEXT NOT NULL CHECK(state IN ('current','retired')),
    replaced_by INTEGER REFERENCES execution_local_id(local_id),
    revision INTEGER NOT NULL,
    CHECK(state='retired' OR replaced_by IS NULL)
) STRICT;
CREATE INDEX execution_key_retired ON execution_key(revision) WHERE state='retired';
CREATE INDEX execution_key_replacement ON execution_key(replaced_by) WHERE replaced_by IS NOT NULL;

CREATE TABLE execution_revision (id INTEGER PRIMARY KEY CHECK(id=1), revision INTEGER NOT NULL);
INSERT INTO execution_revision VALUES (1,0);

CREATE TABLE execution (
    execution_id INTEGER PRIMARY KEY REFERENCES execution_key(execution_id),
    sort_start_ms INTEGER NOT NULL,
    started_at_ms INTEGER,
    start_source INTEGER NOT NULL REFERENCES summary_value(value_id),
    ended_at_ms INTEGER,
    terminal INTEGER REFERENCES summary_value(value_id),
    error_class TEXT,
    last_activity_ms INTEGER NOT NULL,
    ended INTEGER NOT NULL CHECK(ended IN (0,1)),
    governing_input INTEGER NOT NULL REFERENCES summary_value(value_id),
    first_call_ms INTEGER,
    last_call_ms INTEGER,
    title TEXT,
    alfonso INTEGER REFERENCES summary_value(value_id),
    parent_alfonso INTEGER REFERENCES summary_value(value_id),
    workload INTEGER REFERENCES summary_value(value_id),
    task INTEGER REFERENCES summary_value(value_id),
    project_id INTEGER REFERENCES summary_value(value_id),
    workspace INTEGER REFERENCES summary_value(value_id)
) STRICT;
-- Keep the wire tie-break with the fixed timestamp so list pages can stop
-- at their limit without sorting all the matching executions. New timestamps
-- usually append to the index; the list walks that order backwards.
CREATE TABLE execution_start (
    sort_start_ms INTEGER NOT NULL, kind TEXT NOT NULL, name TEXT NOT NULL,
    execution_id INTEGER NOT NULL REFERENCES execution_local_id(local_id),
    PRIMARY KEY(sort_start_ms,kind,name)
) STRICT, WITHOUT ROWID;
CREATE TRIGGER execution_start_insert AFTER INSERT ON execution BEGIN
    INSERT INTO execution_start
        SELECT NEW.sort_start_ms,kind,name,NEW.execution_id FROM execution_local_id
        WHERE local_id=NEW.execution_id;
END;
CREATE TRIGGER execution_start_delete AFTER DELETE ON execution BEGIN
    DELETE FROM execution_start WHERE (sort_start_ms,kind,name)=(
        SELECT OLD.sort_start_ms,kind,name FROM execution_local_id WHERE local_id=OLD.execution_id
    );
END;
CREATE INDEX execution_last_activity ON execution(last_activity_ms) WHERE ended=0;
CREATE INDEX execution_status ON execution(ended,terminal,governing_input,start_source,last_activity_ms);
CREATE INDEX execution_alfonso ON execution(alfonso,sort_start_ms DESC);
CREATE INDEX execution_workspace ON execution(workspace,sort_start_ms DESC);
CREATE INDEX execution_project ON execution(project_id,sort_start_ms DESC);
CREATE INDEX execution_workload ON execution(workload,sort_start_ms DESC);

-- Each atom belongs to exactly one execution. The atom survives regrouping,
-- which lets figures join on the same runner handle before and after a split.
CREATE TABLE execution_atom (
    atom_id INTEGER PRIMARY KEY REFERENCES execution_local_id(local_id),
    execution_id INTEGER NOT NULL REFERENCES execution_local_id(local_id),
    session_ref TEXT,
    session TEXT,
    run_id TEXT
) STRICT;
CREATE INDEX execution_atom_owner ON execution_atom(execution_id);

CREATE TABLE execution_runner (
    execution_id INTEGER NOT NULL REFERENCES execution_local_id(local_id),
    runner INTEGER NOT NULL REFERENCES summary_value(value_id),
    harness INTEGER NOT NULL REFERENCES summary_value(value_id),
    PRIMARY KEY(execution_id,runner,harness)
) STRICT, WITHOUT ROWID;
CREATE INDEX execution_runner_filter ON execution_runner(runner,harness);
CREATE TABLE execution_task (
    execution_id INTEGER NOT NULL REFERENCES execution_local_id(local_id),
    workload INTEGER NOT NULL REFERENCES summary_value(value_id),
    task INTEGER NOT NULL REFERENCES summary_value(value_id),
    PRIMARY KEY(execution_id,workload,task)
) STRICT, WITHOUT ROWID;
CREATE INDEX execution_task_filter ON execution_task(workload,task);

-- Record inputs even when they resolve to no fact, so late facts, placements
-- and aliases can find the affected keys without scanning all executions.
CREATE TABLE execution_input_id (
    input_id INTEGER PRIMARY KEY, source TEXT NOT NULL, name TEXT NOT NULL,
    UNIQUE(source,name)
) STRICT;
CREATE TABLE execution_dependency (
    execution_id INTEGER NOT NULL REFERENCES execution_local_id(local_id),
    input_id INTEGER NOT NULL REFERENCES execution_input_id(input_id),
    PRIMARY KEY(execution_id,input_id)
) STRICT, WITHOUT ROWID;
CREATE INDEX execution_dependency_input ON execution_dependency(input_id);

CREATE TABLE execution_dirty_atom (
    runner TEXT NOT NULL, atom TEXT NOT NULL, PRIMARY KEY(runner,atom)
) STRICT, WITHOUT ROWID;
CREATE TABLE execution_dirty_job (
    kind TEXT NOT NULL, id TEXT NOT NULL, PRIMARY KEY(kind,id)
) STRICT, WITHOUT ROWID;
CREATE INDEX run_event_broca_atom ON run_event(run_id,kind,at_ms,event_key) WHERE runner='broca';
CREATE INDEX run_event_thalamus_atom ON run_event(turn_id,kind,at_ms,event_key) WHERE runner='thalamus';

CREATE TRIGGER execution_broca_call AFTER INSERT ON usage_event
WHEN NEW.run_ref IS NOT NULL AND NEW.run_ref<>'' AND
     (NEW.runner='broca' OR (NEW.runner IS NULL AND NEW.producer='broca'))
BEGIN
    INSERT OR IGNORE INTO execution_dirty_atom VALUES('broca',NEW.run_ref);
END;
CREATE TRIGGER execution_thalamus_call AFTER INSERT ON usage_event WHEN NEW.runner='thalamus'
BEGIN
    INSERT OR IGNORE INTO execution_dirty_atom
        SELECT 'thalamus',l.turn_id FROM thalamus_payer_call_identity i
        CROSS JOIN thalamus_payer_run_link l ON l.attempt_id=i.attempt_id WHERE i.event_id=NEW.event_id;
END;
-- A new conflicting payer claim can also remove the call from its old turn.
CREATE TRIGGER execution_payer_link AFTER INSERT ON thalamus_payer_run_link BEGIN
    INSERT OR IGNORE INTO execution_dirty_atom
        SELECT 'thalamus',l.turn_id FROM thalamus_payer_call_identity i
        CROSS JOIN usage_event e ON e.event_id=i.event_id AND e.runner='thalamus'
        CROSS JOIN thalamus_payer_call_identity other ON other.event_id=i.event_id
        CROSS JOIN thalamus_payer_run_link l ON l.attempt_id=other.attempt_id
        WHERE i.attempt_id=NEW.attempt_id;
END;

-- Existing evidence enters the same queue as new ledger calls. The durable
-- reader drains it after migration and after the payer mirror changes it.
INSERT OR IGNORE INTO execution_dirty_atom SELECT 'broca',run_id FROM run_event WHERE runner='broca';
INSERT OR IGNORE INTO execution_dirty_atom SELECT 'thalamus',turn_id FROM run_event WHERE runner='thalamus';
INSERT OR IGNORE INTO execution_dirty_atom SELECT 'broca',run_ref FROM usage_event
    WHERE run_ref IS NOT NULL AND run_ref<>'' AND (runner='broca' OR (runner IS NULL AND producer='broca'));
INSERT OR IGNORE INTO execution_dirty_atom SELECT 'thalamus',turn_id FROM thalamus_payer_call_run;
INSERT OR IGNORE INTO execution_dirty_job SELECT job_kind,job_id FROM job_fact;
"#;

pub(in crate::store) const V90: &str = r#"
CREATE TABLE summary_atom_hour (
    kind INTEGER NOT NULL,
    hour_number INTEGER NOT NULL,
    revision INTEGER NOT NULL DEFAULT 1,
    built_revision INTEGER,
    PRIMARY KEY(kind,hour_number)
) STRICT, WITHOUT ROWID;
CREATE TABLE summary_atom_dirty_hour (
    kind INTEGER NOT NULL,
    hour_number INTEGER NOT NULL,
    PRIMARY KEY(kind,hour_number),
    FOREIGN KEY(kind,hour_number) REFERENCES summary_atom_hour(kind,hour_number)
) STRICT, WITHOUT ROWID;
CREATE INDEX summary_atom_hour_stale ON summary_atom_hour(kind,hour_number)
    WHERE built_revision IS NOT revision;
CREATE TRIGGER summary_atom_hour_insert AFTER INSERT ON summary_atom_hour BEGIN
    INSERT INTO summary_atom_dirty_hour VALUES(NEW.kind,NEW.hour_number) ON CONFLICT DO NOTHING;
END;
CREATE TRIGGER summary_atom_hour_update AFTER UPDATE OF revision ON summary_atom_hour BEGIN
    INSERT INTO summary_atom_dirty_hour VALUES(NEW.kind,NEW.hour_number) ON CONFLICT DO NOTHING;
END;

-- Ledger changes already advance the ordinary revision for event inserts,
-- repricing, adjustments and chargeability transitions. Follow those writes
-- in the same transaction, not ordinary summary publication.
CREATE TRIGGER summary_atom_ledger_insert AFTER INSERT ON summary_hour BEGIN
    INSERT INTO summary_atom_hour(kind,hour_number) VALUES(NEW.kind,NEW.hour_number)
    ON CONFLICT(kind,hour_number) DO UPDATE SET revision=revision+1;
END;
CREATE TRIGGER summary_atom_ledger_update AFTER UPDATE OF revision ON summary_hour BEGIN
    INSERT INTO summary_atom_hour(kind,hour_number) VALUES(NEW.kind,NEW.hour_number)
    ON CONFLICT(kind,hour_number) DO UPDATE SET revision=revision+1;
END;

CREATE TABLE runs_extra (id INTEGER PRIMARY KEY) STRICT;
CREATE TABLE runs_extra_money (
    extra INTEGER NOT NULL REFERENCES runs_extra(id) ON DELETE CASCADE,
    currency TEXT NOT NULL, hi INTEGER NOT NULL, lo INTEGER NOT NULL,
    PRIMARY KEY(extra,currency)
) STRICT, WITHOUT ROWID;
CREATE TABLE runs_extra_quantity (
    extra INTEGER NOT NULL REFERENCES runs_extra(id) ON DELETE CASCADE,
    role TEXT NOT NULL, unit TEXT NOT NULL, hi INTEGER, lo INTEGER, exponent INTEGER,
    unknown INTEGER NOT NULL, PRIMARY KEY(extra,role,unit)
) STRICT, WITHOUT ROWID;
CREATE TABLE runs_extra_weight (
    extra INTEGER NOT NULL REFERENCES runs_extra(id) ON DELETE CASCADE,
    member INTEGER NOT NULL REFERENCES summary_value(value_id),
    hi INTEGER NOT NULL, lo INTEGER NOT NULL CHECK(hi<>0 OR lo<>0),
    PRIMARY KEY(extra,member)
) STRICT, WITHOUT ROWID;

-- The runner-qualified atom is independent of which execution owns it.
-- Keep the figure columns in the order used by report::hourly::runs_storage.
CREATE TABLE summary_atom_cell (
    kind INTEGER NOT NULL,
    hour_number INTEGER NOT NULL,
    atom_id INTEGER NOT NULL REFERENCES execution_local_id(local_id),
    provider INTEGER NOT NULL REFERENCES summary_value(value_id),
    model INTEGER NOT NULL REFERENCES summary_value(value_id),
    calls INTEGER NOT NULL, unpriced INTEGER NOT NULL, pending INTEGER NOT NULL,
    covered INTEGER NOT NULL, usd_nanos INTEGER, other_money INTEGER NOT NULL,
    token_input INTEGER, token_output INTEGER, token_reasoning INTEGER,
    token_cache_read INTEGER, token_cache_write INTEGER, token_cache_5m INTEGER, token_cache_1h INTEGER,
    extra INTEGER REFERENCES runs_extra(id),
    PRIMARY KEY(kind,hour_number,atom_id,provider,model),
    FOREIGN KEY(kind,hour_number) REFERENCES summary_atom_hour(kind,hour_number)
) STRICT, WITHOUT ROWID;
CREATE INDEX summary_atom_cell_atom ON summary_atom_cell(atom_id,kind,hour_number);
CREATE TRIGGER summary_atom_cell_extra_delete AFTER DELETE ON summary_atom_cell
    WHEN OLD.extra IS NOT NULL BEGIN DELETE FROM runs_extra WHERE id=OLD.extra; END;

-- An unlinked Thalamus call has no atom, even if its transcript names a run.
-- As in thalamus_payer_call_run, take the turn only if all claims agree.
-- Seek the call's claims directly so a bounded read does not group all links.
CREATE VIEW execution_call_atom AS
SELECT e.event_key,e.occurred_at_ms,CASE
    WHEN e.runner='thalamus' THEN 'thalamus:' || (
        SELECT min(l.turn_id) FROM thalamus_payer_call_identity i
        CROSS JOIN thalamus_payer_run_link l ON l.attempt_id=i.attempt_id
        WHERE i.event_id=e.event_id HAVING min(l.turn_id)=max(l.turn_id)
    )
    WHEN (e.runner='broca' OR (e.runner IS NULL AND e.producer='broca'))
         AND e.run_ref<>'' THEN 'broca:' || e.run_ref
END AS atom
FROM usage_event e;

-- A link can add an atom or invalidate a prior claim. Bump the revision as
-- well as queuing the hour so a build already in flight cannot publish it.
CREATE TRIGGER summary_atom_payer_link_insert AFTER INSERT ON thalamus_payer_run_link BEGIN
    INSERT INTO summary_atom_hour(kind,hour_number)
        SELECT DISTINCT e.occurred_at_ms IS NULL,
               coalesce(e.occurred_at_ms/3600000-(e.occurred_at_ms%3600000<0),0)
        FROM thalamus_payer_call_identity i
        CROSS JOIN usage_event e ON e.event_id=i.event_id AND e.runner='thalamus'
        WHERE i.attempt_id=NEW.attempt_id
        ON CONFLICT(kind,hour_number) DO UPDATE SET revision=revision+1;
END;

INSERT INTO summary_atom_hour(kind,hour_number)
SELECT occurred_at_ms IS NULL,coalesce(occurred_at_ms/3600000-(occurred_at_ms%3600000<0),0)
FROM usage_event WHERE run_ref<>'' AND (runner='broca' OR (runner IS NULL AND producer='broca'))
UNION
SELECT e.occurred_at_ms IS NULL,coalesce(e.occurred_at_ms/3600000-(e.occurred_at_ms%3600000<0),0)
FROM thalamus_payer_call_run a CROSS JOIN usage_event e ON e.event_key=a.event_key;
"#;

pub(in crate::store) const V91: &str = r#"
-- Valuation follows the atom, not the execution that currently owns it.
-- Calls without an atom keep their individual attribution for Runs filters.
CREATE TABLE valuation_run_cell (
    kind INTEGER NOT NULL,
    hour_number INTEGER NOT NULL,
    owner_id INTEGER NOT NULL REFERENCES execution_local_id(local_id),
    provider INTEGER NOT NULL REFERENCES summary_value(value_id),
    model INTEGER NOT NULL REFERENCES summary_value(value_id),
    attribution INTEGER NOT NULL REFERENCES summary_value(value_id),
    calls INTEGER NOT NULL, unpriced INTEGER NOT NULL, pending INTEGER NOT NULL,
    covered INTEGER NOT NULL, usd_nanos INTEGER, other_money INTEGER NOT NULL,
    token_input INTEGER, token_output INTEGER, token_reasoning INTEGER,
    token_cache_read INTEGER, token_cache_write INTEGER, token_cache_5m INTEGER, token_cache_1h INTEGER,
    extra INTEGER REFERENCES runs_extra(id),
    valued INTEGER NOT NULL, list_hi INTEGER NOT NULL, list_lo INTEGER NOT NULL,
    base_tokens INTEGER NOT NULL, unvalued_measurements INTEGER NOT NULL, unvalued_tokens INTEGER NOT NULL,
    no_rate INTEGER NOT NULL, refused INTEGER NOT NULL, non_usd INTEGER NOT NULL,
    missing_model INTEGER NOT NULL, valuation_error INTEGER NOT NULL, pending_hours INTEGER NOT NULL,
    has_extra_weight INTEGER NOT NULL, zero_weight_members INTEGER REFERENCES summary_value(value_id),
    weight_member INTEGER REFERENCES summary_value(value_id), weight_hi INTEGER, weight_lo INTEGER,
    PRIMARY KEY(kind,hour_number,owner_id,provider,model,attribution),
    FOREIGN KEY(kind,hour_number) REFERENCES valuation_hour(kind,hour_number)
) STRICT, WITHOUT ROWID;
CREATE INDEX valuation_run_cell_owner ON valuation_run_cell(owner_id,kind,hour_number) WHERE owner_id>0;
CREATE INDEX valuation_run_cell_ungrouped ON valuation_run_cell(kind,hour_number,owner_id) WHERE owner_id<0;
CREATE TRIGGER valuation_run_cell_extra_delete AFTER DELETE ON valuation_run_cell
    WHEN OLD.extra IS NOT NULL BEGIN DELETE FROM runs_extra WHERE id=OLD.extra; END;
-- Allocation seeks the same dated hours as the primary key without reading
-- the recorded and unvalued payloads. A zero numerator adds no weight.
CREATE INDEX valuation_fee_weights ON valuation_cell(kind,hour_number,plan_record,list_numerator)
    WHERE kind=0 AND plan_record IS NOT NULL AND list_numerator<>'0';

CREATE TABLE valuation_run_hour (
    kind INTEGER NOT NULL,
    hour_number INTEGER NOT NULL,
    revision INTEGER NOT NULL,
    attribution_revision INTEGER NOT NULL,
    atom_revision INTEGER NOT NULL,
    valued INTEGER NOT NULL,
    PRIMARY KEY(kind,hour_number),
    FOREIGN KEY(kind,hour_number) REFERENCES valuation_hour(kind,hour_number)
) STRICT, WITHOUT ROWID;

CREATE INDEX execution_range_activity ON execution(last_activity_ms,sort_start_ms,started_at_ms,
    first_call_ms,last_call_ms,ended,ended_at_ms,terminal,governing_input,start_source,
    alfonso,project_id,workspace,workload);

-- Ungrouped calls also contribute to Runs figures, so seed this queue from
-- all calls, including hours that do not need a recorded atom partition.
CREATE TABLE valuation_run_dirty_hour (
    kind INTEGER NOT NULL,
    hour_number INTEGER NOT NULL,
    PRIMARY KEY(kind,hour_number)
) STRICT, WITHOUT ROWID;
INSERT INTO valuation_run_dirty_hour
    SELECT DISTINCT occurred_at_ms IS NULL,
        coalesce(occurred_at_ms/3600000-(occurred_at_ms%3600000<0),0)
    FROM usage_event;
CREATE TRIGGER valuation_runs_valuation_insert AFTER INSERT ON valuation_hour BEGIN
    INSERT INTO valuation_run_dirty_hour VALUES(NEW.kind,NEW.hour_number) ON CONFLICT DO NOTHING;
END;
CREATE TRIGGER valuation_runs_valuation_update AFTER UPDATE OF revision ON valuation_hour BEGIN
    INSERT INTO valuation_run_dirty_hour VALUES(NEW.kind,NEW.hour_number) ON CONFLICT DO NOTHING;
END;
CREATE TRIGGER valuation_runs_attribution_update AFTER UPDATE OF revision ON attribution_hour BEGIN
    INSERT INTO valuation_run_dirty_hour VALUES(NEW.kind,NEW.hour_number) ON CONFLICT DO NOTHING;
END;
CREATE TRIGGER valuation_runs_atom_insert AFTER INSERT ON summary_atom_hour BEGIN
    INSERT INTO valuation_run_dirty_hour VALUES(NEW.kind,NEW.hour_number) ON CONFLICT DO NOTHING;
END;
CREATE TRIGGER valuation_runs_atom_update AFTER UPDATE OF revision ON summary_atom_hour BEGIN
    INSERT INTO valuation_run_dirty_hour VALUES(NEW.kind,NEW.hour_number) ON CONFLICT DO NOTHING;
END;
-- Rate invalidations normally find hours by model in summary_cell. A Runs
-- hour built ahead of its summary may contain models not indexed there yet.
CREATE TRIGGER valuation_runs_rates_ahead AFTER UPDATE OF generation ON rate_cache_state BEGIN
    INSERT INTO valuation_run_dirty_hour
        SELECT d.kind,d.hour_number FROM summary_dirty_hour d
        CROSS JOIN valuation_run_hour r USING(kind,hour_number)
        WHERE d.kind=0
        UNION
        SELECT s.kind,s.hour_number FROM summary_hour s
        CROSS JOIN valuation_run_hour r USING(kind,hour_number)
        WHERE s.kind=0 AND (s.built_revision IS NOT s.revision OR s.format_version IS NOT 6)
    ON CONFLICT DO NOTHING;
END;
"#;

pub(in crate::store) const V92: &str = r#"
CREATE TABLE valuation_run_day (
    owner_id INTEGER NOT NULL REFERENCES execution_local_id(local_id),
    attribution INTEGER NOT NULL REFERENCES summary_value(value_id), day INTEGER NOT NULL,
    calls INTEGER NOT NULL, unpriced INTEGER NOT NULL, pending INTEGER NOT NULL,
    covered INTEGER NOT NULL, usd_nanos INTEGER, other_money INTEGER NOT NULL,
    token_input INTEGER, token_output INTEGER, token_reasoning INTEGER,
    token_cache_read INTEGER, token_cache_write INTEGER, token_cache_5m INTEGER, token_cache_1h INTEGER,
    extra INTEGER REFERENCES runs_extra(id),
    valued INTEGER NOT NULL, list_hi INTEGER NOT NULL, list_lo INTEGER NOT NULL,
    base_tokens INTEGER NOT NULL, unvalued_measurements INTEGER NOT NULL, unvalued_tokens INTEGER NOT NULL,
    no_rate INTEGER NOT NULL, refused INTEGER NOT NULL, non_usd INTEGER NOT NULL,
    missing_model INTEGER NOT NULL, valuation_error INTEGER NOT NULL, pending_hours INTEGER NOT NULL,
    has_extra_weight INTEGER NOT NULL, zero_weight_members INTEGER REFERENCES summary_value(value_id),
    weight_member INTEGER REFERENCES summary_value(value_id), weight_hi INTEGER, weight_lo INTEGER,
    PRIMARY KEY(owner_id,attribution,day)
) STRICT, WITHOUT ROWID;
CREATE INDEX valuation_run_day_range ON valuation_run_day(day,owner_id) WHERE owner_id<0;
CREATE TRIGGER valuation_run_day_extra_delete AFTER DELETE ON valuation_run_day
    WHEN OLD.extra IS NOT NULL BEGIN DELETE FROM runs_extra WHERE id=OLD.extra; END;

CREATE TABLE valuation_run_hour_global (
    hour_number INTEGER NOT NULL, owner_id INTEGER NOT NULL REFERENCES execution_local_id(local_id),
    calls INTEGER NOT NULL, unpriced INTEGER NOT NULL, pending INTEGER NOT NULL,
    covered INTEGER NOT NULL, usd_nanos INTEGER, other_money INTEGER NOT NULL,
    token_input INTEGER, token_output INTEGER, token_reasoning INTEGER,
    token_cache_read INTEGER, token_cache_write INTEGER, token_cache_5m INTEGER, token_cache_1h INTEGER,
    extra INTEGER REFERENCES runs_extra(id),
    valued INTEGER NOT NULL, list_hi INTEGER NOT NULL, list_lo INTEGER NOT NULL,
    base_tokens INTEGER NOT NULL, unvalued_measurements INTEGER NOT NULL, unvalued_tokens INTEGER NOT NULL,
    no_rate INTEGER NOT NULL, refused INTEGER NOT NULL, non_usd INTEGER NOT NULL,
    missing_model INTEGER NOT NULL, valuation_error INTEGER NOT NULL, pending_hours INTEGER NOT NULL,
    has_extra_weight INTEGER NOT NULL, zero_weight_members INTEGER REFERENCES summary_value(value_id),
    weight_member INTEGER REFERENCES summary_value(value_id), weight_hi INTEGER, weight_lo INTEGER,
    PRIMARY KEY(hour_number,owner_id)
) STRICT, WITHOUT ROWID;
CREATE TRIGGER valuation_run_hour_global_extra_delete AFTER DELETE ON valuation_run_hour_global
    WHEN OLD.extra IS NOT NULL BEGIN DELETE FROM runs_extra WHERE id=OLD.extra; END;
CREATE INDEX valuation_run_cell_attribution ON valuation_run_cell(owner_id,attribution,kind,hour_number)
    WHERE owner_id<0;

CREATE TABLE valuation_run_day_dirty (
    day INTEGER NOT NULL, owner_id INTEGER NOT NULL, attribution INTEGER NOT NULL,
    revision INTEGER NOT NULL DEFAULT 1,
    PRIMARY KEY(day,owner_id,attribution)
) STRICT, WITHOUT ROWID;

-- Store the UTC day using floor division, including dates before the epoch.
CREATE VIEW valuation_run_cell_day AS SELECT *, hour_number/24-(hour_number%24<0) AS day
    FROM valuation_run_cell WHERE kind=0;

INSERT OR IGNORE INTO valuation_run_day_dirty(day,owner_id,attribution)
    SELECT c.day,a.execution_id,0 FROM valuation_run_cell_day c
    CROSS JOIN execution_atom a ON a.atom_id=c.owner_id;
INSERT OR IGNORE INTO valuation_run_day_dirty(day,owner_id,attribution)
    SELECT day,owner_id,attribution FROM valuation_run_cell_day WHERE owner_id<0;
INSERT OR IGNORE INTO valuation_run_day_dirty(day,owner_id,attribution)
    SELECT day,0,0 FROM valuation_run_cell_day WHERE owner_id>0;
INSERT OR IGNORE INTO valuation_run_day_dirty(day,owner_id,attribution)
    SELECT c.day,k.local_id,0 FROM valuation_run_cell_day c
    CROSS JOIN execution_local_id b ON b.local_id=c.owner_id
    CROSS JOIN execution_local_id k ON (k.kind,k.name)=('sum-'||b.kind,b.name)
    WHERE c.owner_id<0;

-- Regrouping changes only the old and new owners' daily rows. Atom cells and
-- the whole-population day totals do not depend on execution membership.
CREATE TRIGGER valuation_run_day_atom_insert AFTER INSERT ON execution_atom BEGIN
    INSERT INTO valuation_run_day_dirty(day,owner_id,attribution)
    SELECT DISTINCT day,NEW.execution_id,0 FROM valuation_run_cell_day c
    WHERE c.owner_id=NEW.atom_id AND c.owner_id>0
    ON CONFLICT(day,owner_id,attribution) DO UPDATE SET revision=revision+1;
END;
CREATE TRIGGER valuation_run_day_atom_delete AFTER DELETE ON execution_atom BEGIN
    INSERT INTO valuation_run_day_dirty(day,owner_id,attribution)
    SELECT DISTINCT day,OLD.execution_id,0 FROM valuation_run_cell_day c
    WHERE c.owner_id=OLD.atom_id AND c.owner_id>0
    ON CONFLICT(day,owner_id,attribution) DO UPDATE SET revision=revision+1;
END;
CREATE TRIGGER valuation_run_day_atom_update AFTER UPDATE OF execution_id ON execution_atom
WHEN OLD.execution_id IS NOT NEW.execution_id BEGIN
    INSERT INTO valuation_run_day_dirty(day,owner_id,attribution)
    SELECT DISTINCT day,OLD.execution_id,0 FROM valuation_run_cell_day c
    WHERE c.owner_id=OLD.atom_id AND c.owner_id>0
    ON CONFLICT(day,owner_id,attribution) DO UPDATE SET revision=revision+1;
    INSERT INTO valuation_run_day_dirty(day,owner_id,attribution)
    SELECT DISTINCT day,NEW.execution_id,0 FROM valuation_run_cell_day c
    WHERE c.owner_id=NEW.atom_id AND c.owner_id>0
    ON CONFLICT(day,owner_id,attribution) DO UPDATE SET revision=revision+1;
END;

CREATE TABLE runs_figure_state(id INTEGER PRIMARY KEY CHECK(id=1), watermark INTEGER NOT NULL) STRICT;
INSERT INTO runs_figure_state VALUES(1,0);
CREATE TRIGGER runs_figure_summary_new AFTER INSERT ON summary_hour BEGIN
    UPDATE runs_figure_state SET watermark=watermark+1 WHERE id=1;
END;
CREATE TRIGGER runs_figure_summary_changed AFTER UPDATE OF revision,built_revision ON summary_hour BEGIN
    UPDATE runs_figure_state SET watermark=watermark+1 WHERE id=1;
END;
CREATE TRIGGER runs_figure_atom_new AFTER INSERT ON summary_atom_hour BEGIN
    UPDATE runs_figure_state SET watermark=watermark+1 WHERE id=1;
END;
CREATE TRIGGER runs_figure_atom_changed AFTER UPDATE OF revision ON summary_atom_hour BEGIN
    UPDATE runs_figure_state SET watermark=watermark+1 WHERE id=1;
END;
CREATE TRIGGER runs_figure_runs_valued AFTER INSERT ON valuation_run_hour BEGIN
    UPDATE runs_figure_state SET watermark=watermark+1 WHERE id=1;
END;
CREATE TRIGGER runs_figure_valuation_changed AFTER UPDATE OF revision,state ON valuation_hour BEGIN
    UPDATE runs_figure_state SET watermark=watermark+1 WHERE id=1;
END;
CREATE TRIGGER runs_figure_attribution_changed AFTER UPDATE OF revision ON attribution_hour BEGIN
    UPDATE runs_figure_state SET watermark=watermark+1 WHERE id=1;
END;
CREATE TRIGGER runs_figure_plan_changed AFTER UPDATE OF plan_generation,config_generation ON valuation_state BEGIN
    UPDATE runs_figure_state SET watermark=watermark+1 WHERE id=1;
END;
CREATE TRIGGER runs_figure_rate_changed AFTER UPDATE OF generation ON rate_cache_state BEGIN
    UPDATE runs_figure_state SET watermark=watermark+1 WHERE id=1;
END;
"#;

pub(in crate::store) const V93: &str = r#"
-- Keep the opening account for cached plan membership and billing presentation.
-- The credential, not this label, is the ledger key.
ALTER TABLE credential_subscription ADD COLUMN account_alias_at_open TEXT;
CREATE TRIGGER credential_subscription_alias_guard BEFORE UPDATE OF account_alias_at_open
ON credential_subscription WHEN NEW.account_alias_at_open IS NOT OLD.account_alias_at_open
BEGIN SELECT RAISE(ABORT, 'credential_subscription_alias_guard'); END;
CREATE INDEX vault_plan_alias ON vault_plan_history(provider,account_id,credential_id)
    WHERE source<>'config' AND account_id IS NOT NULL;
CREATE UNIQUE INDEX vault_subscription_one_open ON credential_subscription(credential_ref)
    WHERE operator='vault' AND effective_to_ms IS NULL;

-- Old ledger rows do not name their owner. A matching Vault plan must name
-- exactly one credential; do not guess if the evidence is absent or shared.
CREATE TEMP TABLE vault_subscription_transfer (
    provider TEXT NOT NULL, account_ref TEXT NOT NULL, effective_from_ms INTEGER NOT NULL,
    credential_ref TEXT, owners INTEGER NOT NULL CONSTRAINT unique_vault_subscription_owner CHECK(owners=1),
    PRIMARY KEY(provider,account_ref,effective_from_ms)
);
INSERT INTO vault_subscription_transfer
SELECT s.provider,s.account_ref,s.effective_from_ms,MIN(h.credential_id),COUNT(DISTINCT h.credential_id)
FROM account_subscription s
LEFT JOIN vault_plan_history h ON h.provider=s.provider AND h.account_id=s.account_ref
    AND h.plan_key=s.plan_name AND h.source<>'config'
WHERE s.operator='vault'
GROUP BY s.provider,s.account_ref,s.effective_from_ms;

DROP TRIGGER valuation_credential_insert;
INSERT INTO credential_subscription (
    credential_ref,provider,plan_name,recurring_cost_minor,currency,amount_exponent,period,
    effective_from_ms,effective_to_ms,operator,account_alias_at_open
)
SELECT t.credential_ref,s.provider,s.plan_name,s.recurring_cost_minor,s.currency,s.amount_exponent,
    s.period,s.effective_from_ms,s.effective_to_ms,s.operator,s.account_ref
FROM vault_subscription_transfer t JOIN account_subscription s
USING(provider,account_ref,effective_from_ms);
CREATE TRIGGER valuation_credential_insert AFTER INSERT ON credential_subscription BEGIN
    UPDATE valuation_hour SET state='dirty',revision=revision+1 WHERE kind=0
      AND hour_number BETWEEN NEW.effective_from_ms/3600000
        AND COALESCE((NEW.effective_to_ms-1)/3600000,9223372036854775807);
    UPDATE valuation_state SET plan_generation=plan_generation+1 WHERE id=1;
END;

DROP TRIGGER account_subscription_no_delete;
DELETE FROM account_subscription WHERE operator='vault';
CREATE TRIGGER account_subscription_no_delete BEFORE DELETE ON account_subscription
BEGIN SELECT RAISE(ABORT, 'account_subscription_no_delete'); END;
DROP TABLE vault_subscription_transfer;
"#;

pub(in crate::store) const V94: &str = r#"
ALTER TABLE vault_plan_history ADD COLUMN person_id TEXT;

-- Historical observations from before person_id was available used the
-- Vault's person:organization re-stamp. Check the prefix literally (not as a
-- wildcard pattern), and require the old account to precede the new one.
-- Live matching uses only Vault-stated person_id and never reads the ID form.
-- The old account's hand plans must cover the Vault interval from its start
-- to now without a gap; a tier change recorded by hand is two adjoining
-- intervals, so coverage may span several of them.
UPDATE credential_subscription AS v
SET effective_to_ms=v.effective_from_ms+1
WHERE v.operator='vault' AND v.effective_to_ms IS NULL
  AND EXISTS (
    SELECT 1 FROM vault_plan_history h
    WHERE h.credential_id=v.credential_ref AND h.account_id<>''
      AND length(v.account_alias_at_open)>length(h.account_id)+1
      AND substr(v.account_alias_at_open,1,length(h.account_id)+1)=h.account_id||':'
      AND EXISTS (
        SELECT 1 FROM vault_plan_history n
        WHERE n.credential_id=v.credential_ref AND n.account_id=v.account_alias_at_open
          AND n.history_id>h.history_id
      )
      AND EXISTS (
        SELECT 1 FROM account_subscription p
        WHERE p.provider=v.provider AND p.account_ref=h.account_id AND p.operator IS NULL
          AND p.effective_from_ms<=v.effective_from_ms
          AND (p.effective_to_ms IS NULL OR p.effective_to_ms>v.effective_from_ms)
      )
      AND EXISTS (
        SELECT 1 FROM account_subscription q
        WHERE q.provider=v.provider AND q.account_ref=h.account_id AND q.operator IS NULL
          AND q.effective_from_ms<=CAST(unixepoch('subsec')*1000 AS INTEGER)
          AND (q.effective_to_ms IS NULL
               OR q.effective_to_ms>CAST(unixepoch('subsec')*1000 AS INTEGER))
      )
      AND NOT EXISTS (
        SELECT 1 FROM account_subscription g
        WHERE g.provider=v.provider AND g.account_ref=h.account_id AND g.operator IS NULL
          AND g.effective_to_ms>v.effective_from_ms
          AND g.effective_to_ms<=CAST(unixepoch('subsec')*1000 AS INTEGER)
          AND NOT EXISTS (
            SELECT 1 FROM account_subscription c
            WHERE c.provider=v.provider AND c.account_ref=h.account_id AND c.operator IS NULL
              AND c.effective_from_ms=g.effective_to_ms
          )
      )
  );
CREATE TEMP TABLE vault_subscription_repair_count AS SELECT changes() AS closed;
"#;

pub(in crate::store) const V95: &str = r#"
ALTER TABLE execution_atom ADD COLUMN payer_harness TEXT;

-- Rebuild the existing Thalamus atoms through the normal projection drain.
-- Look up Thalamus keys first so the migration does not scan Model Runner atoms.
INSERT OR IGNORE INTO execution_dirty_atom (runner,atom)
    SELECT k.kind,k.name FROM execution_local_id k
    CROSS JOIN execution_atom a ON a.atom_id=k.local_id
    WHERE k.kind='thalamus';
"#;

pub(in crate::store) const V96: &str = r#"
-- Deleting an overflow row checks all four referring tables even when the
-- caller has already removed its own reference. Index only non-null references.
CREATE INDEX summary_atom_cell_extra ON summary_atom_cell(extra) WHERE extra IS NOT NULL;
CREATE INDEX valuation_run_cell_extra ON valuation_run_cell(extra) WHERE extra IS NOT NULL;
CREATE INDEX valuation_run_day_extra ON valuation_run_day(extra) WHERE extra IS NOT NULL;
CREATE INDEX valuation_run_hour_global_extra ON valuation_run_hour_global(extra) WHERE extra IS NOT NULL;
"#;

pub(in crate::store) const V97: &str = r#"
ALTER TABLE budget_increment ADD COLUMN request_terms TEXT;
ALTER TABLE budget_card ADD COLUMN media_context TEXT;
ALTER TABLE budget_event_link ADD COLUMN media_kind TEXT;
ALTER TABLE budget_event_link ADD COLUMN workspace_id TEXT;
CREATE INDEX budget_event_link_media ON budget_event_link(event_id) WHERE media_kind IS NOT NULL;
"#;

pub(in crate::store) const V98: &str = r#"
CREATE TABLE charge_basis_shadow (
    event_key INTEGER PRIMARY KEY REFERENCES usage_event(event_key),
    sign_in_method TEXT NOT NULL CHECK(sign_in_method <> ''),
    producer_basis TEXT NOT NULL CHECK(producer_basis IN ('metered_api','subscription_included','unknown')),
    decided_basis TEXT NOT NULL CHECK(decided_basis IN ('metered_api','subscription_included','unknown')),
    source TEXT NOT NULL CHECK(source IN ('setting','pair','none') OR source LIKE 'plan:%/_%')
) STRICT, WITHOUT ROWID;
CREATE TRIGGER charge_basis_shadow_no_update BEFORE UPDATE ON charge_basis_shadow BEGIN
    SELECT RAISE(ABORT, 'charge_basis_shadow is immutable');
END;
CREATE TRIGGER charge_basis_shadow_no_delete BEFORE DELETE ON charge_basis_shadow BEGIN
    SELECT RAISE(ABORT, 'charge_basis_shadow is immutable');
END;
-- Deny replacement even when SQLite's recursive triggers are disabled.
CREATE TRIGGER charge_basis_shadow_no_replace BEFORE INSERT ON charge_basis_shadow
WHEN EXISTS (SELECT 1 FROM charge_basis_shadow WHERE event_key=NEW.event_key) BEGIN
    SELECT RAISE(ABORT, 'charge_basis_shadow is immutable');
END;
"#;

pub(in crate::store) const V99: &str = r#"
-- Rebuild the table under the new name to widen the source constraint.
CREATE TABLE charge_basis_decision (
    event_key INTEGER PRIMARY KEY REFERENCES usage_event(event_key),
    sign_in_method TEXT NOT NULL CHECK(sign_in_method <> ''),
    producer_basis TEXT NOT NULL CHECK(producer_basis IN ('metered_api','subscription_included','unknown')),
    decided_basis TEXT NOT NULL CHECK(decided_basis IN ('metered_api','subscription_included','unknown')),
    source TEXT NOT NULL CHECK(source IN ('setting','pair','none','producer') OR source LIKE 'plan:%/_%')
) STRICT, WITHOUT ROWID;
INSERT INTO charge_basis_decision(event_key,sign_in_method,producer_basis,decided_basis,source)
    SELECT event_key,sign_in_method,producer_basis,decided_basis,source FROM charge_basis_shadow;
DROP TABLE charge_basis_shadow;
CREATE TRIGGER charge_basis_decision_no_update BEFORE UPDATE ON charge_basis_decision BEGIN
    SELECT RAISE(ABORT, 'charge_basis_decision is immutable');
END;
CREATE TRIGGER charge_basis_decision_no_delete BEFORE DELETE ON charge_basis_decision BEGIN
    SELECT RAISE(ABORT, 'charge_basis_decision is immutable');
END;
-- Deny replacement even when SQLite's recursive triggers are disabled.
CREATE TRIGGER charge_basis_decision_no_replace BEFORE INSERT ON charge_basis_decision
WHEN EXISTS (SELECT 1 FROM charge_basis_decision WHERE event_key=NEW.event_key) BEGIN
    SELECT RAISE(ABORT, 'charge_basis_decision is immutable');
END;
"#;
