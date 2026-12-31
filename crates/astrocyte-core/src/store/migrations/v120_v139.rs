pub(in crate::store) const V120: &str = r#"
CREATE TABLE runs_extra_credit (
    extra INTEGER PRIMARY KEY REFERENCES runs_extra(id) ON DELETE CASCADE,
    calls INTEGER NOT NULL CHECK(calls > 0),
    estimated_calls INTEGER NOT NULL CHECK(estimated_calls BETWEEN 0 AND calls),
    unpriced_calls INTEGER NOT NULL CHECK(unpriced_calls BETWEEN 0 AND calls),
    nanos_hi INTEGER NOT NULL, nanos_lo INTEGER NOT NULL,
    estimated_nanos_hi INTEGER NOT NULL, estimated_nanos_lo INTEGER NOT NULL
) STRICT, WITHOUT ROWID;
"#;

pub(in crate::store) const V121: &str = r#"
-- All chats use one day ending at the newest step, not at the last commit
-- (which may have supplied a late correction to a much earlier step).
CREATE INDEX step_feed_occurred ON step_feed(json_extract(row_json,'$.occurred_at_ms'));
"#;

pub(in crate::store) const V122: &str = r#"
-- Antigravity and Model Runner are managed only. Keep candidate ranges for
-- the detail host read, which checks main payer records and whole attempts.
INSERT INTO step_span
SELECT session,producer,0,occurred_at_ms,occurred_at_ms
FROM usage_event INDEXED BY usage_event_multiplier_scope_time
WHERE producer='thalamus-harness' AND harness='antigravity'
  AND session IS NOT NULL AND occurred_at_ms IS NOT NULL
ON CONFLICT DO UPDATE SET first_ms=min(first_ms,excluded.first_ms),
                          last_ms=max(last_ms,excluded.last_ms)
WHERE excluded.first_ms NOT BETWEEN first_ms AND last_ms;

-- Alternating between the two large tables for every attempt makes the
-- upgrade wait on random reads. Collect at most 131,072 keys at a time,
-- then visit the matching events in rowid order. Skip gaps between batches.
CREATE TEMP TABLE attempt_batch (first_key INTEGER PRIMARY KEY);
CREATE TEMP TRIGGER collect_attempt_batch AFTER INSERT ON attempt_batch BEGIN
    INSERT INTO step_span
    SELECT session,producer,0,occurred_at_ms,occurred_at_ms FROM usage_event NOT INDEXED
    WHERE producer='broca' AND session IS NOT NULL AND occurred_at_ms IS NOT NULL
      AND event_key IN (
          SELECT event_key FROM broca_attempt_detail
          WHERE event_key BETWEEN NEW.first_key AND NEW.first_key+131071
            AND attempt_id IS NOT NULL
      )
    ON CONFLICT DO UPDATE SET first_ms=min(first_ms,excluded.first_ms),
                              last_ms=max(last_ms,excluded.last_ms)
    WHERE excluded.first_ms NOT BETWEEN first_ms AND last_ms;
END;
WITH RECURSIVE batches(first_key) AS (
    SELECT min(event_key) FROM broca_attempt_detail
    UNION ALL
    SELECT (SELECT min(event_key) FROM broca_attempt_detail WHERE event_key>first_key+131071)
    FROM batches WHERE first_key IS NOT NULL
)
INSERT INTO attempt_batch SELECT first_key FROM batches WHERE first_key IS NOT NULL;
DROP TABLE attempt_batch;

-- The ledger event is inserted before its attempt detail. Even split shares
-- are candidates here; the reader determines whether an attempt is whole.
CREATE TRIGGER step_span_broca_attempt AFTER INSERT ON broca_attempt_detail
WHEN NEW.attempt_id IS NOT NULL
BEGIN
    INSERT INTO step_span
    SELECT session,producer,0,occurred_at_ms,occurred_at_ms FROM usage_event
    WHERE event_key=NEW.event_key AND producer='broca'
      AND session IS NOT NULL AND occurred_at_ms IS NOT NULL
    ON CONFLICT DO UPDATE SET first_ms=min(first_ms,excluded.first_ms),
                              last_ms=max(last_ms,excluded.last_ms)
    WHERE excluded.first_ms NOT BETWEEN first_ms AND last_ms;
END;

CREATE TRIGGER step_span_antigravity AFTER INSERT ON usage_event
WHEN NEW.producer='thalamus-harness' AND NEW.harness='antigravity'
 AND NEW.session IS NOT NULL AND NEW.occurred_at_ms IS NOT NULL
BEGIN
    INSERT INTO step_span VALUES (NEW.session,NEW.producer,0,NEW.occurred_at_ms,NEW.occurred_at_ms)
    ON CONFLICT DO UPDATE SET first_ms=min(first_ms,excluded.first_ms),
                              last_ms=max(last_ms,excluded.last_ms)
    WHERE excluded.first_ms NOT BETWEEN first_ms AND last_ms;
END;
"#;

pub(in crate::store) const V123: &str = r#"
ALTER TABLE credential_window_sample ADD COLUMN same_key TEXT;
"#;

// Calls recorded under a sign-in's own name, such as `openai-codex`, now find the
// plan of its vendor. Look once more for a plan for each call that had none, and
// value the hours with such calls again.
pub(in crate::store) const V124: &str = r#"
UPDATE pricing_selection_state SET plan_generation=plan_generation+1 WHERE id=1;
UPDATE valuation_hour SET state='dirty',revision=revision+1
WHERE (kind,hour_number) IN (
    SELECT kind,hour_number FROM summary_cell WHERE provider IN (
        SELECT value_id FROM summary_value WHERE value IN (
            'openai-codex','chatgpt_codex','kimi-coding','kimi-code','kimi-for-coding',
            'xai-oauth','google-antigravity','antigravity','google-gemini-cli')));
"#;

pub(in crate::store) const V125: &str = r#"
ALTER TABLE attribution_hour ADD COLUMN paid_revision INTEGER;
ALTER TABLE attribution_hour ADD COLUMN paid_attribution_revision INTEGER;
CREATE INDEX attribution_paid_stale ON attribution_hour(hour_number)
    WHERE kind=0 AND (paid_revision IS NULL OR paid_attribution_revision IS NOT revision);
CREATE TRIGGER attribution_paid_revision AFTER UPDATE OF revision ON summary_hour
WHEN NEW.kind=0 BEGIN
    UPDATE attribution_hour SET paid_revision=NULL
    WHERE kind=0 AND hour_number=NEW.hour_number AND paid_revision IS NOT NULL;
END;

CREATE TABLE paid_call_cell (
    hour_number INTEGER NOT NULL,
    payer INTEGER NOT NULL REFERENCES summary_value(value_id),
    attribution INTEGER NOT NULL REFERENCES summary_value(value_id),
    provider INTEGER NOT NULL REFERENCES summary_value(value_id),
    model INTEGER NOT NULL REFERENCES summary_value(value_id),
    nanos TEXT NOT NULL,
    PRIMARY KEY(hour_number,payer,attribution,provider,model)
) WITHOUT ROWID;
CREATE TABLE paid_key_usage (
    hour_number INTEGER NOT NULL,
    payer INTEGER NOT NULL REFERENCES summary_value(value_id),
    unit TEXT NOT NULL,
    quantity TEXT NOT NULL,
    PRIMARY KEY(hour_number,payer,unit)
) WITHOUT ROWID;

CREATE TABLE attribution_span (
    span_id INTEGER PRIMARY KEY,
    first_hour INTEGER NOT NULL,
    last_hour INTEGER NOT NULL CHECK(last_hour>=first_hour AND last_hour-first_hour<24),
    built INTEGER NOT NULL CHECK(built IN (0,1)),
    UNIQUE(first_hour,last_hour)
);
CREATE INDEX attribution_span_stale ON attribution_span(first_hour,last_hour) WHERE built=0;
CREATE TABLE attribution_span_cell (
    span_id INTEGER NOT NULL REFERENCES attribution_span(span_id) ON DELETE CASCADE,
    currency INTEGER NOT NULL REFERENCES summary_value(value_id),
    attribution INTEGER NOT NULL REFERENCES summary_value(value_id),
    provider INTEGER NOT NULL REFERENCES summary_value(value_id),
    model INTEGER NOT NULL REFERENCES summary_value(value_id),
    plan_key TEXT NOT NULL CHECK(json_valid(plan_key)),
    plan TEXT NOT NULL,
    plan_account TEXT,
    plan_record TEXT CHECK(plan_record IS NULL OR json_valid(plan_record)),
    recorded TEXT NOT NULL CHECK(json_valid(recorded)),
    list_numerator TEXT NOT NULL,
    unvalued TEXT NOT NULL CHECK(json_valid(unvalued)),
    PRIMARY KEY(span_id,currency,attribution,provider,model,plan_key)
);
CREATE TRIGGER attribution_span_hour_changed AFTER UPDATE OF revision,valuation_revision ON attribution_hour
WHEN NEW.kind=0 BEGIN
    UPDATE attribution_span SET built=0 WHERE built=1
      AND first_hour BETWEEN NEW.hour_number-23 AND NEW.hour_number AND last_hour>=NEW.hour_number;
END;
CREATE TRIGGER attribution_span_hour_inserted AFTER INSERT ON attribution_hour
WHEN NEW.kind=0 BEGIN
    UPDATE attribution_span SET built=0 WHERE built=1
      AND first_hour BETWEEN NEW.hour_number-23 AND NEW.hour_number AND last_hour>=NEW.hour_number;
END;
"#;

pub(in crate::store) const V127: &str = r#"
-- Leave both tables empty. Each turn counts its calls the first time it is renewed.
CREATE TABLE execution_turn_calls (
    turn_id TEXT PRIMARY KEY,
    summary TEXT NOT NULL
) STRICT, WITHOUT ROWID;
CREATE TABLE execution_new_call (
    turn_id TEXT NOT NULL,
    event_id TEXT NOT NULL,
    PRIMARY KEY(turn_id,event_id)
) STRICT, WITHOUT ROWID;

-- Keep the old queue as well as the list of calls. An older reader can drain
-- the queue without reading or removing the list, so always queue the turn
-- even if this turn and event are already on the list.
DROP TRIGGER execution_thalamus_call;
CREATE TRIGGER execution_thalamus_call AFTER INSERT ON usage_event WHEN NEW.runner='thalamus'
BEGIN
    INSERT INTO execution_dirty_atom
        SELECT 'thalamus',l.turn_id FROM thalamus_payer_call_identity i
        CROSS JOIN thalamus_payer_run_link l ON l.attempt_id=i.attempt_id WHERE i.event_id=NEW.event_id
        ON CONFLICT DO NOTHING;
    INSERT INTO execution_new_call
        SELECT l.turn_id,NEW.event_id FROM thalamus_payer_call_identity i
        CROSS JOIN thalamus_payer_run_link l ON l.attempt_id=i.attempt_id WHERE i.event_id=NEW.event_id
        ON CONFLICT DO NOTHING;
END;

-- A new claim can remove a call from every turn that claimed it before.
DROP TRIGGER execution_payer_link;
CREATE TRIGGER execution_payer_link AFTER INSERT ON thalamus_payer_run_link BEGIN
    INSERT INTO execution_dirty_atom
        SELECT 'thalamus',l.turn_id FROM thalamus_payer_call_identity i
        CROSS JOIN usage_event e ON e.event_id=i.event_id AND e.runner='thalamus'
        CROSS JOIN thalamus_payer_call_identity other ON other.event_id=i.event_id
        CROSS JOIN thalamus_payer_run_link l ON l.attempt_id=other.attempt_id
        WHERE i.attempt_id=NEW.attempt_id
        ON CONFLICT DO NOTHING;
    INSERT INTO execution_new_call
        SELECT l.turn_id,i.event_id FROM thalamus_payer_call_identity i
        CROSS JOIN usage_event e ON e.event_id=i.event_id AND e.runner='thalamus'
        CROSS JOIN thalamus_payer_call_identity other ON other.event_id=i.event_id
        CROSS JOIN thalamus_payer_run_link l ON l.attempt_id=other.attempt_id
        WHERE i.attempt_id=NEW.attempt_id
        ON CONFLICT DO NOTHING;
END;
"#;

pub(in crate::store) const V128: &str = r#"
CREATE TABLE quota_hour (
    credential INTEGER NOT NULL CHECK(credential IN (0,1)),
    provider TEXT NOT NULL,
    identity TEXT NOT NULL,
    pool_key TEXT NOT NULL,
    hour INTEGER NOT NULL,
    horizon_in INTEGER,
    previous_in INTEGER,
    samples INTEGER NOT NULL,
    max_percent INTEGER,
    last_ms INTEGER,
    window_minutes INTEGER,
    resets BLOB,
    same_key TEXT,
    horizon_out INTEGER,
    previous_out INTEGER,
    PRIMARY KEY(credential,provider,identity,pool_key,hour)
) STRICT, WITHOUT ROWID;

CREATE TABLE quota_hour_cursor (
    credential INTEGER NOT NULL CHECK(credential IN (0,1)),
    provider TEXT NOT NULL,
    identity TEXT NOT NULL,
    pool_key TEXT NOT NULL,
    next_hour INTEGER NOT NULL,
    PRIMARY KEY(credential,provider,identity,pool_key)
) STRICT, WITHOUT ROWID;

-- SQLite division truncates toward zero. Subtract one for a negative remainder
-- so the key is the UTC hour even before the epoch.
CREATE TRIGGER quota_hour_account_insert AFTER INSERT ON window_sample BEGIN
    DELETE FROM quota_hour WHERE credential=0 AND provider=NEW.provider AND identity=NEW.account_ref
        AND pool_key=NEW.pool_key AND hour=NEW.fetched_at_instant / 3600000000000
            - (NEW.fetched_at_instant % 3600000000000 < 0);
END;
CREATE TRIGGER quota_hour_account_delete AFTER DELETE ON window_sample BEGIN
    DELETE FROM quota_hour WHERE credential=0 AND provider=OLD.provider AND identity=OLD.account_ref
        AND pool_key=OLD.pool_key AND hour=OLD.fetched_at_instant / 3600000000000
            - (OLD.fetched_at_instant % 3600000000000 < 0);
END;
CREATE TRIGGER quota_hour_credential_insert AFTER INSERT ON credential_window_sample BEGIN
    DELETE FROM quota_hour WHERE credential=1 AND provider=NEW.provider AND identity=NEW.credential_ref
        AND pool_key=NEW.pool_key AND hour=NEW.fetched_at_instant / 3600000000000
            - (NEW.fetched_at_instant % 3600000000000 < 0);
END;
CREATE TRIGGER quota_hour_credential_delete AFTER DELETE ON credential_window_sample BEGIN
    DELETE FROM quota_hour WHERE credential=1 AND provider=OLD.provider AND identity=OLD.credential_ref
        AND pool_key=OLD.pool_key AND hour=OLD.fetched_at_instant / 3600000000000
            - (OLD.fetched_at_instant % 3600000000000 < 0);
END;
"#;

pub(in crate::store) const V126: &str = r#"
DROP TRIGGER attribution_span_hour_changed;
DROP TRIGGER attribution_span_hour_inserted;
DROP INDEX attribution_span_stale;
ALTER TABLE attribution_span RENAME TO attribution_span_v125;
ALTER TABLE attribution_span_cell RENAME TO attribution_span_cell_v125;
ALTER TABLE paid_call_cell RENAME TO paid_call_cell_v125;
ALTER TABLE paid_key_usage RENAME TO paid_key_usage_v125;
-- Null denotes the whole-hour layout of every existing paid completion mark.
ALTER TABLE attribution_hour ADD COLUMN paid_parts TEXT CHECK(paid_parts IS NULL OR json_valid(paid_parts));
CREATE INDEX attribution_paid_split ON attribution_hour(hour_number) WHERE kind=0 AND paid_parts IS NOT NULL;

CREATE TABLE paid_call_cell (
    from_ms INTEGER NOT NULL,
    to_ms INTEGER NOT NULL CHECK(to_ms>from_ms),
    payer INTEGER NOT NULL REFERENCES summary_value(value_id),
    attribution INTEGER NOT NULL REFERENCES summary_value(value_id),
    provider INTEGER NOT NULL REFERENCES summary_value(value_id),
    model INTEGER NOT NULL REFERENCES summary_value(value_id),
    nanos TEXT NOT NULL,
    PRIMARY KEY(from_ms,payer,attribution,provider,model)
) WITHOUT ROWID;
CREATE TABLE paid_key_usage (
    from_ms INTEGER NOT NULL,
    to_ms INTEGER NOT NULL CHECK(to_ms>from_ms),
    payer INTEGER NOT NULL REFERENCES summary_value(value_id),
    unit TEXT NOT NULL,
    quantity TEXT NOT NULL,
    PRIMARY KEY(from_ms,payer,unit)
) WITHOUT ROWID;

CREATE TABLE attribution_span (
    span_id INTEGER PRIMARY KEY,
    first_hour INTEGER NOT NULL,
    last_hour INTEGER NOT NULL CHECK(last_hour>=first_hour AND last_hour-first_hour<24),
    from_ms INTEGER NOT NULL,
    to_ms INTEGER NOT NULL CHECK(to_ms>from_ms),
    built INTEGER NOT NULL CHECK(built IN (0,1)),
    UNIQUE(from_ms,to_ms)
);
CREATE INDEX attribution_span_hours ON attribution_span(first_hour,last_hour);
CREATE INDEX attribution_span_stale ON attribution_span(from_ms,to_ms) WHERE built=0;
CREATE TABLE attribution_span_cell (
    span_id INTEGER NOT NULL REFERENCES attribution_span(span_id) ON DELETE CASCADE,
    currency INTEGER NOT NULL REFERENCES summary_value(value_id),
    attribution INTEGER NOT NULL REFERENCES summary_value(value_id),
    provider INTEGER NOT NULL REFERENCES summary_value(value_id),
    model INTEGER NOT NULL REFERENCES summary_value(value_id),
    plan_key TEXT NOT NULL CHECK(json_valid(plan_key)),
    plan TEXT NOT NULL,
    plan_account TEXT,
    plan_record TEXT CHECK(plan_record IS NULL OR json_valid(plan_record)),
    recorded TEXT NOT NULL CHECK(json_valid(recorded)),
    list_numerator TEXT NOT NULL,
    unvalued TEXT NOT NULL CHECK(json_valid(unvalued)),
    PRIMARY KEY(span_id,currency,attribution,provider,model,plan_key)
);

INSERT INTO paid_call_cell(from_ms,to_ms,payer,attribution,provider,model,nanos)
    SELECT hour_number*3600000,(hour_number+1)*3600000,payer,attribution,provider,model,nanos
    FROM paid_call_cell_v125;
INSERT INTO paid_key_usage(from_ms,to_ms,payer,unit,quantity)
    SELECT hour_number*3600000,(hour_number+1)*3600000,payer,unit,quantity
    FROM paid_key_usage_v125;
INSERT INTO attribution_span(span_id,first_hour,last_hour,from_ms,to_ms,built)
    SELECT span_id,first_hour,last_hour,first_hour*3600000,(last_hour+1)*3600000,built
    FROM attribution_span_v125;
INSERT INTO attribution_span_cell(
    span_id,currency,attribution,provider,model,plan_key,plan,plan_account,plan_record,recorded,list_numerator,unvalued
)
    SELECT span_id,currency,attribution,provider,model,plan_key,plan,plan_account,plan_record,recorded,list_numerator,unvalued
    FROM attribution_span_cell_v125;

DROP TABLE attribution_span_cell_v125;
DROP TABLE attribution_span_v125;
DROP TABLE paid_call_cell_v125;
DROP TABLE paid_key_usage_v125;

CREATE TRIGGER attribution_span_hour_changed AFTER UPDATE OF revision,valuation_revision ON attribution_hour
WHEN NEW.kind=0 BEGIN
    UPDATE attribution_span SET built=0 WHERE built=1
      AND first_hour BETWEEN NEW.hour_number-23 AND NEW.hour_number AND last_hour>=NEW.hour_number;
END;
CREATE TRIGGER attribution_span_hour_inserted AFTER INSERT ON attribution_hour
WHEN NEW.kind=0 BEGIN
    UPDATE attribution_span SET built=0 WHERE built=1
      AND first_hour BETWEEN NEW.hour_number-23 AND NEW.hour_number AND last_hour>=NEW.hour_number;
END;
"#;

pub(in crate::store) const V129: &str = r#"
CREATE TABLE valuation_span_cell (
    span_id INTEGER NOT NULL REFERENCES attribution_span(span_id) ON DELETE CASCADE,
    currency INTEGER NOT NULL REFERENCES summary_value(value_id),
    provider INTEGER NOT NULL REFERENCES summary_value(value_id),
    model INTEGER NOT NULL REFERENCES summary_value(value_id),
    cell_key TEXT NOT NULL CHECK(json_valid(cell_key)),
    recorded TEXT NOT NULL CHECK(json_valid(recorded)),
    list_numerator TEXT NOT NULL,
    unvalued TEXT NOT NULL CHECK(json_valid(unvalued)),
    PRIMARY KEY(span_id,currency,provider,model,cell_key)
);
UPDATE attribution_span SET built=0 WHERE built=1;
"#;

pub(in crate::store) const V130: &str = r#"
ALTER TABLE valuation_run_hour ADD COLUMN paid_built INTEGER NOT NULL DEFAULT 0;
CREATE TABLE valuation_run_paid_cell (
    hour_number INTEGER NOT NULL,
    owner_id INTEGER NOT NULL REFERENCES execution_local_id(local_id),
    attribution INTEGER NOT NULL REFERENCES summary_value(value_id),
    payer INTEGER NOT NULL REFERENCES summary_value(value_id),
    nanos TEXT NOT NULL,
    PRIMARY KEY(hour_number,owner_id,attribution,payer)
) STRICT, WITHOUT ROWID;
CREATE INDEX valuation_run_paid_payer ON valuation_run_paid_cell(payer,hour_number);
"#;
