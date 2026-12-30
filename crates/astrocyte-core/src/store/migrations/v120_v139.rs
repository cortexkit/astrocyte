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
"#;
