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

pub(in crate::store) const V102: &str = r#"
-- SQLite cannot widen a CHECK in place. Copy the decisions without translating
-- their sources so historical evidence keeps the labels it was recorded with.
ALTER TABLE charge_basis_decision RENAME TO charge_basis_decision_v101;
CREATE TABLE charge_basis_decision (
    event_key INTEGER PRIMARY KEY REFERENCES usage_event(event_key),
    sign_in_method TEXT NOT NULL CHECK(sign_in_method <> ''),
    producer_basis TEXT NOT NULL CHECK(producer_basis IN ('metered_api','subscription_included','unknown')),
    decided_basis TEXT NOT NULL CHECK(decided_basis IN ('metered_api','subscription_included','unknown')),
    source TEXT NOT NULL CHECK(source IN ('setting','pair','none','producer','vault:override','vault:plan','vault:method','vault:unknown','catalog:pair') OR source LIKE 'plan:%/_%' OR source LIKE 'catalog:plan:%/_%')
) STRICT, WITHOUT ROWID;
INSERT INTO charge_basis_decision(event_key,sign_in_method,producer_basis,decided_basis,source)
    SELECT event_key,sign_in_method,producer_basis,decided_basis,source FROM charge_basis_decision_v101;
DROP TABLE charge_basis_decision_v101;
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

pub(in crate::store) const V103: &str = r#"
-- The Credential Vault's answers from its last applied listing, one row per
-- credential. A copy, not ledger evidence: each applied listing replaces every
-- row, so a restart can decide new calls before the vault answers again.
CREATE TABLE vault_charge_basis_cache (
    credential_id TEXT PRIMARY KEY,
    charge_basis TEXT NOT NULL CHECK(charge_basis IN ('metered_api','subscription_included')),
    charge_basis_source TEXT CHECK(charge_basis_source IN ('override','plan','method'))
) STRICT, WITHOUT ROWID;
"#;

pub(in crate::store) const V104: &str = r#"
ALTER TABLE vault_charge_basis_cache ADD COLUMN charge_allowance TEXT;
ALTER TABLE budget_increment ADD COLUMN allowance_grant TEXT;
ALTER TABLE budget_hold ADD COLUMN allowance_epoch INTEGER;
"#;

pub(in crate::store) const V105: &str = r#"
CREATE TABLE vault_allowance_history (
    credential_id TEXT NOT NULL,
    effective_month TEXT NOT NULL,
    amount TEXT,
    unit TEXT,
    recorded_at_ms INTEGER NOT NULL CHECK(recorded_at_ms>=0),
    CHECK((amount IS NULL) = (unit IS NULL))
) STRICT;
CREATE INDEX vault_allowance_by_month ON vault_allowance_history(credential_id,effective_month DESC,recorded_at_ms DESC);
-- The cache kept the first month, not the timestamp of that listing.
INSERT INTO vault_allowance_history(credential_id,effective_month,amount,unit,recorded_at_ms)
    SELECT credential_id,allowance->>'$.first_seen_month',allowance->>'$.setting.amount',allowance->>'$.setting.unit',0
    FROM (SELECT credential_id,CASE WHEN json_valid(charge_allowance) THEN charge_allowance END AS allowance
          FROM vault_charge_basis_cache WHERE charge_basis='metered_api')
    WHERE json_type(allowance,'$.first_seen_month')='text'
      AND allowance->>'$.first_seen_month' GLOB '[0-9][0-9][0-9][0-9]-[0-9][0-9]'
      AND substr(allowance->>'$.first_seen_month',6,2) BETWEEN '01' AND '12'
      AND json_type(allowance,'$.setting.amount')='text'
      AND json_type(allowance,'$.setting.unit')='text';
CREATE TRIGGER vault_allowance_history_no_update BEFORE UPDATE ON vault_allowance_history BEGIN
    SELECT RAISE(ABORT, 'vault_allowance_history is immutable');
END;
CREATE TRIGGER vault_allowance_history_no_delete BEFORE DELETE ON vault_allowance_history BEGIN
    SELECT RAISE(ABORT, 'vault_allowance_history is immutable');
END;
CREATE TRIGGER vault_allowance_history_no_replace BEFORE INSERT ON vault_allowance_history
WHEN EXISTS (SELECT 1 FROM vault_allowance_history WHERE rowid=NEW.rowid) BEGIN
    SELECT RAISE(ABORT, 'vault_allowance_history is immutable');
END;
"#;

pub(in crate::store) const V106: &str = r#"
-- SQLite cannot widen a CHECK in place. Copy the decisions unchanged to admit
-- the sources that mark a decision as deferred: the Model Catalog's trust is
-- withdrawn, cannot be checked, or has changed and the answers have not been
-- read again.
ALTER TABLE charge_basis_decision RENAME TO charge_basis_decision_v105;
CREATE TABLE charge_basis_decision (
    event_key INTEGER PRIMARY KEY REFERENCES usage_event(event_key),
    sign_in_method TEXT NOT NULL CHECK(sign_in_method <> ''),
    producer_basis TEXT NOT NULL CHECK(producer_basis IN ('metered_api','subscription_included','unknown')),
    decided_basis TEXT NOT NULL CHECK(decided_basis IN ('metered_api','subscription_included','unknown')),
    source TEXT NOT NULL CHECK(source IN ('setting','pair','none','producer','vault:override','vault:plan','vault:method','vault:unknown','catalog:pair','catalog_withdrawn','catalog_trust_unreadable','catalog_trust_changed') OR source LIKE 'plan:%/_%' OR source LIKE 'catalog:plan:%/_%')
) STRICT, WITHOUT ROWID;
INSERT INTO charge_basis_decision(event_key,sign_in_method,producer_basis,decided_basis,source)
    SELECT event_key,sign_in_method,producer_basis,decided_basis,source FROM charge_basis_decision_v105;
DROP TABLE charge_basis_decision_v105;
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
-- Work queue, not evidence: the deferred calls that still need a decision. The
-- immutable decision row keeps the fact that the call was deferred.
CREATE TABLE charge_basis_deferred (
    event_key INTEGER PRIMARY KEY REFERENCES usage_event(event_key) ON DELETE RESTRICT,
    -- Whether the Model Catalog's rules may judge this call's sign-in method.
    catalog_judges INTEGER NOT NULL CHECK(catalog_judges IN (0,1))
) STRICT, WITHOUT ROWID;
-- The Model Catalog trust id that every cached catalog copy was read under.
-- NULL means the copies were read from a catalog that served no trust ids.
-- last_state is the last state the catalog reported. After a withdrawal only a
-- verified state may release the hold, so a restart must not forget it.
CREATE TABLE catalog_trust_state (
    id INTEGER PRIMARY KEY CHECK(id=1),
    held_id TEXT CHECK(length(held_id)=32),
    last_state TEXT CHECK(last_state IN ('verified','withdrawn','first_release_pending'))
) STRICT, WITHOUT ROWID;
INSERT INTO catalog_trust_state(id) VALUES(1);
-- A saved vault answer that the vault derived from the catalog in an earlier
-- trust period. It no longer decides calls, but the row stays: it also holds
-- the person's allowance setting.
ALTER TABLE vault_charge_basis_cache ADD COLUMN retired INTEGER NOT NULL DEFAULT 0 CHECK(retired IN (0,1));
"#;

pub(in crate::store) const V107: &str = r#"
-- Several people can be signed in to one ChatGPT workspace, each with an
-- allowance of their own. While quota arrives per person, readings are stored
-- here instead of in window_sample, whose rows always mean the account as a
-- whole. The two histories are never joined: the merged row showed whichever
-- person's reading was newer.
CREATE TABLE person_window_sample (
    provider           TEXT NOT NULL CHECK(length(provider)>0),
    account_ref        TEXT NOT NULL CHECK(length(account_ref)>0),
    person_id          TEXT NOT NULL CHECK(length(person_id)>0),
    api_provider       TEXT,
    pool_key           TEXT NOT NULL,
    fetched_at_instant INTEGER NOT NULL,
    used_percent       REAL NOT NULL CHECK(used_percent BETWEEN 0 AND 100),
    raw_used_percent   REAL,
    resets_at          TEXT,
    window_minutes     INTEGER,
    source             TEXT,
    model_scope        TEXT CHECK (model_scope IN ('all','subset')),
    PRIMARY KEY(provider,account_ref,person_id,pool_key,fetched_at_instant)
);
-- Finds where the account's readings changed between whole and per person.
CREATE INDEX person_window_sample_by_time
    ON person_window_sample(provider,account_ref,pool_key,fetched_at_instant);
CREATE TRIGGER person_window_sample_no_update BEFORE UPDATE ON person_window_sample
BEGIN SELECT RAISE(ABORT, 'person_window_sample is append-only'); END;

-- The person joins the key of the two retention tables, so two people of one
-- account keep separate periods and cursors. SQLite can't change a primary
-- key in place: drop everything that names the tables, then copy them.
DROP TRIGGER window_sample_reset_period;
DROP TRIGGER credential_window_sample_reset_period;
DROP TRIGGER window_sample_guard_delete;
DROP TRIGGER credential_window_sample_guard_delete;
DROP TRIGGER quota_reset_period_no_delete;
DROP TRIGGER quota_reset_period_guard_update;
DROP TRIGGER quota_reset_period_insert_once;
DROP INDEX quota_reset_period_first_fetched;
DROP VIEW quota_reset_samples;

ALTER TABLE quota_reset_period RENAME TO quota_reset_period_v106;
CREATE TABLE quota_reset_period (
    credential INTEGER NOT NULL CHECK(credential IN (0,1)),
    provider TEXT NOT NULL,
    identity TEXT NOT NULL,
    pool_key TEXT NOT NULL,
    reset_ms INTEGER NOT NULL,
    first_fetched INTEGER NOT NULL,
    -- Empty for a whole account or a credential.
    person_id TEXT NOT NULL DEFAULT '' CHECK(credential=0 OR person_id=''),
    PRIMARY KEY(credential,provider,identity,person_id,pool_key,reset_ms)
) STRICT, WITHOUT ROWID;
INSERT INTO quota_reset_period(credential,provider,identity,pool_key,reset_ms,first_fetched)
    SELECT credential,provider,identity,pool_key,reset_ms,first_fetched FROM quota_reset_period_v106
    ORDER BY credential,provider,identity,pool_key,reset_ms;
DROP TABLE quota_reset_period_v106;
CREATE INDEX quota_reset_period_first_fetched
    ON quota_reset_period(credential,provider,identity,person_id,pool_key,first_fetched);

ALTER TABLE quota_retention_cursor RENAME TO quota_retention_cursor_v106;
CREATE TABLE quota_retention_cursor (
    credential INTEGER NOT NULL CHECK(credential IN (0,1)),
    provider TEXT NOT NULL,
    identity TEXT NOT NULL,
    pool_key TEXT NOT NULL,
    thinned_before INTEGER NOT NULL,
    person_id TEXT NOT NULL DEFAULT '' CHECK(credential=0 OR person_id=''),
    PRIMARY KEY(credential,provider,identity,person_id,pool_key)
) STRICT, WITHOUT ROWID;
INSERT INTO quota_retention_cursor(credential,provider,identity,pool_key,thinned_before)
    SELECT credential,provider,identity,pool_key,thinned_before FROM quota_retention_cursor_v106;
DROP TABLE quota_retention_cursor_v106;

-- Use the same normalization for the reader and the insert triggers.
-- SQLite's date functions do not accept the entire RFC 3339 offset range.
-- The empty person is cast because SQLite only passes a condition on to the
-- three tables, and so uses their keys, when the column has one type in all.
CREATE VIEW quota_reset_samples AS
WITH raw(credential,provider,identity,person_id,pool_key,fetched_at_instant,reset) AS (
    SELECT 0,provider,account_ref,CAST('' AS TEXT),pool_key,fetched_at_instant,resets_at FROM window_sample
    UNION ALL
    SELECT 1,provider,credential_ref,CAST('' AS TEXT),pool_key,fetched_at_instant,resets_at FROM credential_window_sample
    UNION ALL
    SELECT 0,provider,account_ref,person_id,pool_key,fetched_at_instant,resets_at FROM person_window_sample
), parts AS (
    SELECT *, CASE WHEN upper(substr(reset,-1))='Z' THEN 'Z' ELSE substr(reset,-6) END AS zone,
        substr(reset,20,length(reset)-19-CASE WHEN upper(substr(reset,-1))='Z' THEN 1 ELSE 6 END) AS fraction,
        substr(reset,18,2) AS second
    FROM raw
)
SELECT credential,provider,identity,person_id,pool_key,fetched_at_instant,
    CASE WHEN length(reset)>=20 AND substr(reset,1,19) GLOB '[0-9][0-9][0-9][0-9]-[0-9][0-9]-[0-9][0-9][Tt ][0-9][0-9]:[0-9][0-9]:[0-9][0-9]'
          AND date(substr(reset,1,10),'+0 days')=substr(reset,1,10)
          AND substr(reset,12,2)<='23' AND substr(reset,15,2)<='59' AND second<='60'
          AND (zone='Z' OR (length(reset)>=25 AND zone GLOB '[+-][0-9][0-9]:[0-9][0-9]' AND substr(zone,2,2)<='23' AND substr(zone,5,2)<='59'))
          AND (fraction='' OR (substr(fraction,1,1)='.' AND length(fraction)>1 AND substr(fraction,2) NOT GLOB '*[^0-9]*'))
         THEN unixepoch(substr(reset,1,10)||'T'||substr(reset,12,6)||min(second,'59')||'Z')*1000
            + CASE WHEN second='60' THEN 1000 ELSE 0 END
            + CAST(substr(substr(fraction,2)||'000',1,3) AS INTEGER)
            - CASE WHEN zone='Z' THEN 0 ELSE
                (CASE WHEN substr(zone,1,1)='-' THEN -1 ELSE 1 END)
                * (CAST(substr(zone,2,2) AS INTEGER)*60 + CAST(substr(zone,5,2) AS INTEGER))*60000 END
    END AS reset_ms
FROM parts;

CREATE TRIGGER quota_reset_period_no_delete BEFORE DELETE ON quota_reset_period
BEGIN SELECT RAISE(ABORT,'quota_reset_period_no_delete'); END;
CREATE TRIGGER quota_reset_period_guard_update BEFORE UPDATE ON quota_reset_period
WHEN NEW.credential IS NOT OLD.credential OR NEW.provider IS NOT OLD.provider
    OR NEW.identity IS NOT OLD.identity OR NEW.person_id IS NOT OLD.person_id
    OR NEW.pool_key IS NOT OLD.pool_key
    OR NEW.reset_ms IS NOT OLD.reset_ms OR NEW.first_fetched>OLD.first_fetched
BEGIN SELECT RAISE(ABORT,'quota_reset_period_guard_update'); END;
-- Insert through a view: update or insert explicitly, so a direct duplicate
-- insert (including INSERT OR REPLACE) cannot evade the guard.
CREATE TRIGGER quota_reset_period_insert_once BEFORE INSERT ON quota_reset_period
WHEN EXISTS (SELECT 1 FROM quota_reset_period WHERE credential=NEW.credential
    AND provider=NEW.provider AND identity=NEW.identity AND person_id=NEW.person_id
    AND pool_key=NEW.pool_key AND reset_ms=NEW.reset_ms)
BEGIN SELECT RAISE(ABORT,'quota_reset_period_insert_once'); END;

CREATE TRIGGER window_sample_reset_period AFTER INSERT ON window_sample BEGIN
    UPDATE quota_reset_period SET first_fetched=NEW.fetched_at_instant
    WHERE credential=0 AND provider=NEW.provider AND identity=NEW.account_ref AND person_id='' AND pool_key=NEW.pool_key
      AND reset_ms=(SELECT reset_ms FROM quota_reset_samples WHERE credential=0 AND provider=NEW.provider
        AND identity=NEW.account_ref AND person_id='' AND pool_key=NEW.pool_key AND fetched_at_instant=NEW.fetched_at_instant)
      AND first_fetched>NEW.fetched_at_instant;
    INSERT INTO quota_reset_period(credential,provider,identity,person_id,pool_key,reset_ms,first_fetched)
    SELECT s.credential,s.provider,s.identity,s.person_id,s.pool_key,s.reset_ms,s.fetched_at_instant
    FROM quota_reset_samples s WHERE s.credential=0 AND s.provider=NEW.provider AND s.identity=NEW.account_ref AND s.person_id=''
      AND s.pool_key=NEW.pool_key AND s.fetched_at_instant=NEW.fetched_at_instant AND s.reset_ms IS NOT NULL
      AND NOT EXISTS (SELECT 1 FROM quota_reset_period p WHERE p.credential=s.credential AND p.provider=s.provider
        AND p.identity=s.identity AND p.person_id=s.person_id AND p.pool_key=s.pool_key AND p.reset_ms=s.reset_ms);
END;
CREATE TRIGGER credential_window_sample_reset_period AFTER INSERT ON credential_window_sample BEGIN
    UPDATE quota_reset_period SET first_fetched=NEW.fetched_at_instant
    WHERE credential=1 AND provider=NEW.provider AND identity=NEW.credential_ref AND person_id='' AND pool_key=NEW.pool_key
      AND reset_ms=(SELECT reset_ms FROM quota_reset_samples WHERE credential=1 AND provider=NEW.provider
        AND identity=NEW.credential_ref AND person_id='' AND pool_key=NEW.pool_key AND fetched_at_instant=NEW.fetched_at_instant)
      AND first_fetched>NEW.fetched_at_instant;
    INSERT INTO quota_reset_period(credential,provider,identity,person_id,pool_key,reset_ms,first_fetched)
    SELECT s.credential,s.provider,s.identity,s.person_id,s.pool_key,s.reset_ms,s.fetched_at_instant
    FROM quota_reset_samples s WHERE s.credential=1 AND s.provider=NEW.provider AND s.identity=NEW.credential_ref AND s.person_id=''
      AND s.pool_key=NEW.pool_key AND s.fetched_at_instant=NEW.fetched_at_instant AND s.reset_ms IS NOT NULL
      AND NOT EXISTS (SELECT 1 FROM quota_reset_period p WHERE p.credential=s.credential AND p.provider=s.provider
        AND p.identity=s.identity AND p.person_id=s.person_id AND p.pool_key=s.pool_key AND p.reset_ms=s.reset_ms);
END;
CREATE TRIGGER person_window_sample_reset_period AFTER INSERT ON person_window_sample BEGIN
    UPDATE quota_reset_period SET first_fetched=NEW.fetched_at_instant
    WHERE credential=0 AND provider=NEW.provider AND identity=NEW.account_ref AND person_id=NEW.person_id AND pool_key=NEW.pool_key
      AND reset_ms=(SELECT reset_ms FROM quota_reset_samples WHERE credential=0 AND provider=NEW.provider
        AND identity=NEW.account_ref AND person_id=NEW.person_id AND pool_key=NEW.pool_key AND fetched_at_instant=NEW.fetched_at_instant)
      AND first_fetched>NEW.fetched_at_instant;
    INSERT INTO quota_reset_period(credential,provider,identity,person_id,pool_key,reset_ms,first_fetched)
    SELECT s.credential,s.provider,s.identity,s.person_id,s.pool_key,s.reset_ms,s.fetched_at_instant
    FROM quota_reset_samples s WHERE s.credential=0 AND s.provider=NEW.provider AND s.identity=NEW.account_ref AND s.person_id=NEW.person_id
      AND s.pool_key=NEW.pool_key AND s.fetched_at_instant=NEW.fetched_at_instant AND s.reset_ms IS NOT NULL
      AND NOT EXISTS (SELECT 1 FROM quota_reset_period p WHERE p.credential=s.credential AND p.provider=s.provider
        AND p.identity=s.identity AND p.person_id=s.person_id AND p.pool_key=s.pool_key AND p.reset_ms=s.reset_ms);
END;

CREATE TRIGGER window_sample_guard_delete BEFORE DELETE ON window_sample
WHEN OLD.fetched_at_instant >= (CAST(round(unixepoch('subsec')*1000) AS INTEGER)-2592000000)*1000000
 OR EXISTS (SELECT 1 FROM quota_reset_period
            WHERE credential=0 AND provider=OLD.provider AND identity=OLD.account_ref AND person_id=''
              AND pool_key=OLD.pool_key AND first_fetched=OLD.fetched_at_instant)
BEGIN SELECT RAISE(ABORT,'window_sample retention protects recent and period-first readings'); END;
CREATE TRIGGER credential_window_sample_guard_delete BEFORE DELETE ON credential_window_sample
WHEN OLD.fetched_at_instant >= (CAST(round(unixepoch('subsec')*1000) AS INTEGER)-2592000000)*1000000
 OR EXISTS (SELECT 1 FROM quota_reset_period
            WHERE credential=1 AND provider=OLD.provider AND identity=OLD.credential_ref AND person_id=''
              AND pool_key=OLD.pool_key AND first_fetched=OLD.fetched_at_instant)
BEGIN SELECT RAISE(ABORT,'credential_window_sample retention protects recent and period-first readings'); END;
CREATE TRIGGER person_window_sample_guard_delete BEFORE DELETE ON person_window_sample
WHEN OLD.fetched_at_instant >= (CAST(round(unixepoch('subsec')*1000) AS INTEGER)-2592000000)*1000000
 OR EXISTS (SELECT 1 FROM quota_reset_period
            WHERE credential=0 AND provider=OLD.provider AND identity=OLD.account_ref AND person_id=OLD.person_id
              AND pool_key=OLD.pool_key AND first_fetched=OLD.fetched_at_instant)
BEGIN SELECT RAISE(ABORT,'person_window_sample retention protects recent and period-first readings'); END;

-- Sign-ins that the Credential Vault's last applied listing didn't have, and
-- the time of the first listing without them. vault_plan_history keeps the
-- newest row of a sign-in that was removed, so without this table a workspace
-- that passed from one person to another would count as having two people.
-- A copy of what the vault says, not evidence: a row goes when a listing has
-- the sign-in again. Every sign-in starts as absent, because the store never
-- recorded which ones were removed; the first listing sorts that out.
CREATE TABLE vault_credential_absent (
    credential_id TEXT PRIMARY KEY CHECK(credential_id<>''),
    since_ms INTEGER NOT NULL CHECK(since_ms>=0)
) STRICT, WITHOUT ROWID;
INSERT INTO vault_credential_absent(credential_id,since_ms)
    SELECT DISTINCT credential_id,0 FROM vault_plan_history WHERE credential_id<>'';
"#;

pub(in crate::store) const V108: &str = r#"
-- Two of the charge table's indexes only repeated a check. The trigger
-- priced_charge_insert_once refuses a second first charge by reading
-- priced_charge_generation_identity, and charges are never updated or deleted.
DROP INDEX priced_charge_one_chain_root;
-- Almost no charge replaces another one. Leave the rest out of the index.
DROP INDEX priced_charge_supersedes_identity;
CREATE UNIQUE INDEX priced_charge_supersedes_identity ON priced_charge(supersedes)
    WHERE supersedes IS NOT NULL;
-- Model Runner's run totals for xAI stopped naming their usage policy, so the
-- reader stored their output with the reasoning still inside. Each correction is
-- proved by the run's own calls: the total is exactly their output plus their
-- reasoning. TOTAL() cannot overflow, unlike SUM().
DROP TRIGGER broca_segment_measurement_no_update;
UPDATE broca_segment_measurement SET quantity_units=CAST(calls.output AS INTEGER)
FROM (
    SELECT listed.segment_key,
           TOTAL(CASE WHEN m.role='output' THEN m.quantity_units END) AS output,
           TOTAL(CASE WHEN m.role='reasoning' THEN m.quantity_units END) AS reasoning
      FROM broca_segment_current_mismatch listed
      JOIN broca_segment_evidence evidence USING(segment_key)
      CROSS JOIN broca_attempt_detail attempt ON attempt.segment_fact_id=evidence.fact_id
      CROSS JOIN usage_event call ON call.event_key=attempt.event_key
      CROSS JOIN measurement m ON m.event_key=call.event_key
           AND m.role IN ('output','reasoning') AND m.unit='token'
     GROUP BY listed.segment_key
    HAVING MIN(call.provider='xai')=1 AND COUNT(*)=COUNT(m.quantity_units)
) AS calls
WHERE broca_segment_measurement.segment_key=calls.segment_key
  AND role='output' AND unit='token' AND calls.reasoning>0
  AND quantity_units=calls.output+calls.reasoning;
CREATE TRIGGER broca_segment_measurement_no_update BEFORE UPDATE ON broca_segment_measurement
BEGIN SELECT RAISE(ABORT,'broca_segment_measurement_no_update'); END;
-- The next comparison takes the corrected ones off the list.
INSERT OR IGNORE INTO broca_segment_recheck(segment_key)
    SELECT segment_key FROM broca_segment_current_mismatch;
"#;

pub(in crate::store) const V109: &str = r#"
-- Copies of the last totals other computers published, not ledger evidence.
CREATE TABLE fleet_spend_record (
    computer TEXT PRIMARY KEY CHECK(computer<>''),
    record TEXT NOT NULL CHECK(json_valid(record)),
    received_at_ms INTEGER NOT NULL CHECK(received_at_ms>=0)
) STRICT, WITHOUT ROWID;

-- One row per change of computer; the newest row is the current one.
CREATE TABLE ledger_computer (
    since_ms INTEGER PRIMARY KEY,
    computer TEXT NOT NULL CHECK(computer<>'')
) STRICT;
"#;

pub(in crate::store) const V110: &str = r#"
-- A job first read without the incomplete flag can supply it after an update.
-- Never rewrite usage_event or any of its charges to attach that evidence.
CREATE TABLE media_job_incomplete (
    event_key INTEGER PRIMARY KEY REFERENCES usage_event(event_key)
) STRICT;
CREATE TRIGGER media_job_incomplete_no_update BEFORE UPDATE ON media_job_incomplete
    BEGIN SELECT RAISE(ABORT,'media_job_incomplete is append-only'); END;
CREATE TRIGGER media_job_incomplete_no_delete BEFORE DELETE ON media_job_incomplete
    BEGIN SELECT RAISE(ABORT,'media_job_incomplete is append-only'); END;
CREATE TRIGGER media_job_incomplete_insert_once BEFORE INSERT ON media_job_incomplete
    WHEN EXISTS (SELECT 1 FROM media_job_incomplete WHERE event_key=NEW.event_key)
    BEGIN SELECT RAISE(ABORT,'media_job_incomplete is append-only'); END;

-- What the spend limits keep in memory for an hour with paid calls, saved so
-- that a start reads only the hours that changed since. All of it is derived
-- from the ledger: without a row, the hour's calls are read again.
CREATE TABLE budget_hour_saved (
    kind INTEGER NOT NULL CHECK(kind IN (0,1)),
    hour_number INTEGER NOT NULL,
    summary_revision INTEGER NOT NULL,
    attribution_revision INTEGER NOT NULL,
    detail_from_ms INTEGER NOT NULL,
    body TEXT NOT NULL CHECK(json_valid(body)),
    PRIMARY KEY(kind,hour_number)
) STRICT, WITHOUT ROWID;
-- What every saved body was computed under. Under anything else they are void.
-- `zone` is the zone's name with the version of its rules.
CREATE TABLE budget_hour_saved_for (
    id INTEGER PRIMARY KEY CHECK(id=1),
    format INTEGER NOT NULL,
    zone TEXT NOT NULL,
    units TEXT NOT NULL CHECK(json_valid(units))
) STRICT, WITHOUT ROWID;

-- These writes change what an hour holds but advance no revision of it, so
-- nothing else would tell that its saved row is old. The writer's temporary
-- marks for the hours in memory cover the same writes.
CREATE TRIGGER budget_hour_saved_link AFTER INSERT ON budget_event_link BEGIN
    DELETE FROM budget_hour_saved WHERE (kind,hour_number) IN (
        SELECT occurred_at_ms IS NULL,COALESCE(occurred_at_ms/3600000-(occurred_at_ms%3600000<0),0)
        FROM usage_event WHERE event_key=NEW.event_id);
END;
CREATE TRIGGER budget_hour_saved_unlink AFTER DELETE ON budget_event_link BEGIN
    DELETE FROM budget_hour_saved WHERE (kind,hour_number) IN (
        SELECT occurred_at_ms IS NULL,COALESCE(occurred_at_ms/3600000-(occurred_at_ms%3600000<0),0)
        FROM usage_event WHERE event_key=OLD.event_id);
END;
CREATE TRIGGER budget_hour_saved_stamp AFTER INSERT ON budget_event_stamp BEGIN
    DELETE FROM budget_hour_saved WHERE (kind,hour_number) IN (
        SELECT occurred_at_ms IS NULL,COALESCE(occurred_at_ms/3600000-(occurred_at_ms%3600000<0),0)
        FROM usage_event WHERE event_key=NEW.event_id);
END;

-- Version 0.1.0 was the last to use this table, for the first version of the
-- Runs reads. Its indexes go with it.
DROP TABLE summary_run_cell;

-- No page ever read this copy of what an hour's calls recorded for each run.
-- The Runs reads take it from valuation_run_cell. Dropping a table runs no
-- delete trigger, so remove the detail rows that only the copy used.
CREATE TEMP TABLE summary_atom_cell_details AS
    SELECT extra FROM summary_atom_cell WHERE extra IS NOT NULL;
DROP TABLE summary_atom_cell;
DELETE FROM runs_extra WHERE id IN (SELECT extra FROM summary_atom_cell_details);
DROP TABLE summary_atom_cell_details;
-- With the copy goes its queue and the mark of the revision it was built at.
-- summary_atom_hour keeps the revision: a new call or a late payer link moves
-- it, and the hour's Runs cells are current only at that revision.
DROP TRIGGER summary_atom_hour_insert;
DROP TRIGGER summary_atom_hour_update;
DROP TABLE summary_atom_dirty_hour;
DROP INDEX summary_atom_hour_stale;
ALTER TABLE summary_atom_hour DROP COLUMN built_revision;

-- A call that named a model but no provider counted as one whose rate was still
-- to be fetched. No rate ever came, so its whole hour waited for ever. Value the
-- waiting hours again. The triggers on the revision queue their attributed
-- values and Runs figures too. A Runs hour can also have been built while its
-- ordinary values were still queued, and that build does not move the revision.
UPDATE valuation_hour SET state='dirty',revision=revision+1
    WHERE kind=0 AND state='not_yet_valued';
INSERT INTO valuation_run_dirty_hour
    SELECT kind,hour_number FROM valuation_run_hour WHERE kind=0 AND NOT valued
    ON CONFLICT DO NOTHING;

-- A call inside a Claude Code response has no payer record of its own. It takes
-- the identities of its response, and these are known only after the attempt was
-- linked to its turn. So accept an identity after the link as long as its event
-- isn't recorded yet. The order matters: recording the event is then what queues
-- the run and the hour (execution_thalamus_call and summary_event_insert). An
-- identity for an event that is already recorded would change its run with
-- nothing queued, and stays refused.
DROP TRIGGER thalamus_payer_call_identity_before_link;
CREATE TRIGGER thalamus_payer_call_identity_before_link BEFORE INSERT ON thalamus_payer_call_identity
    WHEN EXISTS (SELECT 1 FROM thalamus_payer_run_link WHERE attempt_id=NEW.attempt_id)
        AND EXISTS (SELECT 1 FROM usage_event WHERE event_id=NEW.event_id)
    BEGIN SELECT RAISE(ABORT,'thalamus_payer_call_identity is append-only'); END;

-- How many turns the model took in one response, if more than one. The recorded
-- counts add them up, so the cache page can't compare the next step with them.
ALTER TABLE step_detail ADD COLUMN message_entries INTEGER CHECK(message_entries>1);

-- How many clean login-hours calls without an account and a sign-in took from the
-- observation. Null means that nobody looked for such calls. No CHECK, because
-- adding one reads every row.
ALTER TABLE multiplier_observation ADD COLUMN outside_hours INTEGER;

-- The names that apps give to a subscription's sign-in had no list price, and that
-- is stored as the catalog's answer. The vendor's prices stand for them now
-- (sign_in_names.rs), so ask again without waiting for the next price change.
UPDATE rate_model SET catalog_version=NULL WHERE provider IN (
    'openai-codex','chatgpt_codex','kimi-coding','kimi-code','kimi-for-coding',
    'xai-oauth','google-antigravity','antigravity','google-gemini-cli');

-- The Runs reads take the free part of a key's month off its cost, so a changed
-- allowance changes their figures without any new call.
CREATE TRIGGER runs_figure_allowance_changed AFTER INSERT ON vault_allowance_history BEGIN
    UPDATE runs_figure_state SET watermark=watermark+1 WHERE id=1;
END;

-- List values ignored the hours in which a provider's prices differ, and the
-- cache doesn't hold when those hours are. Read the rates of such providers
-- again. Storing them queues the hours with calls of these models and of models
-- priced by them, found through the summary cells. No other hour is touched.
-- DeepSeek is named because its calls need these hours even where no window rate
-- was cached.
UPDATE rate_model SET catalog_version=NULL
    WHERE provider='deepseek'
       OR provider IN (SELECT provider FROM rate_era WHERE fact_key GLOB 'rate.*.window.*');

-- Media entries that this version could not read, by their place in the current
-- feed. The acknowledgement stops before the oldest one, because Voice and Media
-- never serves an acknowledged entry again. `seq` has 20 digits, so that the text
-- sorts like the unsigned number.
CREATE TABLE media_entry_held (
    seq TEXT PRIMARY KEY CHECK(length(seq)=20),
    held_since_ms INTEGER NOT NULL
) STRICT, WITHOUT ROWID;

-- Whether the rule that a new model's first price counts for the calls shortly
-- before it was applied to the calls and list values that were already there.
-- The first pass over the rate timelines does that (rate_era/first_prices.rs).
ALTER TABLE rate_cache_state ADD COLUMN first_prices_applied INTEGER NOT NULL DEFAULT 0;

-- Estimates of grants whose hold had expired unused when their request was asked
-- again. SQLite keeps the default of an added column outside the rows, so no row is
-- read or written.
ALTER TABLE budget_hold ADD COLUMN lapsed_nanos INTEGER NOT NULL DEFAULT 0;

-- Other computers whose last totals record this version couldn't read, for example
-- because it is of a newer one. A copy of what the message bus holds, not evidence.
-- The digest tells the same record, read again after a restart, from a new one.
CREATE TABLE fleet_unreadable_record (
    computer TEXT PRIMARY KEY CHECK(computer<>''),
    digest TEXT NOT NULL CHECK(digest<>''),
    seen_at_ms INTEGER NOT NULL CHECK(seen_at_ms>=0)
) STRICT, WITHOUT ROWID;

-- How a Model Runner run ended, from the last segment of its usage, while its end event
-- is missing. The event deletes the row.
CREATE TABLE run_end_learned (
    run_id TEXT PRIMARY KEY CHECK(run_id<>''),
    at_ms INTEGER NOT NULL,
    terminal TEXT NOT NULL CHECK(terminal<>'')
) STRICT, WITHOUT ROWID;

-- The turns of one hosted chat in their order. A later turn that has ended shows that
-- an earlier one without an end event is over.
CREATE INDEX run_event_thalamus_chat ON run_event(session_ref,at_ms)
    WHERE runner='thalamus' AND kind='started';

-- Older readers could not store purpose, even when the feed named it on
-- redelivery. The last existing event key distinguishes those rows from new
-- events whose caller deliberately has no purpose.
CREATE TABLE media_replay_watermark (
    id INTEGER PRIMARY KEY CHECK(id=1),
    event_key INTEGER NOT NULL
) STRICT;
INSERT INTO media_replay_watermark SELECT 1,COALESCE(MAX(event_key),0) FROM usage_event;

-- Copy caller evidence without guessing a purpose or firing the dirty trigger.
CREATE TABLE media_caller_new (
    event_key INTEGER PRIMARY KEY REFERENCES usage_event(event_key),
    agent_id TEXT,
    device TEXT CHECK(device IS NULL OR (json_valid(device) AND json_type(device) = 'object')),
    purpose TEXT,
    CHECK(agent_id IS NOT NULL OR device IS NOT NULL OR purpose IS NOT NULL)
);
INSERT INTO media_caller_new(event_key,agent_id,device)
    SELECT event_key,agent_id,device FROM media_caller;
DROP TABLE media_caller;
ALTER TABLE media_caller_new RENAME TO media_caller;
CREATE TRIGGER media_caller_no_update BEFORE UPDATE ON media_caller
    BEGIN SELECT RAISE(ABORT,'media_caller is append-only'); END;
CREATE TRIGGER media_caller_no_delete BEFORE DELETE ON media_caller
    BEGIN SELECT RAISE(ABORT,'media_caller is append-only'); END;
CREATE TRIGGER media_caller_insert_once BEFORE INSERT ON media_caller
    WHEN EXISTS (SELECT 1 FROM media_caller WHERE event_key=NEW.event_key)
    BEGIN SELECT RAISE(ABORT,'media_caller is append-only'); END;
CREATE TRIGGER media_caller_dirty_hour AFTER INSERT ON media_caller BEGIN
    UPDATE attribution_hour SET revision=revision+1 WHERE (kind,hour_number) IN (
        SELECT occurred_at_ms IS NULL,
               coalesce(occurred_at_ms/3600000-(occurred_at_ms%3600000<0),0)
        FROM usage_event WHERE event_key=NEW.event_key
    );
END;

-- Only old hours with a named device have new attribution. Find them from
-- caller evidence, not by walking the ledger or invalidating all its cells.
UPDATE attribution_hour SET revision=revision+1 WHERE (kind,hour_number) IN (
    SELECT e.occurred_at_ms IS NULL,
           coalesce(e.occurred_at_ms/3600000-(e.occurred_at_ms%3600000<0),0)
    FROM media_caller c CROSS JOIN usage_event e ON e.event_key=c.event_key
    WHERE json_type(c.device,'$.name')='text'
);
"#;

pub(in crate::store) const V111: &str = r#"
-- The metadata of each chat file that was read to a settled end. Neither table
-- refers to source_runtime: that row goes when a person switches a source off or
-- its folder is away for a while, and what was read stays read.
CREATE TABLE harness_file (
    source_key TEXT NOT NULL,
    path BLOB NOT NULL,
    size_bytes INTEGER NOT NULL CHECK(size_bytes>=0),
    modified_ns INTEGER NOT NULL,
    identity TEXT NOT NULL,
    reader_version INTEGER NOT NULL,
    PRIMARY KEY (source_key,path)
) STRICT, WITHOUT ROWID;

-- A rebuildable position, not evidence. The Goose reader verifies it in its
-- own read-only snapshot before using it, and can begin again without it.
CREATE TABLE goose_position (
    source_key TEXT PRIMARY KEY,
    path BLOB NOT NULL,
    position TEXT NOT NULL CHECK(json_valid(position))
) STRICT, WITHOUT ROWID;
"#;

pub(in crate::store) const V112: &str = r#"
-- How far each OpenCode store was read, one row per store and layout. The user's
-- own store has an empty store_path. A row whose rowid is at or below read_rowid was
-- read; the anchors are some of those rows, as [[rowid,message id],...], oldest
-- first, and show whether the store still has the numbering they were read in. The
-- open calls, as {message id: [rowid, first seen]}, were read before they could be
-- recorded. The rows after look_from through look_through are read once more a day
-- after looked_at_ms; it is null until a store was read to its end once.
CREATE TABLE opencode_position (
    source_key TEXT NOT NULL,
    store_path TEXT NOT NULL,
    layout TEXT NOT NULL CHECK(layout IN ('opencode-1','opencode-2')),
    read_rowid INTEGER NOT NULL CHECK(read_rowid>=0),
    anchors TEXT NOT NULL CHECK(json_valid(anchors)),
    open TEXT NOT NULL CHECK(json_valid(open)),
    look_from INTEGER NOT NULL,
    look_through INTEGER NOT NULL,
    looked_at_ms INTEGER,
    -- A higher version in the program reads the store once more.
    reader_version INTEGER NOT NULL,
    -- Imported sweep marks need one look back for untracked quiet tools.
    rewind_sleeping_tools INTEGER NOT NULL DEFAULT 0 CHECK(rewind_sleeping_tools IN (0,1)),
    PRIMARY KEY(source_key,store_path,layout),
    CHECK(look_from<=look_through)
) STRICT, WITHOUT ROWID;

-- OpenCode 2 kept a mark, up to which every row was read, and the oldest row with
-- an open call. Read on before that call, and ask the reader to look back for
-- quiet tools once, because their rows were not included in the open floor.
-- OpenCode 1 kept only a time, which names no row, so it is read once more.
INSERT INTO opencode_position(source_key,store_path,layout,read_rowid,anchors,open,
                              look_from,look_through,looked_at_ms,reader_version,rewind_sleeping_tools)
SELECT source_key,'','opencode-2',
       max(0,min(sweep_mark_rowid,ifnull(open_row_floor-1,sweep_mark_rowid))),
       json_array(json_array(sweep_mark_rowid,sweep_mark_id)),'{}',0,0,NULL,1,1
FROM source_runtime
WHERE source_key='opencode-v2' AND sweep_mark_rowid IS NOT NULL AND sweep_mark_id IS NOT NULL
UNION ALL
SELECT source_key,store_path,'opencode-2',
       max(0,min(sweep_mark_rowid,ifnull(open_row_floor-1,sweep_mark_rowid))),
       json_array(json_array(sweep_mark_rowid,sweep_mark_id)),'{}',0,0,NULL,1,1
FROM declared_store_cursor
WHERE layout='opencode-2' AND sweep_mark_rowid IS NOT NULL AND sweep_mark_id IS NOT NULL;

DROP TABLE declared_store_cursor;
ALTER TABLE source_runtime DROP COLUMN open_row_floor;
ALTER TABLE source_runtime DROP COLUMN open_row_floor_id;
ALTER TABLE source_runtime DROP COLUMN sweep_mark_rowid;
ALTER TABLE source_runtime DROP COLUMN sweep_mark_id;
ALTER TABLE source_runtime DROP COLUMN file_identity;
"#;

// Model Runner can recover usage without the request identifier. The unique
// key for redelivery is still (fact_id, share_index), not attempt_id.
pub(in crate::store) const V113: &str = r#"
ALTER TABLE broca_attempt_detail ALTER COLUMN attempt_id DROP NOT NULL;
"#;

pub(in crate::store) const V114: &str = r#"
-- Attribution cells now give outside calls a marked private dictionary tuple so
-- one hour's stored cells can later be selected by origin without adding an
-- attribution column. The attribution tables have no format mark and this
-- migration runs once, so rebuild attribution projections in every hour that
-- holds an outside `summary_cell` by its producer/runner key (`runner=0` is the
-- dictionary's NULL row, and the nine producer names match Runs' unmanaged list)
-- or is dirty or not cleanly built at summary format 6. Clean hours holding only
-- inside cells are left alone. The undated hour (`kind=1`) follows the same rule.
-- Ordinary summary, valuation and atom cells and their revisions stay untouched;
-- existing `attribution_hour` revision triggers queue the bumped hours for Runs
-- valuation and advance the Runs figure watermark.
UPDATE attribution_hour SET revision=revision+1
WHERE EXISTS (
    SELECT 1 FROM summary_cell c
    JOIN summary_value p ON p.value_id=c.producer
    WHERE c.kind=attribution_hour.kind
      AND c.hour_number=attribution_hour.hour_number
      AND c.runner=0
      AND p.value IN ('claude-code','codex','opencode','opencode-v2','pi','gemini','goose','omp','kimi')
)
OR EXISTS (
    SELECT 1 FROM summary_hour s
    WHERE s.kind=attribution_hour.kind
      AND s.hour_number=attribution_hour.hour_number
      AND (s.built_revision IS NOT s.revision OR s.format_version IS NOT 6)
)
OR EXISTS (
    SELECT 1 FROM summary_dirty_hour d
    WHERE d.kind=attribution_hour.kind
      AND d.hour_number=attribution_hour.hour_number
);
"#;

pub(in crate::store) const V115: &str = r#"
-- The same chat can continue under a runner after years of standalone use.
-- Bound the existing session and cache indexes, rather than rebuilding an
-- index of every event on upgrade. The ranges can overlap: the event itself
-- still decides which side it belongs to.
CREATE TABLE step_span (
    session TEXT NOT NULL,
    producer TEXT NOT NULL,
    standalone INTEGER NOT NULL,
    first_ms INTEGER NOT NULL,
    last_ms INTEGER NOT NULL,
    PRIMARY KEY (session,producer,standalone)
) WITHOUT ROWID;

-- Read events in storage order, with no sort or per-event temporary table.
INSERT INTO step_span
SELECT session,producer,runner IS NULL,occurred_at_ms,occurred_at_ms
FROM usage_event NOT INDEXED
WHERE session IS NOT NULL AND occurred_at_ms IS NOT NULL
  AND producer IN ('claude-code','codex','gemini','kimi','omp','opencode','pi')
ON CONFLICT DO UPDATE SET first_ms=min(first_ms,excluded.first_ms),
                          last_ms=max(last_ms,excluded.last_ms);

CREATE TRIGGER step_span_insert AFTER INSERT ON usage_event
WHEN NEW.session IS NOT NULL AND NEW.occurred_at_ms IS NOT NULL
  AND NEW.producer IN ('claude-code','codex','gemini','kimi','omp','opencode','pi')
BEGIN
    INSERT INTO step_span VALUES (NEW.session,NEW.producer,NEW.runner IS NULL,
                                  NEW.occurred_at_ms,NEW.occurred_at_ms)
    ON CONFLICT DO UPDATE SET first_ms=min(first_ms,excluded.first_ms),
                              last_ms=max(last_ms,excluded.last_ms)
    WHERE excluded.first_ms NOT BETWEEN first_ms AND last_ms;
END;

-- Keep only the retained feed cursors whose records belong to an app, not to
-- a runner. A file can hold both, and an announcement or a run ID is not a
-- substitute for the recorded event's runner.
CREATE TABLE unmanaged_feed_step (
    feed_cursor INTEGER PRIMARY KEY REFERENCES step_feed(feed_cursor) ON DELETE CASCADE
);

-- Only the app step producers in Runs' unmanaged list qualify. For these
-- producers the served harness is the exact producer name. Antigravity's
-- payer records (thalamus-harness) and broca are not app step producers.
-- CASE protects the backfill from malformed retained bodies, independently
-- of the order SQLite chooses to evaluate the WHERE clauses.
INSERT INTO unmanaged_feed_step(feed_cursor)
SELECT f.feed_cursor FROM step_feed f
WHERE f.source='file'
  AND f.harness IN ('claude-code','codex','opencode','opencode-v2','pi','gemini','goose','omp','kimi')
  AND EXISTS (
    SELECT 1 FROM usage_event e INDEXED BY usage_event_session_time
    WHERE e.session=f.session
      AND e.occurred_at_ms=CASE WHEN json_valid(f.row_json) THEN
          CASE WHEN json_type(f.row_json,'$.occurred_at_ms')='integer' THEN
              json_extract(f.row_json,'$.occurred_at_ms') END END
      AND e.producer=f.harness AND e.producer_ref=f.step_ref AND e.runner IS NULL
  );

CREATE TRIGGER step_feed_index_unmanaged AFTER INSERT ON step_feed
WHEN NEW.source='file'
  AND NEW.harness IN ('claude-code','codex','opencode','opencode-v2','pi','gemini','goose','omp','kimi')
BEGIN
    INSERT INTO unmanaged_feed_step(feed_cursor)
    SELECT NEW.feed_cursor WHERE EXISTS (
        SELECT 1 FROM usage_event e INDEXED BY usage_event_session_time
        WHERE e.session=NEW.session
          AND e.occurred_at_ms=CASE WHEN json_valid(NEW.row_json) THEN
              CASE WHEN json_type(NEW.row_json,'$.occurred_at_ms')='integer' THEN
                  json_extract(NEW.row_json,'$.occurred_at_ms') END END
          AND e.producer=NEW.harness AND e.producer_ref=NEW.step_ref AND e.runner IS NULL
    );
END;
"#;

pub(in crate::store) const V116: &str = r#"
-- Credit evidence for one physical attempt that spent purchased plan credit or
-- extra usage. Only an attempt carrying at least one marker has a row, and
-- nothing historical is backfilled. Like other ledger evidence the row is
-- immutable and may not be replaced through INSERT OR REPLACE.
CREATE TABLE plan_credit (
    event_key INTEGER PRIMARY KEY REFERENCES usage_event(event_key),
    paid_credits INTEGER NOT NULL CHECK(paid_credits IN (0,1)),
    provider_paid_credits INTEGER CHECK(provider_paid_credits IS NULL OR provider_paid_credits IN (0,1)),
    CHECK(paid_credits=1 OR provider_paid_credits IS NOT NULL)
) STRICT, WITHOUT ROWID;
CREATE TRIGGER plan_credit_no_update BEFORE UPDATE ON plan_credit BEGIN
    SELECT RAISE(ABORT, 'plan_credit is immutable');
END;
CREATE TRIGGER plan_credit_no_delete BEFORE DELETE ON plan_credit BEGIN
    SELECT RAISE(ABORT, 'plan_credit is immutable');
END;
CREATE TRIGGER plan_credit_no_replace BEFORE INSERT ON plan_credit
WHEN EXISTS (SELECT 1 FROM plan_credit WHERE event_key=NEW.event_key) BEGIN
    SELECT RAISE(ABORT, 'plan_credit is immutable');
END;

-- Optional credit marks on a mirrored payer row, NULL on every row mirrored
-- before this migration and whenever the source row did not state them.
ALTER TABLE thalamus_payer_record ADD COLUMN paid_credits INTEGER
    CHECK(paid_credits IS NULL OR paid_credits=1);
ALTER TABLE thalamus_payer_record ADD COLUMN provider_paid_credits INTEGER
    CHECK(provider_paid_credits IS NULL OR provider_paid_credits IN (0,1));
"#;

pub(in crate::store) const V117: &str = r#"
CREATE TABLE runs_extra_credit (
    extra INTEGER PRIMARY KEY REFERENCES runs_extra(id) ON DELETE CASCADE,
    calls INTEGER NOT NULL CHECK(calls > 0),
    estimated_calls INTEGER NOT NULL CHECK(estimated_calls BETWEEN 0 AND calls),
    unpriced_calls INTEGER NOT NULL CHECK(unpriced_calls BETWEEN 0 AND calls),
    nanos_hi INTEGER NOT NULL, nanos_lo INTEGER NOT NULL,
    estimated_nanos_hi INTEGER NOT NULL, estimated_nanos_lo INTEGER NOT NULL
) STRICT, WITHOUT ROWID;
"#;

pub(in crate::store) const V118: &str = r#"
-- All chats use one day ending at the newest step, not at the last commit
-- (which may have supplied a late correction to a much earlier step).
CREATE INDEX step_feed_occurred ON step_feed(json_extract(row_json,'$.occurred_at_ms'));
"#;

pub(in crate::store) const V119: &str = r#"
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
