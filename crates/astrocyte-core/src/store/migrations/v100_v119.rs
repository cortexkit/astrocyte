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
-- A summary cell of plan-covered calls that name an account used to leave out
-- the login that paid. The subscription report can't match such a cell to a plan
-- while several vault logins of the provider have one, and reads its calls from
-- the ledger. Rebuild only the hours where that can happen; everywhere else the
-- old cells give the same answer at the same cost.
--
-- The hour's revision stays as it is: the calls haven't changed, so nothing else
-- built from them (valuation, attribution, Runs, spend-limit totals) is stale.
WITH vault_hours(kind,hour_number,provider) AS MATERIALIZED (
    SELECT h.kind,h.hour_number,s.provider
    FROM credential_subscription s
    -- Plan times are never before the epoch, so this division floors them.
    CROSS JOIN summary_hour h ON h.kind=0 AND h.hour_number>=s.effective_from_ms/3600000
        AND (s.effective_to_ms IS NULL OR h.hour_number<=(s.effective_to_ms-1)/3600000)
    WHERE s.operator='vault'
    GROUP BY h.kind,h.hour_number,s.provider
    HAVING COUNT(DISTINCT s.credential_ref)>1
)
INSERT OR IGNORE INTO summary_dirty_hour(kind,hour_number)
SELECT v.kind,v.hour_number FROM vault_hours v
WHERE EXISTS (
    SELECT 1 FROM summary_cell c
    WHERE c.kind=v.kind AND c.hour_number=v.hour_number
      AND c.provider=(SELECT value_id FROM summary_value WHERE value=v.provider)
      AND c.charge_basis=(SELECT value_id FROM summary_value WHERE value='subscription_included')
      AND c.account<>0 AND c.paying_credential=0
);
"#;
