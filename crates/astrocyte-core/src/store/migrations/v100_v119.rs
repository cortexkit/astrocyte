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
