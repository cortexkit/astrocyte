//! Rebuildable hour partitions; source facts remain authoritative.
pub(crate) mod atoms;
mod attribution;
#[cfg(test)]
mod copy_bench;
pub(super) mod paid;
pub(crate) mod row_diff;
pub(crate) mod runs_storage;
pub mod valuation;
use super::*;
use row_diff::Table;
use rusqlite::{types::Value, Transaction};
use serde::Deserialize;
use std::collections::HashMap;

/// The format of the stored summary hours. Hours of an earlier format are
/// rebuilt before a report reads them. Format 6 separates the runner from the
/// host harness.
pub(crate) const FORMAT: i64 = 6;
const CHUNK: usize = 5_000;
const MAX_PUBLICATION_ROWS: usize = 50_000;
const HOUR_MS: i64 = 3_600_000;

/// How long after one full-ledger audit pass completes the next one starts.
///
/// A pass re-reads every event, measurement and charge in the store, so it
/// costs disk reads in proportion to the whole ledger. It is only a backstop:
/// the triggers mark hours dirty in the same transaction as every write, so a
/// mismatch means a write path that bypassed them. Daily keeps such a miss
/// bounded to about a day without re-reading the store every hour.
const AUDIT_INTERVAL_MS: i64 = 24 * HOUR_MS;
const DIMENSIONS: [Grouping; GROUPING_DIMENSIONS] = [
    Grouping::Provider,
    Grouping::Model,
    Grouping::Account,
    Grouping::AuthSelection,
    Grouping::ChargeBasis,
    Grouping::WorkClass,
    Grouping::Project,
    Grouping::Producer,
    Grouping::Runner,
    Grouping::Harness,
];

// Report dimensions, currency, and the hidden paying credential. Keeping the
// payer separate means it cannot become a served spend-report grouping.
type Key = (
    [Option<String>; GROUPING_DIMENSIONS],
    Option<String>,
    Option<String>,
);
type QuantityKey = (String, String, i32);
type FrequencyKey = (String, Option<String>, String, i64);

mod exact {
    use serde::{de, Deserializer, Serializer};
    pub fn serialize<S: Serializer>(value: &i128, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_str(&value.to_string())
    }
    pub fn deserialize<'de, D: Deserializer<'de>>(deserializer: D) -> Result<i128, D::Error> {
        // An hour contains many exact decimal strings. Parse straight from
        // the decoder's buffer, including its scratch space for escapes.
        struct Exact;
        impl de::Visitor<'_> for Exact {
            type Value = i128;
            fn expecting(&self, out: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                out.write_str("an integer stored as text")
            }
            fn visit_str<E: de::Error>(self, value: &str) -> Result<i128, E> {
                value.parse().map_err(E::custom)
            }
        }
        deserializer.deserialize_str(Exact)
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
struct Hour {
    kind: i64,
    number: i64,
}
impl Hour {
    fn filter(self) -> String {
        if self.kind == 1 {
            return "occurred_at_ms IS NULL".into();
        }
        let from = i128::from(self.number) * i128::from(HOUR_MS);
        let to = from + i128::from(HOUR_MS);
        match (i64::try_from(from), i64::try_from(to)) {
            (Ok(from), Ok(to)) => format!("occurred_at_ms>={from} AND occurred_at_ms<{to}"),
            _ => format!(
                "occurred_at_ms/3600000-(occurred_at_ms%3600000<0)={}",
                self.number
            ),
        }
    }
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
struct Cell {
    events: u64,
    priced: u64,
    measurements: u64,
    zero_measurements: u64,
    budget_uncertain: u64,
    priced_measurements: u64,
    head_contributions: u64,
    oldest: Option<i64>,
    #[serde(with = "exact")]
    heads: i128,
    #[serde(with = "exact")]
    adjustments: i128,
    #[serde(with = "exact")]
    total: i128,
    reasons: BTreeMap<String, u64>,
    declines: BTreeMap<String, u64>,
    work_excluded: BTreeMap<String, u64>,
    work_unknown: u64,
    subscription_complete: u64,
    subscription_missing_account: u64,
    covered_measurements: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    paid_extras: Option<Box<PaidExtrasSum>>,
    #[serde(skip)]
    credit_fault: Option<PaidExtraError>,
}
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
struct Quantity {
    #[serde(with = "exact")]
    units: i128,
    observations: u64,
    stated_observations: u64,
    #[serde(with = "exact")]
    covered_units: i128,
    covered_observations: u64,
}
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
struct Money {
    #[serde(with = "exact")]
    nanos: i128,
    contributions: u64,
}
impl Quantity {
    fn merge(&mut self, other: &Self) -> Result<(), ReportError> {
        sum(&mut self.units, other.units)?;
        add_count(&mut self.observations, other.observations)?;
        add_count(&mut self.stated_observations, other.stated_observations)?;
        sum(&mut self.covered_units, other.covered_units)?;
        add_count(&mut self.covered_observations, other.covered_observations)
    }
}
impl Money {
    fn merge(&mut self, other: &Self) -> Result<(), ReportError> {
        sum(&mut self.nanos, other.nanos)?;
        add_count(&mut self.contributions, other.contributions)
    }
}
#[derive(Clone, Debug, Default, PartialEq, Eq)]
struct Data {
    cells: BTreeMap<Key, Cell>,
    quantities: BTreeMap<(Key, QuantityKey), Quantity>,
    money: BTreeMap<(Key, i64, String), Money>,
    frequencies: BTreeMap<FrequencyKey, u64>,
    events: u64,
    first: Option<i64>,
    last: Option<i64>,
}
fn sum(left: &mut i128, right: i128) -> Result<(), ReportError> {
    *left = left.checked_add(right).ok_or(ReportError::Arithmetic)?;
    Ok(())
}
fn min(left: &mut Option<i64>, right: Option<i64>) {
    if let Some(right) = right {
        *left = Some(left.map_or(right, |left| left.min(right)));
    }
}
fn max(left: &mut Option<i64>, right: Option<i64>) {
    if let Some(right) = right {
        *left = Some(left.map_or(right, |left| left.max(right)));
    }
}
fn encode<T: Serialize>(value: &T) -> Result<String, ReportError> {
    serde_json::to_string(value).map_err(|_| ReportError::Integrity("invalid summary payload"))
}
fn decode(value: &str) -> Result<Cell, ReportError> {
    serde_json::from_str(value).map_err(|_| ReportError::Integrity("invalid summary payload"))
}
/// The key of the `summary_cell` a call is counted in. It names the payer of
/// every metered and plan-covered call, so the subscription report can match a
/// cell to the plan that paid for it.
///
/// Only the summary reduction may use it. Valuation, attribution and pending
/// plan fees use `valuation_key`: they match plans per call, their stored keys
/// contain the whole `Key`, and a payer added to those would rename every
/// stored valuation cell and change which plan fees are reported as pending.
fn summary_cell_key(ledger: &Ledger, event: &LedgerEvent) -> Key {
    (
        event
            .dimensions
            .map(|value| ledger.values.optional_name(value)),
        ledger.values.optional_name(event.currency),
        ledger.values.optional_name(event.paying_credential),
    )
}
/// The key a call is valued under: its summary cell's key, without the payer
/// when the call is plan-covered and names an account.
fn valuation_key(ledger: &Ledger, event: &LedgerEvent) -> Key {
    without_account_payer(summary_cell_key(ledger, event))
}
fn without_account_payer(mut key: Key) -> Key {
    if is_subscription(&key) && key.0[Grouping::Account as usize].is_some() {
        key.2 = None;
    }
    key
}
fn is_subscription(key: &Key) -> bool {
    key.0[Grouping::ChargeBasis as usize].as_deref() == Some("subscription_included")
}

impl Data {
    fn observe_quantity(
        &mut self,
        key: &Key,
        complete: bool,
        (unit, role, units, exponent): (String, String, Option<i64>, Option<i32>),
        covered: bool,
    ) -> Result<(), ReportError> {
        let quantity = self
            .quantities
            .entry((
                key.clone(),
                // Unknown quantities count in the scale-zero cell without
                // entering its sum; stated_observations keeps them distinct
                // from producer-reported zeros at that same scale.
                (unit, role, exponent.unwrap_or(0)),
            ))
            .or_default();
        add_count(&mut quantity.observations, 1)?;
        if let Some(units) = units {
            add_count(&mut quantity.stated_observations, 1)?;
            sum(&mut quantity.units, i128::from(units))?;
        }
        if complete && is_subscription(key) && covered {
            if let Some(units) = units {
                // Subscription quantity presence still means a stated
                // quantity, not a covered measurement with unknown usage.
                add_count(&mut quantity.covered_observations, 1)?;
                sum(&mut quantity.covered_units, i128::from(units))?;
            }
        }
        Ok(())
    }
    fn observe_event(
        &mut self,
        ledger: &Ledger,
        event: &LedgerEvent,
        key: &Key,
        credits: &credit::LedgerCredits,
    ) -> Result<(), ReportError> {
        let cell = self.cells.entry(key.clone()).or_default();
        match credits.get(&event.key) {
            Some(Ok(extra)) => cell.add_paid_extras(extra.sum)?,
            Some(Err(fault)) => cell.credit_fault = Some(*fault),
            None => {}
        }
        add_count(&mut self.events, 1)?;
        add_count(&mut cell.events, 1)?;
        add_count(&mut cell.measurements, event.measurement_rows())?;
        add_count(
            &mut cell.zero_measurements,
            u64::from(event.measurement_rows() == 0),
        )?;
        add_count(&mut cell.priced, u64::from(event.is_fully_priced()))?;
        add_count(
            &mut cell.budget_uncertain,
            u64::from(event.examined == 0 || !event.declined.is_empty()),
        )?;
        add_count(&mut cell.priced_measurements, event.priced_measurements)?;
        let contributions = event
            .priced_measurements
            .checked_add(event.covered_measurements)
            .ok_or(ReportError::Arithmetic)?;
        add_count(&mut cell.head_contributions, contributions)?;
        min(&mut cell.oldest, event.oldest_resolved_at_ms);
        sum(&mut cell.heads, event.priced_nanos)?;
        sum(&mut cell.adjustments, event.adjustment_nanos)?;
        sum(&mut cell.total, i128::from(event.report_total()?))?;
        min(&mut self.first, event.occurred_at_ms);
        max(&mut self.last, event.occurred_at_ms);
        if !event.is_fully_priced() {
            add_count(
                cell.reasons
                    .entry(event.exclusion_reason().label(&ledger.reasons))
                    .or_default(),
                1,
            )?;
        }
        for (reason, count) in &event.declined {
            add_count(
                cell.declines
                    .entry(ledger.reasons.name(*reason).into())
                    .or_default(),
                *count,
            )?;
        }
        if event.occurred_at_ms.is_some() && event.is_fully_priced() {
            if let Some(currency) = &key.1 {
                let producer = key.0[Grouping::Producer as usize]
                    .clone()
                    .ok_or(ReportError::Integrity("summary producer absent"))?;
                add_count(
                    self.frequencies
                        .entry((
                            producer,
                            key.0[Grouping::WorkClass as usize].clone(),
                            currency.clone(),
                            event.current_head_total()?,
                        ))
                        .or_default(),
                    1,
                )?;
            } else {
                add_count(&mut cell.work_unknown, 1)?;
            }
            if is_subscription(key) {
                add_count(&mut cell.subscription_complete, 1)?;
                add_count(&mut cell.covered_measurements, event.covered_measurements)?;
            }
        } else {
            add_count(
                cell.work_excluded
                    .entry(event.exclusion_reason().label(&ledger.reasons))
                    .or_default(),
                1,
            )?;
        }
        if is_subscription(key)
            && event.occurred_at_ms.is_some()
            && key.0[Grouping::Account as usize]
                .as_deref()
                .is_none_or(str::is_empty)
        {
            add_count(&mut cell.subscription_missing_account, 1)?;
        }
        if contributions > 0 {
            let currency = key
                .1
                .clone()
                .ok_or(ReportError::Integrity("summary head currency absent"))?;
            let money = self.money.entry((key.clone(), 0, currency)).or_default();
            sum(&mut money.nanos, event.priced_nanos)?;
            add_count(&mut money.contributions, contributions)?;
        }
        Ok(())
    }
    /// The same reduction with the cells of one account merged over its payers:
    /// what the hour's cells were before they recorded the payer of a
    /// plan-covered call with an account.
    fn without_account_payers(self) -> Result<Self, ReportError> {
        let mut merged = Self {
            cells: BTreeMap::new(),
            quantities: BTreeMap::new(),
            money: BTreeMap::new(),
            ..self
        };
        for (key, cell) in self.cells {
            let key = without_account_payer(key);
            merged.cells.entry(key).or_default().merge_recorded(&cell)?;
        }
        for ((key, name), quantity) in self.quantities {
            let key = (without_account_payer(key), name);
            merged.quantities.entry(key).or_default().merge(&quantity)?;
        }
        for ((key, kind, currency), money) in self.money {
            let key = (without_account_payer(key), kind, currency);
            merged.money.entry(key).or_default().merge(&money)?;
        }
        Ok(merged)
    }
    fn observe(
        &mut self,
        conn: &Connection,
        filter: &str,
        paid_extras: bool,
    ) -> Result<usize, ReportError> {
        let mut credits = credit::LedgerCredits::default();
        let ledger = load_scoped_ledger_bound(
            conn,
            &DIMENSIONS,
            Some(filter),
            &[],
            false,
            paid_extras.then_some(&mut credits),
        )?;
        let mut event_keys = HashMap::new();
        for event in &ledger.events {
            let key = summary_cell_key(&ledger, event);
            self.observe_event(&ledger, event, &key, &credits)?;
            event_keys.insert(
                event.key,
                (
                    key,
                    event.occurred_at_ms.is_some() && event.is_fully_priced(),
                ),
            );
        }
        let selected = format!("SELECT event_key FROM usage_event WHERE {filter}");
        let quantity = reported_quantity_sql();
        let mut statement = conn.prepare(&format!(
            "SELECT m.event_key,m.unit,m.role,{quantity},m.quantity_exponent,
            CASE WHEN {DERIVED_UNPRICED_SQL} THEN 'unpriced' ELSE h.outcome END
            FROM measurement m JOIN usage_event e ON e.event_key=m.event_key
            LEFT JOIN priced_charge h ON h.event_key=m.event_key AND h.role=m.role AND h.unit=m.unit
            AND NOT EXISTS(SELECT 1 FROM priced_charge s WHERE s.supersedes=h.charge_key)
            WHERE m.event_key IN ({selected})"
        ))?;
        let mut rows = statement.query([])?;
        while let Some(row) = rows.next()? {
            let event_key: i64 = row.get(0)?;
            let (key, complete) = event_keys
                .get(&event_key)
                .ok_or(ReportError::Integrity("summary measurement event absent"))?;
            self.observe_quantity(
                key,
                *complete,
                (row.get(1)?, row.get(2)?, row.get(3)?, row.get(4)?),
                row.get::<_, Option<String>>(5)?.as_deref() == Some("covered"),
            )?;
        }
        let mut statement=conn.prepare(&format!("SELECT event_key,currency,amount_nanos FROM adjustment WHERE event_key IN ({selected})"))?;
        let mut rows = statement.query([])?;
        while let Some(row) = rows.next()? {
            let event_key: i64 = row.get(0)?;
            let (key, _) = event_keys
                .get(&event_key)
                .ok_or(ReportError::Integrity("summary adjustment event absent"))?;
            let money = self.money.entry((key.clone(), 1, row.get(1)?)).or_default();
            sum(&mut money.nanos, i128::from(row.get::<_, i64>(2)?))?;
            add_count(&mut money.contributions, 1)?;
        }
        Ok(ledger.events.len())
    }
}

/// Dictionary values looked up by id on first use and remembered.
///
/// The dictionary keeps every value ever interned and is never pruned, so a
/// read that loaded all of it would cost all history even for one hour. Each
/// id is a primary-key lookup instead, and a read pays for the distinct values
/// it touches. An id with no row is the same integrity error as before.
struct Values<'c> {
    conn: &'c Connection,
    known: HashMap<i64, Option<String>>,
}
impl<'c> Values<'c> {
    /// Resolve each distinct, uncached id once, after reading the cells. Looking
    /// up ids through a join per cell repeats work for shared dimension values.
    fn preload_ids(&mut self, ids: impl IntoIterator<Item = i64>) -> Result<(), ReportError> {
        let ids: BTreeSet<_> = ids
            .into_iter()
            .filter(|id| !self.known.contains_key(id))
            .collect();
        if ids.is_empty() {
            return Ok(());
        }
        let selected = ids.iter().map(i64::to_string).collect::<Vec<_>>().join(",");
        let mut stmt = self.conn.prepare(&format!(
            "SELECT value_id,value FROM summary_value WHERE value_id IN ({selected})"
        ))?;
        let mut rows = stmt.query([])?;
        while let Some(row) = rows.next()? {
            self.known.insert(row.get(0)?, row.get(1)?);
        }
        if ids.iter().any(|id| !self.known.contains_key(id)) {
            return Err(ReportError::Integrity("summary dictionary value absent"));
        }
        Ok(())
    }
    fn new(conn: &'c Connection) -> Self {
        Self {
            conn,
            known: HashMap::new(),
        }
    }
    fn get(&mut self, id: i64) -> Result<Option<String>, ReportError> {
        if let Some(value) = self.known.get(&id) {
            return Ok(value.clone());
        }
        let value: Option<String> = self
            .conn
            .prepare_cached("SELECT value FROM summary_value WHERE value_id=?1")?
            .query_row([id], |row| row.get(0))
            .optional()?
            .ok_or(ReportError::Integrity("summary dictionary value absent"))?;
        self.known.insert(id, value.clone());
        Ok(value)
    }
}
fn value(values: &mut Values<'_>, id: i64) -> Result<Option<String>, ReportError> {
    values.get(id)
}
/// Finds or interns `text`, remembering ids already seen by this publication.
/// NULL is always id 0 (the dictionary's fixed first row).
fn value_id(
    tx: &Transaction<'_>,
    values: &mut HashMap<Option<String>, i64>,
    text: &Option<String>,
) -> Result<i64, ReportError> {
    if let Some(id) = values.get(text) {
        return Ok(*id);
    }
    let Some(present) = text else {
        return Ok(0);
    };
    let id = intern_summary_value(tx, present)?;
    values.insert(text.clone(), id);
    Ok(id)
}

/// Intern a non-null value in the shared summary dictionary.
pub(crate) fn intern_summary_value(conn: &Connection, text: &str) -> rusqlite::Result<i64> {
    if let Some(id) = conn
        .prepare_cached("SELECT value_id FROM summary_value WHERE value=?1")?
        .query_row([text], |row| row.get(0))
        .optional()?
    {
        return Ok(id);
    }
    conn.prepare_cached("INSERT INTO summary_value(value) VALUES(?1) RETURNING value_id")?
        .query_row([text], |row| row.get(0))
}
fn parse_exact(value: String) -> Result<i128, ReportError> {
    value
        .parse()
        .map_err(|_| ReportError::Integrity("summary integer invalid"))
}

struct RawCell {
    id: i64,
    dictionary: [i64; GROUPING_DIMENSIONS + 2],
    payload: String,
}
impl RawCell {
    fn read(row: &rusqlite::Row<'_>) -> rusqlite::Result<Self> {
        let mut dictionary = [0; GROUPING_DIMENSIONS + 2];
        for (column, id) in dictionary[..GROUPING_DIMENSIONS].iter_mut().enumerate() {
            *id = row.get(column + 3)?;
        }
        dictionary[GROUPING_DIMENSIONS] = row.get(13)?;
        dictionary[GROUPING_DIMENSIONS + 1] = row.get(15)?;
        let raw = Self {
            id: row.get(0)?,
            dictionary,
            payload: row.get(14)?,
        };
        #[cfg(test)]
        tests::RAW_CELLS.with(|counter| {
            if let Some((active, peak)) = counter.get() {
                counter.set(Some((active + 1, peak.max(active + 1))));
            }
        });
        Ok(raw)
    }

    fn key(&self, values: &mut Values<'_>) -> Result<Key, ReportError> {
        let mut dimensions = [const { None }; GROUPING_DIMENSIONS];
        for (dimension, id) in dimensions.iter_mut().zip(self.dictionary) {
            *dimension = value(values, id)?;
        }
        Ok((
            dimensions,
            value(values, self.dictionary[GROUPING_DIMENSIONS])?,
            value(values, self.dictionary[GROUPING_DIMENSIONS + 1])?,
        ))
    }
}

#[cfg(test)]
impl Drop for RawCell {
    fn drop(&mut self) {
        tests::RAW_CELLS.with(|counter| {
            if let Some((active, peak)) = counter.get() {
                counter.set(Some((active - 1, peak)));
            }
        });
    }
}

fn stored_recorded(
    conn: &Connection,
    hour: Hour,
    values: &mut Values<'_>,
) -> Result<(Data, HashMap<i64, Key>), ReportError> {
    let mut data = Data::default();
    let mut keys = HashMap::new();
    let mut statement=conn.prepare("SELECT cell_id,kind,hour_number,provider,model,account,auth_selection,charge_basis,work_class,project,producer,runner,harness,currency,payload,paying_credential
        FROM summary_cell WHERE kind=?1 AND hour_number=?2")?;
    let rows = statement
        .query_map(params![hour.kind, hour.number], RawCell::read)?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    values.preload_ids(rows.iter().flat_map(|cell| cell.dictionary))?;
    for row in rows {
        let key = row.key(values)?;
        let cell = decode(&row.payload)?;
        add_count(&mut data.events, cell.events)?;
        keys.insert(row.id, key.clone());
        data.cells.insert(key, cell);
    }
    let bounds = conn
        .query_row(
            "SELECT first_ms,last_ms FROM summary_hour WHERE kind=?1 AND hour_number=?2",
            params![hour.kind, hour.number],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .optional()?;
    if let Some((first, last)) = bounds {
        data.first = first;
        data.last = last;
    }
    let mut statement=conn.prepare("SELECT q.cell_id,u.value,r.value,q.exponent,q.units,q.observations,q.covered_units,q.covered_observations,q.stated_observations
        FROM summary_quantity q JOIN summary_cell c USING(cell_id) JOIN summary_value u ON u.value_id=q.unit JOIN summary_value r ON r.value_id=q.role
        WHERE c.kind=?1 AND c.hour_number=?2")?;
    let mut rows = statement.query(params![hour.kind, hour.number])?;
    while let Some(row) = rows.next()? {
        let key = keys
            .get(&row.get::<_, i64>(0)?)
            .ok_or(ReportError::Integrity("summary quantity cell absent"))?
            .clone();
        data.quantities.insert(
            (key, (row.get(1)?, row.get(2)?, row.get(3)?)),
            Quantity {
                units: parse_exact(row.get(4)?)?,
                observations: read_sql_integer(row, 5)?,
                stated_observations: read_sql_integer(row, 8)?,
                covered_units: parse_exact(row.get(6)?)?,
                covered_observations: read_sql_integer(row, 7)?,
            },
        );
    }
    Ok((data, keys))
}
fn stored(conn: &Connection, hour: Hour) -> Result<Data, ReportError> {
    let mut values = Values::new(conn);
    let (mut data, keys) = stored_recorded(conn, hour, &mut values)?;
    let mut statement=conn.prepare("SELECT m.cell_id,m.kind,v.value,m.nanos,m.contributions FROM summary_money m JOIN summary_cell c USING(cell_id)
        JOIN summary_value v ON v.value_id=m.currency WHERE c.kind=?1 AND c.hour_number=?2")?;
    let mut rows = statement.query(params![hour.kind, hour.number])?;
    while let Some(row) = rows.next()? {
        let key = keys
            .get(&row.get::<_, i64>(0)?)
            .ok_or(ReportError::Integrity("summary money cell absent"))?
            .clone();
        data.money.insert(
            (key, row.get(1)?, row.get(2)?),
            Money {
                nanos: parse_exact(row.get(3)?)?,
                contributions: read_sql_integer(row, 4)?,
            },
        );
    }
    let mut statement=conn.prepare("SELECT producer,work_class,currency,nanos,samples FROM summary_cost_frequency WHERE kind=?1 AND hour_number=?2")?;
    let mut rows = statement.query(params![hour.kind, hour.number])?;
    while let Some(row) = rows.next()? {
        let producer = value(&mut values, row.get(0)?)?
            .ok_or(ReportError::Integrity("summary producer absent"))?;
        let currency = value(&mut values, row.get(2)?)?
            .ok_or(ReportError::Integrity("summary currency absent"))?;
        data.frequencies.insert(
            (
                producer,
                value(&mut values, row.get(1)?)?,
                currency,
                row.get(3)?,
            ),
            read_sql_integer(row, 4)?,
        );
    }
    Ok(data)
}

const CELLS: Table = Table {
    name: "summary_cell",
    // Everything but the hour follows the order of a `Key`.
    keys: &[
        "kind",
        "hour_number",
        "provider",
        "model",
        "account",
        "auth_selection",
        "charge_basis",
        "work_class",
        "project",
        "producer",
        "runner",
        "harness",
        "currency",
        "paying_credential",
    ],
    values: &["payload"],
    owned: "kind=?1 AND hour_number=?2",
};
const OWNED_BY_CELLS: &str =
    "cell_id IN (SELECT cell_id FROM summary_cell WHERE kind=?1 AND hour_number=?2)";
const QUANTITIES: Table = Table {
    name: "summary_quantity",
    keys: &["cell_id", "unit", "role", "exponent"],
    values: &[
        "units",
        "observations",
        "covered_units",
        "covered_observations",
        "stated_observations",
    ],
    owned: OWNED_BY_CELLS,
};
const MONEY: Table = Table {
    name: "summary_money",
    keys: &["cell_id", "kind", "currency"],
    values: &["nanos", "contributions"],
    owned: OWNED_BY_CELLS,
};
const FREQUENCIES: Table = Table {
    name: "summary_cost_frequency",
    keys: &[
        "kind",
        "hour_number",
        "producer",
        "work_class",
        "currency",
        "nanos",
    ],
    values: &["samples"],
    owned: "kind=?1 AND hour_number=?2",
};

type CellIds = [i64; GROUPING_DIMENSIONS + 2];

fn cell_ids(tx: &Transaction<'_>, hour: Hour) -> Result<HashMap<CellIds, i64>, ReportError> {
    let mut stmt = tx.prepare_cached(&format!(
        "SELECT {},cell_id FROM summary_cell WHERE {}",
        CELLS.keys.join(","),
        CELLS.owned
    ))?;
    let rows = stmt.query_map(params![hour.kind, hour.number], |row| {
        let mut ids = CellIds::default();
        for (column, id) in ids.iter_mut().enumerate() {
            *id = row.get(column + 2)?;
        }
        Ok((ids, row.get(ids.len() + 2)?))
    })?;
    Ok(rows.collect::<rusqlite::Result<_>>()?)
}

fn replace(
    tx: &Transaction<'_>,
    hour: Hour,
    revision: i64,
    data: &Data,
) -> Result<(), ReportError> {
    let mut values = HashMap::new();
    let owned = params![hour.kind, hour.number];
    let mut keys = Vec::with_capacity(data.cells.len());
    let mut rows = Vec::with_capacity(data.cells.len());
    for (key, cell) in &data.cells {
        let mut ids = CellIds::default();
        for (id, text) in ids.iter_mut().zip(key.0.iter().chain([&key.1, &key.2])) {
            *id = value_id(tx, &mut values, text)?;
        }
        let mut row = vec![hour.kind.into(), hour.number.into()];
        row.extend(ids.map(Value::from));
        row.push(encode(cell)?.into());
        rows.push(row);
        keys.push((key, ids));
    }
    // Deleting a cell cascades to its quantities and money, so publish the
    // cells before reading which of those rows remain.
    CELLS.publish(tx, owned, rows)?;
    let stored_ids = cell_ids(tx, hour)?;
    let cells: BTreeMap<_, _> = keys
        .into_iter()
        .map(|(key, ids)| (key, stored_ids[&ids]))
        .collect();
    let mut rows = Vec::with_capacity(data.quantities.len());
    for ((key, (unit, role, exponent)), quantity) in &data.quantities {
        rows.push(vec![
            cells[key].into(),
            value_id(tx, &mut values, &Some(unit.clone()))?.into(),
            value_id(tx, &mut values, &Some(role.clone()))?.into(),
            (*exponent).into(),
            quantity.units.to_string().into(),
            sql_integer(quantity.observations)?.into(),
            quantity.covered_units.to_string().into(),
            sql_integer(quantity.covered_observations)?.into(),
            sql_integer(quantity.stated_observations)?.into(),
        ]);
    }
    QUANTITIES.publish(tx, owned, rows)?;
    let mut rows = Vec::with_capacity(data.money.len());
    for ((key, kind, currency), money) in &data.money {
        rows.push(vec![
            cells[key].into(),
            (*kind).into(),
            value_id(tx, &mut values, &Some(currency.clone()))?.into(),
            money.nanos.to_string().into(),
            sql_integer(money.contributions)?.into(),
        ]);
    }
    MONEY.publish(tx, owned, rows)?;
    let mut rows = Vec::with_capacity(data.frequencies.len());
    for ((producer, work_class, currency, nanos), samples) in &data.frequencies {
        rows.push(vec![
            hour.kind.into(),
            hour.number.into(),
            value_id(tx, &mut values, &Some(producer.clone()))?.into(),
            value_id(tx, &mut values, work_class)?.into(),
            value_id(tx, &mut values, &Some(currency.clone()))?.into(),
            (*nanos).into(),
            sql_integer(*samples)?.into(),
        ]);
    }
    FREQUENCIES.publish(tx, owned, rows)?;
    tx.execute("UPDATE summary_hour SET built_revision=?3,format_version=?4,events_total=?5,first_ms=?6,last_ms=?7 WHERE kind=?1 AND hour_number=?2",params![hour.kind,hour.number,revision,FORMAT,sql_integer(data.events)?,data.first,data.last])?;
    tx.execute(
        "DELETE FROM summary_dirty_hour WHERE kind=?1 AND hour_number=?2",
        params![hour.kind, hour.number],
    )?;
    Ok(())
}

struct Build {
    hour: Hour,
    revision: i64,
    attribution_revision: i64,
    main: bool,
    attribution: attribution::Projection,
    attribution_resolver: crate::attribution::Resolver,
    attribution_deferred: bool,
    after: Option<i64>,
    data: Data,
    audit: bool,
    ready: bool,
    deferred: bool,
    chunks: u64,
    spent_ms: u64,
    max_chunk_ms: u64,
    started_at_ms: i64,
}
/// Chunked fresh reductions. Read chunks and publication use separate transactions;
/// the persistent revision fences out any source write between those snapshots.
#[derive(Default)]
pub struct SummaryMaintenance {
    pub quota_hours: crate::quota_history::QuotaHourMaintenance,
    pending: Option<Build>,
    paid: paid::Maintenance,
    spans: valuation::surface::attribution_report::spans::Maintenance,
    prefer_audit: bool,
    finish_audit: bool,
    retry_after_ms: i64,
    /// Whether a dirty or stale hour was waiting when the last hour was
    /// chosen, even if the audit took that step.
    rebuild_backlog: bool,
    dirty_after: Option<Hour>,
    stale_after: Option<Hour>,
    #[cfg(test)]
    max_publication_rows: Option<usize>,
}
#[derive(Debug, Default)]
pub struct SummaryOutcome {
    pub published: bool,
    pub attribution_only: bool,
    pub audited: bool,
    pub mismatch: bool,
    pub examined: u64,
    pub audit_completed: bool,
    pub mismatches: u64,
    pub hours: u64,
    pub hour: Option<(i64, i64)>,
    pub deferred: bool,
    pub chunks: u64,
    pub spent_ms: u64,
    pub max_chunk_ms: u64,
    pub audit_elapsed_ms: i64,
}
fn revision(conn: &Connection, hour: Hour) -> Result<i64, ReportError> {
    Ok(conn
        .query_row(
            "SELECT revision FROM summary_hour WHERE kind=?1 AND hour_number=?2",
            params![hour.kind, hour.number],
            |row| row.get(0),
        )
        .optional()?
        .unwrap_or(0))
}
/// The key of the last event in the next chunk of `hour` after the key
/// cursor: the `CHUNK`th of the hour's later events in key order, or the
/// hour's final one. Null when none is left.
///
/// The selection is pinned to the time index. Given only
/// `event_key>cursor ORDER BY event_key LIMIT`, SQLite prefers the key range
/// because it already yields key order, and then tests the time of every later
/// event in the ledger until the page fills: on the last chunk of an old hour
/// that is all history after it. The time index reads only the hour's events.
fn page_end_sql(hour: Hour, after: Option<i64>) -> String {
    let time = hour.filter();
    let after = after.map_or_else(String::new, |key| format!(" AND event_key>{key}"));
    format!(
        "SELECT MAX(event_key) FROM (SELECT event_key FROM usage_event INDEXED BY usage_event_summary_time
            WHERE ({time}){after} ORDER BY event_key LIMIT {CHUNK})"
    )
}
/// The rows of one chunk: the hour's events with keys after the cursor up to
/// and including the page end, which are exactly the page `page_end_sql`
/// chose. Bounded on both sides, the key range holds no event after the page.
fn chunk_filter(hour: Hour, after: Option<i64>, last: i64) -> String {
    let after = after.map_or_else(String::new, |key| format!(" AND event_key>{key}"));
    format!(
        "({}){after} AND event_key<={last} ORDER BY event_key",
        hour.filter()
    )
}
fn stale_hour_sql(after: Option<Hour>) -> String {
    // SQLite can use the partial index only when the format is a literal
    // matching its predicate, not a bound parameter.
    let after = after.map_or_else(String::new, |hour| {
        format!(" AND (kind,hour_number)>({},{})", hour.kind, hour.number)
    });
    format!(
        "SELECT kind,hour_number FROM summary_hour INDEXED BY summary_hour_stale
         WHERE (built_revision IS NOT revision OR format_version IS NOT {FORMAT}){after}
           AND NOT EXISTS (SELECT 1 FROM summary_dirty_hour d
               WHERE d.kind=summary_hour.kind AND d.hour_number=summary_hour.hour_number)
         ORDER BY kind,hour_number LIMIT 1"
    )
}
/// The next hour to rebuild after a ledger write. An hour that still runs waits
/// until it has ended: each new call would make its summary stale again, so every
/// tick would read all of its calls. Reports take them from the ledger meanwhile.
fn next_dirty(
    conn: &Connection,
    after: Option<Hour>,
    now_ms: i64,
) -> Result<Option<Hour>, ReportError> {
    Ok(conn
        .query_row(
            "SELECT kind,hour_number FROM summary_dirty_hour
             WHERE (?1 IS NULL OR (kind,hour_number)>(?1,?2)) AND NOT (kind=0 AND hour_number>=?3)
             ORDER BY kind,hour_number LIMIT 1",
            params![
                after.map(|hour| hour.kind),
                after.map(|hour| hour.number),
                now_ms.div_euclid(HOUR_MS)
            ],
            |row| {
                Ok(Hour {
                    kind: row.get(0)?,
                    number: row.get(1)?,
                })
            },
        )
        .optional()?)
}
fn next_stale(conn: &Connection, after: Option<Hour>) -> Result<Option<Hour>, ReportError> {
    let read = |after| {
        conn.query_row(&stale_hour_sql(after), [], |row| {
            Ok(Hour {
                kind: row.get(0)?,
                number: row.get(1)?,
            })
        })
        .optional()
    };
    let next = read(after)?;
    Ok(if next.is_none() && after.is_some() {
        read(None)?
    } else {
        next
    })
}
fn next_audit(conn: &Connection) -> Result<Option<Hour>, ReportError> {
    let (kind, number): (Option<i64>, Option<i64>) = conn.query_row(
        "SELECT after_kind,after_hour FROM summary_audit_state WHERE id=1",
        [],
        |row| Ok((row.get(0)?, row.get(1)?)),
    )?;
    let after = match (kind, number) {
        (Some(kind), Some(number)) => Some(Hour { kind, number }),
        (None, None) => None,
        _ => return Err(ReportError::Integrity("summary audit cursor invalid")),
    };
    let mut candidates = Vec::new();
    if let Some(hour)=conn.query_row("SELECT kind,hour_number FROM summary_hour WHERE ?1 IS NULL OR kind>?1 OR (kind=?1 AND hour_number>?2)
        ORDER BY kind,hour_number LIMIT 1",params![after.map(|h|h.kind),after.map(|h|h.number)],|row|Ok(Hour{kind:row.get(0)?,number:row.get(1)?})).optional()? {candidates.push(hour);}
    if after.is_none_or(|hour| hour.kind == 0) {
        let minimum = after.map(|hour| (i128::from(hour.number) + 1) * i128::from(HOUR_MS));
        if minimum.is_none_or(|minimum| minimum <= i128::from(i64::MAX)) {
            let bound = minimum.and_then(|minimum| i64::try_from(minimum).ok());
            let time = match bound {
                Some(bound)=>conn.query_row("SELECT occurred_at_ms FROM usage_event WHERE occurred_at_ms>=?1 ORDER BY occurred_at_ms LIMIT 1",[bound],|row|row.get::<_,i64>(0)).optional()?,
                None=>conn.query_row("SELECT occurred_at_ms FROM usage_event WHERE occurred_at_ms IS NOT NULL ORDER BY occurred_at_ms LIMIT 1",[],|row|row.get::<_,i64>(0)).optional()?,
            };
            if let Some(time) = time {
                candidates.push(Hour {
                    kind: 0,
                    number: time.div_euclid(HOUR_MS),
                });
            }
        }
    }
    if after.is_none_or(|hour| hour.kind < 1)
        && conn.query_row(
            "SELECT EXISTS(SELECT 1 FROM usage_event WHERE occurred_at_ms IS NULL)",
            [],
            |row| row.get::<_, bool>(0),
        )?
    {
        candidates.push(Hour { kind: 1, number: 0 });
    }
    Ok(candidates.into_iter().min())
}
/// How an hour's stored rows compare with a fresh reduction of its calls.
enum Stored {
    Current,
    /// Correct, but built before account cells recorded their payer.
    WithoutPayers,
    /// Anything else, including an hour that names a wrong payer.
    Wrong,
}
fn compare_stored(stored: &Data, fresh: &Data) -> Result<Stored, ReportError> {
    Ok(if stored == fresh {
        Stored::Current
    } else if *stored == fresh.clone().without_account_payers()? {
        Stored::WithoutPayers
    } else {
        Stored::Wrong
    })
}
/// Whether the subscription report reads some of an hour's calls from the ledger
/// only because its cells leave out payers that `fresh` names.
///
/// The plans are loaded for each such hour, in the transaction that queues it, so
/// a plan or an account link recorded during an audit pass counts from the next
/// hour on. Calls that name no payer are left out, because a rebuild can't add one.
fn needs_payers(conn: &Connection, hour: Hour, fresh: &Data) -> Result<bool, ReportError> {
    if hour.kind == 1 {
        return Ok(false);
    }
    let accounts: BTreeSet<(&str, &str)> = fresh
        .cells
        .iter()
        .filter(|(key, cell)| {
            is_subscription(key) && key.2.is_some() && cell.subscription_complete > 0
        })
        .filter_map(|(key, _)| {
            key.0[Grouping::Provider as usize]
                .as_deref()
                .zip(key.0[Grouping::Account as usize].as_deref())
        })
        .collect();
    if accounts.is_empty() {
        return Ok(false);
    }
    let account_plans = load_subscriptions(conn, PlanLedger::Account)?;
    let credential_plans = load_subscriptions(conn, PlanLedger::Credential)?;
    let plans = SubscriptionMatches::new(conn, &account_plans, &credential_plans)?;
    let span = interval(hour)?;
    Ok(accounts
        .into_iter()
        .any(|(provider, account)| plans.summary_needs_payer(provider, account, span)))
}

/// Invalidate derived answers and leave an hour for normal summary rebuilding.
fn requeue_summary(tx: &Transaction<'_>, hour: Hour) -> Result<bool, ReportError> {
    let updated = tx.execute(
        "INSERT INTO summary_hour(kind,hour_number,revision)
         SELECT ?1,?2,1 WHERE NOT EXISTS (
             SELECT 1 FROM summary_dirty_hour WHERE kind=?1 AND hour_number=?2)
         ON CONFLICT(kind,hour_number) DO UPDATE SET revision=revision+1",
        params![hour.kind, hour.number],
    )?;
    if updated != 0 {
        tx.execute(
            "INSERT INTO summary_dirty_hour VALUES(?1,?2)",
            params![hour.kind, hour.number],
        )?;
    }
    Ok(updated != 0)
}

pub(crate) type ReadChunk<'a> = dyn FnMut() -> Result<bool, ReportError> + 'a;

impl SummaryMaintenance {
    pub fn read_span(
        &mut self,
        conn: &Connection,
        now_ms: i64,
        zone: Tz,
    ) -> Result<bool, ReportError> {
        if now_ms < self.retry_after_ms {
            return Ok(false);
        }
        self.spans.read(conn, now_ms, zone)
    }

    pub fn publish_span(&mut self, tx: &Transaction<'_>) -> Result<bool, ReportError> {
        self.spans.publish(tx)
    }

    pub fn read_paid(
        &mut self,
        conn: &Connection,
        now_ms: i64,
        zone: Tz,
    ) -> Result<bool, ReportError> {
        self.read_paid_with(conn, now_ms, zone, |work| work())
    }

    /// Apply `run` only to a selected paid hour, in the same read snapshot.
    /// `run` calls the supplied work exactly once.
    pub fn read_paid_with(
        &mut self,
        conn: &Connection,
        now_ms: i64,
        zone: Tz,
        run: impl FnOnce(&mut ReadChunk<'_>) -> Result<bool, ReportError>,
    ) -> Result<bool, ReportError> {
        if now_ms < self.retry_after_ms {
            return Ok(false);
        }
        self.paid.read(conn, now_ms, zone, run)
    }

    pub fn publish_paid(&mut self, tx: &Transaction<'_>) -> Result<bool, ReportError> {
        self.paid.publish(tx)
    }

    pub fn has_pending(&self) -> bool {
        self.pending.is_some()
    }
    /// True while hours wait to be rebuilt: dirty after ledger writes, or
    /// stale after a summary format change. The daily audit alone never
    /// counts, so a caller can spend extra time catching up without running
    /// the audit's read of the whole ledger faster on an ordinary day.
    pub fn rebuild_backlog(&self) -> bool {
        self.rebuild_backlog
    }
    pub fn defer_after_error(&mut self, now_ms: i64) {
        self.pending = None;
        self.finish_audit = false;
        self.rebuild_backlog = false;
        self.retry_after_ms = now_ms.saturating_add(HOUR_MS);
    }
    /// The caller holds a read snapshot for this chunk, never across ticks.
    pub fn read_chunk(&mut self, conn: &Connection, now_ms: i64) -> Result<bool, ReportError> {
        self.read_chunk_with(conn, now_ms, |work| work())
    }

    /// Apply `run` to a selected summary or audit chunk, not to the queue probes.
    /// `run` calls the supplied work exactly once in the same read snapshot.
    pub fn read_chunk_with(
        &mut self,
        conn: &Connection,
        now_ms: i64,
        run: impl FnOnce(&mut ReadChunk<'_>) -> Result<bool, ReportError>,
    ) -> Result<bool, ReportError> {
        if now_ms < self.retry_after_ms {
            self.rebuild_backlog = false;
            return Ok(false);
        }
        let started = std::time::Instant::now();
        if self.pending.is_none() {
            let due = conn.query_row(
                "SELECT next_due_ms<=?1 FROM summary_audit_state WHERE id=1",
                [now_ms],
                |row| row.get::<_, bool>(0),
            )?;
            let mut dirty = next_dirty(conn, self.dirty_after, now_ms)?;
            let other = if dirty.is_none() {
                // Give the other queues a turn before retrying any dirty hours
                // we passed, including hours that exceed the publication budget.
                [
                    next_stale(conn, self.stale_after)?,
                    attribution::next_summary(conn, self.stale_after)?,
                ]
                .into_iter()
                .flatten()
                .min_by_key(|hour| (self.stale_after.is_some_and(|after| *hour <= after), *hour))
            } else {
                None
            };
            if dirty.is_none() && other.is_none() && self.dirty_after.is_some() {
                dirty = next_dirty(conn, None, now_ms)?;
            }
            let next = dirty.or(other);
            // Counted whether or not this step goes to the audit instead,
            // which alternates with rebuilds while the audit is due.
            self.rebuild_backlog = next.is_some();
            let audit = due && (self.prefer_audit || next.is_none());
            let hour = if audit { next_audit(conn)? } else { next };
            let Some(hour) = hour else {
                self.finish_audit = audit;
                return Ok(audit);
            };
            if !audit {
                if dirty.is_some() {
                    self.dirty_after = Some(hour);
                } else {
                    // A deferred hour stays stale; rotate past it so later
                    // hours can rebuild within the publication row budget.
                    self.stale_after = Some(hour);
                    self.dirty_after = None;
                }
            }
            self.pending = Some(Build {
                hour,
                revision: revision(conn, hour)?,
                attribution_revision: attribution::own_revision(conn, hour)?,
                main: !attribution::summary_current(conn, hour)?,
                attribution: attribution::Projection::default(),
                attribution_resolver: crate::attribution::Resolver::default(),
                attribution_deferred: false,
                after: None,
                data: Data::default(),
                audit,
                ready: false,
                deferred: false,
                chunks: 0,
                spent_ms: 0,
                max_chunk_ms: 0,
                started_at_ms: now_ms,
            });
        }
        run(&mut || self.reduce_chunk(conn, started))
    }

    fn reduce_chunk(
        &mut self,
        conn: &Connection,
        started: std::time::Instant,
    ) -> Result<bool, ReportError> {
        let mut build = self
            .pending
            .take()
            .ok_or(ReportError::Integrity("summary build absent"))?;
        if build.revision != revision(conn, build.hour)? {
            return Ok(false);
        }
        // Attribution changes invalidate only its projection; ordinary ledger
        // counters can still finish against the unchanged main revision.
        if !build.audit
            && build.attribution_revision != attribution::own_revision(conn, build.hour)?
        {
            if !build.main {
                return Ok(false);
            }
            build.attribution_deferred = true;
        }
        let last = conn.query_row(&page_end_sql(build.hour, build.after), [], |row| {
            row.get::<_, Option<i64>>(0)
        })?;
        // An empty page reduces nothing, so it is not read.
        let count = match last {
            Some(last) => {
                let filter = chunk_filter(build.hour, build.after, last);
                if build.audit {
                    build.data.observe(conn, &filter, true)?
                } else {
                    let result = attribution::observe(
                        &mut build.data,
                        &mut build.attribution,
                        conn,
                        &filter,
                        &mut build.attribution_resolver,
                    );
                    // A fault can leave this as the only dirty hour. Give a
                    // due audit its turn even if this rebuild never finishes.
                    if result.as_ref().is_err_and(PaidExtraError::is_integrity) {
                        self.prefer_audit = true;
                    }
                    result?
                }
            }
            None => 0,
        };
        build.after = last;
        let max_publication_rows = MAX_PUBLICATION_ROWS;
        #[cfg(test)]
        let max_publication_rows = self.max_publication_rows.unwrap_or(max_publication_rows);
        let main_rows = build.data.cells.len()
            + build.data.quantities.len()
            + build.data.money.len()
            + build.data.frequencies.len();
        // A new projection must not make an ordinary hour unpublishable. If
        // their combined writes exceed the budget, publish main cells now and
        // let the attribution-only backlog spend a separate bounded commit.
        build.attribution_deferred |=
            build.main && main_rows + build.attribution.len() > max_publication_rows;
        build.deferred = !build.audit
            && if build.main {
                main_rows
            } else {
                build.attribution.len()
            } > max_publication_rows;
        build.ready = count < CHUNK || build.deferred;
        let spent =
            u64::try_from(started.elapsed().as_millis()).map_err(|_| ReportError::Arithmetic)?;
        add_count(&mut build.chunks, 1)?;
        add_count(&mut build.spent_ms, spent)?;
        build.max_chunk_ms = build.max_chunk_ms.max(spent);
        let ready = build.ready;
        self.pending = Some(build);
        Ok(ready)
    }
    /// Publication and dirty removal are one ordered writer transaction.
    pub fn publish(
        &mut self,
        tx: &Transaction<'_>,
        now_ms: i64,
    ) -> Result<SummaryOutcome, ReportError> {
        let started = std::time::Instant::now();
        if self.finish_audit {
            self.finish_audit = false;
            let (examined, mismatches, hours,chunks,spent_ms,max_chunk_ms,started_at) = tx.query_row(
                "SELECT examined,mismatches,hours,chunks,spent_ms,max_chunk_ms,started_at_ms FROM summary_audit_state WHERE id=1",
                [],
                |row| Ok((read_sql_integer(row, 0)?, read_sql_integer(row, 1)?, read_sql_integer(row, 2)?,read_sql_integer(row, 3)?,read_sql_integer(row, 4)?,read_sql_integer(row, 5)?,row.get::<_,Option<i64>>(6)?)),
            )?;
            tx.execute("UPDATE summary_audit_state SET after_kind=NULL,after_hour=NULL,next_due_ms=?1,examined=0,mismatches=0,hours=0,chunks=0,spent_ms=0,max_chunk_ms=0,started_at_ms=NULL WHERE id=1",[now_ms.saturating_add(AUDIT_INTERVAL_MS)])?;
            return Ok(SummaryOutcome {
                audited: true,
                audit_completed: true,
                examined,
                mismatches,
                hours,
                chunks,
                spent_ms,
                max_chunk_ms,
                audit_elapsed_ms: started_at.map_or(0, |start| now_ms.saturating_sub(start).max(0)),
                ..SummaryOutcome::default()
            });
        }
        let Some(build) = self.pending.take() else {
            return Ok(SummaryOutcome::default());
        };
        let attribution_changed = !build.audit
            && build.attribution_revision != attribution::own_revision(tx, build.hour)?;
        if !build.ready
            || build.revision != revision(tx, build.hour)?
            || (attribution_changed && !build.main)
        {
            return Ok(SummaryOutcome::default());
        }
        let mut outcome = SummaryOutcome {
            examined: build.data.events,
            hour: Some((build.hour.kind, build.hour.number)),
            chunks: build.chunks,
            spent_ms: build.spent_ms,
            max_chunk_ms: build.max_chunk_ms,
            ..SummaryOutcome::default()
        };
        if build.deferred {
            outcome.deferred = true;
            self.prefer_audit = true;
            return Ok(outcome);
        }
        if build.audit {
            let dirty = tx.query_row(
                "SELECT EXISTS(SELECT 1 FROM summary_dirty_hour WHERE kind=?1 AND hour_number=?2)",
                params![build.hour.kind, build.hour.number],
                |row| row.get::<_, bool>(0),
            )?;
            let metadata=tx.query_row("SELECT built_revision,format_version,events_total FROM summary_hour WHERE kind=?1 AND hour_number=?2",params![build.hour.kind,build.hour.number],|row|Ok((row.get::<_,Option<i64>>(0)?,row.get::<_,Option<i64>>(1)?,read_sql_integer::<u64>(row, 2)?))).optional().ok().flatten();
            // A malformed derived payload is a rebuild request, never a zero total.
            let credit_fault = build
                .data
                .cells
                .values()
                .any(|cell| cell.credit_fault.is_some());
            let cached = if !credit_fault
                && metadata == Some((Some(build.revision), Some(FORMAT), build.data.events))
            {
                stored(tx, build.hour)
                    .and_then(|cached| compare_stored(&cached, &build.data))
                    .unwrap_or(Stored::Wrong)
            } else {
                Stored::Wrong
            };
            // Known revision or format staleness is ordinary rebuild work,
            // not evidence that a clean summary differs from base facts.
            let known_stale = metadata.is_some_and(|(revision, format, _)| {
                revision != Some(build.revision) || format != Some(FORMAT)
            });
            let waiting = dirty || known_stale;
            if !dirty
                && (credit_fault
                    || (!known_stale && (build.revision == 0 || matches!(cached, Stored::Wrong))))
            {
                outcome.mismatch = requeue_summary(tx, build.hour)?;
            } else if !waiting
                && matches!(cached, Stored::WithoutPayers)
                && needs_payers(tx, build.hour, &build.data)?
            {
                // The stored figures are right and the calls haven't changed, so
                // this is no mismatch and the hour keeps its revision. A new one
                // would also rebuild everything else derived from these calls.
                tx.execute(
                    "INSERT OR IGNORE INTO summary_dirty_hour VALUES(?1,?2)",
                    params![build.hour.kind, build.hour.number],
                )?;
            }
            let spent = u64::try_from(started.elapsed().as_millis())
                .map_err(|_| ReportError::Arithmetic)?;
            add_count(&mut outcome.spent_ms, spent)?;
            outcome.max_chunk_ms = outcome.max_chunk_ms.max(spent);
            tx.execute("UPDATE summary_audit_state SET after_kind=?1,after_hour=?2,examined=examined+?3,mismatches=mismatches+?4,hours=hours+1,chunks=chunks+?5,spent_ms=spent_ms+?6,max_chunk_ms=MAX(max_chunk_ms,?7),started_at_ms=COALESCE(started_at_ms,?8) WHERE id=1",params![build.hour.kind,build.hour.number,sql_integer(build.data.events)?,i64::from(outcome.mismatch),sql_integer(outcome.chunks)?,sql_integer(outcome.spent_ms)?,sql_integer(outcome.max_chunk_ms)?,build.started_at_ms])?;
            outcome.audited = true;
            self.prefer_audit = false;
        } else {
            if build.main {
                replace(tx, build.hour, build.revision, &build.data)?;
            }
            if !build.attribution_deferred && !attribution_changed {
                build.attribution.replace(
                    tx,
                    build.hour,
                    build.revision,
                    build.attribution_revision,
                )?;
            }
            outcome.published = true;
            outcome.attribution_only = !build.main;
            self.prefer_audit = true;
        }
        Ok(outcome)
    }
}

struct Frame<'c> {
    cells: Vec<(i64, Hour, Key, Cell)>,
    clean: BTreeSet<Hour>,
    dirty: String,
    dirty_hours: Vec<Hour>,
    live: Data,
    values: Values<'c>,
}
fn merge_map(
    target: &mut BTreeMap<String, u64>,
    source: &BTreeMap<String, u64>,
) -> Result<(), ReportError> {
    for (name, count) in source {
        add_count(target.entry(name.clone()).or_default(), *count)?;
    }
    Ok(())
}
impl Cell {
    fn add_paid_extras(&mut self, extras: PaidExtrasSum) -> Result<(), ReportError> {
        self.paid_extras
            .get_or_insert_with(Default::default)
            .checked_add(extras)
    }

    fn merge_recorded(&mut self, other: &Self) -> Result<(), ReportError> {
        self.merge(other)?;
        if let Some(extras) = other.paid_extras.as_deref() {
            self.add_paid_extras(*extras)?;
        }
        self.credit_fault = self.credit_fault.or(other.credit_fault);
        Ok(())
    }

    fn selected_paid_extras(&self) -> Result<PaidExtrasSum, ReportError> {
        if let Some(fault) = self.credit_fault {
            return Err(fault.into());
        }
        Ok(self.paid_extras.as_deref().copied().unwrap_or_default())
    }

    fn merge(&mut self, other: &Self) -> Result<(), ReportError> {
        macro_rules! counts {($($field:ident),*)=>{$(add_count(&mut self.$field,other.$field)?;)*};}
        counts!(
            events,
            priced,
            measurements,
            zero_measurements,
            budget_uncertain,
            priced_measurements,
            head_contributions,
            work_unknown,
            subscription_complete,
            subscription_missing_account,
            covered_measurements
        );
        sum(&mut self.heads, other.heads)?;
        sum(&mut self.adjustments, other.adjustments)?;
        sum(&mut self.total, other.total)?;
        min(&mut self.oldest, other.oldest);
        merge_map(&mut self.reasons, &other.reasons)?;
        merge_map(&mut self.declines, &other.declines)?;
        merge_map(&mut self.work_excluded, &other.work_excluded)?;
        Ok(())
    }
    fn staleness(&self, now_ms: i64) -> RateStaleness {
        RateStaleness {
            as_of_ms: now_ms,
            oldest_resolved_at_ms: self.oldest,
            age_ms: self.oldest.map(|old| now_ms.saturating_sub(old)),
            priced_measurements: self.priced_measurements,
            measurements_total: self.measurements,
        }
    }
}
fn eligible(revision: i64, built: Option<i64>, version: Option<i64>, dirty: bool) -> bool {
    built == Some(revision) && version == Some(FORMAT) && !dirty
}
fn disjunction(parts: &[String]) -> String {
    match parts.len() {
        0 => "0".into(),
        1 => parts[0].clone(),
        count => {
            let middle = count / 2;
            format!(
                "({}) OR ({})",
                disjunction(&parts[..middle]),
                disjunction(&parts[middle..])
            )
        }
    }
}
/// Reads the clean summary hours, with live reductions of the dirty ones.
///
/// `select` names the cells the caller reads; only those are kept. Every cell
/// of every clean hour is still decoded and checked: an undecodable payload,
/// an unknown dictionary id or cell events that don't add up to the hour's
/// `events_total` mean the summary was changed outside `replace`, and such an
/// hour is reduced from the ledger instead (or the whole read errors and the
/// caller falls back to the ledger). Every cell in the selected time range
/// is checked; skipping hours without a selected cell would miss a selected
/// cell that was deleted out of band.
fn frame<'c>(
    conn: &'c Connection,
    seam: impl FnMut(Hour, &Key, &Cell) -> Result<bool, ReportError>,
    live_data: bool,
    select: impl Fn(&Key) -> bool,
) -> Result<Option<Frame<'c>>, ReportError> {
    scoped_frame(conn, seam, live_data, select, None)
}
fn scoped_frame<'c>(
    conn: &'c Connection,
    mut seam: impl FnMut(Hour, &Key, &Cell) -> Result<bool, ReportError>,
    live_data: bool,
    select: impl Fn(&Key) -> bool,
    range: Option<(i64, i64)>,
) -> Result<Option<Frame<'c>>, ReportError> {
    if !conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE type='table' AND name='summary_hour')",
        [],
        |row| row.get::<_, bool>(0),
    )? {
        return Ok(None);
    }
    let mut hours = BTreeMap::new();
    let mut clean = BTreeSet::new();
    let scope = range.map_or(String::new(), |_| {
        " WHERE h.kind=0 AND h.hour_number BETWEEN ?1 AND ?2".into()
    });
    let parameters: Vec<i64> = range.map_or_else(Vec::new, |(from, to)| {
        vec![from.div_euclid(HOUR_MS), (to - 1).div_euclid(HOUR_MS)]
    });
    let mut statement=conn.prepare(&format!("SELECT h.kind,h.hour_number,h.events_total,h.revision,h.built_revision,h.format_version,d.kind
        FROM summary_hour h LEFT JOIN summary_dirty_hour d USING(kind,hour_number){scope}"))?;
    let mut rows = statement.query(rusqlite::params_from_iter(&parameters))?;
    while let Some(row) = rows.next()? {
        let hour = Hour {
            kind: row.get(0)?,
            number: row.get(1)?,
        };
        hours.insert(hour, read_sql_integer::<u64>(row, 2)?);
        if eligible(
            row.get(3)?,
            row.get(4)?,
            row.get(5)?,
            row.get::<_, Option<i64>>(6)?.is_some(),
        ) {
            clean.insert(hour);
        }
    }
    if clean.is_empty() {
        return Ok(None);
    }
    let mut values = Values::new(conn);
    let mut cells = Vec::new();
    let mut observed = BTreeMap::new();
    let mut split = BTreeSet::new();
    let scope = scope.replace("h.", "c.");
    let mut statement=conn.prepare(&format!("SELECT c.cell_id,c.kind,c.hour_number,c.provider,c.model,c.account,c.auth_selection,c.charge_basis,c.work_class,c.project,c.producer,c.runner,c.harness,c.currency,c.payload,c.paying_credential
        FROM summary_cell c{scope}"))?;
    let mut rows = statement.query(rusqlite::params_from_iter(&parameters))?;
    // Validate every clean cell in bounded batches so dictionary ids can be
    // resolved together without buffering excluded payloads from the whole range.
    const CELL_BATCH: usize = 64;
    let mut batch = Vec::with_capacity(CELL_BATCH);
    loop {
        while batch.len() < CELL_BATCH {
            let Some(row) = rows.next()? else { break };
            let hour = Hour {
                kind: row.get(1)?,
                number: row.get(2)?,
            };
            if clean.contains(&hour) {
                batch.push((hour, RawCell::read(row)?));
            }
        }
        if batch.is_empty() {
            break;
        }
        values.preload_ids(batch.iter().flat_map(|(_, cell)| cell.dictionary))?;
        for (hour, row) in batch.drain(..) {
            let key = row.key(&mut values)?;
            let cell = decode(&row.payload)?;
            add_count(observed.entry(hour).or_default(), cell.events)?;
            if seam(hour, &key, &cell)? {
                split.insert(hour);
            }
            if select(&key) {
                cells.push((row.id, hour, key, cell));
            }
        }
    }
    for hour in &clean {
        if observed.get(hour).copied().unwrap_or(0) != hours[hour] {
            split.insert(*hour);
        }
    }
    for hour in split {
        clean.remove(&hour);
    }
    if clean.is_empty() {
        return Ok(None);
    }
    cells.retain(|(_, hour, _, _)| clean.contains(hour));
    let dirty_hours: Vec<_> = hours
        .keys()
        .filter(|hour| !clean.contains(hour))
        .copied()
        .collect();
    let dirty = if dirty_hours.is_empty() {
        "0".into()
    } else {
        let parts = dirty_hours
            .iter()
            .map(|hour| format!("({})", hour.filter()))
            .collect::<Vec<_>>();
        disjunction(&parts)
    };
    if dirty != "0" {
        let dirty_events = conn.query_row(
            &format!("SELECT COUNT(*) FROM usage_event WHERE {dirty}"),
            [],
            |row| read_sql_integer::<u64>(row, 0),
        )?;
        let clean_events = clean.iter().try_fold(0_u64, |sum, hour| {
            sum.checked_add(hours[hour]).ok_or(ReportError::Arithmetic)
        })?;
        if u128::from(dirty_events) > u128::from(clean_events) * 3 {
            return Ok(None);
        }
    }
    let mut live = Data::default();
    if live_data && dirty != "0" {
        live.observe(conn, &dirty, false)?;
    }
    Ok(Some(Frame {
        cells,
        clean,
        dirty,
        dirty_hours,
        live,
        values,
    }))
}
fn totals(frame: &Frame) -> Result<Cell, ReportError> {
    let mut total = Cell::default();
    for (_, _, _, cell) in &frame.cells {
        total.merge(cell)?;
    }
    for cell in frame.live.cells.values() {
        total.merge(cell)?;
    }
    Ok(total)
}

pub(super) fn coverage(
    conn: &Connection,
    now_ms: i64,
) -> Result<Option<LedgerCoverage>, ReportError> {
    let Some(frame) = frame(conn, |_, _, _| Ok(false), true, |_| true)? else {
        return Ok(None);
    };
    let total = totals(&frame)?;
    let undated = frame
        .cells
        .iter()
        .filter(|(_, hour, _, _)| hour.kind == 1)
        .try_fold(0_u64, |sum, (_, _, _, cell)| {
            sum.checked_add(cell.events).ok_or(ReportError::Arithmetic)
        })?;
    let live_undated = if frame.dirty == "0" {
        0
    } else {
        conn.query_row(
            &format!(
                "SELECT COUNT(*) FROM usage_event WHERE occurred_at_ms IS NULL AND ({})",
                frame.dirty
            ),
            [],
            |row| read_sql_integer::<u64>(row, 0),
        )?
    };
    Ok(Some(LedgerCoverage {
        broca_segment_usage_mismatches: crate::broca::segment_usage_mismatches(conn)?,
        thalamus_payer: load_thalamus_payer_coverage(conn)?,
        set_aside_by_source: load_set_aside_coverage(conn)?,
        skipped_local_by_source: load_skipped_local_coverage(conn)?,
        events_total: total.events,
        events_unpriced: total
            .events
            .checked_sub(total.priced)
            .ok_or(ReportError::Arithmetic)?,
        events_undated: undated
            .checked_add(live_undated)
            .ok_or(ReportError::Arithmetic)?,
        zero_measurement_events: total.zero_measurements,
        unpriced_events_by_reason: total.reasons.clone(),
        unpriced_measurements_by_reason: total.declines.clone(),
        ingest_freshness: load_ingest_freshness(conn)?,
        rate_staleness: total.staleness(now_ms),
        capacity: CapacityCoverage {
            labeled_windows: crate::capacity::windows(conn)?,
            provider_readings: load_provider_capacity_readings(conn)?,
        },
    }))
}
fn weighted_rank(values: &BTreeMap<i64, u64>, percentile: usize) -> Option<i64> {
    let n = values
        .values()
        .try_fold(0_u64, |sum, count| sum.checked_add(*count))?;
    let n = usize::try_from(n).ok()?;
    if n == 0 {
        return None;
    }
    let rank = u64::try_from(percentile.checked_mul(n)?.div_ceil(100).max(1)).ok()?;
    let mut count = 0_u64;
    for (value, n) in values {
        count = count.checked_add(*n)?;
        if count >= rank {
            return Some(*value);
        }
    }
    None
}
pub(super) fn workclass(conn: &Connection) -> Result<Option<WorkClassReport>, ReportError> {
    let cortexkit_only = |key: &Key| {
        let producer = key.0[Grouping::Producer as usize]
            .as_deref()
            .unwrap_or_default();
        crate::usage_origin::Origin::CortexKit
            .includes(producer, key.0[Grouping::Runner as usize].as_deref())
    };
    let Some(mut frame) = frame(
        conn,
        |hour, key, cell| {
            if hour.kind != 0 || cell.priced == 0 || key.1.is_none() {
                return Ok(false);
            }
            // Stored cost frequencies do not key by runner, so a clean hour with
            // a currency-bearing, priced outside cell falls back to a live
            // reduction of that hour with the origin test in SQL.
            Ok(!cortexkit_only(key))
        },
        false,
        cortexkit_only,
    )?
    else {
        return Ok(None);
    };
    if frame.dirty != "0" {
        let origin_sql = usage_origin::event_sql(crate::usage_origin::Origin::CortexKit);
        frame
            .live
            .observe(conn, &format!("({}) AND {origin_sql}", frame.dirty), false)?;
    }
    type Group = (String, Option<String>, Option<String>);
    let mut groups: BTreeMap<Group, Cell> = BTreeMap::new();
    for (_, _, key, cell) in &frame.cells {
        let producer = key.0[Grouping::Producer as usize]
            .clone()
            .ok_or(ReportError::Integrity("summary producer absent"))?;
        groups
            .entry((
                producer,
                key.0[Grouping::WorkClass as usize].clone(),
                key.1.clone(),
            ))
            .or_default()
            .merge(cell)?;
    }
    for (key, cell) in &frame.live.cells {
        let producer = key.0[Grouping::Producer as usize]
            .clone()
            .ok_or(ReportError::Integrity("summary producer absent"))?;
        groups
            .entry((
                producer,
                key.0[Grouping::WorkClass as usize].clone(),
                key.1.clone(),
            ))
            .or_default()
            .merge(cell)?;
    }
    let mut frequencies: BTreeMap<Group, BTreeMap<i64, u64>> = BTreeMap::new();
    let mut add = |key: FrequencyKey, n: u64| -> Result<(), ReportError> {
        add_count(
            frequencies
                .entry((key.0, key.1, Some(key.2)))
                .or_default()
                .entry(key.3)
                .or_default(),
            n,
        )
    };
    for (key, n) in &frame.live.frequencies {
        add(key.clone(), *n)?;
    }
    let mut statement=conn.prepare("SELECT kind,hour_number,producer,work_class,currency,nanos,samples FROM summary_cost_frequency")?;
    let mut rows = statement.query([])?;
    while let Some(row) = rows.next()? {
        if frame.clean.contains(&Hour {
            kind: row.get(0)?,
            number: row.get(1)?,
        }) {
            let producer = value(&mut frame.values, row.get(2)?)?
                .ok_or(ReportError::Integrity("summary producer absent"))?;
            let currency = value(&mut frame.values, row.get(4)?)?
                .ok_or(ReportError::Integrity("summary currency absent"))?;
            add(
                (
                    producer,
                    value(&mut frame.values, row.get(3)?)?,
                    currency,
                    row.get(5)?,
                ),
                read_sql_integer(row, 6)?,
            )?;
        }
    }
    let mut labels: BTreeMap<String, LabelCounts> = BTreeMap::new();
    let mut result = Vec::new();
    for ((producer, work_class, currency), cell) in groups {
        let label = labels.entry(producer.clone()).or_default();
        add_count(&mut label.events_total, cell.events)?;
        if work_class.as_deref().is_some_and(|label| !label.is_empty()) {
            add_count(&mut label.events_labelled, cell.events)?;
        }
        let samples = frequencies
            .remove(&(producer.clone(), work_class.clone(), currency.clone()))
            .unwrap_or_default();
        let n = samples.values().try_fold(0_u64, |sum, n| {
            sum.checked_add(*n).ok_or(ReportError::Arithmetic)
        })?;
        let mut reasons = cell.work_excluded;
        if cell.work_unknown > 0 {
            add_count(
                reasons.entry("currency_unknown".into()).or_default(),
                cell.work_unknown,
            )?;
        }
        result.push(WorkClassRow {
            producer,
            work_class,
            currency,
            events_total: cell.events,
            cost_sample_n: n,
            excluded_from_sample: ExcludedSample {
                events: cell.events.checked_sub(n).ok_or(ReportError::Arithmetic)?,
                of_events: cell.events,
                reasons,
            },
            p50_nanos: weighted_rank(&samples, 50),
            p90_nanos: weighted_rank(&samples, 90),
        });
    }
    let producers = labels
        .into_iter()
        .map(|(producer, label)| ProducerLabelCoverage {
            producer,
            events_total: label.events_total,
            events_labelled: label.events_labelled,
            events_unlabelled: label.events_total - label.events_labelled,
            reports_labels: label.events_labelled > 0,
        })
        .collect();
    Ok(Some(WorkClassReport {
        rows: result,
        producers,
    }))
}

fn interval(hour: Hour) -> Result<(i64, i64), ReportError> {
    let start = i128::from(hour.number) * i128::from(HOUR_MS);
    Ok((
        i64::try_from(start).map_err(|_| ReportError::Calendar)?,
        i64::try_from(start + i128::from(HOUR_MS) - 1).map_err(|_| ReportError::Calendar)?,
    ))
}
fn calendar_bucket(ms: i64, timezone: Tz, grain: Grain) -> Result<(i64, i64), ReportError> {
    bucket_bounds(ms, timezone, grain)
}
#[derive(Default)]
struct SpendBucket {
    quantities: Quantities,
    population: Cell,
    paid_extras: PaidExtrasSum,
    total: i128,
    metered: i128,
}
#[cfg(test)]
pub(super) fn spend(
    conn: &Connection,
    request: &ReportRequest,
    now_ms: i64,
    paid_extras: bool,
) -> Result<Option<SpendReport>, ReportError> {
    spend_parsed(
        conn,
        &ParsedReport::read(conn, request)?,
        now_ms,
        paid_extras,
    )
}

pub(super) fn spend_parsed(
    conn: &Connection,
    parsed: &ParsedReport,
    now_ms: i64,
    paid_extras: bool,
) -> Result<Option<SpendReport>, ReportError> {
    use chrono::Offset;
    let grain = parsed.grain;
    let timezone = parsed.timezone;
    let grouping = &parsed.grouping;
    let mut seams = BTreeMap::new();
    let Some(mut frame) = scoped_frame(
        conn,
        |hour, _, _| {
            if hour.kind == 1 {
                return Ok(false);
            }
            if let Some(seam) = seams.get(&hour) {
                return Ok(*seam);
            }
            let (from, to) = interval(hour)?;
            let start = DateTime::<Utc>::from_timestamp_millis(from)
                .ok_or(ReportError::Calendar)?
                .with_timezone(&timezone);
            let end = DateTime::<Utc>::from_timestamp_millis(to)
                .ok_or(ReportError::Calendar)?
                .with_timezone(&timezone);
            // An offset transition splits an hour even when its endpoints share a local date.
            let seam = start.offset().fix() != end.offset().fix()
                || calendar_bucket(from, timezone, grain)? != calendar_bucket(to, timezone, grain)?;
            seams.insert(hour, seam);
            Ok(seam)
        },
        false,
        |key| parsed.selects(&key.0),
        parsed.range,
    )?
    else {
        return Ok(None);
    };
    let base = spend_report_base_parsed(
        conn,
        parsed,
        now_ms,
        Some(&frame.dirty),
        paid_extras && frame.dirty != "0",
    )?;
    let mut buckets: BTreeMap<BucketKey, SpendBucket> = BTreeMap::new();
    for row in base.rows {
        let key = BucketKey {
            start_ms: row.bucket_start_ms,
            end_ms: row.bucket_end_ms,
            grouping: grouping
                .iter()
                .map(|dimension| {
                    (
                        dimension.name().to_string(),
                        row.grouping[dimension.name()].clone(),
                    )
                })
                .collect(),
            currency: row.currency,
        };
        let bucket = buckets.entry(key).or_default();
        bucket.quantities.merge(&row.quantities)?;
        bucket.paid_extras.add_reported(row.paid_extras)?;
        sum(&mut bucket.total, i128::from(row.total_nanos))?;
        sum(&mut bucket.metered, i128::from(row.metered_nanos))?;
        let cell = Cell {
            events: row.events_total,
            priced: row.events_priced,
            measurements: row.measurements_total,
            zero_measurements: row.zero_measurement_events,
            reasons: row.unpriced_events_by_reason,
            declines: row.unpriced_measurements_by_reason,
            ..Cell::default()
        };
        bucket.population.merge(&cell)?;
    }
    let mut undated = base.undated.events_undated;
    let mut events = base.undated.events_report_total;
    let mut staleness = Cell {
        measurements: base.rate_staleness.measurements_total,
        priced_measurements: base.rate_staleness.priced_measurements,
        oldest: base.rate_staleness.oldest_resolved_at_ms,
        ..Cell::default()
    };
    let cell_ids = frame
        .cells
        .iter()
        .filter(|(_, h, _, _)| h.kind == 0)
        .map(|(id, _, _, _)| id.to_string())
        .collect::<Vec<_>>()
        .join(",");
    let mut cell_quantities: BTreeMap<i64, Quantities> = BTreeMap::new();
    if !cell_ids.is_empty() {
        let mut stmt = conn.prepare(&format!("SELECT cell_id,unit,role,exponent,units,observations,stated_observations FROM summary_quantity WHERE cell_id IN ({cell_ids})"))?;
        struct RawQuantity {
            cell: i64,
            unit: i64,
            role: i64,
            exponent: i32,
            units: String,
            observations: u64,
            stated: u64,
        }
        let quantities = stmt
            .query_map([], |row| {
                Ok(RawQuantity {
                    cell: row.get(0)?,
                    unit: row.get(1)?,
                    role: row.get(2)?,
                    exponent: row.get(3)?,
                    units: row.get(4)?,
                    observations: read_sql_integer(row, 5)?,
                    stated: read_sql_integer(row, 6)?,
                })
            })?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        frame.values.preload_ids(
            quantities
                .iter()
                .flat_map(|quantity| [quantity.unit, quantity.role]),
        )?;
        for quantity in quantities {
            let unit = value(&mut frame.values, quantity.unit)?
                .ok_or(ReportError::Integrity("summary quantity unit absent"))?;
            let role = value(&mut frame.values, quantity.role)?
                .ok_or(ReportError::Integrity("summary quantity role absent"))?;
            let unknown = quantity.observations.checked_sub(quantity.stated).ok_or(
                ReportError::Integrity("summary stated count exceeds observations"),
            )?;
            cell_quantities.entry(quantity.cell).or_default().observe(
                &role,
                &unit,
                if quantity.stated == 0 {
                    None
                } else {
                    Some((parse_exact(quantity.units)?, quantity.exponent))
                },
                unknown,
            )?;
        }
    }
    for (cell_id, hour, key, cell) in frame.cells {
        add_count(&mut events, cell.events)?;
        add_count(&mut staleness.measurements, cell.measurements)?;
        add_count(&mut staleness.priced_measurements, cell.priced_measurements)?;
        min(&mut staleness.oldest, cell.oldest);
        let extras = if paid_extras {
            cell.selected_paid_extras()?
        } else {
            PaidExtrasSum::default()
        };
        if hour.kind == 1 {
            add_count(&mut undated, cell.events)?;
            continue;
        }
        let (start_ms, end_ms) = calendar_bucket(interval(hour)?.0, timezone, grain)?;
        let bucket = buckets
            .entry(BucketKey {
                start_ms,
                end_ms,
                grouping: grouping
                    .iter()
                    .map(|dimension| {
                        (
                            dimension.name().to_string(),
                            key.0[*dimension as usize].clone(),
                        )
                    })
                    .collect(),
                currency: key.1,
            })
            .or_default();
        if let Some(quantities) = cell_quantities.remove(&cell_id) {
            bucket.quantities.merge(&quantities)?;
        }
        sum(&mut bucket.total, cell.total)?;
        if key.0[Grouping::ChargeBasis as usize].as_deref() == Some("metered_api") {
            sum(&mut bucket.metered, cell.total)?;
        }
        bucket.population.merge(&cell)?;
        bucket.paid_extras.checked_add(extras)?;
    }
    let mut rows = Vec::new();
    let mut headline: BTreeMap<Option<String>, SpendTotal> = BTreeMap::new();
    let mut headline_figures: BTreeMap<Option<String>, (Quantities, PaidExtrasSum)> =
        BTreeMap::new();
    for (key, bucket) in buckets {
        let (quantities, extras) = headline_figures.entry(key.currency.clone()).or_default();
        quantities.merge(&bucket.quantities)?;
        extras.checked_add(bucket.paid_extras)?;
        let cell = bucket.population;
        let row = SpendRow {
            valuation: Default::default(),
            usage: bucket.quantities.render()?,
            quantities: bucket.quantities,
            bucket_start_ms: key.start_ms,
            bucket_end_ms: key.end_ms,
            grouping: key.grouping.into_iter().collect(),
            worker_checkouts: 0,
            currency: key.currency,
            total_nanos: i64::try_from(bucket.total).map_err(|_| ReportError::Arithmetic)?,
            metered_nanos: i64::try_from(bucket.metered).map_err(|_| ReportError::Arithmetic)?,
            paid_extras: bucket.paid_extras.finish()?,
            events_total: cell.events,
            events_priced: cell.priced,
            events_unpriced: cell
                .events
                .checked_sub(cell.priced)
                .ok_or(ReportError::Arithmetic)?,
            cost_sample_n: cell.priced,
            zero_measurement_events: cell.zero_measurements,
            measurements_total: cell.measurements,
            unpriced_events_by_reason: cell.reasons,
            unpriced_measurements_by_reason: cell.declines,
        };
        let total = headline
            .entry(row.currency.clone())
            .or_insert_with(|| SpendTotal {
                allowance_credit: None,
                valuation: Default::default(),
                usage: UsageQuantities::default(),
                currency: row.currency.clone(),
                total_nanos: 0,
                metered_nanos: 0,
                paid_extras: None,
                events_total: 0,
                events_priced: 0,
                events_unpriced: 0,
                cost_sample_n: 0,
                zero_measurement_events: 0,
            });
        total.total_nanos = checked_add(total.total_nanos, row.total_nanos)?;
        total.metered_nanos = checked_add(total.metered_nanos, row.metered_nanos)?;
        add_count(&mut total.events_total, row.events_total)?;
        add_count(&mut total.events_priced, row.events_priced)?;
        add_count(&mut total.events_unpriced, row.events_unpriced)?;
        add_count(&mut total.cost_sample_n, row.cost_sample_n)?;
        add_count(
            &mut total.zero_measurement_events,
            row.zero_measurement_events,
        )?;
        rows.push(row);
    }
    for (currency, (quantities, extras)) in headline_figures {
        let total = headline
            .get_mut(&currency)
            .ok_or(ReportError::Integrity("headline currency absent"))?;
        total.usage = quantities.render()?;
        total.paid_extras = extras.finish()?;
    }
    let mut reasons = BTreeMap::new();
    if undated > 0 {
        reasons.insert("missing_occurred_at".into(), undated);
    }
    Ok(Some(SpendReport {
        attribution_coverage: None,
        totals: headline.into_values().collect(),
        rows,
        first_recorded_ms: base.first_recorded_ms,
        undated: UndatedCoverage {
            events_undated: undated,
            events_report_total: events,
            reasons,
        },
        ingest_freshness: base.ingest_freshness,
        rate_staleness: staleness.staleness(now_ms),
        hierarchy_resolution: base.hierarchy_resolution,
    }))
}

fn plan_key(
    found: &SubscriptionMatch<'_>,
    time: i64,
) -> Result<SubscriptionBucketKey, ReportError> {
    subscription_bucket(found, time)
}
/// The provider, account and paying credential one summary cell can tell apart.
/// An account without a credential stands for every call of that account,
/// whoever paid: the hour may have been built before its cells recorded payers.
type Login = (Option<String>, Option<String>, Option<String>);

/// The logins of each clean hour whose cells don't say which plan period their
/// calls belong to: a plan or billing period changes inside the hour, or an
/// account's cell names no payer and several credentials with different plans
/// may have paid. Their calls are read from the ledger and their cells are not
/// used.
type SplitLogins = BTreeMap<Hour, BTreeSet<Login>>;

fn login(key: &Key) -> Login {
    (
        key.0[Grouping::Provider as usize].clone(),
        key.0[Grouping::Account as usize].clone(),
        key.2.clone(),
    )
}

/// The clean cells the subscription report can use, and the logins it has to
/// read from the ledger instead. A split login doesn't make its hour dirty:
/// every other login's cells in that hour are still exact.
fn subscription_frame<'c>(
    conn: &'c Connection,
    plans: &SubscriptionMatches<'_>,
) -> Result<Option<(Frame<'c>, SplitLogins)>, ReportError> {
    use std::collections::btree_map::Entry;
    let mut checked: BTreeMap<Hour, BTreeMap<Login, bool>> = BTreeMap::new();
    let Some(mut frame) = frame(
        conn,
        |hour, key, cell| {
            if hour.kind == 1 || !is_subscription(key) || cell.subscription_complete == 0 {
                return Ok(false);
            }
            let logins = checked.entry(hour).or_default();
            if let Entry::Vacant(login) = logins.entry(login(key)) {
                let split = login_is_split(plans, login.key(), interval(hour)?)?;
                login.insert(split);
            }
            Ok(false)
        },
        false,
        is_subscription,
    )?
    else {
        return Ok(None);
    };
    let split: SplitLogins = checked
        .into_iter()
        // An hour that failed the frame's own checks is already read whole.
        .filter(|(hour, _)| frame.clean.contains(hour))
        .map(|(hour, logins)| {
            let split = logins.into_iter().filter(|(_, split)| *split);
            (hour, split.map(|(login, _)| login).collect::<BTreeSet<_>>())
        })
        .filter(|(_, logins)| !logins.is_empty())
        .collect();
    // This also drops the login's cells without a complete call. The ledger
    // read returns those calls too, so keeping the cells would count them twice.
    // The same goes for the cells that do name a payer when the account is read
    // whoever paid.
    frame.cells.retain(|(_, hour, key, _)| {
        split.get(hour).is_none_or(|logins| {
            !logins.contains(&login(key))
                && !logins.contains(&login(&without_account_payer(key.clone())))
        })
    });
    Ok(Some((frame, split)))
}

fn login_is_split(
    plans: &SubscriptionMatches<'_>,
    (provider, account, payer): &Login,
    (start, end): (i64, i64),
) -> Result<bool, ReportError> {
    let Some(provider) = provider else {
        return Ok(false);
    };
    let (account, payer) = (account.as_deref(), payer.as_deref());
    if payer.is_none()
        && account.is_some_and(|account| plans.summary_needs_payer(provider, account, (start, end)))
    {
        return Ok(true);
    }
    let bucket = |at| {
        plans
            .find(provider, account, payer, at)
            .map(|plan| plan_key(&plan, at))
            .transpose()
    };
    Ok(
        plans.has_boundary(provider, account, payer, (start, end))
            || bucket(start)? != bucket(end)?,
    )
}

/// The subscription calls of `logins` logins in one hour. Bound parameters:
/// the hour's first and last millisecond, then each login's three values. A
/// login with an account and no payer selects the account's calls whoever paid.
fn split_login_events_sql(logins: usize) -> String {
    let logins = (0..logins)
        .map(|login| {
            let first = 3 + login * 3;
            format!(
                "e.provider IS ?{first} AND e.account_ref IS ?{account}
                     AND (COALESCE(e.resolved_credential,e.auth_selection) IS ?{payer}
                          OR (?{account} IS NOT NULL AND ?{payer} IS NULL))",
                account = first + 1,
                payer = first + 2
            )
        })
        .collect::<Vec<_>>();
    subscription_events_sql(Some(&format!(
        "e.occurred_at_ms BETWEEN ?1 AND ?2 AND ({})",
        disjunction(&logins)
    )))
}

fn read_subscription_hours(
    conn: &Connection,
    plans: &SubscriptionMatches<'_>,
    dirty: &[Hour],
    split: &SplitLogins,
) -> Result<SubscriptionTotals, ReportError> {
    use rusqlite::types::Value;
    let mut totals = SubscriptionTotals::default();
    // A disjunction of hours can make SQLite sort the entire joined result
    // in memory. A single time range streams directly from the time index.
    if !dirty.is_empty() {
        let sql = subscription_events_sql(Some("e.occurred_at_ms BETWEEN ?1 AND ?2"));
        let mut dated = conn.prepare(&sql)?;
        for &hour in dirty {
            if hour.kind == 1 {
                let mut undated =
                    conn.prepare(&subscription_events_sql(Some("e.occurred_at_ms IS NULL")))?;
                totals.read(undated.query([])?, plans)?;
            } else {
                let (start, end) = interval(hour)?;
                totals.read(dated.query([start, end])?, plans)?;
            }
        }
    }
    let text = |value: &Option<String>| value.clone().map_or(Value::Null, Value::Text);
    for (hour, logins) in split {
        let (start, end) = interval(*hour)?;
        let mut parameters = vec![Value::Integer(start), Value::Integer(end)];
        for (provider, account, payer) in logins {
            parameters.extend([text(provider), text(account), text(payer)]);
        }
        // Most hours split the same few logins, so the statement repeats.
        let mut statement = conn.prepare_cached(&split_login_events_sql(logins.len()))?;
        totals.read(
            statement.query(rusqlite::params_from_iter(parameters))?,
            plans,
        )?;
    }
    Ok(totals)
}

pub(super) fn subscription(
    conn: &Connection,
    _request: &SubscriptionReportRequest,
) -> Result<Option<SubscriptionReport>, ReportError> {
    let account_plans = load_subscriptions(conn, PlanLedger::Account)?;
    let credential_plans = load_subscriptions(conn, PlanLedger::Credential)?;
    let plans = SubscriptionMatches::new(conn, &account_plans, &credential_plans)?;
    let Some((mut frame, split)) = subscription_frame(conn, &plans)? else {
        return Ok(None);
    };
    let SubscriptionTotals {
        mut coverage,
        mut rows,
        mut credential_rows,
    } = read_subscription_hours(conn, &plans, &frame.dirty_hours, &split)?;
    // Ordered by cell id so quantities are added in the same order a scan of
    // summary_quantity's primary key would visit them.
    let mut attribution = BTreeMap::new();
    for (id, hour, key, cell) in frame.cells {
        if !is_subscription(&key) {
            continue;
        }
        let producer = key.0[Grouping::Producer as usize]
            .as_deref()
            .unwrap_or_default();
        let managed = crate::usage_origin::Origin::CortexKit
            .includes(producer, key.0[Grouping::Runner as usize].as_deref());
        if !managed {
            // Outside covered calls keep their period's row and fee (if any)
            // without adding counts or quantities.
            if hour.kind == 0 && cell.subscription_complete > 0 {
                let at = interval(hour)?.0;
                let plan = key.0[Grouping::Provider as usize]
                    .as_deref()
                    .and_then(|provider| {
                        plans.find(
                            provider,
                            key.0[Grouping::Account as usize].as_deref(),
                            key.2.as_deref(),
                            at,
                        )
                    });
                if let Some(plan) = plan {
                    let bucket = plan_key(&plan, at)?;
                    let bucket_rows = if plan.credential_row {
                        &mut credential_rows
                    } else {
                        &mut rows
                    };
                    bucket_rows.entry(bucket).or_default();
                }
            }
            continue;
        }
        add_count(&mut coverage.events_total, cell.events)?;
        add_count(
            &mut coverage.zero_measurement_events,
            cell.zero_measurements,
        )?;
        if hour.kind == 1 {
            add_count(&mut coverage.events_undated, cell.events)?;
            continue;
        }
        add_count(
            &mut coverage.events_without_account,
            cell.subscription_missing_account,
        )?;
        add_count(
            &mut coverage.events_unpriced,
            cell.events
                .checked_sub(cell.subscription_complete)
                .ok_or(ReportError::Arithmetic)?,
        )?;
        if cell.subscription_complete == 0 {
            continue;
        }
        let at = interval(hour)?.0;
        let plan = key.0[Grouping::Provider as usize]
            .as_deref()
            .and_then(|provider| {
                plans.find(
                    provider,
                    key.0[Grouping::Account as usize].as_deref(),
                    key.2.as_deref(),
                    at,
                )
            });
        let Some(plan) = plan else {
            add_count(&mut coverage.events_unpriced, cell.subscription_complete)?;
            continue;
        };
        let bucket = plan_key(&plan, at)?;
        let credential = plan.credential_row;
        let bucket_rows = if credential {
            add_count(
                &mut coverage.events_covered_by_credential,
                cell.subscription_complete,
            )?;
            &mut credential_rows
        } else {
            &mut rows
        };
        let accumulator = bucket_rows.entry(bucket.clone()).or_default();
        add_count(&mut accumulator.covered_events, cell.subscription_complete)?;
        add_count(
            &mut accumulator.covered_measurements,
            cell.covered_measurements,
        )?;
        attribution.insert(id, (credential, bucket));
    }
    // Seek only to attributed cells, in the same primary-key order as reading
    // them individually. A single bound list avoids SQLite's parameter limit.
    if !attribution.is_empty() {
        let ids = serde_json::to_string(&attribution.keys().collect::<Vec<_>>())
            .map_err(|_| ReportError::Integrity("cannot encode subscription cell ids"))?;
        let mut statement = conn.prepare_cached(
            "SELECT cell_id,unit,role,exponent,covered_units FROM summary_quantity
             WHERE cell_id IN (SELECT value FROM json_each(?1))
               AND covered_observations>0 AND exponent<=0
             ORDER BY cell_id,unit,role,exponent",
        )?;
        let mut quantities = statement.query([ids])?;
        while let Some(quantity) = quantities.next()? {
            let cell_id: i64 = quantity.get(0)?;
            let (credential, bucket) = attribution
                .get(&cell_id)
                .ok_or(ReportError::Integrity("covered quantity cell absent"))?;
            let unit = value(&mut frame.values, quantity.get(1)?)?
                .ok_or(ReportError::Integrity("summary unit absent"))?;
            let role = value(&mut frame.values, quantity.get(2)?)?
                .ok_or(ReportError::Integrity("summary role absent"))?;
            let units = i64::try_from(parse_exact(quantity.get(4)?)?)
                .map_err(|_| ReportError::Arithmetic)?;
            let bucket_rows = if *credential {
                &mut credential_rows
            } else {
                &mut rows
            };
            bucket_rows
                .get_mut(bucket)
                .ok_or(ReportError::Integrity("subscription bucket absent"))?
                .quantities
                .entry((unit, role))
                .or_default()
                .add(units, quantity.get(3)?)?;
        }
    }
    SubscriptionTotals {
        rows,
        credential_rows,
        coverage,
    }
    .finish(conn)
    .map(Some)
}

#[cfg(test)]
mod tests {
    mod allowance_tests;
    pub(in crate::report::hourly) mod payer_tests;
    mod rebuild_tests;
    mod split_login_tests;
    use super::*;
    use crate::fact::ChargeBasis;
    use crate::test_support::{conn, AFTER_EVERY_HOUR_MS};
    use crate::{ingest, pricing, subscription};

    #[test]
    fn hourly_exact_amounts_require_text_and_preserve_every_digit() {
        for nanos in [i128::MIN, 0, i128::MAX] {
            let json = format!(r#"{{"nanos":"{nanos}","contributions":1}}"#);
            let amount: Money = serde_json::from_str(&json).unwrap();
            assert_eq!(amount.nanos, nanos);
            assert_eq!(serde_json::to_string(&amount).unwrap(), json);
        }
        let parse = |raw: &str| {
            serde_json::from_str::<Money>(&format!(r#"{{"nanos":{raw},"contributions":1}}"#))
        };
        assert_eq!(parse(r#""\u0031\u0032""#).unwrap().nanos, 12);
        for raw in [
            "1",
            "null",
            r#""1.5""#,
            r#""170141183460469231731687303715884105728""#,
        ] {
            assert!(parse(raw).is_err(), "{raw}");
        }
    }

    #[test]
    fn media_skipped_local_coverage_is_live_on_base_and_hourly_paths() {
        let mut conn = conn();
        assert!(
            ledger_coverage_base(&conn, &LedgerCoverageRequest {}, 10_000)
                .unwrap()
                .skipped_local_by_source
                .is_empty()
        );
        record(
            &mut conn,
            "media-coverage-anchor",
            Some(1_000),
            ChargeBasis::MeteredApi,
            None,
        );
        catch_up(&mut conn);
        let hourly = coverage(&conn, 10_000)
            .unwrap()
            .expect("hourly summaries are used");
        assert!(hourly.skipped_local_by_source.is_empty());
        conn.execute(
            "INSERT INTO media_feed_cursor(source_key,through_seq,skipped_local) VALUES('colliculus','18446744073709551615',3)",
            [],
        )
        .unwrap();
        let direct = ledger_coverage_base(&conn, &LedgerCoverageRequest {}, 10_000).unwrap();
        let hourly = coverage(&conn, 10_000)
            .unwrap()
            .expect("hourly summaries are still used");
        assert_eq!(direct.skipped_local_by_source.get("colliculus"), Some(&3));
        assert_eq!(hourly.skipped_local_by_source.get("colliculus"), Some(&3));
    }

    fn record(
        conn: &mut Connection,
        id: &str,
        time: Option<i64>,
        basis: ChargeBasis,
        work: Option<&str>,
    ) -> String {
        let request:ingest::EventRecordRequest=serde_json::from_value(serde_json::json!({
            "producer":"fixture","producer_ref":id,"provider":"provider","model":"model","account_ref":"account",
            "work_class":work,"project_root":"/fixture/project","charge_basis":basis.as_str(),"occurred_at_ms":time,
            "measurements":[{"role":"input","unit":"token","kind":"billed","source":"fixture","quantity_units":12,"quantity_exponent":0},
                {"role":"output","unit":"token","kind":"billed","source":"fixture","quantity_units":0,"quantity_exponent":0}]
        })).unwrap();
        ingest::record_event(conn, &request, 1).unwrap().event_id
    }

    fn observed_record(conn: &mut Connection, time: i64) {
        let request = serde_json::from_value(serde_json::json!({
            "producer":"fixture","producer_ref":"readings","provider":"provider",
            "model":"model","account_ref":"account","project_root":"/fixture/project",
            "occurred_at_ms":time,"charge_basis":"metered_api","measurements":[
                {"role":"duration","unit":"second","kind":"observed","source":"fixture","quantity_units":0,"quantity_exponent":0},
                {"role":"credits","unit":"credit","kind":"observed","source":"fixture","quantity_units":12,"quantity_exponent":0}
            ]
        })).unwrap();
        ingest::record_event(conn, &request, 1).unwrap();
    }

    fn add_reading(conn: &Connection, id: &str) {
        conn.execute("INSERT INTO measurement(event_key,role,unit,kind,source,quantity_units,quantity_exponent)
            SELECT event_key,'duration','second','observed','fixture',0,0 FROM usage_event WHERE event_id=?1", [id]).unwrap();
    }
    // Explicit priced_charge amounts keep report tests independent of catalog lookups and pricing arithmetic.
    fn priced(conn: &mut Connection, id: &str, currency: &str, nanos: i64) {
        let tx = conn.transaction().unwrap();
        tx.execute(
            "UPDATE usage_event SET pricing_generation=1,currency=?2 WHERE event_id=?1",
            params![id, currency],
        )
        .unwrap();
        for (role, nanos) in [("input", nanos), ("output", 0)] {
            tx.execute("INSERT INTO priced_charge(event_key,role,unit,pricing_generation,outcome,charge_basis,basis_covered,currency,charge_nanos,rate_units,rate_exponent,floor_state,catalog_source,resolved_at_ms,catalog_entry,origin,recorded_at_ms)
                VALUES((SELECT event_key FROM usage_event WHERE event_id=?1),?2,'token',1,'priced','metered_api',0,?3,?4,1,9,'none','fixture',1,'{}','pricing_pass',1)",params![id,role,currency,nanos]).unwrap();
        }
        tx.commit().unwrap();
    }
    pub(in crate::report::hourly) fn adjust(
        conn: &mut Connection,
        id: &str,
        currency: &str,
        nanos: i64,
        correction: &str,
    ) {
        let tx = conn.transaction().unwrap();
        ingest::record_adjustment_in_tx(
            &tx,
            &ingest::AdjustmentRecordRequest {
                event_id: id.into(),
                currency: currency.into(),
                amount_nanos: nanos,
                reason: ingest::AdjustmentReason::Refund,
                occurred_at_ms: 2,
                note: None,
            },
            &ingest::AdjustmentWriteContext::correction_ingest(correction.into()),
            3,
        )
        .unwrap();
        tx.commit().unwrap();
    }
    fn step(conn: &mut Connection, maintenance: &mut SummaryMaintenance) -> SummaryOutcome {
        step_with_shared_connection(conn, maintenance)
    }
    fn step_with_shared_connection(
        conn: &Connection,
        maintenance: &mut SummaryMaintenance,
    ) -> SummaryOutcome {
        // VmCounter borrows the connection while counting SQLite instructions.
        // End the read transaction before opening the publish transaction.
        let tx = conn.unchecked_transaction().unwrap();
        let ready = maintenance.read_chunk(&tx, AFTER_EVERY_HOUR_MS).unwrap();
        tx.commit().unwrap();
        if !ready {
            return SummaryOutcome::default();
        }
        let tx = conn.unchecked_transaction().unwrap();
        let result = maintenance.publish(&tx, AFTER_EVERY_HOUR_MS).unwrap();
        tx.commit().unwrap();
        result
    }
    fn dirty(conn: &Connection) -> i64 {
        conn.query_row("SELECT count(*) FROM summary_dirty_hour", [], |row| {
            row.get(0)
        })
        .unwrap()
    }
    fn catch_up(conn: &mut Connection) {
        catch_up_with_shared_connection(conn);
    }
    fn catch_up_with_shared_connection(conn: &Connection) {
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(30);
        let mut maintenance = SummaryMaintenance::default();
        while dirty(conn) > 0 {
            assert!(
                std::time::Instant::now() < deadline,
                "summary fill failed to progress"
            );
            step_with_shared_connection(conn, &mut maintenance);
        }
    }
    fn request(timezone: &str, grain: &str, grouping: &[&str]) -> ReportRequest {
        ReportRequest {
            timezone: timezone.into(),
            grain: grain.into(),
            grouping: grouping.iter().map(|value| (*value).into()).collect(),
            ..ReportRequest::default()
        }
    }

    thread_local! {
        pub(super) static RAW_CELLS: std::cell::Cell<Option<(usize, usize)>> =
            const { std::cell::Cell::new(None) };
    }

    #[test]
    fn a_selective_spend_report_does_not_buffer_clean_payloads() {
        let mut conn = conn();
        conn.execute_batch(&format!(
            "WITH RECURSIVE n(i) AS (SELECT 0 UNION ALL SELECT i+1 FROM n WHERE i<1023)
             INSERT INTO usage_event(event_id,producer,producer_ref,session,model,
                                     occurred_at_ms,recorded_at_ms,charge_basis)
             SELECT 'event-'||i,'pi','ref-'||i,'busy','model-'||(i % 32),
                    (i / 32)*{HOUR_MS},1,'metered_api' FROM n;"
        ))
        .unwrap();
        catch_up(&mut conn);
        let mut request = request("UTC", "day", &["model"]);
        request
            .filters
            .insert("model".into(), vec![Some("model-0".into())]);
        request
            .filters
            .insert("origin".into(), vec![Some("unmanaged".into())]);
        let expected = spend_report_base(&conn, &request, 10_000, None, true).unwrap();
        assert!(!expected.rows.is_empty());
        RAW_CELLS.set(Some((0, 0)));
        let counter = crate::store::VmCounter::start(&conn);
        let served = spend(&conn, &request, 10_000, true).unwrap().unwrap();
        let steps = counter.steps();
        let (active, peak) = RAW_CELLS.replace(None).unwrap();
        eprintln!("spend model filter: {steps} SQLite VM steps; {peak} buffered payloads at peak");
        equal(&served, &expected);
        assert_eq!(active, 0);
        assert!(peak <= 64, "too many buffered clean payloads: {peak}");
    }

    #[test]
    fn runner_and_harness_summary_matches_ledger_for_grouping_and_where() {
        let mut conn = crate::test_support::conn();
        for (id, producer, harness, runner, nanos) in [
            ("local", "opencode", None, None, 11),
            ("managed", "opencode", None, Some("thalamus"), 23),
            (
                "payer-open",
                "thalamus-harness",
                Some("opencode"),
                Some("thalamus"),
                37,
            ),
            (
                "payer-pi",
                "thalamus-harness",
                Some("pi"),
                Some("thalamus"),
                41,
            ),
            ("broca", "broca", Some("opencode"), Some("broca"), 53),
            ("media", "colliculus", None, Some("colliculus"), 67),
        ] {
            let mut event: ingest::EventRecordRequest = serde_json::from_value(serde_json::json!({
                "producer":producer,"producer_ref":id,"harness":harness,"charge_basis":"metered_api","occurred_at_ms":1,
                "measurements":[{"role":"input","unit":"token","kind":"billed","source":"fixture","quantity_units":12,"quantity_exponent":0},
                    {"role":"output","unit":"token","kind":"billed","source":"fixture","quantity_units":0,"quantity_exponent":0}]
            })).unwrap();
            event.runner = runner.map(str::to_owned);
            let id = ingest::record_event(&mut conn, &event, 1).unwrap().event_id;
            priced(&mut conn, &id, "USD", nanos);
        }
        catch_up(&mut conn);
        for grouping in [
            &["runner"][..],
            &["harness"][..],
            &["runner", "harness"][..],
        ] {
            for (runner, harness, count, nanos) in [
                (None, "opencode", 1, 11),
                (Some("thalamus"), "opencode", 2, 60),
                (Some("thalamus"), "pi", 1, 41),
                (Some("broca"), "broca", 1, 53),
                (Some("colliculus"), "colliculus", 1, 67),
            ] {
                let mut request = request("UTC", "hour", grouping);
                request.from_ms = Some(0);
                request.to_ms = Some(HOUR_MS);
                request
                    .filters
                    .insert("runner".into(), vec![runner.map(str::to_owned)]);
                request
                    .filters
                    .insert("harness".into(), vec![Some(harness.into())]);
                if runner.is_none() {
                    request
                        .filters
                        .insert("origin".into(), vec![Some("unmanaged".into())]);
                }
                let summary = spend(&conn, &request, 10_000, true)
                    .unwrap()
                    .expect("clean summaries must serve these dimensions");
                equal(
                    &summary,
                    &spend_report_base(&conn, &request, 10_000, None, true).unwrap(),
                );
                assert_eq!(summary.totals[0].events_total, count);
                assert_eq!(summary.totals[0].total_nanos, nanos);
            }
        }
        compare(&conn);
    }
    fn equal<T: Serialize>(actual: &T, expected: &T) {
        assert_eq!(
            serde_json::to_vec(actual).unwrap(),
            serde_json::to_vec(expected).unwrap()
        );
    }
    // This oracle compares recorded summaries with the ledger. Additive list
    // value and fee allocation have their own served-path differential tests.
    pub(in crate::report::hourly) fn compare(conn: &Connection) {
        for timezone in [
            "UTC",
            "Europe/Madrid",
            "Asia/Kolkata",
            "America/St_Johns",
            "Pacific/Chatham",
        ] {
            for grain in ["day", "week", "month"] {
                for grouping in [
                    &[][..],
                    &["provider"][..],
                    &["model"][..],
                    &["account"][..],
                    &["auth_selection"][..],
                    &["charge_basis"][..],
                    &["work_class"][..],
                    &["project"][..],
                    &["producer"][..],
                    &["runner"][..],
                    &["harness"][..],
                    &["runner", "harness"][..],
                    &["producer", "model"][..],
                    &[
                        "provider",
                        "model",
                        "account",
                        "auth_selection",
                        "charge_basis",
                        "work_class",
                        "project",
                    ][..],
                    &[
                        "project",
                        "work_class",
                        "charge_basis",
                        "auth_selection",
                        "account",
                        "model",
                        "provider",
                    ][..],
                ] {
                    let request = request(timezone, grain, grouping);
                    equal(
                        &recorded_spend_report(conn, &request, 10_000, true).unwrap(),
                        &spend_report_base(conn, &request, 10_000, None, true).unwrap(),
                    );
                }
            }
        }
        equal(
            &subscription_report(conn, &SubscriptionReportRequest {}).unwrap(),
            &subscription_report_base(conn, &SubscriptionReportRequest {}, None).unwrap(),
        );
        for dimension in DIMENSIONS {
            for values in [
                vec![None],
                vec![Some("absent".into())],
                vec![
                    None,
                    Some("provider".into()),
                    Some("model".into()),
                    Some("producer".into()),
                ],
            ] {
                let mut request = request("UTC", "day", &["producer", "model"]);
                request.filters.insert(dimension.name().into(), values);
                equal(
                    &recorded_spend_report(conn, &request, 10_000, true).unwrap(),
                    &spend_report_base(conn, &request, 10_000, None, true).unwrap(),
                );
            }
        }
        let first:Option<i64>=conn.query_row("SELECT MIN(occurred_at_ms) FROM usage_event WHERE occurred_at_ms BETWEEN 0 AND 4000000000000",[],|row|row.get(0)).unwrap();
        if let Some(first) = first {
            for (grain, timezone) in [
                ("hour", "UTC"),
                ("day", "Asia/Kolkata"),
                ("week", "America/New_York"),
                ("month", "Europe/Istanbul"),
            ] {
                let mut request = request(timezone, grain, &["producer", "model"]);
                request.from_ms = Some(first + 1);
                request.to_ms = Some(first + HOUR_MS);
                for filtered in [false, true] {
                    if filtered {
                        request
                            .filters
                            .insert("work_class".into(), vec![None, Some("coding".into())]);
                    }
                    equal(
                        &recorded_spend_report(conn, &request, 10_000, true).unwrap(),
                        &spend_report_base(conn, &request, 10_000, None, true).unwrap(),
                    );
                }
            }
        }
        equal(
            &work_class_report(conn, &WorkClassReportRequest {}).unwrap(),
            &work_class_report_base(conn, &WorkClassReportRequest {}).unwrap(),
        );
        equal(
            &ledger_coverage(conn, &LedgerCoverageRequest {}, 10_000).unwrap(),
            &ledger_coverage_base(conn, &LedgerCoverageRequest {}, 10_000).unwrap(),
        );
    }

    #[test]
    fn observed_only_cells_reject_old_formats_and_rebuild_without_changing_coverage() {
        let mut conn = conn();
        observed_record(&mut conn, 1000);
        for (id, time) in [
            ("mixed-one", HOUR_MS + 1000),
            ("mixed-two", 2 * HOUR_MS + 1000),
        ] {
            let event = record(
                &mut conn,
                id,
                Some(time),
                ChargeBasis::MeteredApi,
                Some("coding"),
            );
            priced(&mut conn, &event, "USD", 50);
            add_reading(&conn, &event);
        }
        compare(&conn);
        catch_up(&mut conn);
        compare(&conn);
        let coverage = coverage(&conn, 10_000).unwrap().unwrap();
        assert_eq!(
            coverage.unpriced_events_by_reason,
            BTreeMap::from([("observed_only".into(), 1)])
        );
        assert_eq!(coverage.zero_measurement_events, 0);
        assert_eq!(coverage.rate_staleness.measurements_total, 8);

        conn.execute("UPDATE summary_hour SET format_version=?1", [FORMAT - 1])
            .unwrap();
        let stale: i64 = conn
            .query_row(
                "SELECT count(*) FROM summary_hour WHERE format_version<>?1",
                [FORMAT],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(stale, 3);
        conn.execute("UPDATE summary_cell SET payload=json_set(payload,'$.reasons',json('{\"not_yet_priced\":1}'),'$.zero_measurements',1)", []).unwrap();
        compare(&conn);
        conn.execute(
            "UPDATE summary_audit_state SET next_due_ms=?1,after_kind=NULL,after_hour=NULL",
            [i64::MAX],
        )
        .unwrap();
        assert_eq!(dirty(&conn), 0);
        let audit_before: (i64, i64) = conn
            .query_row(
                "SELECT hours,mismatches FROM summary_audit_state WHERE id=1",
                [],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .unwrap();
        let mut maintenance = SummaryMaintenance::default();
        for remaining in (0..stale).rev() {
            let outcome = step(&mut conn, &mut maintenance);
            assert!(
                outcome.published,
                "a stale hour must rebuild before the audit is due"
            );
            assert!(!outcome.audited);
            assert!(!outcome.mismatch);
            compare(&conn);
            let stale: i64 = conn
                .query_row(
                    "SELECT count(*) FROM summary_hour WHERE format_version<>?1",
                    [FORMAT],
                    |row| row.get(0),
                )
                .unwrap();
            assert_eq!(stale, remaining);
        }
        let stale: i64 = conn
            .query_row(
                "SELECT count(*) FROM summary_hour WHERE format_version<>?1",
                [FORMAT],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(stale, 0);
        let audit_after: (i64, i64) = conn
            .query_row(
                "SELECT hours,mismatches FROM summary_audit_state WHERE id=1",
                [],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .unwrap();
        assert_eq!(audit_after, audit_before);
        compare(&conn);
    }

    #[test]
    fn dirty_hours_rebuild_before_unmarked_format_and_revision_stale_hours() {
        let mut conn = conn();
        for (id, time) in [("format", 0), ("dirty", HOUR_MS), ("revision", 2 * HOUR_MS)] {
            let event = record(&mut conn, id, Some(time), ChargeBasis::MeteredApi, None);
            priced(&mut conn, &event, "USD", 100);
        }
        catch_up(&mut conn);
        conn.execute("UPDATE summary_audit_state SET next_due_ms=?1", [i64::MAX])
            .unwrap();
        conn.execute(
            "UPDATE summary_hour SET format_version=?1 WHERE hour_number=0",
            [FORMAT - 1],
        )
        .unwrap();
        conn.execute(
            "UPDATE summary_hour SET built_revision=revision-1 WHERE hour_number=2",
            [],
        )
        .unwrap();
        let event: String = conn
            .query_row(
                "SELECT event_id FROM usage_event WHERE occurred_at_ms=?1",
                [HOUR_MS],
                |row| row.get(0),
            )
            .unwrap();
        adjust(&mut conn, &event, "USD", 25, "dirty-adjustment");
        assert_eq!(dirty(&conn), 1);
        let mut maintenance = SummaryMaintenance::default();
        for number in [1, 0, 2] {
            let outcome = step(&mut conn, &mut maintenance);
            assert!(outcome.published);
            assert_eq!(outcome.hour, Some((0, number)));
            assert!(!outcome.audited);
            assert!(!outcome.mismatch);
            let metadata: (i64, i64, i64) = conn.query_row("SELECT revision,built_revision,format_version FROM summary_hour WHERE kind=0 AND hour_number=?1", [number], |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?))).unwrap();
            assert_eq!(metadata.0, metadata.1);
            assert_eq!(metadata.2, FORMAT);
            compare(&conn);
        }
        assert_eq!(dirty(&conn), 0);
        assert_eq!(
            stored(&conn, Hour { kind: 0, number: 1 })
                .unwrap()
                .cells
                .values()
                .next()
                .unwrap()
                .total,
            125
        );
    }

    #[test]
    fn audit_does_not_count_known_format_or_revision_staleness_as_mismatches() {
        for change in [
            format!("format_version={}", FORMAT - 1),
            format!("format_version={}", FORMAT + 1),
            "format_version=NULL".into(),
            "built_revision=revision-1".into(),
            "built_revision=NULL".into(),
        ] {
            let mut conn = conn();
            record(
                &mut conn,
                "stale",
                Some(1000),
                ChargeBasis::MeteredApi,
                None,
            );
            catch_up(&mut conn);
            conn.execute_batch(&format!("UPDATE summary_hour SET {change}; UPDATE summary_audit_state SET next_due_ms=0,after_kind=NULL,after_hour=NULL,mismatches=0;")).unwrap();
            // A due audit can encounter an old summary before maintenance rebuilds it.
            let mut maintenance = SummaryMaintenance {
                prefer_audit: true,
                ..SummaryMaintenance::default()
            };
            let audit = step(&mut conn, &mut maintenance);
            assert!(audit.audited);
            assert!(
                !audit.mismatch,
                "known staleness is not an audit mismatch: {change}"
            );
            let mismatches: i64 = conn
                .query_row(
                    "SELECT mismatches FROM summary_audit_state WHERE id=1",
                    [],
                    |row| row.get(0),
                )
                .unwrap();
            assert_eq!(mismatches, 0);
            assert_eq!(dirty(&conn), 0);
            let rebuild = step(&mut conn, &mut maintenance);
            assert!(rebuild.published);
            assert!(!rebuild.audited);
            assert!(!rebuild.mismatch);
            let metadata: (i64, i64, i64) = conn
                .query_row(
                    "SELECT revision,built_revision,format_version FROM summary_hour",
                    [],
                    |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
                )
                .unwrap();
            assert_eq!(metadata.0, metadata.1);
            assert_eq!(metadata.2, FORMAT);
        }
    }

    #[test]
    fn dirty_hours_use_base_money_while_workclass_keeps_head_only_samples() {
        let mut conn = conn();
        let id = record(
            &mut conn,
            "one",
            Some(1000),
            ChargeBasis::MeteredApi,
            Some("coding"),
        );
        priced(&mut conn, &id, "USD", 100);
        let other = record(
            &mut conn,
            "two",
            Some(HOUR_MS + 1000),
            ChargeBasis::MeteredApi,
            None,
        );
        priced(&mut conn, &other, "JPY", 300);
        observed_record(&mut conn, 2 * HOUR_MS + 1000);
        add_reading(&conn, &id);
        catch_up(&mut conn);
        assert!(spend(&conn, &request("UTC", "day", &[]), 10_000, true)
            .unwrap()
            .is_some());
        assert!(coverage(&conn, 10_000).unwrap().is_some());
        assert!(workclass(&conn).unwrap().is_some());
        compare(&conn);
        adjust(&mut conn, &id, "USD", -25, "refund");
        let report = spend(&conn, &request("UTC", "day", &[]), 10_000, true)
            .unwrap()
            .unwrap();
        assert_eq!(
            report
                .totals
                .iter()
                .find(|row| row.currency.as_deref() == Some("USD"))
                .unwrap()
                .total_nanos,
            75
        );
        assert_eq!(dirty(&conn), 1);
        assert_eq!(
            workclass(&conn)
                .unwrap()
                .unwrap()
                .rows
                .iter()
                .find(|row| row.currency.as_deref() == Some("USD"))
                .unwrap()
                .p50_nanos,
            Some(100)
        );
        compare(&conn);
        catch_up(&mut conn);
        compare(&conn);
    }

    /// Each new call would make the summary of the running hour stale again.
    #[test]
    fn an_hour_is_built_once_it_has_ended_and_served_from_the_ledger_until_then() {
        let mut conn = conn();
        let mut spent = |at: i64, name: &str| {
            let id = record(&mut conn, name, Some(at), ChargeBasis::MeteredApi, None);
            priced(&mut conn, &id, "USD", 100);
        };
        spent(HOUR_MS / 2, "ended");
        spent(HOUR_MS + 1, "running");
        let built = |conn: &Connection, now: i64| {
            let mut maintenance = SummaryMaintenance::default();
            // The audit reads every hour and is not what is tested here.
            conn.execute("UPDATE summary_audit_state SET next_due_ms=?1", [i64::MAX])
                .unwrap();
            for _ in 0..10 {
                if maintenance.read_chunk(conn, now).unwrap() {
                    let tx = conn.unchecked_transaction().unwrap();
                    maintenance.publish(&tx, now).unwrap();
                    tx.commit().unwrap();
                }
            }
            assert!(!maintenance.rebuild_backlog());
            conn.prepare("SELECT hour_number FROM summary_dirty_hour")
                .unwrap()
                .query_map([], |row| row.get(0))
                .unwrap()
                .collect::<rusqlite::Result<Vec<i64>>>()
                .unwrap()
        };
        assert_eq!(built(&conn, 2 * HOUR_MS - 1), [1]);
        compare(&conn);
        assert_eq!(built(&conn, 2 * HOUR_MS), [0_i64; 0]);
        compare(&conn);
    }

    #[test]
    fn write_after_reduction_cannot_publish_a_stale_revision() {
        let mut conn = conn();
        let id = record(&mut conn, "one", Some(1000), ChargeBasis::MeteredApi, None);
        priced(&mut conn, &id, "USD", 100);
        catch_up(&mut conn);
        adjust(&mut conn, &id, "USD", 10, "first");
        let mut maintenance = SummaryMaintenance::default();
        let tx = conn.unchecked_transaction().unwrap();
        assert!(maintenance.read_chunk(&tx, AFTER_EVERY_HOUR_MS).unwrap());
        tx.commit().unwrap();
        adjust(&mut conn, &id, "USD", 20, "second");
        let tx = conn.transaction().unwrap();
        let outcome = maintenance.publish(&tx, AFTER_EVERY_HOUR_MS).unwrap();
        tx.commit().unwrap();
        assert_eq!(
            stored(&conn, Hour { kind: 0, number: 0 })
                .unwrap()
                .cells
                .values()
                .next()
                .unwrap()
                .total,
            100
        );
        assert!(
            !outcome.published,
            "a changed revision must not be published"
        );
        assert_eq!(dirty(&conn), 1);
        assert_eq!(
            spend_report(&conn, &request("UTC", "day", &[]), 10_000)
                .unwrap()
                .totals[0]
                .total_nanos,
            130
        );
    }

    #[test]
    fn half_hour_timezone_and_plan_seams_match_the_base_reader() {
        let mut conn = conn();
        let day = Utc
            .with_ymd_and_hms(2026, 3, 28, 0, 0, 0)
            .single()
            .unwrap()
            .timestamp_millis();
        for (name, time, amount) in [
            ("before", day + 18 * HOUR_MS + 29 * 60_000, 100),
            ("after", day + 18 * HOUR_MS + 31 * 60_000, 200),
            ("whole", day + 20 * HOUR_MS, 300),
        ] {
            let id = record(&mut conn, name, Some(time), ChargeBasis::MeteredApi, None);
            priced(&mut conn, &id, "USD", amount);
        }
        catch_up(&mut conn);
        let request = request("Asia/Kolkata", "day", &[]);
        let actual = spend(&conn, &request, 10_000, true).unwrap().unwrap();
        equal(
            &actual,
            &spend_report_base(&conn, &request, 10_000, None, true).unwrap(),
        );
        assert_eq!(actual.rows.len(), 2);
        assert_eq!(actual.rows[0].total_nanos, 100);
        assert_eq!(actual.rows[1].total_nanos, 500);
        let tx = conn.transaction().unwrap();
        subscription::set_subscription_in_tx(
            &tx,
            &subscription::SetSubscriptionRequest {
                provider: "provider".into(),
                account_ref: "account".into(),
                plan_name: "fixture".into(),
                recurring_cost_minor: 100,
                currency: "USD".into(),
                amount_exponent: 2,
                period: subscription::SubscriptionPeriod::Month,
                effective_from: day + 30 * 60_000,
            },
            None,
        )
        .unwrap();
        tx.commit().unwrap();
        for (name, time) in [
            ("sub-before", day + 29 * 60_000),
            ("sub-after", day + 31 * 60_000),
            ("sub-whole", day + HOUR_MS),
        ] {
            let id = record(
                &mut conn,
                name,
                Some(time),
                ChargeBasis::SubscriptionIncluded,
                None,
            );
            let plan = subscription::read_reprice(&conn, &id).unwrap();
            let resolved = subscription::resolve_reprice_without_catalog(&plan).unwrap();
            let tx = conn.transaction().unwrap();
            subscription::commit_reprice_in_tx(
                &tx,
                &plan,
                &resolved,
                3,
                pricing::PricingOrigin::PricingPass,
            )
            .unwrap();
            tx.commit().unwrap();
        }
        catch_up(&mut conn);
        let actual = subscription(&conn, &SubscriptionReportRequest {})
            .unwrap()
            .unwrap();
        equal(
            &actual,
            &subscription_report_base(&conn, &SubscriptionReportRequest {}, None).unwrap(),
        );
        assert_eq!(actual.coverage.events_unpriced, 1);
        assert_eq!(actual.rows[0].covered_events, 2);
        assert_eq!(actual.rows[0].covered_measurements, 4);
    }

    #[test]
    fn audit17_covered_legacy_output_matches_the_rebuilt_summary() {
        let mut conn = conn();
        let tx = conn.transaction().unwrap();
        subscription::set_subscription_in_tx(
            &tx,
            &subscription::SetSubscriptionRequest {
                provider: "provider".into(),
                account_ref: "account".into(),
                plan_name: "fixture".into(),
                recurring_cost_minor: 100,
                currency: "USD".into(),
                amount_exponent: 2,
                period: subscription::SubscriptionPeriod::Month,
                effective_from: 0,
            },
            None,
        )
        .unwrap();
        tx.commit().unwrap();
        let request = serde_json::from_value(serde_json::json!({
            "producer":"broca","producer_ref":"legacy-output","occurred_at_ms":1,
            "provider":"provider","model":"model","account_ref":"account",
            "charge_basis":"subscription_included","measurements":[
                {"role":"output","unit":"token","kind":"billed","source":"usage.output_tokens","quantity_units":100,"quantity_exponent":0},
                {"role":"reasoning","unit":"token","kind":"billed","source":"usage.reasoning_tokens","quantity_units":30,"quantity_exponent":0}
            ]
        })).unwrap();
        let id = ingest::record_event(&mut conn, &request, 1)
            .unwrap()
            .event_id;
        reprice(&mut conn, &id);
        let fallback = subscription_report(&conn, &SubscriptionReportRequest {}).unwrap();
        catch_up(&mut conn);
        let built = subscription_report(&conn, &SubscriptionReportRequest {}).unwrap();
        let output = |report: &SubscriptionReport| {
            report.rows[0]
                .quantities
                .iter()
                .find(|q| q.role == "output")
                .unwrap()
                .quantity_units
        };
        assert_eq!(output(&built), 70);
        assert_eq!(output(&fallback), output(&built));
        assert_eq!(fallback.rows, built.rows);
    }

    fn credential_fixture() -> Connection {
        let mut conn = conn();
        let tx = conn.transaction().unwrap();
        subscription::set_plan_in_tx(
            &tx,
            subscription::PlanLedger::Credential,
            &subscription::SetSubscriptionRequest {
                provider: "provider".into(),
                account_ref: "apikey:plan".into(),
                plan_name: "fixture".into(),
                recurring_cost_minor: 100,
                currency: "USD".into(),
                amount_exponent: 2,
                period: subscription::SubscriptionPeriod::Month,
                effective_from: 0,
            },
            Some("vault"),
        )
        .unwrap();
        tx.commit().unwrap();
        // Hour 0: an account call no plan covers. Hour 3: an account-less
        // call whose credential has no plan. Hour 5: an account-less call the
        // credential plan covers.
        let unrelated = record(
            &mut conn,
            "account-call",
            Some(1_000),
            ChargeBasis::SubscriptionIncluded,
            None,
        );
        let keyed = |conn: &mut Connection, id: &str, time: i64, credential: &str| {
            let request: ingest::EventRecordRequest = serde_json::from_value(serde_json::json!({
                "producer":"fixture","producer_ref":id,"provider":"provider","model":"model",
                "auth_selection":credential,"project_root":"/fixture/project",
                "charge_basis":"subscription_included","occurred_at_ms":time,
                "measurements":[{"role":"input","unit":"token","kind":"billed","source":"fixture",
                    "quantity_units":12,"quantity_exponent":0}]
            }))
            .unwrap();
            ingest::record_event(conn, &request, 1).unwrap().event_id
        };
        let other = keyed(&mut conn, "other-key", 3 * HOUR_MS + 1_000, "apikey:other");
        let covered = keyed(&mut conn, "plan-key", 5 * HOUR_MS + 1_000, "apikey:plan");
        for id in [&unrelated, &other, &covered] {
            reprice(&mut conn, id);
        }
        catch_up(&mut conn);
        conn
    }

    #[test]
    fn credential_covered_clean_hours_reduce_zero_ledger_hours() {
        let conn = credential_fixture();

        SUBSCRIPTION_LEDGER_HOURS.with_borrow_mut(BTreeSet::clear);
        let served = subscription_report(&conn, &SubscriptionReportRequest {}).unwrap();
        SUBSCRIPTION_LEDGER_HOURS.with_borrow(|hours| {
            assert_eq!(
                hours.len(),
                0,
                "clean hours must not be reduced from the ledger"
            );
        });
        assert_eq!(served.coverage.events_covered_by_credential, 1);

        let plans = load_subscriptions(&conn, PlanLedger::Account).unwrap();
        let credential_plans = load_subscriptions(&conn, PlanLedger::Credential).unwrap();
        let matches = SubscriptionMatches::new(&conn, &plans, &credential_plans).unwrap();
        let (frame, split) = subscription_frame(&conn, &matches)
            .unwrap()
            .expect("summaries used");
        assert!(split.is_empty());
        let hour = |number| Hour { kind: 0, number };
        assert_eq!(
            frame.clean,
            BTreeSet::from([hour(0), hour(3), hour(5)]),
            "credential identity alone must not make a clean hour a seam"
        );

        let actual = subscription(&conn, &SubscriptionReportRequest {})
            .unwrap()
            .unwrap();
        equal(
            &actual,
            &subscription_report_base(&conn, &SubscriptionReportRequest {}, None).unwrap(),
        );
        assert_eq!(actual.coverage.events_covered_by_credential, 1);
        assert_eq!(actual.coverage.events_unpriced, 2);
        assert!(actual.rows.is_empty());
        assert_eq!(actual.credential_rows.len(), 1);
        assert_eq!(actual.credential_rows[0].credential_ref, "apikey:plan");
        assert_eq!(actual.credential_rows[0].covered_events, 1);
        compare(&conn);
    }

    #[test]
    fn format_three_payer_cells_are_never_served_before_rebuild() {
        let mut conn = credential_fixture();
        conn.execute(
            "UPDATE summary_hour SET format_version=3 WHERE hour_number=5",
            [],
        )
        .unwrap();
        conn.execute(
            "UPDATE summary_cell SET paying_credential=0 WHERE hour_number=5",
            [],
        )
        .unwrap();
        conn.execute("UPDATE summary_audit_state SET next_due_ms=?1", [i64::MAX])
            .unwrap();
        assert_eq!(dirty(&conn), 0);
        SUBSCRIPTION_LEDGER_HOURS.with_borrow_mut(BTreeSet::clear);
        let actual = subscription_report(&conn, &SubscriptionReportRequest {}).unwrap();
        assert_eq!(actual.coverage.events_covered_by_credential, 1);
        SUBSCRIPTION_LEDGER_HOURS
            .with_borrow(|hours| assert_eq!(*hours, BTreeSet::from([Some(5)])));
        equal(
            &actual,
            &subscription_report_base(&conn, &SubscriptionReportRequest {}, None).unwrap(),
        );
        let outcome = step(&mut conn, &mut SummaryMaintenance::default());
        assert!(outcome.published);
        assert!(!outcome.audited);
        assert_eq!(outcome.hour, Some((0, 5)));
        let rebuilt: (i64, String) = conn.query_row(
            "SELECT h.format_version,v.value FROM summary_hour h JOIN summary_cell c USING(kind,hour_number)
             JOIN summary_value v ON v.value_id=c.paying_credential WHERE h.hour_number=5", [],
            |row| Ok((row.get(0)?, row.get(1)?))).unwrap();
        assert_eq!(rebuilt, (FORMAT, "apikey:plan".into()));
        SUBSCRIPTION_LEDGER_HOURS.with_borrow_mut(BTreeSet::clear);
        equal(
            &subscription_report(&conn, &SubscriptionReportRequest {}).unwrap(),
            &actual,
        );
        SUBSCRIPTION_LEDGER_HOURS.with_borrow(|hours| assert!(hours.is_empty()));
        compare(&conn);
    }

    #[test]
    fn credential_plan_boundaries_still_reduce_only_the_matching_seam_hours() {
        let mut conn = credential_fixture();
        let tx = conn.transaction().unwrap();
        subscription::close_plan_in_tx(
            &tx,
            PlanLedger::Credential,
            &subscription::CloseSubscriptionRequest {
                provider: "provider".into(),
                account_ref: "apikey:plan".into(),
                effective_to: 5 * HOUR_MS + HOUR_MS / 2,
            },
        )
        .unwrap();
        subscription::set_plan_in_tx(
            &tx,
            PlanLedger::Credential,
            &subscription::SetSubscriptionRequest {
                provider: "provider".into(),
                account_ref: "apikey:plan".into(),
                plan_name: "successor".into(),
                recurring_cost_minor: 200,
                currency: "USD".into(),
                amount_exponent: 2,
                period: subscription::SubscriptionPeriod::Month,
                effective_from: 6 * HOUR_MS + HOUR_MS / 2,
            },
            Some("vault"),
        )
        .unwrap();
        // A different credential's boundary must not turn hour 3 into a seam.
        subscription::set_plan_in_tx(
            &tx,
            PlanLedger::Credential,
            &subscription::SetSubscriptionRequest {
                provider: "provider".into(),
                account_ref: "unrelated".into(),
                plan_name: "unrelated".into(),
                recurring_cost_minor: 100,
                currency: "USD".into(),
                amount_exponent: 2,
                period: subscription::SubscriptionPeriod::Month,
                effective_from: 3 * HOUR_MS + HOUR_MS / 2,
            },
            Some("vault"),
        )
        .unwrap();
        tx.commit().unwrap();
        for hour in [5, 6] {
            let mut request: ingest::EventRecordRequest = serde_json::from_value(serde_json::json!({
                "producer":"fixture","producer_ref":format!("boundary-{hour}"),
                "provider":"provider","auth_selection":"routing",
                "charge_basis":"subscription_included","occurred_at_ms":hour * HOUR_MS + 45 * 60_000,
                "measurements":[{"role":"input","unit":"token","kind":"billed","source":"fixture",
                    "quantity_units":12,"quantity_exponent":0}]
            })).unwrap();
            request.resolved_credential = Some("apikey:plan".into());
            let id = ingest::record_event(&mut conn, &request, 1)
                .unwrap()
                .event_id;
            reprice(&mut conn, &id);
        }
        catch_up(&mut conn);
        SUBSCRIPTION_LEDGER_HOURS.with_borrow_mut(BTreeSet::clear);
        let actual = subscription_report(&conn, &SubscriptionReportRequest {}).unwrap();
        SUBSCRIPTION_LEDGER_HOURS
            .with_borrow(|hours| assert_eq!(*hours, BTreeSet::from([Some(5), Some(6)])));
        equal(
            &actual,
            &subscription_report_base(&conn, &SubscriptionReportRequest {}, None).unwrap(),
        );
        assert_eq!(actual.coverage.events_covered_by_credential, 2);
        assert_eq!(actual.coverage.events_unpriced, 3);
        assert_eq!(actual.credential_rows.len(), 2);
        assert_eq!(
            actual
                .credential_rows
                .iter()
                .map(|row| row.covered_measurements)
                .sum::<u64>(),
            2
        );
        compare(&conn);
    }

    #[test]
    fn audit_finds_an_unmarked_adjustment_and_restores_report_parity() {
        let mut conn = conn();
        let id = record(&mut conn, "one", Some(1000), ChargeBasis::MeteredApi, None);
        priced(&mut conn, &id, "USD", 100);
        catch_up(&mut conn);
        let trigger: String = conn
            .query_row(
                "SELECT sql FROM sqlite_schema WHERE name='summary_adjustment_insert'",
                [],
                |row| row.get(0),
            )
            .unwrap();
        conn.execute_batch("DROP TRIGGER summary_adjustment_insert")
            .unwrap();
        adjust(&mut conn, &id, "USD", -25, "unmarked");
        assert_eq!(dirty(&conn), 0);
        assert_eq!(
            spend(&conn, &request("UTC", "day", &[]), 10_000, true)
                .unwrap()
                .unwrap()
                .totals[0]
                .total_nanos,
            100
        );
        let mut maintenance = SummaryMaintenance::default();
        let outcome = step(&mut conn, &mut maintenance);
        assert_eq!(
            spend_report(&conn, &request("UTC", "day", &[]), 10_000)
                .unwrap()
                .totals[0]
                .total_nanos,
            75
        );
        assert!(
            outcome.audited && outcome.mismatch,
            "the independent clean-hour audit must diagnose stale money"
        );
        assert_eq!(dirty(&conn), 1);
        catch_up(&mut conn);
        assert_eq!(
            stored(&conn, Hour { kind: 0, number: 0 })
                .unwrap()
                .cells
                .values()
                .next()
                .unwrap()
                .total,
            75
        );
        conn.execute_batch(&trigger).unwrap();
        compare(&conn);
    }

    fn reprice(conn: &mut Connection, id: &str) {
        let plan = subscription::read_reprice(conn, id).unwrap();
        let resolved = subscription::resolve_reprice_without_catalog(&plan).unwrap();
        let tx = conn.transaction().unwrap();
        subscription::commit_reprice_in_tx(
            &tx,
            &plan,
            &resolved,
            4,
            pricing::PricingOrigin::PricingPass,
        )
        .unwrap();
        tx.commit().unwrap();
    }

    #[test]
    fn audit_walk_resumes_and_discovers_a_base_hour_missing_from_all_summary_tables() {
        let mut conn = conn();
        let id = record(
            &mut conn,
            "known",
            Some(1000),
            ChargeBasis::MeteredApi,
            None,
        );
        priced(&mut conn, &id, "USD", 100);
        catch_up(&mut conn);
        let trigger: String = conn
            .query_row(
                "SELECT sql FROM sqlite_schema WHERE name='summary_event_insert'",
                [],
                |row| row.get(0),
            )
            .unwrap();
        conn.execute_batch("DROP TRIGGER summary_event_insert")
            .unwrap();
        record(
            &mut conn,
            "unmarked",
            Some(HOUR_MS + 1000),
            ChargeBasis::Unknown,
            None,
        );
        assert_eq!(dirty(&conn), 0);
        assert_eq!(coverage(&conn, 10_000).unwrap().unwrap().events_total, 1);
        let mut first = SummaryMaintenance::default();
        let result = step(&mut conn, &mut first);
        assert!(result.audited && !result.mismatch);
        assert_eq!(
            conn.query_row("SELECT after_hour FROM summary_audit_state", [], |row| row
                .get::<_, i64>(
                0
            ))
            .unwrap(),
            0
        );
        let mut restarted = SummaryMaintenance::default();
        let result = step(&mut conn, &mut restarted);
        assert!(result.audited && result.mismatch);
        assert_eq!(dirty(&conn), 1);
        assert_eq!(
            ledger_coverage(&conn, &LedgerCoverageRequest {}, 10_000)
                .unwrap()
                .events_total,
            2
        );
        step(&mut conn, &mut restarted);
        let result = step(&mut conn, &mut restarted);
        assert!(result.audit_completed);
        assert_eq!(result.examined, 2);
        assert_eq!(result.hours, 2);
        assert_eq!(result.mismatches, 1);
        // The next whole-ledger pass waits a day, because a pass re-reads the
        // whole store.
        assert_eq!(
            conn.query_row("SELECT next_due_ms FROM summary_audit_state", [], |row| row
                .get::<_, i64>(0))
                .unwrap(),
            AFTER_EVERY_HOUR_MS + 24 * HOUR_MS
        );
        conn.execute_batch(&trigger).unwrap();
        compare(&conn);
    }
    fn declare(conn: &mut Connection, from: i64) {
        let tx = conn.transaction().unwrap();
        subscription::set_subscription_in_tx(
            &tx,
            &subscription::SetSubscriptionRequest {
                provider: "provider".into(),
                account_ref: "account".into(),
                plan_name: "fixture".into(),
                recurring_cost_minor: 100,
                currency: "USD".into(),
                amount_exponent: 2,
                period: subscription::SubscriptionPeriod::Month,
                effective_from: from,
            },
            None,
        )
        .unwrap();
        tx.commit().unwrap();
    }
    pub(in crate::report::hourly) fn correct_basis(conn: &mut Connection, id: &str) {
        let plan = subscription::read_basis_correction(
            conn,
            &ingest::BasisCorrectRequest {
                event_id: id.into(),
                corrected_basis: ChargeBasis::Unknown,
                reason: "fixture correction".into(),
            },
        )
        .unwrap();
        let resolved = subscription::resolve_reprice_without_catalog(&plan).unwrap();
        let tx = conn.transaction().unwrap();
        ingest::correct_basis_in_tx(&tx, &plan, &resolved, 5).unwrap();
        tx.commit().unwrap();
    }

    #[test]
    fn coverage_backfill_and_basis_correction_replace_the_whole_clean_partition() {
        let mut conn = conn();
        let id = record(
            &mut conn,
            "subscription",
            Some(HOUR_MS + 1000),
            ChargeBasis::SubscriptionIncluded,
            None,
        );
        reprice(&mut conn, &id);
        catch_up(&mut conn);
        assert_eq!(
            subscription_report(&conn, &SubscriptionReportRequest {})
                .unwrap()
                .coverage
                .events_unpriced,
            1
        );
        declare(&mut conn, HOUR_MS / 2);
        assert_eq!(
            subscription::coverage_backfill_page(&conn, None, 100)
                .unwrap()
                .events
                .into_iter()
                .map(|(_, event)| event)
                .collect::<Vec<_>>()
                .as_slice(),
            std::slice::from_ref(&id)
        );
        reprice(&mut conn, &id);
        assert_eq!(dirty(&conn), 1);
        let report = subscription_report(&conn, &SubscriptionReportRequest {}).unwrap();
        assert_eq!(report.rows[0].covered_events, 1);
        assert_eq!(report.coverage.events_unpriced, 0);
        catch_up(&mut conn);
        compare(&conn);
        assert_eq!(
            conn.query_row("SELECT count(*) FROM priced_charge", [], |row| row
                .get::<_, i64>(0))
                .unwrap(),
            4
        );
        assert_eq!(conn.query_row("SELECT count(*) FROM summary_cell c JOIN summary_value v ON v.value_id=c.currency WHERE v.value='USD'",[],|row|row.get::<_,i64>(0)).unwrap(),1);
        correct_basis(&mut conn, &id);
        assert_eq!(dirty(&conn), 1);
        compare(&conn);
        catch_up(&mut conn);
        compare(&conn);
        assert_eq!(
            conn.query_row("SELECT count(*) FROM priced_charge", [], |row| row
                .get::<_, i64>(0))
                .unwrap(),
            6
        );
        let bases:Vec<String>=conn.prepare("SELECT v.value FROM summary_cell c JOIN summary_value v ON v.value_id=c.charge_basis").unwrap().query_map([],|row|row.get(0)).unwrap().collect::<Result<_,_>>().unwrap();
        assert_eq!(bases, ["unknown"]);
    }

    #[test]
    fn thalamus_payer_coverage_is_live_on_base_and_hourly_paths() {
        let mut conn = conn();
        let request:ingest::EventRecordRequest=serde_json::from_value(serde_json::json!({"producer":"fixture","producer_ref":"payer-coverage","charge_basis":"unknown","occurred_at_ms":1000,"measurements":[]})).unwrap();
        ingest::record_event(&mut conn, &request, 1).unwrap();
        conn.execute(
            "INSERT INTO thalamus_payer_coverage VALUES ('late','attempt-a')",
            [],
        )
        .unwrap();
        let before = ledger_coverage_base(&conn, &LedgerCoverageRequest {}, 10_000).unwrap();
        assert_eq!(before.thalamus_payer.as_ref().unwrap().late_payer_rows, 1);
        catch_up(&mut conn);
        assert!(coverage(&conn, 10_000).unwrap().is_some());
        conn.execute(
            "INSERT INTO thalamus_payer_coverage VALUES ('late','attempt-b')",
            [],
        )
        .unwrap();
        let hourly = ledger_coverage(&conn, &LedgerCoverageRequest {}, 10_000).unwrap();
        let base = ledger_coverage_base(&conn, &LedgerCoverageRequest {}, 10_000).unwrap();
        assert_eq!(hourly.thalamus_payer, base.thalamus_payer);
        assert_eq!(hourly.thalamus_payer.unwrap().late_payer_rows, 2);
    }

    #[test]
    fn examined_declined_zero_is_visible_in_report_coverage() {
        let mut conn = conn();
        let mut request:ingest::EventRecordRequest=serde_json::from_value(serde_json::json!({"producer":"fixture","producer_ref":"zero","charge_basis":"unknown","occurred_at_ms":1000,
            "measurements":[{"role":"input","unit":"token","kind":"billed","source":"fixture","quantity_units":0,"quantity_exponent":0}]})).unwrap();
        request.work_class = Some(String::new());
        let id = ingest::record_event(&mut conn, &request, 1)
            .unwrap()
            .event_id;
        reprice(&mut conn, &id);
        catch_up(&mut conn);
        let report = ledger_coverage(&conn, &LedgerCoverageRequest {}, 10_000).unwrap();
        assert_eq!(report.events_unpriced, 0);
        assert_eq!(
            report.unpriced_measurements_by_reason["charge_basis_unknown"],
            1
        );
        let report = work_class_report(&conn, &WorkClassReportRequest {}).unwrap();
        assert_eq!(report.rows[0].cost_sample_n, 0);
        assert_eq!(
            report.rows[0].excluded_from_sample.reasons["currency_unknown"],
            1
        );
        compare(&conn);
    }

    struct Random(u64);
    impl Random {
        fn next(&mut self) -> u64 {
            self.0 = self
                .0
                .wrapping_mul(6_364_136_223_846_793_005)
                .wrapping_add(1);
            self.0
        }
        fn pick<T: Copy>(&mut self, values: &[T]) -> T {
            values[usize::try_from(self.next() % u64::try_from(values.len()).unwrap()).unwrap()]
        }
    }
    #[test]
    fn random_fixtures_are_byte_identical_when_clean_dirty_repriced_or_half_filled() {
        let run = |seed: u64| {
            let mut conn = conn();
            let mut random = Random(seed);
            let (month, day) = match seed % 4 {
                0 => (10, 24),
                1 => (3, 7),
                2 => (3, 28),
                _ => (4, 4),
            };
            let base = Utc
                .with_ymd_and_hms(2026, month, day, 0, 0, 0)
                .single()
                .unwrap()
                .timestamp_millis();
            observed_record(&mut conn, base + 3 * HOUR_MS);
            declare(&mut conn, base + 30 * 60_000);
            let tx = conn.transaction().unwrap();
            for credential in ["api-key", "payer-a", "payer-b"] {
                subscription::set_plan_in_tx(
                    &tx,
                    PlanLedger::Credential,
                    &subscription::SetSubscriptionRequest {
                        provider: "provider".into(),
                        account_ref: credential.into(),
                        plan_name: "fixture".into(),
                        recurring_cost_minor: 100,
                        currency: "USD".into(),
                        amount_exponent: 2,
                        period: subscription::SubscriptionPeriod::Month,
                        effective_from: base + 30 * 60_000,
                    },
                    Some("vault"),
                )
                .unwrap();
            }
            tx.commit().unwrap();
            // Same visible dimensions and hour, but different paying credentials:
            // neither the routing credential nor the provider identifies the plan.
            for (index, resolved) in [
                Some("payer-a"),
                Some("payer-b"),
                None,
                Some("uncovered"),
                Some(""),
            ]
            .into_iter()
            .enumerate()
            {
                let mut request: ingest::EventRecordRequest =
                    serde_json::from_value(serde_json::json!({
                    "producer":"fixture","producer_ref":format!("payer-{index}"),
                    "provider":"provider","auth_selection":"api-key",
                    "charge_basis":"subscription_included","occurred_at_ms":base + HOUR_MS,
                    "measurements":[{"role":"input","unit":"token","kind":"billed","source":"fixture",
                        "quantity_units":12,"quantity_exponent":0}]
                })).unwrap();
                request.resolved_credential = resolved.map(str::to_owned);
                let id = ingest::record_event(&mut conn, &request, 1)
                    .unwrap()
                    .event_id;
                reprice(&mut conn, &id);
            }
            let paid = record(
                &mut conn,
                "bootstrap-usd",
                Some(base + HOUR_MS),
                ChargeBasis::MeteredApi,
                Some("coding"),
            );
            priced(&mut conn, &paid, "USD", 500);
            let yen = record(
                &mut conn,
                "bootstrap-jpy",
                Some(base + 2 * HOUR_MS),
                ChargeBasis::MeteredApi,
                None,
            );
            priced(&mut conn, &yen, "JPY", 300);
            for index in 0..72_i64 {
                let basis = random.pick(&[
                    ChargeBasis::MeteredApi,
                    ChargeBasis::SubscriptionIncluded,
                    ChargeBasis::Unknown,
                ]);
                let time = if index % 13 == 0 {
                    None
                } else {
                    Some(
                        base + index * 8 * HOUR_MS
                            + i64::try_from(random.next() % u64::try_from(HOUR_MS).unwrap())
                                .unwrap(),
                    )
                };
                let input = random.pick(&[Some(0_i64), Some(12), Some(123), None]);
                let exponent = if input.is_some() {
                    Some(random.pick(&[0_i32, -1, -2]))
                } else {
                    None
                };
                let measurements = if index % 17 == 0 {
                    vec![]
                } else {
                    vec![
                        serde_json::json!({"role":"input","unit":"token","kind":"billed","source":"fixture","quantity_units":input,"quantity_exponent":exponent}),
                        serde_json::json!({"role":"output","unit":"token","kind":"billed","source":"fixture","quantity_units":0,"quantity_exponent":0}),
                    ]
                };
                let mut request:ingest::EventRecordRequest=serde_json::from_value(serde_json::json!({"producer":random.pick(&["fixture","other-fixture"]),"producer_ref":format!("{seed}-{index}"),
                    "provider":random.pick(&[Some("provider"),Some("other-provider"),None]),"model":random.pick(&[Some("model"),Some("other-model"),None]),
                    "account_ref":random.pick(&[Some("account"),Some("other-account"),Some(""),None]),"auth_selection":random.pick(&[Some("api-key"),Some("payer-b"),Some(""),None]),
                    "project_root":random.pick(&[Some("/fixture/project"),Some("/fixture/other"),None]),"work_class":random.pick(&[Some("coding"),Some("review"),Some(""),None]),
                    "occurred_at_ms":time,"charge_basis":basis.as_str(),"measurements":measurements})).unwrap();
                request.resolved_credential = random
                    .pick(&[
                        Some("payer-a"),
                        Some("payer-b"),
                        Some("uncovered"),
                        Some(""),
                        None,
                    ])
                    .map(str::to_owned);
                let id = ingest::record_event(&mut conn, &request, 1)
                    .unwrap()
                    .event_id;
                if request.measurements.is_empty() {
                    continue;
                }
                if basis == ChargeBasis::MeteredApi && time.is_some() && index % 5 == 0 {
                    priced(
                        &mut conn,
                        &id,
                        random.pick(&["USD", "JPY"]),
                        if input == Some(0) {
                            0
                        } else {
                            i64::try_from(random.next() % 500).unwrap()
                        },
                    );
                } else {
                    reprice(&mut conn, &id);
                }
                if index % 7 == 0 {
                    add_reading(&conn, &id);
                }
            }
            compare(&conn);
            catch_up(&mut conn);
            let payers = conn.prepare(
                "SELECT v.value FROM summary_cell c JOIN summary_value v ON v.value_id=c.paying_credential
                 WHERE c.hour_number=?1 AND c.paying_credential<>0 ORDER BY v.value").unwrap().query_map(
                    [(base + HOUR_MS).div_euclid(HOUR_MS)], |row| row.get::<_, String>(0)
                ).unwrap().collect::<rusqlite::Result<BTreeSet<_>>>().unwrap();
            assert_eq!(
                payers,
                BTreeSet::from(
                    ["", "api-key", "payer-a", "payer-b", "uncovered"].map(str::to_owned)
                )
            );
            assert_eq!(conn.query_row(
                "SELECT count(*) FROM summary_cell c JOIN summary_value b ON b.value_id=c.charge_basis
                 WHERE b.value='unknown' AND c.paying_credential<>0",
                [], |row| row.get::<_, i64>(0)).unwrap(), 0);
            assert!(spend(
                &conn,
                &request("UTC", "month", &["provider", "model"]),
                10_000,
                true,
            )
            .unwrap()
            .is_some());
            compare(&conn);
            adjust(&mut conn, &paid, "USD", -25, &format!("refund-{seed}"));
            compare(&conn);
            correct_basis(&mut conn, &paid);
            compare(&conn);
            catch_up(&mut conn);
            compare(&conn);
            conn.execute("INSERT OR IGNORE INTO summary_dirty_hour SELECT kind,hour_number FROM (SELECT kind,hour_number,ROW_NUMBER() OVER(ORDER BY kind,hour_number) AS ordinal FROM summary_hour) WHERE ordinal%2=0",[]).unwrap();
            assert!(coverage(&conn, 10_000).unwrap().is_some());
            compare(&conn);
            catch_up(&mut conn);
            compare(&conn);
        };
        // Every seed has its own store, so they run side by side.
        std::thread::scope(|scope| {
            for seed in 1..=6 {
                scope.spawn(move || run(seed));
            }
        });
    }

    fn query_plan(conn: &Connection, sql: &str) -> String {
        let mut statement = conn.prepare(&format!("EXPLAIN QUERY PLAN {sql}")).unwrap();
        let mut rows = statement.query([]).unwrap();
        let mut text = String::new();
        while let Some(row) = rows.next().unwrap() {
            text.push_str(&row.get::<_, String>(3).unwrap());
            text.push('\n');
        }
        text
    }

    #[test]
    fn stale_hour_lookup_uses_the_partial_index_and_current_stores_stay_idle() {
        for hours in [200, 20_000] {
            let mut conn = conn();
            conn.execute_batch(&format!(
                "WITH RECURSIVE n(i) AS (SELECT 0 UNION ALL SELECT i+1 FROM n WHERE i<{hours}-1)
                 INSERT INTO summary_hour(kind,hour_number,revision,built_revision,format_version)
                 SELECT 0,i,1,1,{FORMAT} FROM n;
                 UPDATE attribution_hour SET summary_revision=1,summary_attribution_revision=revision;
                 UPDATE summary_audit_state SET next_due_ms={};",
                i64::MAX
            ))
            .unwrap();
            for after in [
                None,
                Some(Hour {
                    kind: 0,
                    number: hours / 2,
                }),
            ] {
                let plan = query_plan(&conn, &stale_hour_sql(after));
                assert!(plan.contains("summary_hour_stale"), "{plan}");
                assert!(
                    !plan.lines().any(|line| line.trim() == "SCAN summary_hour"),
                    "{plan}"
                );
                assert!(!plan.contains("TEMP B-TREE"), "{plan}");
                if after.is_some() {
                    assert!(plan.contains("SEARCH summary_hour"), "{plan}");
                }
            }
            let mut maintenance = SummaryMaintenance::default();
            let counter = crate::store::VmCounter::start(&conn);
            let outcome = step_with_shared_connection(&conn, &mut maintenance);
            let steps = counter.steps();
            assert!(
                steps < 200,
                "idle step used {steps} VM steps for {hours} current hours"
            );
            assert!(!outcome.published);
            assert!(!outcome.audited);
            assert!(!maintenance.has_pending());

            conn.execute(
                "UPDATE summary_hour SET format_version=NULL WHERE hour_number=?1",
                [hours - 1],
            )
            .unwrap();
            let counter = crate::store::VmCounter::start(&conn);
            let stale: (i64, i64) = conn
                .query_row(&stale_hour_sql(None), [], |row| {
                    Ok((row.get(0)?, row.get(1)?))
                })
                .unwrap();
            let steps = counter.steps();
            assert_eq!(stale, (0, hours - 1));
            assert!(
                steps < 100,
                "stale lookup used {steps} VM steps for {hours} hours"
            );
            let outcome = step(&mut conn, &mut maintenance);
            assert!(outcome.published);
            assert_eq!(outcome.hour, Some(stale));
            assert!(!outcome.mismatch);
            let counter = crate::store::VmCounter::start(&conn);
            assert!(!step_with_shared_connection(&conn, &mut maintenance).published);
            let steps = counter.steps();
            assert!(
                steps < 200,
                "idle wrapped step used {steps} VM steps for {hours} current hours"
            );
        }
    }

    #[test]
    fn attribution_backlog_is_not_blocked_by_a_deferred_main_hour() {
        let mut conn = conn();
        for (id, at, work) in [
            ("large-a", 0, "coding"),
            ("large-b", 0, "analysis"),
            ("later", HOUR_MS, "coding"),
        ] {
            record(&mut conn, id, Some(at), ChargeBasis::MeteredApi, Some(work));
        }
        catch_up(&mut conn);
        conn.execute("UPDATE summary_audit_state SET next_due_ms=?1", [i64::MAX])
            .unwrap();
        conn.execute(
            "UPDATE summary_hour SET format_version=?1 WHERE hour_number=0",
            [FORMAT - 1],
        )
        .unwrap();
        attribution::bump(&conn, Hour { kind: 0, number: 1 });
        let mut maintenance = SummaryMaintenance {
            max_publication_rows: Some(3),
            ..Default::default()
        };
        assert!(step(&mut conn, &mut maintenance).deferred);
        let later = step(&mut conn, &mut maintenance);
        assert_eq!(later.hour, Some((0, 1)));
        assert!(later.published && later.attribution_only);
    }

    #[test]
    fn a_deferred_dirty_hour_leaves_turns_for_stale_and_attribution_hours() {
        let mut conn = conn();
        for (id, at, work) in [
            ("large-a", 0, "coding"),
            ("large-b", 0, "analysis"),
            ("stale", HOUR_MS, "coding"),
            ("attribution", 2 * HOUR_MS, "coding"),
        ] {
            record(&mut conn, id, Some(at), ChargeBasis::MeteredApi, Some(work));
        }
        catch_up(&mut conn);
        conn.execute("UPDATE summary_audit_state SET next_due_ms=?1", [i64::MAX])
            .unwrap();
        conn.execute(
            "UPDATE summary_hour SET format_version=?1 WHERE hour_number=1",
            [FORMAT - 1],
        )
        .unwrap();
        attribution::bump(&conn, Hour { kind: 0, number: 2 });
        record(
            &mut conn,
            "large-c",
            Some(0),
            ChargeBasis::MeteredApi,
            Some("coding"),
        );
        assert_eq!(dirty(&conn), 1);
        let mut maintenance = SummaryMaintenance {
            max_publication_rows: Some(3),
            ..Default::default()
        };
        let first = step(&mut conn, &mut maintenance);
        assert_eq!(first.hour, Some((0, 0)));
        assert!(first.deferred);
        let published = (0..4)
            .map(|_| step(&mut conn, &mut maintenance))
            .filter(|outcome| outcome.published)
            .map(|outcome| (outcome.hour, outcome.attribution_only))
            .collect::<Vec<_>>();
        assert_eq!(published, [(Some((0, 1)), false), (Some((0, 2)), true)]);
        assert_eq!(dirty(&conn), 1);
    }

    #[test]
    fn deferred_stale_hour_does_not_block_later_stale_hours() {
        let mut conn = conn();
        for (id, time, work) in [
            ("large-one", 0, "coding"),
            ("large-two", 0, "analysis"),
            ("later-one", HOUR_MS, "coding"),
            ("later-two", 2 * HOUR_MS, "coding"),
        ] {
            record(
                &mut conn,
                id,
                Some(time),
                ChargeBasis::MeteredApi,
                Some(work),
            );
        }
        catch_up(&mut conn);
        conn.execute("UPDATE summary_hour SET format_version=?1", [FORMAT - 1])
            .unwrap();
        conn.execute("UPDATE summary_audit_state SET next_due_ms=?1", [i64::MAX])
            .unwrap();
        assert_eq!(dirty(&conn), 0);
        // One cell and its two quantities fit; the two-cell hour must defer.
        let mut maintenance = SummaryMaintenance {
            max_publication_rows: Some(3),
            ..SummaryMaintenance::default()
        };
        for number in 0..3 {
            let outcome = step(&mut conn, &mut maintenance);
            assert_eq!(outcome.hour, Some((0, number)));
            assert_eq!(outcome.deferred, number == 0);
            assert_eq!(outcome.published, number != 0);
            assert!(!outcome.audited);
            assert!(!outcome.mismatch);
            compare(&conn);
        }
        let versions: Vec<(i64, i64)> = conn
            .prepare(
                "SELECT hour_number,format_version FROM summary_hour ORDER BY kind,hour_number",
            )
            .unwrap()
            .query_map([], |row| Ok((row.get(0)?, row.get(1)?)))
            .unwrap()
            .collect::<Result<_, _>>()
            .unwrap();
        assert_eq!(versions, vec![(0, FORMAT - 1), (1, FORMAT), (2, FORMAT)]);
        let retried = step(&mut conn, &mut maintenance);
        assert_eq!(retried.hour, Some((0, 0)));
        assert!(retried.deferred);
    }

    /// Fills one old hour with more events than one chunk holds, then adds
    /// `later` events in a much later hour, all through plain inserts so the
    /// fixture is quick at any size.
    fn busy_old_hour(later: i64) -> Connection {
        let conn = conn();
        let events = i64::try_from(CHUNK).unwrap() + 10;
        conn.execute_batch(&format!(
            "WITH RECURSIVE n(i) AS (SELECT 0 UNION ALL SELECT i+1 FROM n WHERE i<{events}-1)
             INSERT INTO usage_event(event_id,producer,producer_ref,occurred_at_ms,recorded_at_ms,charge_basis)
             SELECT 'old-'||i,'fixture','old-'||i,i,1,'metered_api' FROM n;
             WITH RECURSIVE n(i) AS (SELECT 0 UNION ALL SELECT i+1 FROM n WHERE i<{later}-1)
             INSERT INTO usage_event(event_id,producer,producer_ref,occurred_at_ms,recorded_at_ms,charge_basis)
             SELECT 'new-'||i,'fixture','new-'||i,{}+i,1,'metered_api' FROM n;",
            1_000 * HOUR_MS
        ))
        .unwrap();
        conn
    }

    #[test]
    fn format_stale_hours_rebuild_with_the_same_chunk_budget() {
        let mut conn = busy_old_hour(10);
        catch_up(&mut conn);
        conn.execute("UPDATE summary_audit_state SET next_due_ms=?1", [i64::MAX])
            .unwrap();
        conn.execute(
            "UPDATE summary_hour SET format_version=?1 WHERE hour_number=0",
            [FORMAT - 1],
        )
        .unwrap();
        assert_eq!(dirty(&conn), 0);
        let mut maintenance = SummaryMaintenance::default();
        assert!(!step(&mut conn, &mut maintenance).published);
        let pending = maintenance.pending.as_ref().unwrap();
        assert_eq!(pending.data.events, u64::try_from(CHUNK).unwrap());
        assert!(!pending.audit);
        let version: i64 = conn
            .query_row(
                "SELECT format_version FROM summary_hour WHERE hour_number=0",
                [],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(version, FORMAT - 1);
        let outcome = step(&mut conn, &mut maintenance);
        assert!(outcome.published);
        assert_eq!(outcome.chunks, 2);
        assert!(!outcome.audited);
        assert!(!outcome.mismatch);
        assert_eq!(
            stored(&conn, Hour { kind: 0, number: 0 }).unwrap().events,
            u64::try_from(CHUNK).unwrap() + 10
        );
        let version: i64 = conn
            .query_row(
                "SELECT format_version FROM summary_hour WHERE hour_number=0",
                [],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(version, FORMAT);
    }

    #[test]
    fn resumed_hour_chunk_reads_its_hour_not_the_later_ledger() {
        let mut measured = Vec::new();
        for later in [1_000, 5_000] {
            let conn = busy_old_hour(later);
            let mut maintenance = SummaryMaintenance::default();
            // The first chunk takes the first CHUNK events of the old hour.
            assert!(!maintenance.read_chunk(&conn, AFTER_EVERY_HOUR_MS).unwrap());
            assert_eq!(
                maintenance.pending.as_ref().unwrap().hour,
                Hour { kind: 0, number: 0 }
            );
            let counter = crate::store::VmCounter::start(&conn);
            let ready = maintenance.read_chunk(&conn, AFTER_EVERY_HOUR_MS).unwrap();
            measured.push(counter.steps());
            let build = maintenance.pending.as_ref().unwrap();
            assert!(ready);
            assert_eq!(build.data.events, u64::try_from(CHUNK).unwrap() + 10);
            assert_eq!(build.after, Some(i64::try_from(CHUNK).unwrap() + 10));
        }
        // 4,000 more later events must not cost the resumed chunk anything.
        assert!(
            measured[1] < measured[0] + 100,
            "resumed chunk VM steps grew with later history: {measured:?}"
        );
        let conn = busy_old_hour(10);
        let hour = Hour { kind: 0, number: 0 };
        let plan = query_plan(&conn, &page_end_sql(hour, Some(5_000)));
        assert!(plan.contains("usage_event_summary_time"), "{plan}");
        assert!(!plan.contains("rowid>"), "{plan}");
        assert!(!plan.contains("SCAN usage_event"), "{plan}");
        // Each reduction statement reads the page through a range closed on
        // both sides, either the key range or the hour's time range.
        let plan = query_plan(
            &conn,
            &format!(
                "SELECT event_key FROM usage_event WHERE {}",
                chunk_filter(hour, Some(5_000), 5_010)
            ),
        );
        assert!(
            plan.contains("(rowid>? AND rowid<?)")
                || plan
                    .contains("usage_event_summary_time (occurred_at_ms>? AND occurred_at_ms<?)"),
            "{plan}"
        );
        assert!(!plan.contains("SCAN usage_event"), "{plan}");
    }

    fn unused_dictionary_values(conn: &Connection, count: i64) {
        conn.execute_batch(&format!(
            "WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i+1 FROM n WHERE i<{count})
             INSERT INTO summary_value(value) SELECT 'unused-'||i FROM n;"
        ))
        .unwrap();
    }

    #[test]
    fn publishing_and_reading_one_hour_load_only_the_dictionary_values_it_uses() {
        let mut publish = Vec::new();
        let mut read = Vec::new();
        let mut published = Vec::new();
        for unused in [100, 2_000] {
            let mut conn = conn();
            let id = record(&mut conn, "one", Some(1_000), ChargeBasis::MeteredApi, None);
            priced(&mut conn, &id, "USD", 100);
            unused_dictionary_values(&conn, unused);
            let counter = crate::store::VmCounter::start(&conn);
            catch_up_with_shared_connection(&conn);
            publish.push(counter.steps());
            let hour = Hour { kind: 0, number: 0 };
            let counter = crate::store::VmCounter::start(&conn);
            let data = stored(&conn, hour).unwrap();
            read.push(counter.steps());
            assert_eq!(data.events, 1);
            published.push(format!("{data:?}"));
            compare(&conn);
        }
        assert_eq!(published[0], published[1]);
        assert!(publish[1] < publish[0] + 100, "publication: {publish:?}");
        assert!(read[1] < read[0] + 100, "stored hour read: {read:?}");
    }

    fn record_project(conn: &mut Connection, id: &str, project: &str) -> String {
        let request: ingest::EventRecordRequest = serde_json::from_value(serde_json::json!({
            "producer":"fixture","producer_ref":id,"provider":"provider","model":"model","account_ref":"account",
            "project_root":project,"charge_basis":"metered_api","occurred_at_ms":1_000,
            "measurements":[{"role":"input","unit":"token","kind":"billed","source":"fixture","quantity_units":12,"quantity_exponent":0},
                {"role":"output","unit":"token","kind":"billed","source":"fixture","quantity_units":0,"quantity_exponent":0}]
        }))
        .unwrap();
        ingest::record_event(conn, &request, 1).unwrap().event_id
    }
    /// One clean hour holding a selected and an unselected project cell. The
    /// unselected cell then gets `extra` money and quantity rows in as many
    /// new dictionary values: summary history a filtered report never uses.
    fn unselected_summary_history(extra: i64) -> Connection {
        let mut conn = conn();
        let selected = record_project(&mut conn, "selected", "/fixture/selected");
        priced(&mut conn, &selected, "USD", 100);
        let other = record_project(&mut conn, "other", "/fixture/other");
        priced(&mut conn, &other, "USD", 50);
        catch_up(&mut conn);
        compare(&conn);
        unused_dictionary_values(&conn, extra);
        conn.execute_batch(
            "INSERT INTO summary_money SELECT c.cell_id,0,v.value_id,'0',1
               FROM summary_cell c JOIN summary_value p ON p.value_id=c.project, summary_value v
              WHERE p.value='/fixture/other' AND v.value LIKE 'unused-%';
             INSERT INTO summary_quantity SELECT c.cell_id,v.value_id,v.value_id,0,'1',1,'1',1,1
               FROM summary_cell c JOIN summary_value p ON p.value_id=c.project, summary_value v
              WHERE p.value='/fixture/other' AND v.value LIKE 'unused-%';",
        )
        .unwrap();
        conn
    }

    #[test]
    fn filtered_and_scalar_reports_skip_unselected_summary_history() {
        let mut subscriptions = Vec::new();
        let mut coverages = Vec::new();
        for extra in [100, 2_000] {
            let conn = unselected_summary_history(extra);
            let counter = crate::store::VmCounter::start(&conn);
            let report = super::subscription(&conn, &SubscriptionReportRequest {})
                .unwrap()
                .expect("summaries used");
            subscriptions.push(counter.steps());
            equal(
                &report,
                &subscription_report_base(&conn, &SubscriptionReportRequest {}, None).unwrap(),
            );

            let counter = crate::store::VmCounter::start(&conn);
            coverage(&conn, 10_000).unwrap().expect("summaries used");
            coverages.push(counter.steps());

            // Only the selected cell is kept, though both were read and checked.
            let frame = frame(
                &conn,
                |_, _, _| Ok(false),
                true,
                |key| key.0[Grouping::Project as usize].as_deref() == Some("/fixture/selected"),
            )
            .unwrap()
            .unwrap();
            assert_eq!(frame.cells.len(), 1);
        }
        assert!(
            subscriptions[1] < subscriptions[0] + 100,
            "subscription: {subscriptions:?}"
        );
        assert!(coverages[1] < coverages[0] + 100, "coverage: {coverages:?}");
    }
}
