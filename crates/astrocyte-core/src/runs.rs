//! Session, run and flow totals of one hour over current measurement charges,
//! stored with the hourly report's invalidation, bounded rebuild, publication
//! and audit, and the pieces the Runs reads in `execution::read` share.
use std::collections::BTreeMap;

use rusqlite::{params, Connection};
use serde::{Deserialize, Serialize};

use crate::opencode_compaction::is_compaction;
use crate::report::{hourly::row_diff::Table, ReportError};
use crate::store::{read_sql_integer, sql_integer};

// Format 6 separates runner and host harness in spend cells. Run and spend
// cells are republished together when a migration dirties an affected hour.
pub(crate) const FORMAT: i64 = 6;
const HOUR_MS: i64 = 3_600_000;
const MAX_RANGE: i64 = 31 * 24 * HOUR_MS;
const HARNESSES: &[&str] = &[
    "broca",
    "claude-code",
    "codex",
    "gemini",
    "goose",
    "kimi",
    "omp",
    "opencode",
    "pi",
];

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum RunKey {
    Session { harness: String, session: String },
    Run { harness: String, run_id: String },
    Flow { harness: String, flow_id: String },
}

#[derive(Debug)]
pub enum Error {
    Refusal(&'static str),
    Store(ReportError),
}
impl From<ReportError> for Error {
    fn from(value: ReportError) -> Self {
        Self::Store(value)
    }
}
impl From<rusqlite::Error> for Error {
    fn from(value: rusqlite::Error) -> Self {
        Self::Store(value.into())
    }
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Tokens {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub input: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub output: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub reasoning: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub cache_read: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub cache_write: Option<u64>,
}
fn add<T: Copy + std::ops::Add<Output = T>>(
    left: &mut T,
    right: T,
    checked: impl FnOnce(T, T) -> Option<T>,
) -> Result<(), ReportError> {
    *left = checked(*left, right).ok_or(ReportError::Arithmetic)?;
    Ok(())
}
fn count(left: &mut u64, right: u64) -> Result<(), ReportError> {
    add(left, right, u64::checked_add)
}
fn optional(left: &mut Option<u128>, right: Option<u128>) {
    if let Some(right) = right {
        *left = Some(left.unwrap_or(0).saturating_add(right));
    }
}

// Counts are summed wider than SQLite stores them, so that an hour whose sum
// overflows still differs from one whose count is unknown.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
struct TokenSums {
    input: Option<u128>,
    output: Option<u128>,
    reasoning: Option<u128>,
    cache_read: Option<u128>,
    cache_write: Option<u128>,
}
impl TokenSums {
    fn merge(&mut self, other: &Self) {
        optional(&mut self.input, other.input);
        optional(&mut self.output, other.output);
        optional(&mut self.reasoning, other.reasoning);
        optional(&mut self.cache_read, other.cache_read);
        optional(&mut self.cache_write, other.cache_write);
    }
    fn read(row: &rusqlite::Row<'_>, first: usize) -> Result<Self, ReportError> {
        Ok(Self {
            input: stored_count(row, first)?,
            output: stored_count(row, first + 1)?,
            reasoning: stored_count(row, first + 2)?,
            cache_read: stored_count(row, first + 3)?,
            cache_write: stored_count(row, first + 4)?,
        })
    }
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Cost {
    pub priced: BTreeMap<String, i64>,
    pub covered_measurements: u64,
    pub unpriced_measurements: u64,
    pub unpriced_by_reason: BTreeMap<String, u64>,
    pub pending_measurements: u64,
}
impl Cost {
    fn merge(&mut self, other: &Self) -> Result<(), ReportError> {
        for (currency, nanos) in &other.priced {
            add(
                self.priced.entry(currency.clone()).or_default(),
                *nanos,
                i64::checked_add,
            )?;
        }
        for (reason, n) in &other.unpriced_by_reason {
            count(
                self.unpriced_by_reason.entry(reason.clone()).or_default(),
                *n,
            )?;
        }
        count(&mut self.covered_measurements, other.covered_measurements)?;
        count(&mut self.unpriced_measurements, other.unpriced_measurements)?;
        count(&mut self.pending_measurements, other.pending_measurements)
    }
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
struct Aggregate {
    tokens: TokenSums,
    cost: Cost,
}
impl Aggregate {
    fn merge(&mut self, other: &Self) -> Result<(), ReportError> {
        self.tokens.merge(&other.tokens);
        self.cost.merge(&other.cost)
    }
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Quantity {
    pub units: i64,
    pub exponent: i32,
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Measurement {
    pub role: String,
    pub unit: String,
    pub quantity: Option<Quantity>,
    pub state: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub amount_nanos: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub currency: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
}
#[derive(Clone, Debug, Serialize)]
pub struct DetailItem {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub step_ref: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub segment_ref: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub reply_mid: Option<String>,
    pub occurred_at_ms: Option<i64>,
    pub provider: Option<String>,
    pub model: Option<String>,
    pub measurements: Vec<Measurement>,
}

type CellKey = (RunKey, Option<String>, Option<String>);
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Cell {
    first: i64,
    last: i64,
    steps: u64,
    totals: Aggregate,
    session: Option<String>,
    work_class: Option<String>,
}
pub(crate) type Cells = BTreeMap<CellKey, Cell>;

struct Event {
    id: i64,
    key: Option<RunKey>,
    reference: String,
    time: Option<i64>,
    provider: Option<String>,
    model: Option<String>,
    session: Option<String>,
    work_class: Option<String>,
    broca_attempt: bool,
    broca_producer: bool,
    /// Whether OpenCode asked for a summary of the chat with it. Such a call is
    /// spending of the session but no step of it.
    compaction: bool,
    measurements: Vec<Measurement>,
    reported_output: Option<Quantity>,
}
impl Event {
    fn totals(&self) -> Result<Aggregate, ReportError> {
        let mut totals = Aggregate::default();
        for m in &self.measurements {
            let reported = if m.role == "output" && m.unit == "token" {
                &self.reported_output
            } else {
                &m.quantity
            };
            if let Some(q) = reported {
                if let Some(value) = whole_tokens(q)
                    .filter(|_| m.unit == "token" || m.unit.starts_with("token_cache_"))
                {
                    let target = match m.role.as_str() {
                        "input" => Some(&mut totals.tokens.input),
                        "output" => Some(&mut totals.tokens.output),
                        "reasoning" => Some(&mut totals.tokens.reasoning),
                        "cache_read" => Some(&mut totals.tokens.cache_read),
                        "cache_write" => Some(&mut totals.tokens.cache_write),
                        _ => None,
                    };
                    if let Some(target) = target {
                        optional(target, Some(value));
                    }
                }
            }
            match m.state.as_str() {
                "priced" => add(
                    totals
                        .cost
                        .priced
                        .entry(
                            m.currency
                                .clone()
                                .ok_or(ReportError::Integrity("priced currency absent"))?,
                        )
                        .or_default(),
                    m.amount_nanos
                        .ok_or(ReportError::Integrity("priced amount absent"))?,
                    i64::checked_add,
                )?,
                "covered" => count(&mut totals.cost.covered_measurements, 1)?,
                "unpriced" => {
                    count(&mut totals.cost.unpriced_measurements, 1)?;
                    count(
                        totals
                            .cost
                            .unpriced_by_reason
                            .entry(
                                m.reason
                                    .clone()
                                    .ok_or(ReportError::Integrity("unpriced reason absent"))?,
                            )
                            .or_default(),
                        1,
                    )?;
                }
                "pending" => count(&mut totals.cost.pending_measurements, 1)?,
                _ => return Err(ReportError::Integrity("unknown charge state")),
            }
        }
        // The feed adds reasoning only when output was reported by that step.
        if totals.tokens.output.is_some() {
            optional(&mut totals.tokens.output, totals.tokens.reasoning);
        }
        Ok(totals)
    }
}

fn event_key(
    producer: String,
    session: Option<String>,
    run: Option<String>,
    flow: Option<String>,
) -> Option<RunKey> {
    if producer == "broca" {
        run.map(|run_id| RunKey::Run {
            harness: producer.clone(),
            run_id,
        })
        .or_else(|| {
            flow.map(|flow_id| RunKey::Flow {
                harness: producer,
                flow_id,
            })
        })
    } else if HARNESSES.contains(&producer.as_str()) {
        session.map(|session| RunKey::Session {
            harness: producer,
            session,
        })
    } else {
        None
    }
}

fn base_sql(selected: &str) -> String {
    use crate::report::DERIVED_UNPRICED_SQL;
    let quantity = crate::report::reported_quantity_sql();
    format!("WITH selected AS MATERIALIZED ({selected})
        SELECT e.event_key,e.producer,e.session,e.run_ref,e.flow_ref,e.producer_ref,e.occurred_at_ms,e.provider,e.model,e.work_class,
        m.role,m.unit,m.quantity_units,m.quantity_exponent,h.outcome,h.charge_nanos,h.currency,h.unpriced_reason,m.kind,
        CASE WHEN e.producer='broca' THEN EXISTS(SELECT 1 FROM broca_attempt_detail a WHERE a.event_key=e.event_key) ELSE 0 END,
        CASE WHEN m.role='output' AND m.unit='token' THEN {quantity} END,
        {DERIVED_UNPRICED_SQL}
        FROM selected e LEFT JOIN measurement m ON m.event_key=e.event_key
        LEFT JOIN priced_charge h ON h.event_key=m.event_key AND h.role=m.role AND h.unit=m.unit
            AND NOT EXISTS(SELECT 1 FROM priced_charge child WHERE child.supersedes=h.charge_key)
        ORDER BY e.event_key,m.role,m.unit")
}

fn visit_selected(
    conn: &Connection,
    selected: &str,
    values: &[&dyn rusqlite::ToSql],
    mut observe: impl FnMut(Event) -> Result<(), ReportError>,
) -> Result<(), ReportError> {
    let mut stmt = conn.prepare(&base_sql(selected))?;
    let mut rows = stmt.query(values)?;
    let mut current: Option<Event> = None;
    while let Some(row) = rows.next()? {
        let id = row.get(0)?;
        if current.as_ref().is_none_or(|event| event.id != id) {
            if let Some(event) = current.take() {
                observe(event)?;
            }
            let session: Option<String> = row.get(2)?;
            let producer: String = row.get(1)?;
            let broca_producer = producer == "broca";
            let reference: String = row.get(5)?;
            let compaction = is_compaction(&producer, &reference);
            let key = event_key(producer, session.clone(), row.get(3)?, row.get(4)?);
            current = Some(Event {
                id,
                key,
                reference,
                time: row.get(6)?,
                provider: row.get(7)?,
                model: row.get(8)?,
                session,
                work_class: row.get(9)?,
                broca_attempt: row.get(19)?,
                broca_producer,
                compaction,
                measurements: Vec::new(),
                reported_output: None,
            });
        }
        if let Some(role) = row.get::<_, Option<String>>(10)? {
            use crate::report::DERIVED_UNKNOWN_CHARGE;
            let observed = row.get::<_, String>(18)? == "observed";
            let derived: bool = row.get(21)?;
            let state: String = if observed {
                "unpriced".into()
            } else if derived {
                DERIVED_UNKNOWN_CHARGE.outcome.into()
            } else {
                row.get::<_, Option<String>>(14)?
                    .unwrap_or_else(|| "pending".into())
            };
            let priced = state == "priced";
            let quantity = match (row.get(12)?, row.get(13)?) {
                (Some(units), Some(exponent)) => Some(Quantity { units, exponent }),
                _ => None,
            };
            let event = current
                .as_mut()
                .ok_or(ReportError::Integrity("event absent"))?;
            let unit: String = row.get(11)?;
            if role == "output" && unit == "token" {
                event.reported_output = row
                    .get::<_, Option<i64>>(20)?
                    .zip(quantity.as_ref().map(|q| q.exponent))
                    .map(|(units, exponent)| Quantity { units, exponent });
            }
            event.measurements.push(Measurement {
                role,
                unit,
                quantity,
                amount_nanos: if priced { row.get(15)? } else { None },
                currency: if priced { row.get(16)? } else { None },
                reason: if observed {
                    Some("observed_only".into())
                } else if derived {
                    Some(DERIVED_UNKNOWN_CHARGE.unpriced_reason.into())
                } else if state == "unpriced" {
                    row.get(17)?
                } else {
                    None
                },
                state,
            });
        }
    }
    if let Some(event) = current {
        observe(event)?;
    }
    Ok(())
}

impl Event {
    fn into_detail_item(self, reply_mid: Option<String>) -> DetailItem {
        let (step_ref, segment_ref) = if self.broca_producer && !self.broca_attempt {
            (None, Some(self.reference))
        } else {
            (Some(self.reference), None)
        };
        DetailItem {
            step_ref,
            segment_ref,
            reply_mid,
            occurred_at_ms: self.time,
            provider: self.provider,
            model: self.model,
            measurements: self.measurements,
        }
    }
}

pub(crate) fn detail_items(
    conn: &Connection,
    keys: &[i64],
) -> Result<Vec<DetailItem>, ReportError> {
    let keys = serde_json::to_string(keys)
        .map_err(|_| ReportError::Integrity("cannot encode detail item keys"))?;
    let mut statement = conn.prepare_cached(
        "SELECT m.event_key,m.message_id FROM json_each(?1) k
         CROSS JOIN step_message m ON m.event_key=k.value",
    )?;
    let mut replies = statement
        .query_map([&keys], |row| Ok((row.get(0)?, row.get(1)?)))?
        .collect::<Result<BTreeMap<i64, _>, _>>()?;
    let mut items = BTreeMap::new();
    visit_selected(
        conn,
        "SELECT * FROM usage_event WHERE event_key IN (SELECT value FROM json_each(?1))",
        &[&keys],
        |event| {
            let reply_mid = replies.remove(&event.id);
            items.insert((event.time, event.id), event.into_detail_item(reply_mid));
            Ok(())
        },
    )?;
    Ok(items.into_values().collect())
}

fn merge_cell(left: &mut Cell, other: &Cell) -> Result<(), ReportError> {
    left.first = left.first.min(other.first);
    left.last = left.last.max(other.last);
    count(&mut left.steps, other.steps)?;
    left.totals.merge(&other.totals)?;
    left.session = left.session.clone().max(other.session.clone());
    left.work_class = left.work_class.clone().max(other.work_class.clone());
    Ok(())
}
fn insert(cells: &mut Cells, key: CellKey, cell: Cell) -> Result<(), ReportError> {
    if let Some(left) = cells.get_mut(&key) {
        merge_cell(left, &cell)
    } else {
        cells.insert(key, cell);
        Ok(())
    }
}
pub(crate) fn observe(
    conn: &Connection,
    filter: &str,
    cells: &mut Cells,
) -> Result<(), ReportError> {
    let selected =
        format!("SELECT * FROM usage_event INDEXED BY usage_event_summary_time WHERE {filter}");
    visit_selected(conn, &selected, &[], |event| {
        if let Some(key) = &event.key {
            let time = event.time.unwrap_or(0);
            insert(
                cells,
                (key.clone(), event.provider.clone(), event.model.clone()),
                Cell {
                    first: time,
                    last: time,
                    steps: u64::from(!event.compaction),
                    totals: event.totals()?,
                    session: event.session,
                    work_class: event.work_class,
                },
            )?;
        }
        Ok(())
    })
}

pub(crate) const CELLS: Table = Table {
    name: "summary_run_cell",
    keys: &["kind", "hour_number", "run_key", "provider", "model"],
    values: &[
        "first_ms",
        "last_ms",
        "steps",
        "input",
        "output",
        "reasoning",
        "cache_read",
        "cache_write",
        "priced",
        "covered",
        "unpriced",
        "pending",
        "reasons",
        "session",
        "work_class",
    ],
    owned: "kind=?1 AND hour_number=?2",
};
const CELL_COLUMNS: &str = "run_key,provider,model,first_ms,last_ms,steps,input,output,reasoning,cache_read,cache_write,priced,covered,unpriced,pending,reasons,session,work_class";
fn parsed<T: serde::de::DeserializeOwned>(
    row: &rusqlite::Row<'_>,
    column: usize,
) -> Result<T, ReportError> {
    serde_json::from_str(&row.get::<_, String>(column)?)
        .map_err(|_| ReportError::Integrity("invalid run summary value"))
}
fn cell_row(row: &rusqlite::Row<'_>) -> Result<(CellKey, Cell), ReportError> {
    Ok((
        (parsed(row, 0)?, parsed(row, 1)?, parsed(row, 2)?),
        Cell {
            first: row.get(3)?,
            last: row.get(4)?,
            steps: read_sql_integer(row, 5)?,
            totals: Aggregate {
                tokens: TokenSums::read(row, 6)?,
                cost: Cost {
                    priced: parsed(row, 11)?,
                    covered_measurements: read_sql_integer(row, 12)?,
                    unpriced_measurements: read_sql_integer(row, 13)?,
                    pending_measurements: read_sql_integer(row, 14)?,
                    unpriced_by_reason: parsed(row, 15)?,
                },
            },
            session: row.get(16)?,
            work_class: row.get(17)?,
        },
    ))
}
pub(crate) fn stored(conn: &Connection, kind: i64, hour: i64) -> Result<Cells, ReportError> {
    let mut stmt = conn.prepare(&format!(
        "SELECT {CELL_COLUMNS} FROM summary_run_cell WHERE kind=?1 AND hour_number=?2"
    ))?;
    let mut rows = stmt.query(params![kind, hour])?;
    let mut cells = Cells::new();
    while let Some(row) = rows.next()? {
        let (key, cell) = cell_row(row)?;
        cells.insert(key, cell);
    }
    Ok(cells)
}
pub(crate) fn replace(
    conn: &Connection,
    kind: i64,
    hour: i64,
    cells: &Cells,
) -> Result<(), ReportError> {
    let mut rows = Vec::with_capacity(cells.len());
    for ((key, provider, model), cell) in cells {
        let tokens = &cell.totals.tokens;
        let cost = &cell.totals.cost;
        rows.push(vec![
            kind.into(),
            hour.into(),
            json(key)?.into(),
            json(provider)?.into(),
            json(model)?.into(),
            cell.first.into(),
            cell.last.into(),
            sql_integer(cell.steps)?.into(),
            count_value(tokens.input),
            count_value(tokens.output),
            count_value(tokens.reasoning),
            count_value(tokens.cache_read),
            count_value(tokens.cache_write),
            json(&cost.priced)?.into(),
            sql_integer(cost.covered_measurements)?.into(),
            sql_integer(cost.unpriced_measurements)?.into(),
            sql_integer(cost.pending_measurements)?.into(),
            json(&cost.unpriced_by_reason)?.into(),
            cell.session.clone().into(),
            cell.work_class.clone().into(),
        ]);
    }
    CELLS.publish(conn, params![kind, hour], rows)
}
fn json(value: &impl Serialize) -> Result<String, ReportError> {
    serde_json::to_string(value).map_err(|_| ReportError::Integrity("invalid run cell"))
}

pub(crate) fn decode<T: serde::de::DeserializeOwned>(value: &str) -> Result<T, Error> {
    let bytes = hex::decode(value).map_err(|_| Error::Refusal("invalid_request"))?;
    serde_json::from_slice(&bytes).map_err(|_| Error::Refusal("invalid_request"))
}
pub(crate) fn limit(requested: Option<u32>, default: u32, max: u32) -> Result<usize, Error> {
    let value = requested.unwrap_or(default);
    if value == 0 || value > max {
        return Err(Error::Refusal("invalid_request"));
    }
    usize::try_from(value).map_err(|_| Error::Refusal("invalid_request"))
}

pub(crate) fn check_list_range(from_ms: i64, to_ms: i64) -> Result<(), Error> {
    if from_ms >= to_ms {
        return Err(Error::Refusal("invalid_range"));
    }
    if i128::from(to_ms) - i128::from(from_ms) > i128::from(MAX_RANGE) {
        return Err(Error::Refusal("range_too_large"));
    }
    Ok(())
}

fn whole_tokens(quantity: &Quantity) -> Option<u128> {
    let units = u128::try_from(quantity.units).ok()?;
    if quantity.exponent <= 0 {
        let divisor = 10_u128.checked_pow(quantity.exponent.unsigned_abs())?;
        if units % divisor == 0 {
            Some(units / divisor)
        } else {
            None
        }
    } else {
        Some(units.saturating_mul(10_u128.saturating_pow(quantity.exponent.unsigned_abs())))
    }
}
// SQLite INTEGER is signed. A nonnumeric prefix preserves rare wider
// aggregates as exact text instead of coercing decimal text to a lossy REAL.
fn count_value(value: Option<u128>) -> rusqlite::types::Value {
    use rusqlite::types::Value;
    match value {
        None => Value::Null,
        Some(n) => match i64::try_from(n) {
            Ok(n) => Value::Integer(n),
            Err(_) => Value::Text(format!("u{n}")),
        },
    }
}
fn stored_count(row: &rusqlite::Row<'_>, column: usize) -> Result<Option<u128>, ReportError> {
    use rusqlite::types::ValueRef;
    match row.get_ref(column)? {
        ValueRef::Null => Ok(None),
        ValueRef::Integer(n) => Ok(Some(
            u128::try_from(n).map_err(|_| ReportError::Arithmetic)?,
        )),
        ValueRef::Text(text) => Ok(Some(
            std::str::from_utf8(text)
                .ok()
                .and_then(|s| s.strip_prefix('u'))
                .and_then(|s| s.parse().ok())
                .ok_or(ReportError::Integrity("invalid wide token count"))?,
        )),
        _ => Err(ReportError::Integrity("invalid token count")),
    }
}

#[cfg(test)]
pub(crate) mod tests;
