//! Recorded quota readings, grouped into UTC buckets without estimating usage.

use rusqlite::types::ValueRef;
use rusqlite::{params, Connection, OptionalExtension};

use crate::fleet_quota::{QuotaPart, ShareWindow};
use crate::multiplier::clean::{reset_tolerance_ms, RESET_TOLERANCE_MS};
use crate::quota_series::{SeriesKind, SeriesLogin};
use serde::{Deserialize, Serialize};

mod hours;
pub use hours::Maintenance as QuotaHourMaintenance;

const HOUR_MS: i64 = 3_600_000;
const DAY_MS: i64 = 24 * HOUR_MS;
const NANOS_PER_MS: i64 = 1_000_000;

#[derive(Debug, Clone, Copy, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Grain {
    Hour,
    Day,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct QuotaHistoryRequest {
    pub from_ms: i64,
    pub to_ms: i64,
    pub grain: Grain,
    pub quota_providers: Option<Vec<String>>,
}

#[derive(Debug, Serialize, PartialEq)]
pub struct QuotaHistory {
    pub windows: Vec<Window>,
    pub earliest_sample_ms: Option<i64>,
}

#[derive(Debug, Serialize, PartialEq)]
pub struct Window {
    pub quota_provider: String,
    pub account: Option<String>,
    /// The person whose allowance this is, only while the quota source reports
    /// several people for the account.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub person: Option<String>,
    pub credential: Option<String>,
    pub pool: String,
    /// The duration recorded on the last sample in the selected range.
    pub window_minutes: Option<i64>,
    pub buckets: Vec<Bucket>,
    pub resets: Vec<Reset>,
}

#[derive(Debug, Serialize, PartialEq)]
pub struct Bucket {
    pub start_ms: i64,
    pub used_percent_max: f64,
    pub samples: u64,
}

#[derive(Debug, Serialize, PartialEq)]
pub struct Reset {
    pub at_ms: i64,
    pub from_percent: f64,
    pub to_percent: f64,
}

#[derive(Debug)]
pub enum HistoryError {
    InvalidRange,
    RangeTooLarge,
    InvalidFilter,
    Store(rusqlite::Error),
}

impl HistoryError {
    pub fn code(&self) -> &'static str {
        match self {
            Self::InvalidRange => "invalid_range",
            Self::RangeTooLarge => "range_too_large",
            Self::InvalidFilter => "invalid_filter",
            Self::Store(_) => "internal",
        }
    }

    pub fn message(&self) -> String {
        match self {
            Self::InvalidRange => "from_ms must be less than to_ms".into(),
            Self::RangeTooLarge => "quota history range, widened to whole UTC buckets, exceeds 31 days for hour grain or 400 days for day grain; align the range to the grain or shorten it".into(),
            Self::InvalidFilter => "quota_providers must not be empty".into(),
            Self::Store(error) => format!("quota history: {error}"),
        }
    }
}

impl From<rusqlite::Error> for HistoryError {
    fn from(error: rusqlite::Error) -> Self {
        Self::Store(error)
    }
}

pub fn quota_history(
    conn: &Connection,
    request: &QuotaHistoryRequest,
) -> Result<QuotaHistory, HistoryError> {
    let history = read_history(conn, request, false)?;
    Ok(QuotaHistory {
        windows: history
            .windows
            .into_iter()
            .map(|(window, _)| window)
            .collect(),
        earliest_sample_ms: history.earliest_sample_ms,
    })
}

/// Read this computer's quota history and the evidence used to merge it.
pub fn quota_part(
    conn: &Connection,
    request: &QuotaHistoryRequest,
) -> Result<QuotaPart, HistoryError> {
    let history = read_history(conn, request, true)?;
    Ok(QuotaPart {
        windows: history
            .windows
            .into_iter()
            .map(|(window, meta)| ShareWindow {
                window: window.into(),
                last_accepted_ms: meta.last_accepted_ms,
                same_key: meta.same_key,
            })
            .collect(),
        earliest_sample_ms: history.earliest_sample_ms,
        data_through_ms: history.data_through_ms,
    })
}

#[derive(Default)]
#[cfg_attr(test, derive(Debug, PartialEq))]
struct HistoryRead {
    windows: Vec<(Window, WindowMeta)>,
    earliest_sample_ms: Option<i64>,
    data_through_ms: Option<i64>,
}

#[cfg_attr(test, derive(Debug, PartialEq))]
struct WindowMeta {
    last_accepted_ms: i64,
    same_key: Option<String>,
}

fn read_history(
    conn: &Connection,
    request: &QuotaHistoryRequest,
    with_data_through: bool,
) -> Result<HistoryRead, HistoryError> {
    read_history_with(conn, request, with_data_through, read_window)
}

fn read_history_with(
    conn: &Connection,
    request: &QuotaHistoryRequest,
    with_data_through: bool,
    read_series: impl Fn(
        &Connection,
        &Series,
        (i64, i64),
        i64,
    ) -> rusqlite::Result<Option<(Window, WindowMeta)>>,
) -> Result<HistoryRead, HistoryError> {
    let (grain_ms, days) = match request.grain {
        Grain::Hour => (HOUR_MS, 31),
        Grain::Day => (DAY_MS, 400),
    };
    if i128::from(request.to_ms) <= i128::from(request.from_ms) {
        return Err(HistoryError::InvalidRange);
    }
    if request.quota_providers.as_ref().is_some_and(Vec::is_empty) {
        return Err(HistoryError::InvalidFilter);
    }
    // Use wider arithmetic before clamping to the store's nanosecond domain:
    // valid millisecond ranges can lie wholly outside that domain.
    let grain = i128::from(grain_ms);
    let from_ms = i128::from(request.from_ms).div_euclid(grain) * grain;
    let to_ms = (i128::from(request.to_ms) - 1).div_euclid(grain) * grain + grain;
    // The cap applies to the widened range, which is the work the read does:
    // a 31-day hourly range that doesn't start on the hour widens to 745 hours
    // and is refused, so an hourly reply never exceeds 744 buckets.
    if to_ms - from_ms > i128::from(days * DAY_MS) {
        return Err(HistoryError::RangeTooLarge);
    }
    let from = from_ms * i128::from(NANOS_PER_MS);
    let to = to_ms * i128::from(NANOS_PER_MS);
    let intersects = from <= i128::from(i64::MAX) && to > i128::from(i64::MIN);
    let start = clamp_instant(from);
    // An inclusive upper bound retains the final representable nanosecond
    // when the requested exclusive bucket edge lies beyond SQLite's integer.
    let end = clamp_instant(to - 1);
    let mut report = HistoryRead::default();
    let mut newest = None;
    for kind in SeriesKind::ALL {
        let mut current = first_series(conn, kind)?;
        while let Some(series) = current {
            if request
                .quota_providers
                .as_ref()
                .is_none_or(|allowed| allowed.contains(&series.provider))
            {
                let earliest: i64 = conn
                    .prepare_cached(&first_sample_sql(kind))?
                    .query_row(series.key(), |row| row.get(0))?;
                let earliest_ms = earliest.div_euclid(NANOS_PER_MS);
                report.earliest_sample_ms = Some(
                    report
                        .earliest_sample_ms
                        .map_or(earliest_ms, |old| old.min(earliest_ms)),
                );
                if with_data_through {
                    newest = newest.max(newest_accepted(conn, &series, newest)?);
                }
                if intersects {
                    if let Some(window) = read_series(conn, &series, (start, end), grain_ms)? {
                        report.windows.push(window);
                    }
                }
            }
            current = next_series(conn, &series)?;
        }
    }
    report.data_through_ms = newest.map(|ns| ns.div_euclid(NANOS_PER_MS));
    report.windows.sort_by(|(a, _), (b, _)| {
        (
            &a.quota_provider,
            a.account.is_none(),
            &a.account,
            &a.person,
            &a.credential,
            &a.pool,
        )
            .cmp(&(
                &b.quota_provider,
                b.account.is_none(),
                &b.account,
                &b.person,
                &b.credential,
                &b.pool,
            ))
    });
    Ok(report)
}

fn clamp_instant(value: i128) -> i64 {
    i64::try_from(value.clamp(i128::from(i64::MIN), i128::from(i64::MAX)))
        .expect("clamped instant fits i64")
}

/// One recorded counter: a login's readings of one pool.
#[derive(Clone)]
struct Series {
    provider: String,
    login: SeriesLogin,
    pool: String,
}

/// Which reading of the other form [`Series::other_form`] looks for.
enum Seek {
    /// The first one at this instant or later.
    From(i64),
    /// The first one later than this instant.
    After(i64),
    /// The last one earlier than this instant.
    Before(i64),
    Newest,
}

impl Series {
    fn kind(&self) -> SeriesKind {
        self.login.kind
    }

    /// The first four parameters of every statement over one series.
    fn key(&self) -> [&dyn rusqlite::ToSql; 4] {
        [
            &self.provider,
            &self.login.identity,
            &self.pool,
            &self.login.person,
        ]
    }

    /// The nearest reading of the same account and pool in the other form: per
    /// person for a whole account, of the whole account for a person. Between
    /// two readings of this series it means that the series was interrupted.
    /// What lies on both sides are separate stretches: the whole account's
    /// counter was a mix of people, or one person's.
    fn other_form(&self, conn: &Connection, seek: Seek) -> rusqlite::Result<Option<i64>> {
        let table = match self.kind() {
            SeriesKind::Account => "person_window_sample",
            SeriesKind::Person => "window_sample",
            SeriesKind::Credential => return Ok(None),
        };
        let (bound, order, at) = match seek {
            Seek::From(at) => (">=", "ASC", at),
            Seek::After(at) => (">", "ASC", at),
            Seek::Before(at) => ("<", "DESC", at),
            Seek::Newest => ("<=", "DESC", i64::MAX),
        };
        conn.prepare_cached(&format!(
            "SELECT fetched_at_instant FROM {table}
             WHERE provider=?1 AND account_ref=?2 AND pool_key=?3 AND fetched_at_instant{bound}?4
             ORDER BY fetched_at_instant {order} LIMIT 1"
        ))?
        .query_row(
            params![self.provider, self.login.identity, self.pool, at],
            |row| row.get(0),
        )
        .optional()
    }

    /// Where the stretch that is current at the end of the search begins, if
    /// this series has readings of an earlier stretch. Without one, the
    /// recorded reset periods describe the only stretch and can be used as is.
    fn stretch_start(&self, conn: &Connection, last: Seek) -> rusqlite::Result<Option<i64>> {
        let Some(interrupted) = self.other_form(conn, last)? else {
            return Ok(None);
        };
        let first: i64 = conn
            .prepare_cached(&first_sample_sql(self.kind()))?
            .query_row(self.key(), |row| row.get(0))?;
        Ok((first < interrupted).then_some(interrupted))
    }
}

fn series_row(kind: SeriesKind) -> impl Fn(&rusqlite::Row<'_>) -> rusqlite::Result<Series> {
    move |row| {
        Ok(Series {
            provider: row.get(0)?,
            login: SeriesLogin {
                kind,
                identity: row.get(1)?,
                person: row.get(2)?,
            },
            pool: row.get(3)?,
        })
    }
}

enum NextSeries {
    Pool,
    Person,
    Identity,
    Provider,
}

fn first_series(conn: &Connection, kind: SeriesKind) -> rusqlite::Result<Option<Series>> {
    let (table, field) = kind.table_and_identity();
    let (person, key) = (kind.person(), kind.key_columns());
    conn.query_row(
        &format!("SELECT provider,{field},{person},pool_key FROM {table} ORDER BY {key} LIMIT 1"),
        [],
        series_row(kind),
    )
    .optional()
}

fn next_series(conn: &Connection, series: &Series) -> rusqlite::Result<Option<Series>> {
    let kind = series.kind();
    let (provider, login) = (&series.provider, &series.login);
    let seek = |next: NextSeries, params: &[&dyn rusqlite::ToSql]| {
        conn.prepare_cached(&next_series_sql(kind, next))?
            .query_row(params, series_row(kind))
            .optional()
    };
    if let Some(next) = seek(NextSeries::Pool, &series.key())? {
        return Ok(Some(next));
    }
    if kind == SeriesKind::Person {
        let next = seek(
            NextSeries::Person,
            &[provider, &login.identity, &login.person],
        )?;
        if next.is_some() {
            return Ok(next);
        }
    }
    if let Some(next) = seek(NextSeries::Identity, &[provider, &login.identity])? {
        return Ok(Some(next));
    }
    seek(NextSeries::Provider, &[provider])
}

// DISTINCT and a tuple comparison can step through every reading of an equal
// key prefix. Seek each key component separately so the index skips the whole
// previous series, including its oldest and newest readings.
fn next_series_sql(kind: SeriesKind, next: NextSeries) -> String {
    let (table, field) = kind.table_and_identity();
    let (person, key) = (kind.person(), kind.key_columns());
    let predicate = match next {
        NextSeries::Pool => {
            format!("provider=?1 AND {field}=?2 AND pool_key>?3 AND {person}=?4")
        }
        NextSeries::Person => format!("provider=?1 AND {field}=?2 AND {person}>?3"),
        NextSeries::Identity => format!("provider=?1 AND {field}>?2"),
        NextSeries::Provider => "provider>?1".into(),
    };
    format!(
        "SELECT provider,{field},{person},pool_key FROM {table}
             WHERE {predicate}
             ORDER BY {key} LIMIT 1"
    )
}

/// Selects one series: every statement binds `Series::key` first.
fn series_predicate(kind: SeriesKind) -> String {
    let (_, field) = kind.table_and_identity();
    format!(
        "provider=?1 AND {field}=?2 AND pool_key=?3 AND {}=?4",
        kind.person()
    )
}

fn first_sample_sql(kind: SeriesKind) -> String {
    let (table, _) = kind.table_and_identity();
    format!(
        "SELECT fetched_at_instant FROM {table}
             WHERE {}
             ORDER BY fetched_at_instant LIMIT 1",
        series_predicate(kind)
    )
}

fn predecessor_sql(kind: SeriesKind) -> String {
    let (table, _) = kind.table_and_identity();
    format!(
        "SELECT COALESCE(raw_used_percent,used_percent) FROM {table}
             WHERE {} AND fetched_at_instant<?5
             ORDER BY fetched_at_instant DESC LIMIT 1",
        series_predicate(kind)
    )
}

fn samples_sql(kind: SeriesKind, reset_column: &str) -> String {
    let (table, _) = kind.table_and_identity();
    let same_key = if kind.credential() {
        "same_key"
    } else {
        "NULL"
    };
    format!(
        "SELECT fetched_at_instant,COALESCE(raw_used_percent,used_percent),window_minutes,{reset_column},{same_key}
         FROM {table} s WHERE {}
         AND fetched_at_instant BETWEEN ?5 AND ?6 ORDER BY fetched_at_instant",
        series_predicate(kind)
    )
}

fn reset_lookup_sql(kind: SeriesKind) -> String {
    let (_, field) = kind.table_and_identity();
    format!(
        "(SELECT r.reset_ms FROM quota_reset_samples r WHERE r.credential={}
        AND r.provider=s.provider AND r.identity=s.{field} AND r.person_id={} AND r.pool_key=s.pool_key
        AND r.fetched_at_instant=s.fetched_at_instant)",
        i64::from(kind.credential()),
        if kind == SeriesKind::Person {
            "s.person_id"
        } else {
            "''"
        }
    )
}

const RESET_AT_SQL: &str = "SELECT (SELECT reset_ms FROM quota_reset_samples
    WHERE provider=?1 AND identity=?2 AND pool_key=?3 AND person_id=?4
      AND fetched_at_instant=?5 AND credential=?6)";

fn normalize_reset(
    raw: ValueRef<'_>,
    lookup: impl FnOnce() -> rusqlite::Result<Option<i64>>,
) -> rusqlite::Result<Option<i64>> {
    // Both conversions truncate fractions to milliseconds and advance leap
    // seconds by one second. Chrono also accepts a Unicode minus in offsets;
    // leave non-ASCII text and values it cannot parse to the SQLite view.
    let time = match raw {
        ValueRef::Text(bytes) if bytes.is_ascii() => std::str::from_utf8(bytes)
            .ok()
            .and_then(|text| chrono::DateTime::parse_from_rfc3339(text).ok()),
        _ => None,
    };
    match time {
        Some(time) => Ok(Some(time.timestamp_millis())),
        None => lookup(),
    }
}

/// The newest allowance period seen at `at`, among those first seen at `since`
/// or later.
fn reset_period_at(
    conn: &Connection,
    series: &Series,
    (since, at): (i64, i64),
) -> rusqlite::Result<Option<(i64, i64)>> {
    conn.prepare_cached(
        "SELECT reset_ms,first_fetched FROM quota_reset_period
         WHERE provider=?1 AND identity=?2 AND pool_key=?3 AND person_id=?4 AND credential=?5
           AND first_fetched BETWEEN ?6 AND ?7
         ORDER BY reset_ms DESC LIMIT 1",
    )?
    .query_row(
        params![
            series.provider,
            series.login.identity,
            series.pool,
            series.login.person,
            series.kind().credential(),
            since,
            at
        ],
        |row| Ok((row.get(0)?, row.get(1)?)),
    )
    .optional()
}

fn accepted(horizon: Option<i64>, reset: Option<i64>, minutes: Option<i64>) -> bool {
    horizon.zip(reset).is_none_or(|(latest, reset)| {
        latest.saturating_sub(reset) <= minutes.map_or(RESET_TOLERANCE_MS, reset_tolerance_ms)
    })
}

fn newest_accepted(
    conn: &Connection,
    series: &Series,
    newest: Option<i64>,
) -> rusqlite::Result<Option<i64>> {
    let kind = series.kind();
    let (table, _) = kind.table_and_identity();
    let reset = reset_lookup_sql(kind);
    let since = series
        .stretch_start(conn, Seek::Newest)?
        .unwrap_or(i64::MIN);
    let mut statement = conn.prepare_cached(&format!(
        "SELECT fetched_at_instant,window_minutes,{reset} FROM {table} s
         WHERE {} AND fetched_at_instant>=?5
         ORDER BY fetched_at_instant DESC",
        series_predicate(kind)
    ))?;
    let mut rows = statement.query(params![
        series.provider,
        series.login.identity,
        series.pool,
        series.login.person,
        newest.unwrap_or(i64::MIN)
    ])?;
    // Scan backward until a reading belongs to the current allowance period.
    // The highest reset observed up to that reading marks the period's end;
    // look it up again if the scan goes back before that reset first appeared.
    let mut period = None;
    while let Some(row) = rows.next()? {
        let at = row.get(0)?;
        let reset: Option<i64> = row.get(2)?;
        if reset.is_none() {
            return Ok(Some(at));
        }
        if period.is_none_or(|(_, first)| at < first) {
            period = reset_period_at(conn, series, (since, at))?;
        }
        if accepted(period.map(|(reset, _)| reset), reset, row.get(1)?) {
            return Ok(Some(at));
        }
    }
    Ok(None)
}

fn previous_accepted(
    conn: &Connection,
    series: &Series,
    start: i64,
    period: Option<(i64, i64)>,
    limit: i64,
) -> rusqlite::Result<Option<f64>> {
    let kind = series.kind();
    let [provider, identity, pool, person] = series.key();
    let Some((horizon, first)) = period else {
        return conn
            .prepare_cached(&predecessor_sql(kind))?
            .query_row(params![provider, identity, pool, person, start], |row| {
                row.get(0)
            })
            .optional();
    };
    // Seek on the raw time index first. Ordering the UNION view itself would
    // sort every sample of the period before returning the first predecessor.
    let (table, _) = kind.table_and_identity();
    let reset = reset_lookup_sql(kind);
    let mut statement = conn.prepare_cached(&format!(
        "SELECT COALESCE(raw_used_percent,used_percent),window_minutes,{reset} FROM {table} s
         WHERE {}
           AND fetched_at_instant<?5 AND fetched_at_instant>=?6 ORDER BY fetched_at_instant DESC LIMIT ?7",
        series_predicate(kind)
    ))?;
    let mut rows = statement.query(params![
        provider, identity, pool, person, start, first, limit
    ])?;
    while let Some(row) = rows.next()? {
        let minutes: Option<i64> = row.get(1)?;
        let reset: Option<i64> = row.get(2)?;
        if accepted(Some(horizon), reset, minutes) {
            return row.get(0).map(Some);
        }
    }
    Ok(None)
}

fn read_window(
    conn: &Connection,
    series: &Series,
    bounds: (i64, i64),
    grain_ms: i64,
) -> rusqlite::Result<Option<(Window, WindowMeta)>> {
    let resets = raw_resets(conn, series);
    if series.kind() != SeriesKind::Person && series.other_form(conn, Seek::Newest)?.is_none() {
        return hours::read(conn, series, bounds, grain_ms, resets);
    }
    read_window_with(conn, series, bounds, grain_ms, "resets_at", resets)
}

fn raw_resets<'a>(
    conn: &'a Connection,
    series: &'a Series,
) -> impl FnMut(&rusqlite::Row<'_>, i64) -> rusqlite::Result<Option<i64>> + 'a {
    let [provider, identity, pool, person] = series.key();
    let credential = series.kind().credential();
    let mut last_raw_reset: Option<(_, Vec<u8>, _)> = None;
    let mut point_lookup = None;
    move |row, at| {
        // Compare the storage class and bytes so SQLite can still interpret
        // malformed resets the same way, even if the text isn't UTF-8.
        let raw = row.get_ref(3)?;
        let numeric;
        let bytes = match raw {
            ValueRef::Null => {
                last_raw_reset = None;
                return Ok(None);
            }
            ValueRef::Text(bytes) | ValueRef::Blob(bytes) => bytes,
            ValueRef::Integer(value) => {
                numeric = value.to_ne_bytes();
                &numeric
            }
            ValueRef::Real(value) => {
                numeric = value.to_ne_bytes();
                &numeric
            }
        };
        let kind = raw.data_type();
        if let Some((last_kind, last_bytes, reset)) = &last_raw_reset {
            if kind == *last_kind && bytes == last_bytes.as_slice() {
                return Ok(*reset);
            }
        }
        let reset = normalize_reset(raw, || {
            let statement = match point_lookup {
                Some(ref mut statement) => statement,
                None => point_lookup.insert(conn.prepare_cached(RESET_AT_SQL)?),
            };
            statement.query_row(
                params![provider, identity, pool, person, at, credential],
                |r| r.get(0),
            )
        })?;
        last_raw_reset = Some((kind, bytes.to_vec(), reset));
        Ok(reset)
    }
}

fn read_window_with(
    conn: &Connection,
    series: &Series,
    (start, end): (i64, i64),
    grain_ms: i64,
    reset_column: &str,
    mut reset_at: impl FnMut(&rusqlite::Row<'_>, i64) -> rusqlite::Result<Option<i64>>,
) -> rusqlite::Result<Option<(Window, WindowMeta)>> {
    // A series with an earlier stretch reads its current one from the
    // beginning: a recorded period doesn't say in which stretch it was seen.
    let (from, mut state) = match series.stretch_start(conn, Seek::Before(start))? {
        Some(stretch) => (stretch, FoldState::default()),
        None => (start, seed(conn, series, start, -1)?),
    };
    // `stretch_start` only looks before the range, so an interruption exactly at
    // its first instant has to be found here.
    let mut interrupted_at = series.other_form(conn, Seek::From(from))?;
    let mut statement = conn.prepare_cached(&samples_sql(series.kind(), reset_column))?;
    let [provider, identity, pool, person] = series.key();
    let mut rows = statement.query(params![provider, identity, pool, person, from, end])?;
    let mut output = FoldOutput::default();
    while let Some(row) = rows.next()? {
        let at_ns: i64 = row.get(0)?;
        if interrupted_at.is_some_and(|other| other < at_ns) {
            state = FoldState::default();
            interrupted_at = series.other_form(conn, Seek::After(at_ns))?;
        }
        state.fold(
            row,
            at_ns,
            &mut reset_at,
            (at_ns >= start).then_some(&mut output),
            grain_ms,
        )?;
    }
    Ok(output.finish(series))
}

fn seed(conn: &Connection, series: &Series, start: i64, limit: i64) -> rusqlite::Result<FoldState> {
    let Some(before) = start.checked_sub(1) else {
        return Ok(FoldState::default());
    };
    let period = reset_period_at(conn, series, (i64::MIN, before))?;
    Ok(FoldState {
        horizon: period.map(|(reset, _)| reset),
        previous: previous_accepted(conn, series, start, period, limit)?,
    })
}

#[derive(Clone, Copy, Default)]
struct FoldState {
    horizon: Option<i64>,
    previous: Option<f64>,
}

impl FoldState {
    fn fold(
        &mut self,
        row: &rusqlite::Row<'_>,
        at_ns: i64,
        reset_at: &mut impl FnMut(&rusqlite::Row<'_>, i64) -> rusqlite::Result<Option<i64>>,
        output: Option<&mut FoldOutput>,
        grain_ms: i64,
    ) -> rusqlite::Result<()> {
        let used: f64 = row.get(1)?;
        let minutes: Option<i64> = row.get(2)?;
        let reset = reset_at(row, at_ns)?;
        // A reading whose reset time is older than the current period's is a
        // provider's cached answer from the previous allowance. The subscription
        // multiplier skips it, and so does this history, so it can't draw a
        // spike back to the old period's usage.
        if !accepted(self.horizon, reset, minutes) {
            return Ok(());
        }
        if let Some(output) = output {
            let at_ms = at_ns.div_euclid(NANOS_PER_MS);
            let same_key = row.get_ref(4)?.as_str().ok();
            output.record(grain_ms, at_ms, minutes, used, 1, same_key);
            // A reset is the reset time moving into a new allowance period.
            // A drop in percent alone or jitter in the time is not a reset.
            let tolerance = minutes.map_or(RESET_TOLERANCE_MS, reset_tolerance_ms);
            if let (Some(old), Some(new), Some(from_percent)) = (self.horizon, reset, self.previous)
            {
                if new.saturating_sub(old) > tolerance {
                    output.resets.push(Reset {
                        at_ms,
                        from_percent,
                        to_percent: used,
                    });
                }
            }
        }
        self.horizon = self.horizon.max(reset);
        self.previous = Some(used);
        Ok(())
    }
}

#[derive(Default)]
struct FoldOutput {
    last: Option<WindowMeta>,
    minutes: Option<i64>,
    buckets: Vec<Bucket>,
    resets: Vec<Reset>,
}

impl FoldOutput {
    fn record(
        &mut self,
        grain_ms: i64,
        at_ms: i64,
        minutes: Option<i64>,
        used: f64,
        samples: u64,
        same_key: Option<&str>,
    ) {
        // The first accepted reading can establish proof. Later readings can
        // revoke it but cannot make up for a missing or different earlier ID.
        match &mut self.last {
            Some(last) => {
                last.last_accepted_ms = at_ms;
                if last.same_key.as_deref() != same_key {
                    last.same_key = None;
                }
            }
            None => {
                self.last = Some(WindowMeta {
                    last_accepted_ms: at_ms,
                    same_key: same_key
                        .filter(|key| crate::capacity::valid_same_key(key))
                        .map(str::to_owned),
                })
            }
        }
        self.minutes = minutes;
        let start_ms = at_ms.div_euclid(grain_ms) * grain_ms;
        if let Some(bucket) = self
            .buckets
            .last_mut()
            .filter(|bucket| bucket.start_ms == start_ms)
        {
            bucket.used_percent_max = bucket.used_percent_max.max(used);
            bucket.samples += samples;
        } else {
            self.buckets.push(Bucket {
                start_ms,
                used_percent_max: used,
                samples,
            });
        }
    }

    fn finish(self, series: &Series) -> Option<(Window, WindowMeta)> {
        let of = |kinds: &[SeriesKind], value: &String| {
            kinds.contains(&series.kind()).then(|| value.clone())
        };
        let login = &series.login;
        let window = Window {
            quota_provider: series.provider.clone(),
            account: of(&[SeriesKind::Account, SeriesKind::Person], &login.identity),
            person: of(&[SeriesKind::Person], &login.person),
            credential: of(&[SeriesKind::Credential], &login.identity),
            pool: series.pool.clone(),
            window_minutes: self.minutes,
            buckets: self.buckets,
            resets: self.resets,
        };
        self.last.map(|last| (window, last))
    }
}

#[cfg(test)]
mod tests {
    mod finished_hours;
    mod key_proof;
    mod reset_scan;

    use super::*;
    use rusqlite::params;
    use serde_json::json;

    const PERIOD_ONE: Option<&str> = Some("2026-11-01T00:00:00Z");
    const PERIOD_TWO: Option<&str> = Some("2026-11-01T05:00:00Z");
    const PERIOD_THREE: Option<&str> = Some("2026-11-01T10:00:00Z");

    fn conn() -> Connection {
        let conn = Connection::open_in_memory().unwrap();
        crate::store::initialize_connection(&conn).unwrap();
        for migration in crate::store::MIGRATIONS {
            conn.execute_batch(migration.statements).unwrap();
        }
        conn
    }

    fn kind(credential: bool) -> SeriesKind {
        if credential {
            SeriesKind::Credential
        } else {
            SeriesKind::Account
        }
    }

    fn sample(
        conn: &Connection,
        credential: bool,
        identity: &str,
        at_ms: i64,
        used: f64,
        raw: Option<f64>,
        resets_at: Option<&str>,
    ) {
        let (table, field) = if credential {
            ("credential_window_sample", "credential_ref")
        } else {
            ("window_sample", "account_ref")
        };
        conn.execute(
            &format!("INSERT INTO {table} (provider,{field},pool_key,fetched_at_instant,used_percent,raw_used_percent,window_minutes,resets_at) VALUES ('claude',?1,'primary',?2,?3,?4,300,?5)"),
            params![identity, at_ms * NANOS_PER_MS, used, raw, resets_at],
        ).unwrap();
    }

    fn request(from_ms: i64, to_ms: i64, grain: &str) -> QuotaHistoryRequest {
        serde_json::from_value(json!({"from_ms":from_ms,"to_ms":to_ms,"grain":grain})).unwrap()
    }

    #[test]
    fn quota_part_reports_only_accepted_timestamps_for_selected_providers() {
        let conn = conn();
        sample(&conn, false, "account", -1, 90.0, None, PERIOD_ONE);
        sample(&conn, false, "account", 0, 3.0, None, PERIOD_TWO);
        sample(&conn, false, "account", 2, 91.0, None, PERIOD_ONE);
        sample(&conn, true, "token", HOUR_MS, 4.0, None, PERIOD_TWO);
        sample(&conn, true, "token", HOUR_MS + 1, 92.0, None, PERIOD_ONE);
        conn.execute(
            "INSERT INTO window_sample (provider,account_ref,pool_key,fetched_at_instant,used_percent)
             VALUES ('other','account','primary',?1,5)",
            [2 * HOUR_MS * NANOS_PER_MS],
        ).unwrap();

        let mut request = request(1, 3, "hour");
        request.quota_providers = Some(vec!["claude".into()]);
        let part = quota_part(&conn, &request).unwrap();
        assert_eq!(part.earliest_sample_ms, Some(-1));
        assert_eq!(part.data_through_ms, Some(HOUR_MS));
        assert_eq!(part.windows.len(), 1);
        assert_eq!(part.windows[0].last_accepted_ms, 0);
        let history = quota_history(&conn, &request).unwrap();
        assert_eq!(
            serde_json::to_value(&part.windows[0].window).unwrap(),
            serde_json::to_value(&history.windows[0]).unwrap(),
        );
        assert_eq!(part.windows[0].window.buckets[0].samples, 1);

        request.quota_providers = Some(vec!["missing".into()]);
        let empty = quota_part(&conn, &request).unwrap();
        assert!(empty.windows.is_empty());
        assert_eq!(empty.earliest_sample_ms, None);
        assert_eq!(empty.data_through_ms, None);
    }

    #[test]
    fn quota_history_buckets_raw_percent_predecessor_resets_and_credentials() {
        let conn = conn();
        sample(&conn, false, "account", -1, 97.0, Some(197.0), PERIOD_ONE);
        sample(&conn, false, "account", 0, 3.0, Some(103.0), PERIOD_TWO);
        sample(
            &conn,
            false,
            "account",
            HOUR_MS / 2,
            8.0,
            Some(108.0),
            PERIOD_TWO,
        );
        sample(&conn, false, "account", HOUR_MS, 8.0, None, PERIOD_THREE);
        sample(
            &conn,
            false,
            "account",
            2 * HOUR_MS,
            99.0,
            None,
            PERIOD_THREE,
        );
        sample(&conn, true, "account", 0, 42.0, None, PERIOD_ONE);
        let report = quota_history(&conn, &request(1, HOUR_MS + 1, "hour")).unwrap();
        assert_eq!(
            serde_json::to_value(report).unwrap(),
            json!({
                "earliest_sample_ms": -1,
                "windows": [
                    {"quota_provider":"claude","account":"account","credential":null,"pool":"primary","window_minutes":300,
                     "buckets":[{"start_ms":0,"used_percent_max":108.0,"samples":2},{"start_ms":HOUR_MS,"used_percent_max":8.0,"samples":1}],
                     "resets":[{"at_ms":0,"from_percent":197.0,"to_percent":103.0},{"at_ms":HOUR_MS,"from_percent":108.0,"to_percent":8.0}]},
                    {"quota_provider":"claude","account":null,"credential":"account","pool":"primary","window_minutes":300,
                     "buckets":[{"start_ms":0,"used_percent_max":42.0,"samples":1}],"resets":[]}
                ]
            })
        );
    }

    #[test]
    fn ledger_regression_quota_predecessor_does_not_restore_a_stale_period() {
        for credential in [false, true] {
            let conn = conn();
            for (at, used, reset) in [
                (0, 91.0, PERIOD_ONE),
                (HOUR_MS / 2, 4.0, PERIOD_TWO),
                (HOUR_MS - 1, 91.0, PERIOD_ONE),
                (HOUR_MS, 92.0, PERIOD_ONE),
                (HOUR_MS + 1, 5.0, PERIOD_TWO),
            ] {
                sample(&conn, credential, "account", at, used, None, reset);
            }
            let wide = quota_history(&conn, &request(0, 2 * HOUR_MS, "hour")).unwrap();
            let narrow = quota_history(&conn, &request(HOUR_MS, 2 * HOUR_MS, "hour")).unwrap();
            assert_eq!(narrow.windows[0].buckets, wide.windows[0].buckets[1..]);
            assert_eq!(
                narrow.windows[0].buckets,
                [Bucket {
                    start_ms: HOUR_MS,
                    used_percent_max: 5.0,
                    samples: 1
                }]
            );
            assert!(narrow.windows[0].resets.is_empty());
        }
    }

    #[test]
    fn quota_reset_projection_backfill_normalizes_and_guards_periods() {
        let conn = Connection::open_in_memory().unwrap();
        crate::store::initialize_connection(&conn).unwrap();
        let (previous, migration) = crate::store::migration_parts(63);
        for migration in previous {
            conn.execute_batch(migration.statements).unwrap();
        }
        for credential in [false, true] {
            let (table, field) = kind(credential).table_and_identity();
            conn.execute_batch(&format!("WITH RECURSIVE n(i) AS (SELECT 200 UNION ALL SELECT i+1 FROM n WHERE i<10199)
                INSERT INTO {table}(provider,{field},pool_key,fetched_at_instant,used_percent,resets_at,window_minutes)
                SELECT 'claude','account','primary', i*{NANOS_PER_MS},80,'1970-01-02T23:59:00.0009+23:59',300 FROM n")).unwrap();
        }
        let started = std::time::Instant::now();
        conn.execute_batch(migration.statements).unwrap();
        let count = conn
            .query_row("SELECT count(*) FROM quota_reset_period", [], |r| {
                r.get::<_, i64>(0)
            })
            .unwrap();
        eprintln!(
            "quota projection backfill: 20,000 synthetic samples -> {count} period rows in {:?}",
            started.elapsed()
        );
        assert_eq!(count, 2);
        // The reader needs the current schema, which keeps these periods.
        for migration in crate::store::MIGRATIONS
            .iter()
            .filter(|migration| migration.version > 63)
        {
            conn.execute_batch(migration.statements).unwrap();
        }
        for credential in [false, true] {
            sample(
                &conn,
                credential,
                "account",
                100,
                79.0,
                None,
                Some("1970-01-02t00:00:00z"),
            );
            sample(
                &conn,
                credential,
                "account",
                50,
                90.0,
                None,
                Some("2026-02-30T00:00:00Z"),
            );
            sample(
                &conn,
                credential,
                "account",
                70,
                90.0,
                None,
                Some("bad reset"),
            );
            let lookup = || {
                conn.query_row(
                    "SELECT reset_ms,first_fetched FROM quota_reset_period WHERE credential=?1",
                    [i64::from(credential)],
                    |r| Ok((r.get::<_, i64>(0)?, r.get::<_, i64>(1)?)),
                )
                .unwrap()
            };
            assert_eq!(lookup(), (DAY_MS, 100 * NANOS_PER_MS));
            assert_eq!(
                previous_accepted(
                    &conn,
                    &Series {
                        provider: "claude".into(),
                        login: SeriesLogin {
                            kind: kind(credential),
                            identity: "account".into(),
                            person: String::new(),
                        },
                        pool: "primary".into(),
                    },
                    150 * NANOS_PER_MS,
                    Some(lookup()),
                    -1,
                )
                .unwrap(),
                Some(79.0)
            );
        }
        for sql in [
            "DELETE FROM quota_reset_period",
            "UPDATE quota_reset_period SET first_fetched=first_fetched+1",
            "UPDATE quota_reset_period SET reset_ms=reset_ms+1",
            "INSERT OR REPLACE INTO quota_reset_period SELECT * FROM quota_reset_period LIMIT 1",
        ] {
            assert!(conn.execute(sql, []).is_err(), "guard accepted {sql}");
        }
        assert_eq!(
            conn.query_row("SELECT count(*) FROM quota_reset_period", [], |r| r
                .get::<_, i64>(0))
                .unwrap(),
            2
        );
    }

    #[test]
    fn quota_reset_projection_read_cost_follows_periods_not_samples() {
        let measure = |history| {
            let conn = conn();
            for index in 0..history {
                sample(
                    &conn,
                    false,
                    "account",
                    -DAY_MS + index,
                    95.0,
                    None,
                    PERIOD_ONE,
                );
                sample(
                    &conn,
                    false,
                    "account",
                    -HOUR_MS + index,
                    50.0,
                    None,
                    PERIOD_TWO,
                );
            }
            sample(&conn, false, "account", 0, 5.0, None, PERIOD_THREE);
            let (report, steps) = crate::multiplier::vm_steps(&conn, || {
                quota_history(&conn, &request(0, HOUR_MS, "hour")).unwrap()
            });
            assert_eq!(report.windows[0].resets.len(), 1);
            let count = conn
                .query_row("SELECT count(*) FROM quota_reset_period", [], |r| {
                    r.get::<_, i64>(0)
                })
                .unwrap();
            assert_eq!(count, 3);
            (report, steps)
        };
        let (small, small_steps) = measure(100);
        let (large, large_steps) = measure(10_000);
        assert_eq!(small, large);
        eprintln!("quota 100/10,000 samples per period: {small_steps}/{large_steps} VM steps");
        assert!(large_steps <= small_steps + 100);
    }

    #[test]
    fn quota_history_day_rounding_filter_and_earliest_outside_range() {
        let conn = conn();
        sample(&conn, false, "old", -2 * DAY_MS, 40.0, None, PERIOD_ONE);
        sample(&conn, false, "old", -1, 30.0, None, PERIOD_TWO);
        conn.execute("INSERT INTO credential_window_sample(provider,credential_ref,pool_key,fetched_at_instant,used_percent) VALUES('codex','key','secondary',?1,25)", [(-3 * DAY_MS) * NANOS_PER_MS]).unwrap();
        let report = quota_history(&conn, &request(-1, 1, "day")).unwrap();
        assert_eq!(report.windows.len(), 1);
        assert_eq!(report.windows[0].buckets[0].start_ms, -DAY_MS);
        assert_eq!(report.windows[0].buckets[0].samples, 1);
        assert_eq!(report.windows[0].resets[0].at_ms, -1);
        assert_eq!(report.earliest_sample_ms, Some(-3 * DAY_MS));
        let mut filtered = request(0, HOUR_MS, "hour");
        filtered.quota_providers = Some(vec!["claude".into(), "claude".into()]);
        let report = quota_history(&conn, &filtered).unwrap();
        assert!(report.windows.is_empty());
        assert_eq!(report.earliest_sample_ms, Some(-2 * DAY_MS));
        filtered.quota_providers = Some(vec!["absent".into()]);
        assert_eq!(
            quota_history(&conn, &filtered).unwrap().earliest_sample_ms,
            None
        );
    }

    #[test]
    fn quota_history_reset_rule_same_time_one_point_drop_is_not_reset() {
        for credential in [false, true] {
            let conn = conn();
            sample(&conn, credential, "id", 0, 42.0, None, PERIOD_ONE);
            sample(&conn, credential, "id", HOUR_MS / 2, 41.0, None, PERIOD_ONE);
            let report = quota_history(&conn, &request(0, HOUR_MS, "hour")).unwrap();
            let window = &report.windows[0];
            assert!(window.resets.is_empty(), "{:?}", window.resets);
            assert_eq!(
                window.buckets,
                vec![Bucket {
                    start_ms: 0,
                    used_percent_max: 42.0,
                    samples: 2,
                }]
            );
        }
    }

    #[test]
    fn quota_history_reset_rule_forward_time_stamps_later_reading() {
        for credential in [false, true] {
            let conn = conn();
            for (at, used, reset) in [
                (0, 42.0, PERIOD_ONE),
                (HOUR_MS / 4, 41.0, Some("2026-11-01T00:10:00Z")),
                (HOUR_MS / 2, 43.0, Some("2026-11-01T00:20:00.001Z")),
                (3 * HOUR_MS / 4, 44.0, Some("2026-11-01T00:20:00.001Z")),
            ] {
                sample(&conn, credential, "id", at, used, None, reset);
            }
            let report = quota_history(&conn, &request(0, HOUR_MS, "hour")).unwrap();
            let window = &report.windows[0];
            assert_eq!(
                window.resets,
                vec![Reset {
                    at_ms: HOUR_MS / 2,
                    from_percent: 41.0,
                    to_percent: 43.0,
                }]
            );
            assert_eq!(
                window.buckets,
                vec![Bucket {
                    start_ms: 0,
                    used_percent_max: 44.0,
                    samples: 4,
                }]
            );
        }
    }

    #[test]
    fn quota_history_reset_rule_jitter_keeps_latest_period_time() {
        for credential in [false, true] {
            let conn = conn();
            for (at, used, reset) in [
                (0, 43.0, PERIOD_ONE),
                (HOUR_MS / 4, 42.0, Some("2026-11-01T00:04:00Z")),
                (HOUR_MS / 2, 41.0, Some("2026-10-31T23:56:00Z")),
                (3 * HOUR_MS / 4, 40.0, Some("2026-11-01T00:07:00Z")),
            ] {
                sample(&conn, credential, "id", at, used, None, reset);
            }
            let report = quota_history(&conn, &request(0, HOUR_MS, "hour")).unwrap();
            let window = &report.windows[0];
            assert!(window.resets.is_empty(), "{:?}", window.resets);
            assert_eq!(
                window.buckets,
                vec![Bucket {
                    start_ms: 0,
                    used_percent_max: 43.0,
                    samples: 4,
                }]
            );
        }
    }

    #[test]
    fn quota_history_reset_rule_cached_previous_period_is_excluded() {
        for credential in [false, true] {
            let conn = conn();
            for (at, used, reset) in [
                (0, 90.0, PERIOD_ONE),
                (HOUR_MS / 4, 4.0, PERIOD_TWO),
                (HOUR_MS, 99.0, PERIOD_ONE),
                (2 * HOUR_MS, 5.0, PERIOD_TWO),
            ] {
                sample(&conn, credential, "id", at, used, None, reset);
            }
            let report = quota_history(&conn, &request(0, 3 * HOUR_MS, "hour")).unwrap();
            let window = &report.windows[0];
            assert_eq!(
                window.buckets,
                vec![
                    Bucket {
                        start_ms: 0,
                        used_percent_max: 90.0,
                        samples: 2
                    },
                    Bucket {
                        start_ms: 2 * HOUR_MS,
                        used_percent_max: 5.0,
                        samples: 1
                    },
                ]
            );
            assert_eq!(
                window.resets,
                vec![Reset {
                    at_ms: HOUR_MS / 4,
                    from_percent: 90.0,
                    to_percent: 4.0,
                }]
            );
        }
    }

    #[test]
    fn quota_history_reset_rule_unknown_time_never_starts_period() {
        for credential in [false, true] {
            let conn = conn();
            for (at, used, reset) in [
                (0, 99.0, None),
                (HOUR_MS / 4, 5.0, PERIOD_ONE),
                (HOUR_MS / 2, 4.0, None),
                (3 * HOUR_MS / 4, 6.0, PERIOD_TWO),
            ] {
                sample(&conn, credential, "id", at, used, None, reset);
            }
            let report = quota_history(&conn, &request(0, HOUR_MS, "hour")).unwrap();
            let window = &report.windows[0];
            assert_eq!(
                window.resets,
                vec![Reset {
                    at_ms: 3 * HOUR_MS / 4,
                    from_percent: 4.0,
                    to_percent: 6.0,
                }]
            );
            assert_eq!(
                window.buckets,
                vec![Bucket {
                    start_ms: 0,
                    used_percent_max: 99.0,
                    samples: 4,
                }]
            );
        }
    }

    #[test]
    fn quota_history_reset_rule_predecessor_supplies_starting_period() {
        for credential in [false, true] {
            let conn = conn();
            sample(&conn, credential, "id", -1, 40.0, None, PERIOD_ONE);
            sample(&conn, credential, "id", 0, 41.0, None, PERIOD_TWO);
            sample(&conn, credential, "id", HOUR_MS / 2, 42.0, None, PERIOD_TWO);
            let report = quota_history(&conn, &request(0, HOUR_MS, "hour")).unwrap();
            let window = &report.windows[0];
            assert_eq!(
                window.resets,
                vec![Reset {
                    at_ms: 0,
                    from_percent: 40.0,
                    to_percent: 41.0,
                }]
            );
            assert_eq!(
                window.buckets,
                vec![Bucket {
                    start_ms: 0,
                    used_percent_max: 42.0,
                    samples: 2,
                }]
            );
            assert_eq!(report.earliest_sample_ms, Some(-1));
        }
    }

    #[test]
    fn quota_history_refuses_invalid_ranges_and_empty_filters() {
        let conn = conn();
        for (from, to, grain, code) in [
            (1, 1, "hour", "invalid_range"),
            (1, 0, "day", "invalid_range"),
            (i64::MIN, i64::MAX, "day", "range_too_large"),
            (0, 31 * DAY_MS + 1, "hour", "range_too_large"),
            (0, 400 * DAY_MS + 1, "day", "range_too_large"),
            // Exactly the cap as asked, but off the hour or day: widening
            // adds a bucket, and the widened range is what is capped.
            (1, 31 * DAY_MS + 1, "hour", "range_too_large"),
            (1, 400 * DAY_MS + 1, "day", "range_too_large"),
        ] {
            assert_eq!(
                quota_history(&conn, &request(from, to, grain))
                    .unwrap_err()
                    .code(),
                code
            );
        }
        for (days, grain) in [(31, "hour"), (400, "day")] {
            assert!(quota_history(&conn, &request(0, days * DAY_MS, grain)).is_ok());
        }
        let mut filtered = request(0, 1, "hour");
        filtered.quota_providers = Some(vec![]);
        assert_eq!(
            quota_history(&conn, &filtered).unwrap_err().code(),
            "invalid_filter"
        );
    }

    #[test]
    fn quota_history_closed_decoding() {
        for value in [
            json!({"from_ms":0,"to_ms":1,"grain":"week"}),
            json!({"from_ms":0,"to_ms":1,"grain":"hour","unknown":true}),
            json!({"from_ms":0,"grain":"hour"}),
            json!({"from_ms":0,"to_ms":1,"grain":"hour","quota_providers":[null]}),
        ] {
            assert!(serde_json::from_value::<QuotaHistoryRequest>(value).is_err());
        }
    }

    fn query_plan(conn: &Connection, sql: &str) -> String {
        let mut statement = conn.prepare(&format!("EXPLAIN QUERY PLAN {sql}")).unwrap();
        let unbound = vec![rusqlite::types::Null; statement.parameter_count()];
        let details: Vec<String> = statement
            .query_map(rusqlite::params_from_iter(unbound), |row| row.get(3))
            .unwrap()
            .collect::<rusqlite::Result<_>>()
            .unwrap();
        details.join("\n")
    }

    #[test]
    fn quota_history_primary_key_seeks_cover_range_predecessor_earliest_and_series() {
        let conn = conn();
        for credential in [false, true] {
            let (table, field) = kind(credential).table_and_identity();
            let index = format!("sqlite_autoindex_{table}_1");
            for (sql, expected) in [
                (samples_sql(kind(credential), "resets_at"), format!("SEARCH s USING INDEX {index} (provider=? AND {field}=? AND pool_key=? AND fetched_at_instant>? AND fetched_at_instant<?)")),
                (predecessor_sql(kind(credential)), format!("SEARCH {table} USING INDEX {index} (provider=? AND {field}=? AND pool_key=? AND fetched_at_instant<?)")),
                (first_sample_sql(kind(credential)), format!("SEARCH {table} USING COVERING INDEX {index} (provider=? AND {field}=? AND pool_key=?)")),
                (next_series_sql(kind(credential), NextSeries::Pool), format!("SEARCH {table} USING COVERING INDEX {index} (provider=? AND {field}=? AND pool_key>?)")),
                (next_series_sql(kind(credential), NextSeries::Identity), format!("SEARCH {table} USING COVERING INDEX {index} (provider=? AND {field}>?)")),
                (next_series_sql(kind(credential), NextSeries::Provider), format!("SEARCH {table} USING COVERING INDEX {index} (provider>?)")),
            ] {
                let plan = query_plan(&conn, &sql);
                assert!(plan.contains(&expected), "{expected} missing from:\n{plan}");
                assert!(!plan.contains("USE TEMP B-TREE"), "{plan}");
                assert!(!plan.contains(&format!("SCAN {table}")), "{plan}");
            }
        }
    }

    #[test]
    fn quota_history_work_follows_range_not_old_or_future_readings() {
        let measure = |history| {
            let conn = conn();
            for credential in [false, true] {
                sample(&conn, credential, "id", -2 * DAY_MS, 95.0, None, PERIOD_ONE);
                for n in 1..=history {
                    sample(&conn, credential, "id", -DAY_MS + n, 95.0, None, PERIOD_ONE);
                    sample(
                        &conn,
                        credential,
                        "id",
                        DAY_MS + n,
                        99.0,
                        None,
                        PERIOD_THREE,
                    );
                }
                sample(&conn, credential, "id", 0, 5.0, None, PERIOD_TWO);
                sample(&conn, credential, "id", HOUR_MS / 2, 10.0, None, PERIOD_TWO);
            }
            crate::multiplier::vm_steps(&conn, || {
                quota_history(&conn, &request(0, HOUR_MS, "hour")).unwrap()
            })
        };
        let (small, small_work) = measure(100);
        let (large, large_work) = measure(10_000);
        assert_eq!(small, large);
        assert_eq!(large.windows.len(), 2);
        assert_eq!(large.windows[0].buckets[0].samples, 2);
        assert_eq!(large.windows[0].resets.len(), 1);
        assert!(
            large_work <= small_work + 100,
            "100 to 10,000 old and future readings: {small_work} -> {large_work} VM instructions"
        );
    }

    #[test]
    fn quota_history_extreme_millisecond_ranges_and_submillisecond_edges() {
        let conn = conn();
        sample(&conn, false, "id", 0, 3.0, None, PERIOD_TWO);
        conn.execute("INSERT INTO window_sample(provider,account_ref,pool_key,fetched_at_instant,used_percent,resets_at) VALUES('claude','id','primary',-1,90,?1)", [PERIOD_ONE]).unwrap();
        conn.execute("INSERT INTO window_sample(provider,account_ref,pool_key,fetched_at_instant,used_percent) VALUES('claude','id','primary',?1,99)", [HOUR_MS * NANOS_PER_MS]).unwrap();
        let report = quota_history(&conn, &request(0, HOUR_MS, "hour")).unwrap();
        assert_eq!(report.earliest_sample_ms, Some(-1));
        assert_eq!(report.windows[0].resets[0].from_percent, 90.0);
        assert_eq!(report.windows[0].buckets[0].samples, 1);
        for (from, to) in [(i64::MIN, i64::MIN + 1), (i64::MAX - 1, i64::MAX)] {
            let report = quota_history(&conn, &request(from, to, "hour")).unwrap();
            assert!(report.windows.is_empty());
            assert_eq!(report.earliest_sample_ms, Some(-1));
        }
    }

    struct ReferenceSample {
        at: i64,
        used: f64,
        minutes: Option<i64>,
        reset: Option<i64>,
    }

    // The deliberately unbounded reader is a test oracle only. It compares
    // every reply member against all recorded samples, independently of the
    // production reader's series enumeration and predecessor/range seeks.
    fn scan_reference(conn: &Connection, request: &QuotaHistoryRequest) -> QuotaHistory {
        use std::collections::BTreeMap;
        let grain = match request.grain {
            Grain::Hour => HOUR_MS,
            Grain::Day => DAY_MS,
        };
        let from = request.from_ms - request.from_ms.rem_euclid(grain);
        let to = request.to_ms + (grain - request.to_ms.rem_euclid(grain)) % grain;
        let mut groups = BTreeMap::<_, Vec<ReferenceSample>>::new();
        for credential in [false, true] {
            let (table, field) = if credential {
                ("credential_window_sample", "credential_ref")
            } else {
                ("window_sample", "account_ref")
            };
            let mut statement = conn.prepare(&format!("SELECT provider,{field},pool_key,fetched_at_instant,used_percent,raw_used_percent,window_minutes,resets_at FROM {table} ORDER BY fetched_at_instant")).unwrap();
            let mut rows = statement.query([]).unwrap();
            while let Some(row) = rows.next().unwrap() {
                let provider: String = row.get(0).unwrap();
                if request
                    .quota_providers
                    .as_ref()
                    .is_some_and(|allowed| !allowed.contains(&provider))
                {
                    continue;
                }
                let identity: String = row.get(1).unwrap();
                let pool: String = row.get(2).unwrap();
                let at: i64 = row.get(3).unwrap();
                let used: f64 = row.get(4).unwrap();
                let raw: Option<f64> = row.get(5).unwrap();
                let reset: Option<String> = row.get(7).unwrap();
                groups
                    .entry((provider, credential, identity, pool))
                    .or_default()
                    .push(ReferenceSample {
                        at: at.div_euclid(NANOS_PER_MS),
                        used: raw.unwrap_or(used),
                        minutes: row.get(6).unwrap(),
                        reset: reset.and_then(|text| {
                            chrono::DateTime::parse_from_rfc3339(&text)
                                .ok()
                                .map(|time| time.timestamp_millis())
                        }),
                    });
            }
        }
        let mut report = QuotaHistory {
            windows: vec![],
            earliest_sample_ms: groups
                .values()
                .filter_map(|samples| samples.first().map(|sample| sample.at))
                .min(),
        };
        for ((provider, credential, identity, pool), samples) in groups {
            let selected: Vec<_> = samples
                .iter()
                .filter(|sample| sample.at >= from && sample.at < to)
                .collect();
            if selected.is_empty() {
                continue;
            }
            let mut period_ends = Vec::new();
            let mut predecessor = None;
            let mut accepted: Vec<&ReferenceSample> = Vec::new();
            let mut resets = Vec::new();
            for sample in samples.iter().filter(|sample| sample.at < to) {
                // Compare against every accepted period end rather than sharing
                // the indexed reader's running horizon or tolerance helper.
                let tolerance = sample.minutes.map_or(600_000, |minutes| {
                    (i128::from(minutes) * 30_000).min(600_000)
                });
                if let (Some(latest), Some(reset)) = (period_ends.iter().max(), sample.reset) {
                    let shift = i128::from(reset) - i128::from(*latest);
                    if shift < -tolerance {
                        continue;
                    }
                    if shift > tolerance && sample.at >= from {
                        if let Some(previous) = accepted.last().copied().or(predecessor) {
                            resets.push(Reset {
                                at_ms: sample.at,
                                from_percent: previous.used,
                                to_percent: sample.used,
                            });
                        }
                    }
                }
                if let Some(reset) = sample.reset {
                    period_ends.push(reset);
                }
                if sample.at < from {
                    predecessor = Some(sample);
                } else {
                    accepted.push(sample);
                }
            }
            if accepted.is_empty() {
                continue;
            }
            let mut buckets = BTreeMap::<_, Vec<f64>>::new();
            for sample in &accepted {
                buckets
                    .entry(sample.at - sample.at.rem_euclid(grain))
                    .or_default()
                    .push(sample.used);
            }
            report.windows.push(Window {
                quota_provider: provider,
                account: (!credential).then(|| identity.clone()),
                person: None,
                credential: credential.then_some(identity),
                pool,
                window_minutes: accepted.last().and_then(|sample| sample.minutes),
                buckets: buckets
                    .into_iter()
                    .map(|(start_ms, values)| Bucket {
                        start_ms,
                        used_percent_max: values.iter().copied().reduce(f64::max).unwrap(),
                        samples: u64::try_from(values.len()).unwrap(),
                    })
                    .collect(),
                resets,
            });
        }
        report
    }

    #[test]
    fn quota_history_indexed_reader_equals_full_scan_for_every_member_and_filter() {
        let conn = conn();
        for credential in [false, true] {
            let (table, field) = kind(credential).table_and_identity();
            for provider in ["claude", "codex"] {
                for identity in ["account-a", "account-b"] {
                    for (pool, minutes) in [
                        ("primary", Some(300)),
                        ("secondary", None),
                        ("short", Some(1)),
                    ] {
                        for (at, used, raw, reset) in [
                            (-DAY_MS - 1, 90.0, None, None),
                            (-1, 97.0, Some(197.0), PERIOD_ONE),
                            (0, 3.0, Some(103.0), PERIOD_TWO),
                            (HOUR_MS / 4, 2.0, Some(102.0), PERIOD_TWO),
                            (HOUR_MS / 2, 99.0, Some(199.0), PERIOD_ONE),
                            (HOUR_MS, 10.0, None, Some("2026-11-01T05:02:00Z")),
                            (HOUR_MS + 1, 9.0, None, PERIOD_TWO),
                            (DAY_MS, 20.0, None, Some("not a timestamp")),
                            (DAY_MS + HOUR_MS, 21.0, None, None),
                            (2 * DAY_MS, 2.0, None, PERIOD_THREE),
                        ] {
                            conn.execute(&format!("INSERT INTO {table}(provider,{field},pool_key,fetched_at_instant,used_percent,raw_used_percent,window_minutes,resets_at) VALUES(?1,?2,?3,?4,?5,?6,?7,?8)"), params![provider,identity,pool,at*NANOS_PER_MS,used,raw,minutes,reset]).unwrap();
                        }
                    }
                }
            }
        }
        for grain in ["hour", "day"] {
            for (from, to) in [
                (-DAY_MS - 1, 1),
                (1, DAY_MS + 1),
                (0, HOUR_MS),
                (3 * DAY_MS, 4 * DAY_MS),
            ] {
                for filter in [
                    None,
                    Some(vec!["claude".into()]),
                    Some(vec!["codex".into(), "missing".into()]),
                    Some(vec!["missing".into()]),
                ] {
                    let mut request = request(from, to, grain);
                    request.quota_providers = filter;
                    assert_eq!(
                        quota_history(&conn, &request).unwrap(),
                        scan_reference(&conn, &request),
                        "{request:?}"
                    );
                }
            }
        }
    }

    fn person_sample(
        conn: &Connection,
        person: &str,
        at_ms: i64,
        used: f64,
        resets_at: Option<&str>,
    ) {
        conn.execute(
            "INSERT INTO person_window_sample(provider,account_ref,person_id,pool_key,fetched_at_instant,used_percent,window_minutes,resets_at)
             VALUES('claude','workspace',?1,'primary',?2,?3,300,?4)",
            params![person, at_ms * NANOS_PER_MS, used, resets_at],
        )
        .unwrap();
    }

    #[test]
    fn each_person_of_an_account_has_a_series_of_their_own() {
        let conn = conn();
        for (person, used) in [("ann", 10.0), ("bob", 60.0)] {
            person_sample(&conn, person, 0, used, PERIOD_TWO);
            person_sample(&conn, person, HOUR_MS / 2, used + 5.0, PERIOD_TWO);
        }
        sample(&conn, false, "zebra", 0, 1.0, None, PERIOD_TWO);
        let request = request(0, HOUR_MS, "hour");
        let report = serde_json::to_value(quota_history(&conn, &request).unwrap()).unwrap();
        let rows: Vec<_> = report["windows"]
            .as_array()
            .unwrap()
            .iter()
            .map(|window| {
                json!([
                    window["account"],
                    window.get("person"),
                    window["buckets"][0]["used_percent_max"],
                    window["buckets"][0]["samples"],
                    window["resets"]
                ])
            })
            .collect();
        assert_eq!(
            rows,
            [
                json!(["workspace", "ann", 15.0, 2, []]),
                json!(["workspace", "bob", 65.0, 2, []]),
                json!(["zebra", null, 1.0, 1, []]),
            ]
        );
        // Only a window of a person carries the member.
        assert!(report["windows"][2].get("person").is_none());
        let part = quota_part(&conn, &request).unwrap();
        assert_eq!(part.windows[1].window.person.as_deref(), Some("bob"));
        assert_eq!(part.data_through_ms, Some(HOUR_MS / 2));
    }

    /// The workspace is read as a whole, then per person, then as a whole
    /// again. The whole account's counter jumps from one person's value and
    /// period to another's in between, which is no reset of either.
    #[test]
    fn stretches_around_a_split_are_not_joined_and_invent_no_reset() {
        let conn = conn();
        sample(&conn, false, "workspace", 0, 80.0, None, PERIOD_THREE);
        sample(
            &conn,
            false,
            "workspace",
            HOUR_MS / 4,
            82.0,
            None,
            PERIOD_THREE,
        );
        person_sample(&conn, "ann", HOUR_MS, 83.0, PERIOD_THREE);
        person_sample(&conn, "bob", HOUR_MS, 10.0, PERIOD_TWO);
        person_sample(&conn, "bob", 2 * HOUR_MS, 12.0, PERIOD_TWO);
        // Bob's period ends before the one the whole account showed last, so
        // its readings would look like an old cached answer if they followed
        // the account's readings in one series.
        sample(
            &conn,
            false,
            "workspace",
            3 * HOUR_MS,
            20.0,
            None,
            PERIOD_TWO,
        );
        sample(
            &conn,
            false,
            "workspace",
            4 * HOUR_MS,
            22.0,
            None,
            PERIOD_TWO,
        );
        person_sample(&conn, "bob", 5 * HOUR_MS, 1.0, PERIOD_THREE);

        let read = |from, to| {
            quota_history(&conn, &request(from, to, "hour"))
                .unwrap()
                .windows
        };
        let buckets = |window: &Window| -> Vec<_> {
            window
                .buckets
                .iter()
                .map(|bucket| (bucket.start_ms / HOUR_MS, bucket.used_percent_max))
                .collect()
        };
        let all = read(0, 6 * HOUR_MS);
        assert_eq!(all.len(), 3);
        assert_eq!(all[0].person, None);
        assert_eq!(buckets(&all[0]), [(0, 82.0), (3, 20.0), (4, 22.0)]);
        assert_eq!(buckets(&all[1]), [(1, 83.0)]);
        assert_eq!(buckets(&all[2]), [(1, 10.0), (2, 12.0), (5, 1.0)]);
        for window in &all {
            assert_eq!(window.resets, [], "{:?}", window.person);
        }
        // The same when the range starts inside the later stretch.
        let later = read(4 * HOUR_MS, 5 * HOUR_MS);
        assert_eq!(later.len(), 1);
        assert_eq!(buckets(&later[0]), [(4, 22.0)]);
        assert_eq!(later[0].resets, []);
        assert_eq!(buckets(&read(5 * HOUR_MS, 6 * HOUR_MS)[0]), [(5, 1.0)]);
        let part = quota_part(&conn, &request(0, 5 * HOUR_MS, "hour")).unwrap();
        assert_eq!(part.data_through_ms, Some(5 * HOUR_MS));
    }

    /// The account splits exactly where the range starts. That instant is
    /// neither before the range nor after its start.
    #[test]
    fn a_split_at_the_first_instant_of_a_range_starts_a_new_stretch() {
        // With the older period last, the later readings would look like old
        // cached answers. With the newer one last, they would look like a reset.
        for (before, after) in [(PERIOD_THREE, PERIOD_TWO), (PERIOD_TWO, PERIOD_THREE)] {
            let conn = conn();
            for (at, used, reset) in [
                (0, 80.0, before),
                (HOUR_MS / 4, 82.0, before),
                (3 * HOUR_MS, 20.0, after),
                (4 * HOUR_MS, 22.0, after),
            ] {
                sample(&conn, false, "workspace", at, used, None, reset);
            }
            for (person, used) in [("ann", 83.0), ("bob", 10.0)] {
                person_sample(&conn, person, HOUR_MS, used, before);
            }
            // The whole account's buckets from the split on, and its resets.
            let later = |history: serde_json::Value| {
                let window = history["windows"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .find(|window| window.get("person").is_none())
                    .expect("the whole account has readings after the split");
                let buckets: Vec<_> = window["buckets"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .filter(|bucket| bucket["start_ms"].as_i64() >= Some(HOUR_MS))
                    .map(|bucket| json!([bucket["start_ms"], bucket["used_percent_max"]]))
                    .collect();
                json!([buckets, window["resets"]])
            };
            let expected = json!([[[3 * HOUR_MS, 20.0], [4 * HOUR_MS, 22.0]], []]);
            for from in [0, HOUR_MS] {
                let request = request(from, 5 * HOUR_MS, "hour");
                let history = quota_history(&conn, &request).unwrap();
                let part = quota_part(&conn, &request).unwrap();
                for read in [serde_json::to_value(history), serde_json::to_value(part)] {
                    assert_eq!(
                        later(read.unwrap()),
                        expected,
                        "from {from}, period {before:?}, then {after:?}"
                    );
                }
            }
        }
    }

    #[test]
    fn a_real_reset_of_one_person_is_still_reported() {
        let conn = conn();
        sample(&conn, false, "workspace", -2, 95.0, None, PERIOD_THREE);
        person_sample(&conn, "ann", -1, 90.0, PERIOD_ONE);
        person_sample(&conn, "ann", HOUR_MS / 2, 3.0, PERIOD_TWO);
        let report = quota_history(&conn, &request(0, HOUR_MS, "hour")).unwrap();
        assert_eq!(report.windows.len(), 1);
        assert_eq!(
            report.windows[0].resets,
            [Reset {
                at_ms: HOUR_MS / 2,
                from_percent: 90.0,
                to_percent: 3.0
            }]
        );
    }
}
