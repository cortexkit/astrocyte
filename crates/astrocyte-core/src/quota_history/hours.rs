//! Finished-hour quota folds. The raw readings remain authoritative.

use super::{
    first_series, next_series, raw_resets, samples_sql, seed, FoldOutput, FoldState, Reset, Seek,
    Series, SeriesKind, Window, WindowMeta, HOUR_MS, NANOS_PER_MS,
};
use rusqlite::{params, Connection, Result, Row, Transaction};

pub(crate) const HOUR_NS: i64 = HOUR_MS * NANOS_PER_MS;
/// Readings carry the time at which the provider answered, so the last ones of an
/// hour can arrive after it. An hour stored before them would have to be read raw.
pub(super) const SETTLE_MS: i64 = 10 * 60_000;
const MAX_HOURS: i64 = 32;
const MAX_ROWS: i64 = 4096;
const PREDECESSOR_LIMIT: i64 = 128;

// Store the percent bits in SQLite INTEGERs, including in the reset list. That
// keeps input checks exact and avoids rounding or a JSON float round trip.
fn bits(value: f64) -> i64 {
    i64::from_ne_bytes(value.to_ne_bytes())
}

fn percent(bits: i64) -> f64 {
    f64::from_ne_bytes(bits.to_ne_bytes())
}

pub(super) fn read(
    conn: &Connection,
    series: &Series,
    (start, end): (i64, i64),
    grain_ms: i64,
    mut reset_at: impl FnMut(&Row<'_>, i64) -> Result<Option<i64>>,
) -> Result<Option<(Window, WindowMeta)>> {
    let mut state = seed(conn, series, start, -1)?;
    let mut output = FoldOutput::default();
    let kind = series.kind();
    let mut cached = conn.prepare_cached(
        "SELECT hour,horizon_in,previous_in,samples,max_percent,last_ms,window_minutes,
                resets,same_key,horizon_out,previous_out
         FROM quota_hour WHERE credential=?1 AND provider=?2 AND identity=?3 AND pool_key=?4
           AND hour BETWEEN ?5 AND ?6 ORDER BY hour",
    )?;
    let mut hours = cached.query(params![
        kind.credential(),
        series.provider,
        series.login.identity,
        series.pool,
        start.div_euclid(HOUR_NS),
        end.div_euclid(HOUR_NS),
    ])?;
    let mut raw: Option<rusqlite::CachedStatement<'_>> = None;
    let mut from = start;
    let mut gap = |from, to, state: &mut FoldState, output: &mut FoldOutput| -> Result<()> {
        let statement = match raw {
            Some(ref mut statement) => statement,
            None => raw.insert(conn.prepare_cached(&samples_sql(kind, "resets_at"))?),
        };
        let [provider, identity, pool, person] = series.key();
        let mut rows = statement.query(params![provider, identity, pool, person, from, to])?;
        while let Some(row) = rows.next()? {
            state.fold(row, row.get(0)?, &mut reset_at, Some(output), grain_ms)?;
        }
        Ok(())
    };
    while let Some(hour) = hours.next()? {
        let number: i64 = hour.get(0)?;
        let Some(lo) = number.checked_mul(HOUR_NS) else {
            continue;
        };
        let Some(hi) = lo.checked_add(HOUR_NS) else {
            continue;
        };
        if lo < start || hi - 1 > end {
            continue;
        }
        if from < lo {
            gap(from, lo - 1, &mut state, &mut output)?;
            from = lo;
        }
        if state.horizon != hour.get::<_, Option<i64>>(1)?
            || state.previous.map(bits) != hour.get::<_, Option<i64>>(2)?
        {
            continue;
        }
        if let Some(last_ms) = hour.get::<_, Option<i64>>(5)? {
            let key: Option<String> = hour.get(8)?;
            let samples: u32 = hour.get(3)?;
            output.record(
                grain_ms,
                last_ms,
                hour.get(6)?,
                percent(hour.get(4)?),
                u64::from(samples),
                key.as_deref(),
            );
            if let Some(resets) = hour.get::<_, Option<Vec<u8>>>(7)? {
                let values: Vec<(i64, i64, i64)> =
                    serde_json::from_slice(&resets).map_err(|error| {
                        rusqlite::Error::FromSqlConversionFailure(
                            7,
                            rusqlite::types::Type::Blob,
                            Box::new(error),
                        )
                    })?;
                output
                    .resets
                    .extend(values.into_iter().map(|(at_ms, from, to)| Reset {
                        at_ms,
                        from_percent: percent(from),
                        to_percent: percent(to),
                    }));
            }
        }
        state = FoldState {
            horizon: hour.get(9)?,
            previous: hour.get::<_, Option<i64>>(10)?.map(percent),
        };
        from = hi;
    }
    if from <= end {
        gap(from, end, &mut state, &mut output)?;
    }
    Ok(output.finish(series))
}

#[derive(Default)]
pub struct Maintenance {
    position: Position,
    wake_hour: Option<i64>,
}

#[derive(Default)]
enum Position {
    #[default]
    Start,
    InSeries(Series),
    After(Series),
}

/// A batch's position is adopted only after the transaction commits.
pub struct Batch(Option<Position>);

impl Maintenance {
    /// Run one series batch if upkeep is due. Idle calls do not invoke `run`.
    pub fn step<E>(
        &mut self,
        now_ms: i64,
        run: impl FnOnce(&Self, i64) -> std::result::Result<Batch, E>,
    ) -> std::result::Result<bool, E> {
        let hour = now_ms.saturating_sub(SETTLE_MS).div_euclid(HOUR_MS);
        if self.wake_hour.is_some_and(|wake| hour < wake) {
            return Ok(false);
        }
        if let Some(position) = run(self, hour)?.0 {
            self.position = position;
            Ok(true)
        } else {
            self.position = Position::Start;
            self.wake_hour = Some(hour + 1);
            Ok(false)
        }
    }

    /// Build at most one series' batch of finished hours in a writer transaction.
    pub fn batch(&self, tx: &Transaction<'_>, hour: i64) -> Result<Batch> {
        let series = match &self.position {
            Position::Start => match first_series(tx, SeriesKind::Account)? {
                Some(series) => Some(series),
                None => first_series(tx, SeriesKind::Credential)?,
            },
            Position::InSeries(series) => Some(series.clone()),
            Position::After(series) => match next_series(tx, series)? {
                None if series.kind() == SeriesKind::Account => {
                    first_series(tx, SeriesKind::Credential)?
                }
                next => next,
            },
        };
        let Some(series) = series else {
            return Ok(Batch(None));
        };
        let pending = build(tx, &series, hour)?;
        Ok(Batch(Some(if pending {
            Position::InSeries(series)
        } else {
            Position::After(series)
        })))
    }
}

fn build(tx: &Transaction<'_>, series: &Series, cutoff: i64) -> Result<bool> {
    if series.other_form(tx, Seek::Newest)?.is_some() {
        return Ok(false);
    }
    let Some(end) = cutoff.checked_mul(HOUR_NS).and_then(|ns| ns.checked_sub(1)) else {
        return Ok(false);
    };
    let kind = series.kind();
    let key = params![
        kind.credential(),
        series.provider,
        series.login.identity,
        series.pool
    ];
    let (built_before, thinned_before): (Option<i64>, Option<i64>) = tx.prepare_cached(
        "SELECT (SELECT next_hour FROM quota_hour_cursor
                 WHERE credential=?1 AND provider=?2 AND identity=?3 AND pool_key=?4),
                (SELECT thinned_before FROM quota_retention_cursor
                 WHERE credential=?1 AND provider=?2 AND identity=?3 AND pool_key=?4 AND person_id='')",
    )?.query_row(key, |row| Ok((row.get(0)?, row.get(1)?)))?;
    let first = built_before
        .unwrap_or(i64::MIN)
        .max(cutoff - 31 * 24)
        .max(thinned_before.map_or(i64::MIN, |ns| ns.div_euclid(HOUR_NS)));
    if first >= cutoff {
        return Ok(false);
    }
    // At the minimum representable instant the first hour is cut; the reader
    // cannot use a projection for that hour.
    let from = first.checked_mul(HOUR_NS).unwrap_or(i64::MIN);
    let first_full_hour = if from == i64::MIN {
        from.div_euclid(HOUR_NS) + 1
    } else {
        first
    };
    let from = first_full_hour * HOUR_NS;
    let mut statement =
        tx.prepare_cached(&format!("{} LIMIT ?7", samples_sql(kind, "resets_at")))?;
    let [provider, identity, pool, person] = series.key();
    let mut rows = statement.query(params![
        provider,
        identity,
        pool,
        person,
        from,
        end,
        MAX_ROWS + 1
    ])?;
    let Some(mut row) = rows.next()? else {
        return Ok(false);
    };
    // A heavily cached provider reply may force a long predecessor search.
    // A bounded seed is enough: a reader with a different predecessor simply
    // reads this hour raw instead of using the projection.
    let mut state = seed(tx, series, from, PREDECESSOR_LIMIT)?;
    let mut reset_at = raw_resets(tx, series);
    let mut current = row.get::<_, i64>(0)?.div_euclid(HOUR_NS);
    let mut before = state;
    let mut output = FoldOutput::default();
    let mut complete_hours = 0;
    let mut examined = 0;
    let next = loop {
        let at: i64 = row.get(0)?;
        let hour = at.div_euclid(HOUR_NS);
        if hour != current {
            publish(tx, series, current, before, state, &output)?;
            complete_hours += 1;
            current = hour;
            before = state;
            output = FoldOutput::default();
        }
        if examined == MAX_ROWS || complete_hours == MAX_HOURS {
            // If not even the first hour fit, leave it raw and move on.
            break current + i64::from(complete_hours == 0);
        }
        state.fold(row, at, &mut reset_at, Some(&mut output), HOUR_MS)?;
        examined += 1;
        let Some(next) = rows.next()? else {
            publish(tx, series, current, before, state, &output)?;
            break cutoff;
        };
        row = next;
    };
    tx.prepare_cached(
        "INSERT INTO quota_hour_cursor(credential,provider,identity,pool_key,next_hour)
         VALUES (?1,?2,?3,?4,?5) ON CONFLICT DO UPDATE SET next_hour=excluded.next_hour",
    )?
    .execute(params![
        kind.credential(),
        series.provider,
        series.login.identity,
        series.pool,
        next
    ])?;
    Ok(next < cutoff)
}

fn publish(
    tx: &Transaction<'_>,
    series: &Series,
    hour: i64,
    before: FoldState,
    after: FoldState,
    output: &FoldOutput,
) -> Result<()> {
    let resets = if output.resets.is_empty() {
        None
    } else {
        let exact: Vec<_> = output
            .resets
            .iter()
            .map(|reset| {
                (
                    reset.at_ms,
                    bits(reset.from_percent),
                    bits(reset.to_percent),
                )
            })
            .collect();
        Some(
            serde_json::to_vec(&exact)
                .map_err(|error| rusqlite::Error::ToSqlConversionFailure(Box::new(error)))?,
        )
    };
    let (samples, max) = output.buckets.first().map_or((0, None), |bucket| {
        (bucket.samples, Some(bits(bucket.used_percent_max)))
    });
    let samples = u32::try_from(samples)
        .map_err(|error| rusqlite::Error::ToSqlConversionFailure(Box::new(error)))?;
    tx.prepare_cached(
        "INSERT INTO quota_hour(credential,provider,identity,pool_key,hour,horizon_in,previous_in,
          samples,max_percent,last_ms,window_minutes,resets,same_key,horizon_out,previous_out)
         VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,?12,?13,?14,?15)",
    )?
    .execute(params![
        series.kind().credential(),
        series.provider,
        series.login.identity,
        series.pool,
        hour,
        before.horizon,
        before.previous.map(bits),
        samples,
        max,
        output.last.as_ref().map(|last| last.last_accepted_ms),
        output.minutes,
        resets,
        output
            .last
            .as_ref()
            .and_then(|last| last.same_key.as_deref()),
        after.horizon,
        after.previous.map(bits),
    ])?;
    Ok(())
}
