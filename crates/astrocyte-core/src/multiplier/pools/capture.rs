use std::collections::BTreeMap;

use rusqlite::{params, Connection, OptionalExtension, Row};

use crate::capacity::{pool_identity, WindowModelScope};
use crate::quota_series::SeriesKind;
use crate::subscription::PlanLedger;

use super::super::{clamp_nanos, clean, millis_to_nanos, MultiplierError};
use super::history::VaultPlanTimeline;
use super::inheritance::inherit_metadata;
use super::{stretches, PoolLogin, PoolReading, PoolReadingCapture, Seat, Stream};

/// Capture every login namespace and their effective vault plans from the
/// caller's read transaction. Usage for the same observation must be read in
/// that transaction too, before contacting the catalog.
pub fn capture_pool_readings(
    tx: &Connection,
    quota_provider: &str,
    interval_start_ms: i64,
    interval_end_ms: i64,
) -> Result<PoolReadingCapture, MultiplierError> {
    if interval_start_ms >= interval_end_ms {
        return Err(MultiplierError::Refused {
            code: "invalid_range",
            message: "interval start must precede its end".into(),
        });
    }
    let applied_at_unix: i64 = tx.query_row(
        "SELECT applied_at_unix FROM cortexkit_schema_version WHERE namespace='astrocyte' AND version=68",
        [],
        |row| row.get(0),
    )?;
    let cut_ns = clamp_nanos(i128::from(applied_at_unix) * 1_000_000_000);
    let aliases = crate::vault_plan::VaultAliases::load(tx)?;
    let mut streams = Vec::new();
    let mut keys = Vec::new();
    for kind in SeriesKind::ALL {
        let namespace_keys = match kind {
            SeriesKind::Account => stream_keys(tx, quota_provider, PlanLedger::Account)?,
            SeriesKind::Credential => stream_keys(tx, quota_provider, PlanLedger::Credential)?,
            SeriesKind::Person => person_stream_keys(tx, quota_provider, &aliases)?,
        };
        capture_namespace(
            tx,
            quota_provider,
            (interval_start_ms, interval_end_ms),
            kind,
            &namespace_keys,
            &mut streams,
        )?;
        keys.extend(namespace_keys);
    }
    let stretches = stretches(&streams);
    let mut bounds = (interval_start_ms, interval_end_ms);
    for stream in &streams {
        if let Some(first) = stream.readings.first() {
            bounds.0 = bounds.0.min(first.fetched_at_ms());
        }
        if let Some(last) = stream.readings.last() {
            bounds.1 = bounds.1.max(last.fetched_at_ms());
        }
    }
    let needs_metadata = streams
        .iter()
        .flat_map(|stream| &stream.readings)
        .any(|reading| {
            reading.api_provider.is_none()
                || (reading.fetched_at_instant_ns < cut_ns && reading.model_scope.is_none())
        });
    if needs_metadata {
        // A donor may report after the measured interval. Match its plan at
        // the donor's own timestamp, not at the end of the observation.
        bounds.1 = bounds
            .1
            .max(i64::MAX.div_euclid(super::super::NANOS_PER_MS));
    }
    let split = stretches.keys().cloned().collect();
    let history = VaultPlanTimeline::capture_people(tx, bounds, &split)?;
    if needs_metadata {
        inherit_metadata(tx, quota_provider, cut_ns, &history, &keys, &mut streams)?;
    }
    let logins = streams
        .iter()
        .filter_map(|stream| {
            let credential = aliases.unique_login(stream.account()?)?;
            Some((
                stream.login.clone(),
                PoolLogin {
                    ledger: PlanLedger::Credential,
                    id: credential.into(),
                    seat: None,
                },
            ))
        })
        .collect();
    Ok(PoolReadingCapture {
        quota_provider: quota_provider.into(),
        interval_start_ms,
        interval_end_ms,
        streams: merge_pool_aliases(streams),
        history,
        logins,
        aliases,
        stretches,
    })
}

fn merge_pool_aliases(streams: Vec<Stream>) -> Vec<Stream> {
    let mut pools = BTreeMap::<_, Stream>::new();
    for stream in streams {
        let key = (stream.login.clone(), stream.pool_id.clone());
        match pools.entry(key) {
            std::collections::btree_map::Entry::Vacant(entry) => {
                entry.insert(stream);
            }
            std::collections::btree_map::Entry::Occupied(mut entry) => {
                let current = entry.get_mut();
                // The named slot and the additional-pool list can both report
                // the same counter for one login and pool ID. Use the named key
                // but do not certify coverage if simultaneous readings disagree.
                // At a shared instant the larger duration of the two readings
                // is kept, as for readings of different logins, so a
                // disagreeing day still records its unmeasured pool row with
                // the conflict diagnostic instead of no row at all.
                let prefer_alias = stream.window_pool_key > current.window_pool_key;
                let mut readings: BTreeMap<_, _> = std::mem::take(&mut current.readings)
                    .into_iter()
                    .map(|reading| (reading.fetched_at_instant_ns, reading))
                    .collect();
                for reading in stream.readings {
                    let instant = reading.fetched_at_instant_ns;
                    match readings.entry(instant) {
                        std::collections::btree_map::Entry::Vacant(entry) => {
                            entry.insert(reading);
                        }
                        std::collections::btree_map::Entry::Occupied(mut entry) => {
                            if entry.get() != &reading {
                                current.reading_conflicts.insert(instant);
                            }
                            let kept = entry.get_mut();
                            let minutes = kept.window_minutes.max(reading.window_minutes);
                            if prefer_alias {
                                *kept = reading;
                            }
                            kept.window_minutes = minutes;
                        }
                    }
                }
                current.readings = readings.into_values().collect();
                current.scope_conflicts.extend(stream.scope_conflicts);
                current.reading_conflicts.extend(stream.reading_conflicts);
                if prefer_alias {
                    current.window_pool_key = stream.window_pool_key;
                }
            }
        }
    }
    pools.into_values().collect()
}

fn capture_namespace(
    tx: &Connection,
    provider: &str,
    (start_ms, end_ms): (i64, i64),
    kind: SeriesKind,
    keys: &[(PoolLogin, String)],
    streams: &mut Vec<Stream>,
) -> rusqlite::Result<()> {
    let (table, field) = kind.table_and_identity();
    let start_ns = clamp_nanos(millis_to_nanos(start_ms));
    let end_ns = clamp_nanos(millis_to_nanos(end_ms));
    let tail_ns = clamp_nanos(millis_to_nanos(end_ms.saturating_add(clean::MAX_GAP_MS)));
    let predicate = format!(
        "provider=?1 AND {field}=?2 AND pool_key=?3 AND {}=?6",
        kind.person()
    );
    let base = format!(
        "SELECT fetched_at_instant, COALESCE(raw_used_percent, used_percent), resets_at,
                window_minutes, model_scope, source, api_provider FROM {table} WHERE {predicate}"
    );
    // As in the counter reader, the upper bound includes the first sample
    // beyond the gap allowance, so a quiet pair can still certify coverage.
    let mut bounded = tx.prepare_cached(&format!(
        "{base} AND fetched_at_instant>=COALESCE((
             SELECT MAX(fetched_at_instant) FROM {table} WHERE {predicate}
             AND fetched_at_instant<?4), ?4)
         AND fetched_at_instant<=COALESCE((
             SELECT MIN(fetched_at_instant) FROM {table} WHERE {predicate}
             AND fetched_at_instant>?5), ?5)
         ORDER BY fetched_at_instant"
    ))?;
    let mut lookback = tx.prepare_cached(&format!(
        "{base} AND fetched_at_instant>=?4 AND fetched_at_instant<?5 ORDER BY fetched_at_instant"
    ))?;
    let mut next_minutes = tx.prepare_cached(&format!(
        "SELECT window_minutes FROM {table} WHERE {predicate} AND fetched_at_instant>?4
         AND window_minutes>?5 ORDER BY fetched_at_instant LIMIT 1"
    ))?;
    for (login, key) in keys {
        let Some(pool_id) = pool_identity(key) else {
            continue;
        };
        let mut readings = read_samples(&mut bounded, provider, login, key, (start_ns, tail_ns))?;
        if let Some(last) = readings.last() {
            let later = if states_minutes(last) {
                None
            } else {
                let series = login.series();
                next_minutes
                    .query_row(
                        params![
                            provider,
                            series.identity,
                            key,
                            last.fetched_at_instant_ns,
                            0,
                            series.person
                        ],
                        |row| row.get(0),
                    )
                    .optional()?
            };
            fill_minutes(&mut readings, later);
        }
        // A changed window has no single duration yet. Keep the largest
        // possible lookback and classify its interval endpoints in the planner.
        let through_closer = readings.partition_point(|r| r.fetched_at_instant_ns < end_ns);
        let minutes = readings
            .iter()
            .take(through_closer.saturating_add(1))
            .filter_map(|reading| reading.window_minutes)
            .max()
            .unwrap_or(0);
        let lower_ms = start_ms.saturating_sub(minutes.saturating_mul(60_000));
        let lower_ns = clamp_nanos(millis_to_nanos(lower_ms));
        let older_end = readings
            .first()
            .map_or(start_ns, |r| start_ns.min(r.fetched_at_instant_ns));
        if lower_ns < older_end {
            let mut older =
                read_samples(&mut lookback, provider, login, key, (lower_ns, older_end))?;
            fill_minutes(&mut older, readings.first().and_then(|r| r.window_minutes));
            older.append(&mut readings);
            readings = older;
        } else if lower_ns > older_end
            && readings
                .first()
                .is_some_and(|r| r.fetched_at_instant_ns < start_ns)
        {
            // The pre-start seed was only used to discover the duration.
            readings.remove(0);
        }
        if readings.is_empty() {
            continue;
        }
        streams.push(Stream {
            login: login.clone(),
            pool_id: pool_id.into(),
            window_pool_key: key.clone(),
            readings,
            scope_conflicts: Default::default(),
            reading_conflicts: Default::default(),
        });
    }

    Ok(())
}

fn states_minutes(reading: &PoolReading) -> bool {
    reading.window_minutes.is_some_and(|minutes| minutes > 0)
}

/// Give each reading without a duration the next later stated one of the same
/// counter; `later` is what follows the last reading. Readings of a provider
/// that only named the period were stored without minutes before the intake
/// read that name, but the pool key already identified the same limit.
fn fill_minutes(readings: &mut [PoolReading], mut later: Option<i64>) {
    for reading in readings.iter_mut().rev() {
        if states_minutes(reading) {
            later = reading.window_minutes;
        } else if later.is_some() {
            reading.window_minutes = later;
        }
    }
}

fn read_samples(
    stmt: &mut rusqlite::Statement<'_>,
    provider: &str,
    login: &PoolLogin,
    key: &str,
    (from, to): (i64, i64),
) -> rusqlite::Result<Vec<PoolReading>> {
    let series = login.series();
    let of_series = params![provider, series.identity, key, from, to, series.person];
    let rows = stmt.query_map(of_series, |row| {
        Ok((
            PoolReading {
                fetched_at_instant_ns: row.get(0)?,
                used_percent: row.get(1)?,
                resets_at: row.get(2)?,
                window_minutes: row.get(3)?,
                model_scope: read_scope(row, 4)?,
                api_provider: row.get::<_, Option<String>>(6)?.filter(|id| !id.is_empty()),
            },
            row.get::<_, Option<String>>(5)?,
        ))
    })?;
    let mut readings = Vec::new();
    for row in rows {
        let (reading, source) = row?;
        if !clean::historical_sample_excluded(
            provider,
            source.as_deref(),
            reading.fetched_at_instant_ns,
        ) {
            readings.push(reading);
        }
    }
    Ok(readings)
}

pub(super) fn read_scope(
    row: &Row<'_>,
    index: usize,
) -> rusqlite::Result<Option<WindowModelScope>> {
    Ok(match row.get_ref(index)?.as_str_or_null()? {
        Some("all") => Some(WindowModelScope::All),
        Some("subset") => Some(WindowModelScope::Subset),
        _ => None,
    })
}

// Jump over reading history using the primary key's login and pool prefixes.
fn stream_keys(
    tx: &Connection,
    provider: &str,
    ledger: PlanLedger,
) -> rusqlite::Result<Vec<(PoolLogin, String)>> {
    let login = |id| PoolLogin {
        ledger,
        id,
        seat: None,
    };
    let (table, field) = login(String::new()).series().kind.table_and_identity();
    let sql = format!(
        "WITH RECURSIVE identities(id) AS (
             SELECT (SELECT {field} FROM {table} WHERE provider=?1 ORDER BY {field} LIMIT 1)
             UNION ALL
             SELECT (SELECT {field} FROM {table} WHERE provider=?1 AND {field}>identities.id
                     ORDER BY {field} LIMIT 1) FROM identities WHERE id IS NOT NULL
         ), pools(id,key) AS (
             SELECT id,(SELECT pool_key FROM {table} WHERE provider=?1 AND {field}=identities.id
                        ORDER BY pool_key LIMIT 1) FROM identities WHERE id IS NOT NULL
             UNION ALL
             SELECT id,(SELECT pool_key FROM {table} WHERE provider=?1 AND {field}=pools.id
                          AND pool_key>pools.key ORDER BY pool_key LIMIT 1)
             FROM pools WHERE key IS NOT NULL
         ) SELECT id,key FROM pools WHERE id<>'' AND key IS NOT NULL"
    );
    let mut stmt = tx.prepare_cached(&sql)?;
    let keys = stmt.query_map([provider], |row| Ok((login(row.get(0)?), row.get(1)?)))?;
    keys.collect()
}

fn person_stream_keys(
    tx: &Connection,
    provider: &str,
    aliases: &crate::vault_plan::VaultAliases,
) -> rusqlite::Result<Vec<(PoolLogin, String)>> {
    // The largest possible instant makes each seek skip a whole stream.
    let mut next = tx.prepare_cached(
        "SELECT account_ref,person_id,pool_key FROM person_window_sample
         WHERE provider=?1 AND (account_ref,person_id,pool_key,fetched_at_instant) > (?2,?3,?4,?5)
         ORDER BY account_ref,person_id,pool_key,fetched_at_instant LIMIT 1",
    )?;
    let mut keys = Vec::new();
    let mut last = (String::new(), String::new(), String::new());
    while let Some(found) = next
        .query_row(params![provider, last.0, last.1, last.2, i64::MAX], |row| {
            Ok((row.get(0)?, row.get(1)?, row.get(2)?))
        })
        .optional()?
    {
        last = found;
        let (account, person, key) = last.clone();
        // A person without a listed sign-in has no plan either, so nothing is
        // measured, but the readings still show that the account was split.
        let id = aliases.first_sign_in(&account, &person).unwrap_or_default();
        keys.push((
            PoolLogin {
                ledger: PlanLedger::Credential,
                id: id.into(),
                seat: Some(Seat { account, person }),
            },
            key,
        ));
    }
    Ok(keys)
}
