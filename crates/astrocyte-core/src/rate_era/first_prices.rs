//! First prices of new models in the cached timelines: the lookup for the
//! ledger, and the calls that go back into the pricing queue. Which calls a
//! first price counts for is decided in `pricing/first_price.rs`.

use super::*;
use crate::plan_credit::PAID_EVENT_SQL;
use crate::pricing::first_price::{
    is_own_price, FirstPrice, REACH_MS, REFUSED_AS_ABSENT_SQL, REFUSED_WITHOUT_A_ROW_SQL,
};

impl ResolvedModel {
    pub(super) fn first_price(&self) -> Option<FirstPrice> {
        FirstPrice::of(
            (&self.source.0, &self.source.1),
            &self.segments,
            &self.windows,
        )
    }

    /// Whether the ledger can charge a call recorded under these names at this
    /// timeline's prices. It charges only what the catalog answers for the
    /// recorded names or for the base of a mode's name. An alias, a sign-in's name
    /// and a plan on another provider's card have only a list value from their
    /// target.
    fn prices_charges_of(&self, provider: &str, model: &str) -> bool {
        let source = (self.source.0.as_str(), self.source.1.as_str());
        let of_base = || split_mode_name(model).is_some_and(|(base, _)| source == (provider, base));
        source == (provider, model) || (self.requested_mode.is_some() && of_base())
    }

    /// Whether the catalog has a price for the name at this instant.
    fn has_price_at(&self, at_ms: i64) -> bool {
        let row = snapshot_at(self, at_ms);
        let serves_name = |mode: &String| serves_mode(row.facts.keys(), mode);
        row.facts.values().any(is_own_price) && self.requested_mode.iter().all(serves_name)
    }
}

/// The timeline that the ledger can charge a recorded name by. One that can't be
/// followed is no such timeline: the call then keeps the refusal that it has.
fn charged_timeline(
    conn: &Connection,
    provider: &str,
    model: &str,
) -> rusqlite::Result<Option<ResolvedModel>> {
    match resolved_model(conn, provider, model) {
        Ok(resolved) => Ok(resolved.filter(|resolved| resolved.prices_charges_of(provider, model))),
        Err(MultiplierError::Store(error)) => Err(error),
        Err(_) => Ok(None),
    }
}

/// The instant of the model's first price if it counts for a call at `at_ms`.
/// `None` also while the model's timeline isn't cached yet: publishing it puts
/// the call back in the queue.
///
/// Pricing asks this for every metered call. Nearly all of them have a row at
/// their own time, and the first query finds that at the model's first rate.
pub(crate) fn first_price_for(
    conn: &Connection,
    provider: &str,
    model: &str,
    at_ms: i64,
) -> rusqlite::Result<Option<i64>> {
    let had_row: bool = conn
        .prepare_cached(
            "SELECT EXISTS (SELECT 1 FROM rate_era
             WHERE provider=?1 AND model=?2 AND fact_key>='rate.' AND fact_key<'rate/'
               AND from_ms<=?3 AND json_extract(segment,'$.state')<>'absent')",
        )?
        .query_row(params![provider, model, at_ms], |row| row.get(0))?;
    if had_row {
        return Ok(None);
    }
    Ok(charged_timeline(conn, provider, model)?
        .and_then(|timeline| timeline.first_price())
        .and_then(|first| first.instant_for(at_ms)))
}

/// Which metered calls of one recorded name to look at.
enum Look {
    /// The calls that a first price just cached can count for, and the refused
    /// ones of the last days. The catalog on this computer may have learned the
    /// model later than its record says.
    AfterPublication,
    /// Only the calls of the last days.
    Recent,
}

/// Put back in the pricing queue the metered calls of one recorded name that were
/// refused because the catalog had no row, and that have a price now. Pricing
/// appends a charge that supersedes the refusal. A call paid with plan credit
/// never takes a first price, so pricing it again would only repeat its refusal.
///
/// The partial index of metered calls by time bounds each read to a few days.
fn enqueue_name(
    conn: &Connection,
    (provider, model): (&str, &str),
    look: &Look,
    now_ms: i64,
) -> rusqlite::Result<usize> {
    let Some(timeline) = charged_timeline(conn, provider, model)? else {
        return Ok(0);
    };
    let first = timeline.first_price();
    let recent_ms = now_ms.saturating_sub(REACH_MS);
    let mut ranges = vec![(recent_ms, i64::MAX)];
    if let (Look::AfterPublication, Some(first)) = (look, &first) {
        ranges = vec![
            (first.from_ms, first.until_ms),
            (first.until_ms.max(recent_ms), i64::MAX),
        ];
    }
    let mut queued = 0;
    for (from_ms, until_ms) in ranges {
        let mut refused = conn.prepare_cached(&format!(
            "SELECT event.event_key,event.occurred_at_ms,EXISTS (
                 SELECT 1 FROM priced_charge charge
                 WHERE charge.event_key=event.event_key AND {REFUSED_WITHOUT_A_ROW_SQL})
             FROM usage_event event INDEXED BY usage_event_budget_occurred
             WHERE event.charge_basis='metered_api'
               AND event.occurred_at_ms>=?1 AND event.occurred_at_ms<?2
               AND event.provider=?3 AND event.model=?4
               AND NOT {PAID_EVENT_SQL}
               AND EXISTS (
                 SELECT 1 FROM priced_charge charge
                 WHERE charge.event_key=event.event_key
                   AND (({REFUSED_WITHOUT_A_ROW_SQL}) OR ({REFUSED_AS_ABSENT_SQL})))"
        ))?;
        let calls = refused
            .query_map(params![from_ms, until_ms, provider, model], |row| {
                Ok((
                    row.get::<_, i64>(0)?,
                    row.get::<_, i64>(1)?,
                    row.get::<_, bool>(2)?,
                ))
            })?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        for (event_key, at_ms, said_no_row) in calls {
            let priced = match first.as_ref().and_then(|first| first.instant_for(at_ms)) {
                Some(first_ms) => timeline.has_price_at(first_ms),
                None => said_no_row && timeline.has_price_at(at_ms),
            };
            if priced {
                queued += conn
                    .prepare_cached("INSERT OR IGNORE INTO pricing_pending(event_key) VALUES(?1)")?
                    .execute([event_key])?;
            }
        }
    }
    if queued != 0 {
        tracing::info!(
            target: "pricing",
            queued,
            provider,
            model,
            "calls made before the catalog had the model are priced again"
        );
    }
    Ok(queued)
}

fn now_ms() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .ok()
        .and_then(|elapsed| i64::try_from(elapsed.as_millis()).ok())
        .unwrap_or_default()
}

/// Queue the refused calls of a model whose first prices have just been cached,
/// and of every name that is priced by it.
pub(super) fn enqueue_first_priced(
    conn: &Connection,
    provider: &str,
    model: &str,
) -> Result<(), MultiplierError> {
    let names = conn
        .prepare_cached(
            "WITH RECURSIVE referring(provider,model) AS (
                 SELECT ?1,?2 UNION
                 SELECT r.provider,r.model FROM rate_model r JOIN referring t
                 ON r.reference_provider=t.provider AND r.reference_model=t.model
             ) SELECT provider,model FROM referring",
        )?
        .query_map([provider, model], |row| Ok((row.get(0)?, row.get(1)?)))?
        .collect::<rusqlite::Result<Vec<Model>>>()?;
    for (provider, model) in &names {
        enqueue_name(conn, (provider, model), &Look::AfterPublication, now_ms())?;
    }
    Ok(())
}

/// Apply the rule once to what a store already holds, at the first start of a
/// version that has it. Metered calls of the last three days go back in the
/// queue, and the hours whose list value the rule changes are valued again.
/// Afterwards publishing a timeline does both.
pub fn apply_first_prices_once(conn: &Connection, now_ms: i64) -> Result<(), MultiplierError> {
    let due = conn
        .prepare_cached(
            "UPDATE rate_cache_state SET first_prices_applied=1
             WHERE id=1 AND first_prices_applied=0",
        )?
        .execute([])?;
    if due == 0 {
        return Ok(());
    }
    let refused = conn
        .prepare(&format!(
            "SELECT DISTINCT event.provider,event.model
             FROM usage_event event INDEXED BY usage_event_budget_occurred
             WHERE event.charge_basis='metered_api' AND event.occurred_at_ms>=?1
               AND event.provider IS NOT NULL AND event.model IS NOT NULL
               AND EXISTS (
                 SELECT 1 FROM priced_charge charge
                 WHERE charge.event_key=event.event_key
                   AND (({REFUSED_WITHOUT_A_ROW_SQL}) OR ({REFUSED_AS_ABSENT_SQL})))"
        ))?
        .query_map([now_ms.saturating_sub(REACH_MS)], |row| {
            Ok((row.get(0)?, row.get(1)?))
        })?
        .collect::<rusqlite::Result<Vec<Model>>>()?;
    for (provider, model) in &refused {
        enqueue_name(conn, (provider, model), &Look::Recent, now_ms)?;
    }
    let names = conn
        .prepare("SELECT provider,model FROM rate_model")?
        .query_map([], |row| Ok((row.get(0)?, row.get(1)?)))?
        .collect::<rusqlite::Result<Vec<Model>>>()?;
    let mut hours = 0;
    for (provider, model) in names {
        // A timeline that can't be followed has no list values to correct.
        let first = match resolved_model(conn, &provider, &model) {
            Ok(resolved) => resolved.and_then(|resolved| resolved.first_price()),
            Err(MultiplierError::Store(error)) => return Err(error.into()),
            Err(_) => None,
        };
        let Some(first) = first else { continue };
        // CROSS JOIN reads only the cells of these hours.
        hours += conn
            .prepare_cached(
                "INSERT OR IGNORE INTO rate_dirty_hour(hour_number)
                 SELECT DISTINCT c.hour_number FROM summary_cell c
                 CROSS JOIN summary_value p ON p.value_id=c.provider
                 CROSS JOIN summary_value m ON m.value_id=c.model
                 WHERE c.kind=0 AND c.hour_number BETWEEN ?1 AND ?2
                   AND p.value=?3 AND m.value=?4",
            )?
            .execute(params![
                first.from_ms.div_euclid(HOUR_MS),
                (first.until_ms - 1).div_euclid(HOUR_MS),
                provider,
                model
            ])?;
    }
    if hours != 0 {
        conn.execute(
            "UPDATE rate_cache_state SET generation=generation+1 WHERE id=1",
            [],
        )?;
    }
    Ok(())
}

const HOUR_MS: i64 = 3_600_000;
