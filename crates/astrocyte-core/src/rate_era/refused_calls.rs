//! Queue calls whose earlier dated catalog read had no row.

use super::*;
use fusiform_protocol::RateValue;

/// A served rate can itself state no coverage. It has catalog evidence and is
/// not the same as a reply without any row.
const REFUSED_WITHOUT_A_ROW_SQL: &str = "charge.outcome='unpriced'
    AND charge.unpriced_reason='no_catalog_coverage' AND charge.catalog_entry IS NULL";

/// An empty reply and a served row missing that rate had the same evidence in
/// v0.1.0. Only heads written before the distinction can match this predicate.
const REFUSED_AS_ABSENT_SQL: &str = "charge.outcome='unpriced'
    AND charge.unpriced_reason='no_rate'
    AND charge.charge_key <= (SELECT legacy_absent_through_charge_key FROM rate_cache_state WHERE id=1)
    AND json_extract(charge.catalog_entry,'$.state')='absent'";

impl ResolvedModel {
    /// Aliases, sign-in names and API twins can use their target for list value
    /// only. The ledger can charge the recorded name or the base of its mode.
    fn prices_charges_of(&self, provider: &str, model: &str) -> bool {
        let source = (self.source.0.as_str(), self.source.1.as_str());
        let of_base = || split_mode_name(model).is_some_and(|(base, _)| source == (provider, base));
        source == (provider, model) || (self.requested_mode.is_some() && of_base())
    }

    fn serves_name_at(&self, row: &CatalogSnapshot) -> bool {
        self.requested_mode
            .iter()
            .all(|mode| serves_mode(row.facts.keys(), mode))
    }

    fn has_row_at(&self, at_ms: i64) -> bool {
        // History can report no coverage explicitly as well as by an absent
        // segment. Other history refusals are statements about a served row.
        self.segments.values().flatten().any(|era| {
            era.from_ms <= at_ms
                && era.until_ms.is_none_or(|until| at_ms < until)
                && match era.state {
                    HistoryState::Value => true,
                    HistoryState::Refused => era.reason != Some(HistoryRefusalReason::NoCoverage),
                    HistoryState::Absent => false,
                }
        }) && (self.requested_mode.is_none() || self.serves_name_at(&snapshot_at(self, at_ms)))
    }

    fn has_price_at(&self, at_ms: i64) -> bool {
        let row = snapshot_at(self, at_ms);
        self.serves_name_at(&row) && has_own_price(&row)
    }
}

pub(super) fn has_own_price(row: &CatalogSnapshot) -> bool {
    row.facts.values().any(|rate| {
        matches!(
            serde_json::from_value(rate.clone()),
            Ok(RateValue::Priced {
                inherited_from: None,
                ..
            })
        )
    })
}

/// A timeline that cannot be followed leaves the refusal as it stands.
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

pub(crate) fn has_dated_price(
    conn: &Connection,
    provider: &str,
    model: &str,
    at_ms: i64,
) -> rusqlite::Result<bool> {
    Ok(charged_timeline(conn, provider, model)?
        .is_some_and(|timeline| timeline.has_price_at(at_ms)))
}

pub(super) struct RefusedCall {
    event_key: i64,
    at_ms: i64,
    name: Model,
    legacy_only: bool,
}

/// The time seek covers only dated metered calls. For each of those, look for a
/// current head through the charge's event and supersession indexes, but only
/// if the call used one of the model names affected by the publication.
fn refused_in_span(
    conn: &Connection,
    (start, end): (i64, i64),
    names: &BTreeSet<Model>,
) -> rusqlite::Result<Vec<RefusedCall>> {
    if names.is_empty() {
        return Ok(Vec::new());
    }
    let current =
        "NOT EXISTS (SELECT 1 FROM priced_charge child WHERE child.supersedes=charge.charge_key)";
    let mut statement = conn.prepare_cached(&format!(
        "SELECT event.event_key,event.occurred_at_ms,event.provider,event.model,NOT EXISTS (
             SELECT 1 FROM priced_charge charge
             WHERE charge.event_key=event.event_key AND ({REFUSED_WITHOUT_A_ROW_SQL}) AND {current})
         FROM usage_event event INDEXED BY usage_event_budget_occurred
         WHERE event.charge_basis='metered_api' AND event.occurred_at_ms BETWEEN ?1 AND ?2
           AND (event.provider,event.model) IN (
                SELECT value->>0,value->>1 FROM json_each(?3))
           AND EXISTS (
                SELECT 1 FROM priced_charge charge WHERE charge.event_key=event.event_key
                  AND (({REFUSED_WITHOUT_A_ROW_SQL}) OR ({REFUSED_AS_ABSENT_SQL})) AND {current})"
    ))?;
    let names = serde_json::json!(names).to_string();
    let rows = statement.query_map(params![start, end, names], |row| {
        Ok(RefusedCall {
            event_key: row.get(0)?,
            at_ms: row.get(1)?,
            name: (row.get(2)?, row.get(3)?),
            legacy_only: row.get(4)?,
        })
    })?;
    rows.collect()
}

fn calling_names(
    conn: &Connection,
    roots: &str,
    values: impl rusqlite::Params,
) -> rusqlite::Result<BTreeSet<Model>> {
    conn.prepare_cached(&format!(
        "WITH RECURSIVE referring(provider,model) AS (
             {roots} UNION
             SELECT r.provider,r.model FROM rate_model r JOIN referring t
             ON r.reference_provider=t.provider AND r.reference_model=t.model
         ) SELECT provider,model FROM referring"
    ))?
    .query_map(values, |row| Ok((row.get(0)?, row.get(1)?)))?
    .collect()
}

fn timeline_for<'a>(
    conn: &Connection,
    timelines: &'a mut BTreeMap<Model, Option<ResolvedModel>>,
    name: &Model,
) -> rusqlite::Result<Option<&'a ResolvedModel>> {
    let timeline = match timelines.entry(name.clone()) {
        std::collections::btree_map::Entry::Occupied(entry) => entry.into_mut(),
        std::collections::btree_map::Entry::Vacant(entry) => {
            entry.insert(charged_timeline(conn, &name.0, &name.1)?)
        }
    };
    Ok(timeline.as_ref())
}

/// Capture the old answer for ambiguous heads before replacing the timeline.
/// A known row lacking the requested rate is not a no-row refusal.
pub(super) fn for_publication(
    conn: &Connection,
    (provider, model): (&str, &str),
    spans: &[(i64, i64)],
) -> rusqlite::Result<Vec<RefusedCall>> {
    if spans.is_empty() {
        return Ok(Vec::new());
    }
    let names = calling_names(conn, "SELECT ?1,?2", [provider, model])?;
    let mut before = BTreeMap::new();
    let mut candidates = Vec::new();
    for &span in spans {
        for call in refused_in_span(conn, span, &names)? {
            if !call.legacy_only
                || !timeline_for(conn, &mut before, &call.name)?
                    .is_some_and(|timeline| timeline.has_row_at(call.at_ms))
            {
                candidates.push(call);
            }
        }
    }
    Ok(candidates)
}

pub(super) fn enqueue(conn: &Connection, candidates: Vec<RefusedCall>) -> rusqlite::Result<()> {
    let mut timelines = BTreeMap::new();
    for call in candidates {
        if timeline_for(conn, &mut timelines, &call.name)?
            .is_some_and(|timeline| timeline.has_price_at(call.at_ms))
        {
            conn.prepare_cached("INSERT OR IGNORE INTO pricing_pending(event_key) VALUES(?1)")?
                .execute([call.event_key])?;
        }
    }
    Ok(())
}

/// Under the writer's transaction, handle all newly available timelines in
/// one seek over metered calls. Models without a read wait for publication.
/// Markers survive a restart until the pass that queues the refused calls.
pub fn retry_refused_calls_if_due(conn: &Connection) -> Result<(), MultiplierError> {
    let names = calling_names(
        conn,
        "SELECT provider,model FROM rate_model WHERE refused_calls_due=1 AND catalog_version IS NOT NULL",
        [],
    )?;
    if !names.is_empty() {
        let candidates = refused_in_span(conn, (i64::MIN, i64::MAX), &names)?;
        enqueue(conn, candidates)?;
        conn.execute(
            "UPDATE rate_model SET refused_calls_due=0 WHERE refused_calls_due=1 AND catalog_version IS NOT NULL",
            [],
        )?;
    }
    Ok(())
}
