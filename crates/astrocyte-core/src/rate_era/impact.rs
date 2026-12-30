//! A new rate can affect old calls only where the dated answer differed.

use super::*;

const HOUR_MS: i64 = 3_600_000;

#[derive(Default)]
pub(super) struct Hours {
    any: Vec<(i64, i64)>,
    lifetime: Vec<(i64, i64)>,
}

#[derive(Default)]
pub(super) struct Changes {
    pub(super) hours: Hours,
    /// Inclusive millisecond bounds; adjacent intervals can share one seek.
    pub(super) rate_spans: Vec<(i64, i64)>,
}

impl Hours {
    pub(super) fn all() -> Self {
        Self {
            any: vec![(i64::MIN, i64::MAX)],
            lifetime: Vec::new(),
        }
    }
}

impl Changes {
    pub(super) fn changed(
        stored: BTreeMap<String, Vec<HistorySegment>>,
        fetched: &FetchedModel,
    ) -> Result<Self, MultiplierError> {
        // A referring name's rates come from its target. Changes to the target
        // or the mode of the name are handled as a new timeline by publication.
        if fetched.reference.is_some() {
            return Ok(Self {
                hours: Hours::all(),
                rate_spans: Vec::new(),
            });
        }
        let windows_changed =
            stored.get(TIME_WINDOWS_FACT) != fetched.segments.get(TIME_WINDOWS_FACT);
        let windows = window_definitions(&stored)?;
        let eras = |mut segments: BTreeMap<_, _>| {
            segments.remove(TIME_WINDOWS_FACT);
            segments.remove(REQUESTED_MODE_FACT);
            ResolvedModel {
                source: (fetched.provider.clone(), fetched.model.clone()),
                reference: None,
                requested_mode: None,
                windows: windows.clone(),
                segments,
            }
            .eras()
        };
        let before = eras(stored);
        let after = eras(fetched.segments.clone());
        let mut changes = Self::default();
        let (mut i, mut j) = (0, 0);
        // Both timelines cover every instant. Compare each overlapping pair
        // once, including splits, joins, and the final open interval.
        loop {
            let (left, left_end, old) = &before[i];
            let (right, right_end, new) = &after[j];
            let until = left_end.iter().chain(right_end).min().copied();
            if old.facts != new.facts || old.withheld_facts != new.withheld_facts {
                let start = *left.max(right);
                let end = until.map_or(i64::MAX, |end| end - 1);
                if refused_calls::has_own_price(new) {
                    if let Some((_, last)) = changes
                        .rate_spans
                        .last_mut()
                        .filter(|(_, last)| last.checked_add(1) == Some(start))
                    {
                        *last = end;
                    } else {
                        changes.rate_spans.push((start, end));
                    }
                }
                let span = if lifetime_only(old, new) {
                    &mut changes.hours.lifetime
                } else {
                    &mut changes.hours.any
                };
                let first = start.div_euclid(HOUR_MS);
                let last = end.div_euclid(HOUR_MS);
                // Disjoint eras can still touch or overlap after rounding to hours.
                if let Some((_, end)) = span.last_mut().filter(|(_, end)| first <= *end + 1) {
                    *end = last;
                } else {
                    span.push((first, last));
                }
            }
            if until.is_none() {
                // A window definition carries its own calendar. It can change
                // list values without changing where the catalog has rate rows.
                if windows_changed {
                    changes.hours = Hours::all();
                }
                return Ok(changes);
            }
            i += usize::from(*left_end == until);
            j += usize::from(*right_end == until);
        }
    }
}

impl Hours {
    pub(super) fn queue(
        &self,
        conn: &Connection,
        provider: &str,
        model: &str,
    ) -> Result<usize, MultiplierError> {
        // Resolve names to dictionary IDs once, before looking at quantities.
        // Keep the hour bounds on the leading columns of the summary index.
        // A fresh summary records each measurement's unit, including unknown
        // quantities. Never use an old or unfinished summary to prove absence.
        let mut queued = 0;
        for (&(start, end), lifetime) in self
            .any
            .iter()
            .map(|span| (span, false))
            .chain(self.lifetime.iter().map(|span| (span, true)))
        {
            queued += conn.prepare_cached(
            "WITH RECURSIVE referring(provider,model) AS (
                 SELECT ?1,?2 UNION
                 SELECT r.provider,r.model FROM rate_model r JOIN referring t
                 ON r.reference_provider=t.provider AND r.reference_model=t.model
             ) INSERT OR IGNORE INTO rate_dirty_hour(hour_number)
             SELECT DISTINCT c.hour_number FROM summary_cell c
             WHERE c.kind=0 AND c.hour_number BETWEEN ?3 AND ?4
               AND (c.provider,c.model) IN (
                    SELECT p.value_id,m.value_id FROM referring r
                    JOIN summary_value p ON p.value=r.provider
                    JOIN summary_value m ON m.value=r.model)
               AND (NOT ?5 OR
                    NOT EXISTS (SELECT 1 FROM summary_hour h
                        WHERE h.kind=0 AND h.hour_number=c.hour_number
                          AND h.built_revision=h.revision AND h.format_version=?6)
                    OR EXISTS (SELECT 1 FROM summary_dirty_hour d
                        WHERE d.kind=0 AND d.hour_number=c.hour_number)
                    OR EXISTS (SELECT 1 FROM summary_quantity q
                        WHERE q.cell_id=c.cell_id
                          AND q.role=(SELECT value_id FROM summary_value WHERE value='cache_write')
                          AND q.unit IN (SELECT value_id FROM summary_value WHERE value GLOB 'token_cache_*')))",
            )?.execute(params![provider, model, start, end, lifetime, crate::report::hourly::FORMAT])?;
        }
        Ok(queued)
    }
}

/// A lifetime rate can also introduce a mode, add a prompt threshold, or
/// make the entire model unreadable. Restrict the search to lifetime writes
/// only when all other selection rules are provably unchanged.
fn lifetime_only(old: &CatalogSnapshot, new: &CatalogSnapshot) -> bool {
    let (ModelResolution::Rates(mut before), ModelResolution::Rates(mut after)) =
        (resolution(old), resolution(new))
    else {
        return false;
    };
    for (a, b) in [(old, new), (new, old)] {
        for key in a.facts.keys().chain(a.withheld_facts.keys()) {
            if a.facts.get(key) == b.facts.get(key)
                && a.withheld_facts.get(key) == b.withheld_facts.get(key)
            {
                continue;
            }
            let Ok(rate) = parse_rate_key(key) else {
                return false;
            };
            if rate.role != "cache_write"
                || !rate.has_only_known_token_selectors()
                || !rate.selectors.contains_key("ttl")
            {
                return false;
            }
            // A conditional tier can redirect even a plain write. An existing
            // unconditional tier for this role already selects that threshold.
            if let Some(threshold) = rate.selectors.get("above_context") {
                if !threshold.parse().is_ok_and(|n: u64| {
                    before
                        .tiers
                        .get(&n)
                        .is_some_and(|roles| roles.contains_key(rate.role))
                }) {
                    return false;
                }
            }
            let exact = crate::catalog_client::token_rate_key(rate.role, &rate.selectors);
            before.conditional.remove(&exact);
            after.conditional.remove(&exact);
        }
    }
    before == after
}
