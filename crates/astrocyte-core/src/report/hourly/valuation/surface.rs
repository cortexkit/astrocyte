//! Additive spend-report valuations from hourly caches and bounded hour reductions.
use super::*;
use crate::money::round_nano_num;
use crate::report::allowances::Billing;
use fees::{day_span, Allocation, DayMember, DayWeights, FeeDays, PoolDay, Weights, DAY_MS};
use fleet::{ExactListValue, FeeSpan, ReportPart, ShareRow, ShareTotal};

pub(crate) mod attribution_report;
mod credits;
pub(in crate::report) mod range;

fn decode<T: serde::de::DeserializeOwned>(value: &str) -> Result<T, ReportError> {
    serde_json::from_str(value).map_err(|_| ReportError::Integrity("invalid valuation payload"))
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize)]
pub struct ListValue {
    pub currency: &'static str,
    pub nanos: i64,
    pub unvalued: Unvalued,
    pub not_yet_valued_hours: usize,
    #[serde(skip_serializing_if = "is_zero")]
    pub base_rate_tier_untested_tokens: i64,
}
fn is_zero(value: &i64) -> bool {
    *value == 0
}
#[derive(Debug, Clone, Default, PartialEq, Serialize)]
pub struct RowValuation {
    pub list_value: ListValue,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub deduced: Option<fees::Deduced>,
}
#[derive(Debug, Clone, Default, PartialEq, Serialize)]
pub struct TotalValuation {
    #[serde(flatten)]
    pub row: RowValuation,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub deduced_unspread_nanos: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub deduced_non_usd_plans: Option<usize>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub deduced_conflict_plans: Option<usize>,
}
#[derive(Default)]
struct Accumulator {
    spend: SpendBucket,
    numerator: i128,
    unvalued: Unvalued,
    pending: BTreeSet<i64>,
    unfetched: bool,
    base_tokens: i64,
    weights: Weights,
}
impl Accumulator {
    fn exact_list_value(&self) -> ExactListValue {
        ExactListValue {
            numerator: self.numerator,
            unvalued: self.unvalued.clone(),
            not_yet_valued_hours: self.pending.len(),
            base_rate_tier_untested_tokens: self.base_tokens,
            ..Default::default()
        }
    }

    fn value(
        &self,
        allocation: &Allocation,
        currency: Option<&str>,
        recorded: i64,
    ) -> Result<RowValuation, ReportError> {
        let (share, pending) = allocation.row(&self.weights)?;
        Ok(RowValuation {
            list_value: ListValue {
                currency: "USD",
                nanos: round_nano_num(self.numerator).map_err(|_| ReportError::Arithmetic)?,
                unvalued: self.unvalued.clone(),
                not_yet_valued_hours: self.pending.len(),
                base_rate_tier_untested_tokens: self.base_tokens,
            },
            deduced: share.deduced(currency.unwrap_or_default(), recorded, pending.len())?,
        })
    }
    fn observe(
        &mut self,
        cell: &ValuedCell,
        hour: Hour,
        pending: bool,
        member: PlanMember,
        key: &Key,
    ) -> Result<(), ReportError> {
        self.spend.population.merge(&cell.recorded.cell)?;
        sum(&mut self.spend.total, cell.recorded.cell.total)?;
        if key.0[Grouping::ChargeBasis as usize].as_deref() == Some("metered_api") {
            sum(&mut self.spend.metered, cell.recorded.cell.total)?;
        }
        for ((unit, role, exponent), quantity) in &cell.recorded.quantities {
            self.spend.quantities.observe(
                role,
                unit,
                if quantity.stated_observations == 0 {
                    None
                } else {
                    Some((quantity.units, *exponent))
                },
                quantity
                    .observations
                    .checked_sub(quantity.stated_observations)
                    .ok_or(ReportError::Arithmetic)?,
            )?;
        }
        if pending {
            self.pending.insert(hour.number);
        } else {
            sum(&mut self.numerator, cell.numerator)?;
            merge_unvalued(&mut self.unvalued, &cell.unvalued)?;
            self.base_tokens = checked_add(
                self.base_tokens,
                cell.recorded.base_rate_tier_untested_tokens,
            )?;
        }
        self.weights.checked_add(
            DayMember {
                day_start_ms: day_start(interval(hour)?.0),
                member,
            },
            if pending { 0 } else { cell.numerator },
        )
    }
}

fn value_row(
    row: &mut SpendRow,
    acc: &Accumulator,
    allocation: &Allocation,
) -> Result<(), ReportError> {
    // Covered usage can have no recorded currency but still earns a USD fee
    // share. Keep the recorded currency and the separate currency totals intact.
    let currency = row.currency.as_deref().unwrap_or("USD");
    row.valuation = acc.value(allocation, Some(currency), row.total_nanos)?;
    Ok(())
}
fn day_start(at: i64) -> i64 {
    at.div_euclid(DAY_MS) * DAY_MS
}
fn usd_total_deduced(
    allocation: &Allocation,
    totals: &BTreeMap<Option<String>, Accumulator>,
    recorded: i64,
) -> Result<Option<fees::Deduced>, ReportError> {
    // The fee follows the plan's currency, not the currency of its matching calls.
    let mut weights = Weights::default();
    for total in totals.values() {
        for (member, weight) in &total.weights.0 {
            weights.checked_add(member.clone(), *weight)?;
        }
    }
    let (share, pending) = allocation.row(&weights)?;
    share.deduced("USD", recorded, pending.len())
}

fn is_plan(dimension: &Grouping) -> bool {
    matches!(dimension, Grouping::Plan | Grouping::PlanAccount)
}
fn dimension(key: &Key, member: &PlanMember, dimension: Grouping) -> Option<String> {
    match dimension {
        Grouping::Plan => Some(member.plan.clone()),
        Grouping::PlanAccount => member.plan_account.clone(),
        _ => key.0[dimension as usize].clone(),
    }
}
pub(in crate::report) fn matches_plan(request: &ReportRequest, member: &PlanMember) -> bool {
    [
        ("plan", Some(&member.plan)),
        ("plan_account", member.plan_account.as_ref()),
    ]
    .into_iter()
    .all(|(name, value)| {
        request
            .filters
            .get(name)
            .is_none_or(|allowed| allowed.iter().any(|entry| entry.as_ref() == value))
    })
}

pub(in crate::report) fn only_plan_filters(request: &ReportRequest) -> bool {
    request
        .filters
        .keys()
        .all(|name| matches!(name.as_str(), "plan" | "plan_account"))
}
fn selects(parsed: &ParsedReport, key: &Key, member: &PlanMember) -> bool {
    parsed
        .filters
        .iter()
        .all(|(d, values)| values.contains(&dimension(key, member, *d)))
}
fn bucket(
    parsed: &ParsedReport,
    at: i64,
    key: &Key,
    member: &PlanMember,
) -> Result<BucketKey, ReportError> {
    let (start_ms, end_ms) = analytics::bounds(at, parsed.timezone, parsed.grain)?;
    Ok(BucketKey {
        start_ms,
        end_ms,
        currency: key.1.clone(),
        grouping: parsed
            .grouping
            .iter()
            .map(|d| (d.name().into(), dimension(key, member, *d)))
            .collect(),
    })
}
pub(super) fn valuation_cache_current(conn: &Connection) -> Result<bool, ReportError> {
    Ok(conn.query_row(
        "SELECT config=?1 FROM valuation_state WHERE id=1",
        [VALUATION_FORMAT],
        |row| row.get(0),
    )?)
}
pub(super) fn stored_cells(conn: &Connection, hour: Hour) -> Result<Cells, ReportError> {
    let mut stmt = conn.prepare("SELECT summary_key,plan,plan_account,plan_record,recorded,list_numerator,unvalued FROM valuation_cell WHERE kind=?1 AND hour_number=?2")?;
    let mut rows = stmt.query(params![hour.kind, hour.number])?;
    let mut cells = Cells::new();
    while let Some(row) = rows.next()? {
        cells.insert(
            (
                decode(&row.get::<_, String>(0)?)?,
                PlanMember {
                    plan: row.get(1)?,
                    plan_account: row.get(2)?,
                    record: row
                        .get::<_, Option<String>>(3)?
                        .map(|s| decode(&s))
                        .transpose()?,
                },
            ),
            ValuedCell {
                recorded: decode(&row.get::<_, String>(4)?)?,
                numerator: parse_exact(row.get(5)?)?,
                unvalued: decode(&row.get::<_, String>(6)?)?,
            },
        );
    }
    Ok(cells)
}
/// Summary cells standing in for an hour that isn't valued yet. They take the
/// keys valuation would give them, so the same plan fees are reported as pending
/// whether or not the summary recorded the payer of an account's calls.
pub(super) fn pending_cells(data: Data) -> Result<Cells, ReportError> {
    let data = data.without_account_payers()?;
    let mut cells = Cells::new();
    for (key, cell) in data.cells {
        cells
            .entry((key, PlanMember::non_pool("pending")))
            .or_default()
            .recorded
            .cell = cell;
    }
    for ((key, quantity_key), quantity) in data.quantities {
        cells
            .entry((key, PlanMember::non_pool("pending")))
            .or_default()
            .recorded
            .quantities
            .push((quantity_key, quantity));
    }
    Ok(cells)
}
pub(super) fn live(
    conn: &Connection,
    filter: &str,
    book: &PlanBook,
) -> Result<(Cells, bool), ReportError> {
    let mut cells = Cells::new();
    let (_, fetched) = reduce_with_book(conn, filter, book, &mut cells)?;
    Ok((cells, fetched))
}

pub(super) fn summary_members(
    book: &PlanBook,
    key: &Key,
    hour: Hour,
    record_starts: &BTreeSet<i64>,
) -> Result<BTreeSet<PlanMember>, ReportError> {
    let (from, to) = interval(hour)?;
    let provider = key.0[Grouping::Provider as usize]
        .as_deref()
        .unwrap_or_default();
    let basis = key.0[Grouping::ChargeBasis as usize]
        .as_deref()
        .unwrap_or_default();
    let account = key.0[Grouping::Account as usize].as_deref();
    let instants = [from, to]
        .into_iter()
        .chain(record_starts.range(from..=to).copied());
    let mut members: BTreeSet<_> = instants
        .map(|at| plan_member(book, provider, basis, account, key.2.as_deref(), Some(at)))
        .collect();
    if key.2.is_none() && basis != "metered_api" {
        // These cells never name the payer of an account's calls. Defer
        // candidate fees until valuation reads the exact payer, unless an
        // exact hand plan already covers the whole cell.
        members.extend(
            book.possible_credentials(provider, from, to, account)
                .chain(book.possible_hand_plans(provider, from, to, account))
                .map(plans::PlanRecord::member),
        );
    }
    Ok(members)
}
pub(super) fn add_pending(day: &mut DayWeights, at: i64, member: &PlanMember) {
    if member.record.is_some() {
        day.not_current.insert(PoolDay {
            day_start_ms: day_start(at),
            pool: member.plan.clone(),
        });
    }
}
fn row_key(row: &SpendRow, grouping: &[String]) -> BucketKey {
    BucketKey {
        start_ms: row.bucket_start_ms,
        end_ms: row.bucket_end_ms,
        currency: row.currency.clone(),
        grouping: grouping
            .iter()
            .map(|name| (name.clone(), row.grouping[name].clone()))
            .collect(),
    }
}
fn render_row(key: BucketKey, accumulator: &Accumulator) -> Result<SpendRow, ReportError> {
    let cell = &accumulator.spend.population;
    Ok(SpendRow {
        valuation: Default::default(),
        usage: accumulator.spend.quantities.render()?,
        quantities: accumulator.spend.quantities.clone(),
        bucket_start_ms: key.start_ms,
        bucket_end_ms: key.end_ms,
        grouping: key.grouping.into_iter().collect(),
        currency: key.currency,
        total_nanos: i64::try_from(accumulator.spend.total).map_err(|_| ReportError::Arithmetic)?,
        metered_nanos: i64::try_from(accumulator.spend.metered)
            .map_err(|_| ReportError::Arithmetic)?,
        events_total: cell.events,
        events_priced: cell.priced,
        events_unpriced: cell
            .events
            .checked_sub(cell.priced)
            .ok_or(ReportError::Arithmetic)?,
        cost_sample_n: cell.priced,
        zero_measurement_events: cell.zero_measurements,
        measurements_total: cell.measurements,
        unpriced_events_by_reason: cell.reasons.clone(),
        unpriced_measurements_by_reason: cell.declines.clone(),
    })
}
pub(in crate::report) fn empty_total(currency: Option<String>) -> SpendTotal {
    SpendTotal {
        allowance_credit: None,
        valuation: Default::default(),
        usage: Default::default(),
        currency,
        total_nanos: 0,
        metered_nanos: 0,
        events_total: 0,
        events_priced: 0,
        events_unpriced: 0,
        cost_sample_n: 0,
        zero_measurement_events: 0,
    }
}
fn recorded_totals(rows: &[SpendRow]) -> Result<Vec<SpendTotal>, ReportError> {
    let mut totals: BTreeMap<Option<String>, (SpendTotal, Quantities)> = BTreeMap::new();
    for row in rows {
        let (total, quantities) = totals
            .entry(row.currency.clone())
            .or_insert_with(|| (empty_total(row.currency.clone()), Quantities::default()));
        quantities.merge(&row.quantities)?;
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
    }
    totals
        .into_values()
        .map(|(mut total, quantities)| {
            total.usage = quantities.render()?;
            Ok(total)
        })
        .collect()
}

// When an owner changes, its breakdown reads the calls again. If a catalog
// refresh has withdrawn a rate needed for that read, neither report can use
// yesterday's fee weights. Only check the models of hours needing a new split.
pub(super) const HOUR_STATES: &str = "WITH RECURSIVE unread(provider,model) AS (
    SELECT provider,model FROM rate_model WHERE catalog_version IS NULL
    UNION
    SELECT r.provider,r.model FROM unread u JOIN rate_model r
      ON r.reference_provider=u.provider AND r.reference_model=u.model
)
SELECT s.hour_number,s.revision,s.built_revision,s.format_version,
    EXISTS(SELECT 1 FROM summary_dirty_hour d WHERE d.kind=s.kind AND d.hour_number=s.hour_number),
    CASE WHEN v.state='built' AND v.config_generation=g.config_generation
        AND NOT EXISTS(SELECT 1 FROM rate_dirty_hour d WHERE d.hour_number=s.hour_number)
    THEN CASE
        WHEN a.summary_revision=s.revision AND a.summary_attribution_revision=a.revision
         AND a.valuation_revision=v.revision AND a.valuation_attribution_revision=a.revision THEN 1
        WHEN NOT EXISTS(SELECT 1 FROM rate_model WHERE catalog_version IS NULL) THEN 1
        ELSE NOT EXISTS(
            SELECT 1 FROM summary_cell c WHERE c.kind=0 AND c.hour_number=s.hour_number
              AND (c.provider,c.model) IN (
                 SELECT p.value_id,m.value_id FROM unread u
                 JOIN summary_value p ON p.value=u.provider JOIN summary_value m ON m.value=u.model))
    END ELSE 0 END,
    s.events_total,
    a.summary_revision=s.revision AND a.summary_attribution_revision=a.revision
      AND a.valuation_revision=v.revision AND a.valuation_attribution_revision=a.revision,
    v.state='not_yet_valued' AND v.config_generation=g.config_generation
      AND NOT EXISTS(SELECT 1 FROM rate_dirty_hour d WHERE d.hour_number=s.hour_number)
FROM summary_hour s LEFT JOIN valuation_hour v USING(kind,hour_number)
LEFT JOIN attribution_hour a USING(kind,hour_number) CROSS JOIN valuation_state g WHERE s.kind=0";

pub(crate) fn report(
    conn: &Connection,
    request: &ReportRequest,
    now_ms: i64,
    fold_range: bool,
    billing: &Billing,
) -> Result<SpendReport, ReportError> {
    read(conn, request, now_ms, billing)?.finish(request, now_ms, fold_range)
}

pub(in crate::report) struct ReportRead {
    report: SpendReport,
    buckets: BTreeMap<BucketKey, Accumulator>,
    totals: BTreeMap<Option<String>, Accumulator>,
    day: DayWeights,
    plans: PlanBook,
    fees: FeeDays,
    range: Option<(i64, i64)>,
}

impl ReportRead {
    pub(in crate::report) fn into_part(
        self,
        conn: &Connection,
        request: &ReportRequest,
    ) -> Result<ReportPart, ReportError> {
        let Self {
            report,
            buckets,
            totals,
            day,
            plans,
            fees,
            range,
        } = self;
        let empty = Accumulator::default();
        let rows = report
            .rows
            .iter()
            .map(|row| {
                let acc = buckets
                    .get(&row_key(row, &request.grouping))
                    .unwrap_or(&empty);
                ShareRow::new(row, acc.exact_list_value(), &acc.weights, !acc.unfetched)
            })
            .collect();
        let totals = report
            .totals
            .iter()
            .map(|total| {
                let acc = totals.get(&total.currency).unwrap_or(&empty);
                ShareTotal::new(total, acc.exact_list_value())
            })
            .collect();
        let span = day_span(fees.start_ms, fees.end_ms)?;
        let records = plans.fleet_records().filter(|entry| {
            let record = &entry.record;
            range.is_none()
                || record.id.ledger == PlanLedger::Account
                || span.is_some_and(|(start, end)| {
                    record.id.effective_from_ms < end
                        && record.until_ms.is_none_or(|until| {
                            until > start && until > record.id.effective_from_ms
                        })
                })
        });
        // Summary freshness is independent of the selected range and rate cache.
        let current: Option<i64> = conn.query_row(
            "SELECT MAX(hour_number) FROM summary_hour s WHERE kind=0 AND built_revision=revision AND format_version=?1 AND NOT EXISTS(SELECT 1 FROM summary_dirty_hour d WHERE d.kind=s.kind AND d.hour_number=s.hour_number)",
            [FORMAT],
            |r| r.get(0),
        )?;
        let data_through_ms = current
            .map(|hour| {
                hour.checked_add(1)
                    .and_then(|end| end.checked_mul(HOUR_MS))
                    .ok_or(ReportError::Calendar)
            })
            .transpose()?;
        Ok(ReportPart::new(
            report,
            rows,
            totals,
            span.map(|_| FeeSpan {
                start_ms: fees.start_ms,
                end_ms: fees.end_ms,
            }),
            records,
            day,
            data_through_ms,
        ))
    }
}

pub(in crate::report) fn read(
    conn: &Connection,
    request: &ReportRequest,
    now_ms: i64,
    billing: &Billing,
) -> Result<ReportRead, ReportError> {
    let parsed = ParsedReport::new(request)?;
    let plan_filter = parsed.filters.iter().any(|(d, _)| is_plan(d));
    let plan_request = parsed.grouping.iter().any(is_plan) || plan_filter;
    let mut recorded_request = request.clone();
    recorded_request
        .grouping
        .retain(|name| name != "plan" && name != "plan_account");
    recorded_request
        .filters
        .retain(|name, _| name != "plan" && name != "plan_account");
    let mut report = recorded_spend_report(conn, &recorded_request, now_ms)?;
    let cache_current = valuation_cache_current(conn)?;
    let (from, to) = if let Some(range) = parsed.range {
        range
    } else {
        let first: Option<i64> = conn.query_row(
            "SELECT MIN(hour_number) FROM summary_hour WHERE kind=0",
            [],
            |r| r.get(0),
        )?;
        let first = first
            .map(|h| h.checked_mul(HOUR_MS).ok_or(ReportError::Calendar))
            .transpose()?
            .unwrap_or(now_ms);
        let end = analytics::bounds(now_ms, parsed.timezone, parsed.grain)?.1;
        (
            analytics::bounds(first, parsed.timezone, parsed.grain)?
                .0
                .min(end),
            end,
        )
    };
    let plans = PlanBook::load(conn)?;
    let book = FeeDays::from_book(&plans, from, to)?;
    let record_starts = book
        .days
        .iter()
        .filter_map(|fee| fee.key.member.record.as_ref().map(|r| r.effective_from_ms))
        .collect::<BTreeSet<_>>();
    let mut day = DayWeights::default();
    let mut buckets: BTreeMap<BucketKey, Accumulator> = BTreeMap::new();
    let mut totals: BTreeMap<Option<String>, Accumulator> = BTreeMap::new();
    let mut credits = credits::Credits::default();
    let mut dictionary = Values::new(conn);
    // Keep the bounded predicate separate so SQLite can seek by hour as well as kind.
    let (predicate, bounds) = if parsed.range.is_some() {
        (
            " AND s.hour_number BETWEEN ?1 AND ?2",
            Some([
                day_start(from).div_euclid(HOUR_MS),
                (to - 1).div_euclid(DAY_MS) * 24 + 23,
            ]),
        )
    } else {
        ("", None)
    };
    let mut stmt =
        conn.prepare_cached(&format!("{HOUR_STATES}{predicate} ORDER BY s.hour_number"))?;
    let mut hours = stmt.query(rusqlite::params_from_iter(bounds.into_iter().flatten()))?;
    while let Some(row) = hours.next()? {
        let hour = Hour {
            kind: 0,
            number: row.get(0)?,
        };
        let (start, last) = interval(hour)?;
        let end = last.checked_add(1).ok_or(ReportError::Calendar)?;
        let summary_clean = eligible(row.get(1)?, row.get(2)?, row.get(3)?, row.get(4)?);
        let current =
            cache_current && summary_clean && row.get::<_, Option<bool>>(5)?.unwrap_or(false);
        let (cells, fetched) = if current {
            (stored_cells(conn, hour)?, true)
        } else if !summary_clean {
            live(conn, &hour.filter(), &plans)?
        } else {
            (
                pending_cells(stored_recorded(conn, hour, &mut dictionary)?.0)?,
                false,
            )
        };
        let pending = !fetched;
        let in_fee_window = start >= day_start(from)
            && start
                < to.checked_add(DAY_MS - 1)
                    .ok_or(ReportError::Calendar)?
                    .div_euclid(DAY_MS)
                    * DAY_MS;
        let mut inferred: BTreeMap<Key, BTreeSet<PlanMember>> = BTreeMap::new();
        for ((key, member), cell) in &cells {
            let members = if member.plan == "pending" {
                summary_members(&plans, key, hour, &record_starts)?
            } else {
                BTreeSet::from([member.clone()])
            };
            if in_fee_window {
                for member in &members {
                    if current {
                        day.weights.checked_add(
                            DayMember {
                                day_start_ms: day_start(start),
                                member: member.clone(),
                            },
                            cell.numerator,
                        )?;
                    } else {
                        add_pending(&mut day, start, member);
                    }
                }
            }
            inferred.entry(key.clone()).or_default().extend(members);
        }
        let mut at = start;
        while at < end {
            let bounds = analytics::bounds(at, parsed.timezone, parsed.grain)?;
            let until = end.min(bounds.1);
            let in_report = parsed.range.is_none_or(|(from, to)| at >= from && at < to);
            if in_report {
                // Only a calendar seam needs a finer read than the hourly payload.
                let split;
                let selected = if at == start && until == end {
                    &cells
                } else {
                    let filter = format!("occurred_at_ms>={at} AND occurred_at_ms<{until}");
                    split = if pending && summary_clean {
                        let mut data = Data::default();
                        data.observe(conn, &filter)?;
                        pending_cells(data)?
                    } else {
                        live(conn, &filter, &plans)?.0
                    };
                    &split
                };
                credits.ordinary(conn, &parsed, (at, until), billing, selected, pending)?;
                for ((key, member), cell) in selected {
                    let display = if pending {
                        PlanMember::non_pool("pending")
                    } else {
                        member.clone()
                    };
                    if !selects(&parsed, key, &display) {
                        continue;
                    }
                    let accumulator = buckets
                        .entry(bucket(&parsed, at, key, &display)?)
                        .or_default();
                    let total = totals.entry(key.1.clone()).or_default();
                    for acc in [accumulator, total] {
                        acc.observe(cell, hour, pending, member.clone(), key)?;
                        acc.unfetched |= !fetched;
                        if pending {
                            for member in inferred.get(key).into_iter().flatten() {
                                acc.weights.checked_add(
                                    DayMember {
                                        day_start_ms: day_start(start),
                                        member: member.clone(),
                                    },
                                    0,
                                )?;
                            }
                        }
                    }
                }
            }
            at = until;
        }
    }
    if plan_request {
        report.rows = buckets
            .iter()
            .map(|(key, acc)| render_row(key.clone(), acc))
            .collect::<Result<_, _>>()?;
        report.totals = recorded_totals(&report.rows)?;
    }
    if plan_filter {
        let mut population = Cell::default();
        for total in totals.values() {
            population.merge(&total.spend.population)?;
        }
        // Plan membership needs an event time. Undated events can be disclosed
        // when grouping alone, but cannot satisfy an explicit plan filter.
        report.undated = UndatedCoverage {
            events_undated: 0,
            events_report_total: population.events,
            reasons: BTreeMap::new(),
        };
        report.rate_staleness = population.staleness(now_ms);
    }
    credits.apply(&mut report, &request.grouping)?;
    Ok(ReportRead {
        report,
        buckets,
        totals,
        day,
        plans,
        fees: book,
        range: parsed.range,
    })
}

impl ReportRead {
    fn finish(
        self,
        request: &ReportRequest,
        now_ms: i64,
        fold_range: bool,
    ) -> Result<SpendReport, ReportError> {
        let Self {
            mut report,
            buckets,
            totals,
            day,
            fees: book,
            range,
            ..
        } = self;
        let matches_plan = |member: &PlanMember| matches_plan(request, member);
        let allocation = book.allocate(&day, now_ms)?;
        let empty = Accumulator::default();
        for row in &mut report.rows {
            let acc = buckets
                .get(&row_key(row, &request.grouping))
                .unwrap_or(&empty);
            value_row(row, acc, &allocation)?;
        }
        if !report
            .totals
            .iter()
            .any(|t| t.currency.as_deref() == Some("USD"))
            && book
                .days
                .iter()
                .any(|d| matches_plan(&d.key.member) && d.fee != fees::Fraction::default())
        {
            report.totals.push(empty_total(Some("USD".into())));
            report.totals.sort_by(|a, b| a.currency.cmp(&b.currency));
        }
        let fee_totals = allocation.totals(only_plan_filters(request), matches_plan)?;
        for total in &mut report.totals {
            let empty = Accumulator::default();
            let acc = totals.get(&total.currency).unwrap_or(&empty);
            total.valuation.row =
                acc.value(&allocation, total.currency.as_deref(), total.total_nanos)?;
            if total.currency.as_deref() == Some("USD") {
                total.valuation.row.deduced =
                    usd_total_deduced(&allocation, &totals, total.total_nanos)?;
                total.valuation.deduced_unspread_nanos = fee_totals.deduced_unspread_nanos;
                total.valuation.deduced_non_usd_plans = Some(fee_totals.deduced_non_usd_plans);
                total.valuation.deduced_conflict_plans = Some(fee_totals.deduced_conflict_plans);
            }
        }
        if fold_range {
            report.rows = range::fold(report.rows, range)?;
        }
        Ok(report)
    }
}
