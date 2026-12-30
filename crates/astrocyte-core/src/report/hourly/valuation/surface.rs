//! Additive spend-report valuations from hourly caches and bounded hour reductions.
use super::*;
use crate::money::round_nano_num;
use crate::report::allowances::{Billing, ReportBilling};
use fees::{day_span, Allocation, DayMember, DayWeights, FeeDays, PoolDay, Weights, DAY_MS};
use fleet::{ExactListValue, FeeSpan, PartFees, ReportPart, ShareRow, ShareTotal};

pub(crate) mod attribution_report;
pub(in crate::report::hourly) mod credits;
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
        origin: Origin,
        paid_extras: bool,
    ) -> Result<(), ReportError> {
        self.spend.population.merge(&cell.recorded.cell)?;
        if paid_extras {
            self.spend
                .paid_extras
                .checked_add(cell.recorded.cell.selected_paid_extras()?)?;
        }
        sum(&mut self.spend.total, cell.recorded.cell.total)?;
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
        if origin == Origin::Unmanaged {
            return Ok(());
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
fn usd_total_share(
    allocation: &Allocation,
    totals: &BTreeMap<Option<String>, Accumulator>,
) -> Result<(fees::RowShare, usize), ReportError> {
    // The fee follows the plan's currency, not the currency of its matching calls.
    let mut weights = Weights::default();
    for total in totals.values() {
        for (member, weight) in &total.weights.0 {
            weights.checked_add(member.clone(), *weight)?;
        }
    }
    let (share, pending) = allocation.row(&weights)?;
    Ok((share, pending.len()))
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
        .all(|name| matches!(name.as_str(), "origin" | "plan" | "plan_account"))
}
fn selects(parsed: &ParsedReport, key: &Key, member: &PlanMember) -> bool {
    parsed.matches_origin(
        key.0[Grouping::Producer as usize].as_deref(),
        key.0[Grouping::Runner as usize].as_deref(),
    ) && parsed
        .filters
        .iter()
        .all(|(d, values)| values.contains(&dimension(key, member, *d)))
}
fn bucket(
    grouping: &[Grouping],
    (start_ms, end_ms): (i64, i64),
    key: &Key,
    member: &PlanMember,
) -> BucketKey {
    BucketKey {
        start_ms,
        end_ms,
        currency: key.1.clone(),
        grouping: grouping
            .iter()
            .map(|d| (d.name().into(), dimension(key, member, *d)))
            .collect(),
    }
}
pub(super) struct CacheState {
    pub(super) current: bool,
    pub(super) refreshing: bool,
}

pub(super) fn valuation_cache_state(conn: &Connection) -> Result<CacheState, ReportError> {
    Ok(conn.query_row(
        "SELECT config=?1, EXISTS(SELECT 1 FROM rate_model WHERE catalog_version IS NULL)
         FROM valuation_state WHERE id=1",
        [VALUATION_FORMAT],
        |row| {
            Ok(CacheState {
                current: row.get(0)?,
                refreshing: row.get(1)?,
            })
        },
    )?)
}
pub(super) fn stored_cells(conn: &Connection, hour: Hour) -> Result<Cells, ReportError> {
    let mut stmt = conn.prepare_cached("SELECT summary_key,plan,plan_account,plan_record,recorded,list_numerator,unvalued FROM valuation_cell WHERE kind=?1 AND hour_number=?2")?;
    let mut rows = stmt.query(params![hour.kind, hour.number])?;
    let mut cells = Cells::new();
    while let Some(row) = rows.next()? {
        cells.insert(
            (
                decode(required_text_column(row, 0)?)?,
                PlanMember {
                    plan: row.get(1)?,
                    plan_account: row.get(2)?,
                    record: text_column(row, 3)?.map(decode).transpose()?,
                },
            ),
            ValuedCell {
                recorded: decode(required_text_column(row, 4)?)?,
                numerator: parse_exact(row.get(5)?)?,
                unvalued: decode(required_text_column(row, 6)?)?,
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

fn event_count(cells: &Cells) -> Result<u64, ReportError> {
    cells.values().try_fold(0_u64, |count, cell| {
        count
            .checked_add(cell.recorded.cell.events)
            .ok_or(ReportError::Arithmetic)
    })
}

fn pending_live(conn: &Connection, filter: &str, paid_extras: bool) -> Result<Data, ReportError> {
    let mut data = Data::default();
    data.observe(conn, filter, paid_extras)?;
    Ok(data)
}

pub(super) fn live(
    conn: &Connection,
    filter: &str,
    book: &PlanBook,
    paid_extras: bool,
) -> Result<(Cells, bool), ReportError> {
    let mut cells = Cells::new();
    let (_, fetched) = reduce_with_book(conn, filter, book, &mut cells, paid_extras)?;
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
    if key_origin(key) == Origin::Unmanaged {
        return Ok(BTreeSet::from([PlanMember::unmanaged(basis)]));
    }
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
        paid_extras: accumulator.spend.paid_extras.finish()?,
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
        paid_extras: None,
        events_total: 0,
        events_priced: 0,
        events_unpriced: 0,
        cost_sample_n: 0,
        zero_measurement_events: 0,
    }
}
fn recorded_totals(rows: &[SpendRow]) -> Result<Vec<SpendTotal>, ReportError> {
    let mut totals: BTreeMap<Option<String>, (SpendTotal, Quantities, PaidExtrasSum)> =
        BTreeMap::new();
    for row in rows {
        let (total, quantities, extras) = totals.entry(row.currency.clone()).or_insert_with(|| {
            (
                empty_total(row.currency.clone()),
                Quantities::default(),
                PaidExtrasSum::default(),
            )
        });
        quantities.merge(&row.quantities)?;
        extras.add_reported(row.paid_extras)?;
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
        .map(|(mut total, quantities, extras)| {
            total.usage = quantities.render()?;
            total.paid_extras = extras.finish()?;
            Ok(total)
        })
        .collect()
}

// When an owner changes, its breakdown reads the calls again. If a catalog
// refresh has withdrawn a rate needed for that read, neither report can use
// yesterday's fee weights. Without missing prices, don't even open the second
// set of cells. Both checks use the report's single read snapshot.
pub(super) fn hour_states(refreshing: bool) -> String {
    let prices_ready = if refreshing {
        "CASE
        WHEN a.summary_revision=s.revision AND a.summary_attribution_revision=a.revision
         AND a.valuation_revision=v.revision AND a.valuation_attribution_revision=a.revision THEN 1
        ELSE NOT EXISTS(
            SELECT 1 FROM summary_cell c WHERE c.kind=0 AND c.hour_number=s.hour_number
              AND (c.provider,c.model) IN (
                 WITH RECURSIVE unread(provider,model) AS (
                     SELECT provider,model FROM rate_model WHERE catalog_version IS NULL
                     UNION
                     SELECT r.provider,r.model FROM unread u JOIN rate_model r
                       ON r.reference_provider=u.provider AND r.reference_model=u.model
                 )
                 SELECT p.value_id,m.value_id FROM unread u
                 JOIN summary_value p ON p.value=u.provider JOIN summary_value m ON m.value=u.model))
        END"
    } else {
        "1"
    };
    format!(
        "SELECT s.hour_number,s.revision,s.built_revision,s.format_version,
    EXISTS(SELECT 1 FROM summary_dirty_hour d WHERE d.kind=s.kind AND d.hour_number=s.hour_number),
    CASE WHEN v.state='built' AND v.config_generation=g.config_generation
        AND NOT EXISTS(SELECT 1 FROM rate_dirty_hour d WHERE d.hour_number=s.hour_number)
    THEN {prices_ready} ELSE 0 END,
    s.events_total,
    a.summary_revision=s.revision AND a.summary_attribution_revision=a.revision
      AND a.valuation_revision=v.revision AND a.valuation_attribution_revision=a.revision,
    v.state='not_yet_valued' AND v.config_generation=g.config_generation
      AND NOT EXISTS(SELECT 1 FROM rate_dirty_hour d WHERE d.hour_number=s.hour_number)
FROM summary_hour s LEFT JOIN valuation_hour v USING(kind,hour_number)
LEFT JOIN attribution_hour a USING(kind,hour_number) CROSS JOIN valuation_state g WHERE s.kind=0"
    )
}

pub(crate) fn report(
    conn: &Connection,
    request: &ReportRequest,
    now_ms: i64,
    fold_range: bool,
    billing: &Billing,
) -> Result<SpendReport, ReportError> {
    read(conn, request, now_ms, billing.into())?.finish(request, now_ms, fold_range)
}

pub(in crate::report) struct ReportRead {
    output: ReportOutput,
    totals: BTreeMap<Option<String>, Accumulator>,
    inputs: ReportInputs,
}

struct ReportOutput {
    report: SpendReport,
    buckets: BTreeMap<BucketKey, Accumulator>,
}

struct ReportInputs {
    day: DayWeights,
    plans: PlanBook,
    fees: FeeDays,
    range: Option<(i64, i64)>,
}

struct FeeView {
    allocation: Allocation,
    totals: fees::FeeTotals,
    usd: Option<(fees::RowShare, usize)>,
}

impl ReportRead {
    /// Runs rounds once across both origins. To compare it with the spend
    /// reports, add the CortexKit and unmanaged fee shares before rounding.
    #[cfg(test)]
    pub(super) fn unrounded_usd(&self, now: i64) -> Result<fees::Fraction, ReportError> {
        let allocation = self.inputs.fees.allocate(&self.inputs.day, now)?;
        let mut weights = Weights::default();
        for total in self.totals.values() {
            for (member, weight) in &total.weights.0 {
                weights.checked_add(member.clone(), *weight)?;
            }
        }
        let recorded = self
            .output
            .report
            .totals
            .iter()
            .find(|t| t.currency.as_deref() == Some("USD"))
            .map_or(0, |t| t.total_nanos);
        allocation
            .row(&weights)?
            .0
            .fee
            .checked_add(&fees::Fraction::new(recorded.into(), 1)?)
    }

    pub(in crate::report) fn into_part(
        self,
        conn: &Connection,
        request: &ReportRequest,
    ) -> Result<ReportPart, ReportError> {
        let fees = self.inputs.part_fees(conn)?;
        Ok(self.output.into_part(request, &self.totals, fees))
    }
}

impl ReportOutput {
    fn into_part(
        self,
        request: &ReportRequest,
        totals: &BTreeMap<Option<String>, Accumulator>,
        fees: PartFees,
    ) -> ReportPart {
        let Self { report, buckets } = self;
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
        ReportPart::new(report, rows, totals, fees)
    }
}

impl ReportInputs {
    fn fee_view(
        &self,
        request: &ReportRequest,
        now: i64,
        totals: &BTreeMap<Option<String>, Accumulator>,
        has_usd: bool,
    ) -> Result<FeeView, ReportError> {
        let matches = |member: &PlanMember| matches_plan(request, member);
        let allocation = self.fees.allocate(&self.day, now)?;
        let fee_totals = allocation.totals(only_plan_filters(request), matches)?;
        let usd = if has_usd
            || self
                .fees
                .days
                .iter()
                .any(|d| matches(&d.key.member) && d.fee != fees::Fraction::default())
        {
            Some(usd_total_share(&allocation, totals)?)
        } else {
            None
        };
        Ok(FeeView {
            allocation,
            totals: fee_totals,
            usd,
        })
    }

    fn part_fees(&self, conn: &Connection) -> Result<PartFees, ReportError> {
        let (start_ms, end_ms) = (self.fees.start_ms, self.fees.end_ms);
        let span = day_span(start_ms, end_ms)?;
        let records = self.plans.fleet_records().filter(|entry| {
            let record = &entry.record;
            self.range.is_none()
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
        Ok(PartFees::new(
            span.map(|_| FeeSpan { start_ms, end_ms }),
            records,
            &self.day,
            data_through_ms,
        ))
    }
}

fn recorded_without_plans(
    conn: &Connection,
    request: &ReportRequest,
    now_ms: i64,
    paid_extras: bool,
) -> Result<SpendReport, ReportError> {
    let mut recorded = request.clone();
    recorded
        .grouping
        .retain(|name| name != "plan" && name != "plan_account");
    recorded
        .filters
        .retain(|name, _| name != "plan" && name != "plan_account");
    recorded_spend_report(conn, &recorded, now_ms, paid_extras)
}

fn dated_disclosures(
    totals: &BTreeMap<Option<String>, Accumulator>,
    now_ms: i64,
) -> Result<(UndatedCoverage, RateStaleness), ReportError> {
    let mut population = Cell::default();
    for total in totals.values() {
        population.merge(&total.spend.population)?;
    }
    Ok((
        UndatedCoverage {
            events_undated: 0,
            events_report_total: population.events,
            reasons: BTreeMap::new(),
        },
        population.staleness(now_ms),
    ))
}

pub(in crate::report) fn read(
    conn: &Connection,
    request: &ReportRequest,
    now_ms: i64,
    billing: ReportBilling<'_>,
) -> Result<ReportRead, ReportError> {
    let parsed = ParsedReport::new(request)?;
    let projections = vec![OrdinaryProjection::new(request, parsed.grouping.clone())];
    let read = project_ordinary(conn, &parsed, projections, now_ms, billing)?;
    Ok(ReportRead {
        output: read
            .outputs
            .into_iter()
            .next()
            .ok_or(ReportError::Integrity("missing ordinary report projection"))?,
        totals: read.totals,
        inputs: read.inputs,
    })
}

pub(in crate::report) struct OrdinaryBatch<'a> {
    common: ParsedReport,
    projections: Vec<OrdinaryProjection<'a>>,
}

impl<'a> OrdinaryBatch<'a> {
    pub(in crate::report) fn new(requests: &[&'a ReportRequest]) -> Result<Self, ReportError> {
        fn validate(request: &ReportRequest) -> Result<ParsedReport, ReportError> {
            let (parsed, attribution) = analytics::validate(request)?;
            if attribution || parsed.range.is_none() {
                return Err(ReportError::Integrity("expected a bounded ordinary report"));
            }
            Ok(parsed)
        }

        let Some((&first, rest)) = requests.split_first() else {
            return Err(ReportError::Integrity("empty ordinary report batch"));
        };
        let common = validate(first)?;
        let mut projections = vec![OrdinaryProjection::new(first, common.grouping.clone())];
        for &request in rest {
            let parsed = validate(request)?;
            if request.filters != first.filters
                || parsed.timezone != common.timezone
                || parsed.grain != common.grain
                || parsed.range != common.range
            {
                return Err(ReportError::Integrity(
                    "ordinary reports must share filters, timezone, grain and bounds",
                ));
            }
            projections.push(OrdinaryProjection::new(request, parsed.grouping));
        }
        Ok(Self {
            common,
            projections,
        })
    }

    pub(in crate::report) fn reports(
        self,
        conn: &Connection,
        now: i64,
        billing: &Billing,
    ) -> Result<Vec<SpendReport>, ReportError> {
        let first = self.projections[0].request;
        let requests: Vec<_> = self.projections.iter().map(|p| p.request).collect();
        let read = project_ordinary(conn, &self.common, self.projections, now, billing.into())?;
        let fees = read.inputs.fee_view(
            first,
            now,
            &read.totals,
            read.outputs.first().is_some_and(ReportOutput::has_usd),
        )?;
        requests
            .into_iter()
            .zip(read.outputs)
            .map(|(request, output)| {
                output.finish(
                    request,
                    request.grain == "range",
                    &read.totals,
                    read.inputs.range,
                    &fees,
                )
            })
            .collect()
    }

    pub(in crate::report) fn parts(
        self,
        conn: &Connection,
        now: i64,
        billing: ReportBilling<'_>,
    ) -> Result<Vec<ReportPart>, ReportError> {
        let requests: Vec<_> = self.projections.iter().map(|p| p.request).collect();
        let read = project_ordinary(conn, &self.common, self.projections, now, billing)?;
        let fees = read.inputs.part_fees(conn)?;
        let count = requests.len();
        Ok(requests
            .into_iter()
            .zip(read.outputs)
            .zip(std::iter::repeat_n(fees, count))
            .map(|((request, output), fees)| output.into_part(request, &read.totals, fees))
            .collect())
    }
}

struct OrdinaryProjection<'a> {
    request: &'a ReportRequest,
    grouping: Vec<Grouping>,
    buckets: BTreeMap<BucketKey, Accumulator>,
    credits: credits::Credits,
}

impl<'a> OrdinaryProjection<'a> {
    fn new(request: &'a ReportRequest, grouping: Vec<Grouping>) -> Self {
        Self {
            request,
            grouping,
            buckets: BTreeMap::new(),
            credits: credits::Credits::default(),
        }
    }

    fn render(
        self,
        mut report: SpendReport,
        render_rows: bool,
    ) -> Result<ReportOutput, ReportError> {
        if render_rows {
            report.rows = self
                .buckets
                .iter()
                .map(|(key, acc)| render_row(key.clone(), acc))
                .collect::<Result<_, _>>()?;
            report.totals = recorded_totals(&report.rows)?;
        }
        self.credits.apply(&mut report, &self.request.grouping)?;
        Ok(ReportOutput {
            report,
            buckets: self.buckets,
        })
    }
}

struct OrdinaryRead {
    outputs: Vec<ReportOutput>,
    totals: BTreeMap<Option<String>, Accumulator>,
    inputs: ReportInputs,
}

fn project_ordinary(
    conn: &Connection,
    parsed: &ParsedReport,
    mut projections: Vec<OrdinaryProjection<'_>>,
    now_ms: i64,
    billing: ReportBilling<'_>,
) -> Result<OrdinaryRead, ReportError> {
    // Read credit evidence in the pass that supplies the final rows. Bounded
    // charts always use valuation cells. Unbounded reports use recorded rows
    // unless they need the plan membership that only valuation can supply.
    let plan_filter = parsed.filters.iter().any(|(d, _)| is_plan(d));
    let paid_extras = parsed.range.is_some() || plan_filter || parsed.grouping.iter().any(is_plan);
    let recorded = if parsed.range.is_none() {
        Some(recorded_without_plans(
            conn,
            projections[0].request,
            now_ms,
            !paid_extras,
        )?)
    } else {
        None
    };
    let cache = valuation_cache_state(conn)?;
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
    let plans = PlanBook::for_origin(conn, parsed.origin)?;
    let book = FeeDays::from_book(&plans, from, to)?;
    let record_starts = book
        .days
        .iter()
        .filter_map(|fee| fee.key.member.record.as_ref().map(|r| r.effective_from_ms))
        .collect::<BTreeSet<_>>();
    let mut day = DayWeights::default();
    let mut totals: BTreeMap<Option<String>, Accumulator> = BTreeMap::new();
    let mut dictionary = Values::new(conn);
    // Keep the bounded predicate separate so SQLite can seek by hour as well as kind.
    let (predicate, bounds) = if parsed.range.is_some() {
        (
            " AND s.hour_number BETWEEN ?1 AND ?2",
            Some([
                day_start(from).div_euclid(HOUR_MS),
                parsed.last_scan_hour(to)?,
            ]),
        )
    } else {
        ("", None)
    };
    let mut stmt = conn.prepare_cached(&format!(
        "{}{predicate} ORDER BY s.hour_number",
        hour_states(cache.refreshing)
    ))?;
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
            cache.current && summary_clean && row.get::<_, Option<bool>>(5)?.unwrap_or(false);
        // The hour's count includes both origins and all dimensions, before
        // any report filters. A partial cache cannot stand in for that hour.
        let expected = if summary_clean && parsed.range.is_some() {
            Some(read_sql_integer::<u64>(row, 6)?)
        } else {
            None
        };
        let (cells, fetched) = if current {
            let cells = stored_cells(conn, hour)?;
            if expected.is_some() && expected != Some(event_count(&cells)?) {
                live(conn, &hour.filter(), &plans, paid_extras)?
            } else {
                (cells, true)
            }
        } else if !summary_clean {
            live(conn, &hour.filter(), &plans, paid_extras)?
        } else {
            let (mut data, _) = stored_recorded(conn, hour, &mut dictionary)?;
            if expected.is_some_and(|expected| expected != data.events) {
                // Read the recorded spend from the source events. The hour
                // stays pending and cannot supply fee weights.
                data = pending_live(conn, &hour.filter(), paid_extras)?;
            }
            (pending_cells(data)?, false)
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
            if parsed.origin == Origin::Unmanaged || key_origin(key) == Origin::Unmanaged {
                continue;
            }
            let mut observe_member = |member: &PlanMember| -> Result<(), ReportError> {
                if in_fee_window {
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
                if pending {
                    inferred
                        .entry(key.clone())
                        .or_default()
                        .insert(member.clone());
                }
                Ok(())
            };
            if member.plan == "pending" {
                for member in &summary_members(&plans, key, hour, &record_starts)? {
                    observe_member(member)?;
                }
            } else {
                observe_member(member)?;
            }
        }
        let mut at = start;
        while at < end {
            let bounds = analytics::bounds(at, parsed.timezone, parsed.grain)?;
            let until = analytics::slice_end(at, end, bounds.1, parsed.timezone, parsed.grain)?;
            if parsed.includes_bucket(bounds.0) {
                // Only a calendar seam needs a finer read than the hourly payload.
                let split;
                let selected = if at == start && until == end {
                    &cells
                } else {
                    let filter = format!("occurred_at_ms>={at} AND occurred_at_ms<{until}");
                    split = if pending && summary_clean {
                        pending_cells(pending_live(conn, &filter, paid_extras)?)?
                    } else {
                        live(conn, &filter, &plans, paid_extras)?.0
                    };
                    &split
                };
                credits::ordinary(
                    conn,
                    parsed,
                    (at, until),
                    billing,
                    selected,
                    pending,
                    |key, member, date, payer, fraction, list| {
                        for projection in &mut projections {
                            projection.credits.observe(
                                bucket(&projection.grouping, bounds, key, member),
                                date,
                                payer,
                                fraction,
                                list,
                            )?;
                        }
                        Ok(())
                    },
                )?;
                for ((key, member), cell) in selected {
                    let display = if pending {
                        PlanMember::non_pool("pending")
                    } else if key_origin(key) == Origin::Unmanaged {
                        // Old valuation cells can still name a real plan.
                        PlanMember::unmanaged(
                            key.0[Grouping::ChargeBasis as usize]
                                .as_deref()
                                .unwrap_or_default(),
                        )
                    } else {
                        member.clone()
                    };
                    if !selects(parsed, key, &display) {
                        continue;
                    }
                    let accumulate = |acc: &mut Accumulator| -> Result<(), ReportError> {
                        acc.observe(
                            cell,
                            hour,
                            pending,
                            member.clone(),
                            parsed.origin,
                            paid_extras,
                        )?;
                        if key.0[Grouping::ChargeBasis as usize].as_deref() == Some("metered_api") {
                            sum(&mut acc.spend.metered, cell.recorded.cell.total)?;
                        }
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
                        Ok(())
                    };
                    accumulate(totals.entry(key.1.clone()).or_default())?;
                    for projection in &mut projections {
                        accumulate(
                            projection
                                .buckets
                                .entry(bucket(&projection.grouping, bounds, key, &display))
                                .or_default(),
                        )?;
                    }
                }
            }
            at = until;
        }
    }
    let outputs = if let Some(mut report) = recorded {
        // Plan membership needs an event time. Undated events can be disclosed
        // when grouping alone, but cannot satisfy an explicit plan filter.
        if plan_filter {
            (report.undated, report.rate_staleness) = dated_disclosures(&totals, now_ms)?;
        }
        let projection = projections.pop().ok_or(ReportError::Integrity(
            "missing unbounded ordinary projection",
        ))?;
        vec![projection.render(report, paid_extras)?]
    } else {
        let (undated, rate_staleness) = dated_disclosures(&totals, now_ms)?;
        let base = SpendReport {
            totals: Vec::new(),
            rows: Vec::new(),
            first_recorded_ms: first_recorded_ms(conn, parsed.origin)?,
            undated,
            ingest_freshness: load_ingest_freshness(conn)?,
            rate_staleness,
            hierarchy_resolution: None,
            attribution_coverage: None,
        };
        let count = projections.len();
        projections
            .into_iter()
            .zip(std::iter::repeat_n(base, count))
            .map(|(projection, mut report)| {
                report.hierarchy_resolution = projection
                    .grouping
                    .contains(&Grouping::Project)
                    .then_some(Availability::Unavailable);
                projection.render(report, true)
            })
            .collect::<Result<Vec<_>, _>>()?
    };
    Ok(OrdinaryRead {
        outputs,
        totals,
        inputs: ReportInputs {
            day,
            plans,
            fees: book,
            range: parsed.range,
        },
    })
}

impl ReportRead {
    fn finish(
        self,
        request: &ReportRequest,
        now_ms: i64,
        fold_range: bool,
    ) -> Result<SpendReport, ReportError> {
        let fees = self
            .inputs
            .fee_view(request, now_ms, &self.totals, self.output.has_usd())?;
        self.output
            .finish(request, fold_range, &self.totals, self.inputs.range, &fees)
    }
}

impl ReportOutput {
    fn has_usd(&self) -> bool {
        self.report
            .totals
            .iter()
            .any(|total| total.currency.as_deref() == Some("USD"))
    }

    fn finish(
        self,
        request: &ReportRequest,
        fold_range: bool,
        totals: &BTreeMap<Option<String>, Accumulator>,
        range: Option<(i64, i64)>,
        fees: &FeeView,
    ) -> Result<SpendReport, ReportError> {
        let has_usd = self.has_usd();
        let Self {
            mut report,
            buckets,
        } = self;
        let empty = Accumulator::default();
        for row in &mut report.rows {
            let acc = buckets
                .get(&row_key(row, &request.grouping))
                .unwrap_or(&empty);
            value_row(row, acc, &fees.allocation)?;
        }
        if !has_usd && fees.usd.is_some() {
            report.totals.push(empty_total(Some("USD".into())));
            report.totals.sort_by(|a, b| a.currency.cmp(&b.currency));
        }
        for total in &mut report.totals {
            let empty = Accumulator::default();
            let acc = totals.get(&total.currency).unwrap_or(&empty);
            total.valuation.row = acc.value(
                &fees.allocation,
                total.currency.as_deref(),
                total.total_nanos,
            )?;
            if let Some((share, pending)) = fees
                .usd
                .as_ref()
                .filter(|_| total.currency.as_deref() == Some("USD"))
            {
                total.valuation.row.deduced = share.deduced("USD", total.total_nanos, *pending)?;
                total.valuation.deduced_unspread_nanos = fees.totals.deduced_unspread_nanos;
                total.valuation.deduced_non_usd_plans = Some(fees.totals.deduced_non_usd_plans);
                total.valuation.deduced_conflict_plans = Some(fees.totals.deduced_conflict_plans);
            }
        }
        if fold_range {
            report.rows = range::fold(report.rows, range)?;
        }
        Ok(report)
    }
}
