//! Local report parts and the asker's merge. These reads use only their caller's
//! snapshot. Calling other computers and recording which ones took part belong
//! to `astrocyte-module` (its `fleet` module).

use super::*;
pub(in crate::report) use crate::fleet_runs::ExactListValue;
use crate::fleet_runs::Tokens;
use crate::money::round_nano_num;
use crate::report::valuation::fees::{DayMember, DayWeights, PoolDay, Weights};
use crate::report::valuation::fleet_fees::{FleetFeePart, FleetFees, FleetPlanRecord};
use crate::report::valuation::surface::{self, ListValue, RowValuation};
use crate::report::valuation::{PlanMember, PlanRecord, PlanRecordId};
use crate::runs::Quantity;

mod compact;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct FeeSpan {
    pub start_ms: i64,
    pub end_ms: i64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct Weight {
    key: PlanMember,
    day_start_ms: i64,
    #[serde(with = "decimal")]
    numerator: i128,
}

mod decimal {
    use serde::{Deserialize, Deserializer, Serializer};

    pub fn serialize<S: Serializer>(value: &i128, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_str(&value.to_string())
    }

    pub fn deserialize<'de, D: Deserializer<'de>>(deserializer: D) -> Result<i128, D::Error> {
        String::deserialize(deserializer)?
            .parse()
            .map_err(serde::de::Error::custom)
    }
}

impl Weight {
    fn wire(weights: &Weights) -> Vec<Self> {
        weights
            .0
            .iter()
            .map(|(key, &numerator)| Self {
                key: key.member.clone(),
                day_start_ms: key.day_start_ms,
                numerator,
            })
            .collect()
    }

    fn checked_weights(entries: &[Self]) -> Result<Weights, ReportError> {
        let mut weights = Weights::default();
        for weight in entries {
            weights.checked_add(
                DayMember {
                    member: weight.key.clone(),
                    day_start_ms: weight.day_start_ms,
                },
                weight.numerator,
            )?;
        }
        Ok(weights)
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(remote = "PoolDay")]
struct PoolDayWire {
    day_start_ms: i64,
    pool: String,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(transparent)]
struct NotCurrent(#[serde(with = "PoolDayWire")] PoolDay);

#[derive(Debug, Clone, Copy, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
enum PlanSource {
    Vault,
    Hand,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct Record {
    key: PlanMember,
    ledger: PlanLedger,
    provider: String,
    identity: String,
    effective_from_ms: i64,
    until_ms: Option<i64>,
    minor: i64,
    exponent: u32,
    currency: String,
    period: String,
    source: PlanSource,
    opening_account: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    aliases: Option<Vec<String>>,
    /// The person whose plan this is, when the vault states one. The computer
    /// that combines the records decides what it means.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    person: Option<String>,
}

impl From<FleetPlanRecord> for Record {
    fn from(entry: FleetPlanRecord) -> Self {
        let record = entry.record;
        let key = record.member();
        let vault = record.is_vault();
        Self {
            key,
            ledger: record.id.ledger,
            provider: record.id.provider,
            identity: record.id.identity,
            effective_from_ms: record.id.effective_from_ms,
            until_ms: record.until_ms,
            minor: record.minor,
            exponent: record.exponent,
            currency: record.currency,
            period: record.period,
            source: if vault {
                PlanSource::Vault
            } else {
                PlanSource::Hand
            },
            opening_account: record.opening_account,
            aliases: vault.then_some(entry.aliases),
            person: entry.person,
        }
    }
}

impl Record {
    fn fee_input(&self) -> Result<FleetPlanRecord, ReportError> {
        let record = PlanRecord::from_share(
            PlanRecordId {
                ledger: self.ledger,
                provider: self.provider.clone(),
                identity: self.identity.clone(),
                effective_from_ms: self.effective_from_ms,
            },
            self.until_ms,
            (
                self.minor,
                self.exponent,
                self.currency.clone(),
                self.period.clone(),
            ),
            matches!(self.source, PlanSource::Vault),
            self.opening_account.clone(),
        );
        if self.key != record.member() {
            return Err(ReportError::Integrity(
                "fleet report plan key disagrees with its record",
            ));
        }
        Ok(FleetPlanRecord {
            record,
            aliases: self.aliases.clone().unwrap_or_default(),
            person: self.person.clone().filter(|person| !person.is_empty()),
        })
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(remote = "UnitQuantity")]
struct UnitWire {
    role: String,
    unit: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    quantity: Option<Quantity>,
    #[serde(default, skip_serializing_if = "is_zero_calls")]
    unknown_quantities: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(transparent)]
struct Unit(#[serde(with = "UnitWire")] UnitQuantity);

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
struct Figures {
    list_value: ExactListValue,
    tokens: Tokens,
    units: Vec<Unit>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    unknown_quantities: BTreeMap<String, u64>,
    total_nanos: i64,
    metered_nanos: i64,
    #[serde(default, skip_serializing_if = "zero_nanos")]
    allowance_credit_nanos: i64,
    events_total: u64,
    events_priced: u64,
    events_unpriced: u64,
    cost_sample_n: u64,
    zero_measurement_events: u64,
}

fn zero_nanos(nanos: &i64) -> bool {
    *nanos == 0
}

impl Figures {
    fn with_usage(mut self, usage: &UsageQuantities) -> Self {
        self.tokens = usage.tokens.clone().into();
        self.units = usage.units.iter().cloned().map(Unit).collect();
        self.unknown_quantities
            .clone_from(&usage.unknown_quantities);
        self
    }

    fn take_usage(&mut self) -> UsageQuantities {
        let tokens = std::mem::take(&mut self.tokens);
        UsageQuantities {
            tokens: ReportTokens {
                counts: tokens.counts,
                cache_write_5m: tokens.cache_write_5m,
                cache_write_1h: tokens.cache_write_1h,
            },
            units: std::mem::take(&mut self.units)
                .into_iter()
                .map(|unit| unit.0)
                .collect(),
            unknown_quantities: std::mem::take(&mut self.unknown_quantities),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub(in crate::report) struct ShareTotal {
    currency: Option<String>,
    #[serde(flatten)]
    figures: Figures,
}

impl ShareTotal {
    pub(in crate::report) fn new(total: &SpendTotal, list_value: ExactListValue) -> Self {
        Self {
            currency: total.currency.clone(),
            figures: Figures {
                list_value,
                total_nanos: total.total_nanos,
                metered_nanos: total.metered_nanos,
                allowance_credit_nanos: total
                    .allowance_credit
                    .as_ref()
                    .map_or(0, |credit| credit.nanos),
                events_total: total.events_total,
                events_priced: total.events_priced,
                events_unpriced: total.events_unpriced,
                cost_sample_n: total.cost_sample_n,
                zero_measurement_events: total.zero_measurement_events,
                ..Default::default()
            }
            .with_usage(&total.usage),
        }
    }

    fn render(self, paid_extras: Option<PaidExtras>) -> Result<SpendTotal, ReportError> {
        let mut f = self.figures;
        let usage = f.take_usage();
        Ok(SpendTotal {
            currency: self.currency,
            valuation: surface::TotalValuation {
                row: RowValuation {
                    list_value: rounded(f.list_value)?,
                    deduced: None,
                },
                ..Default::default()
            },
            usage,
            total_nanos: f.total_nanos,
            metered_nanos: f.metered_nanos,
            paid_extras,
            allowance_credit: AllowanceCredit::usd(f.allowance_credit_nanos),
            events_total: f.events_total,
            events_priced: f.events_priced,
            events_unpriced: f.events_unpriced,
            cost_sample_n: f.cost_sample_n,
            zero_measurement_events: f.zero_measurement_events,
        })
    }
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub(in crate::report) struct ShareRow {
    bucket_start_ms: i64,
    bucket_end_ms: i64,
    currency: Option<String>,
    #[serde(flatten)]
    figures: Figures,
    measurements_total: u64,
    unpriced_events_by_reason: BTreeMap<String, u64>,
    unpriced_measurements_by_reason: BTreeMap<String, u64>,
    fetched: bool,
    weights: Vec<Weight>,
    #[serde(flatten)]
    grouping: BTreeMap<String, Option<String>>,
}

impl ShareRow {
    pub(in crate::report) fn new(
        row: &SpendRow,
        list_value: ExactListValue,
        weights: &Weights,
        fetched: bool,
    ) -> Self {
        Self {
            bucket_start_ms: row.bucket_start_ms,
            bucket_end_ms: row.bucket_end_ms,
            currency: row.currency.clone(),
            figures: Figures {
                list_value,
                total_nanos: row.total_nanos,
                metered_nanos: row.metered_nanos,
                events_total: row.events_total,
                events_priced: row.events_priced,
                events_unpriced: row.events_unpriced,
                cost_sample_n: row.cost_sample_n,
                zero_measurement_events: row.zero_measurement_events,
                ..Default::default()
            }
            .with_usage(&row.usage),
            measurements_total: row.measurements_total,
            unpriced_events_by_reason: row.unpriced_events_by_reason.clone(),
            unpriced_measurements_by_reason: row.unpriced_measurements_by_reason.clone(),
            fetched,
            weights: Weight::wire(weights),
            grouping: row.grouping.clone(),
        }
    }

    fn key(&self, grouping: &[String]) -> Result<BucketKey, ReportError> {
        let dimensions = grouping
            .iter()
            .map(|name| {
                self.grouping
                    .get(name)
                    .map(|value| (name.clone(), value.clone()))
                    .ok_or(ReportError::Integrity(
                        "fleet report row is missing a grouping dimension",
                    ))
            })
            .collect::<Result<Vec<_>, _>>()?;
        Ok(BucketKey {
            start_ms: self.bucket_start_ms,
            end_ms: self.bucket_end_ms,
            grouping: dimensions,
            currency: self.currency.clone(),
        })
    }
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize)]
#[serde(rename_all = "snake_case", remote = "Availability")]
enum AvailabilityWire {
    Unavailable,
    Available,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(transparent)]
struct Hierarchy(#[serde(with = "AvailabilityWire")] Availability);

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(remote = "ProducerFreshness")]
struct ProducerWire {
    source_key: String,
    source_module: String,
    last_success_ms: Option<i64>,
    lineage: Option<String>,
    consumed_ordinal: Option<i64>,
    high_water_ordinal: Option<i64>,
    lag: Option<i64>,
    pending_known: i64,
    pending_unknown: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(transparent)]
struct Producer(#[serde(with = "ProducerWire")] ProducerFreshness);

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ShareFreshness {
    #[serde(with = "AvailabilityWire")]
    status: Availability,
    reason: Option<String>,
    producers: Vec<Producer>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(remote = "RateStaleness")]
struct StalenessWire {
    as_of_ms: i64,
    oldest_resolved_at_ms: Option<i64>,
    age_ms: Option<i64>,
    priced_measurements: u64,
    measurements_total: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(remote = "UndatedCoverage")]
struct UndatedWire {
    events_undated: u64,
    events_report_total: u64,
    reasons: BTreeMap<String, u64>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(remote = "AttributionCoverage")]
struct CoverageWire {
    attributed_calls: u64,
    unattributed_calls: u64,
    #[serde(default, skip_serializing_if = "is_zero_calls")]
    stamp_disagreement_calls: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(transparent)]
struct Coverage(#[serde(with = "CoverageWire")] AttributionCoverage);

#[derive(Debug, Clone, Serialize, Deserialize)]
struct Disclosures {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    first_recorded_ms: Option<i64>,
    #[serde(with = "UndatedWire")]
    undated: UndatedCoverage,
    ingest_freshness: ShareFreshness,
    #[serde(with = "StalenessWire")]
    rate_staleness: RateStaleness,
    #[serde(skip_serializing_if = "Option::is_none")]
    hierarchy_resolution: Option<Hierarchy>,
    #[serde(skip_serializing_if = "Option::is_none")]
    attribution_coverage: Option<Coverage>,
}

impl From<SpendReport> for Disclosures {
    fn from(report: SpendReport) -> Self {
        Self {
            first_recorded_ms: report.first_recorded_ms,
            undated: report.undated,
            ingest_freshness: ShareFreshness {
                status: report.ingest_freshness.status,
                reason: report.ingest_freshness.reason.map(str::to_owned),
                producers: report
                    .ingest_freshness
                    .producers
                    .into_iter()
                    .map(Producer)
                    .collect(),
            },
            rate_staleness: report.rate_staleness,
            hierarchy_resolution: report.hierarchy_resolution.map(Hierarchy),
            attribution_coverage: report.attribution_coverage.map(Coverage),
        }
    }
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
struct PartPaidExtras {
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    rows: Vec<(usize, PaidExtras)>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    totals: Vec<(usize, PaidExtras)>,
}

impl PartPaidExtras {
    fn is_empty(&self) -> bool {
        self.rows.is_empty() && self.totals.is_empty()
    }

    fn indexed<'a>(
        entries: &[(usize, PaidExtras)],
        currency: impl Fn(usize) -> Option<&'a Option<String>>,
    ) -> Result<BTreeMap<usize, PaidExtras>, ReportError> {
        let mut indexed = BTreeMap::new();
        for &(position, extras) in entries {
            let currency = currency(position).ok_or(ReportError::Integrity(
                "fleet paid extras position is out of range",
            ))?;
            if extras.calls == 0
                || extras.estimated_calls > extras.calls
                || extras.unpriced_calls > extras.calls
                || !(0..=extras.nanos).contains(&extras.estimated_nanos)
                || (extras.estimated_nanos > 0 && extras.estimated_calls == 0)
                || (currency.is_none() && extras.nanos != 0)
            {
                return Err(ReportError::Integrity("invalid fleet paid extras"));
            }
            if indexed.insert(position, extras).is_some() {
                return Err(ReportError::Integrity(
                    "duplicate fleet paid extras position",
                ));
            }
        }
        Ok(indexed)
    }
}

/// A report share has day rows for `grain: "range"`; only the asker folds them.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ReportPart {
    totals: Vec<ShareTotal>,
    rows: Vec<ShareRow>,
    #[serde(flatten)]
    disclosures: Disclosures,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub fee_span: Option<FeeSpan>,
    records: Vec<Record>,
    weights: Vec<Weight>,
    not_current: Vec<NotCurrent>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub data_through_ms: Option<i64>,
    // Older share rows decode all unknown keys as string grouping values.
    // Index the sparse objects outside the row and total arrays instead.
    #[serde(default, skip_serializing_if = "PartPaidExtras::is_empty")]
    paid_extras: PartPaidExtras,
}

impl ReportPart {
    pub(in crate::report) fn new(
        report: SpendReport,
        rows: Vec<ShareRow>,
        totals: Vec<ShareTotal>,
        fees: PartFees,
    ) -> Self {
        Self {
            totals,
            rows,
            paid_extras: PartPaidExtras {
                rows: report
                    .rows
                    .iter()
                    .enumerate()
                    .filter_map(|(i, row)| row.paid_extras.map(|extra| (i, extra)))
                    .collect(),
                totals: report
                    .totals
                    .iter()
                    .enumerate()
                    .filter_map(|(i, total)| total.paid_extras.map(|extra| (i, extra)))
                    .collect(),
            },
            disclosures: report.into(),
            fee_span: fees.span,
            records: fees.records,
            weights: fees.weights,
            not_current: fees.not_current,
            data_through_ms: fees.data_through_ms,
        }
    }

    pub(super) fn first_recorded_ms(&self) -> Option<i64> {
        self.disclosures.first_recorded_ms
    }

    pub(super) fn has_attribution_coverage(&self) -> bool {
        self.disclosures.attribution_coverage.is_some()
    }

    pub(super) fn check_buckets(
        &self,
        grouping: &[String],
        (start, end): (i64, i64),
        timezone: Tz,
        grain: Grain,
    ) -> Result<(), ReportError> {
        if self.fee_span
            != Some(FeeSpan {
                start_ms: start,
                end_ms: end,
            })
        {
            return Err(ReportError::Integrity(
                "overview fee span differs from its request",
            ));
        }
        let mut rows = BTreeSet::new();
        for row in &self.rows {
            let edges = (row.bucket_start_ms, row.bucket_end_ms);
            if edges.0 < start
                || edges.1 > end
                || analytics::bounds(edges.0, timezone, grain)? != edges
            {
                return Err(ReportError::Integrity(
                    "overview row is outside its report buckets",
                ));
            }
            if row.grouping.len() != grouping.len()
                || !grouping.iter().all(|key| row.grouping.contains_key(key))
            {
                return Err(ReportError::Integrity(
                    "overview row has unexpected grouping keys",
                ));
            }
            if !rows.insert((edges, &row.grouping, row.currency.as_deref())) {
                return Err(ReportError::Integrity("overview slot repeats a row"));
            }
        }
        let mut currencies = BTreeSet::new();
        if !self
            .totals
            .iter()
            .all(|total| currencies.insert(total.currency.as_deref()))
        {
            return Err(ReportError::Integrity(
                "overview slot repeats a currency total",
            ));
        }
        Ok(())
    }
}

#[derive(Clone)]
pub(in crate::report) struct PartFees {
    span: Option<FeeSpan>,
    records: Vec<Record>,
    weights: Vec<Weight>,
    not_current: Vec<NotCurrent>,
    data_through_ms: Option<i64>,
}

impl PartFees {
    pub(in crate::report) fn new(
        fee_span: Option<FeeSpan>,
        records: impl Iterator<Item = FleetPlanRecord>,
        day: &DayWeights,
        data_through_ms: Option<i64>,
    ) -> Self {
        Self {
            span: fee_span,
            records: records.map(Record::from).collect(),
            weights: Weight::wire(&day.weights),
            not_current: day.not_current.iter().cloned().map(NotCurrent).collect(),
            data_through_ms,
        }
    }
}

/// Construct a local report part in the caller's read snapshot, at the asker's
/// valuation clock. No plan fees are applied to the share's rows or totals.
pub fn read_part(
    conn: &Connection,
    request: &ReportRequest,
    now_ms: i64,
) -> Result<ReportPart, ReportError> {
    read_billed_part(conn, request, now_ms, &allowances::Billing::default())
}

pub fn read_billed_part(
    conn: &Connection,
    request: &ReportRequest,
    now_ms: i64,
    billing: &allowances::Billing,
) -> Result<ReportPart, ReportError> {
    read_projected_part(conn, request, now_ms, billing.into())
}

/// Read the same figures and report the disputed pairs witnessed by selected rows.
pub fn read_billed_part_with_hits(
    conn: &Connection,
    request: &ReportRequest,
    now_ms: i64,
    billing: &allowances::Billing,
    conflicts: &allowances::shared::CreditConflicts,
) -> Result<(ReportPart, Vec<usize>), ReportError> {
    allowances::ReportBilling::collect(billing, conflicts, |projection| {
        read_projected_part(conn, request, now_ms, projection)
    })
}

pub(super) fn read_projected_part(
    conn: &Connection,
    request: &ReportRequest,
    now_ms: i64,
    billing: allowances::ReportBilling<'_>,
) -> Result<ReportPart, ReportError> {
    let daily;
    let request = if request.grain == "range" {
        daily = ReportRequest {
            grain: "day".into(),
            ..request.clone()
        };
        &daily
    } else {
        request
    };
    let read = if analytics::attribution_request(request)?
        || surface::attribution_report::answers_ordinary(conn, request)?
    {
        surface::attribution_report::read(conn, request, now_ms, billing)?
    } else {
        surface::read(conn, request, now_ms, billing)?
    };
    read.into_part(conn, request)
}

/// Read compatible attribution breakdowns in the caller's snapshot, keeping
/// exact fee inputs for the fleet merger. A range report still has day rows.
pub fn read_billed_attribution_parts(
    conn: &Connection,
    requests: &[ReportRequest],
    now_ms: i64,
    billing: &allowances::Billing,
) -> Result<Vec<ReportPart>, ReportError> {
    surface::attribution_report::Batch::new(requests)?.parts(conn, now_ms, billing.into())
}

#[derive(Debug, Serialize)]
pub struct ComputerFigures {
    pub totals: Vec<SpendTotal>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub data_through_ms: Option<i64>,
    pub ingest_freshness: ShareFreshness,
}

#[derive(Debug, Serialize)]
pub struct FleetReport {
    pub totals: Vec<SpendTotal>,
    pub rows: Vec<SpendRow>,
    #[serde(flatten)]
    disclosures: Disclosures,
}

impl FleetReport {
    pub fn first_recorded_ms(&self) -> Option<i64> {
        self.disclosures.first_recorded_ms
    }

    pub fn attribution_coverage(&self) -> Option<&AttributionCoverage> {
        self.disclosures
            .attribution_coverage
            .as_ref()
            .map(|coverage| &coverage.0)
    }
}

pub struct MergedReport {
    pub report: FleetReport,
    pub computers: BTreeMap<String, ComputerFigures>,
}

fn rounded(value: ExactListValue) -> Result<ListValue, ReportError> {
    Ok(ListValue {
        currency: "USD",
        nanos: round_nano_num(value.numerator).map_err(|_| ReportError::Arithmetic)?,
        unvalued: value.unvalued,
        not_yet_valued_hours: value.not_yet_valued_hours,
        base_rate_tier_untested_tokens: value.base_rate_tier_untested_tokens,
    })
}

fn sum<T: num_traits::CheckedAdd>(left: &mut T, right: T) -> Result<(), ReportError> {
    *left = left.checked_add(&right).ok_or(ReportError::Arithmetic)?;
    Ok(())
}

fn sum_counts<K: Clone + Ord>(
    into: &mut BTreeMap<K, u64>,
    from: &BTreeMap<K, u64>,
) -> Result<(), ReportError> {
    for (key, &count) in from {
        add_count(into.entry(key.clone()).or_default(), count)?;
    }
    Ok(())
}

fn sum_tokens(into: &mut Tokens, from: &Tokens) -> Result<(), ReportError> {
    for (a, b) in [
        (&mut into.counts.input, from.counts.input),
        (&mut into.counts.output, from.counts.output),
        (&mut into.counts.reasoning, from.counts.reasoning),
        (&mut into.counts.cache_read, from.counts.cache_read),
        (&mut into.counts.cache_write, from.counts.cache_write),
        (&mut into.cache_write_5m, from.cache_write_5m),
        (&mut into.cache_write_1h, from.cache_write_1h),
    ] {
        if let Some(b) = b {
            add_count(a.get_or_insert(0), b)?;
        }
    }
    Ok(())
}

#[derive(Default)]
struct UnitSum {
    quantity: DecimalSum,
    unknown_quantities: u64,
}

/// Adds what the computers state, as the report of one computer adds what its
/// calls state. A count that only some of them have is the sum of those, and
/// `unknown_quantities` says how many calls are missing from it. A count that
/// none of them has stays absent.
#[derive(Default)]
struct UsageSum {
    tokens: Tokens,
    units: BTreeMap<(String, String), UnitSum>,
    unknown_quantities: BTreeMap<String, u64>,
}

impl UsageSum {
    fn add(&mut self, usage: &Figures) -> Result<(), ReportError> {
        sum_tokens(&mut self.tokens, &usage.tokens)?;
        for Unit(unit) in &usage.units {
            let total = self
                .units
                .entry((unit.role.clone(), unit.unit.clone()))
                .or_default();
            if let Some(q) = &unit.quantity {
                total.quantity.add(q.units, q.exponent)?;
            }
            add_count(&mut total.unknown_quantities, unit.unknown_quantities)?;
        }
        sum_counts(&mut self.unknown_quantities, &usage.unknown_quantities)
    }

    fn finish(self, figures: &mut Figures) -> Result<(), ReportError> {
        let units = self
            .units
            .into_iter()
            .map(|((role, unit), total)| {
                let quantity = if total.quantity.initialized {
                    Some(Quantity {
                        units: nanos(total.quantity.units)?,
                        exponent: total.quantity.exponent,
                    })
                } else {
                    None
                };
                Ok(Unit(UnitQuantity {
                    role,
                    unit,
                    quantity,
                    unknown_quantities: total.unknown_quantities,
                }))
            })
            .collect::<Result<_, ReportError>>()?;
        figures.tokens = self.tokens;
        figures.units = units;
        figures.unknown_quantities = self.unknown_quantities;
        Ok(())
    }
}

fn nanos(value: i128) -> Result<i64, ReportError> {
    i64::try_from(value).map_err(|_| ReportError::Arithmetic)
}

#[derive(Default)]
struct FigureSum {
    figures: Figures,
    usage: UsageSum,
    total_nanos: i128,
    metered_nanos: i128,
    allowance_credit_nanos: i128,
    paid_extras: PaidExtrasSum,
}

impl FigureSum {
    fn add(&mut self, f: &Figures) -> Result<(), ReportError> {
        self.usage.add(f)?;
        sum(&mut self.total_nanos, i128::from(f.total_nanos))?;
        sum(&mut self.metered_nanos, i128::from(f.metered_nanos))?;
        sum(
            &mut self.allowance_credit_nanos,
            i128::from(f.allowance_credit_nanos),
        )?;
        let total = &mut self.figures;
        add_count(&mut total.events_total, f.events_total)?;
        add_count(&mut total.events_priced, f.events_priced)?;
        add_count(&mut total.events_unpriced, f.events_unpriced)?;
        add_count(&mut total.cost_sample_n, f.cost_sample_n)?;
        add_count(
            &mut total.zero_measurement_events,
            f.zero_measurement_events,
        )?;
        let list = &mut total.list_value;
        let other = &f.list_value;
        sum(&mut list.numerator, other.numerator)?;
        sum(&mut list.not_yet_valued_hours, other.not_yet_valued_hours)?;
        sum(
            &mut list.base_rate_tier_untested_tokens,
            other.base_rate_tier_untested_tokens,
        )?;
        add_count(&mut list.unvalued.measurements, other.unvalued.measurements)?;
        sum(&mut list.unvalued.tokens, other.unvalued.tokens)?;
        sum_counts(&mut list.unvalued.by_reason, &other.unvalued.by_reason)
    }

    fn finish(mut self) -> Result<Figures, ReportError> {
        self.usage.finish(&mut self.figures)?;
        Ok(Figures {
            total_nanos: nanos(self.total_nanos)?,
            metered_nanos: nanos(self.metered_nanos)?,
            allowance_credit_nanos: nanos(self.allowance_credit_nanos)?,
            ..self.figures
        })
    }
}

#[derive(Default)]
struct RowSum<'a> {
    figures: FigureSum,
    measurements_total: u64,
    unpriced_events_by_reason: BTreeMap<String, u64>,
    unpriced_measurements_by_reason: BTreeMap<String, u64>,
    unfetched: bool,
    weights: Vec<(&'a str, Weights)>,
}

impl<'a> RowSum<'a> {
    fn add(
        &mut self,
        computer: &'a str,
        row: &ShareRow,
        paid_extras: Option<PaidExtras>,
    ) -> Result<(), ReportError> {
        self.figures.add(&row.figures)?;
        self.figures.paid_extras.add_reported(paid_extras)?;
        add_count(&mut self.measurements_total, row.measurements_total)?;
        sum_counts(
            &mut self.unpriced_events_by_reason,
            &row.unpriced_events_by_reason,
        )?;
        sum_counts(
            &mut self.unpriced_measurements_by_reason,
            &row.unpriced_measurements_by_reason,
        )?;
        self.unfetched |= !row.fetched;
        self.weights
            .push((computer, Weight::checked_weights(&row.weights)?));
        Ok(())
    }

    fn finish(self, key: BucketKey, fees: &FleetFees) -> Result<(SpendRow, bool), ReportError> {
        let paid_extras = self.figures.paid_extras.finish()?;
        let mut f = self.figures.finish()?;
        let usage = f.take_usage();
        let (share, pending) = fees.row(
            self.weights
                .iter()
                .map(|&(computer, ref weights)| (computer, weights)),
        )?;
        let deduced = share.deduced(
            key.currency.as_deref().unwrap_or("USD"),
            f.total_nanos,
            pending.len(),
        )?;
        Ok((
            SpendRow {
                valuation: RowValuation {
                    list_value: rounded(f.list_value)?,
                    deduced,
                },
                quantities: Quantities::default(),
                usage,
                bucket_start_ms: key.start_ms,
                bucket_end_ms: key.end_ms,
                grouping: key.grouping.into_iter().collect(),
                currency: key.currency,
                total_nanos: f.total_nanos,
                metered_nanos: f.metered_nanos,
                paid_extras,
                events_total: f.events_total,
                events_priced: f.events_priced,
                events_unpriced: f.events_unpriced,
                cost_sample_n: f.cost_sample_n,
                zero_measurement_events: f.zero_measurement_events,
                measurements_total: self.measurements_total,
                unpriced_events_by_reason: self.unpriced_events_by_reason,
                unpriced_measurements_by_reason: self.unpriced_measurements_by_reason,
            },
            !pending.is_empty() && self.unfetched,
        ))
    }
}

impl Disclosures {
    fn add(&mut self, other: &Self) -> Result<(), ReportError> {
        self.first_recorded_ms = self
            .first_recorded_ms
            .into_iter()
            .chain(other.first_recorded_ms)
            .min();
        add_count(
            &mut self.undated.events_undated,
            other.undated.events_undated,
        )?;
        add_count(
            &mut self.undated.events_report_total,
            other.undated.events_report_total,
        )?;
        sum_counts(&mut self.undated.reasons, &other.undated.reasons)?;
        let rates = &mut self.rate_staleness;
        let b = &other.rate_staleness;
        rates.oldest_resolved_at_ms = rates
            .oldest_resolved_at_ms
            .into_iter()
            .chain(b.oldest_resolved_at_ms)
            .min();
        add_count(&mut rates.priced_measurements, b.priced_measurements)?;
        add_count(&mut rates.measurements_total, b.measurements_total)?;
        if self.hierarchy_resolution.is_none()
            || matches!(
                other.hierarchy_resolution,
                Some(Hierarchy(Availability::Unavailable))
            )
        {
            self.hierarchy_resolution
                .clone_from(&other.hierarchy_resolution);
        }
        if let Some(Coverage(b)) = &other.attribution_coverage {
            let a = &mut self
                .attribution_coverage
                .get_or_insert_with(|| Coverage(AttributionCoverage::default()))
                .0;
            add_count(&mut a.attributed_calls, b.attributed_calls)?;
            add_count(&mut a.unattributed_calls, b.unattributed_calls)?;
            add_count(&mut a.stamp_disagreement_calls, b.stamp_disagreement_calls)?;
        }
        Ok(())
    }
}

fn fee_span<'a>(parts: impl Iterator<Item = (&'a str, &'a ReportPart)>) -> (i64, i64) {
    parts
        .filter_map(|(_, part)| part.fee_span)
        .fold(None, |hull, span| {
            Some(
                hull.map_or((span.start_ms, span.end_ms), |(start, end): (i64, i64)| {
                    (start.min(span.start_ms), end.max(span.end_ms))
                }),
            )
        })
        .unwrap_or((0, 0))
}

/// Merge included report parts only. A successful local part is required so the
/// top-level ingest disclosure remains the asker's even when peers are fresher.
pub fn merge(
    request: &ReportRequest,
    now_ms: i64,
    local_id: &str,
    parts: BTreeMap<String, ReportPart>,
) -> Result<MergedReport, ReportError> {
    merge_parts(
        request,
        now_ms,
        local_id,
        parts.iter().map(|(id, part)| (id.as_str(), part)),
    )
}

/// Exercise every check the merger makes for one computer, including fee
/// allocation and rendering, without copying the input part.
pub(super) fn check_single_part(
    request: &ReportRequest,
    now_ms: i64,
    computer: &str,
    part: &ReportPart,
) -> Result<(), ReportError> {
    merge_parts(request, now_ms, computer, std::iter::once((computer, part))).map(|_| ())
}

fn merge_parts<'a>(
    request: &ReportRequest,
    now_ms: i64,
    local_id: &str,
    parts: impl ExactSizeIterator<Item = (&'a str, &'a ReportPart)> + Clone,
) -> Result<MergedReport, ReportError> {
    let local = parts
        .clone()
        .find_map(|(id, part)| (id == local_id).then_some(part))
        .ok_or(ReportError::Integrity(
            "fleet report is missing its local part",
        ))?;
    let bounds = if request.from_ms.is_some() || request.to_ms.is_some() {
        let span = local.fee_span.ok_or(ReportError::Integrity(
            "bounded report part is missing its fee span",
        ))?;
        Some((span.start_ms, span.end_ms))
    } else {
        None
    };
    let fee_inputs = parts
        .clone()
        .map(|(computer, part)| {
            let records = part
                .records
                .iter()
                .map(Record::fee_input)
                .collect::<Result<Vec<_>, _>>()?;
            let day = DayWeights {
                weights: Weight::checked_weights(&part.weights)?,
                not_current: part.not_current.iter().map(|d| d.0.clone()).collect(),
            };
            Ok((computer, records, day))
        })
        .collect::<Result<Vec<_>, ReportError>>()?;
    let fee_parts = fee_inputs
        .iter()
        .map(|(computer, records, day_weights)| FleetFeePart {
            computer,
            records,
            day_weights,
        })
        .collect::<Vec<_>>();
    let fees = FleetFees::new(
        &fee_parts,
        bounds.unwrap_or_else(|| fee_span(parts.clone())),
        now_ms,
    )?;

    let mut disclosures = local.disclosures.clone();
    let mut row_sums = BTreeMap::<BucketKey, RowSum<'_>>::new();
    let mut total_sums = BTreeMap::<Option<String>, FigureSum>::new();
    let mut computers = BTreeMap::new();
    let multiple = parts.len() > 1;
    for (computer, part) in parts {
        if computer != local_id {
            disclosures.add(&part.disclosures)?;
        }
        let row_extras = PartPaidExtras::indexed(&part.paid_extras.rows, |i| {
            part.rows.get(i).map(|row| &row.currency)
        })?;
        let total_extras = PartPaidExtras::indexed(&part.paid_extras.totals, |i| {
            part.totals.get(i).map(|total| &total.currency)
        })?;
        for (i, row) in part.rows.iter().enumerate() {
            row_sums
                .entry(row.key(&request.grouping)?)
                .or_default()
                .add(computer, row, row_extras.get(&i).copied())?;
        }
        let totals = part
            .totals
            .iter()
            .enumerate()
            .map(|(i, total)| {
                let paid_extras = total_extras.get(&i).copied();
                let sum = total_sums.entry(total.currency.clone()).or_default();
                sum.add(&total.figures)?;
                sum.paid_extras.add_reported(paid_extras)?;
                total.clone().render(paid_extras)
            })
            .collect::<Result<_, _>>()?;
        computers.insert(
            computer.to_owned(),
            ComputerFigures {
                totals,
                ingest_freshness: part.disclosures.ingest_freshness.clone(),
                data_through_ms: part.data_through_ms,
            },
        );
    }
    let rates = &mut disclosures.rate_staleness;
    rates.as_of_ms = now_ms;
    rates.age_ms = rates
        .oldest_resolved_at_ms
        .map(|old| now_ms.saturating_sub(old));

    let totals = fleet_totals(request, &fees, &row_sums, total_sums, multiple)?;
    let rows = fleet_rows(request, &fees, row_sums, bounds)?;
    Ok(MergedReport {
        report: FleetReport {
            totals,
            rows,
            disclosures,
        },
        computers,
    })
}

fn fleet_totals(
    request: &ReportRequest,
    fees: &FleetFees,
    rows: &BTreeMap<BucketKey, RowSum<'_>>,
    mut totals: BTreeMap<Option<String>, FigureSum>,
    multiple: bool,
) -> Result<Vec<SpendTotal>, ReportError> {
    let matches_plan = |member: &PlanMember| surface::matches_plan(request, member);
    let diagnostics = fees.totals(surface::only_plan_filters(request), matches_plan)?;
    // When no call recorded USD, include a USD total if plan fees need one or
    // if diagnostics across multiple computers would otherwise be omitted.
    if fees.has_usd_fees(matches_plan)
        || (multiple
            && (diagnostics.deduced_conflict_plans != 0 || diagnostics.deduced_non_usd_plans != 0))
    {
        totals.entry(Some("USD".into())).or_default();
    }
    totals
        .into_iter()
        .map(|(currency, figures)| {
            let paid_extras = figures.paid_extras.finish()?;
            let mut total = ShareTotal {
                currency,
                figures: figures.finish()?,
            }
            .render(paid_extras)?;
            if total.currency.as_deref() == Some("USD") {
                // Recorded currency doesn't determine which calls earn a USD plan share.
                let (share, pending) = fees.row(
                    rows.values()
                        .flat_map(|row| row.weights.iter())
                        .map(|&(computer, ref weights)| (computer, weights)),
                )?;
                total.valuation.row.deduced =
                    share.deduced("USD", total.total_nanos, pending.len())?;
                total.valuation.deduced_unspread_nanos = diagnostics.deduced_unspread_nanos;
                total.valuation.deduced_non_usd_plans = Some(diagnostics.deduced_non_usd_plans);
                total.valuation.deduced_conflict_plans = Some(diagnostics.deduced_conflict_plans);
            }
            Ok(total)
        })
        .collect()
}

fn fleet_rows(
    request: &ReportRequest,
    fees: &FleetFees,
    rows: BTreeMap<BucketKey, RowSum<'_>>,
    bounds: Option<(i64, i64)>,
) -> Result<Vec<SpendRow>, ReportError> {
    let mut daily = Vec::with_capacity(rows.len());
    let mut pending_range = BTreeSet::new();
    for (key, sum) in rows {
        let (mut row, pending) = sum.finish(key, fees)?;
        if pending && row.grouping.contains_key("plan") {
            if request.grain == "range" {
                pending_range.insert((row.grouping.clone(), row.currency.clone()));
            } else {
                row.grouping.insert("plan".into(), Some("pending".into()));
            }
        }
        daily.push(row);
    }
    if request.grain != "range" {
        return Ok(daily);
    }
    // Fold by the coalesced row's actual group, not by its pending display label.
    let mut rows = surface::range::fold(daily, bounds)?;
    if !pending_range.is_empty() {
        for row in &mut rows {
            if pending_range.contains(&(row.grouping.clone(), row.currency.clone())) {
                row.grouping.insert("plan".into(), Some("pending".into()));
            }
        }
    }
    Ok(rows)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ingest;
    use crate::report::valuation::fees::DAY_MS;
    use crate::test_support::conn;
    use serde_json::json;

    const HOUR: i64 = 3_600_000;

    fn request(grain: &str, grouping: &[&str]) -> ReportRequest {
        ReportRequest {
            grain: grain.into(),
            grouping: grouping.iter().map(|s| (*s).into()).collect(),
            timezone: "UTC".into(),
            ..Default::default()
        }
    }

    fn empty_part(span: Option<(i64, i64)>) -> ReportPart {
        let report = SpendReport {
            rows: vec![],
            totals: vec![],
            first_recorded_ms: None,
            undated: UndatedCoverage {
                events_undated: 0,
                events_report_total: 0,
                reasons: BTreeMap::new(),
            },
            ingest_freshness: IngestFreshness {
                status: Availability::Unavailable,
                reason: Some(INGEST_FRESHNESS_REASON),
                producers: vec![],
            },
            rate_staleness: RateStaleness {
                as_of_ms: 0,
                oldest_resolved_at_ms: None,
                age_ms: None,
                priced_measurements: 0,
                measurements_total: 0,
            },
            hierarchy_resolution: None,
            attribution_coverage: None,
        };
        ReportPart::new(
            report,
            vec![],
            vec![],
            PartFees::new(
                span.map(|(start_ms, end_ms)| FeeSpan { start_ms, end_ms }),
                std::iter::empty(),
                &DayWeights::default(),
                None,
            ),
        )
    }

    fn round_trip(part: &ReportPart) -> ReportPart {
        serde_json::from_slice(&serde_json::to_vec(part).unwrap()).unwrap()
    }

    #[test]
    fn spend_report_paid_extras_share_is_ignored_by_released_flattened_rows() {
        #[derive(Serialize, Deserialize)]
        struct ReleasedReportPart {
            totals: Vec<ShareTotal>,
            rows: Vec<ShareRow>,
            #[serde(flatten)]
            disclosures: Disclosures,
            #[serde(skip_serializing_if = "Option::is_none")]
            fee_span: Option<FeeSpan>,
            records: Vec<Record>,
            weights: Vec<Weight>,
            not_current: Vec<NotCurrent>,
            #[serde(skip_serializing_if = "Option::is_none")]
            data_through_ms: Option<i64>,
        }

        let query = request("day", &["provider"]);
        let mut part = empty_part(None);
        part.rows = vec![usage_row("USD", 40, None), usage_row("EUR", 11, None)];
        totals_from_rows(&mut part);
        let old = serde_json::to_vec(&part).unwrap();
        let extras = PaidExtras {
            nanos: 11,
            estimated_nanos: 0,
            calls: 1,
            estimated_calls: 0,
            unpriced_calls: 0,
        };
        part.paid_extras.rows.push((1, extras));
        part.paid_extras.totals.push((0, extras));
        let new = serde_json::to_vec(&part).unwrap();
        let released: ReleasedReportPart = serde_json::from_slice(&new).unwrap();
        assert_eq!(serde_json::to_vec(&released).unwrap(), old);
        let merged = merge(
            &query,
            DAY_MS,
            "local",
            BTreeMap::from([("local".into(), round_trip(&part))]),
        )
        .unwrap();
        assert_eq!(merged.report.totals[0].currency.as_deref(), Some("EUR"));
        assert_eq!(merged.report.totals[0].paid_extras, Some(extras));
        assert_eq!(merged.report.totals[1].paid_extras, None);

        for invalid in [
            (1, extras),
            (usize::MAX, extras),
            (0, PaidExtras { calls: 0, ..extras }),
        ] {
            let mut invalid_part = part.clone();
            invalid_part.paid_extras.rows.push(invalid);
            assert!(matches!(
                merge(
                    &query,
                    DAY_MS,
                    "local",
                    BTreeMap::from([("local".into(), invalid_part)])
                ),
                Err(ReportError::Integrity(_))
            ));
        }
        let mut malformed = serde_json::to_value(&part).unwrap();
        malformed["paid_extras"]["rows"][0][1]
            .as_object_mut()
            .unwrap()
            .remove("nanos");
        assert!(serde_json::from_value::<ReportPart>(malformed).is_err());
    }

    #[test]
    fn spend_report_share_date_is_compatible_in_both_directions() {
        // The pre-date share shape flattens disclosures and ignores unknown
        // fields. Decode and re-encode it rather than just removing the field.
        #[derive(Serialize, Deserialize)]
        struct OlderReportPart {
            totals: Vec<ShareTotal>,
            rows: Vec<ShareRow>,
            #[serde(flatten)]
            disclosures: OlderDisclosures,
            #[serde(skip_serializing_if = "Option::is_none")]
            fee_span: Option<FeeSpan>,
            records: Vec<Record>,
            weights: Vec<Weight>,
            not_current: Vec<NotCurrent>,
            #[serde(skip_serializing_if = "Option::is_none")]
            data_through_ms: Option<i64>,
        }
        #[derive(Serialize, Deserialize)]
        struct OlderDisclosures {
            #[serde(with = "UndatedWire")]
            undated: UndatedCoverage,
            ingest_freshness: ShareFreshness,
            #[serde(with = "StalenessWire")]
            rate_staleness: RateStaleness,
            #[serde(skip_serializing_if = "Option::is_none")]
            hierarchy_resolution: Option<Hierarchy>,
            #[serde(skip_serializing_if = "Option::is_none")]
            attribution_coverage: Option<Coverage>,
        }

        let mut peer = empty_part(None);
        let without_date = serde_json::to_value(&peer).unwrap();
        peer.disclosures.first_recorded_ms = Some(2);
        let with_date = serde_json::to_value(&peer).unwrap();
        let older: OlderReportPart = serde_json::from_value(with_date.clone()).unwrap();
        assert_eq!(serde_json::to_value(older).unwrap(), without_date);
        let from_old_peer: ReportPart = serde_json::from_value(without_date).unwrap();
        let from_new_peer: ReportPart = serde_json::from_value(with_date).unwrap();
        assert_eq!(from_old_peer.disclosures.first_recorded_ms, None);

        let mut local = empty_part(None);
        local.disclosures.first_recorded_ms = Some(20);
        let merged = merge(
            &request("day", &[]),
            30,
            "local",
            BTreeMap::from([
                ("local".into(), local),
                ("older-peer".into(), from_old_peer),
                ("newer-peer".into(), from_new_peer),
            ]),
        )
        .unwrap();
        assert_eq!(merged.report.disclosures.first_recorded_ms, Some(2));
    }

    fn totals_from_rows(part: &mut ReportPart) {
        let mut totals: BTreeMap<Option<String>, FigureSum> = BTreeMap::new();
        for row in &part.rows {
            totals
                .entry(row.currency.clone())
                .or_default()
                .add(&row.figures)
                .unwrap();
        }
        part.totals = totals
            .into_iter()
            .map(|(currency, sum)| ShareTotal {
                currency,
                figures: sum.finish().unwrap(),
            })
            .collect();
    }

    fn usage_row(currency: &str, nanos: i64, input: Option<u64>) -> ShareRow {
        ShareRow {
            bucket_end_ms: DAY_MS,
            grouping: BTreeMap::from([("provider".into(), Some("vendor".into()))]),
            currency: Some(currency.into()),
            figures: Figures {
                list_value: ExactListValue {
                    numerator: 400_000,
                    not_yet_valued_hours: 1,
                    base_rate_tier_untested_tokens: 2,
                    unvalued: crate::valuation::Unvalued {
                        measurements: 1,
                        tokens: 2,
                        by_reason: BTreeMap::from([(crate::valuation::UnvaluedReason::NoRate, 1)]),
                    },
                    ..Default::default()
                },
                tokens: Tokens {
                    counts: crate::runs::Tokens {
                        input,
                        output: Some(0),
                        ..Default::default()
                    },
                    ..Default::default()
                },
                units: vec![Unit(UnitQuantity {
                    role: "media".into(),
                    unit: "second".into(),
                    quantity: input.map(|_| Quantity {
                        units: 7,
                        exponent: -1,
                    }),
                    unknown_quantities: u64::from(input.is_none()),
                })],
                unknown_quantities: BTreeMap::from([("reasoning".into(), 1)]),
                total_nanos: nanos,
                metered_nanos: nanos,
                allowance_credit_nanos: 0,
                events_total: 3,
                events_priced: 2,
                events_unpriced: 1,
                cost_sample_n: 2,
                zero_measurement_events: 1,
            },
            measurements_total: 5,
            unpriced_events_by_reason: BTreeMap::from([("missing".into(), 1)]),
            unpriced_measurements_by_reason: BTreeMap::from([("missing".into(), 2)]),
            fetched: true,
            ..Default::default()
        }
    }

    #[test]
    fn report_fleet_adds_exact_value_and_what_only_one_computer_states() {
        let req = request("day", &["provider"]);
        let mut a = empty_part(None);
        let mut b = empty_part(None);
        a.rows = vec![usage_row("USD", 20, Some(12)), usage_row("EUR", 5, Some(3))];
        b.rows = vec![usage_row("USD", -3, None), usage_row("EUR", 2, Some(0))];
        for (box_part, clock, stamps) in [(&mut a, 17, 1), (&mut b, 13, 2)] {
            totals_from_rows(box_part);
            box_part.disclosures.rate_staleness.oldest_resolved_at_ms = Some(clock);
            box_part.disclosures.rate_staleness.priced_measurements = 3;
            box_part.disclosures.rate_staleness.measurements_total = 10;
            box_part.disclosures.undated.events_undated = 1;
            box_part.disclosures.undated.events_report_total = 7;
            box_part
                .disclosures
                .undated
                .reasons
                .insert("missing_occurred_at".into(), 1);
            box_part.disclosures.attribution_coverage = Some(Coverage(AttributionCoverage {
                attributed_calls: 2,
                unattributed_calls: 4,
                stamp_disagreement_calls: stamps,
            }));
        }
        a.disclosures.hierarchy_resolution = Some(Hierarchy(Availability::Available));
        b.disclosures.hierarchy_resolution = Some(Hierarchy(Availability::Unavailable));
        b.disclosures.ingest_freshness.status = Availability::Available;
        b.disclosures.ingest_freshness.reason = None;
        b.data_through_ms = Some(7);

        let wire = serde_json::to_value(&a).unwrap();
        assert_eq!(wire["rows"][0]["list_value"]["numerator"], "400000");
        assert!(wire["rows"][0].get("deduced").is_none());
        assert!(wire["totals"][0].get("deduced_unspread_nanos").is_none());
        let merged = merge(
            &req,
            100,
            "a",
            BTreeMap::from([("a".into(), round_trip(&a)), ("b".into(), round_trip(&b))]),
        )
        .unwrap();
        let output = serde_json::to_value(merged.report).unwrap();
        for (index, currency, amount, input) in [(0, "EUR", 7, Some(3)), (1, "USD", 17, Some(12))] {
            for entry in [&output["rows"][index], &output["totals"][index]] {
                assert_eq!(entry["currency"], currency);
                assert_eq!(entry["total_nanos"], amount);
                assert_eq!(entry["metered_nanos"], amount);
                assert_eq!(entry["events_total"], 6);
                assert_eq!(entry["events_priced"], 4);
                assert_eq!(entry["events_unpriced"], 2);
                assert_eq!(entry["cost_sample_n"], 4);
                assert_eq!(entry["zero_measurement_events"], 2);
                assert_eq!(entry["tokens"].get("input").and_then(Value::as_u64), input);
                assert_eq!(entry["tokens"]["output"], 0);
                assert_eq!(entry["unknown_quantities"]["reasoning"], 2);
                assert_eq!(entry["list_value"]["nanos"], 1);
                assert_eq!(entry["list_value"]["unvalued"]["by_reason"]["no_rate"], 2);
                assert_eq!(entry["list_value"]["not_yet_valued_hours"], 2);
                assert_eq!(entry["list_value"]["base_rate_tier_untested_tokens"], 4);
            }
            assert_eq!(
                output["rows"][index]["unpriced_events_by_reason"]["missing"],
                2
            );
            assert_eq!(
                output["rows"][index]["unpriced_measurements_by_reason"]["missing"],
                4
            );
            assert_eq!(output["rows"][index]["measurements_total"], 10);
        }
        assert_eq!(
            output["rows"][0]["units"][0]["quantity"],
            json!({"units":14,"exponent":-1})
        );
        // Only one computer states these. The other's calls are counted as unknown.
        assert_eq!(
            output["rows"][1]["units"],
            json!([{"role":"media","unit":"second","quantity":{"units":7,"exponent":-1},
                "unknown_quantities":1}])
        );
        // Nobody states these, so nothing makes them zero.
        for role in ["reasoning", "cache_read", "cache_write"] {
            assert!(output["rows"][1]["tokens"].get(role).is_none(), "{role}");
        }
        assert_eq!(
            output["undated"],
            json!({"events_undated":2,"events_report_total":14,"reasons":{"missing_occurred_at":2}})
        );
        assert_eq!(
            output["rate_staleness"],
            json!({"as_of_ms":100,"oldest_resolved_at_ms":13,"age_ms":87,"priced_measurements":6,"measurements_total":20})
        );
        assert_eq!(output["hierarchy_resolution"], "unavailable");
        assert_eq!(
            output["attribution_coverage"],
            json!({"attributed_calls":4,"unattributed_calls":8,"stamp_disagreement_calls":3})
        );
        assert_eq!(output["ingest_freshness"]["status"], "unavailable");
        let figures = serde_json::to_value(merged.computers).unwrap();
        assert_eq!(figures["b"]["ingest_freshness"]["status"], "available");
        assert_eq!(figures["b"]["data_through_ms"], 7);
        assert_eq!(figures["a"]["totals"][0]["total_nanos"], 5);
        assert_eq!(figures["a"]["totals"][1]["total_nanos"], 20);
        assert_eq!(figures["b"]["totals"][1]["total_nanos"], -3);
        assert_eq!(figures["b"]["totals"][1]["list_value"]["nanos"], 0);
        assert!(figures["b"]["totals"][1].get("deduced").is_none());
    }

    fn vault_record(from: i64, to: Option<i64>, cost: i64) -> Record {
        Record::from(FleetPlanRecord {
            record: PlanRecord::from_share(
                PlanRecordId {
                    ledger: PlanLedger::Credential,
                    provider: "vendor".into(),
                    identity: "oauth:login".into(),
                    effective_from_ms: from,
                },
                to,
                (cost, 9, "USD".into(), "month".into()),
                true,
                Some("login".into()),
            ),
            aliases: vec!["alias".into()],
            person: None,
        })
    }

    #[test]
    fn report_fleet_spreads_one_fee_before_row_rounding_and_folds_rounded_days() {
        let mut a = empty_part(Some((0, 2 * DAY_MS)));
        let mut b = a.clone();
        for (box_part, from, denominator) in [(&mut a, 0, 1), (&mut b, HOUR, 2)] {
            let record = vault_record(from, None, 29);
            let key = record.key.clone();
            box_part.records.push(record);
            for day_start_ms in [0, DAY_MS] {
                let weight = Weight {
                    key: key.clone(),
                    day_start_ms,
                    numerator: 1,
                };
                box_part.weights.push(Weight {
                    numerator: denominator,
                    ..weight.clone()
                });
                box_part.rows.push(ShareRow {
                    bucket_start_ms: day_start_ms,
                    bucket_end_ms: day_start_ms + DAY_MS,
                    weights: vec![weight],
                    ..usage_row("USD", 0, Some(1))
                });
            }
            totals_from_rows(box_part);
        }
        let parts = BTreeMap::from([("a".into(), round_trip(&a)), ("b".into(), round_trip(&b))]);
        let daily = request("day", &["provider"]);
        let daily_report = merge(&daily, 3 * DAY_MS, "a", parts.clone())
            .unwrap()
            .report;
        // Each selected coalesced day earns 29/31 * 2/3 nanos. Each computer's
        // contribution is below half a nano; rounding it individually loses the fee.
        let amounts: Vec<_> = daily_report
            .rows
            .iter()
            .map(|row| row.valuation.deduced.as_ref().unwrap().nanos)
            .collect();
        assert_eq!(amounts, [1, 1]);
        let req = request("range", &["provider"]);
        let from_a = merge(&req, 3 * DAY_MS, "a", parts.clone()).unwrap().report;
        let from_b = merge(&req, 3 * DAY_MS, "b", parts).unwrap().report;
        assert_eq!(
            serde_json::to_vec(&from_a).unwrap(),
            serde_json::to_vec(&from_b).unwrap()
        );
        assert_eq!(from_a.rows.len(), 1);
        assert_eq!(from_a.rows[0].valuation.deduced.as_ref().unwrap().nanos, 2);
        assert_eq!(
            from_a.totals[0]
                .valuation
                .row
                .deduced
                .as_ref()
                .unwrap()
                .nanos,
            1
        );
    }

    #[test]
    fn report_fleet_fee_span_includes_the_gap_between_unbounded_parts() {
        let mut a = empty_part(Some((0, DAY_MS)));
        let b = empty_part(Some((2 * DAY_MS, 3 * DAY_MS)));
        a.records.push(vault_record(DAY_MS, Some(2 * DAY_MS), 31));
        let parts = BTreeMap::from([("a".into(), round_trip(&a)), ("b".into(), round_trip(&b))]);
        let merged = merge(&request("day", &[]), 4 * DAY_MS, "a", parts).unwrap();
        assert!(merged.report.rows.is_empty());
        assert_eq!(merged.report.totals.len(), 1);
        assert_eq!(
            merged.report.totals[0].valuation.deduced_unspread_nanos,
            Some(1)
        );
        assert!(merged.computers["a"].totals.is_empty());
    }

    #[test]
    fn report_fleet_conflict_diagnostics_are_visible_without_usd_usage() {
        let req = request("day", &[]);
        let mut a = empty_part(Some((0, DAY_MS)));
        let mut b = a.clone();
        for (part, currency, cost) in [(&mut a, "EUR", 31), (&mut b, "USD", 62)] {
            let record = PlanRecord::from_share(
                PlanRecordId {
                    ledger: PlanLedger::Account,
                    provider: "vendor".into(),
                    identity: "login".into(),
                    effective_from_ms: 0,
                },
                None,
                (cost, 9, currency.into(), "month".into()),
                false,
                None,
            );
            part.records.push(Record::from(FleetPlanRecord {
                record,
                aliases: vec![],
                person: None,
            }));
        }
        let parts = BTreeMap::from([("a".into(), round_trip(&a)), ("b".into(), round_trip(&b))]);
        for asking in ["a", "b"] {
            let output = merge(&req, 2 * DAY_MS, asking, parts.clone())
                .unwrap()
                .report;
            assert!(output.rows.is_empty());
            assert_eq!(output.totals.len(), 1);
            let total = &output.totals[0];
            assert_eq!(total.currency.as_deref(), Some("USD"));
            assert_eq!(total.valuation.deduced_unspread_nanos, Some(0));
            assert_eq!(total.valuation.deduced_conflict_plans, Some(1));
            assert_eq!(total.valuation.deduced_non_usd_plans, Some(1));
        }
    }

    #[test]
    fn report_fleet_deduplicates_pending_days_but_uses_all_contributions_fetched_flags() {
        let req = request("day", &["plan"]);
        let mut a = empty_part(Some((0, DAY_MS)));
        let record = vault_record(0, None, 31);
        let row = ShareRow {
            grouping: BTreeMap::from([("plan".into(), Some("vendor".into()))]),
            weights: vec![Weight {
                key: record.key.clone(),
                day_start_ms: 0,
                numerator: 1,
            }],
            ..usage_row("USD", 0, Some(1))
        };
        a.weights.clone_from(&row.weights);
        a.rows.push(row);
        a.records.push(record);
        totals_from_rows(&mut a);
        let mut b = a.clone();
        b.not_current.push(NotCurrent(PoolDay {
            day_start_ms: 0,
            pool: "vendor".into(),
        }));
        for (fetched, plan) in [(true, "vendor"), (false, "pending")] {
            b.rows[0].fetched = fetched;
            let merged = merge(
                &req,
                2 * DAY_MS,
                "a",
                BTreeMap::from([("a".into(), round_trip(&a)), ("b".into(), round_trip(&b))]),
            )
            .unwrap();
            let row = &merged.report.rows[0];
            assert_eq!(merged.report.rows.len(), 1);
            assert_eq!(row.grouping["plan"].as_deref(), Some(plan));
            let deduced = row.valuation.deduced.as_ref().unwrap();
            assert_eq!(deduced.pending_days, 1);
            assert_eq!(deduced.nanos, 0);
            assert_eq!(
                merged.report.totals[0].valuation.deduced_unspread_nanos,
                Some(0)
            );
        }
    }

    fn record_call(conn: &mut Connection, id: &str, at: Option<i64>, runner: Option<&str>) {
        let mut event: ingest::EventRecordRequest = serde_json::from_value(json!({
            "producer":"opencode", "producer_ref":id, "provider":"vendor", "model":"A",
            "account_ref":"login", "occurred_at_ms":at, "charge_basis":"subscription_included",
            "measurements":[{"role":"input","unit":"token","kind":"billed","source":"fixture","quantity_units":1,"quantity_exponent":0}]
        })).unwrap();
        event.runner = runner.map(str::to_owned);
        ingest::record_event(conn, &event, 1).unwrap();
    }

    fn summaries(conn: &mut Connection) {
        let mut summary = SummaryMaintenance::default();
        for _ in 0..100 {
            if summary.read_chunk(conn, 10 * DAY_MS).unwrap() {
                let tx = conn.transaction().unwrap();
                summary.publish(&tx, 10 * DAY_MS).unwrap();
                tx.commit().unwrap();
            } else if !summary.has_pending() {
                return;
            }
        }
        panic!("summary work did not drain");
    }

    fn read(conn: &Connection, req: &ReportRequest, now_ms: i64) -> ReportPart {
        let tx = conn.unchecked_transaction().unwrap();
        let part = read_part(&tx, req, now_ms).unwrap();
        round_trip(&part)
    }

    #[test]
    fn report_fleet_share_reader_exports_sub_nano_value_before_rounding() {
        let history = || {
            serde_json::from_value(json!({
            "source":"fixture", "provider_id":"vendor", "model_id":"A", "fact_prefix":"rate.",
            "eras":[], "served_by_key":{"rate.input":[{"from_ms":0,"until_ms":null,"state":"value",
                "value":{"state":"priced","units":400_000,"exponent":9,"currency":"USD","unit_provenance":{"kind":"stated"}}}]}
        })).unwrap()
        };
        let view = crate::rate_era::fetched(history(), "vendor", "A", None).unwrap();
        let mut a = conn();
        let mut b = conn();
        for computer in [&mut a, &mut b] {
            crate::rate_era::publish(computer, &view, 1).unwrap();
            record_call(computer, "call", Some(1), None);
            // No summary hour is built for this call, so the read values it from
            // the loaded rates rather than from a published summary.
        }
        for grouping in [&["provider"][..], &["alfonso"][..]] {
            let mut req = request("day", grouping);
            req.filters
                .insert("origin".into(), vec![Some("unmanaged".into())]);
            let a = read(&a, &req, DAY_MS);
            let b = read(&b, &req, DAY_MS);
            assert_eq!(a.rows[0].figures.list_value.numerator, 400_000);
            assert_eq!(a.totals[0].figures.list_value.numerator, 400_000);
            let merged = merge(
                &req,
                DAY_MS,
                "a",
                BTreeMap::from([("a".into(), a), ("b".into(), b)]),
            )
            .unwrap();
            assert_eq!(merged.report.rows[0].valuation.list_value.nanos, 1);
            assert_eq!(merged.report.totals[0].valuation.row.list_value.nanos, 1);
            assert_eq!(
                merged.computers["a"].totals[0]
                    .valuation
                    .row
                    .list_value
                    .nanos,
                0
            );
            assert_eq!(
                merged.computers["b"].totals[0]
                    .valuation
                    .row
                    .list_value
                    .nanos,
                0
            );
        }
    }

    #[test]
    fn report_fleet_part_keeps_unfiltered_readiness_shadowed_records_and_hand_history() {
        let mut conn = conn();
        conn.execute("INSERT INTO account_subscription(account_ref,provider,plan_name,recurring_cost_minor,currency,amount_exponent,period,effective_from_ms,effective_to_ms) VALUES('login','vendor','plan',20,'USD',0,'month',?1,NULL),('old','other','plan',20,'USD',0,'month',0,1)", [DAY_MS]).unwrap();
        conn.execute("INSERT INTO credential_subscription(credential_ref,provider,plan_name,recurring_cost_minor,currency,amount_exponent,period,effective_from_ms,effective_to_ms,operator,account_alias_at_open) VALUES('login-key','vendor','plan',20,'USD',0,'month',?1,?2,'vault','login:org'),('login-key','vendor','future',50,'USD',0,'month',?2,NULL,'vault','login:org')", params![DAY_MS, 3 * DAY_MS]).unwrap();
        // A Claude-shaped sign-in: the account `login:org` has the person
        // alias `login`, which carries the hand plan.
        let tx = conn.transaction().unwrap();
        crate::vault_plan::append_in_tx(
            &tx,
            &crate::vault_plan::VaultPlan {
                credential_id: "login-key".into(),
                provider: Some("vendor".into()),
                account_id: Some("login:org".into()),
                person_id: Some("login".into()),
                plan_tier: Some("plan".into()),
                plan_key: Some("vendor/plan".into()),
                source: "operator".into(),
                effective_from_ms: 0,
                observed_at_ms: 0,
            },
        )
        .unwrap();
        tx.commit().unwrap();
        record_call(&mut conn, "excluded", Some(DAY_MS + 1), Some("thalamus"));
        summaries(&mut conn);
        let mut req = request("day", &["provider"]);
        req.filters
            .insert("provider".into(), vec![Some("other".into())]);
        req.from_ms = Some(DAY_MS);
        req.to_ms = Some(2 * DAY_MS);
        let part = read(&conn, &req, 4 * DAY_MS);
        assert!(part.rows.is_empty());
        assert!(part.totals.is_empty());
        assert_eq!(
            part.not_current[0].0,
            PoolDay {
                day_start_ms: DAY_MS,
                pool: "vendor".into()
            }
        );
        assert_eq!(part.records.len(), 3);
        assert!(part
            .records
            .iter()
            .any(|r| r.provider == "other" && r.until_ms == Some(1)));
        let vault = part
            .records
            .iter()
            .find(|r| matches!(r.source, PlanSource::Vault))
            .unwrap();
        assert_eq!(vault.effective_from_ms, DAY_MS);
        assert_eq!(vault.key.plan_account.as_deref(), Some("login:org"));
        assert_eq!(vault.aliases.as_deref(), Some(&[String::from("login")][..]));

        req.from_ms = None;
        req.to_ms = None;
        assert_eq!(read(&conn, &req, 2 * DAY_MS).records.len(), 4);
    }

    #[test]
    fn report_fleet_unbounded_parts_keep_undated_and_future_rows_at_non_utc_edge() {
        let mut a = conn();
        let mut b = conn();
        let edge = DAY_MS - 330 * 60_000;
        record_call(&mut a, "past-side", Some(edge - 1), None);
        record_call(&mut a, "undated", None, None);
        record_call(&mut a, "future-side", Some(edge + 1), None);
        record_call(&mut b, "far-future", Some(2 * DAY_MS), None);
        summaries(&mut a);
        summaries(&mut b);
        let now = 12 * HOUR;
        for grouping in [&["provider"][..], &["alfonso", "provider"][..]] {
            let mut req = request("day", grouping);
            req.timezone = "Asia/Kolkata".into();
            req.filters
                .insert("origin".into(), vec![Some("unmanaged".into())]);
            let a = read(&a, &req, now);
            let b = read(&b, &req, now);
            assert_eq!(
                a.fee_span,
                Some(FeeSpan {
                    start_ms: edge - DAY_MS,
                    end_ms: edge
                })
            );
            assert_eq!(b.fee_span, None, "no fee span does not mean no report rows");
            assert_eq!(b.data_through_ms, Some(2 * DAY_MS + HOUR));
            let output = merge(
                &req,
                now,
                "a",
                BTreeMap::from([("a".into(), a), ("b".into(), b)]),
            )
            .unwrap()
            .report;
            let starts: Vec<_> = output.rows.iter().map(|r| r.bucket_start_ms).collect();
            assert_eq!(starts, [edge - DAY_MS, edge, edge + DAY_MS]);
            assert_eq!(output.disclosures.undated.events_undated, 1);
            assert_eq!(output.disclosures.undated.events_report_total, 4);
            assert_eq!(output.totals[0].events_total, 3);
        }
    }

    pub(super) fn pending_plan_fixture() -> Connection {
        let mut conn = conn();
        conn.execute("INSERT INTO account_subscription(account_ref,provider,plan_name,recurring_cost_minor,currency,amount_exponent,period,effective_from_ms) VALUES('login','vendor','plan',20,'USD',0,'month',0)", []).unwrap();
        record_call(&mut conn, "selected", Some(1), Some("thalamus"));
        record_call(&mut conn, "outside", Some(2 * DAY_MS), None);
        summaries(&mut conn);
        conn
    }

    #[test]
    fn report_fleet_one_matches_local_plan_pending_and_attributed_reports() {
        let conn = pending_plan_fixture();
        let now = 3 * DAY_MS;
        for grouping in [&["plan", "plan_account"][..], &["alfonso"][..]] {
            let mut req = request("range", grouping);
            req.from_ms = Some(0);
            req.to_ms = Some(DAY_MS);
            let part = read(&conn, &req, now);
            assert_eq!(part.data_through_ms, Some(2 * DAY_MS + HOUR));
            assert!(part.rows[0]
                .weights
                .iter()
                .any(|w| w.numerator == 0 && w.key.record.is_some()));
            let expected = spend_report(&conn, &req, now).unwrap();
            if grouping[0] == "plan" {
                assert_eq!(
                    expected.rows[0].grouping["plan"].as_deref(),
                    Some("pending")
                );
                assert!(!part.rows[0].fetched);
                assert_eq!(part.not_current[0].0.pool, "vendor");
            }
            let output = merge(&req, now, "a", BTreeMap::from([("a".into(), part)]))
                .unwrap()
                .report;
            assert_eq!(
                serde_json::to_vec(&output).unwrap(),
                serde_json::to_vec(&expected).unwrap()
            );
        }
    }
}
