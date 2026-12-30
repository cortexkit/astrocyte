//! Attribute spend without changing summary_cell or valuation_cell report keys.
use super::*;
use crate::report::allowances::Adjustment;
use crate::report::hourly::attribution::{
    decode_dictionary_tuple, Attribution, AttributionKey, Payload, ProjectedValue,
    ValuationProjection,
};
use crate::usage_origin::{self, Origin};

pub(in crate::report::hourly) mod spans;

pub(crate) const CELLS_SQL:&str="SELECT currency,attribution,provider,model,plan_key,recorded,list_numerator,unvalued FROM attribution_valuation_cell WHERE kind=?1 AND hour_number=?2";
pub(crate) fn hours_sql(refreshing: bool) -> String {
    format!(
        "{} AND s.hour_number BETWEEN ?1 AND ?2 ORDER BY s.hour_number",
        hour_states(refreshing)
    )
}

struct HourStatus {
    hour: Hour,
    clean: bool,
    main_current: bool,
    waiting: bool,
    split_current: bool,
    expected: u64,
}

fn read_hours(
    conn: &Connection,
    cache: &CacheState,
    first: i64,
    last: i64,
) -> Result<Vec<HourStatus>, ReportError> {
    let mut stmt = conn.prepare_cached(&hours_sql(cache.refreshing))?;
    let mut rows = stmt.query(params![first, last])?;
    let mut hours = Vec::new();
    while let Some(row) = rows.next()? {
        let clean = eligible(row.get(1)?, row.get(2)?, row.get(3)?, row.get(4)?);
        let main_current =
            cache.current && clean && row.get::<_, Option<bool>>(5)?.unwrap_or(false);
        let waiting = cache.current && clean && row.get::<_, Option<bool>>(8)?.unwrap_or(false);
        hours.push(HourStatus {
            hour: Hour {
                kind: 0,
                number: row.get(0)?,
            },
            clean,
            main_current,
            waiting,
            split_current: (main_current || waiting)
                && row.get::<_, Option<bool>>(7)?.unwrap_or(false),
            expected: read_sql_integer(row, 6)?,
        });
    }
    Ok(hours)
}

struct Request<'a> {
    raw: &'a ReportRequest,
    parsed: ParsedReport,
}
impl<'a> Request<'a> {
    fn new(raw: &'a ReportRequest) -> Result<Self, ReportError> {
        let mut ordinary = raw.clone();
        if ordinary.grain == "range" {
            ordinary.grain = "day".into();
        }
        ordinary
            .grouping
            .retain(|name| matches!(name.as_str(), "provider" | "model"));
        ordinary
            .filters
            .retain(|name, _| matches!(name.as_str(), "provider" | "model" | "origin"));
        Ok(Self {
            raw,
            parsed: ParsedReport::new(&ordinary)?,
        })
    }
    fn matches_population(&self, key: &AttributionKey) -> bool {
        key.origin == self.parsed.origin
            && self
                .raw
                .filters
                .iter()
                .filter(|(name, _)| matches!(name.as_str(), "provider" | "model"))
                .all(|(name, values)| values.contains(dimension(key, name)))
    }
    fn attribution(&self, key: &AttributionKey) -> bool {
        self.raw
            .filters
            .iter()
            .filter(|(name, _)| analytics::is_attribution_dimension(name))
            .all(|(name, values)| values.contains(dimension(key, name)))
    }
    fn range(&self, conn: &Connection, now: i64) -> Result<(i64, i64), ReportError> {
        if let Some(range) = self.parsed.range {
            return Ok(range);
        }
        let first: Option<i64> = conn.query_row(
            "SELECT MIN(hour_number) FROM summary_hour WHERE kind=0",
            [],
            |r| r.get(0),
        )?;
        let first = first
            .map(|hour| hour.checked_mul(HOUR_MS).ok_or(ReportError::Calendar))
            .transpose()?
            .unwrap_or(now);
        let end = analytics::bounds(now, self.parsed.timezone, self.parsed.grain)?.1;
        Ok((
            analytics::bounds(first, self.parsed.timezone, self.parsed.grain)?
                .0
                .min(end),
            end,
        ))
    }
}
fn dimension<'a>(key: &'a AttributionKey, name: &str) -> &'a Option<String> {
    match name {
        "alfonso" => &key.attribution.alfonso,
        "parent_alfonso" => &key.attribution.parent_alfonso,
        "workload" => &key.attribution.workload,
        "project_id" => &key.attribution.project_id,
        "workspace" => &key.attribution.workspace,
        "device" => &key.attribution.device,
        "provider" => &key.provider,
        "model" => &key.model,
        _ => &None,
    }
}

fn bucket(grouping: &[String], (start_ms, end_ms): (i64, i64), key: &AttributionKey) -> BucketKey {
    BucketKey {
        start_ms,
        end_ms,
        currency: key.currency.clone(),
        grouping: grouping
            .iter()
            .map(|name| (name.clone(), dimension(key, name).clone()))
            .collect(),
    }
}

type ReportCells = Vec<((AttributionKey, PlanMember), ProjectedValue)>;
struct Dictionary<'c> {
    values: Values<'c>,
    tuples: HashMap<i64, (Attribution, Origin)>,
    members: HashMap<String, PlanMember>,
    dimensions: [bool; 2],
}
impl<'c> Dictionary<'c> {
    fn new(conn: &'c Connection, dimensions: [bool; 2]) -> Self {
        Self {
            values: Values::new(conn),
            tuples: HashMap::new(),
            members: HashMap::new(),
            dimensions,
        }
    }

    fn tuple(&mut self, id: i64) -> Result<(Attribution, Origin), ReportError> {
        if let Some(tuple) = self.tuples.get(&id) {
            return Ok(tuple.clone());
        }
        let decoded = self.values.get(id)?;
        let tuple = decode_dictionary_tuple(decoded.as_deref())?;
        self.tuples.insert(id, tuple.clone());
        Ok(tuple)
    }

    fn paid_key(&mut self, call: &paid::StoredCall) -> Result<AttributionKey, ReportError> {
        let (attribution, origin) = self.tuple(call.attribution)?;
        Ok(AttributionKey {
            currency: Some("USD".into()),
            attribution,
            origin,
            provider: if self.dimensions[0] {
                self.values.get(call.provider)?
            } else {
                None
            },
            model: if self.dimensions[1] {
                self.values.get(call.model)?
            } else {
                None
            },
        })
    }
    fn cells(
        &mut self,
        conn: &Connection,
        hour: Hour,
        waiting: bool,
    ) -> Result<ReportCells, ReportError> {
        let mut stmt = conn.prepare_cached(CELLS_SQL)?;
        let rows = stmt.query(params![hour.kind, hour.number])?;
        self.read_cells(rows, waiting)
    }

    fn read_cells(
        &mut self,
        mut rows: rusqlite::Rows<'_>,
        waiting: bool,
    ) -> Result<ReportCells, ReportError> {
        let mut cells = Vec::new();
        while let Some(row) = rows.next()? {
            let (attribution, origin) = self.tuple(row.get(1)?)?;
            let key = AttributionKey {
                currency: self.values.get(row.get(0)?)?,
                attribution,
                origin,
                provider: if waiting || self.dimensions[0] {
                    self.values.get(row.get(2)?)?
                } else {
                    None
                },
                model: if waiting || self.dimensions[1] {
                    self.values.get(row.get(3)?)?
                } else {
                    None
                },
            };
            let encoded_member = required_text_column(row, 4)?;
            let member = if let Some(member) = self.members.get(encoded_member) {
                member.clone()
            } else {
                let member: PlanMember = decode(encoded_member)?;
                self.members
                    .insert(encoded_member.to_owned(), member.clone());
                member
            };
            let payload: Payload = decode(required_text_column(row, 5)?)?;
            let numerator = required_text_column(row, 6)?
                .parse()
                .map_err(|_| ReportError::Integrity("invalid attribution numerator"))?;
            let unvalued = decode(required_text_column(row, 7)?)?;
            cells.push((
                (key, member),
                ProjectedValue {
                    value: ValuedCell {
                        recorded: payload.recorded,
                        numerator,
                        unvalued,
                    },
                    metered: payload.metered,
                    stamp_disagreement_calls: payload.stamp_disagreement_calls,
                    original_keys: payload.pending_keys,
                },
            ));
        }
        Ok(cells)
    }
}
struct Live<'c> {
    conn: &'c Connection,
    plans: &'c PlanBook,
    resolver: crate::attribution::Resolver,
}
impl Live<'_> {
    fn cells(&mut self, filter: &str) -> Result<(ReportCells, bool), ReportError> {
        let mut ordinary = Cells::new();
        let mut projection = ValuationProjection::new();
        let (_, fetched) = reduce_both(
            self.conn,
            filter,
            self.plans,
            &mut ordinary,
            Reduction {
                projection: Some((&mut projection, &mut self.resolver)),
                paid_extras: CreditRead::Selected,
                ..Default::default()
            },
        )?;
        Ok((projection.into_iter().collect(), fetched))
    }
}
fn population(cells: &ReportCells) -> Result<u64, ReportError> {
    cells.iter().try_fold(0_u64, |sum, (_, cell)| {
        sum.checked_add(cell.value.recorded.cell.events)
            .ok_or(ReportError::Arithmetic)
    })
}

fn current_cells(cells: &ReportCells, expected: u64, valued: bool) -> Result<bool, ReportError> {
    Ok(population(cells)? == expected
        && cells
            .iter()
            .all(|(_, cell)| cell.original_keys.is_empty() == valued))
}
fn members(
    cell: &ProjectedValue,
    member: &PlanMember,
    pending: bool,
    live: &Live<'_>,
    hour: Hour,
    starts: &BTreeSet<i64>,
) -> Result<BTreeSet<PlanMember>, ReportError> {
    if !pending {
        return Ok(BTreeSet::from([member.clone()]));
    }
    let mut members = BTreeSet::new();
    for key in &cell.original_keys {
        members.extend(summary_members(live.plans, key, hour, starts)?);
    }
    if members.is_empty() {
        members.insert(member.clone());
    }
    Ok(members)
}

#[derive(Default)]
struct Population {
    totals: BTreeMap<Option<String>, Accumulator>,
    coverage: AttributionCoverage,
    staleness: Cell,
}

struct Output<'a> {
    grouping: &'a [String],
    buckets: BTreeMap<BucketKey, Accumulator>,
    credits: credits::Credits,
}

struct AllowanceRead<'a> {
    billing: ReportBilling<'a>,
    paid: BTreeMap<i64, paid::StoredPart>,
}

impl AllowanceRead<'_> {
    fn observe(
        &self,
        live: &mut Live<'_>,
        dictionary: &mut Dictionary<'_>,
        request: &Request<'_>,
        outputs: &mut [Output<'_>],
        range: (i64, i64),
        bounds: (i64, i64),
    ) -> Result<(), ReportError> {
        let mut observe = |key: &AttributionKey, date, payer: &str, adjustment, nanos| {
            if request.matches_population(key) && request.attribution(key) {
                match adjustment {
                    Adjustment::Conflict(index) => self.billing.hit(index),
                    Adjustment::Discount(fraction) => {
                        for output in &mut *outputs {
                            output.credits.observe(
                                bucket(output.grouping, bounds, key),
                                date,
                                payer,
                                fraction,
                                nanos,
                            )?;
                        }
                    }
                }
            }
            Ok(())
        };
        let (at, until) = range;
        let parts = self.paid.range(at..until);
        let mut covered = at;
        for (&start, part) in parts.clone() {
            if start != covered
                || part.end > until
                || !self.billing.projection.one_local_day(start, part.end)?
            {
                break;
            }
            covered = part.end;
        }
        if covered == until {
            for (&start, part) in parts {
                if let Some(day) = self.billing.projection.day(start)? {
                    for call in &part.calls {
                        if let Some(adjustment) = day.lookup(&call.payer) {
                            observe(
                                &dictionary.paid_key(call)?,
                                day.date,
                                &call.payer,
                                adjustment,
                                call.nanos,
                            )?;
                        }
                    }
                }
            }
            return Ok(());
        }
        // Attribute only the allowance calls in uncached hours and partial hours at day boundaries.
        let mut stamps = None;
        credits::base_calls(
            live.conn,
            range,
            self.billing.projection,
            request.parsed.origin,
            |call| {
                let stamps = match &stamps {
                    Some(stamps) => stamps,
                    None => stamps.insert(attribution::credit_stamps(live.conn, call.ledger)?),
                };
                let (tuple, _) = attribution::resolve(
                    &mut live.resolver,
                    live.conn,
                    call.ledger,
                    call.event,
                    stamps,
                )?;
                let key = AttributionKey::new(&call.key, &tuple);
                observe(
                    &key,
                    call.date,
                    call.payer,
                    call.adjustment,
                    call.event.priced_nanos,
                )
            },
        )
    }
}

struct Slice<'a> {
    bounds: (i64, i64),
    hour: Hour,
    pending: bool,
    fetched: bool,
    inferred: &'a BTreeMap<AttributionKey, BTreeSet<PlanMember>>,
}

impl Slice<'_> {
    fn accumulate(
        &self,
        acc: &mut Accumulator,
        key: &AttributionKey,
        member: &PlanMember,
        cell: &ProjectedValue,
    ) -> Result<(), ReportError> {
        acc.observe(
            &cell.value,
            self.hour,
            self.pending,
            member.clone(),
            key.origin,
            true,
        )?;
        acc.unfetched |= !self.fetched;
        sum(&mut acc.spend.metered, cell.metered)?;
        if self.pending {
            for member in self.inferred.get(key).into_iter().flatten() {
                acc.weights.checked_add(
                    DayMember {
                        day_start_ms: day_start(interval(self.hour)?.0),
                        member: member.clone(),
                    },
                    0,
                )?;
            }
        }
        Ok(())
    }
}

impl Population {
    fn observe(
        &mut self,
        request: &Request<'_>,
        outputs: &mut [Output<'_>],
        slice: Slice<'_>,
        cells: &ReportCells,
    ) -> Result<(), ReportError> {
        for ((key, member), cell) in cells {
            if !request.matches_population(key) {
                continue;
            }
            let population = cell.value.recorded.cell.events;
            let count = if key.attribution == Attribution::default() {
                &mut self.coverage.unattributed_calls
            } else {
                &mut self.coverage.attributed_calls
            };
            add_count(count, population)?;
            add_count(
                &mut self.coverage.stamp_disagreement_calls,
                cell.stamp_disagreement_calls,
            )?;
            if !request.attribution(key) {
                continue;
            }
            self.staleness.merge(&cell.value.recorded.cell)?;
            let total = self.totals.entry(key.currency.clone()).or_default();
            slice.accumulate(total, key, member, cell)?;
            for output in &mut *outputs {
                let row = output
                    .buckets
                    .entry(bucket(output.grouping, slice.bounds, key))
                    .or_default();
                slice.accumulate(row, key, member, cell)?;
            }
        }
        Ok(())
    }

    fn recorded_totals(&self) -> Result<Vec<SpendTotal>, ReportError> {
        self.totals
            .iter()
            .map(|(currency, acc)| {
                let cell = &acc.spend.population;
                let mut total = empty_total(currency.clone());
                total.total_nanos =
                    i64::try_from(acc.spend.total).map_err(|_| ReportError::Arithmetic)?;
                total.metered_nanos =
                    i64::try_from(acc.spend.metered).map_err(|_| ReportError::Arithmetic)?;
                total.events_total = cell.events;
                total.events_priced = cell.priced;
                total.events_unpriced = cell
                    .events
                    .checked_sub(cell.priced)
                    .ok_or(ReportError::Arithmetic)?;
                total.cost_sample_n = cell.priced;
                total.zero_measurement_events = cell.zero_measurements;
                total.usage = acc.spend.quantities.render()?;
                total.paid_extras = acc.spend.paid_extras.finish()?;
                Ok(total)
            })
            .collect()
    }
}

pub(crate) fn report(
    conn: &Connection,
    raw: &ReportRequest,
    now: i64,
    fold_range: bool,
    billing: &Billing,
) -> Result<SpendReport, ReportError> {
    read(conn, raw, now, billing.into())?.finish(raw, now, fold_range)
}

/// Whether a report by provider or model alone can read the finished days that
/// owner reports keep. They hold both names, in fewer rows than the ordinary
/// hours, whose keys also name folders and logins.
///
/// An owner that became known later leaves the ordinary hours valid. Until the
/// owners' rows have caught up, such an hour would be counted from its calls
/// here, so the ordinary hours answer.
pub(in crate::report) fn answers_ordinary(
    conn: &Connection,
    request: &ReportRequest,
) -> Result<bool, ReportError> {
    let named = |name: &String| matches!(name.as_str(), "provider" | "model");
    if !request.grouping.iter().all(named)
        || !request
            .filters
            .keys()
            .all(|name| named(name) || name == "origin")
    {
        return Ok(false);
    }
    let request = Request::new(request)?;
    let (first, last) = request
        .parsed
        .range
        .map_or((i64::MIN, i64::MAX), |(from, to)| {
            (from.div_euclid(HOUR_MS), (to - 1).div_euclid(HOUR_MS))
        });
    // Historical migration fixtures also read from schemas without spans.
    #[cfg(test)]
    if !conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE name='attribution_span')",
        [],
        |row| row.get::<_, bool>(0),
    )? {
        return Ok(false);
    }
    Ok(conn
        .prepare_cached(
            "SELECT EXISTS(SELECT 1 FROM attribution_span
                WHERE first_hour BETWEEN ?1 AND ?2 AND built=1)
             AND NOT EXISTS(SELECT 1 FROM attribution_hour a JOIN valuation_hour v USING(kind,hour_number)
                WHERE a.kind=0 AND a.hour_number BETWEEN ?1 AND ?2 AND v.state='built'
                  AND (a.valuation_revision IS NOT v.revision OR a.valuation_attribution_revision IS NOT a.revision))",
        )?
        .query_row(
            params![first, last],
            |row| row.get(0),
        )?)
}

pub(in crate::report) fn read(
    conn: &Connection,
    raw: &ReportRequest,
    now: i64,
    billing: ReportBilling<'_>,
) -> Result<ReportRead, ReportError> {
    let request = Request::new(raw)?;
    let projected = project(conn, &request, std::slice::from_ref(raw), now, billing)?;
    Ok(ReportRead {
        output: projected
            .outputs
            .into_iter()
            .next()
            .ok_or(ReportError::Integrity("missing attribution projection"))?,
        totals: projected.totals,
        inputs: projected.inputs,
    })
}

pub(in crate::report) struct Batch<'a> {
    common: Request<'a>,
    requests: &'a [ReportRequest],
}

impl<'a> Batch<'a> {
    pub(in crate::report) fn new(requests: &'a [ReportRequest]) -> Result<Self, ReportError> {
        fn validate(raw: &ReportRequest) -> Result<Request<'_>, ReportError> {
            if !analytics::attribution_request(raw)? || raw.grouping.len() != 1 {
                return Err(ReportError::Integrity(
                    "expected one attribution report dimension",
                ));
            }
            let request = Request::new(raw)?;
            if request.parsed.range.is_none()
                || !matches!(request.parsed.grain, Grain::Day | Grain::Hour)
            {
                return Err(ReportError::Refused(ReportRefusal::InvalidRange));
            }
            Ok(request)
        }

        let Some((first, rest)) = requests.split_first() else {
            return Err(ReportError::Integrity("empty attribution report batch"));
        };
        if requests.len() > 5 {
            return Err(ReportError::Integrity(
                "too many attribution report breakdowns",
            ));
        }
        let common = validate(first)?;
        for raw in rest {
            let request = validate(raw)?;
            if raw.filters != first.filters {
                return Err(ReportError::Integrity(
                    "attribution reports must share filters",
                ));
            }
            if request.parsed.timezone != common.parsed.timezone
                || request.parsed.grain != common.parsed.grain
                || request.parsed.range != common.parsed.range
            {
                return Err(ReportError::Integrity(
                    "attribution reports must share timezone, grain and bounds",
                ));
            }
        }
        Ok(Self { common, requests })
    }

    pub(in crate::report) fn first(&self) -> &'a ReportRequest {
        self.common.raw
    }

    pub(in crate::report) fn reports(
        self,
        conn: &Connection,
        now: i64,
        billing: &Billing,
    ) -> Result<Vec<SpendReport>, ReportError> {
        let read = project(conn, &self.common, self.requests, now, billing.into())?;
        let fees = read.inputs.fee_view(
            self.first(),
            now,
            &read.totals,
            read.outputs.first().is_some_and(ReportOutput::has_usd),
        )?;
        self.requests
            .iter()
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
        let read = project(conn, &self.common, self.requests, now, billing)?;
        let fees = read.inputs.part_fees(conn)?;
        Ok(self
            .requests
            .iter()
            .zip(read.outputs)
            .zip(std::iter::repeat_n(fees, self.requests.len()))
            .map(|((request, output), fees)| output.into_part(request, &read.totals, fees))
            .collect())
    }
}

struct ProjectionRead {
    outputs: Vec<ReportOutput>,
    totals: BTreeMap<Option<String>, Accumulator>,
    inputs: ReportInputs,
}

#[cfg(test)]
thread_local! {
    pub(in crate::report) static PROJECTION_READS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

fn project(
    conn: &Connection,
    request: &Request<'_>,
    projections: &[ReportRequest],
    now: i64,
    billing: ReportBilling<'_>,
) -> Result<ProjectionRead, ReportError> {
    #[cfg(test)]
    PROJECTION_READS.set(PROJECTION_READS.get() + 1);

    let origin_sql = usage_origin::event_sql(request.parsed.origin);
    let (from, to) = request.range(conn, now)?;
    let cache = valuation_cache_state(conn)?;
    let plans = PlanBook::for_origin(conn, request.parsed.origin)?;
    let book = FeeDays::from_book(&plans, from, to)?;
    let starts = book
        .days
        .iter()
        .filter_map(|fee| {
            fee.key
                .member
                .record
                .as_ref()
                .map(|record| record.effective_from_ms)
        })
        .collect();
    let mut dictionary = Dictionary::new(
        conn,
        ["provider", "model"].map(|dimension| {
            projections
                .iter()
                .flat_map(|projection| &projection.grouping)
                .chain(request.raw.filters.keys())
                .any(|name| name == dimension)
        }),
    );
    let mut live = Live {
        conn,
        plans: &plans,
        resolver: crate::attribution::Resolver::default(),
    };
    let mut population_output = Population::default();
    let mut outputs: Vec<_> = projections
        .iter()
        .map(|projection| Output {
            grouping: &projection.grouping,
            buckets: BTreeMap::new(),
            credits: credits::Credits::default(),
        })
        .collect();
    let mut day = DayWeights::default();
    let first = day_start(from).div_euclid(HOUR_MS);
    let fee_last = (to - 1).div_euclid(DAY_MS) * 24 + 23;
    let last = if request.parsed.range.is_none() {
        conn.query_row(
            "SELECT MAX(hour_number) FROM summary_hour WHERE kind=0",
            [],
            |row| row.get::<_, Option<i64>>(0),
        )?
        .unwrap_or(fee_last)
        .max(fee_last)
    } else {
        request.parsed.last_scan_hour(to)?
    };
    let paid_calls = if request.parsed.origin == Origin::Unmanaged {
        BTreeMap::new()
    } else {
        paid::read_calls(
            conn,
            (from, request.parsed.scan_end(to)?),
            billing.projection,
        )?
    };
    let credit_read = AllowanceRead {
        billing,
        paid: paid_calls,
    };
    let hours = read_hours(conn, &cache, first, last)?;
    let mut ready_spans = spans::eligible_spans(conn, &request.parsed, (from, to), &hours)?;
    let mut index = 0;
    'hours: while let Some(&HourStatus {
        hour,
        clean,
        main_current,
        waiting,
        split_current,
        expected,
    }) = hours.get(index)
    {
        for ready in ready_spans.whole.remove(&index).into_iter().flatten() {
            let cells = spans::read_cells(conn, &mut dictionary, ready.built)?;
            if !current_cells(&cells, ready.expected, true)? {
                continue;
            }
            let (start, _) = ready.built.span.range;
            if request.parsed.origin != Origin::Unmanaged {
                for ((key, member), cell) in &cells {
                    if key.origin != Origin::Unmanaged {
                        day.weights.checked_add(
                            DayMember {
                                day_start_ms: day_start(start),
                                member: member.clone(),
                            },
                            cell.value.numerator,
                        )?;
                    }
                }
            }
            for entry in &hours[index..ready.after] {
                let (at, last) = interval(entry.hour)?;
                let until = last.checked_add(1).ok_or(ReportError::Calendar)?;
                credit_read.observe(
                    &mut live,
                    &mut dictionary,
                    request,
                    &mut outputs,
                    (at, until),
                    ready.bounds,
                )?;
            }
            population_output.observe(
                request,
                &mut outputs,
                Slice {
                    bounds: ready.bounds,
                    hour,
                    pending: false,
                    fetched: true,
                    inferred: &BTreeMap::new(),
                },
                &cells,
            )?;
            index = ready.after;
            continue 'hours;
        }
        index += 1;
        let (start, last) = interval(hour)?;
        let end = last.checked_add(1).ok_or(ReportError::Calendar)?;
        let cached = if split_current {
            // Match the exact attribution keys of any partial hour read below.
            Some(dictionary.cells(conn, hour, waiting)?)
        } else {
            None
        };
        let (cells, fetched) = match cached {
            Some(cells) if current_cells(&cells, expected, main_current)? => (cells, main_current),
            _ => live.cells(&hour.filter())?,
        };
        let pending = if clean && !main_current {
            true
        } else {
            !fetched
        };
        let mut inferred: BTreeMap<AttributionKey, BTreeSet<PlanMember>> = BTreeMap::new();
        for ((key, member), cell) in &cells {
            if request.parsed.origin == Origin::Unmanaged || key.origin == Origin::Unmanaged {
                continue;
            }
            if main_current && fetched {
                if hour.number <= fee_last {
                    day.weights.checked_add(
                        DayMember {
                            day_start_ms: day_start(start),
                            member: member.clone(),
                        },
                        cell.value.numerator,
                    )?;
                }
                continue;
            }
            let members = members(cell, member, clean && !main_current, &live, hour, &starts)?;
            for member in &members {
                if hour.number > fee_last {
                    continue;
                }
                add_pending(&mut day, start, member);
            }
            inferred.entry(key.clone()).or_default().extend(members);
        }
        let next_slice = |at| {
            let bounds = analytics::bounds(at, request.parsed.timezone, request.parsed.grain)?;
            let until = analytics::slice_end(
                at,
                end,
                bounds.1,
                request.parsed.timezone,
                request.parsed.grain,
            )?;
            Ok::<_, ReportError>((bounds, until))
        };
        let mut stored_parts = Vec::new();
        if main_current && split_current && fetched {
            if let Some(candidates) = ready_spans.parts.remove(&hour.number) {
                let mut slices = Vec::new();
                let mut at = start;
                while at < end {
                    let (_, until) = next_slice(at)?;
                    slices.push((at, until));
                    at = until;
                }
                if slices.len() > 1 {
                    stored_parts = spans::matching_parts(
                        conn,
                        &mut dictionary,
                        &candidates,
                        &slices,
                        expected,
                    )?;
                }
            }
        }
        let mut stored_parts = stored_parts.iter();
        let mut at = start;
        while at < end {
            let (bounds, until) = next_slice(at)?;
            let stored = stored_parts.next();
            if request.parsed.includes_bucket(bounds.0) {
                credit_read.observe(
                    &mut live,
                    &mut dictionary,
                    request,
                    &mut outputs,
                    (at, until),
                    bounds,
                )?;
                let split;
                let (selected, fetched) = if at == start && until == end {
                    (&cells, fetched)
                } else if let Some(cells) = stored {
                    (cells, true)
                } else {
                    // Calendar seams need only the portion of this one hour;
                    // fee denominators above still use the complete UTC day's
                    // usage for each subscription pool, before any filters.
                    let (split_cells, split_fetched) = live.cells(&format!(
                        "occurred_at_ms>={at} AND occurred_at_ms<{until} AND {origin_sql}"
                    ))?;
                    split = split_cells;
                    (&split, split_fetched)
                };
                population_output.observe(
                    request,
                    &mut outputs,
                    Slice {
                        bounds,
                        hour,
                        pending,
                        fetched,
                        inferred: &inferred,
                    },
                    selected,
                )?;
            }
            at = until;
        }
    }
    let mut undated = UndatedCoverage {
        events_undated: 0,
        events_report_total: population_output.staleness.events,
        reasons: BTreeMap::new(),
    };
    if request.parsed.range.is_none() {
        let (cells, _) = live.cells(&format!("occurred_at_ms IS NULL AND {origin_sql}"))?;
        for ((key, _), cell) in cells {
            if request.matches_population(&key) && request.attribution(&key) {
                cell.value.recorded.cell.selected_paid_extras()?;
                add_count(&mut undated.events_undated, cell.value.recorded.cell.events)?;
                population_output
                    .staleness
                    .merge(&cell.value.recorded.cell)?;
            }
        }
        undated.events_report_total = population_output.staleness.events;
        if undated.events_undated > 0 {
            undated
                .reasons
                .insert("missing_occurred_at".into(), undated.events_undated);
        }
    }
    let report = SpendReport {
        totals: population_output.recorded_totals()?,
        rows: Vec::new(),
        first_recorded_ms: first_recorded_ms(conn, request.parsed.origin)?,
        undated,
        ingest_freshness: load_ingest_freshness(conn)?,
        rate_staleness: population_output.staleness.staleness(now),
        hierarchy_resolution: None,
        // A report without an owner in it says nothing about missing owners.
        attribution_coverage: projections
            .iter()
            .any(|projection| {
                projection
                    .grouping
                    .iter()
                    .chain(request.raw.filters.keys())
                    .any(|name| analytics::is_attribution_dimension(name))
            })
            .then_some(population_output.coverage),
    };
    let reports = std::iter::repeat_n(report, outputs.len());
    let outputs = reports
        .zip(outputs)
        .map(|(mut report, output)| {
            report.rows = output
                .buckets
                .iter()
                .map(|(key, acc)| render_row(key.clone(), acc))
                .collect::<Result<_, _>>()?;
            output.credits.apply(&mut report, output.grouping)?;
            Ok(ReportOutput {
                report,
                buckets: output.buckets,
            })
        })
        .collect::<Result<_, ReportError>>()?;
    Ok(ProjectionRead {
        outputs,
        totals: population_output.totals,
        inputs: ReportInputs {
            day,
            plans,
            fees: book,
            range: request.parsed.range,
        },
    })
}
