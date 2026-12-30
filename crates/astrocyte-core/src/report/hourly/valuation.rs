//! Independent list-value partitions. Recorded spend uses the summary reducer unchanged.
use super::{row_diff::Table, *};
use crate::pricing::EVENT_PRICING_MODE_SQL;
use crate::valuation::{
    list_value_event_with_tiers, EventTokens, ListValue, Unvalued, EVENT_ONE_REQUEST_SQL,
};

// Never serve cached values under a superseded pricing rule, even before the
// refresher has started the rebuild. The rule that prices unreported flex and
// spot at standard kept "served-rates-v1": no flex or spot call had been
// recorded when it shipped, so no cached value changed. Neither did valuing calls
// in price windows change it, because only a few providers have windows: their
// rates are read again after the update, and that queues just their hours.
const VALUATION_FORMAT: &str = "served-rates-v1";

pub(crate) mod execution;
pub mod fees;
pub mod fleet_fees;
mod plans;
pub use plans::{PlanBook, PlanRecord};
pub mod surface;

use crate::usage_origin::{classify, Origin};

/// The immutable primary key of a record in either subscription ledger.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub struct PlanRecordId {
    pub ledger: crate::subscription::PlanLedger,
    pub provider: String,
    pub identity: String,
    pub effective_from_ms: i64,
}

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub struct PlanMember {
    pub plan: String,
    pub plan_account: Option<String>,
    pub record: Option<PlanRecordId>,
}

impl PlanMember {
    fn non_pool(plan: &str) -> Self {
        Self {
            plan: plan.into(),
            plan_account: None,
            record: None,
        }
    }

    fn unmanaged(basis: &str) -> Self {
        Self::non_pool(if basis == "metered_api" {
            "api"
        } else {
            "none"
        })
    }
}

fn key_origin(key: &Key) -> Origin {
    classify(
        key.0[Grouping::Producer as usize]
            .as_deref()
            .unwrap_or_default(),
        key.0[Grouping::Runner as usize].as_deref(),
    )
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct Recorded {
    #[serde(default)]
    pub(super) base_rate_tier_untested_tokens: i64,
    pub(super) cell: Cell,
    pub(super) quantities: Vec<(QuantityKey, Quantity)>,
    pub(super) money: Vec<((i64, String), Money)>,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(crate) struct ValuedCell {
    pub(super) recorded: Recorded,
    pub(super) numerator: i128,
    pub(super) unvalued: Unvalued,
}

type Cells = BTreeMap<(Key, PlanMember), ValuedCell>;

pub(super) const CELLS: Table = Table {
    name: "valuation_cell",
    keys: &["kind", "hour_number", "cell_key"],
    values: &[
        "summary_key",
        "plan",
        "plan_account",
        "plan_record",
        "recorded",
        "list_numerator",
        "unvalued",
    ],
    owned: "kind=?1 AND hour_number=?2",
};

/// Plan membership follows subscription coverage, without rewriting the account
/// or sign-in dimensions recorded by the producer.
pub fn plan_member(
    book: &PlanBook,
    provider: &str,
    basis: &str,
    account: Option<&str>,
    paying_credential: Option<&str>,
    at_ms: Option<i64>,
) -> PlanMember {
    if basis == "metered_api" {
        return PlanMember::non_pool("api");
    }
    at_ms.map_or_else(
        || PlanMember::non_pool("none"),
        |at| book.matching(provider, account, paying_credential, at),
    )
}

fn merge_unvalued(target: &mut Unvalued, value: &Unvalued) -> Result<(), ReportError> {
    add_count(&mut target.measurements, value.measurements)?;
    target.tokens = target
        .tokens
        .checked_add(value.tokens)
        .ok_or(ReportError::Arithmetic)?;
    for (reason, count) in &value.by_reason {
        add_count(target.by_reason.entry(*reason).or_default(), *count)?;
    }
    Ok(())
}

/// Exercise the ordinary reduction without building attribution projections.
/// The caller holds a read snapshot covering rates, plans and ledger rows.
#[cfg(test)]
pub(crate) fn reduce(
    conn: &Connection,
    filter: &str,
    cells: &mut Cells,
) -> Result<(usize, bool), ReportError> {
    reduce_with_book(conn, filter, &PlanBook::load(conn)?, cells, true)
}

#[cfg(test)]
fn legacy_measurement_sql(filter: &str) -> String {
    let quantity = reported_quantity_sql();
    format!(
        "SELECT m.event_key,m.role,m.unit,m.source,m.quantity_units,m.quantity_exponent,
         CASE WHEN {DERIVED_UNPRICED_SQL} THEN 'unpriced' ELSE h.outcome END,{quantity}
         FROM measurement m JOIN usage_event e ON e.event_key=m.event_key
         LEFT JOIN priced_charge h ON h.event_key=m.event_key AND h.role=m.role AND h.unit=m.unit
         AND NOT EXISTS(SELECT 1 FROM priced_charge s WHERE s.supersedes=h.charge_key)
         WHERE m.event_key IN (SELECT event_key FROM usage_event WHERE {filter})
         ORDER BY m.event_key,m.role,m.unit"
    )
}

#[cfg(test)]
thread_local! {
    static LEGACY_MEASUREMENTS: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
    static LEGACY_CONTEXT_TIERS: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

fn load_valuation_ledger(
    conn: &Connection,
    filter: &str,
    quantities: bool,
    credits: Option<&mut credit::LedgerCredits>,
) -> Result<(Ledger, Vec<Vec<ReportedMeasurement>>), ReportError> {
    #[cfg(test)]
    if LEGACY_MEASUREMENTS.get() {
        let ledger =
            load_scoped_ledger_bound(conn, &DIMENSIONS, Some(filter), &[], quantities, credits)?;
        let mut measurements: BTreeMap<i64, Vec<ReportedMeasurement>> = BTreeMap::new();
        let mut statement = conn.prepare(&legacy_measurement_sql(filter))?;
        let mut rows = statement.query([])?;
        while let Some(row) = rows.next()? {
            measurements.entry(row.get(0)?).or_default().push((
                (
                    row.get(1)?,
                    row.get(2)?,
                    row.get(3)?,
                    row.get(4)?,
                    row.get(5)?,
                ),
                row.get::<_, Option<String>>(6)?.as_deref() == Some("covered"),
                row.get(7)?,
            ));
        }
        let measured = ledger
            .events
            .iter()
            .map(|event| measurements.remove(&event.key).unwrap_or_default())
            .collect();
        return Ok((ledger, measured));
    }
    let mut measurements = Vec::new();
    let ledger = load_scoped_ledger_with_measurements(
        conn,
        &DIMENSIONS,
        Some(filter),
        &[],
        quantities,
        credits,
        Some(&mut measurements),
    )?;
    Ok((ledger, measurements))
}

fn reduce_with_book(
    conn: &Connection,
    filter: &str,
    book: &PlanBook,
    cells: &mut Cells,
    paid_extras: bool,
) -> Result<(usize, bool), ReportError> {
    reduce_both(
        conn,
        filter,
        book,
        cells,
        Reduction {
            paid_extras: if paid_extras {
                CreditRead::Selected
            } else {
                CreditRead::None
            },
            ..Default::default()
        },
    )
}

#[derive(Clone, Copy)]
struct LoadedCall<'a> {
    ledger: &'a Ledger,
    event: &'a LedgerEvent,
    credit: Option<&'a Result<crate::paid_extras::PaidExtraContribution, PaidExtraError>>,
}

impl LoadedCall<'_> {
    fn record(self, figures: &mut super::atoms::Figures) -> Result<(), ReportError> {
        figures.observe(self.ledger, self.event)?;
        if let Some(Ok(extra)) = self.credit {
            if self
                .event
                .currency
                .is_none_or(|id| self.ledger.values.name(id) == "USD")
            {
                figures.add_paid_extras(extra.sum)?;
            }
        }
        Ok(())
    }
}

type VisitCall<'a> =
    dyn FnMut(LoadedCall<'_>, PlanMember, Option<ListValue>) -> Result<(), ReportError> + 'a;

#[derive(Default, PartialEq, Eq)]
enum CreditRead {
    #[default]
    None,
    Selected,
    Publish,
}

#[derive(Default)]
struct Reduction<'a> {
    projection: Option<(
        &'a mut attribution::ValuationProjection,
        &'a mut crate::attribution::Resolver,
    )>,
    visit: Option<&'a mut VisitCall<'a>>,
    runs: Option<&'a mut execution::cells::Builder>,
    paid_extras: CreditRead,
}

fn reduce_both(
    conn: &Connection,
    filter: &str,
    book: &PlanBook,
    cells: &mut Cells,
    Reduction {
        projection,
        mut visit,
        mut runs,
        paid_extras,
    }: Reduction<'_>,
) -> Result<(usize, bool), ReportError> {
    let explore = visit.is_none() && runs.is_none();
    let (mut projection, mut maps) = projection.map_or((None, None), |(projection, maps)| {
        (Some(projection), Some(maps))
    });
    use crate::multiplier::ModelResolution;
    use crate::rate_era::{catalog_identity, ModelTimeline};
    let mut credits = credit::LedgerCredits::default();
    let (ledger, measurements) = load_valuation_ledger(
        conn,
        filter,
        !explore,
        (paid_extras != CreditRead::None).then_some(&mut credits),
    )?;
    if paid_extras == CreditRead::Publish {
        credit::check(&credits)?;
    }
    if let Some(runs) = runs.as_deref_mut() {
        runs.begin_chunk(conn, filter)?;
    }
    let stamps = if projection.is_some() || runs.is_some() {
        attribution::stamps(conn, filter)?
    } else {
        attribution::ScopeStamps::default()
    };
    if let Some(resolver) = maps.as_deref_mut() {
        attribution::prefetch_sessions(resolver, conn, &ledger);
    }
    let mut payers = BTreeMap::new();
    let mut stmt = conn.prepare(&format!(
        "SELECT e.event_key,COALESCE(e.resolved_credential,e.auth_selection),
                {EVENT_ONE_REQUEST_SQL},{EVENT_PRICING_MODE_SQL},e.media_facts
         FROM usage_event e LEFT JOIN broca_attempt_detail b ON b.event_key=e.event_key
         LEFT JOIN event_requested_mode r ON r.event_key=e.event_key
         WHERE e.event_key IN (SELECT event_key FROM usage_event WHERE {filter})"
    ))?;
    let mut rows = stmt.query([])?;
    while let Some(row) = rows.next()? {
        payers.insert(
            row.get::<_, i64>(0)?,
            (
                row.get::<_, Option<String>>(1)?,
                row.get::<_, bool>(2)?,
                row.get::<_, Option<String>>(3)?,
                crate::media::read_facts(row, 4)?,
            ),
        );
    }
    let mut timelines = BTreeMap::new();
    let catalog_key = |event: &LedgerEvent| {
        let name = |dimension: Grouping| {
            event.dimensions[dimension as usize].map(|id| ledger.values.name(id))
        };
        catalog_identity(name(Grouping::Provider), name(Grouping::Model))
    };
    for event in &ledger.events {
        if let Some((provider, model)) = catalog_key(event) {
            timelines
                .entry((provider, model))
                .or_insert_with(|| ModelTimeline::load(conn, provider, model));
        }
    }
    let mut members: BTreeMap<(PlanMember, attribution::Attribution), Data> = BTreeMap::new();
    let mut event_members = BTreeMap::new();
    let mut fetched = true;
    let valuation_error = ModelResolution::Unpriceable {
        reason: "valuation_error".into(),
    };
    // The reason with which recorded pricing refuses the same call.
    let no_identity = ModelResolution::Unpriceable {
        reason: crate::pricing::UnpricedReason::MissingCatalogIdentity
            .as_str()
            .into(),
    };
    for (event, measured) in ledger.events.iter().zip(measurements) {
        let key = valuation_key(&ledger, event);
        let (tuple, disagrees) = if let Some(resolver) = maps.as_deref_mut() {
            attribution::resolve(resolver, conn, &ledger, event, &stamps)?
        } else {
            (attribution::Attribution::default(), false)
        };
        let (payer, one_request, mode, media) = payers.remove(&event.key).unwrap_or_default();
        // The generic token valuer knows prompt tiers, modes and cache lifetimes,
        // but not the exact selectors recorded by a media producer.
        let uses_measurement_rate = |unit: &str| {
            crate::catalog_client::RATE_UNITS.contains(&unit)
                || (unit == "token"
                    && media
                        .as_ref()
                        .is_some_and(|facts| !facts.selectors.is_empty()))
        };
        let tokens = EventTokens {
            producer: key.0[Grouping::Producer as usize]
                .clone()
                .unwrap_or_default(),
            provider: key.0[Grouping::Provider as usize]
                .clone()
                .unwrap_or_default(),
            occurred_at_ms: event.occurred_at_ms,
            model: key.0[Grouping::Model as usize].clone(),
            mode,
            one_request,
            roles: measured
                .iter()
                .filter(|((_, unit, _, _, _), _, _)| !uses_measurement_rate(unit))
                .map(|(role, _, _)| role.clone())
                .collect(),
        };
        let basis = key.0[Grouping::ChargeBasis as usize]
            .as_deref()
            .unwrap_or_default();
        let member = if key_origin(&key) == Origin::Unmanaged {
            PlanMember::unmanaged(basis)
        } else {
            plan_member(
                book,
                &tokens.provider,
                basis,
                key.0[Grouping::Account as usize].as_deref(),
                payer.as_deref(),
                event.occurred_at_ms,
            )
        };
        if explore {
            let data = members.entry((member.clone(), tuple.clone())).or_default();
            data.observe_event(&ledger, event, &key, &credits)?;
            if let Some(projected) = projection.as_deref_mut().filter(|_| disagrees) {
                let cell = projected
                    .entry((
                        attribution::AttributionKey::new(&key, &tuple),
                        member.clone(),
                    ))
                    .or_default();
                add_count(&mut cell.stamp_disagreement_calls, 1)?;
            }
            for ((role, unit, _, _, exponent), covered, units) in &measured {
                data.observe_quantity(
                    &key,
                    event.occurred_at_ms.is_some() && event.is_fully_priced(),
                    (
                        unit.clone(),
                        role.clone(),
                        *units,
                        exponent.filter(|_| units.is_some()),
                    ),
                    *covered,
                )?;
            }
            // Only the adjustment scan needs these keys. A zero net amount
            // can still have offsetting adjustments, each with a contribution.
            if event.has_adjustments {
                event_members.insert(event.key, (key.clone(), member.clone(), tuple.clone()));
            }
        }
        let identity = catalog_key(event);
        let timeline = identity.as_ref().and_then(|key| timelines.get(key));
        let (resolution, catalog, context_tiers) = match (timeline, event.occurred_at_ms) {
            _ if identity.is_none() => (Some(&no_identity), None, None),
            (Some(Ok(Some(timeline))), Some(at)) => {
                let (resolution, catalog, context_tiers) = timeline.valuation_at(at);
                (Some(resolution), Some(catalog), Some(context_tiers))
            }
            (Some(Err(_)), Some(_)) => (Some(&valuation_error), None, None),
            _ => (None, None, None),
        };
        let call = LoadedCall {
            ledger: &ledger,
            event,
            credit: credits.get(&event.key),
        };
        // Only a rate that can still arrive holds the hour back.
        if identity.is_some() && (resolution.is_none() || event.occurred_at_ms.is_none()) {
            fetched = false;
            if let Some(runs) = runs.as_deref_mut() {
                runs.observe(conn, call, &stamps, &member, None)?;
            }
            if let Some(visit) = visit.as_deref_mut() {
                visit(call, member, None)?;
            }
            continue;
        }
        let windows = match resolution {
            Some(ModelResolution::Rates(rates)) => rates.windows.as_deref(),
            _ => None,
        };
        #[cfg(test)]
        let context_tiers = context_tiers.filter(|_| !LEGACY_CONTEXT_TIERS.get());
        let mut value = list_value_event_with_tiers(resolution, &tokens, context_tiers)
            .map_err(|_| ReportError::Arithmetic)?;
        for ((role, unit, _, raw_units, raw_exponent), _, _) in measured {
            let Some((units, exponent)) =
                raw_units.zip(raw_exponent).filter(|(units, _)| *units > 0)
            else {
                continue;
            };
            if !uses_measurement_rate(&unit) {
                continue;
            }
            use crate::valuation::UnvaluedReason;
            let result = catalog
                .ok_or(if identity.is_none() {
                    UnvaluedReason::MissingModel
                } else {
                    UnvaluedReason::ValuationError
                })
                .and_then(|rates| {
                    crate::pricing::measurement_list_numerator(
                        rates,
                        &role,
                        &unit,
                        (units, exponent),
                        media.as_ref(),
                        tokens.mode.as_deref(),
                        windows.zip(event.occurred_at_ms),
                    )
                });
            match result {
                Ok(numerator) => sum(&mut value.numerator, numerator)?,
                Err(reason) => value
                    .unvalued
                    .count(&unit, units, reason)
                    .map_err(|_| ReportError::Arithmetic)?,
            }
        }
        if let Some(runs) = runs.as_deref_mut() {
            runs.observe(conn, call, &stamps, &member, Some(&value))?;
        }
        if let Some(visit) = visit.as_deref_mut() {
            visit(call, member, Some(value))?;
            continue;
        }
        if !explore {
            continue;
        }
        let apply = |cell: &mut ValuedCell| -> Result<(), ReportError> {
            cell.recorded.base_rate_tier_untested_tokens = checked_add(
                cell.recorded.base_rate_tier_untested_tokens,
                value.base_rate_tier_untested_tokens,
            )?;
            sum(&mut cell.numerator, value.numerator)?;
            merge_unvalued(&mut cell.unvalued, &value.unvalued)?;
            Ok(())
        };
        apply(cells.entry((key.clone(), member.clone())).or_default())?;
        if let Some(projected) = projection.as_deref_mut() {
            apply(
                &mut projected
                    .entry((attribution::AttributionKey::new(&key, &tuple), member))
                    .or_default()
                    .value,
            )?;
        }
    }
    if !explore {
        return Ok((ledger.events.len(), fetched));
    }
    let mut stmt = conn.prepare(&format!("SELECT event_key,currency,amount_nanos FROM adjustment WHERE event_key IN (SELECT event_key FROM usage_event WHERE {filter})"))?;
    let mut rows = stmt.query([])?;
    while let Some(row) = rows.next()? {
        let (key, member, tuple) = event_members
            .get(&row.get::<_, i64>(0)?)
            .ok_or(ReportError::Integrity("valuation adjustment event absent"))?;
        let money = members
            .get_mut(&(member.clone(), tuple.clone()))
            .ok_or(ReportError::Integrity("valuation member absent"))?
            .money
            .entry((key.clone(), 1, row.get(1)?))
            .or_default();
        sum(&mut money.nanos, i128::from(row.get::<_, i64>(2)?))?;
        add_count(&mut money.contributions, 1)?;
    }
    for ((member, tuple), data) in members {
        for (key, recorded) in data.cells {
            if let Some(projected) = projection.as_deref_mut() {
                let cell = projected
                    .entry((
                        attribution::AttributionKey::new(&key, &tuple),
                        member.clone(),
                    ))
                    .or_default();
                if key.0[Grouping::ChargeBasis as usize].as_deref() == Some("metered_api") {
                    sum(&mut cell.metered, recorded.total)?;
                }
                cell.original_keys.insert(key.clone());
                cell.value.recorded.cell.merge_recorded(&recorded)?;
            }
            cells
                .entry((key, member.clone()))
                .or_default()
                .recorded
                .cell
                .merge_recorded(&recorded)?;
        }
        for ((key, quantity_key), quantity) in data.quantities {
            if let Some(projected) = projection.as_deref_mut() {
                merge_quantity(
                    &mut projected
                        .entry((
                            attribution::AttributionKey::new(&key, &tuple),
                            member.clone(),
                        ))
                        .or_default()
                        .value
                        .recorded
                        .quantities,
                    &quantity_key,
                    &quantity,
                )?;
            }
            merge_quantity(
                &mut cells
                    .entry((key, member.clone()))
                    .or_default()
                    .recorded
                    .quantities,
                &quantity_key,
                &quantity,
            )?;
        }
        for ((key, kind, currency), money) in data.money {
            if let Some(projected) = projection.as_deref_mut() {
                merge_money(
                    &mut projected
                        .entry((
                            attribution::AttributionKey::new(&key, &tuple),
                            member.clone(),
                        ))
                        .or_default()
                        .value
                        .recorded
                        .money,
                    &(kind, currency.clone()),
                    &money,
                )?;
            }
            merge_money(
                &mut cells
                    .entry((key, member.clone()))
                    .or_default()
                    .recorded
                    .money,
                &(kind, currency),
                &money,
            )?;
        }
    }
    Ok((ledger.events.len(), fetched))
}

pub(super) fn merge_quantity(
    values: &mut Vec<(QuantityKey, Quantity)>,
    key: &QuantityKey,
    value: &Quantity,
) -> Result<(), ReportError> {
    if let Some((_, target)) = values.iter_mut().find(|(candidate, _)| candidate == key) {
        target.merge(value)?;
    } else {
        values.push((key.clone(), value.clone()));
        values.sort_by(|a, b| a.0.cmp(&b.0));
    }
    Ok(())
}
pub(super) fn merge_money(
    values: &mut Vec<((i64, String), Money)>,
    key: &(i64, String),
    value: &Money,
) -> Result<(), ReportError> {
    if let Some((_, target)) = values.iter_mut().find(|(candidate, _)| candidate == key) {
        target.merge(value)?;
    } else {
        values.push((key.clone(), value.clone()));
        values.sort_by(|a, b| a.0.cmp(&b.0));
    }
    Ok(())
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Generations {
    rate: i64,
    config: i64,
    plan: i64,
}
fn generations(conn: &Connection) -> Result<Generations, ReportError> {
    Ok(conn.query_row(
        "SELECT rate_generation,config_generation,plan_generation FROM valuation_state WHERE id=1",
        [],
        |r| {
            Ok(Generations {
                rate: r.get(0)?,
                config: r.get(1)?,
                plan: r.get(2)?,
            })
        },
    )?)
}

#[derive(PartialEq, Eq)]
enum BuildState {
    Reading,
    Ready,
    CreditFault,
}

struct Pending {
    hour: Hour,
    revision: i64,
    attribution_revision: i64,
    attribution: attribution::ValuationProjection,
    attribution_resolver: crate::attribution::Resolver,
    attribution_deferred: bool,
    main: bool,
    generations: Generations,
    after: Option<i64>,
    cells: Cells,
    fetched: bool,
    state: BuildState,
}

/// Independent cursor and queue; callers assign this builder its own time budget.
#[derive(Default)]
pub struct ValuationMaintenance {
    pending: Option<Pending>,
    after: Option<Hour>,
    runs: execution::maintenance::Maintenance,
}

impl ValuationMaintenance {
    /// Idle cycles use a reader snapshot and need no writer transaction.
    pub fn needs_prepare(conn: &Connection) -> Result<bool, ReportError> {
        Ok(conn.query_row("SELECT config<>?1 OR rate_generation<>(SELECT generation FROM rate_cache_state WHERE id=1) FROM valuation_state WHERE id=1",[VALUATION_FORMAT],|r|r.get(0))?)
    }

    /// Synchronize generations and consume indexed rate invalidations atomically.
    pub fn prepare(tx: &Transaction<'_>) -> Result<(), ReportError> {
        if tx.execute("UPDATE valuation_state SET config=?1,config_generation=config_generation+1 WHERE id=1 AND config<>?1",[VALUATION_FORMAT])? != 0 {
            tx.execute(
                "UPDATE valuation_hour SET state='dirty',revision=revision+1",
                [],
            )?;
        }
        let old = generations(tx)?;
        let rate: i64 = tx.query_row(
            "SELECT generation FROM rate_cache_state WHERE id=1",
            [],
            |r| r.get(0),
        )?;
        if rate != old.rate {
            // Publishing even an unfetched hour requires a current summary.
            // Rate invalidation finds those hours by model in summary_cell.
            tx.execute("UPDATE valuation_hour SET state='dirty',revision=revision+1 WHERE kind=0 AND hour_number IN (SELECT hour_number FROM rate_dirty_hour)",[])?;
            tx.execute(
                "UPDATE valuation_state SET rate_generation=?1 WHERE id=1",
                [rate],
            )?;
            tx.execute("DELETE FROM rate_dirty_hour", [])?;
        }
        Ok(())
    }

    pub fn has_pending(&self) -> bool {
        self.pending.is_some() || self.runs.has_pending()
    }

    #[cfg(test)]
    pub(crate) fn has_ready_run_days(&self) -> bool {
        self.runs.has_ready_days()
    }

    pub fn read_chunk(&mut self, conn: &Connection, now_ms: i64) -> Result<bool, ReportError> {
        self.read_chunk_with(conn, now_ms, |work| work())
    }

    /// Apply `run` to a selected valuation or Runs chunk, not to the queue probes.
    /// `run` calls the supplied work exactly once in the same read snapshot.
    pub fn read_chunk_with(
        &mut self,
        conn: &Connection,
        now_ms: i64,
        run: impl FnOnce(&mut ReadChunk<'_>) -> Result<bool, ReportError>,
    ) -> Result<bool, ReportError> {
        if self.runs.has_pending() {
            return self.runs.read_chunk(conn, now_ms, run);
        }
        if self.pending.is_none() {
            let read = |after: Option<Hour>| -> rusqlite::Result<Option<Hour>> {
                let (kind, number) = (after.map(|h| h.kind), after.map(|h| h.number));
                let parameters = params![kind, number, FORMAT];
                let read_hour = |row: &rusqlite::Row<'_>| {
                    Ok(Hour {
                        kind: row.get(0)?,
                        number: row.get(1)?,
                    })
                };
                let main = conn
                    .query_row(
                        &format!(
                            "SELECT v.kind,v.hour_number FROM valuation_hour v
                     JOIN summary_hour s USING(kind,hour_number)
                     WHERE v.state='dirty' AND {CURRENT_SUMMARY}
                       AND (?1 IS NULL OR (v.kind,v.hour_number)>(?1,?2))
                     ORDER BY v.kind,v.hour_number LIMIT 1"
                        ),
                        parameters,
                        read_hour,
                    )
                    .optional()?;
                if main.is_some() {
                    return Ok(main);
                }
                conn.query_row(
                    &format!("SELECT a.kind,a.hour_number FROM attribution_hour a INDEXED BY attribution_valuation_stale
                     JOIN summary_hour s USING(kind,hour_number)
                     WHERE (a.valuation_revision IS NULL OR a.valuation_attribution_revision IS NOT a.revision)
                       AND {CURRENT_SUMMARY} AND (?1 IS NULL OR (a.kind,a.hour_number)>(?1,?2))
                     ORDER BY a.kind,a.hour_number LIMIT 1"),
                    parameters,
                    read_hour,
                ).optional()
            };
            let hour = match read(self.after)? {
                None if self.after.is_some() => read(None)?,
                hour => hour,
            };
            let Some(hour) = hour else {
                return self.runs.read_chunk(conn, now_ms, run);
            };
            self.after = Some(hour);
            self.pending = Some(Pending {
                hour,
                revision: valuation_revision(conn, hour)?,
                attribution_revision: attribution::own_revision(conn, hour)?,
                attribution: attribution::ValuationProjection::new(),
                attribution_resolver: crate::attribution::Resolver::default(),
                attribution_deferred: false,
                main: conn.query_row(
                    "SELECT state='dirty' FROM valuation_hour WHERE kind=?1 AND hour_number=?2",
                    params![hour.kind, hour.number],
                    |r| r.get(0),
                )?,
                generations: generations(conn)?,
                after: None,
                cells: Cells::new(),
                fetched: true,
                state: BuildState::Reading,
            });
        }
        run(&mut || self.reduce_chunk(conn))
    }

    fn reduce_chunk(&mut self, conn: &Connection) -> Result<bool, ReportError> {
        let mut pending = self
            .pending
            .take()
            .ok_or(ReportError::Integrity("valuation build absent"))?;
        let attribution_changed =
            pending.attribution_revision != attribution::own_revision(conn, pending.hour)?;
        if pending.revision != valuation_revision(conn, pending.hour)?
            || (attribution_changed && !pending.main)
            || pending.generations != generations(conn)?
            || pending.generations.rate != cache_generation(conn)?
            || !summary_current(conn, pending.hour)?
        {
            return Ok(false);
        }
        pending.attribution_deferred |= attribution_changed;
        let last = conn.query_row(&page_end_sql(pending.hour, pending.after), [], |r| {
            r.get::<_, Option<i64>>(0)
        })?;
        let count = if let Some(last) = last {
            let result = reduce_both(
                conn,
                &chunk_filter(pending.hour, pending.after, last),
                &PlanBook::load(conn)?,
                &mut pending.cells,
                Reduction {
                    projection: Some((&mut pending.attribution, &mut pending.attribution_resolver)),
                    paid_extras: CreditRead::Publish,
                    ..Default::default()
                },
            );
            if result.as_ref().is_err_and(PaidExtraError::is_integrity) {
                // A revaluation can discover a fault before the summary audit.
                // Queue a revision-checked invalidation instead of retrying the
                // same hour ahead of unrelated valuation and Runs work.
                pending.state = BuildState::CreditFault;
                self.pending = Some(pending);
                return Ok(true);
            }
            let (count, fetched) = result?;
            pending.fetched &= fetched;
            count
        } else {
            0
        };
        pending.after = last;
        let ready = count < CHUNK;
        if ready {
            pending.state = BuildState::Ready;
        }
        // Bound publication just as summaries do. An oversized hour remains
        // pending rather than monopolizing the writer with an unbounded commit.
        let main_rows = pending
            .cells
            .values()
            .map(|cell| 1 + cell.recorded.quantities.len() + cell.recorded.money.len())
            .sum::<usize>();
        pending.attribution_deferred |=
            pending.main && main_rows + pending.attribution.len() > MAX_PUBLICATION_ROWS;
        if (if pending.main {
            main_rows
        } else {
            pending.attribution.len()
        }) > MAX_PUBLICATION_ROWS
        {
            return Ok(false);
        }
        self.pending = Some(pending);
        Ok(ready)
    }

    pub fn publish(&mut self, tx: &Transaction<'_>) -> Result<bool, ReportError> {
        if self.runs.has_pending() {
            return self.runs.publish(tx);
        }
        let Some(pending) = self.pending.take() else {
            return Ok(false);
        };
        let attribution_changed =
            pending.attribution_revision != attribution::own_revision(tx, pending.hour)?;
        if pending.state == BuildState::Reading
            || pending.revision != valuation_revision(tx, pending.hour)?
            || (attribution_changed && !pending.main)
            || pending.generations != generations(tx)?
            || pending.generations.rate != cache_generation(tx)?
            || !summary_current(tx, pending.hour)?
        {
            return Ok(false);
        }
        let h = pending.hour;
        if pending.state == BuildState::CreditFault {
            requeue_summary(tx, h)?;
            return Ok(false);
        }
        // A rebuild for a new owner can discover a withdrawn rate before its
        // replacement arrives. Retire the ordinary weights in the same commit.
        if pending.main || !pending.fetched {
            let mut rows = Vec::new();
            if pending.fetched {
                for ((key, member), cell) in pending.cells {
                    rows.push(vec![
                        h.kind.into(),
                        h.number.into(),
                        encode(&(&key, &member))?.into(),
                        encode(&key)?.into(),
                        member.plan.into(),
                        member.plan_account.into(),
                        member.record.as_ref().map(encode).transpose()?.into(),
                        encode(&cell.recorded)?.into(),
                        cell.numerator.to_string().into(),
                        encode(&cell.unvalued)?.into(),
                    ]);
                }
            }
            CELLS.publish(tx, params![h.kind, h.number], rows)?;
            tx.execute("UPDATE valuation_hour SET rate_generation=?3,config_generation=?4,plan_generation=?5,state=?6 WHERE kind=?1 AND hour_number=?2",params![h.kind,h.number,pending.generations.rate,pending.generations.config,pending.generations.plan,if pending.fetched {"built"} else {"not_yet_valued"}])?;
        }
        if !pending.attribution_deferred && !attribution_changed {
            attribution::replace_valuation(
                tx,
                h,
                pending.revision,
                pending.attribution_revision,
                pending.attribution,
                pending.fetched,
            )?;
        }
        Ok(true)
    }
}

fn cache_generation(conn: &Connection) -> Result<i64, ReportError> {
    Ok(conn.query_row(
        "SELECT generation FROM rate_cache_state WHERE id=1",
        [],
        |r| r.get(0),
    )?)
}

// The model-to-hour invalidation lookup uses summary cells. Persisting a
// valuation ahead of its summary could hide a newly added model from that lookup.
// An already queued summary must rebuild first even if it kept its revision.
const CURRENT_SUMMARY: &str = "s.built_revision IS s.revision AND s.format_version IS ?3
    AND NOT EXISTS (SELECT 1 FROM summary_dirty_hour d
                    WHERE d.kind=s.kind AND d.hour_number=s.hour_number)";

fn summary_current(conn: &Connection, hour: Hour) -> Result<bool, ReportError> {
    Ok(conn.query_row(
        &format!("SELECT {CURRENT_SUMMARY} FROM summary_hour s WHERE kind=?1 AND hour_number=?2"),
        params![hour.kind, hour.number, FORMAT],
        |r| r.get(0),
    )?)
}

fn valuation_revision(conn: &Connection, hour: Hour) -> Result<i64, ReportError> {
    Ok(conn.query_row(
        "SELECT revision FROM valuation_hour WHERE kind=?1 AND hour_number=?2",
        params![hour.kind, hour.number],
        |r| r.get(0),
    )?)
}

#[cfg(test)]
mod tests;

#[cfg(test)]
pub(in crate::report) use tests::capture_report_sql;
