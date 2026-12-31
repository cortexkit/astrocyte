use super::*;
use crate::allowance::BilledFraction;
use crate::report::allowances::{self, Adjustment, Projection, ReportBilling};

#[derive(Default)]
pub(super) struct Credits(BTreeMap<BucketKey, allowances::Credits>);

impl Credits {
    pub(super) fn observe(
        &mut self,
        bucket: BucketKey,
        date: NaiveDate,
        key: &str,
        fraction: BilledFraction,
        list: i128,
    ) -> Result<(), ReportError> {
        self.0
            .entry(bucket)
            .or_default()
            .observe(date, key, fraction, list)
    }

    pub(super) fn apply(
        self,
        report: &mut SpendReport,
        grouping: &[String],
    ) -> Result<(), ReportError> {
        if self.0.is_empty() {
            return Ok(());
        }
        let mut credits = self.0;
        let mut total_credit = 0_i128;
        for row in &mut report.rows {
            let Some(groups) = credits.remove(&row_key(row, grouping)) else {
                continue;
            };
            let credit = groups.by_day()?;
            subtract(&mut row.total_nanos, credit)?;
            subtract(&mut row.metered_nanos, credit)?;
            sum(&mut total_credit, credit)?;
        }
        if !credits.is_empty() {
            return Err(ReportError::Integrity(
                "allowance credit without a spend row",
            ));
        }
        if total_credit != 0 {
            let total = report
                .totals
                .iter_mut()
                .find(|total| total.currency.as_deref() == Some("USD"))
                .ok_or(ReportError::Integrity(
                    "allowance credit without USD totals",
                ))?;
            subtract(&mut total.total_nanos, total_credit)?;
            subtract(&mut total.metered_nanos, total_credit)?;
            total.allowance_credit = AllowanceCredit::usd(
                i64::try_from(total_credit).map_err(|_| ReportError::Arithmetic)?,
            );
        }
        Ok(())
    }
}

pub(super) fn metered_usd(key: &Key) -> bool {
    key_origin(key) == Origin::CortexKit
        && key.1.as_deref() == Some("USD")
        && key.0[Grouping::ChargeBasis as usize].as_deref() == Some("metered_api")
}

pub(super) fn needs_base_calls(cells: &Cells) -> bool {
    cells.iter().any(|((key, _), cell)| {
        metered_usd(key) && key.2.is_none() && cell.recorded.cell.heads != 0
    })
}

pub(super) fn ordinary(
    conn: &Connection,
    parsed: &ParsedReport,
    range: (i64, i64),
    billing: ReportBilling<'_>,
    cells: &Cells,
    pending: bool,
    mut observe: impl FnMut(
        &Key,
        &PlanMember,
        NaiveDate,
        &str,
        BilledFraction,
        i128,
    ) -> Result<(), ReportError>,
) -> Result<(), ReportError> {
    if parsed.origin == Origin::Unmanaged {
        return Ok(());
    }
    let (from, to) = range;
    if billing.projection.one_local_day(from, to)? {
        let Some(day) = billing.projection.day(from)? else {
            return Ok(());
        };
        // Older cells never named metered payers. An unnamed cell can
        // conceal an allowance key, so look up the interval's actual calls.
        if !needs_base_calls(cells) {
            let pending_member = PlanMember::non_pool("pending");
            for ((key, member), cell) in cells {
                let member = if pending { &pending_member } else { member };
                if !metered_usd(key)
                    || !selects(parsed, key, member)
                    || cell.recorded.cell.heads == 0
                {
                    continue;
                }
                if let Some(payer) = key.2.as_deref() {
                    match day.lookup(payer) {
                        Some(Adjustment::Conflict(index)) => billing.hit(index),
                        Some(Adjustment::Discount(fraction)) => {
                            observe(
                                key,
                                member,
                                day.date,
                                payer,
                                fraction,
                                cell.recorded.cell.heads,
                            )?;
                        }
                        None => (),
                    }
                }
            }
            return Ok(());
        }
    }
    let member = PlanMember::non_pool(if pending { "pending" } else { "api" });
    base_calls(conn, range, billing.projection, parsed.origin, |call| {
        if selects(parsed, &call.key, &member) {
            match call.adjustment {
                Adjustment::Conflict(index) => billing.hit(index),
                Adjustment::Discount(fraction) => observe(
                    &call.key,
                    &member,
                    call.date,
                    call.payer,
                    fraction,
                    call.event.priced_nanos,
                )?,
            }
        }
        Ok(())
    })
}

fn subtract(value: &mut i64, credit: i128) -> Result<(), ReportError> {
    *value = i64::try_from(
        i128::from(*value)
            .checked_sub(credit)
            .ok_or(ReportError::Arithmetic)?,
    )
    .map_err(|_| ReportError::Arithmetic)?;
    Ok(())
}

pub(super) struct Call<'a> {
    pub(super) ledger: &'a Ledger,
    pub(super) event: &'a LedgerEvent,
    pub(super) key: Key,
    pub(super) date: NaiveDate,
    pub(super) payer: &'a str,
    pub(super) adjustment: Adjustment,
}

pub(super) fn base_calls(
    conn: &Connection,
    (from, to): (i64, i64),
    projection: Projection<'_>,
    origin: Origin,
    mut observe: impl FnMut(Call<'_>) -> Result<(), ReportError>,
) -> Result<(), ReportError> {
    if origin == Origin::Unmanaged {
        return Ok(());
    }
    let keys = projection.interval_keys(from, to)?;
    if keys.is_empty() {
        return Ok(());
    }
    let ids = serde_json::to_string(&keys)
        .map_err(|_| ReportError::Integrity("invalid allowance key"))?;
    let ledger = load_base_calls(conn, (from, to), Some(ids))?;
    for (event, payer) in paying_calls(&ledger) {
        let at = event
            .occurred_at_ms
            .ok_or(ReportError::Integrity("undated call in allowance scan"))?;
        let Some(day) = projection.day(at)? else {
            continue;
        };
        let Some(adjustment) = day.lookup(payer) else {
            continue;
        };
        observe(Call {
            ledger: &ledger,
            event,
            key: valuation_key(&ledger, event),
            date: day.date,
            payer,
            adjustment,
        })?;
    }
    Ok(())
}

pub(in crate::report::hourly) fn load_base_calls(
    conn: &Connection,
    (from, to): (i64, i64),
    keys: Option<String>,
) -> Result<Ledger, ReportError> {
    let managed = crate::usage_origin::event_sql(Origin::CortexKit);
    let mut args = vec![from.into(), to.into()];
    let payer = if let Some(keys) = keys {
        args.push(keys.into());
        "COALESCE(resolved_credential,auth_selection) IN (SELECT value FROM json_each(?3))"
    } else {
        "COALESCE(resolved_credential,auth_selection) IS NOT NULL"
    };
    let filter = format!(
        "charge_basis='metered_api' AND occurred_at_ms>=?1 AND occurred_at_ms<?2
              AND {payer} AND {managed}"
    );
    load_scoped_ledger_bound(conn, &DIMENSIONS, Some(&filter), &args, false, None)
}

pub(in crate::report::hourly) fn paying_calls(
    ledger: &Ledger,
) -> impl Iterator<Item = (&LedgerEvent, &str)> {
    ledger.events.iter().filter_map(|event| {
        if event.priced_nanos == 0 || event.currency.map(|id| ledger.values.name(id)) != Some("USD")
        {
            return None;
        }
        let payer = ledger.values.name(event.paying_credential?);
        Some((event, payer))
    })
}
