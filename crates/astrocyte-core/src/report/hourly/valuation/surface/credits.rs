use super::*;
use crate::allowance::BilledFraction;
use crate::report::allowances::Billing;

type Groups = BTreeMap<(NaiveDate, String), (BilledFraction, i128)>;

#[derive(Default)]
pub(super) struct Credits(BTreeMap<BucketKey, Groups>);

impl Credits {
    pub(super) fn observe(
        &mut self,
        bucket: BucketKey,
        date: NaiveDate,
        key: &str,
        fraction: BilledFraction,
        list: i128,
    ) -> Result<(), ReportError> {
        let (_, total) = self
            .0
            .entry(bucket)
            .or_default()
            .entry((date, key.to_owned()))
            .or_insert((fraction, 0));
        sum(total, list)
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
            let mut credit = 0_i128;
            for (fraction, list) in groups.into_values() {
                let billed = fraction.apply(list).map_err(ReportError::Allowance)?;
                sum(
                    &mut credit,
                    list.checked_sub(billed).ok_or(ReportError::Arithmetic)?,
                )?;
            }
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

    pub(super) fn ordinary(
        &mut self,
        conn: &Connection,
        parsed: &ParsedReport,
        range: (i64, i64),
        billing: &Billing,
        cells: &Cells,
        pending: bool,
    ) -> Result<(), ReportError> {
        let (from, to) = range;
        let metered = |key: &Key| {
            key.1.as_deref() == Some("USD")
                && key.0[Grouping::ChargeBasis as usize].as_deref() == Some("metered_api")
        };
        if billing.one_local_day(from, to)? {
            let Some((date, fractions)) = billing.day(from)? else {
                return Ok(());
            };
            // Older cells never named metered payers. An unnamed cell can
            // conceal an allowance key, so look up the interval's actual calls.
            if !cells.iter().any(|((key, _), cell)| {
                metered(key) && key.2.is_none() && cell.recorded.cell.heads != 0
            }) {
                let pending_member = PlanMember::non_pool("pending");
                for ((key, member), cell) in cells {
                    let member = if pending { &pending_member } else { member };
                    if !metered(key)
                        || !selects(parsed, key, member)
                        || cell.recorded.cell.heads == 0
                    {
                        continue;
                    }
                    if let Some((payer, &fraction)) = key
                        .2
                        .as_ref()
                        .and_then(|payer| fractions.get_key_value(payer))
                    {
                        self.observe(
                            bucket(parsed, from, key, member)?,
                            date,
                            payer,
                            fraction,
                            cell.recorded.cell.heads,
                        )?;
                    }
                }
                return Ok(());
            }
        }
        let member = PlanMember::non_pool(if pending { "pending" } else { "api" });
        base_calls(conn, range, billing, |call| {
            if selects(parsed, &call.key, &member) {
                self.observe(
                    bucket(parsed, from, &call.key, &member)?,
                    call.date,
                    call.payer,
                    call.fraction,
                    call.event.priced_nanos,
                )?;
            }
            Ok(())
        })
    }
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
    pub(super) fraction: BilledFraction,
}

pub(super) fn base_calls(
    conn: &Connection,
    (from, to): (i64, i64),
    billing: &Billing,
    mut observe: impl FnMut(Call<'_>) -> Result<(), ReportError>,
) -> Result<(), ReportError> {
    let keys = billing.interval_keys(from, to)?;
    if keys.is_empty() {
        return Ok(());
    }
    let ids = serde_json::to_string(&keys)
        .map_err(|_| ReportError::Integrity("invalid allowance key"))?;
    let ledger = load_scoped_ledger_bound(
        conn, &DIMENSIONS,
        Some("charge_basis='metered_api' AND occurred_at_ms>=?1 AND occurred_at_ms<?2
              AND COALESCE(resolved_credential,auth_selection) IN (SELECT value FROM json_each(?3))"),
        &[from.into(), to.into(), ids.into()], false,
    )?;
    for event in &ledger.events {
        if event.priced_nanos == 0 || event.currency.map(|id| ledger.values.name(id)) != Some("USD")
        {
            continue;
        }
        let at = event
            .occurred_at_ms
            .ok_or(ReportError::Integrity("undated call in allowance scan"))?;
        let Some((date, fractions)) = billing.day(at)? else {
            continue;
        };
        let Some((payer, &fraction)) = event
            .paying_credential
            .and_then(|id| fractions.get_key_value(ledger.values.name(id)))
        else {
            continue;
        };
        observe(Call {
            ledger: &ledger,
            event,
            key: valuation_key(&ledger, event),
            date,
            payer,
            fraction,
        })?;
    }
    Ok(())
}
