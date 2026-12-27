use rusqlite::{types::ValueRef, Connection, Row};

use super::{EventLookup, FastMap, LedgerEvent, ReportError};
use crate::{
    paid_extras::{PaidExtraCall, PaidExtraContribution, PaidExtraError},
    plan_credit::PlanCredit,
};

pub(super) type LedgerCredits = FastMap<i64, Result<PaidExtraContribution, PaidExtraError>>;

pub(super) fn check(credits: &LedgerCredits) -> Result<(), ReportError> {
    if let Some(fault) = credits.values().find_map(|extra| extra.as_ref().err()) {
        return Err((*fault).into());
    }
    Ok(())
}

fn credit_sql(filter: Option<&str>) -> String {
    let scope = filter.map_or_else(String::new, |filter| {
        format!(" AND credit.event_key IN (SELECT event_key FROM usage_event WHERE {filter})")
    });
    // Only metered calls with paid plan-credit marks join to priced_charge.
    // The ledger's sequential charge scan never selects catalog_entry.
    format!(
        "SELECT credit.event_key,credit.paid_credits,credit.provider_paid_credits,
                head.charge_nanos,head.catalog_entry
         FROM plan_credit credit
         CROSS JOIN usage_event event ON event.event_key=credit.event_key
         LEFT JOIN priced_charge head ON head.event_key=credit.event_key
             AND event.charge_basis='metered_api'
             AND COALESCE(credit.provider_paid_credits,credit.paid_credits)=1
             AND head.outcome='priced'
             AND NOT EXISTS (SELECT 1 FROM priced_charge next WHERE next.supersedes=head.charge_key)
         WHERE event.charge_basis='metered_api'{scope}
         ORDER BY credit.event_key"
    )
}

struct Call<'a> {
    event: &'a LedgerEvent,
    evidence: Result<Option<PaidExtraCall>, PaidExtraError>,
}

impl Call<'_> {
    fn observe_head(&mut self, row: &Row<'_>) -> Result<(), ReportError> {
        if let Ok(Some(call)) = &mut self.evidence {
            if let Some(nanos) = row.get::<_, Option<i64>>(3)? {
                let catalog = match row.get_ref(4)? {
                    ValueRef::Text(bytes) => Some(bytes),
                    _ => None,
                };
                let nanos = if self.event.currency.is_some() {
                    nanos
                } else {
                    0
                };
                if let Err(fault) = call.observe_priced_head(nanos, catalog) {
                    self.evidence = Err(fault);
                }
            }
        }
        Ok(())
    }

    fn save(self, credits: &mut LedgerCredits) {
        let fully_priced = self.event.is_fully_priced();
        if let Some(evidence) = self.evidence.transpose() {
            credits.insert(
                self.event.key,
                evidence.map(|call| call.finish(fully_priced)),
            );
        }
    }
}

pub(super) fn load(
    conn: &Connection,
    filter: Option<&str>,
    parameters: &[rusqlite::types::Value],
    index: &FastMap<i64, u32>,
    events: &[LedgerEvent],
    credits: &mut LedgerCredits,
) -> Result<(), ReportError> {
    let mut statement = conn.prepare(&credit_sql(filter))?;
    let mut rows = statement.query(rusqlite::params_from_iter(parameters))?;
    let mut lookup = EventLookup::new(index);
    let mut current: Option<Call<'_>> = None;
    while let Some(row) = rows.next()? {
        let key = row.get(0)?;
        if !current.as_ref().is_some_and(|call| call.event.key == key) {
            if let Some(call) = current.take() {
                call.save(credits);
            }
            let event = &events[lookup.find(key)?];
            current = Some(Call {
                event,
                evidence: PlanCredit::read_joined(row, 1)
                    .map(|mark| PaidExtraCall::new(event.charge_basis, mark))
                    .map_err(|_| PaidExtraError::Mark),
            });
        }
        if let Some(call) = &mut current {
            call.observe_head(row)?;
        }
    }
    if let Some(call) = current {
        call.save(credits);
    }
    Ok(())
}

#[cfg(test)]
mod tests;
