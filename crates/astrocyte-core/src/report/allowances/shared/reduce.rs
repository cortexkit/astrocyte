use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use chrono::Datelike;

use super::super::Billing;
use super::{Error, Evidence, EvidencePlan, EvidenceState, Month, ReportError, RetainedUsage};
use crate::allowance::Days;

#[cfg(test)]
mod tests;

pub struct SharedBilling {
    pub billing: Billing,
    /// Recorded references in key order, then month order. These pairs carry
    /// no fractions; a reader warns only for pairs with priced usage in its figures.
    pub disputes: Vec<(Arc<str>, Month)>,
}

impl EvidencePlan {
    /// Reduce complete computers, one evidence batch per request in plan order.
    /// Retained usage here is only from computers without a complete live answer.
    pub fn reduce<'a>(
        &self,
        computers: &[Vec<Evidence>],
        retained: impl IntoIterator<Item = RetainedUsage<'a>>,
    ) -> Result<SharedBilling, Error> {
        for batches in computers {
            if batches.len() != self.requests().len()
                || batches
                    .iter()
                    .zip(self.requests())
                    .any(|(batch, request)| batch.request() != request)
            {
                return Err(Error::Invalid("incomplete shared allowance evidence"));
            }
        }
        let mut silent = BTreeMap::<&str, BTreeSet<Month>>::new();
        for usage in retained.into_iter().filter(RetainedUsage::positive) {
            silent
                .entry(usage.credential)
                .or_default()
                .insert(usage.month);
        }
        let mut billing = Billing::in_zone(self.calendar_zone);
        let mut disputes = Vec::new();
        for (index, request) in self.requests().iter().enumerate() {
            let months = std::iter::successors(Some(request.first()), |month| month.next())
                .take_while(|&month| month <= request.last());
            for (offset, month) in months.enumerate() {
                for (slot, key) in request.credentials().iter().enumerate() {
                    let states = computers
                        .iter()
                        .map(|batches| &batches[index].states(offset)[slot]);
                    let unknown = silent
                        .get(&**key)
                        .is_some_and(|months| months.contains(&month));
                    match agreement(states.clone(), unknown)? {
                        Agreement::NoCredit => (),
                        Agreement::Disputed => disputes.push((Arc::clone(key), month)),
                        Agreement::Active(amount) => {
                            let days = combined_days(states)?;
                            billing.apply_month(
                                key,
                                amount,
                                days.into_iter().map(|(day, quantity)| {
                                    (
                                        month.start().with_day(day).expect("validated usage day"),
                                        quantity,
                                    )
                                }),
                            )?;
                        }
                    }
                }
            }
        }
        disputes.sort_unstable();
        Ok(SharedBilling { billing, disputes })
    }
}

enum Agreement {
    NoCredit,
    Disputed,
    Active(i128),
}

fn agreement<'a>(
    states: impl Iterator<Item = &'a EvidenceState>,
    unknown: bool,
) -> Result<Agreement, ReportError> {
    let mut active = None;
    let mut absent = false;
    for state in states {
        match state {
            EvidenceState::Unused => (),
            EvidenceState::Missing | EvidenceState::Removed => absent = true,
            EvidenceState::Active { setting, .. } => {
                let amount = setting
                    .quantity()
                    .ok_or(ReportError::Integrity("invalid historical allowance"))?;
                let setting = (setting.unit.as_str(), amount);
                if active.is_some_and(|other| other != setting) {
                    return Ok(Agreement::Disputed);
                }
                active = Some(setting);
            }
        }
    }
    Ok(match (active, absent, unknown) {
        (Some(_), true, _) | (Some(_), _, true) | (None, true, true) => Agreement::Disputed,
        (Some((_, amount)), false, false) => Agreement::Active(amount),
        (None, _, _) => Agreement::NoCredit,
    })
}

fn combined_days<'a>(states: impl Iterator<Item = &'a EvidenceState>) -> Result<Days, ReportError> {
    let mut combined = Days::new();
    for state in states {
        if let EvidenceState::Active { days, .. } = state {
            for (&day, &usage) in days {
                let total = combined.entry(day).or_default();
                *total = total.checked_add(usage).ok_or(ReportError::Arithmetic)?;
            }
        }
    }
    Ok(combined)
}
