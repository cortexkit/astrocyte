//! Subset of recorded metered spend paid from plan credit or extra usage.

use rusqlite::types::ValueRef;
use serde::{Deserialize, Serialize};

use crate::{fact::ChargeBasis, plan_credit::PlanCredit, report::ReportError};

/// Recorded amounts before adjustments or allowances, and counts of the calls
/// that incurred them. This classifies spend already counted elsewhere.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct PaidExtras {
    pub nanos: i64,
    pub estimated_nanos: i64,
    pub calls: u64,
    pub estimated_calls: u64,
    pub unpriced_calls: u64,
}

/// Wide intermediate money for grouping and combining subsets across readers.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct PaidExtrasSum {
    pub nanos: i128,
    pub estimated_nanos: i128,
    pub calls: u64,
    pub estimated_calls: u64,
    pub unpriced_calls: u64,
}

impl From<PaidExtras> for PaidExtrasSum {
    fn from(extras: PaidExtras) -> Self {
        Self {
            nanos: i128::from(extras.nanos),
            estimated_nanos: i128::from(extras.estimated_nanos),
            calls: extras.calls,
            estimated_calls: extras.estimated_calls,
            unpriced_calls: extras.unpriced_calls,
        }
    }
}

impl PaidExtrasSum {
    pub(crate) fn add_reported(&mut self, extras: Option<PaidExtras>) -> Result<(), ReportError> {
        if let Some(extras) = extras {
            self.checked_add(extras.into())?;
        }
        Ok(())
    }

    pub fn checked_add(&mut self, other: Self) -> Result<(), ReportError> {
        *self = Self {
            nanos: self
                .nanos
                .checked_add(other.nanos)
                .ok_or(ReportError::Arithmetic)?,
            estimated_nanos: self
                .estimated_nanos
                .checked_add(other.estimated_nanos)
                .ok_or(ReportError::Arithmetic)?,
            calls: self
                .calls
                .checked_add(other.calls)
                .ok_or(ReportError::Arithmetic)?,
            estimated_calls: self
                .estimated_calls
                .checked_add(other.estimated_calls)
                .ok_or(ReportError::Arithmetic)?,
            unpriced_calls: self
                .unpriced_calls
                .checked_add(other.unpriced_calls)
                .ok_or(ReportError::Arithmetic)?,
        };
        Ok(())
    }

    /// Omit the object entirely when the group has no paid calls.
    pub fn finish(self) -> Result<Option<PaidExtras>, ReportError> {
        if self.calls == 0 {
            return Ok(None);
        }
        Ok(Some(PaidExtras {
            nanos: i64::try_from(self.nanos).map_err(|_| ReportError::Arithmetic)?,
            estimated_nanos: i64::try_from(self.estimated_nanos)
                .map_err(|_| ReportError::Arithmetic)?,
            calls: self.calls,
            estimated_calls: self.estimated_calls,
            unpriced_calls: self.unpriced_calls,
        }))
    }
}

/// Uncertainty of the payer and of any current priced charge on one paid call.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct PaidExtra {
    pub payer_is_estimated: bool,
    pub price_is_estimated: bool,
}

impl PaidExtra {
    pub(crate) fn for_paid_mark(mark: Option<PlanCredit>) -> Option<Self> {
        mark.filter(PlanCredit::is_paid).map(|mark| Self {
            payer_is_estimated: mark.provider_paid_credits.is_none(),
            price_is_estimated: false,
        })
    }

    pub(crate) fn observe_priced_head(
        &mut self,
        catalog_entry: ValueRef<'_>,
    ) -> Result<bool, PaidExtraError> {
        let ValueRef::Text(bytes) = catalog_entry else {
            return Err(PaidExtraError::PriceEstimate);
        };
        let price_is_estimated = serde_json::from_slice::<serde_json::Value>(bytes)
            .ok()
            .and_then(|entry| {
                entry
                    .get("credit_billing")?
                    .get("price_is_estimated")?
                    .as_bool()
            })
            .ok_or(PaidExtraError::PriceEstimate)?;
        self.price_is_estimated |= price_is_estimated;
        Ok(price_is_estimated)
    }
}

/// Keep evidence failures with their event so readers can apply their filters
/// before deciding whether to report an integrity error.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) enum PaidExtraError {
    Mark,
    PriceEstimate,
    Arithmetic,
}

impl PaidExtraError {
    const MARK: &'static str = "invalid stored plan credit flags";
    const PRICE_ESTIMATE: &'static str =
        "priced plan credit head lacks a valid price estimate flag";

    pub(crate) fn is_integrity(error: &ReportError) -> bool {
        matches!(
            error,
            ReportError::Integrity(Self::MARK | Self::PRICE_ESTIMATE)
        )
    }
}

impl From<PaidExtraError> for ReportError {
    fn from(error: PaidExtraError) -> Self {
        match error {
            PaidExtraError::Mark => Self::Integrity(PaidExtraError::MARK),
            PaidExtraError::PriceEstimate => Self::Integrity(PaidExtraError::PRICE_ESTIMATE),
            PaidExtraError::Arithmetic => Self::Arithmetic,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct PaidExtraContribution {
    pub(crate) flags: PaidExtra,
    pub(crate) sum: PaidExtrasSum,
}

pub(crate) struct PaidExtraCall {
    flags: PaidExtra,
    nanos: i128,
    estimated_nanos: i128,
}

impl PaidExtraCall {
    pub(crate) fn new(basis: ChargeBasis, mark: Option<PlanCredit>) -> Option<Self> {
        (basis == ChargeBasis::MeteredApi).then_some(Self {
            flags: PaidExtra::for_paid_mark(mark)?,
            nanos: 0,
            estimated_nanos: 0,
        })
    }

    pub(crate) fn observe_priced_head(
        &mut self,
        nanos: i64,
        catalog_entry: ValueRef<'_>,
    ) -> Result<(), PaidExtraError> {
        let price_is_estimated = self.flags.observe_priced_head(catalog_entry)?;
        let nanos = i128::from(nanos);
        self.nanos = self
            .nanos
            .checked_add(nanos)
            .ok_or(PaidExtraError::Arithmetic)?;
        if self.flags.payer_is_estimated || price_is_estimated {
            self.estimated_nanos = self
                .estimated_nanos
                .checked_add(nanos)
                .ok_or(PaidExtraError::Arithmetic)?;
        }
        Ok(())
    }

    pub(crate) fn finish(self, fully_priced: bool) -> PaidExtraContribution {
        PaidExtraContribution {
            flags: self.flags,
            sum: PaidExtrasSum {
                nanos: self.nanos,
                estimated_nanos: self.estimated_nanos,
                calls: 1,
                estimated_calls: u64::from(
                    self.flags.payer_is_estimated || self.flags.price_is_estimated,
                ),
                unpriced_calls: u64::from(!fully_priced),
            },
        }
    }
}
