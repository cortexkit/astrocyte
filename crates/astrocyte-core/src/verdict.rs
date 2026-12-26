//! Spend before an admission and after replacing its hold reservation.

use crate::budget_holds::ReservationAmounts;

pub mod run_offer;

pub struct SpendProjection {
    pub before_nanos: Option<i128>,
    pub after_nanos: Option<i128>,
}

/// With no prior reservation in this scope and period, pass zero for `replaced`.
pub fn project_spend(
    priced_nanos: i128,
    counted: ReservationAmounts,
    replaced: ReservationAmounts,
    proposed_nanos: i128,
) -> SpendProjection {
    let before_nanos = priced_nanos
        .checked_add(counted.held_nanos)
        .and_then(|total| total.checked_add(counted.estimated_nanos));
    let after_nanos = before_nanos
        .and_then(|total| total.checked_sub(replaced.held_nanos))
        .and_then(|total| total.checked_sub(replaced.estimated_nanos))
        .and_then(|others| others.checked_add(proposed_nanos));
    SpendProjection {
        before_nanos,
        after_nanos,
    }
}
