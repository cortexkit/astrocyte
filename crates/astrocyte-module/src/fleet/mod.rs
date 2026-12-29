//! Discovery, share transport, and orchestration of fleet spending reads.

pub(crate) mod client;
mod reads;
pub(crate) mod roster;

#[cfg(any(test, feature = "test-support"))]
pub(crate) mod tests;

pub(crate) use client::FleetClient;
pub(crate) use reads::{
    list_runs, read_first_recorded, read_overview, read_quota, read_report, run_detail,
};
