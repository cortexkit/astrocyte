#![forbid(unsafe_code)]

//! Shared metering integrations for the daemon and management consumers.
//! Keeping these modules here gives their unit tests one owning test target.

#[doc(hidden)]
pub mod abandoned_read;
mod absent_backoff;
pub mod backup_list;
mod bus_publications;
#[cfg(test)]
mod cache_steps_vectors;
mod capacity_map;
mod catalog_trust;
pub mod causes;
mod charge_basis_cache;
mod charge_resolution;
pub mod config;
mod event_wakes;
mod fleet;
mod fusiform_client;
mod harness_paths;
pub mod managed_settings;
#[cfg(test)]
mod multiplier_report_vectors_tests;
pub mod ops;
mod packed_share;
#[doc(hidden)]
pub mod peer_exchange;
mod qta_client;
mod quota_bus_client;
mod quota_events;
mod quota_history;
mod recent_steps;
mod refresher;
pub mod restore_check;
mod restore_spending;
#[cfg(test)]
mod rewrite_causes_vectors;
#[doc(hidden)]
pub mod route_reply;
mod run_events;
mod run_status;
mod runner_steps;
pub mod runs_feed;
#[cfg(test)]
mod runs_vectors;
mod set_aside_watch;
mod speed;
pub mod spend_limits_feed;
pub mod state;
pub mod step_feed;
#[cfg(test)]
mod step_turn_vectors;
mod wire_map;

pub use refresher::{hydrate_startup, start_refresher, start_refresher_with_media};

#[cfg(test)]
mod route_death_peer;
#[cfg(any(test, feature = "test-support"))]
pub mod test_support;
pub(crate) mod vault_source;
