#![deny(dead_code, unused_imports)]
//! Astrocyte v2 core identity and storage foundation.
//!
//! Settlement, pricing, statements, subscriptions, reconciliation, reads, and
//! serving are built on top of these producer-neutral records.

pub mod allowance;
#[macro_use]
pub mod app_rules;
pub mod attempt_usage;
pub mod attribution;
pub mod broca;
pub mod budget_fleet;
pub mod budget_holds;
pub mod budget_hours;
pub mod budget_periods;
pub mod budget_totals;
pub mod cache_diagnostics;
mod calendar;
pub mod canon;
pub mod capacity;
pub mod catalog_client;
pub mod catalog_trust;
pub mod charge_basis;
pub mod claude_part;
pub mod clock;
pub mod execution;
pub mod fact;
pub mod fleet_quota;
pub mod fleet_runs;
pub mod ingest;
pub mod issued_numbers;
pub mod media;
pub mod money;
pub mod multiplier;
pub mod opencode_compaction;
pub mod opencode_provider;
pub mod paid_extras;
pub mod plan_credit;
pub mod pricing;
mod project_root;
pub mod quota_history;
pub mod quota_retention;
mod quota_series;
pub mod rate_era;
pub mod reconcile;
pub mod report;
pub mod rewrite_evidence;
pub mod run_event;
pub mod runs;
mod side_calls;
pub mod sign_in_names;
pub mod statement;
pub mod statement_import;
pub mod step_feed;
mod step_tier;
mod step_turn;
pub mod store;
pub mod subscription;
pub mod transcript_call;
pub mod usage_origin;
pub mod valuation;
pub mod vault_plan;
pub mod verdict;
mod worker_folders;

#[cfg(test)]
mod test_support;

pub use fact::{event_id, Measurement, UsageEvent};
