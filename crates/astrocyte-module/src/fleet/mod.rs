//! Discovery, share transport, and orchestration of fleet spending reads.

pub(crate) mod client;
mod reads;
pub(crate) mod roster;

#[cfg(test)]
pub(crate) mod tests;

pub(crate) use client::FleetClient;
pub(crate) use reads::dispatch;
