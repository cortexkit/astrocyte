//! The additional fields shared by the three small step views.

use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine as _};
use cortexkit_usage_steps::Cause;
use rusqlite::Connection;
use serde::Deserialize;
use serde_json::{Map, Value};
use sha2::{Digest, Sha256};

use super::{apply_read_file_fields, set_read_cause};
use crate::{rewrite_evidence::BarFacts, step_turn::FileLookup};

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Deserialize)]
#[serde(try_from = "u64")]
pub enum Version {
    #[default]
    V1,
    V2,
}

impl TryFrom<u64> for Version {
    type Error = &'static str;

    fn try_from(value: u64) -> Result<Self, Self::Error> {
        match value {
            1 => Ok(Self::V1),
            2 => Ok(Self::V2),
            _ => Err("version must be 1 or 2"),
        }
    }
}

pub(crate) const APPLIED: &str = "service_tier_applied";
pub(crate) const SERVED: &str = "service_tier_served";

pub(crate) const FIELDS: [&str; 5] = ["turn", APPLIED, SERVED, "cause", "view_version"];

pub(crate) fn turn(run_id: Option<&str>) -> Option<String> {
    run_id.filter(|id| !id.is_empty()).map(|id| {
        let mut hash = Sha256::new();
        hash.update(b"astrocyte-turn-v1\0");
        hash.update(id.as_bytes());
        URL_SAFE_NO_PAD.encode(&hash.finalize()[..6])
    })
}

pub(crate) fn show_tiers(applied: Option<&str>, served: Option<&str>) -> bool {
    [applied, served]
        .into_iter()
        .flatten()
        .any(|level| level != "standard")
}

pub(super) struct FeedProjection<'conn> {
    recorded: FileLookup<'conn>,
    facts: BarFacts<'conn>,
}

impl<'conn> FeedProjection<'conn> {
    pub(super) fn new(conn: &'conn Connection, now_ms: i64) -> Self {
        Self {
            recorded: FileLookup::new(conn),
            facts: BarFacts::new(conn, now_ms),
        }
    }

    pub(super) fn apply(&mut self, row: &mut Map<String, Value>) -> rusqlite::Result<()> {
        apply_read_file_fields(&mut self.recorded, row)?;
        let harness = row["harness"].as_str().expect("validated harness");
        let step_ref = row["step_ref"].as_str().expect("validated step reference");
        let (cause, view_version) = self.facts.read(harness, step_ref)?;
        if let Some(version) = view_version {
            row.insert("view_version".into(), version);
        } else if cause != Some(Cause::ViewChanged) {
            row.remove("view_version");
        }
        set_read_cause(row, cause);
        if let Some(turn) = turn(row.get("run_id").and_then(Value::as_str)) {
            row.insert("turn".into(), turn.into());
        }
        row.remove("run_id");
        if !show_tiers(
            row.get(APPLIED).and_then(Value::as_str),
            row.get(SERVED).and_then(Value::as_str),
        ) {
            row.remove(APPLIED);
            row.remove(SERVED);
        }
        Ok(())
    }
}
