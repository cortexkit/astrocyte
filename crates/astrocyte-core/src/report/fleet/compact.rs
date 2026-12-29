//! The private Overview transport. The caller still checks the decoded
//! part against the original request, clock and computer with `check_peer`.

mod dictionary;
mod metadata;
mod rows;
mod wire;

#[cfg(test)]
mod tests;

use super::super::overview::{OverviewPart, SlotReport};
use super::ReportError;
use dictionary::{Dictionaries, Names, References};
use wire::{Budget, Bytes, Reader, Writer};

const MAX_SLOTS: usize = 7;
const MAX_ROWS: usize = 150_000;
const MAX_WEIGHTS: usize = 500_000;
const MAX_NAMES: usize = 150_000;
const MAX_NAME_BYTES: usize = 32 * wire::MIB;
const MAX_REFERENCE_BYTES: usize = 128 * wire::MIB;

fn invalid(reason: &'static str) -> ReportError {
    ReportError::Integrity(reason)
}

fn row_budget() -> Budget {
    Budget::new(MAX_ROWS, "too many compact Overview rows")
}

fn weight_budget() -> Budget {
    Budget::new(MAX_WEIGHTS, "too many compact Overview weights")
}

impl OverviewPart {
    /// Encode the pre-fee report parts for the private Overview share.
    pub fn encode_compact(&self) -> Result<String, ReportError> {
        wire::compress(&pack(self)?)
    }

    /// Decode an Overview share before validating it against the original request.
    pub fn decode_compact(encoded: &str) -> Result<Self, ReportError> {
        unpack(&wire::decompress(encoded)?)
    }
}

#[cfg(test)]
#[test]
fn compact_overview_encoder_refuses_a_body_over_its_limit() {
    // Repeated bytes would compress below the limit and would not exercise the guard.
    let mut state = 0x1234_5678_9abc_def0_u64;
    let payload: Vec<u8> = (0..wire::MAX_BODY / 8)
        .flat_map(|_| {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            state.to_le_bytes()
        })
        .collect();
    assert!(matches!(
        wire::compress(&payload),
        Err(ReportError::Integrity(
            "compact Overview base64 body exceeds limit"
        ))
    ));
}

fn pack(part: &OverviewPart) -> Result<Vec<u8>, ReportError> {
    let OverviewPart {
        selection,
        now_ms,
        reports,
    } = part;
    let dict = Dictionaries::collect(reports)?;
    let mut budget = References::new();
    let mut other = dictionary::ExceptionalWriter::default();
    let mut numeric = Writer::new();
    let meta = metadata::pack(selection, *now_ms, reports, &dict, &mut budget)?;
    for SlotReport { slot: _, report } in reports {
        let mut previous = rows::Previous::default();
        for row in &report.rows {
            rows::pack(
                row,
                &mut previous,
                &mut numeric,
                &dict,
                &mut other,
                &mut budget,
            )?;
        }
    }
    let names = dict.pack_names()?;
    let exceptional = other.finish()?;
    wire::pack(numeric.columns(), [meta, names, exceptional])
}

fn unpack(payload: &[u8]) -> Result<OverviewPart, ReportError> {
    let (numeric, [meta, names, exceptional]) = wire::unpack(payload)?;
    let mut numeric = Reader::new(&numeric);
    let mut budget = References::new();
    let mut weights = weight_budget();
    let (selection, now_ms, members, slots) = metadata::unpack(meta, &mut budget, &mut weights)?;
    let names = Names::unpack(names)?;
    let exceptional = dictionary::unpack_exceptional(exceptional)?;
    let mut reports = Vec::new();
    for metadata::SlotPart {
        slot,
        mut report,
        rows,
    } in slots
    {
        let mut previous = rows::Previous::default();
        for _ in 0..rows {
            report.rows.push(rows::unpack(
                &mut previous,
                &mut numeric,
                &names,
                &members,
                &exceptional,
                &mut budget,
                &mut weights,
            )?);
        }
        reports.push(SlotReport { slot, report });
    }
    numeric.finish()?;
    Ok(OverviewPart {
        selection,
        now_ms,
        reports,
    })
}
