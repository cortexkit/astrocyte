use serde::{ser::SerializeSeq, Deserialize, Serialize, Serializer};
use serde_json::value::RawValue;

use super::super::{
    Disclosures, FeeSpan, NotCurrent, PartPaidExtras, Record, ReportPart, ShareTotal, Weight,
};
use super::dictionary::Members;
use super::wire::json;
use super::{
    invalid, row_budget, Budget, Dictionaries, References, ReportError, SlotReport, MAX_SLOTS,
};
use crate::report::overview::{SelectionRequest, Slot};

struct IndexedWeights<'a> {
    weights: &'a [Weight],
    dict: &'a Dictionaries<'a>,
}

impl Serialize for IndexedWeights<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let mut seq = serializer.serialize_seq(Some(self.weights.len()))?;
        for Weight {
            key,
            day_start_ms,
            numerator,
        } in self.weights
        {
            let (index, _) = self.dict.members[key];
            seq.serialize_element(&(index, day_start_ms, numerator.to_string()))?;
        }
        seq.end()
    }
}

pub(super) fn pack(
    selection: &SelectionRequest,
    now_ms: i64,
    reports: &[SlotReport<ReportPart>],
    dict: &Dictionaries<'_>,
    budget: &mut References,
) -> Result<Vec<u8>, ReportError> {
    let mut slots = Vec::new();
    for SlotReport { slot, report } in reports {
        let ReportPart {
            totals,
            rows,
            disclosures,
            fee_span,
            records,
            weights,
            not_current,
            data_through_ms,
            paid_extras,
        } = report;
        for Weight {
            key,
            day_start_ms: _,
            numerator: _,
        } in weights
        {
            dict.member(key, budget)?;
        }
        slots.push((
            slot,
            totals,
            disclosures,
            fee_span,
            records,
            IndexedWeights { weights, dict },
            not_current,
            data_through_ms,
            rows.len(),
            paid_extras,
        ));
    }
    let members = dict.members.keys().collect::<Vec<_>>();
    let meta = json::encode(&(selection, now_ms, members, slots))?;
    budget.charge(meta.len())?;
    Ok(meta)
}

pub(super) struct SlotPart {
    pub(super) slot: Slot,
    pub(super) report: ReportPart,
    pub(super) rows: usize,
}

#[derive(Deserialize)]
struct SlotWire<'a>(
    Slot,
    Vec<ShareTotal>,
    Disclosures,
    Option<FeeSpan>,
    Vec<Record>,
    #[serde(borrow)] &'a RawValue,
    Vec<NotCurrent>,
    Option<i64>,
    usize,
    PartPaidExtras,
);

pub(super) fn unpack(
    data: &[u8],
    budget: &mut References,
    weights_limit: &mut Budget,
) -> Result<(SelectionRequest, i64, Members, Vec<SlotPart>), ReportError> {
    // The metadata contains owned strings and collections even when no member
    // is referenced. Count the whole block as well as each copy of a member.
    budget.charge(data.len())?;
    let (selection, now_ms, members, slots): (SelectionRequest, i64, &RawValue, &RawValue) =
        json::decode(data)?;
    let members = Members::unpack(members.get().as_bytes())?;
    let mut reports = Vec::new();
    let mut slots_limit = Budget::new(MAX_SLOTS, "too many compact Overview slots");
    let mut rows_limit = row_budget();
    json::sequence(slots.get().as_bytes(), |raw| {
        slots_limit.spend(1)?;
        let SlotWire(
            slot,
            totals,
            disclosures,
            fee_span,
            records,
            weights,
            not_current,
            data_through_ms,
            rows,
            paid_extras,
        ) = json::decode(raw.get().as_bytes())?;
        rows_limit.spend(rows)?;
        let mut entries = Vec::new();
        json::sequence(weights.get().as_bytes(), |raw| {
            weights_limit.spend(1)?;
            let (index, day, value): (usize, i64, String) = json::decode(raw.get().as_bytes())?;
            let numerator = value
                .parse()
                .map_err(|_| invalid("invalid compact Overview weight numerator"))?;
            entries.push(members.weight(index, day, numerator, budget)?);
            Ok(())
        })?;
        reports.push(SlotPart {
            slot,
            report: ReportPart {
                totals,
                rows: Vec::new(),
                disclosures,
                fee_span,
                records,
                weights: entries,
                not_current,
                data_through_ms,
                paid_extras,
            },
            rows,
        });
        Ok(())
    })?;
    Ok((selection, now_ms, members, reports))
}
