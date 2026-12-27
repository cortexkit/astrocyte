use std::collections::{BTreeMap, BTreeSet};

use serde::{Deserialize, Serialize};

use super::super::{PlanMember, ReportPart, Unit, Weight};
use super::wire::{get, json, put, take, MAX_PAYLOAD};
use super::{
    invalid, row_budget, weight_budget, Budget, Bytes, ReportError, SlotReport, MAX_NAMES,
    MAX_NAME_BYTES, MAX_REFERENCE_BYTES, MAX_SLOTS, MAX_WEIGHTS,
};
use crate::valuation::UnvaluedReason;

pub(super) struct References(Budget);

impl References {
    pub(super) fn new() -> Self {
        Self(Budget::new(
            MAX_REFERENCE_BYTES,
            "compact Overview reference expansion exceeds limit",
        ))
    }

    pub(super) fn charge(&mut self, serialized_bytes: usize) -> Result<(), ReportError> {
        self.0.spend(serialized_bytes)
    }

    #[cfg(test)]
    pub(super) fn with_limit(bytes: usize) -> Self {
        Self(Budget::new(
            bytes,
            "compact Overview reference expansion exceeds limit",
        ))
    }
}

pub(super) struct Dictionaries<'a> {
    names: BTreeMap<&'a str, (usize, usize)>,
    pub(super) members: BTreeMap<&'a PlanMember, (usize, usize)>,
}

impl<'a> Dictionaries<'a> {
    pub(super) fn collect(reports: &'a [SlotReport<ReportPart>]) -> Result<Self, ReportError> {
        if reports.len() > MAX_SLOTS {
            return Err(invalid("too many compact Overview slots"));
        }
        let mut rows = row_budget();
        let mut weights = weight_budget();
        let mut names = Budget::new(MAX_NAMES, "too many compact Overview names");
        let mut name_bytes = Budget::new(
            MAX_NAME_BYTES,
            "compact Overview reconstructed names exceed limit",
        );
        let mut member_keys = BTreeSet::new();
        let mut values = BTreeSet::new();
        for SlotReport { slot: _, report } in reports {
            rows.spend(report.rows.len())?;
            weights.spend(report.weights.len())?;
            member_keys.extend(report.weights.iter().map(|w| &w.key));
            for row in &report.rows {
                weights.spend(row.weights.len())?;
                member_keys.extend(row.weights.iter().map(|w| &w.key));
                let Some(name) = group_name(&row.grouping)? else {
                    continue;
                };
                if values.insert(name) {
                    names.spend(1)?;
                    name_bytes.spend(name.len())?;
                }
            }
        }
        Ok(Self {
            names: values
                .into_iter()
                .enumerate()
                .map(|(i, name)| Ok((name, (i + 1, json::size(name)?))))
                .collect::<Result<_, ReportError>>()?,
            members: member_keys
                .into_iter()
                .enumerate()
                .map(|(i, key)| Ok((key, (i, json::size(key)?))))
                .collect::<Result<_, ReportError>>()?,
        })
    }

    pub(super) fn name(
        &self,
        name: Option<&str>,
        budget: &mut References,
    ) -> Result<i128, ReportError> {
        let Some(name) = name else { return Ok(0) };
        let (index, size) = self.names[name];
        budget.charge(size)?;
        i128::try_from(index).map_err(|_| ReportError::Arithmetic)
    }

    pub(super) fn member(
        &self,
        member: &PlanMember,
        budget: &mut References,
    ) -> Result<usize, ReportError> {
        let (index, size) = self.members[member];
        budget.charge(size)?;
        Ok(index)
    }

    pub(super) fn pack_names(&self) -> Result<Vec<u8>, ReportError> {
        let mut previous = "";
        let mut names = Vec::new();
        for &name in self.names.keys() {
            let mut prefix = previous
                .bytes()
                .zip(name.bytes())
                .take_while(|(a, b)| a == b)
                .count();
            while !name.is_char_boundary(prefix) {
                prefix -= 1;
            }
            names.push((prefix, &name[prefix..]));
            previous = name;
        }
        json::encode(&names)
    }
}

pub(super) fn group_name(
    grouping: &BTreeMap<String, Option<String>>,
) -> Result<Option<&str>, ReportError> {
    if grouping.len() > 1 {
        return Err(invalid("compact Overview row has multiple grouping keys"));
    }
    Ok(grouping.values().next().and_then(Option::as_deref))
}

pub(super) struct Names(Vec<(String, usize)>);

impl Names {
    pub(super) fn unpack(data: &[u8]) -> Result<Self, ReportError> {
        let mut names = Vec::<(String, usize)>::new();
        let mut count = Budget::new(MAX_NAMES, "too many compact Overview names");
        let mut bytes = Budget::new(
            MAX_NAME_BYTES,
            "compact Overview reconstructed names exceed limit",
        );
        json::sequence(data, |raw| {
            count.spend(1)?;
            let (prefix, suffix): (usize, String) = json::decode(raw.get().as_bytes())?;
            let previous = names.last().map_or("", |(name, _)| name.as_str());
            let prefix = previous
                .get(..prefix)
                .ok_or_else(|| invalid("invalid compact Overview name prefix"))?;
            let len = prefix
                .len()
                .checked_add(suffix.len())
                .ok_or(ReportError::Arithmetic)?;
            bytes.spend(len)?;
            let mut name = String::with_capacity(len);
            name.push_str(prefix);
            name.push_str(&suffix);
            if !names.is_empty() && name.as_str() <= previous {
                return Err(invalid("unordered compact Overview names"));
            }
            let size = json::size(&name)?;
            names.push((name, size));
            Ok(())
        })?;
        Ok(Self(names))
    }

    pub(super) fn copy(
        &self,
        index: i128,
        budget: &mut References,
    ) -> Result<Option<String>, ReportError> {
        if index == 0 {
            return Ok(None);
        }
        let index = usize::try_from(index)
            .map_err(|_| invalid("invalid compact Overview name reference"))?;
        Ok(Some(copy_entry(&self.0, index - 1, budget)?))
    }
}

fn copy_entry<T: Clone>(
    entries: &[(T, usize)],
    index: usize,
    budget: &mut References,
) -> Result<T, ReportError> {
    let (entry, size) = entries
        .get(index)
        .ok_or_else(|| invalid("invalid compact Overview dictionary reference"))?;
    budget.charge(*size)?;
    Ok(entry.clone())
}

pub(super) struct Members(Vec<(PlanMember, usize)>);

impl Members {
    pub(super) fn unpack(data: &[u8]) -> Result<Self, ReportError> {
        let mut members = Vec::new();
        let mut count = Budget::new(MAX_WEIGHTS, "too many compact Overview members");
        json::sequence(data, |raw| {
            count.spend(1)?;
            let member: PlanMember = json::decode(raw.get().as_bytes())?;
            let size = raw.get().len().max(json::size(&member)?);
            members.push((member, size));
            Ok(())
        })?;
        Ok(Self(members))
    }

    pub(super) fn weight(
        &self,
        index: usize,
        day_start_ms: i64,
        numerator: i128,
        budget: &mut References,
    ) -> Result<Weight, ReportError> {
        Ok(Weight {
            key: copy_entry(&self.0, index, budget)?,
            day_start_ms,
            numerator,
        })
    }
}

#[derive(Clone, Deserialize, Serialize)]
pub(super) struct Exceptional(
    pub(super) Option<String>,
    pub(super) BTreeMap<UnvaluedReason, u64>,
    pub(super) BTreeMap<String, u64>,
    pub(super) Vec<Unit>,
    pub(super) BTreeMap<String, u64>,
    pub(super) BTreeMap<String, u64>,
    pub(super) bool,
    pub(super) Vec<String>,
);

pub(super) struct ExceptionalReader(Vec<(Exceptional, usize)>);

impl ExceptionalReader {
    pub(super) fn copy(
        &self,
        index: usize,
        budget: &mut References,
    ) -> Result<Exceptional, ReportError> {
        copy_entry(&self.0, index, budget)
    }
}

pub(super) fn unpack_exceptional(mut data: &[u8]) -> Result<ExceptionalReader, ReportError> {
    let mut entries = Vec::new();
    let mut count = row_budget();
    while !data.is_empty() {
        count.spend(1)?;
        let len = get(&mut data)?;
        let raw = take(&mut data, len)?;
        let entry: Exceptional = json::decode(raw)?;
        let size = len.max(json::size(&entry)?);
        entries.push((entry, size));
    }
    Ok(ExceptionalReader(entries))
}

pub(super) struct ExceptionalWriter {
    entries: BTreeMap<Vec<u8>, usize>,
    bytes: Budget,
}

impl Default for ExceptionalWriter {
    fn default() -> Self {
        Self {
            entries: BTreeMap::new(),
            bytes: Budget::new(
                MAX_PAYLOAD,
                "compact Overview exceptional column exceeds limit",
            ),
        }
    }
}

impl ExceptionalWriter {
    pub(super) fn index(
        &mut self,
        entry: &impl Serialize,
        budget: &mut References,
    ) -> Result<usize, ReportError> {
        let data = json::encode(entry)?;
        budget.charge(data.len())?;
        let index = self.entries.len();
        Ok(match self.entries.entry(data) {
            std::collections::btree_map::Entry::Occupied(entry) => *entry.get(),
            std::collections::btree_map::Entry::Vacant(entry) => {
                self.bytes.spend(entry.key().len())?;
                *entry.insert(index)
            }
        })
    }

    pub(super) fn finish(self) -> Result<Vec<u8>, ReportError> {
        let mut ordered = vec![Vec::new(); self.entries.len()];
        for (data, index) in self.entries {
            ordered[index] = data;
        }
        let mut out = Bytes::new(
            MAX_PAYLOAD,
            "compact Overview exceptional column exceeds limit",
        );
        for data in ordered {
            put(&mut out, data.len() as u128)?;
            out.extend(&data)?;
        }
        Ok(out.into_vec())
    }
}
