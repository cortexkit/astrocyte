//! `RunsPart` is one computer's Runs v2 page, with whole-range `ShareTotals`
//! even when it has no rows. On the share wire each `ExactListValue` carries its
//! unrounded USD `numerator` as a decimal string alongside the valuation counters.
//! Fleet replies use the local Runs shape with rounded `nanos` and no fee figures.
//!
//! `Walk` plans reads before any calls and merges replies afterward. Its opaque
//! cursor holds the fleet `Position` and each computer's state, page-one name,
//! and first successful revision. A `Read` is strictly after its position in
//! fleet order: a computer may include an equal local tuple only if its box ID
//! is greater than the boundary's. An exhausted computer gets `figures_only`,
//! which asks for totals, revision and retirements, but no rows or `next`.

use std::cmp::Ordering;
use std::collections::{BTreeMap, BTreeSet};

use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};
use sha2::{Digest, Sha256};

use crate::execution::{read::ListRequest, Identity, Key};
use crate::money::round_nano_num;
use crate::paid_extras::{PaidExtras, PaidExtrasSum};
pub use crate::report::hourly::valuation::surface::ListValue;
use crate::report::{ReportError, ReportTokens};
use crate::runs::{self, Error};
use crate::valuation::Unvalued;

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Position {
    pub sort_start_ms: i64,
    pub kind: String,
    pub id: String,
    pub computer: String,
}

impl Position {
    fn local_tuple(&self) -> (i64, &str, &str) {
        (self.sort_start_ms, &self.kind, &self.id)
    }

    /// The local reader uses `<=` rather than `<` for the tuple in this case.
    pub fn includes_equal_on(&self, computer: &str) -> bool {
        computer > self.computer.as_str()
    }
}

impl Ord for Position {
    fn cmp(&self, other: &Self) -> Ordering {
        other
            .local_tuple()
            .cmp(&self.local_tuple())
            .then_with(|| self.computer.cmp(&other.computer))
    }
}

impl PartialOrd for Position {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

#[derive(Clone, Copy, Debug, Default, Deserialize, Serialize)]
pub enum ListCurrency {
    #[default]
    #[serde(rename = "USD")]
    Usd,
}

#[derive(Clone, Debug, Default, Deserialize, Serialize)]
pub struct ExactListValue {
    pub currency: ListCurrency,
    #[serde(with = "decimal")]
    pub numerator: i128,
    pub unvalued: Unvalued,
    pub not_yet_valued_hours: usize,
    #[serde(default, skip_serializing_if = "is_zero")]
    pub base_rate_tier_untested_tokens: i64,
}

fn is_zero(value: &i64) -> bool {
    *value == 0
}

mod decimal {
    use serde::{Deserialize, Deserializer, Serializer};

    pub fn serialize<S: Serializer>(value: &i128, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_str(&value.to_string())
    }

    pub fn deserialize<'de, D: Deserializer<'de>>(deserializer: D) -> Result<i128, D::Error> {
        String::deserialize(deserializer)?
            .parse()
            .map_err(serde::de::Error::custom)
    }
}

#[derive(Clone, Debug, Default, Deserialize, Serialize)]
pub struct Tokens {
    #[serde(flatten)]
    pub counts: runs::Tokens,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub cache_write_5m: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub cache_write_1h: Option<u64>,
}

impl From<ReportTokens> for Tokens {
    fn from(tokens: ReportTokens) -> Self {
        Self {
            counts: tokens.counts,
            cache_write_5m: tokens.cache_write_5m,
            cache_write_1h: tokens.cache_write_1h,
        }
    }
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct Money {
    pub currency: String,
    pub nanos: i64,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct Usage<V> {
    pub calls: u64,
    pub tokens: Tokens,
    pub cost: Vec<Money>,
    pub list_value: V,
}

#[derive(Debug, Deserialize, Serialize)]
pub struct Figures<V> {
    #[serde(flatten)]
    pub usage: Usage<V>,
    pub covered_by_plan_calls: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub paid_extras: Option<PaidExtras>,
}

#[derive(Debug, Deserialize, Serialize)]
pub struct Model<V> {
    pub provider: Option<String>,
    pub model: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub range: Option<Figures<V>>,
    pub whole: Figures<V>,
}

/// A Runs v2 row, with the existing non-figure fields forwarded unchanged.
#[derive(Debug, Deserialize, Serialize)]
pub struct Row<V> {
    pub key: Key,
    pub sort_start_ms: i64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub range: Option<Figures<V>>,
    pub whole: Figures<V>,
    pub models: Vec<Model<V>>,
    #[serde(flatten)]
    pub metadata: Map<String, Value>,
}

impl<V> Row<V> {
    pub fn position(&self) -> Position {
        // The wire key's variants do not sort like the SQL kind/name columns.
        let (kind, id) = self.key.identity.storage_parts();
        Position {
            sort_start_ms: self.sort_start_ms,
            kind: kind.into(),
            id: id.into(),
            computer: self.key.computer.clone(),
        }
    }
}

#[derive(Clone, Debug, Deserialize, PartialEq, Eq, Serialize)]
pub struct Retired {
    pub key: Key,
    pub replaced_by: Option<Key>,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct Earlier<V> {
    pub reason: String,
    #[serde(flatten)]
    pub figures: Usage<V>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub paid_extras: Option<PaidExtras>,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct Unmanaged<V> {
    pub harness: String,
    #[serde(flatten)]
    pub figures: Usage<V>,
}

#[derive(Clone, Debug, Default, Deserialize, Serialize)]
pub struct Totals<V> {
    pub executions: u64,
    pub running: u64,
    pub unknown: u64,
    pub cost: Vec<Money>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub allowance_credit: Option<Money>,
    pub unpriced_measurements: u64,
    pub pending_measurements: u64,
    pub covered_by_plan_calls: u64,
    pub earlier_calls: Vec<Earlier<V>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub unmanaged: Option<Vec<Unmanaged<V>>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub paid_extras: Option<PaidExtras>,
}

pub type ShareTotals = Totals<ExactListValue>;
pub type ShareRow = Row<ExactListValue>;
pub type FleetRow = Row<ListValue>;

#[derive(Debug, Deserialize, Serialize)]
pub struct RunsPart {
    pub revision: i64,
    pub rows: Vec<ShareRow>,
    pub retired: Vec<Retired>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub next: Option<String>,
    pub totals: ShareTotals,
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Reason {
    NotShared,
    Offline,
    Busy,
    Timeout,
    OlderBuild,
    Error,
}

/// A refusal classified by the caller before or after a share call.
#[derive(Clone, Copy, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Unavailable {
    pub reason: Reason,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub away_since_ms: Option<i64>,
}

impl Unavailable {
    pub fn new(reason: Reason) -> Self {
        Self {
            reason,
            away_since_ms: None,
        }
    }
}

/// A computer from a successful discovery, with any initial refusal already classified.
#[derive(Debug)]
pub struct RosterComputer {
    pub computer: String,
    pub name: Option<String>,
    pub unavailable: Option<Unavailable>,
}

#[derive(Debug, Serialize)]
pub struct Computer {
    pub computer: String,
    pub name: Option<String>,
    pub included: bool,
    #[serde(flatten, skip_serializing_if = "Option::is_none")]
    pub unavailable: Option<Unavailable>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub revision: Option<i64>,
}

#[derive(Debug, Serialize)]
pub struct FleetPage {
    pub v: u32,
    pub revision: i64,
    pub rows: Vec<FleetRow>,
    pub retired: Vec<Retired>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub next: Option<String>,
    pub totals: Totals<ListValue>,
    pub computers: Vec<Computer>,
}

#[derive(Debug, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
enum Phase {
    Unstarted,
    Started,
    Exhausted,
    Dropped(Unavailable),
}

#[derive(Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct Participant {
    name: Option<String>,
    phase: Phase,
    first_revision: Option<i64>,
}

impl Participant {
    fn drop_if_unavailable(&mut self, unavailable: Option<Unavailable>) {
        if !matches!(self.phase, Phase::Dropped(_)) {
            if let Some(reason) = unavailable {
                self.phase = Phase::Dropped(reason);
            }
        }
    }
}

#[derive(Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct Cursor {
    digest: String,
    position: Position,
    participants: BTreeMap<String, Participant>,
}

#[derive(Clone, Copy, Debug)]
pub struct Read<'a> {
    pub computer: &'a str,
    pub position: Option<&'a Position>,
    pub first_revision: Option<i64>,
    pub figures_only: bool,
    pub limit: usize,
}

pub struct Walk {
    local: String,
    digest: String,
    position: Option<Position>,
    participants: BTreeMap<String, Participant>,
    limit: usize,
    include_unmanaged: bool,
}

impl Walk {
    /// Validate the cursor and choose whom to read from the current roster.
    /// An entry for `local` is optional and supplies only its display name.
    pub fn plan(
        request: &ListRequest,
        local: &str,
        roster: impl IntoIterator<Item = RosterComputer>,
    ) -> Result<Self, Error> {
        if request.v != 2 {
            return Err(Error::Refusal("invalid_request"));
        }
        runs::check_list_range(request.from_ms, request.to_ms)?;
        let limit = runs::limit(request.limit, 50, 200)?;
        // Bind the cursor to this computer and the fleet operation. As with
        // the local cursor, the page size can change.
        let binding = serde_json::to_vec(&(
            "usage.runs.list/fleet/v2",
            local,
            request.from_ms,
            request.to_ms,
            &request.filters,
            request.include_unmanaged,
        ))
        .map_err(|_| ReportError::Integrity("cannot encode fleet runs request"))?;
        let digest = hex::encode(Sha256::digest(binding));
        let mut roster: BTreeMap<_, _> = roster
            .into_iter()
            .map(|computer| (computer.computer, (computer.name, computer.unavailable)))
            .collect();
        roster.entry(local.into()).or_default().1 = None;

        let (position, participants) = if let Some(after) = &request.after {
            let mut cursor: Cursor = runs::decode(after)?;
            if cursor.digest != digest || !cursor.valid(local) {
                return Err(Error::Refusal("invalid_request"));
            }
            for (id, participant) in &mut cursor.participants {
                let unavailable = roster.get(id).map_or_else(
                    || Some(Unavailable::new(Reason::NotShared)),
                    |(_, unavailable)| *unavailable,
                );
                participant.drop_if_unavailable(unavailable);
            }
            (Some(cursor.position), cursor.participants)
        } else {
            (
                None,
                roster
                    .into_iter()
                    .map(|(id, (name, unavailable))| {
                        let phase = unavailable.map_or(Phase::Unstarted, Phase::Dropped);
                        (
                            id,
                            Participant {
                                name,
                                phase,
                                first_revision: None,
                            },
                        )
                    })
                    .collect(),
            )
        };
        Ok(Self {
            local: local.into(),
            digest,
            position,
            participants,
            limit,
            include_unmanaged: request.include_unmanaged,
        })
    }

    pub fn reads(&self) -> impl Iterator<Item = Read<'_>> {
        self.participants
            .iter()
            .filter(|(_, participant)| !matches!(participant.phase, Phase::Dropped(_)))
            .map(|(id, participant)| self.read_for(id, participant))
    }

    fn read_for<'a>(&'a self, id: &'a str, participant: &Participant) -> Read<'a> {
        Read {
            computer: id,
            position: self.position.as_ref(),
            first_revision: participant.first_revision,
            figures_only: matches!(participant.phase, Phase::Exhausted),
            limit: self.limit,
        }
    }

    /// Merge the required local reply and the completed remote calls. Missing
    /// or inconsistent remote results count as an error on that computer.
    pub fn merge(
        mut self,
        local: RunsPart,
        mut remotes: BTreeMap<String, Result<RunsPart, Unavailable>>,
    ) -> Result<FleetPage, Error> {
        let revision = local.revision;
        let mut totals = TotalSum::default();
        let mut candidates = Vec::new();
        let mut retired = Vec::new();
        let mut seen_retired = BTreeSet::new();
        let mut progress = BTreeMap::new();
        let mut computers = Vec::new();
        remotes.insert(self.local.clone(), Ok(local));

        // The local computer is first in the reply, regardless of its box ID.
        for id in std::iter::once(&self.local)
            .chain(self.participants.keys().filter(|id| *id != &self.local))
        {
            let participant = &self.participants[id];
            let result = if let Phase::Dropped(unavailable) = participant.phase {
                Err(unavailable)
            } else {
                let read = self.read_for(id, participant);
                match remotes.remove(id) {
                    Some(Ok(part)) if read.accepts(&part) => Ok(part),
                    Some(Err(unavailable)) => Err(unavailable),
                    _ if id == &self.local => {
                        if read.first_revision.is_some_and(|first| first > revision) {
                            return Err(Error::Refusal("invalid_request"));
                        }
                        return Err(ReportError::Integrity("invalid local fleet runs part").into());
                    }
                    _ => Err(Unavailable::new(Reason::Error)),
                }
            };
            let (page_revision, unavailable) = match result {
                Ok(part) => {
                    totals.add(part.totals)?;
                    retired.extend(
                        part.retired
                            .into_iter()
                            .filter(|item| seen_retired.insert((id, item.key.identity.clone()))),
                    );
                    progress.insert(
                        id.clone(),
                        (part.rows.len(), part.next.is_some(), part.revision),
                    );
                    candidates.extend(part.rows.into_iter().map(|row| (row.position(), row)));
                    (Some(part.revision), None)
                }
                Err(unavailable) => (None, Some(unavailable)),
            };
            computers.push(Computer {
                computer: id.clone(),
                name: participant.name.clone(),
                included: page_revision.is_some(),
                unavailable,
                revision: page_revision,
            });
        }

        candidates.sort_unstable_by(|(a, _), (b, _)| a.cmp(b));
        let mut rows = Vec::new();
        let mut emitted = BTreeMap::new();
        let mut boundary = None;
        for (position, row) in candidates.into_iter().take(self.limit) {
            *emitted.entry(position.computer.clone()).or_insert(0) += 1;
            boundary = Some(position);
            rows.push(row.render()?);
        }
        let mut more = false;
        for computer in &computers {
            let participant = self.participants.get_mut(&computer.computer).unwrap();
            participant.drop_if_unavailable(computer.unavailable);
            if let Some(&(fetched, has_next, revision)) = progress.get(&computer.computer) {
                participant.first_revision.get_or_insert(revision);
                let emitted = emitted.get(&computer.computer).copied().unwrap_or_default();
                // Fetched rows beyond this fleet page have not been consumed.
                if fetched == emitted && !has_next {
                    participant.phase = Phase::Exhausted;
                } else {
                    more = true;
                    if emitted != 0 {
                        participant.phase = Phase::Started;
                    }
                }
            }
        }
        let next = boundary
            .filter(|_| more)
            .map(|position| {
                serde_json::to_vec(&Cursor {
                    digest: self.digest,
                    position,
                    participants: self.participants,
                })
                .map(hex::encode)
                .map_err(|_| ReportError::Integrity("cannot encode fleet runs cursor"))
            })
            .transpose()?;
        Ok(FleetPage {
            v: 2,
            revision,
            rows,
            retired,
            next,
            totals: totals.render(self.include_unmanaged)?,
            computers,
        })
    }
}

impl Cursor {
    fn valid(&self, local: &str) -> bool {
        Identity::from_storage(&self.position.kind, self.position.id.clone()).is_ok()
            && self.participants.contains_key(&self.position.computer)
            && self
                .participants
                .get(local)
                .is_some_and(|participant| !matches!(participant.phase, Phase::Dropped(_)))
            && self.participants.values().all(|participant| {
                participant
                    .first_revision
                    .is_none_or(|revision| revision >= 0)
                    && (participant.first_revision.is_some()
                        || !matches!(participant.phase, Phase::Started | Phase::Exhausted))
            })
    }
}

impl Read<'_> {
    fn accepts(&self, part: &RunsPart) -> bool {
        if part.revision < self.first_revision.unwrap_or_default()
            || part.rows.len() > self.limit
            || (self.figures_only && (!part.rows.is_empty() || part.next.is_some()))
            || (part.next.is_some() && part.rows.is_empty())
        {
            return false;
        }
        let mut boundary = self.position.cloned();
        for row in &part.rows {
            let position = row.position();
            if position.computer != self.computer
                || boundary
                    .as_ref()
                    .is_some_and(|previous| previous >= &position)
            {
                return false;
            }
            boundary = Some(position);
        }
        part.retired.iter().all(|item| {
            item.key.computer == self.computer
                && item
                    .replaced_by
                    .as_ref()
                    .is_none_or(|key| key.computer == self.computer)
        })
    }
}

fn add<T: Copy + num_traits::CheckedAdd>(left: &mut T, right: T) -> Result<(), ReportError> {
    *left = left.checked_add(&right).ok_or(ReportError::Arithmetic)?;
    Ok(())
}

impl ExactListValue {
    fn add(&mut self, other: Self) -> Result<(), ReportError> {
        add(&mut self.numerator, other.numerator)?;
        add(&mut self.unvalued.measurements, other.unvalued.measurements)?;
        add(&mut self.unvalued.tokens, other.unvalued.tokens)?;
        for (reason, count) in other.unvalued.by_reason {
            add(self.unvalued.by_reason.entry(reason).or_default(), count)?;
        }
        add(&mut self.not_yet_valued_hours, other.not_yet_valued_hours)?;
        add(
            &mut self.base_rate_tier_untested_tokens,
            other.base_rate_tier_untested_tokens,
        )
    }

    pub(crate) fn render(self) -> Result<ListValue, ReportError> {
        let ListCurrency::Usd = self.currency;
        Ok(ListValue {
            currency: "USD",
            nanos: round_nano_num(self.numerator).map_err(|_| ReportError::Arithmetic)?,
            unvalued: self.unvalued,
            not_yet_valued_hours: self.not_yet_valued_hours,
            base_rate_tier_untested_tokens: self.base_rate_tier_untested_tokens,
        })
    }
}

impl Figures<ExactListValue> {
    fn render(self) -> Result<Figures<ListValue>, ReportError> {
        let Usage {
            calls,
            tokens,
            cost,
            list_value,
        } = self.usage;
        Ok(Figures {
            usage: Usage {
                calls,
                tokens,
                cost,
                list_value: list_value.render()?,
            },
            covered_by_plan_calls: self.covered_by_plan_calls,
            paid_extras: self.paid_extras,
        })
    }
}

impl ShareRow {
    /// Render a single owner's figures, also usable for a fleet detail row.
    pub fn render(self) -> Result<FleetRow, ReportError> {
        let mut metadata = self.metadata;
        metadata.retain(|name, _| {
            !name.starts_with("deduced")
                && !matches!(
                    name.as_str(),
                    "fee_share" | "unspread_fees" | "pending_days" | "plan"
                )
        });
        Ok(Row {
            key: self.key,
            sort_start_ms: self.sort_start_ms,
            range: self.range.map(Figures::render).transpose()?,
            whole: self.whole.render()?,
            models: self
                .models
                .into_iter()
                .map(|model| {
                    Ok(Model {
                        provider: model.provider,
                        model: model.model,
                        range: model.range.map(Figures::render).transpose()?,
                        whole: model.whole.render()?,
                    })
                })
                .collect::<Result<_, ReportError>>()?,
            metadata,
        })
    }
}

#[derive(Default)]
struct CostSum(BTreeMap<String, i128>);

impl CostSum {
    fn add(&mut self, cost: Vec<Money>) -> Result<(), ReportError> {
        for money in cost {
            add(
                self.0.entry(money.currency).or_default(),
                i128::from(money.nanos),
            )?;
        }
        Ok(())
    }

    fn render(self) -> Result<Vec<Money>, ReportError> {
        self.0
            .into_iter()
            .map(|(currency, nanos)| {
                Ok(Money {
                    currency,
                    nanos: i64::try_from(nanos).map_err(|_| ReportError::Arithmetic)?,
                })
            })
            .collect()
    }
}

impl Tokens {
    fn add(&mut self, other: Self) -> Result<(), ReportError> {
        // As in one ledger, a count is the sum of what is stated, and it is
        // absent if nobody states it.
        fn stated(left: &mut Option<u64>, right: Option<u64>) -> Result<(), ReportError> {
            if let Some(right) = right {
                add(left.get_or_insert(0), right)?;
            }
            Ok(())
        }
        stated(&mut self.counts.input, other.counts.input)?;
        stated(&mut self.counts.output, other.counts.output)?;
        stated(&mut self.counts.reasoning, other.counts.reasoning)?;
        stated(&mut self.counts.cache_read, other.counts.cache_read)?;
        stated(&mut self.counts.cache_write, other.counts.cache_write)?;
        stated(&mut self.cache_write_5m, other.cache_write_5m)?;
        stated(&mut self.cache_write_1h, other.cache_write_1h)
    }
}

#[derive(Default)]
struct UsageSum {
    calls: u64,
    tokens: Tokens,
    cost: CostSum,
    list_value: ExactListValue,
}

impl UsageSum {
    fn add(&mut self, usage: Usage<ExactListValue>) -> Result<(), ReportError> {
        add(&mut self.calls, usage.calls)?;
        self.tokens.add(usage.tokens)?;
        self.cost.add(usage.cost)?;
        self.list_value.add(usage.list_value)
    }

    fn render(self) -> Result<Usage<ListValue>, ReportError> {
        Ok(Usage {
            calls: self.calls,
            tokens: self.tokens,
            cost: self.cost.render()?,
            list_value: self.list_value.render()?,
        })
    }
}

#[derive(Default)]
struct TotalSum {
    report: Totals<ListValue>,
    cost: CostSum,
    credit: CostSum,
    paid_extras: PaidExtrasSum,
    earlier: BTreeMap<String, (UsageSum, PaidExtrasSum)>,
    unmanaged: BTreeMap<String, UsageSum>,
}

impl TotalSum {
    fn add(&mut self, totals: ShareTotals) -> Result<(), ReportError> {
        add(&mut self.report.executions, totals.executions)?;
        add(&mut self.report.running, totals.running)?;
        add(&mut self.report.unknown, totals.unknown)?;
        add(
            &mut self.report.unpriced_measurements,
            totals.unpriced_measurements,
        )?;
        add(
            &mut self.report.pending_measurements,
            totals.pending_measurements,
        )?;
        add(
            &mut self.report.covered_by_plan_calls,
            totals.covered_by_plan_calls,
        )?;
        self.cost.add(totals.cost)?;
        self.credit
            .add(totals.allowance_credit.into_iter().collect())?;
        self.paid_extras.add_reported(totals.paid_extras)?;
        for earlier in totals.earlier_calls {
            let (figures, paid_extras) = self.earlier.entry(earlier.reason).or_default();
            figures.add(earlier.figures)?;
            paid_extras.add_reported(earlier.paid_extras)?;
        }
        for unmanaged in totals.unmanaged.into_iter().flatten() {
            self.unmanaged
                .entry(unmanaged.harness)
                .or_default()
                .add(unmanaged.figures)?;
        }
        Ok(())
    }

    fn render(mut self, include_unmanaged: bool) -> Result<Totals<ListValue>, ReportError> {
        self.report.cost = self.cost.render()?;
        self.report.allowance_credit = self.credit.render()?.pop();
        self.report.paid_extras = self.paid_extras.finish()?;
        self.report.earlier_calls = self
            .earlier
            .into_iter()
            .map(|(reason, (figures, paid_extras))| {
                Ok(Earlier {
                    reason,
                    figures: figures.render()?,
                    paid_extras: paid_extras.finish()?,
                })
            })
            .collect::<Result<_, ReportError>>()?;
        if include_unmanaged {
            self.report.unmanaged = Some(
                self.unmanaged
                    .into_iter()
                    .map(|(harness, figures)| {
                        Ok(Unmanaged {
                            harness,
                            figures: figures.render()?,
                        })
                    })
                    .collect::<Result<_, ReportError>>()?,
            );
        }
        Ok(self.report)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn request(limit: u32) -> ListRequest {
        serde_json::from_value(
            json!({"v": 2, "from_ms": 0, "to_ms": 100, "limit": limit, "include_unmanaged": true}),
        )
        .unwrap()
    }

    fn roster(ids: &[&str]) -> Vec<RosterComputer> {
        ids.iter()
            .map(|id| RosterComputer {
                computer: (*id).into(),
                name: Some(format!("Box {id}")),
                unavailable: None,
            })
            .collect()
    }

    fn key(computer: &str, id: &str) -> Key {
        Key {
            computer: computer.into(),
            identity: Identity::from_storage("broca", id.into()).unwrap(),
        }
    }

    fn figures() -> Value {
        json!({
            "calls": 2, "tokens": {"input": 3}, "cost": [{"currency": "USD", "nanos": 7}],
            "covered_by_plan_calls": 1,
            "list_value": {"currency": "USD", "numerator": "400000", "unvalued": {"measurements": 1, "tokens": 2, "by_reason": {"no_rate": 1}}, "not_yet_valued_hours": 1},
            "deduced": {"currency": "USD", "nanos": 17, "pending_days": 2},
            "fee_share": {"currency": "USD", "nanos": 10}
        })
    }

    /// One computer used Claude Code, which reports cache writes, and the other one
    /// Gemini CLI, which reports reasoning instead.
    #[test]
    fn a_count_that_only_one_computer_states_is_in_the_total() {
        let mut sum = UsageSum::default();
        for tokens in [
            json!({"input": 3, "cache_write": 100, "cache_write_1h": 100}),
            json!({"input": 4, "reasoning": 5}),
        ] {
            let mut usage = figures();
            usage["tokens"] = tokens;
            sum.add(serde_json::from_value(usage).unwrap()).unwrap();
        }
        assert_eq!(
            json!(sum.render().unwrap().tokens),
            json!({"input": 7, "reasoning": 5, "cache_write": 100, "cache_write_1h": 100})
        );
    }

    fn row(computer: &str, start: i64) -> ShareRow {
        serde_json::from_value(json!({
            "key": key(computer, &format!("run-{start}")), "sort_start_ms": start, "status": "running",
            "whole": figures(), "range": figures(),
            "models": [{"provider": "provider", "model": "model", "range": figures(), "whole": figures()}]
        })).unwrap()
    }

    fn totals(executions: usize) -> ShareTotals {
        let mut earlier = figures();
        earlier["reason"] = json!("before_start");
        let mut unmanaged = figures();
        unmanaged["harness"] = json!("pi");
        serde_json::from_value(json!({
            "executions": executions, "running": 1, "unknown": 0,
            "unpriced_measurements": 2, "pending_measurements": 3, "covered_by_plan_calls": 1,
            "cost": [{"currency": "USD", "nanos": 7}, {"currency": "EUR", "nanos": -3}],
            "earlier_calls": [earlier], "unmanaged": [unmanaged],
            "deduced": {"currency": "USD", "nanos": 17, "pending_days": 2},
            "deduced_coverage": {"valued_calls": 1, "calls": 2},
            "unspread_fees": {"currency": "USD", "nanos": 900}
        }))
        .unwrap()
    }

    #[test]
    fn fleet_runs_paid_extras_are_optional_and_released_flattened_figures_ignore_them() {
        #[derive(Deserialize, Serialize)]
        struct ReleasedFigures {
            #[serde(flatten)]
            usage: Usage<ExactListValue>,
            covered_by_plan_calls: u64,
        }

        #[derive(Deserialize, Serialize)]
        struct ReleasedEarlier {
            reason: String,
            #[serde(flatten)]
            figures: Usage<ExactListValue>,
        }

        let extras = Some(PaidExtras {
            nanos: 5,
            estimated_nanos: 3,
            calls: 1,
            estimated_calls: 1,
            unpriced_calls: 0,
        });
        let mut row = row("local", 20);
        let mut totals = totals(2);
        assert_eq!(row.whole.paid_extras, None);
        assert_eq!(totals.paid_extras, None);
        assert_eq!(totals.earlier_calls[0].paid_extras, None);
        let previous_figures = serde_json::to_vec(&row.whole).unwrap();
        let previous_earlier = serde_json::to_vec(&totals.earlier_calls[0]).unwrap();
        row.whole.paid_extras = extras;
        totals.earlier_calls[0].paid_extras = extras;
        let released_figures: ReleasedFigures = serde_json::from_value(json!(row.whole)).unwrap();
        let released_earlier: ReleasedEarlier =
            serde_json::from_value(json!(totals.earlier_calls[0])).unwrap();
        assert_eq!(
            serde_json::to_vec(&released_figures).unwrap(),
            previous_figures
        );
        assert_eq!(
            serde_json::to_vec(&released_earlier).unwrap(),
            previous_earlier
        );
    }

    fn serve(read: Read<'_>, starts: &[i64], revision: i64, retired: &[(i64, &str)]) -> RunsPart {
        let mut rows = Vec::new();
        let mut next = None;
        if !read.figures_only {
            for start in starts {
                let row = row(read.computer, *start);
                let p = row.position();
                if read.position.is_some_and(|after| {
                    p.local_tuple() > after.local_tuple()
                        || (p.local_tuple() == after.local_tuple()
                            && !after.includes_equal_on(read.computer))
                }) {
                    continue;
                }
                if rows.len() == read.limit {
                    next = Some("unused callee cursor".into());
                    break;
                }
                rows.push(row);
            }
        }
        let retired = retired
            .iter()
            .filter(|(at, _)| *at > read.first_revision.unwrap_or(revision))
            .map(|(_, id)| Retired {
                key: key(read.computer, id),
                replaced_by: Some(key(read.computer, "replacement")),
            })
            .collect();
        RunsPart {
            revision,
            rows,
            retired,
            next,
            totals: totals(starts.len()),
        }
    }

    fn read<'a>(walk: &'a Walk, computer: &str) -> Read<'a> {
        walk.reads().find(|read| read.computer == computer).unwrap()
    }

    fn ab(walk: Walk, a: &[i64], b: &[i64]) -> FleetPage {
        let local = serve(read(&walk, "a"), a, 3, &[]);
        let remote = serve(read(&walk, "b"), b, 7, &[]);
        walk.merge(local, BTreeMap::from([("b".into(), Ok(remote))]))
            .unwrap()
    }

    fn starts(page: &FleetPage) -> Vec<i64> {
        page.rows.iter().map(|row| row.sort_start_ms).collect()
    }

    #[test]
    fn interleaves_pages_without_consuming_buffered_rows() {
        let mut request = request(2);
        let a = [10, 8];
        let b = [9, 7];
        let first = ab(Walk::plan(&request, "a", roster(&["b"])).unwrap(), &a, &b);
        assert_eq!(starts(&first), [10, 9]);
        request.after = first.next;
        let walk = Walk::plan(&request, "a", roster(&["b"])).unwrap();
        let boundary = Position {
            sort_start_ms: 9,
            kind: "broca".into(),
            id: "run-9".into(),
            computer: "b".into(),
        };
        assert_eq!(read(&walk, "a").position, Some(&boundary));
        assert_eq!(read(&walk, "b").position, Some(&boundary));
        assert!(walk.reads().all(|read| !read.figures_only));
        let second = ab(walk, &a, &b);
        assert_eq!(starts(&second), [8, 7]);
        assert!(second.next.is_none());
    }

    #[test]
    fn ties_cross_the_boundary_in_box_order() {
        let mut request = request(1);
        let a = [10];
        let b = [10];
        let first = ab(Walk::plan(&request, "a", roster(&["b"])).unwrap(), &a, &b);
        assert_eq!(first.rows[0].key, key("a", "run-10"));
        request.after = first.next;
        let walk = Walk::plan(&request, "a", roster(&["b"])).unwrap();
        let position = read(&walk, "b").position.unwrap();
        assert!(!position.includes_equal_on("a"));
        assert!(position.includes_equal_on("b"));
        let second = ab(walk, &a, &b);
        assert_eq!(second.rows[0].key, key("b", "run-10"));
        assert!(second.next.is_none());
    }

    #[test]
    fn runs_sort_uses_storage_kind_then_id_descending() {
        let mut positions = [
            Position {
                sort_start_ms: 1,
                kind: "thalamus".into(),
                id: "z".into(),
                computer: "a".into(),
            },
            Position {
                sort_start_ms: 2,
                kind: "seat".into(),
                id: "z".into(),
                computer: "a".into(),
            },
            Position {
                sort_start_ms: 2,
                kind: "thalamus".into(),
                id: "a".into(),
                computer: "a".into(),
            },
            Position {
                sort_start_ms: 2,
                kind: "thalamus".into(),
                id: "z".into(),
                computer: "b".into(),
            },
            Position {
                sort_start_ms: 2,
                kind: "thalamus".into(),
                id: "z".into(),
                computer: "a".into(),
            },
        ];
        positions.sort_unstable();
        assert_eq!(
            positions.map(|p| (p.sort_start_ms, p.kind, p.id, p.computer)),
            [
                (2, "thalamus".into(), "z".into(), "a".into()),
                (2, "thalamus".into(), "z".into(), "b".into()),
                (2, "thalamus".into(), "a".into(), "a".into()),
                (2, "seat".into(), "z".into(), "a".into()),
                (1, "thalamus".into(), "z".into(), "a".into()),
            ]
        );
    }

    #[test]
    fn exhausted_computer_keeps_figures_and_both_first_revisions() {
        let mut request = request(1);
        let a = [10];
        let b = [9, 8];
        let first = ab(Walk::plan(&request, "a", roster(&["b"])).unwrap(), &a, &b);
        assert_eq!(starts(&first), [10]);
        request.after = first.next;
        let walk = Walk::plan(&request, "a", roster(&["b"])).unwrap();
        let read_a = read(&walk, "a");
        let read_b = read(&walk, "b");
        assert!(read_a.figures_only);
        assert_eq!(read_a.first_revision, Some(3));
        assert!(!read_b.figures_only);
        assert_eq!(read_b.first_revision, Some(7));
        let local = serve(read_a, &a, 4, &[(4, "retired-after-exhaustion")]);
        assert!(local.rows.is_empty());
        let remote = serve(read_b, &b, 8, &[(8, "retired-before-first-row")]);
        let second = walk
            .merge(local, BTreeMap::from([("b".into(), Ok(remote))]))
            .unwrap();
        assert_eq!(starts(&second), [9]);
        assert_eq!(second.revision, 4);
        assert_eq!(second.computers[0].revision, Some(4));
        assert_eq!(second.computers[1].revision, Some(8));
        assert_eq!(
            second
                .retired
                .iter()
                .map(|retired| retired.key.clone())
                .collect::<Vec<_>>(),
            [
                key("a", "retired-after-exhaustion"),
                key("b", "retired-before-first-row")
            ]
        );

        let mut fresh_request = request;
        fresh_request.after = None;
        let fresh = Walk::plan(&fresh_request, "a", roster(&["b"])).unwrap();
        let local = serve(read(&fresh, "a"), &a, 4, &[]);
        let remote = serve(read(&fresh, "b"), &b, 8, &[]);
        let fresh = fresh
            .merge(local, BTreeMap::from([("b".into(), Ok(remote))]))
            .unwrap();
        let second_wire = serde_json::to_value(&second).unwrap();
        assert_eq!(
            second_wire["totals"],
            serde_json::to_value(fresh.totals).unwrap()
        );
        assert_eq!(second.revision, fresh.revision);
        assert_eq!(second_wire["totals"]["executions"], 3);
        assert_eq!(
            second_wire["totals"]["cost"],
            json!([
                {"currency": "EUR", "nanos": -6}, {"currency": "USD", "nanos": 14}
            ])
        );
        assert_eq!(
            second_wire["totals"]["earlier_calls"][0]["list_value"]["nanos"],
            1
        );
        assert_eq!(
            second_wire["totals"]["unmanaged"][0]["list_value"]["nanos"],
            1
        );
        assert_eq!(second_wire["rows"][0]["whole"]["list_value"]["nanos"], 0);
        assert_eq!(
            second_wire["totals"]["earlier_calls"][0]["list_value"]["unvalued"]["by_reason"]
                ["no_rate"],
            2
        );
        assert_no_fees(&second_wire);
        assert!(second_wire["totals"].get("list_value").is_none());

        fresh_request.after = second.next;
        let third = Walk::plan(&fresh_request, "a", roster(&["b"])).unwrap();
        assert_eq!(read(&third, "b").first_revision, Some(7));
        let local = serve(read(&third, "a"), &a, 5, &[(4, "retired-after-exhaustion")]);
        let remote = serve(
            read(&third, "b"),
            &b,
            9,
            &[
                (8, "retired-before-first-row"),
                (9, "retired-after-revision-advanced"),
            ],
        );
        let third = third
            .merge(local, BTreeMap::from([("b".into(), Ok(remote))]))
            .unwrap();
        assert_eq!(starts(&third), [8]);
        assert!(third.next.is_none());
        assert_eq!(
            third.retired[2].key,
            key("b", "retired-after-revision-advanced")
        );
    }

    fn assert_no_fees(value: &Value) {
        match value {
            Value::Object(object) => {
                for (key, value) in object {
                    assert!(!key.starts_with("deduced"));
                    assert!(!matches!(
                        key.as_str(),
                        "fee_share" | "pending_days" | "unspread_fees" | "numerator"
                    ));
                    assert_no_fees(value);
                }
            }
            Value::Array(values) => values.iter().for_each(assert_no_fees),
            _ => {}
        }
    }

    #[test]
    fn added_rows_above_the_boundary_require_a_restart() {
        let mut request = request(1);
        let first = ab(
            Walk::plan(&request, "a", roster(&["b"])).unwrap(),
            &[10],
            &[9],
        );
        request.after = first.next;
        let second = ab(
            Walk::plan(&request, "a", roster(&["b"])).unwrap(),
            &[10],
            &[11, 9],
        );
        assert_eq!(starts(&second), [9]);
        assert_eq!(second.totals.executions, 3);
        assert!(second.next.is_none());
        request.after = None;
        let restarted = ab(
            Walk::plan(&request, "a", roster(&["b"])).unwrap(),
            &[10],
            &[11, 9],
        );
        assert_eq!(starts(&restarted), [11]);
    }

    #[test]
    fn later_rosters_cannot_add_or_reinstate_computers() {
        let mut request = request(1);
        let mut initial = roster(&["a", "b", "c", "d"]);
        initial[3].unavailable = Some(Unavailable::new(Reason::Offline));
        let walk = Walk::plan(&request, "z", initial).unwrap();
        let local = serve(read(&walk, "z"), &[10, 7, 4], 4, &[]);
        let remotes = ["a", "b", "c"]
            .into_iter()
            .map(|id| (id.into(), Ok(serve(read(&walk, id), &[9, 6], 1, &[]))))
            .collect();
        let first = walk.merge(local, remotes).unwrap();
        assert_eq!(first.computers[0].computer, "z");
        request.after = first.next;

        let mut second_roster = roster(&["a", "b", "d", "new"]);
        second_roster[0].name = Some("A new name".into());
        let walk = Walk::plan(&request, "z", second_roster).unwrap();
        let planned: Vec<_> = walk.reads().map(|read| read.computer).collect();
        assert_eq!(planned, ["a", "b", "z"]);
        let local = serve(read(&walk, "z"), &[10, 7, 4], 4, &[]);
        let remote = serve(read(&walk, "a"), &[9, 6], 2, &[]);
        let second = walk
            .merge(
                local,
                BTreeMap::from([
                    ("a".into(), Ok(remote)),
                    ("b".into(), Err(Unavailable::new(Reason::Busy))),
                ]),
            )
            .unwrap();
        assert_eq!(starts(&second), [9]);
        assert_eq!(second.totals.executions, 5);
        let wire = serde_json::to_value(&second).unwrap();
        assert_eq!(
            wire["computers"],
            json!([
                {"computer": "z", "name": null, "included": true, "revision": 4},
                {"computer": "a", "name": "Box a", "included": true, "revision": 2},
                {"computer": "b", "name": "Box b", "included": false, "reason": "busy"},
                {"computer": "c", "name": "Box c", "included": false, "reason": "not_shared"},
                {"computer": "d", "name": "Box d", "included": false, "reason": "offline"}
            ])
        );
        request.after = second.next;

        let walk = Walk::plan(&request, "z", roster(&["a", "b", "c", "d", "new"])).unwrap();
        assert_eq!(
            walk.reads().map(|read| read.computer).collect::<Vec<_>>(),
            ["a", "z"]
        );
        let local = serve(read(&walk, "z"), &[10, 7, 4], 4, &[]);
        let remote = serve(read(&walk, "a"), &[9, 6], 2, &[]);
        let third = walk
            .merge(local, BTreeMap::from([("a".into(), Ok(remote))]))
            .unwrap();
        assert_eq!(starts(&third), [7]);
        assert_eq!(
            serde_json::to_value(third.computers).unwrap(),
            wire["computers"]
        );
    }

    #[test]
    fn cursor_is_bound_to_the_range_filters_and_local_computer_but_not_limit() {
        let mut request = request(1);
        let first = ab(
            Walk::plan(&request, "a", roster(&["b"])).unwrap(),
            &[10, 8],
            &[9, 7],
        );
        request.after = first.next;
        request.limit = Some(2);
        assert!(Walk::plan(&request, "a", roster(&["b"])).is_ok());
        assert!(matches!(
            Walk::plan(&request, "b", roster(&["a"])),
            Err(Error::Refusal("invalid_request"))
        ));
        request.to_ms = 101;
        assert!(matches!(
            Walk::plan(&request, "a", roster(&["b"])),
            Err(Error::Refusal("invalid_request"))
        ));
        request.to_ms = 100;
        request.include_unmanaged = false;
        assert!(matches!(
            Walk::plan(&request, "a", roster(&["b"])),
            Err(Error::Refusal("invalid_request"))
        ));
    }

    #[test]
    fn wire_numerators_are_exact_decimal_strings() {
        let original = ExactListValue {
            numerator: i128::MAX,
            ..ExactListValue::default()
        };
        let mut wire = serde_json::to_value(original).unwrap();
        assert_eq!(wire["numerator"], "170141183460469231731687303715884105727");
        let round_trip: ExactListValue = serde_json::from_value(wire.clone()).unwrap();
        assert_eq!(round_trip.numerator, i128::MAX);
        wire["numerator"] = json!(7);
        assert!(serde_json::from_value::<ExactListValue>(wire).is_err());
    }
}
