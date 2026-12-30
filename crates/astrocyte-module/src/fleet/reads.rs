use std::{
    collections::{BTreeMap, BTreeSet},
    future::Future,
    sync::Arc,
};

use astrocyte_core::{
    budget_periods::BudgetPeriods,
    execution::read::{self, DetailRequest, DetailView, ListRequest, WholePricing},
    fleet_quota::{self, QuotaPart},
    fleet_runs::{self, Computer, Reason, RunsPart, Walk},
    quota_history::{quota_part, QuotaHistoryRequest},
    report::{
        allowances::{Billing, Plan, UsagePart},
        first_recorded_ms, fleet as report,
        overview::Selection,
        ReportError, ReportRequest,
    },
    usage_origin::Origin,
};
use serde::{de::DeserializeOwned, Deserialize, Serialize};
use serde_json::{json, Map, Value};
use tokio::time::Instant;

use super::{
    client::{self, Discovery, Failure},
    roster::Roster,
};
use crate::{
    abandoned_read,
    ops::{
        computers_member::ComputersRead,
        map_report_error, map_runs_error,
        share_read::{self, FirstRecordedPart, SharePart},
        OpResult,
    },
    peer_exchange::PeerAccess,
    state::{now_ms, SharedState},
};

mod credit;
mod overview;
mod runs;
pub(crate) use overview::read_overview;

#[cfg(test)]
type SessionClock = Arc<std::sync::OnceLock<tokio::runtime::Handle>>;

#[cfg(test)]
thread_local! {
    pub(super) static PAUSE_SESSION_CLOCK: std::cell::Cell<Option<SessionClock>> = const { std::cell::Cell::new(None) };
}

pub(crate) fn read_report(
    state: &SharedState,
    read: ComputersRead<ReportRequest>,
    now: i64,
    shared: bool,
) -> OpResult {
    let origin = read.request.origin().map_err(map_report_error)?;
    let mut params = Value::Object(members(read.params, Some(now))?);
    params["where"]["origin"] = json!([origin]);
    let share = share_read::encode(SharePart::Report, params)?;
    Session::discover(state)?.report(state, &read.request, share, now, shared)
}

pub(crate) fn read_first_recorded(
    state: &SharedState,
    origin: Origin,
) -> Result<(Option<i64>, Vec<Computer>)> {
    let share = share_read::encode(SharePart::FirstRecorded, json!({"origin": origin}))?;
    let (computers, parts) = Session::discover(state)?.all_checked(
        share,
        BTreeMap::new(),
        |_, part: &FirstRecordedPart| {
            if part.origin != origin {
                return Err(Failure::Invalid(
                    "first recorded reply has the wrong origin".into(),
                ));
            }
            Ok(())
        },
    )?;
    // The local snapshot starts only after the peer round has ended.
    let local =
        state.with_read_op(|conn| first_recorded_ms(conn, origin).map_err(map_report_error))?;
    let date = local
        .into_iter()
        .chain(
            parts
                .into_values()
                .filter_map(|part| part.first_recorded_ms),
        )
        .min();
    Ok((date, computers))
}

pub(crate) fn read_quota(
    state: &SharedState,
    read: ComputersRead<QuotaHistoryRequest>,
) -> OpResult {
    let share = share_read::encode(SharePart::Quota, members(read.params, None)?.into())?;
    Session::discover(state)?.quota(state, &read.request, share)
}

pub(crate) fn list_runs(
    state: &SharedState,
    read: ComputersRead<ListRequest>,
    now: i64,
    shared: bool,
) -> OpResult {
    Session::discover(state)?.list(
        state,
        &read.request,
        members(read.params, Some(now))?,
        now,
        shared,
    )
}

pub(crate) fn run_detail(
    state: &SharedState,
    read: ComputersRead<DetailRequest>,
    now: i64,
    shared: bool,
) -> OpResult {
    let share = share_read::encode(
        SharePart::RunsDetail,
        members(read.params, Some(now))?.into(),
    )?;
    Session::discover(state)?.detail(state, &read.request, share, now, shared)
}

type Refusal = (String, String);
type Result<T> = std::result::Result<T, Refusal>;
type RemoteReply<T> = std::result::Result<T, Failure>;

enum BillingRead<'a> {
    Report(&'a ReportRequest),
    Overview(&'a Selection),
    Runs,
}

fn members(params: Value, now: Option<i64>) -> Result<Map<String, Value>> {
    let Value::Object(mut members) = params else {
        return Err(("malformed".into(), "expected a params object".into()));
    };
    // Only the share encoder supplies v. The public decoders accept null for
    // some optional fields; the share wire represents those fields by omission.
    members.remove("v");
    members.retain(|_, value| !value.is_null());
    if let Some(now) = now {
        members.insert("now_ms".into(), now.into());
    }
    Ok(members)
}

fn unavailable() -> Refusal {
    (
        "fleet_unavailable".into(),
        "Fleet reads are unavailable".into(),
    )
}

/// One round of questions to other computers. It is not begun for a caller that
/// is gone. If the caller goes away meanwhile, the read ends as cancelled,
/// whatever the round brought: a missing answer then says nothing about the
/// computer that was asked.
fn round<T>(runtime: &tokio::runtime::Runtime, questions: impl Future<Output = T>) -> Result<T> {
    let Some(caller) = abandoned_read::cancellation() else {
        return Ok(runtime.block_on(questions));
    };
    // Dropping the exchange releases its connection even when the peer is
    // silent. Don't wait for the deadline to notice that the caller left.
    runtime.block_on(async {
        tokio::select! {
            biased;
            _ = caller.cancelled() => Err(abandoned_read::refusal()),
            answers = questions => {
                if caller.is_cancelled() {
                    Err(abandoned_read::refusal())
                } else {
                    Ok(answers)
                }
            }
        }
    })
}

#[test]
fn a_cancelled_round_drops_the_exchange_before_the_peer_deadline() {
    use futures_util::FutureExt;
    use tokio_util::sync::CancellationToken;
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .start_paused(true)
        .build()
        .unwrap();
    let token = CancellationToken::new();
    let cancelled = abandoned_read::stop_reads_when(token.clone(), async {
        round(&runtime, async {
            token.cancel();
            tokio::time::sleep(std::time::Duration::from_secs(15)).await;
            panic!("a departed caller waited for the peer deadline");
        })
    })
    .now_or_never()
    .unwrap();
    assert_eq!(cancelled, Err::<(), _>(abandoned_read::refusal()));
    let reply_race = CancellationToken::new();
    let cancelled = abandoned_read::stop_reads_when(reply_race.clone(), async {
        round(&runtime, async {
            reply_race.cancel();
            42
        })
    })
    .now_or_never()
    .unwrap();
    assert_eq!(cancelled, Err(abandoned_read::refusal()));
    let cancelled = abandoned_read::stop_reads_when(token, async {
        round(&runtime, async {
            panic!("a new exchange started after cancellation")
        })
    })
    .now_or_never()
    .unwrap();
    assert_eq!(cancelled, Err::<(), _>(abandoned_read::refusal()));
}

struct Session {
    access: PeerAccess,
    local: String,
    roster: Arc<Roster>,
    #[cfg(test)]
    _clock: Option<tokio::sync::oneshot::Sender<()>>,
    runtime: tokio::runtime::Runtime,
    deadline: Option<Instant>,
}

impl Session {
    fn discover(state: &SharedState) -> Result<Self> {
        Self::discover_with_deadline(state, None)
    }

    fn discover_with_deadline(state: &SharedState, deadline: Option<Instant>) -> Result<Self> {
        let local = state.attested_computer().ok_or_else(unavailable)?;
        let client = state.fleet_client();
        let access = client.access(state).ok_or_else(unavailable)?;
        // Dispatch runs on the request thread outside the daemon executor.
        // Do not keep peer connections (or their I/O tasks) past this request.
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .map_err(|_| unavailable())?;
        #[cfg(test)]
        let clock = PAUSE_SESSION_CLOCK.take().map(|handle| {
            let (stop, parked) = tokio::sync::oneshot::channel();
            runtime.block_on(async {
                tokio::time::pause();
                // The socket fake runs on another thread. Only advance time
                // when it asks, not while the client is waiting for its I/O.
                drop(tokio::task::spawn_blocking(move || parked.blocking_recv()));
            });
            handle.set(runtime.handle().clone()).unwrap();
            stop
        });
        let Discovery::Roster(roster) = round(&runtime, client.discover_before(&access, deadline))?
        else {
            return Err(unavailable());
        };
        Ok(Self {
            access,
            local,
            roster,
            #[cfg(test)]
            _clock: clock,
            runtime,
            deadline,
        })
    }

    fn fetch_batch<T: DeserializeOwned>(
        &self,
        jobs: BTreeMap<String, Vec<Value>>,
    ) -> Result<BTreeMap<String, RemoteReply<Vec<T>>>> {
        round(&self.runtime, async {
            match self.deadline {
                Some(deadline) => {
                    client::fetch_with_deadline(&self.access, &self.roster, jobs, deadline).await
                }
                None => client::fetch(&self.access, &self.roster, jobs).await,
            }
        })
    }

    fn fetch<T: DeserializeOwned>(
        &self,
        jobs: impl IntoIterator<Item = (String, Value)>,
    ) -> Result<BTreeMap<String, RemoteReply<T>>> {
        let jobs = jobs
            .into_iter()
            .map(|(id, params)| (id, vec![params]))
            .collect();
        let replies = self.fetch_batch(jobs)?;
        Ok(replies
            .into_iter()
            .map(|(id, reply)| {
                (
                    id,
                    reply.and_then(|mut parts| {
                        parts.pop().ok_or(Failure::Invalid("empty reply".into()))
                    }),
                )
            })
            .collect())
    }

    fn all<T: DeserializeOwned>(
        &self,
        share: Value,
    ) -> Result<(Vec<Computer>, BTreeMap<String, T>)> {
        self.all_except(share, BTreeMap::new())
    }

    fn all_except<T: DeserializeOwned>(
        &self,
        share: Value,
        rejected: BTreeMap<String, Failure>,
    ) -> Result<(Vec<Computer>, BTreeMap<String, T>)> {
        self.all_checked(share, rejected, |_, _| Ok(()))
    }

    fn all_checked<T: DeserializeOwned>(
        &self,
        share: Value,
        rejected: BTreeMap<String, Failure>,
        check: impl Fn(&str, &T) -> RemoteReply<()>,
    ) -> Result<(Vec<Computer>, BTreeMap<String, T>)> {
        let remotes = self.fetch(
            self.roster
                .others(&self.local)
                .filter(|id| !rejected.contains_key(*id))
                .map(|id| (id.into(), share.clone())),
        )?;
        Ok(self.collect_figures(remotes, rejected, check))
    }

    fn collect_figures<T>(
        &self,
        mut remotes: BTreeMap<String, RemoteReply<T>>,
        mut rejected: BTreeMap<String, Failure>,
        check: impl Fn(&str, &T) -> RemoteReply<()>,
    ) -> (Vec<Computer>, BTreeMap<String, T>) {
        let mut parts = BTreeMap::new();
        let entries = self
            .roster
            .entries(&self.local, |id| {
                let reply = remotes
                    .remove(id)
                    .map(|reply| reply.and_then(|part| check(id, &part).map(|()| part)))
                    .or_else(|| rejected.remove(id).map(Err));
                match reply {
                    Some(Ok(part)) => {
                        parts.insert(id.into(), part);
                        None
                    }
                    Some(Err(failure)) => {
                        Some(self.roster.computers[id].with_reason(failure.reason()))
                    }
                    None => self.roster.unavailable(id),
                }
            })
            .collect();
        (entries, parts)
    }

    fn report(
        &self,
        state: &SharedState,
        request: &ReportRequest,
        mut share: Value,
        now: i64,
        shared: bool,
    ) -> OpResult {
        let origin = request.origin().map_err(map_report_error)?;
        // Credit never applies to usage outside CortexKit, so there is no history to share.
        let (entries, parts, warnings) = if shared && origin == Origin::CortexKit {
            let (credit, rejected) =
                self.shared_credit(state, now, BillingRead::Report(request))?;
            let (entries, peers) =
                self.all_shared_checked(&share, &credit, rejected, |_, _| Ok(()))?;
            let (mut parts, mut hits) = split_figure_replies(peers);
            let (local, local_hits) = state.with_read_op(|conn| {
                match &credit.conflicts {
                    Some(conflicts) => report::read_billed_part_with_hits(
                        conn,
                        request,
                        now,
                        &credit.billing,
                        conflicts,
                    ),
                    None => report::read_billed_part(conn, request, now, &credit.billing)
                        .map(|part| (part, Vec::new())),
                }
                .map_err(map_report_error)
            })?;
            hits.extend(local_hits);
            parts.insert(self.local.clone(), local);
            (entries, parts, Some(credit.warnings(hits)))
        } else {
            let (billing, rejected) = match origin {
                Origin::CortexKit => self.billing(state, now, BillingRead::Report(request))?,
                Origin::Unmanaged => (Billing::default(), BTreeMap::new()),
            };
            if let Some(part) = billing.part() {
                share["allowance"] = json!(part);
            }
            let (entries, mut parts) = self.all_except(share, rejected)?;
            // Read only once peer I/O has finished so a peer can also take our reader.
            let local = state.with_read_op(|conn| {
                report::read_billed_part(conn, request, now, &billing).map_err(map_report_error)
            })?;
            parts.insert(self.local.clone(), local);
            (entries, parts, shared.then(Vec::new))
        };
        let mut merged =
            report::merge(request, now, &self.local, parts).map_err(map_report_error)?;
        let computers = entries
            .into_iter()
            .map(|computer| {
                let figures = merged.computers.remove(&computer.computer);
                ReportComputer { computer, figures }
            })
            .collect();
        value(Reply {
            response: merged.report,
            computers,
            credit_warnings: warnings,
        })
    }

    /// The free part of each key's days, from what every computer used. Reports
    /// cover only their requested months. Runs can include calls from long before
    /// the range, so they take every month from the first with an allowance.
    ///
    /// The second value holds the computers that gave no usage. The caller must leave
    /// their calls out.
    fn billing(
        &self,
        state: &SharedState,
        now: i64,
        read: BillingRead<'_>,
    ) -> Result<(Billing, BTreeMap<String, Failure>)> {
        let zone = state.allowance_time_zone().zone();
        let inputs = state.with_read_op(|conn| -> Result<_> {
            let plan = match read {
                BillingRead::Report(request) => {
                    Plan::load(conn, request, zone, Some(now)).map(Some)
                }
                BillingRead::Overview(selection) => selection.allowance_plan(conn, zone),
                BillingRead::Runs => Plan::up_to(conn, zone, now).map(Some),
            }
            .map_err(map_report_error)?;
            plan.map(|plan| plan.local_usage(conn).map(|usage| (plan, usage)))
                .transpose()
                .map_err(map_report_error)
        })?;
        let Some((plan, usage)) = inputs else {
            return Ok((Billing::default(), BTreeMap::new()));
        };
        let queries = plan
            .requests()
            .iter()
            .map(|request| {
                let mut params = json!(request);
                params["origin"] = json!(Origin::CortexKit);
                share_read::encode(SharePart::AllowanceUsage, params)
            })
            .collect::<Result<Vec<_>>>()?;
        let mut rejected = BTreeMap::new();
        let mut peers = Vec::new();
        if !queries.is_empty() {
            let mut answered = BTreeSet::new();
            let jobs = self
                .roster
                .others(&self.local)
                .map(|id| (id.into(), queries.clone()))
                .collect();
            let replies = self.fetch_batch::<UsagePart>(jobs)?;
            for (id, reply) in replies {
                match reply.and_then(|parts| {
                    plan.peer_usage(parts)
                        .ok_or_else(|| Failure::Invalid("invalid allowance usage".into()))
                }) {
                    Ok(usage) => {
                        answered.insert(id);
                        peers.push(usage);
                    }
                    Err(failure) => {
                        rejected.insert(id, failure);
                    }
                }
            }
            // Count a silent computer's last synced usage only if it was split
            // by origin. A live answer replaces its synced usage, even if the
            // computer later fails to answer the report itself.
            let month = BudgetPeriods::at(now, zone)
                .ok_or(ReportError::Calendar)
                .map_err(map_report_error)?;
            let keys = plan.keys_in(month.month).map_err(map_report_error)?;
            for synced in state.synced_allowance_usage(&answered, &keys, month) {
                peers.push(
                    plan.synced_usage(month.month, synced)
                        .map_err(map_report_error)?,
                );
            }
        }
        let billing = plan.billing(usage, peers).map_err(map_report_error)?;
        Ok((billing, rejected))
    }

    fn quota(&self, state: &SharedState, request: &QuotaHistoryRequest, share: Value) -> OpResult {
        let (entries, mut parts) = self.all::<QuotaPart>(share)?;
        let local = state.with_read_op(|conn| {
            quota_part(conn, request).map_err(|error| (error.code().into(), error.message()))
        })?;
        parts.insert(self.local.clone(), local);
        let computers = entries
            .into_iter()
            .map(|computer| QuotaComputer {
                data_through_ms: parts
                    .get(&computer.computer)
                    .and_then(|part| part.data_through_ms),
                computer,
            })
            .collect();
        let (ids, parts): (Vec<_>, Vec<_>) = parts.into_iter().unzip();
        let history = fleet_quota::merge(ids.iter().map(String::as_str).zip(parts));
        value(Reply {
            response: history,
            computers,
            credit_warnings: None,
        })
    }

    fn list(
        &self,
        state: &SharedState,
        request: &ListRequest,
        mut members: Map<String, Value>,
        now: i64,
        shared: bool,
    ) -> OpResult {
        let walk =
            Walk::plan(request, &self.local, self.roster.runs_roster()).map_err(map_runs_error)?;
        members.remove("after");
        if shared {
            return self.shared_runs_list(state, request, members, now, walk);
        }
        let (billing, rejected) = self.billing(state, now, BillingRead::Runs)?;
        if let Some(part) = billing.part() {
            members.insert("allowance".into(), json!(part));
        }
        let jobs = walk
            .reads()
            .filter(|read| read.computer != self.local && !rejected.contains_key(read.computer))
            .map(|read| {
                let mut members = members.clone();
                if let Some(position) = read.position {
                    members.insert("position".into(), json!(position));
                }
                if let Some(revision) = read.first_revision {
                    members.insert("first_revision".into(), revision.into());
                }
                if read.figures_only {
                    members.insert("figures_only".into(), true.into());
                }
                let params = share_read::encode(SharePart::RunsList, members.into())?;
                Ok((read.computer.into(), params))
            })
            .collect::<Result<Vec<_>>>()?;
        let remotes = self
            .fetch::<RunsPart>(jobs)?
            .into_iter()
            .chain(rejected.into_iter().map(|(id, failure)| (id, Err(failure))))
            .map(|(id, reply)| {
                let reply = reply
                    .map_err(|failure| self.roster.computers[&id].with_reason(failure.reason()));
                (id, reply)
            })
            .collect();

        let local = walk
            .reads()
            .find(|read| read.computer == self.local)
            .ok_or_else(|| {
                map_runs_error(astrocyte_core::runs::Error::Refusal("invalid_request"))
            })?;
        let status = crate::run_status::snapshot(state, now_ms(), tokio::time::Instant::now());
        let part = state.with_read_op(|conn| {
            read::runs_part(
                conn,
                request,
                Some(&self.local),
                status,
                now,
                local,
                &billing,
            )
            .map_err(map_runs_error)
        })?;
        value(walk.merge(part, remotes).map_err(map_runs_error)?)
    }

    fn detail(
        &self,
        state: &SharedState,
        request: &DetailRequest,
        mut share: Value,
        now: i64,
        shared: bool,
    ) -> OpResult {
        let owner = &request.key.computer;
        if owner != &self.local && !self.roster.computers.contains_key(owner) {
            return Err(map_runs_error(astrocyte_core::runs::Error::Refusal(
                "not_found",
            )));
        }
        let (credit, mut rejected) = if shared {
            self.shared_credit(state, now, BillingRead::Runs)?
        } else {
            let (billing, rejected) = self.billing(state, now, BillingRead::Runs)?;
            (
                credit::Credit {
                    billing,
                    conflicts: None,
                },
                rejected,
            )
        };
        if let Some(failure) = rejected.remove(owner) {
            return Err(owner_unavailable(failure.reason()));
        }
        if !shared {
            if let Some(part) = credit.billing.part() {
                share["allowance"] = json!(part);
            }
        }
        let (detail, hits) = if owner == &self.local {
            if shared {
                let reply = share_read::runs_detail_figures(
                    state,
                    request,
                    now,
                    &credit.billing,
                    credit.conflicts.as_ref(),
                )?;
                (value(reply.figures)?, reply.credit_hits)
            } else {
                (share_read::dispatch_share_read(state, share)?, Vec::new())
            }
        } else {
            if shared {
                if let Some(unavailable) = self.roster.unavailable(owner) {
                    return Err(owner_unavailable(unavailable.reason));
                }
            }
            let credit = shared.then_some(&credit);
            match request.view {
                Some(DetailView::Summary) => {
                    self.owner_detail(owner, share, credit, |detail: &DetailSummary| {
                        detail.v == 2
                            && detail.row.key == request.key
                            && detail.whole_pricing.calls == detail.row.whole.usage.calls
                    })?
                }
                None => self.owner_detail(owner, share, credit, |detail: &Detail| {
                    detail.v == 2 && detail.row.key == request.key
                })?,
            }
        };
        let computers = self
            .roster
            .entries(&self.local, |id| self.roster.unavailable(id))
            .collect();
        value(Reply {
            response: detail,
            computers,
            credit_warnings: shared.then(|| credit.warnings(hits.into_iter().collect())),
        })
    }

    fn owner_detail<T: DeserializeOwned + Serialize>(
        &self,
        owner: &str,
        share: Value,
        credit: Option<&credit::Credit>,
        valid: impl FnOnce(&T) -> bool,
    ) -> Result<(Value, Vec<usize>)> {
        let reply = if let Some(credit) = credit {
            self.fetch_shared_figures(
                &share,
                credit,
                [(owner.to_owned(), Map::new())].into(),
                None,
            )?
            .remove(owner)
        } else {
            self.fetch([(owner.to_owned(), share)])?
                .remove(owner)
                .map(|reply| {
                    reply.map(|figures| share_read::FigureReply {
                        figures,
                        credit_hits: Vec::new(),
                        row_hits: None,
                    })
                })
        };
        match reply {
            Some(Ok(reply)) if valid(&reply.figures) => {
                Ok((value(reply.figures)?, reply.credit_hits))
            }
            Some(Err(Failure::Module(error)))
                if matches!(
                    error.code.as_str(),
                    "not_found" | "invalid_request" | "invalid_range"
                ) =>
            {
                Err((error.code, error.message))
            }
            Some(Err(failure)) => Err(owner_unavailable(failure.reason())),
            _ => Err(owner_unavailable(Reason::Error)),
        }
    }
}

#[derive(Serialize)]
struct Reply<T, C> {
    #[serde(flatten)]
    response: T,
    computers: Vec<C>,
    #[serde(skip_serializing_if = "Option::is_none")]
    credit_warnings: Option<Vec<credit::CreditWarning>>,
}

fn split_figure_replies<T>(
    replies: BTreeMap<String, share_read::FigureReply<T>>,
) -> (BTreeMap<String, T>, BTreeSet<usize>) {
    let mut hits = BTreeSet::new();
    let parts = replies
        .into_iter()
        .map(|(id, reply)| {
            hits.extend(reply.credit_hits);
            (id, reply.figures)
        })
        .collect();
    (parts, hits)
}

#[derive(Serialize)]
struct ReportComputer {
    #[serde(flatten)]
    computer: Computer,
    #[serde(flatten)]
    figures: Option<report::ComputerFigures>,
}

#[derive(Serialize)]
struct QuotaComputer {
    #[serde(flatten)]
    computer: Computer,
    #[serde(skip_serializing_if = "Option::is_none")]
    data_through_ms: Option<i64>,
}

#[derive(Deserialize, Serialize)]
struct Detail {
    v: u32,
    row: fleet_runs::Row<Map<String, Value>>,
    items: Vec<Map<String, Value>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    next: Option<String>,
    // Keep ignoring unknown peer fields, but refuse a summary where a page was requested.
    #[serde(
        rename = "whole_pricing",
        default,
        deserialize_with = "refuse_summary",
        skip_serializing
    )]
    _whole_pricing: (),
}

fn refuse_summary<'de, D: serde::Deserializer<'de>>(_: D) -> std::result::Result<(), D::Error> {
    Err(serde::de::Error::custom(
        "a detail page cannot contain whole_pricing",
    ))
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct DetailSummary {
    v: u32,
    row: fleet_runs::Row<Map<String, Value>>,
    whole_pricing: WholePricing,
}

fn owner_unavailable(reason: Reason) -> Refusal {
    let reason = match json!(reason) {
        Value::String(reason) => reason,
        _ => unreachable!("fleet reasons serialize as strings"),
    };
    (
        "computer_unavailable".into(),
        format!("The computer that owns this run is unavailable: {reason}"),
    )
}

fn value(response: impl Serialize) -> OpResult {
    serde_json::to_value(response)
        .map_err(|error| ("internal".into(), format!("fleet reply: {error}")))
}

#[cfg(test)]
#[test]
fn shared_credit_share_detail_preserves_inner_decoder() {
    use astrocyte_core::report::allowances::shared::CreditConflicts;

    let computer = "00000000000000000000000000000001";
    let state = crate::state::test_state();
    state.identify_budget_computer(Some(computer.parse().unwrap()));
    super::tests::seed_run(&state, "fixture", 20);
    let mut figures = share_read::dispatch_share_read(&state, json!({"v":1,"part":"runs_detail",
        "now_ms":500,"key":{"computer":computer,"kind":"run","id":{"runner":"broca","run_id":"fixture"}}}))
        .unwrap();
    figures["extra"] = json!("ignored");
    let conflicts = CreditConflicts::decode(
        json!({"time_zone":"UTC","pairs":[["payer","1970-01"]]}),
        None,
    )
    .unwrap();
    let reply = json!({"figures":figures,"credit_hits":[]});
    let decoded =
        share_read::decode_figure_reply::<Detail>(reply.clone(), Some(&conflicts), None).unwrap();
    assert_eq!(decoded.figures.row.key.computer, computer);
    assert!(decoded.credit_hits.is_empty());

    let mut invalid = reply;
    invalid["figures"]["whole_pricing"] = Value::Null;
    assert!(share_read::decode_figure_reply::<Detail>(invalid, Some(&conflicts), None).is_err());
}
