use std::{
    collections::{BTreeMap, BTreeSet},
    sync::Arc,
};

use astrocyte_core::{
    budget_periods::BudgetPeriods,
    execution::read::{self, DetailRequest, ListRequest},
    fleet_quota::{self, QuotaPart},
    fleet_runs::{self, Computer, Reason, RunsPart, Walk},
    quota_history::{quota_part, QuotaHistoryRequest},
    report::{
        allowances::{Plan, UsagePart},
        fleet as report, ReportError, ReportRequest,
    },
};
use serde::{de::DeserializeOwned, Deserialize, Serialize};
use serde_json::{json, Map, Value};

use super::{
    client::{self, Discovery, Failure},
    roster::Roster,
};
use crate::{
    ops::{
        self, map_report_error, map_runs_error,
        share_read::{self, SharePart},
        OpResult,
    },
    peer_exchange::PeerAccess,
    state::{now_ms, SharedState},
};

pub(crate) fn dispatch(
    state: &SharedState,
    method: &str,
    params: Value,
    clock: impl FnOnce() -> i64,
) -> OpResult {
    match method {
        ops::OP_REPORT => {
            let request = decode(&params, "malformed", "report params")?;
            let now = clock();
            let share = share_read::encode(SharePart::Report, members(params, Some(now))?.into())?;
            Session::discover(state)?.report(state, &request, share, now)
        }
        ops::OP_QUOTA_HISTORY => {
            let request = decode(&params, "malformed", "quota history params")?;
            let share = share_read::encode(SharePart::Quota, members(params, None)?.into())?;
            Session::discover(state)?.quota(state, &request, share)
        }
        ops::OP_RUNS_LIST => {
            let request = decode(&params, "invalid_request", "runs list v2 params")?;
            let now = clock();
            Session::discover(state)?.list(state, &request, members(params, Some(now))?, now)
        }
        ops::OP_RUNS_DETAIL => {
            let request = decode(&params, "invalid_request", "runs detail v2 params")?;
            let share = share_read::encode(
                SharePart::RunsDetail,
                members(params, Some(clock()))?.into(),
            )?;
            Session::discover(state)?.detail(state, &request, share)
        }
        _ => unreachable!("only fleet reads dispatch here"),
    }
}

type Refusal = (String, String);
type Result<T> = std::result::Result<T, Refusal>;
type RemoteReply<T> = std::result::Result<T, Failure>;

fn decode<T: DeserializeOwned>(params: &Value, code: &str, context: &str) -> Result<T> {
    T::deserialize(params).map_err(|error| (code.into(), format!("{context}: {error}")))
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

struct Session {
    access: PeerAccess,
    local: String,
    roster: Arc<Roster>,
    runtime: tokio::runtime::Runtime,
}

impl Session {
    fn discover(state: &SharedState) -> Result<Self> {
        let local = state.attested_computer().ok_or_else(unavailable)?;
        let client = state.fleet_client();
        let access = client.access(state).ok_or_else(unavailable)?;
        // Dispatch runs on the request thread outside the daemon executor.
        // Do not keep peer connections (or their I/O tasks) past this request.
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .map_err(|_| unavailable())?;
        let Discovery::Roster(roster) = runtime.block_on(client.discover(&access)) else {
            return Err(unavailable());
        };
        Ok(Self {
            access,
            local,
            roster,
            runtime,
        })
    }

    fn fetch<T: DeserializeOwned>(
        &self,
        jobs: impl IntoIterator<Item = (String, Value)>,
    ) -> BTreeMap<String, RemoteReply<T>> {
        let jobs = jobs
            .into_iter()
            .map(|(id, params)| (id, vec![params]))
            .collect();
        self.runtime
            .block_on(client::fetch(&self.access, &self.roster, jobs))
            .into_iter()
            .map(|(id, reply)| {
                (
                    id,
                    reply.and_then(|mut parts| {
                        parts.pop().ok_or(Failure::Invalid("empty reply".into()))
                    }),
                )
            })
            .collect()
    }

    fn all<T: DeserializeOwned>(&self, share: Value) -> (Vec<Computer>, BTreeMap<String, T>) {
        self.all_except(share, BTreeMap::new())
    }

    fn all_except<T: DeserializeOwned>(
        &self,
        share: Value,
        mut rejected: BTreeMap<String, Failure>,
    ) -> (Vec<Computer>, BTreeMap<String, T>) {
        let mut remotes = self.fetch(
            self.roster
                .others(&self.local)
                .filter(|id| !rejected.contains_key(*id))
                .map(|id| (id.into(), share.clone())),
        );
        let mut parts = BTreeMap::new();
        let entries = self
            .roster
            .entries(&self.local, |id| {
                match remotes.remove(id).or_else(|| rejected.remove(id).map(Err)) {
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
    ) -> OpResult {
        let zone = state.allowance_time_zone().zone();
        let (plan, usage) = state.with_read_op(|conn| {
            let plan = Plan::load(conn, request, zone, Some(now)).map_err(map_report_error)?;
            let usage = plan.local_usage(conn).map_err(map_report_error)?;
            Ok((plan, usage))
        })?;
        let queries = plan
            .requests()
            .iter()
            .map(|request| share_read::encode(SharePart::AllowanceUsage, json!(request)))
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
            for (id, reply) in
                self.runtime
                    .block_on(client::fetch::<UsagePart>(&self.access, &self.roster, jobs))
            {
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
            // A computer that doesn't answer still used its share of this month's
            // allowance. Count what it last synced, as spend limits do, or the
            // calls reported here would look free until it wakes. A live answer
            // covers the same calls, so it replaces the synced usage.
            let month = BudgetPeriods::at(now, zone)
                .ok_or(ReportError::Calendar)
                .map_err(map_report_error)?;
            let keys = plan.keys_in(month.month).map_err(map_report_error)?;
            for synced in state.synced_allowance_usage(&answered, &keys, month, zone.name()) {
                peers.push(
                    plan.synced_usage(month.month, synced)
                        .map_err(map_report_error)?,
                );
            }
        }
        let billing = plan.billing(usage, peers).map_err(map_report_error)?;
        if let Some(part) = billing.part() {
            share["allowance"] = json!(part);
        }
        let (entries, mut parts) = self.all_except(share, rejected);
        // Read only after every outbound call has completed. The callee can
        // take its own reader even while it is asking this computer for a share.
        let local = state.with_read_op(|conn| {
            report::read_billed_part(conn, request, now, &billing).map_err(map_report_error)
        })?;
        parts.insert(self.local.clone(), local);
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
        })
    }

    fn quota(&self, state: &SharedState, request: &QuotaHistoryRequest, share: Value) -> OpResult {
        let (entries, mut parts) = self.all::<QuotaPart>(share);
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
        })
    }

    fn list(
        &self,
        state: &SharedState,
        request: &ListRequest,
        mut members: Map<String, Value>,
        now: i64,
    ) -> OpResult {
        let walk =
            Walk::plan(request, &self.local, self.roster.runs_roster()).map_err(map_runs_error)?;
        members.remove("after");
        let jobs = walk
            .reads()
            .filter(|read| read.computer != self.local)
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
            .fetch::<RunsPart>(jobs)
            .into_iter()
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
            read::runs_part(conn, request, Some(&self.local), status, now, local)
                .map_err(map_runs_error)
        })?;
        value(walk.merge(part, remotes).map_err(map_runs_error)?)
    }

    fn detail(&self, state: &SharedState, request: &DetailRequest, share: Value) -> OpResult {
        let owner = &request.key.computer;
        let detail = if owner == &self.local {
            // The local share handler already projects the owner's row onto
            // fee-free figures. No remote share is needed for a local owner.
            share_read::dispatch_share_read(state, share)?
        } else {
            if !self.roster.computers.contains_key(owner) {
                return Err(map_runs_error(astrocyte_core::runs::Error::Refusal(
                    "not_found",
                )));
            }
            let result = self.fetch::<Detail>([(owner.clone(), share)]).remove(owner);
            match result {
                Some(Ok(detail)) if detail.v == 2 && detail.row.key == request.key => {
                    value(detail)?
                }
                Some(Err(Failure::Module(error)))
                    if matches!(
                        error.code.as_str(),
                        "not_found" | "invalid_request" | "invalid_range"
                    ) =>
                {
                    return Err((error.code, error.message));
                }
                Some(Err(failure)) => return Err(owner_unavailable(failure.reason())),
                _ => return Err(owner_unavailable(Reason::Error)),
            }
        };
        let computers = self
            .roster
            .entries(&self.local, |id| self.roster.unavailable(id))
            .collect();
        value(Reply {
            response: detail,
            computers,
        })
    }
}

#[derive(Serialize)]
struct Reply<T, C> {
    #[serde(flatten)]
    response: T,
    computers: Vec<C>,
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
