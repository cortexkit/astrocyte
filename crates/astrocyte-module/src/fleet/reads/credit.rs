use std::iter;

use astrocyte_core::report::allowances::shared::{
    CalendarRequest, CreditConflicts, Error, EvidencePlan, Month, RetainedUsage,
};
use subc_protocol::{HEADER_LEN, MAX_DELIVERED_FRAME_LEN as FRAME_LIMIT};

use super::{
    client, map_report_error, round, share_read, BTreeMap, BTreeSet, Billing, BillingRead,
    BudgetPeriods, Computer, DeserializeOwned, Failure, Instant, Origin, Refusal, RemoteReply,
    ReportError, Result, Serialize, Session, SharePart, SharedState, Value,
};
use crate::{
    ops::OP_SHARE_READ,
    route_reply::{encoded_len, BODY_LIMIT},
};

pub(super) struct Credit {
    pub(super) billing: Billing,
    pub(super) conflicts: Option<CreditConflicts>,
}

type SharedFigures<T> = (Vec<Computer>, BTreeMap<String, share_read::FigureReply<T>>);
type FigureReplies<T> = BTreeMap<String, RemoteReply<share_read::FigureReply<T>>>;

fn read_error(error: Error) -> Refusal {
    match error {
        Error::TooLarge => share_read::credit_history_too_large(),
        Error::Report(error) => map_report_error(error),
        Error::Invalid(message) => ("internal".into(), message.into()),
    }
}

fn invalid_evidence(error: Error) -> Failure {
    Failure::Invalid(format!("shared credit history: {error:?}"))
}

impl Session {
    pub(super) fn shared_credit(
        &self,
        state: &SharedState,
        now: i64,
        read: BillingRead<'_>,
    ) -> Result<(Credit, BTreeMap<String, Failure>)> {
        let zone = state.allowance_time_zone().zone();
        let calendar = match read {
            BillingRead::Report(request) => CalendarRequest::for_report(request, zone, now),
            BillingRead::Overview(selection) => CalendarRequest::for_spans(
                zone,
                selection
                    .reports()
                    .iter()
                    .map(|report| report.normalized_range()),
            ),
            BillingRead::Runs => CalendarRequest::through(zone, now),
        }
        .map_err(read_error)?;
        let local = state.with_read_op(|conn| calendar.read_part(conn).map_err(read_error))?;
        EvidencePlan::check_calendar(&calendar, &local, FRAME_LIMIT, HEADER_LEN)
            .map_err(read_error)?;

        let ids = self.credit_peers(&BTreeMap::new());
        let mut rejected = BTreeMap::new();
        let mut calendars = BTreeMap::new();
        let phases = if self.deadline.is_some() { 3 } else { 2 };
        let deadline = self.deadline.unwrap_or_else(|| {
            self.runtime
                .block_on(async { Instant::now() + client::COMPUTER_TIMEOUT })
        });
        if !ids.is_empty() {
            let body = body(HistoryParams::new(SharePart::AllowanceCalendar, &calendar))?;
            let replies = self.credit_round(ids, &[body], deadline, phases, |_, reply| {
                calendar
                    .decode_part_bounded(reply, FRAME_LIMIT, HEADER_LEN)
                    .map_err(invalid_evidence)
            })?;
            for (id, reply) in replies {
                match reply {
                    Ok(mut parts) => {
                        calendars.insert(id, parts.pop().expect("one calendar reply"));
                    }
                    Err(failure) => {
                        rejected.insert(id, failure);
                    }
                }
            }
        }

        let month = Month::at_ms(zone, now).ok();
        let retained = match month {
            Some(month)
                if calendar
                    .spans()
                    .iter()
                    .any(|span| span.first <= Some(month) && month <= span.last) =>
            {
                let periods = BudgetPeriods::at(now, zone)
                    .ok_or(ReportError::Calendar)
                    .map_err(map_report_error)?;
                state.retained_allowance_usage(periods)
            }
            _ => Vec::new(),
        };
        let retained_rows = || {
            retained.iter().flat_map(|record| {
                record.keys().filter_map(move |(credential, days)| {
                    Some((
                        record.computer(),
                        RetainedUsage {
                            credential,
                            month: month?,
                            days,
                        },
                    ))
                })
            })
        };
        let mut answered = BTreeSet::new();
        let plan = EvidencePlan::new(
            &calendar,
            iter::once(&local).chain(calendars.values()),
            retained_rows().map(|(_, row)| row),
            FRAME_LIMIT,
            HEADER_LEN,
        )
        .map_err(read_error)?;

        let mut evidence = Vec::new();
        if !plan.requests().is_empty() && !calendars.is_empty() {
            // The plan checked the complete request set before any body was encoded.
            let bodies = plan
                .requests()
                .iter()
                .map(|request| body(HistoryParams::new(SharePart::AllowanceEvidence, request)))
                .collect::<Result<Vec<_>>>()?;
            let replies = self.credit_round(
                calendars.into_keys().collect(),
                &bodies,
                deadline,
                phases - 1,
                |index, reply| {
                    plan.requests()[index]
                        .decode_part(reply)
                        .map_err(invalid_evidence)
                },
            )?;
            for (id, reply) in replies {
                match reply {
                    Ok(batches) => {
                        answered.insert(id);
                        evidence.push(batches);
                    }
                    Err(failure) => {
                        rejected.insert(id, failure);
                    }
                }
            }
        }
        // Each read takes a local snapshot without holding the store across peer I/O.
        let local = plan
            .requests()
            .iter()
            .map(|request| state.with_read_op(|conn| request.read(conn).map_err(read_error)))
            .collect::<Result<Vec<_>>>()?;
        evidence.push(local);
        let silent =
            retained_rows().filter_map(|(id, row)| (!answered.contains(id)).then_some(row));
        let plan = plan.reduce(&evidence, silent).map_err(read_error)?;
        let conflicts = if plan.disputes.is_empty() {
            None
        } else {
            Some(
                CreditConflicts::new(zone, plan.disputes, Some(&plan.billing))
                    .map_err(|message| ("internal".into(), message.into()))?,
            )
        };
        Ok((
            Credit {
                billing: plan.billing,
                conflicts,
            },
            rejected,
        ))
    }

    fn credit_peers(&self, rejected: &BTreeMap<String, Failure>) -> Vec<String> {
        self.roster
            .others(&self.local)
            .filter(|&id| !rejected.contains_key(id) && self.roster.unavailable(id).is_none())
            .map(str::to_owned)
            .collect()
    }

    fn credit_round<T>(
        &self,
        ids: Vec<String>,
        bodies: &[Vec<u8>],
        deadline: Instant,
        phases_left: u32,
        decode: impl Fn(usize, Value) -> RemoteReply<T>,
    ) -> Result<BTreeMap<String, RemoteReply<Vec<T>>>> {
        round(&self.runtime, async {
            let now = Instant::now();
            let cutoff = now + deadline.saturating_duration_since(now) / phases_left;
            client::fetch_decoded(&self.access, &self.roster, ids, bodies, cutoff, decode).await
        })
    }

    pub(super) fn all_shared_checked<T: DeserializeOwned>(
        &self,
        share: &Value,
        credit: &Credit,
        rejected: BTreeMap<String, Failure>,
        check: impl Fn(&str, &T) -> RemoteReply<()>,
    ) -> Result<SharedFigures<T>> {
        let ids = self.credit_peers(&rejected);
        let mut replies = BTreeMap::new();
        if !ids.is_empty() {
            let body = credit.figure_body(share)?;
            let deadline = self.deadline.unwrap_or_else(|| {
                self.runtime
                    .block_on(async { Instant::now() + client::COMPUTER_TIMEOUT })
            });
            replies = self
                .credit_round(ids, &[body], deadline, 1, |_, reply| {
                    share_read::decode_figure_reply(reply, credit.conflicts.as_ref(), None)
                        .map_err(|error| Failure::Invalid(format!("share reply: {error}")))
                })?
                .into_iter()
                .map(|(id, reply)| {
                    (
                        id,
                        reply.map(|mut parts| parts.pop().expect("one figure reply")),
                    )
                })
                .collect();
        }
        Ok(self.collect_figures(replies, rejected, |id, reply| check(id, &reply.figures)))
    }

    /// Runs list can give each computer different walk state. Preflight every
    /// request, then share the common body and attach only the peer's own fields.
    pub(super) fn fetch_shared_figures<T: DeserializeOwned>(
        &self,
        share: &Value,
        credit: &Credit,
        jobs: BTreeMap<String, serde_json::Map<String, Value>>,
        row_count: Option<fn(&T) -> usize>,
    ) -> Result<FigureReplies<T>> {
        if jobs.is_empty() {
            return Ok(BTreeMap::new());
        }
        let body = credit.figure_body(share)?;
        let jobs = jobs
            .into_iter()
            .map(|(id, extra)| Ok((id, figure_suffix(body.len(), &extra)?)))
            .collect::<Result<Vec<_>>>()?;
        let replies = round(&self.runtime, async {
            let deadline = Instant::now() + client::COMPUTER_TIMEOUT;
            client::fetch_decoded_jobs(
                &self.access,
                &self.roster,
                jobs,
                deadline,
                |suffix| {
                    let body = &body;
                    iter::once_with(move || figure_with_suffix(body, suffix))
                },
                |_, reply| {
                    share_read::decode_figure_reply(reply, credit.conflicts.as_ref(), row_count)
                        .map_err(|error| Failure::Invalid(format!("share reply: {error}")))
                },
            )
            .await
        })?;
        Ok(replies
            .into_iter()
            .map(|(id, reply)| {
                (
                    id,
                    reply.map(|mut parts| parts.pop().expect("one figure reply")),
                )
            })
            .collect())
    }
}

#[derive(Serialize)]
struct HistoryParams<'a, T> {
    v: u64,
    part: &'static str,
    origin: Origin,
    #[serde(flatten)]
    members: &'a T,
}

impl<'a, T> HistoryParams<'a, T> {
    fn new(part: SharePart, members: &'a T) -> Self {
        Self {
            v: share_read::VERSION,
            part: part.tag(),
            origin: Origin::CortexKit,
            members,
        }
    }
}

fn body(params: impl Serialize) -> Result<Vec<u8>> {
    #[derive(Serialize)]
    struct Request<T> {
        method: &'static str,
        params: T,
    }
    let request = Request {
        method: OP_SHARE_READ,
        params,
    };
    let encoding_error = |error| ("internal".into(), format!("share request: {error}"));
    if encoded_len(&request).map_err(encoding_error)? > BODY_LIMIT {
        return Err(share_read::credit_history_too_large());
    }
    serde_json::to_vec(&request).map_err(encoding_error)
}

fn figure_suffix(base_len: usize, extra: &serde_json::Map<String, Value>) -> Result<Vec<u8>> {
    if extra.is_empty() {
        return Ok(Vec::new());
    }
    let suffix = serde_json::to_vec(extra)
        .map_err(|error| ("internal".into(), format!("share request: {error}")))?;
    if base_len
        .checked_add(suffix.len() - 1)
        .is_none_or(|len| len > BODY_LIMIT)
    {
        return Err(share_read::credit_history_too_large());
    }
    Ok(suffix)
}

fn figure_with_suffix(body: &[u8], suffix: Vec<u8>) -> Vec<u8> {
    if suffix.is_empty() {
        return body.to_vec();
    }
    // Both fragments come from the JSON encoder. Replace the params and
    // request closing braces with the extra params members and new braces.
    let mut result = Vec::with_capacity(body.len() + suffix.len() - 1);
    result.extend_from_slice(&body[..body.len() - 2]);
    result.push(b',');
    result.extend_from_slice(&suffix[1..]);
    result.push(b'}');
    result
}

#[derive(Serialize)]
pub(super) struct CreditWarning {
    month: Month,
    keys: usize,
}

impl Credit {
    pub(super) fn figure_body(&self, share: &Value) -> Result<Vec<u8>> {
        #[derive(Serialize)]
        struct FigureParams<'a, T> {
            #[serde(flatten)]
            share: &'a Value,
            #[serde(skip_serializing_if = "Option::is_none")]
            allowance: Option<T>,
            #[serde(skip_serializing_if = "Option::is_none")]
            credit_conflicts: Option<&'a CreditConflicts>,
        }
        body(FigureParams {
            share,
            allowance: self.billing.part_ref(),
            credit_conflicts: self.conflicts.as_ref(),
        })
    }

    pub(super) fn warnings(&self, hits: BTreeSet<usize>) -> Vec<CreditWarning> {
        let mut counts = BTreeMap::new();
        if let Some(conflicts) = &self.conflicts {
            for index in hits {
                *counts.entry(conflicts.pairs()[index].1).or_insert(0) += 1;
            }
        }
        counts
            .into_iter()
            .map(|(month, keys)| CreditWarning { month, keys })
            .collect()
    }
}

#[test]
fn shared_credit_figure_body_preflights_fractions_and_conflicts() {
    use serde_json::json;

    let share = json!({"v":1,"part":"report","now_ms":1,"where":{"origin":["cortexkit"]}});
    let make = |credential: &str, disputed| {
        if disputed {
            Credit {
                billing: Billing::default(),
                conflicts: Some(
                    CreditConflicts::new(
                        "UTC".parse().unwrap(),
                        vec![(credential.into(), "2025-01".parse().unwrap())],
                        None,
                    )
                    .unwrap(),
                ),
            }
        } else {
            let wire =
                json!({"time_zone":"UTC","fractions":{(credential):{"2025-01-15":["1","3"]}}});
            Credit {
                billing: Billing::from_part(serde_json::from_value(wire).unwrap()).unwrap(),
                conflicts: None,
            }
        }
    };
    for disputed in [false, true] {
        let body = make("a", disputed).figure_body(&share).unwrap();
        let params = &serde_json::from_slice::<Value>(&body).unwrap()["params"];
        if disputed {
            assert_eq!(
                params["credit_conflicts"]["pairs"],
                json!([["a", "2025-01"]])
            );
        } else {
            assert_eq!(
                params["allowance"]["fractions"]["a"]["2025-01-15"],
                json!(["1", "3"])
            );
        }
        let ordinary_bytes = body.len() - 1;
        let exact = make(&"a".repeat(BODY_LIMIT - ordinary_bytes), disputed);
        assert_eq!(
            exact.figure_body(&share).unwrap().len() + HEADER_LEN,
            FRAME_LIMIT
        );
        let oversized = make(&"a".repeat(BODY_LIMIT - ordinary_bytes + 1), disputed);
        assert_eq!(
            oversized.figure_body(&share).unwrap_err(),
            share_read::credit_history_too_large()
        );
    }
}
