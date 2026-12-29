use super::*;
use crate::{
    fleet::tests::{computer, roster, Daemon, Reply},
    ops::{self, OP_REPORT, OP_RUNS_DETAIL, OP_RUNS_LIST, OP_RUNS_ROWS},
    refresher::rebuild_summaries_for_test,
};
use astrocyte_core::{ingest::RecordDisposition, report::valuation::ValuationMaintenance};
use serde::Deserialize;

mod samples;

const DIR: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/test-vectors/paid-extras-v1");
const LEDGER: &[u8] = include_bytes!(concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/test-vectors/paid-extras-v1/ledger.json"
));
const TODAY: i64 = NOW - 8 * HOUR;
const START: i64 = TODAY - DAY;
const END: i64 = TODAY + DAY;
const MINUTE: i64 = 60_000;
const PEER: &str = "00000000000000000000000000000002";
const AGENT: &str = "example-writer";
const PROJECT: &str = "example-project";

#[derive(Deserialize)]
struct Ledger {
    calls: Vec<Call>,
}

#[derive(Clone, Copy, Deserialize)]
#[serde(rename_all = "snake_case")]
enum Mark {
    Confirmed,
    Routed,
    ProviderFalse,
}

#[derive(Deserialize)]
struct Call {
    id: String,
    minute: i64,
    mark: Option<Mark>,
    currency: Option<String>,
    model: Option<String>,
    heads: Vec<Head>,
    adjustment: Option<i64>,
    reservation_nanos: Option<i64>,
    #[serde(default)]
    peer: bool,
    #[serde(default)]
    earlier: bool,
}

#[derive(Deserialize)]
struct Head {
    role: String,
    nanos: Option<i64>,
    quantity: Option<i64>,
    #[serde(default)]
    estimated: bool,
    #[serde(default)]
    pending: bool,
}

impl Call {
    fn event(&self, marked: bool) -> EventRecordRequest {
        let measurements: BTreeMap<_, _> = self
            .heads
            .iter()
            .map(|head| {
                (
                    &head.role,
                    measurement(&head.role, head.quantity.unwrap_or(1)),
                )
            })
            .collect();
        let run = if self.earlier {
            None
        } else if self.peer {
            Some("peer")
        } else {
            Some("mixed")
        };
        let basis = if matches!(self.mark, Some(Mark::ProviderFalse)) {
            "subscription_included"
        } else {
            "metered_api"
        };
        let mut event: EventRecordRequest = serde_json::from_value(json!({
            "producer":"broca", "producer_ref":self.id, "run_ref":run,
            "provider":"anthropic", "model":self.model.as_deref().unwrap_or("mixed"),
            "occurred_at_ms":self.at(), "charge_basis":basis,
            "owner":{"agent_id":AGENT,"project_id":PROJECT},
            "measurements":measurements.into_values().collect::<Vec<_>>(),
        }))
        .unwrap();
        event.resolved_credential = Some(SIGN_IN.into());
        event.runner = Some("broca".into());
        // A reader writes the owner stamp when its event names a budget request.
        // Only the reservation-fallback call actually has a matching hold.
        event.budget_request_id = Some(self.id.clone());
        if marked {
            event.plan_credit = self.mark.map(|mark| match mark {
                Mark::Confirmed => CONFIRMED,
                Mark::Routed => ROUTED,
                Mark::ProviderFalse => PlanCredit::new(true, Some(false)).unwrap(),
            });
        }
        event
    }

    fn at(&self) -> i64 {
        NOW + self.minute * MINUTE
    }

    fn seed(&self, state: &SharedState, marked: bool) {
        if let Some(reservation) = self.reservation_nanos {
            let verdict = ops::budget_verdict_for_module_with_clock(
                state,
                &json!({"request_id":self.id,"kind":"model","est_cost_nanos":reservation,
                    "agent_id":AGENT,"project_id":PROJECT,"credential_id":SIGN_IN}),
                "example-spender",
                || self.at() - MINUTE,
            )
            .unwrap();
            assert_eq!(verdict["decision"], "allow");
        }
        let at = self.at();
        let event = self.event(marked);
        let id = state
            .ordered_write(|tx| {
                let first = state
                    .record_call_in_tx(tx, &event, at, CallDelivery::Transcript)
                    .map_err(|error| format!("{error:?}"))?;
                let repeated = state
                    .record_call_in_tx(tx, &event, at + 1, CallDelivery::Transcript)
                    .map_err(|error| format!("{error:?}"))?;
                assert_eq!(first.disposition, RecordDisposition::Recorded);
                assert_eq!(repeated.disposition, RecordDisposition::ExactRedelivery);
                assert_eq!(first.event_id, repeated.event_id);
                tx.execute(
                    "INSERT INTO broca_scope_stamp(event_key,agent_id,call_kind)
                     SELECT event_key,?2,'model_attempt' FROM usage_event WHERE event_id=?1",
                    (&first.event_id, AGENT),
                )
                .map_err(|error| error.to_string())?;
                Ok((first.event_id, true))
            })
            .unwrap();
        for line in &self.heads {
            if !line.pending {
                let price = line.nanos.map(|nanos| {
                    (
                        self.currency.as_deref().unwrap(),
                        nanos,
                        if line.estimated { ESTIMATED } else { GOOD },
                    )
                });
                head(state, &id, &line.role, price);
            }
        }
        if let Some(nanos) = self.adjustment {
            state
                .ordered_write(|tx| {
                    tx.execute(
                        "INSERT INTO adjustment(adjustment_id,event_key,currency,amount_nanos,
                         reason,occurred_at_ms,recorded_at_ms,origin)
                     SELECT 'example-refund',event_key,'USD',?2,'refund',?3,?3,'operator'
                     FROM usage_event WHERE event_id=?1",
                        (&id, nanos, at),
                    )
                    .map_err(|error| error.to_string())?;
                    Ok(((), true))
                })
                .unwrap();
        }
    }
}

fn configure(state: &SharedState, id: &str) {
    limits(
        state,
        json!({"time_zone":"UTC", "overall":{"day_usd":5},
            "alfonso":{(AGENT):{"month_usd":5}}, "project":{(PROJECT):{"day_usd":5}},
            "sign_in":{(SIGN_IN):{"day_usd":5}}}),
    );
    state.identify_budget_computer_at(Some(id.parse().unwrap()), NOW);
    state.reconcile_budget_at(NOW, zone("UTC"));
}

fn populate(state: &SharedState, ledger: &Ledger, peer: bool, marked: bool) {
    configure(state, if peer { PEER } else { OWN });
    for call in ledger.calls.iter().filter(|call| call.peer == peer) {
        call.seed(state, marked);
    }
    state
        .ordered_write(|tx| {
            while astrocyte_core::execution::drain_batch(tx)? != 0 {}
            Ok(((), true))
        })
        .unwrap();
    state.reconcile_budget_at(NOW, zone("UTC"));
}

fn daemon(peer: &SharedState, advertise_peer: bool) -> Daemon {
    let peer = peer.clone();
    Daemon::start(move |target, request| {
        let peer = peer.clone();
        async move {
            if request["op"] == "route.open" {
                return Reply::Invalid;
            }
            if target == "callosum" {
                return roster(if advertise_peer {
                    vec![computer(PEER, "peer", json!("Example peer"), true, true)]
                } else {
                    vec![]
                });
            }
            assert_eq!(target, "fed:peer:astrocyte");
            tokio::task::spawn_blocking(move || {
                ops::dispatch_share_read(&peer, request["params"].clone())
            })
            .await
            .unwrap()
            .into()
        }
    })
}

fn receive(local: &SharedState, peer: &SharedState) {
    let record = peer.fleet_totals_record(NOW, None).unwrap().unwrap();
    for _ in 0..2 {
        assert!(local
            .receive_fleet_totals(&PEER.parse().unwrap(), &record, NOW)
            .unwrap());
    }
}

fn rebuild_values(state: &SharedState) {
    state
        .ordered_write(|tx| {
            ValuationMaintenance::prepare(tx).map_err(|error| format!("{error:?}"))?;
            Ok(((), false))
        })
        .unwrap();
    let mut values = ValuationMaintenance::default();
    for _ in 0..100 {
        let ready = state
            .with_conn(|conn| {
                values
                    .read_chunk(conn, NOW)
                    .map_err(|error| format!("{error:?}"))
            })
            .unwrap();
        if ready {
            state
                .ordered_write(|tx| {
                    assert!(values.publish(tx).map_err(|error| format!("{error:?}"))?);
                    Ok(((), false))
                })
                .unwrap();
        } else if !values.has_pending() {
            return;
        }
    }
    panic!("the Runs and valuation queues did not drain");
}

fn collect_with_peer(
    local: &SharedState,
    peer: &SharedState,
    advertised: bool,
) -> BTreeMap<&'static str, Value> {
    let daemon = daemon(peer, advertised);
    daemon.install(local);
    samples::collect(local, true)
}

struct Replay {
    local: SharedState,
    peer: SharedState,
    local_dir: tempfile::TempDir,
    peer_dir: tempfile::TempDir,
}

impl Replay {
    fn new(ledger: &Ledger, marked: bool) -> Self {
        let local_dir = tempfile::tempdir().unwrap();
        let peer_dir = tempfile::tempdir().unwrap();
        let local = leased_test_state(&local_dir);
        let peer = leased_test_state(&peer_dir);
        populate(&local, ledger, false, marked);
        populate(&peer, ledger, true, marked);
        Self {
            local,
            peer,
            local_dir,
            peer_dir,
        }
    }

    fn maintain(&self) {
        for state in [&self.local, &self.peer] {
            rebuild_summaries_for_test(state);
            rebuild_values(state);
            state.save_budget_hours(NOW, true).unwrap();
            state.flush_budget_mirror().unwrap();
            state
                .with_conn(|conn| {
                    fn count(conn: &rusqlite::Connection, sql: &str) -> i64 {
                        conn.query_row(sql, [], |row| row.get(0)).unwrap()
                    }
                    assert_eq!(count(conn, "SELECT count(*) FROM summary_dirty_hour"), 0);
                    assert!(count(conn, "SELECT count(*) FROM budget_hour_saved") > 0);
                    Ok(())
                })
                .unwrap();
        }
    }

    fn reopen(self) -> Self {
        let Self {
            local,
            peer,
            local_dir,
            peer_dir,
        } = self;
        local.save_fleet_totals(NOW).unwrap();
        drop(local);
        drop(peer);
        let local = leased_test_state(&local_dir);
        let peer = leased_test_state(&peer_dir);
        configure(&local, OWN);
        configure(&peer, PEER);
        Self {
            local,
            peer,
            local_dir,
            peer_dir,
        }
    }
}

#[test]
fn paid_extras_compact_views_keep_the_same_bills_across_restart() {
    let ledger: Ledger = serde_json::from_slice(LEDGER).unwrap();
    let replay = Replay::new(&ledger, true);
    let check = |state: &SharedState, fleet: bool| {
        let full = read(state, OP_LIMITS_STATUS, json!({}), NOW);
        let budgets = read(state, OP_LIMITS_STATUS, json!({"view":"budgets"}), NOW);
        let keys = read(state, OP_LIMITS_STATUS, json!({"view":"sign_ins"}), NOW);
        for (scope, id) in [
            ("alfonso", AGENT),
            ("project", PROJECT),
            ("sign_in", SIGN_IN),
        ] {
            for period in ["day", "month"] {
                let mut expected = full[scope][id][period].clone();
                let computers = expected
                    .as_object_mut()
                    .unwrap()
                    .remove("by_computer")
                    .unwrap();
                assert_eq!(
                    computers.as_object().unwrap().len(),
                    if fleet { 2 } else { 1 }
                );
                assert!(expected["paid_extras"].is_object());
                assert_eq!(budgets[scope][id][period], expected);
                if scope == "sign_in" && period == "month" {
                    assert_eq!(keys[scope][id][period], expected);
                }
            }
        }
        let mut query = json!({"v":2,"from_ms":TODAY,"to_ms":END,
            "key":{"computer":OWN,"kind":"run","id":{"runner":"broca","run_id":"mixed"}}});
        let detail = read(state, OP_RUNS_DETAIL, query.clone(), NOW);
        query["view"] = json!("summary");
        let summary = read(state, OP_RUNS_DETAIL, query, NOW);
        assert!(summary.get("items").is_none());
        assert_eq!(summary["row"], detail["row"]);
        assert_eq!(
            summary["row"]["range"]["paid_extras"],
            extras(166_000_000, 102_000_000, 8, 5, 2)
        );
        assert_eq!(
            summary["row"]["whole"]["paid_extras"],
            extras(179_000_000, 102_000_000, 9, 5, 2)
        );
    };
    check(&replay.local, false);
    receive(&replay.local, &replay.peer);
    replay.maintain();
    check(&replay.local, true);
    check(&replay.reopen().local, true);
}

#[test]
fn paid_extras_v1_vectors_match_real_dispatch_and_sha256sums() {
    let ledger: Ledger = serde_json::from_slice(LEDGER).unwrap();
    let marked = Replay::new(&ledger, true);
    let old = Replay::new(&ledger, false);

    let verify =
        |new: &BTreeMap<&str, Value>, legacy: &BTreeMap<&str, Value>, report_peer, budget_peer| {
            samples::check(new, report_peer, budget_peer);
            assert_eq!(new.len(), legacy.len());
            for (name, sample) in new {
                samples::same(&samples::stripped(sample.clone()), &legacy[name], name);
            }
        };

    let local = samples::collect(&marked.local, false);
    let local_old = samples::collect(&old.local, false);
    verify(&local, &local_old, false, false);
    let no_peer = |marked| {
        // A separate requester avoids reusing the cache of the empty roster
        // when the next case discovers a peer.
        let replay = Replay::new(&ledger, marked);
        collect_with_peer(&replay.local, &replay.peer, false)
    };
    verify(&no_peer(true), &no_peer(false), false, false);
    for replay in [&marked, &old] {
        receive(&replay.local, &replay.peer);
    }
    let fleet = collect_with_peer(&marked.local, &marked.peer, true);
    let fleet_old = collect_with_peer(&old.local, &old.peer, true);
    verify(&fleet, &fleet_old, true, true);

    marked.maintain();
    old.maintain();
    verify(
        &samples::collect(&marked.local, false),
        &samples::collect(&old.local, false),
        false,
        true,
    );
    let maintained = collect_with_peer(&marked.local, &marked.peer, true);
    verify(
        &maintained,
        &collect_with_peer(&old.local, &old.peer, true),
        true,
        true,
    );

    let marked = marked.reopen();
    let old = old.reopen();
    verify(
        &samples::collect(&marked.local, false),
        &samples::collect(&old.local, false),
        false,
        true,
    );
    let restarted = collect_with_peer(&marked.local, &marked.peer, true);
    verify(
        &restarted,
        &collect_with_peer(&old.local, &old.peer, true),
        true,
        true,
    );
    for (name, sample) in &restarted {
        samples::same(sample, &maintained[name], name);
    }

    let mut vectors = local;
    for (name, fleet_name) in [
        ("spend-report.json", "fleet-spend-report.json"),
        ("attributed-report.json", "fleet-attributed-report.json"),
        ("runs-list.json", "fleet-runs-list.json"),
        ("budget-status.json", "fleet-budget-status.json"),
    ] {
        vectors.insert(fleet_name, fleet[name].clone());
    }
    samples::pin(vectors);
}
