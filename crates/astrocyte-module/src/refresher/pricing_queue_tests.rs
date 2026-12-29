//! The order in which the pricing walk takes calls from the queue, what one
//! selection costs, and that no order of events loses a call or tries it twice.

use super::tests::{insert_account_event, insert_event_unqueued, ACCOUNT, PROVIDER};
use super::*;
use crate::charge_basis_cache::read_credit_timeline;
use crate::refresher::tests::{LateCatalog, NEVER_STOP};
use crate::state::test_state;
use astrocyte_core::catalog_client::CatalogCallError;
use fusiform_protocol::{CatalogGetRequest, CatalogGetResponse};
use std::sync::atomic::{AtomicI64, AtomicU64, AtomicUsize};
use std::sync::Mutex;

#[path = "plan_credit_pricing_tests.rs"]
mod plan_credit;

/// Call number `n` happened this long plus `n` milliseconds after the epoch,
/// so a catalog lookup, which names the instant, says which call it is for.
const FIRST_MS: i64 = 1_800_000_000_000;
const TICK: Duration = Duration::from_secs(1);

/// Event ids in the store are hashes, so their order has nothing to do with
/// the order of recording. These don't either.
fn event_id(call: i64) -> String {
    format!(
        "{:016x}",
        call.unsigned_abs().wrapping_mul(0x9E37_79B9_7F4A_7C15)
    )
}

/// A catalog that notes which calls were looked up, fails the lookups of
/// `failing`, and can use up the time limit or set the stop flag after a number
/// of lookups.
struct Peer {
    rates: LateCatalog,
    tried: Mutex<Vec<i64>>,
    failing: Mutex<BTreeSet<i64>>,
    first_row_ms: AtomicI64,
    expire_after: AtomicUsize,
    stop_after: AtomicUsize,
    elapsed_ms: AtomicU64,
    stop: AtomicBool,
}

impl CatalogConnection for Peer {
    fn catalog_status(
        &self,
        request: fusiform_protocol::StatusRequest,
    ) -> Result<fusiform_protocol::StatusResponse, CatalogCallError> {
        self.rates.catalog_status(request)
    }

    fn catalog_get(
        &self,
        request: CatalogGetRequest,
    ) -> Result<CatalogGetResponse, CatalogCallError> {
        let Some(at) = request.at_ms.filter(|at| *at > FIRST_MS) else {
            return self.rates.catalog_get(request);
        };
        let call = at - FIRST_MS;
        let lookups = {
            let mut tried = self.tried.lock().unwrap();
            tried.push(call);
            tried.len()
        };
        if lookups == self.expire_after.load(Ordering::SeqCst) {
            self.elapsed_ms.fetch_add(2_000, Ordering::SeqCst);
        }
        if lookups == self.stop_after.load(Ordering::SeqCst) {
            self.stop.store(true, Ordering::SeqCst);
        }
        if self.failing.lock().unwrap().contains(&call) {
            return Err(CatalogCallError {
                code: "unavailable".into(),
                message: "injected failure".into(),
            });
        }
        let mut reply = self.rates.catalog_get(request)?;
        if at < self.first_row_ms.load(Ordering::SeqCst) {
            reply.models.clear();
        }
        Ok(reply)
    }
}

/// What ends a pass before the queue does.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Limit {
    None,
    /// The time runs out during this lookup, which still commits.
    TimeAfter(usize),
    /// The stop flag is set during this lookup.
    StopAfter(usize),
}

struct Rig {
    state: SharedState,
    peer: Arc<Peer>,
    walk: PricingWalk,
    recorded: i64,
}

impl Rig {
    fn new(group_events: usize, tick_events: usize) -> Self {
        Self::with_state(test_state(), group_events, tick_events)
    }

    /// The catalog's credit timeline has been read and holds no rule.
    fn with_state(state: SharedState, group_events: usize, tick_events: usize) -> Self {
        let rig = Self::with_saved_facts(state, group_events, tick_events);
        read_credit_timeline(&rig.state, 1, serde_json::json!([])).unwrap();
        rig
    }

    /// Nothing but what the store kept is known of the charge-basis facts.
    fn with_saved_facts(state: SharedState, group_events: usize, tick_events: usize) -> Self {
        let peer = Arc::new(Peer {
            rates: LateCatalog::warming(0),
            tried: Mutex::default(),
            failing: Mutex::default(),
            first_row_ms: AtomicI64::new(i64::MIN),
            expire_after: AtomicUsize::new(0),
            stop_after: AtomicUsize::new(0),
            elapsed_ms: AtomicU64::new(0),
            stop: AtomicBool::new(false),
        });
        state
            .install_catalog(Some(CatalogClient::connect(peer.clone()).unwrap()))
            .unwrap();
        let mut rig = Self {
            state,
            peer,
            walk: PricingWalk::new(PricingBudget::WHOLE_QUEUE),
            recorded: 0,
        };
        rig.limit_events(group_events, tick_events);
        rig
    }

    fn limit_events(&mut self, group_events: usize, tick_events: usize) {
        self.walk.budget = PricingBudget {
            group_events,
            tick_events,
            tick_time: TICK,
            ..PricingBudget::WHOLE_QUEUE
        };
    }

    fn write(&self, write: impl Fn(&Transaction<'_>) -> Result<(), String>) {
        self.state
            .ordered_write(|tx| Ok((write(tx)?, true)))
            .unwrap();
    }

    /// Record the next `count` calls. A call's number is its event key.
    fn record(&mut self, count: i64) {
        let calls = self.recorded + 1..=self.recorded + count;
        self.write(|tx| {
            for call in calls.clone() {
                insert_account_event(
                    tx,
                    &event_id(call),
                    FIRST_MS + call,
                    "metered_api",
                    "claude",
                )?;
            }
            Ok(())
        });
        self.recorded += count;
    }

    fn fail(&self, calls: impl IntoIterator<Item = i64>) {
        *self.peer.failing.lock().unwrap() = calls.into_iter().collect();
    }

    /// Run one pass and return the calls it tried, in order.
    fn pass(&mut self, limit: Limit) -> Vec<i64> {
        let (expire, stop) = match limit {
            Limit::None => (0, 0),
            Limit::TimeAfter(lookups) => (lookups, 0),
            Limit::StopAfter(lookups) => (0, lookups),
        };
        self.peer.tried.lock().unwrap().clear();
        self.peer.expire_after.store(expire, Ordering::SeqCst);
        self.peer.stop_after.store(stop, Ordering::SeqCst);
        self.peer.stop.store(false, Ordering::SeqCst);
        self.peer.elapsed_ms.store(0, Ordering::SeqCst);
        let origin = std::time::Instant::now();
        let now = || origin + Duration::from_millis(self.peer.elapsed_ms.load(Ordering::SeqCst));
        let result =
            run_pricing_walk_with_clock(&self.state, 1, &self.peer.stop, &mut self.walk, &now);
        let tried = self.peer.tried.lock().unwrap().clone();
        let failing = self.peer.failing.lock().unwrap();
        assert!(
            result.is_ok() || tried.iter().any(|call| failing.contains(call)),
            "{result:?}"
        );
        tried
    }

    fn calls(&self, sql: &str) -> Vec<i64> {
        self.state
            .with_conn(|conn| {
                conn.prepare(sql)
                    .and_then(|mut statement| {
                        statement
                            .query_map([], |row| row.get(0))?
                            .collect::<rusqlite::Result<Vec<_>>>()
                    })
                    .map_err(|error| error.to_string())
            })
            .unwrap()
    }

    fn queued(&self) -> Vec<i64> {
        self.calls("SELECT event_key FROM pricing_pending ORDER BY event_key")
    }

    /// Every charge row the calls have, and the heads among them, by call.
    fn charges(&self) -> BTreeMap<i64, (i64, i64)> {
        self.state
            .with_conn(|conn| {
                conn.prepare(
                    "SELECT m.event_key,COUNT(pc.charge_key),COUNT(pc.charge_key)
                            -COUNT(CASE WHEN EXISTS (SELECT 1 FROM priced_charge child
                                WHERE child.supersedes=pc.charge_key) THEN 1 END)
                     FROM measurement m LEFT JOIN priced_charge pc
                       ON pc.event_key=m.event_key AND pc.role=m.role AND pc.unit=m.unit
                     GROUP BY m.event_key,m.role,m.unit",
                )
                .and_then(|mut statement| {
                    statement
                        .query_map([], |row| Ok((row.get(0)?, (row.get(1)?, row.get(2)?))))?
                        .collect::<rusqlite::Result<_>>()
                })
                .map_err(|error| error.to_string())
            })
            .unwrap()
    }

    fn assert_each_call_priced_once(&self) {
        assert_eq!(self.queued(), Vec::<i64>::new());
        let expected: BTreeMap<_, _> = (1..=self.recorded).map(|call| (call, (1, 1))).collect();
        assert_eq!(self.charges(), expected);
    }
}

fn record_credit_call(
    state: &SharedState,
    call: i64,
    basis: &str,
    credit: Option<astrocyte_core::plan_credit::PlanCredit>,
) -> String {
    use astrocyte_core::ingest::{record_event_in_tx, DeliveryPath, EventRecordRequest};
    use serde_json::json;

    let mut request: EventRecordRequest = serde_json::from_value(json!({
        "producer":"broca", "producer_ref":format!("attempt-{call}"),
        "provider":"anthropic", "model":"claude", "account_ref":ACCOUNT,
        "auth_selection":"oauth:anthropic:personal",
        "occurred_at_ms":FIRST_MS + call, "charge_basis":basis,
        "measurements":[{"role":"input","unit":"token","kind":"raw","source":"usage",
                         "quantity_units":1_000_000,"quantity_exponent":0}]
    }))
    .unwrap();
    request.plan_credit = credit;
    state
        .ordered_write(|tx| {
            let result = record_event_in_tx(tx, &request, FIRST_MS, DeliveryPath::Read)
                .map_err(|error| format!("{error:?}"))?;
            Ok((result.event_id, true))
        })
        .unwrap()
}

#[test]
fn plan_credit_pricing_automatic_and_operator_skip_api_rates_and_keep_original_evidence() {
    use crate::ops::{
        dispatch, OP_BASIS_CORRECT, OP_CHARGE_EXPLAIN, OP_EVENT_REPRICE, OP_SUBSCRIPTION_SET,
    };
    use astrocyte_core::plan_credit::PlanCredit;
    use serde_json::json;

    let mut rig = Rig::new(8, 8);
    dispatch(
        &rig.state,
        OP_SUBSCRIPTION_SET,
        json!({
            "account_ref":ACCOUNT,"provider":"anthropic","plan_name":"plan",
            "recurring_cost_minor":100,"currency":"USD","amount_exponent":2,
            "period":"month","effective_from":1
        }),
    )
    .unwrap();
    let paid = record_credit_call(
        &rig.state,
        1,
        "subscription_included",
        PlanCredit::new(true, None),
    );
    let ordinary = record_credit_call(&rig.state, 2, "metered_api", None);
    let covered = record_credit_call(&rig.state, 3, "subscription_included", None);
    let provider_denied = record_credit_call(
        &rig.state,
        4,
        "metered_api",
        PlanCredit::new(true, Some(false)),
    );
    rig.recorded = 4;
    assert_eq!(rig.queued(), [1, 2, 3, 4]);
    assert_eq!(
        rig.pass(Limit::None),
        [2],
        "only the ordinary metered call reads rates"
    );
    rig.state
        .with_conn(|conn| {
            let rows = conn
                .prepare("SELECT outcome,charge_nanos FROM priced_charge ORDER BY event_key")
                .and_then(|mut stmt| {
                    stmt.query_map([], |row| {
                        Ok((row.get::<_, String>(0)?, row.get::<_, Option<i64>>(1)?))
                    })?
                    .collect::<rusqlite::Result<Vec<_>>>()
                })
                .map_err(|error| error.to_string())?;
            assert_eq!(
                rows,
                [
                    ("unpriced".into(), None),
                    ("priced".into(), Some(3_000)),
                    ("covered".into(), Some(0)),
                    ("covered".into(), Some(0)),
                ]
            );
            Ok(())
        })
        .unwrap();
    rig.assert_each_call_priced_once();
    assert!(rig.pass(Limit::None).is_empty());
    rig.assert_each_call_priced_once();

    // The multiplier's real capture includes only the unmarked plan call,
    // despite equal usage, model and payer on the two metered calls.
    use astrocyte_core::multiplier::fleet::{read_multiplier_hours, MultiplierHoursRequest};
    let hours = rig
        .state
        .with_conn(|conn| {
            let tx = conn
                .unchecked_transaction()
                .map_err(|error| error.to_string())?;
            read_multiplier_hours(
                &tx,
                &MultiplierHoursRequest {
                    provider: "anthropic".into(),
                    interval_start_ms: FIRST_MS,
                    interval_end_ms: FIRST_MS + 4,
                    snapshot_at_ms: FIRST_MS + 4,
                    cuts_ms: Vec::new(),
                },
                FIRST_MS + 4,
            )
            .map_err(|error| error.message())
        })
        .unwrap();
    assert_eq!(hours.slices.len(), 1);
    assert_eq!(hours.slices[0].usage.tokens.input, 1_000_000);

    let explain =
        |id: &str| dispatch(&rig.state, OP_CHARGE_EXPLAIN, json!({"event_id":id})).unwrap();
    let paid_explain = explain(&paid);
    assert_eq!(
        paid_explain["plan_credit"],
        json!({"paid_credits":true,"payer_is_estimated":true})
    );
    assert_eq!(
        explain(&provider_denied)["plan_credit"],
        json!({"paid_credits":true,"provider_paid_credits":false,"payer_is_estimated":false})
    );
    for id in [&ordinary, &covered] {
        assert!(explain(id).get("plan_credit").is_none());
    }

    let mut original = paid_explain["measurements"][0]["charges"][0].clone();
    assert_eq!(original["unpriced_reason"], "no_rate");
    assert_eq!(
        original["catalog_entry"],
        json!({"reason":"missing_credit_billing","paid_credits":true})
    );

    // Operator repricing and both directions of basis correction leave the
    // ordinary rates untouched, while covered spend follows the real plan.
    dispatch(&rig.state, OP_EVENT_REPRICE, json!({"event_id":paid})).unwrap();
    for basis in ["subscription_included", "metered_api"] {
        dispatch(
            &rig.state,
            OP_BASIS_CORRECT,
            json!({
                "event_id":paid,"corrected_basis":basis,"reason":"operator payer evidence"
            }),
        )
        .unwrap();
    }
    assert!(rig.peer.tried.lock().unwrap().is_empty());
    let corrected = explain(&paid);
    assert_eq!(corrected["plan_credit"], paid_explain["plan_credit"]);
    let charges = corrected["measurements"][0]["charges"].as_array().unwrap();
    assert_eq!(charges.len(), 4);
    original["current"] = json!(false);
    assert_eq!(charges[0], original);
    assert_eq!(charges[1]["unpriced_reason"], "no_rate");
    assert_eq!(charges[2]["outcome"], "covered");
    assert_eq!(charges[3]["unpriced_reason"], "no_rate");
    assert_eq!(charges[3]["catalog_entry"], original["catalog_entry"]);
    assert!(charges[3]["charge_nanos"].is_null());

    let operator_control = record_credit_call(&rig.state, 5, "metered_api", None);
    dispatch(
        &rig.state,
        OP_EVENT_REPRICE,
        json!({"event_id":operator_control}),
    )
    .unwrap();
    assert_eq!(*rig.peer.tried.lock().unwrap(), [5]);
    assert_eq!(
        explain(&operator_control)["measurements"][0]["charges"][0]["charge_nanos"],
        3_000
    );
}

#[test]
fn plan_credit_pricing_refusal_is_not_requeued_by_first_price_or_restart() {
    use crate::state::leased_test_state;
    use astrocyte_core::{plan_credit::PlanCredit, rate_era};
    use serde_json::json;

    let directory = tempfile::tempdir().unwrap();
    let mut rig = Rig::with_state(leased_test_state(&directory), 8, 8);
    let paid = record_credit_call(
        &rig.state,
        1,
        "metered_api",
        PlanCredit::new(false, Some(true)),
    );
    record_credit_call(&rig.state, 2, "metered_api", None);
    let first = FIRST_MS + 10;
    rig.peer.first_row_ms.store(first, Ordering::SeqCst);
    assert_eq!(rig.pass(Limit::None), [2]);
    assert_eq!(rig.charges(), BTreeMap::from([(1, (1, 1)), (2, (1, 1))]));
    assert!(rig.queued().is_empty());

    let publish = |rig: &Rig, start, version| {
        rig.write(|tx| {
            let timeline = rate_era::FetchedModel {
                provider: "anthropic".into(),
                model: "claude".into(),
                reference: None,
                segments: serde_json::from_value(json!({"rate.input": [
                    {"from_ms":FIRST_MS,"until_ms":start,"state":"absent"},
                    {"from_ms":start,"state":"value","value":{
                        "state":"priced","units":3000,"exponent":9,"currency":"USD",
                        "unit_provenance":{"kind":"stated"}
                    }}
                ]}))
                .unwrap(),
            };
            assert!(rate_era::publish(tx, &timeline, version).map_err(|error| error.message())?);
            Ok(())
        })
    };
    publish(&rig, first, 2);
    assert!(
        rig.queued().is_empty(),
        "the later price covers neither call"
    );
    let dated = FIRST_MS + 2;
    publish(&rig, dated, 3);
    assert_eq!(
        rig.queued(),
        [2],
        "publication requeues only the call the price covers"
    );
    drop(rig);

    let mut restarted = Rig::with_state(leased_test_state(&directory), 8, 8);
    restarted.peer.first_row_ms.store(dated, Ordering::SeqCst);
    assert_eq!(restarted.pass(Limit::None), [2]);
    assert!(restarted.queued().is_empty());
    assert_eq!(
        restarted.charges(),
        BTreeMap::from([(1, (1, 1)), (2, (2, 0))])
    );
    let explanation = crate::ops::dispatch(
        &restarted.state,
        crate::ops::OP_CHARGE_EXPLAIN,
        json!({"event_id":paid}),
    )
    .unwrap();
    assert_eq!(
        explanation["plan_credit"],
        json!({"provider_paid_credits":true,"payer_is_estimated":false})
    );
    assert_eq!(
        explanation["measurements"][0]["charges"][0]["unpriced_reason"],
        "no_rate"
    );
}

/// Selecting a group costs the same however many calls wait behind it. SQLite
/// counts its own steps, so the comparison is exact where a timing would not
/// be. A selection that sorted or scanned the queue would take steps in
/// proportion to it.
#[test]
fn selecting_a_group_takes_the_same_steps_however_long_the_queue_is() {
    fn steps(waiting: i64) -> [i64; 4] {
        let state = test_state();
        state
            .ordered_write(|tx| {
                for call in 1..=waiting {
                    insert_account_event(tx, &event_id(call), FIRST_MS, "metered_api", "claude")?;
                }
                Ok(((), true))
            })
            .unwrap();
        // One group of 100 at each position, except the last, where 50 are left.
        let at = |newest_seen, below, taken| {
            let mut walk = PricingWalk::new(PricingBudget {
                tick_events: 100,
                ..PricingBudget::WHOLE_QUEUE
            });
            walk.queue = QueuePositions { newest_seen, below };
            let pass = run_pricing_walk(&state, 1, &NEVER_STOP, &mut walk).unwrap();
            assert_eq!(pass.priced, taken);
            assert!(pass.queue_selection_steps > 0);
            pass.queue_selection_steps
        };
        let start = at(None, i64::MAX, 100);
        let middle = at(Some(waiting), waiting / 2, 100);
        // 30 of these calls are above the newest one seen.
        let mixed = at(Some(waiting - 130), waiting / 4, 100);
        let end = at(Some(waiting), 51, 50);
        [start, middle, mixed, end]
    }

    assert_eq!(steps(1_000), steps(20_000));
}

/// Today's calls do not wait behind a long backlog, and the backlog still gets
/// the rest of every group.
#[test]
fn calls_recorded_during_a_backlog_go_into_the_next_group() {
    let mut rig = Rig::new(4, 4);
    rig.record(20);
    assert_eq!(rig.pass(Limit::None), [20, 19, 18, 17]);
    rig.record(2);
    assert_eq!(rig.pass(Limit::None), [21, 22, 16, 15]);
    rig.record(6);
    assert_eq!(rig.pass(Limit::None), [23, 24, 25, 26]);
    assert_eq!(rig.pass(Limit::None), [27, 28, 14, 13]);
    rig.limit_events(4, usize::MAX);
    assert_eq!(
        rig.pass(Limit::None),
        (1..=12).rev().collect::<Vec<_>>(),
        "the rest of the backlog in one pass"
    );
    rig.assert_each_call_priced_once();
}

/// Calls that keep failing stay queued, hold up nobody behind them and get
/// their next turn once the backlog was read to its end.
#[test]
fn failing_calls_anywhere_in_the_queue_neither_block_the_others_nor_get_lost() {
    let mut rig = Rig::new(2, 4);
    rig.record(12);
    // The whole first group, one in the middle and the last one.
    rig.fail([12, 11, 6, 1]);
    assert_eq!(rig.pass(Limit::None), [12, 11, 10, 9]);
    assert_eq!(rig.pass(Limit::None), [8, 7, 6, 5]);
    assert_eq!(rig.pass(Limit::None), [4, 3, 2, 1]);
    assert_eq!(rig.queued(), [1, 6, 11, 12]);
    assert_eq!(rig.pass(Limit::None), [] as [i64; 0], "the end was reached");

    // A call recorded now goes ahead of the ones that failed.
    rig.record(1);
    assert_eq!(rig.pass(Limit::None), [13, 12, 11, 6]);
    assert_eq!(rig.queued(), [1, 6, 11, 12]);

    rig.fail([]);
    assert_eq!(rig.pass(Limit::None), [1]);
    assert_eq!(rig.pass(Limit::None), [12, 11, 6]);
    rig.assert_each_call_priced_once();
}

/// A group can hold new calls, oldest first, and backlog, newest first. A time
/// limit or a stop inside either part leaves the untried calls next in line.
#[test]
fn a_limit_inside_a_group_of_new_and_old_calls_skips_none() {
    let mut rig = Rig::new(6, usize::MAX);
    rig.record(10);
    assert_eq!(rig.pass(Limit::TimeAfter(3)), [10, 9, 8]);
    rig.record(4);
    assert_eq!(
        rig.pass(Limit::TimeAfter(2)),
        [11, 12],
        "the time runs out among the new calls"
    );
    assert_eq!(
        rig.pass(Limit::TimeAfter(3)),
        [13, 14, 7],
        "the time runs out in the backlog"
    );
    rig.record(1);
    let before = rig.charges();
    assert_eq!(rig.pass(Limit::StopAfter(2)), [15, 6]);
    assert_eq!(rig.charges(), before, "a stopped group writes nothing");
    assert_eq!(rig.pass(Limit::None), [15, 6, 5, 4, 3, 2, 1]);
    rig.assert_each_call_priced_once();
}

/// What a random run expects of the queue, kept as plain sets of call numbers.
#[derive(Default)]
struct Model {
    waiting: BTreeSet<i64>,
    /// Waiting calls that must be tried before the backlog may start again.
    due: BTreeSet<i64>,
    /// The highest call number the walk has passed.
    newest_passed: Option<i64>,
    /// Recorded without a queue row, as a write path with a defect would.
    unqueued: Vec<i64>,
    /// Priced to a refusal, which a repair may put back in the queue.
    refused: Vec<i64>,
    no_rate: BTreeSet<i64>,
    charges: BTreeMap<i64, i64>,
}

/// Random recordings, failures that later succeed, time limits, stops and
/// repairs, checked against the plain sets after every pass.
#[test]
fn random_passes_try_every_call_in_turn_and_never_twice() {
    for seed in 1..=40_u64 {
        let mut random = seed.wrapping_mul(0x9E37_79B9_7F4A_7C15);
        let mut below = |bound: u64| {
            random ^= random << 13;
            random ^= random >> 7;
            random ^= random << 17;
            (random >> 11) % bound
        };
        let mut rig = Rig::new(1, 1);
        let mut model = Model::default();
        for step in 0..50 {
            for _ in 0..below(6) {
                let call = rig.recorded + 1;
                let queued = below(8) != 0;
                let model_name = if below(4) == 0 {
                    model.no_rate.insert(call);
                    "opus"
                } else {
                    "claude"
                };
                rig.write(|tx| {
                    let id = event_id(call);
                    insert_event_unqueued(
                        tx,
                        &id,
                        PROVIDER,
                        ACCOUNT,
                        FIRST_MS + call,
                        "metered_api",
                        model_name,
                    )?;
                    if queued {
                        astrocyte_core::pricing::enqueue_if_unpriced_in_tx(tx, &id)
                            .map_err(|error| error.to_string())?;
                    }
                    Ok(())
                });
                rig.recorded = call;
                if queued {
                    model.waiting.insert(call);
                    model.due.insert(call);
                } else {
                    model.unqueued.push(call);
                }
                if below(4) == 0 {
                    rig.peer.failing.lock().unwrap().insert(call);
                }
            }
            if below(3) == 0 {
                // Some calls stop failing.
                rig.peer.failing.lock().unwrap().retain(|_| below(2) == 0);
            }
            if below(4) == 0 {
                let from = if below(2) == 0 {
                    &mut model.unqueued
                } else {
                    &mut model.refused
                };
                let back: Vec<i64> = std::mem::take(from);
                put_back(&rig, &back);
                model.waiting.extend(back);
            }

            let group_events = usize::try_from(1 + below(5)).unwrap();
            let tick_events = usize::try_from(1 + below(20)).unwrap();
            rig.limit_events(group_events, tick_events);
            let lookups = usize::try_from(1 + below(8)).unwrap();
            let limit = match below(4) {
                0 => Limit::StopAfter(lookups),
                1 | 2 => Limit::TimeAfter(lookups),
                _ => Limit::None,
            };
            let tried = rig.pass(limit);
            let context = format!("seed {seed} step {step} {limit:?} tried {tried:?}");
            check_pass(&rig, &mut model, limit, &tried, &context);
        }

        // Whatever happened, the pass that reaches the end of the backlog and
        // the one after it leave nothing.
        rig.fail([]);
        put_back(&rig, &model.unqueued);
        rig.limit_events(3, usize::MAX);
        let mut tried = rig.pass(Limit::None);
        tried.extend(rig.pass(Limit::None));
        for call in tried {
            *model.charges.entry(call).or_default() += 1;
        }
        assert_eq!(rig.queued(), [] as [i64; 0], "seed {seed}");
        let expected: BTreeMap<i64, (i64, i64)> = (1..=rig.recorded)
            .map(|call| (call, (model.charges[&call], 1)))
            .collect();
        assert_eq!(rig.charges(), expected, "seed {seed}");
    }
}

fn put_back(rig: &Rig, calls: &[i64]) {
    rig.write(|tx| {
        for call in calls {
            tx.execute(
                "INSERT INTO pricing_pending (event_key) VALUES (?1)",
                [call],
            )
            .map_err(|error| error.to_string())?;
        }
        Ok(())
    });
}

fn check_pass(rig: &Rig, model: &mut Model, limit: Limit, tried: &[i64], context: &str) {
    let distinct: BTreeSet<i64> = tried.iter().copied().collect();
    assert_eq!(distinct.len(), tried.len(), "tried twice: {context}");
    assert!(distinct.is_subset(&model.waiting), "not queued: {context}");
    if let Some(newest) = model.newest_passed {
        let new: Vec<i64> = model.waiting.range(newest + 1..).copied().collect();
        let leading = new.len().min(tried.len());
        assert_eq!(tried[..leading], new[..leading], "new first: {context}");
    }

    let budget = rig.walk.budget;
    let stopped = rig.peer.stop.load(Ordering::SeqCst);
    // A stop drops the group it falls into, which keeps its turn.
    let passed = if stopped {
        &tried[..(tried.len() - 1) / budget.group_events * budget.group_events]
    } else {
        tried
    };
    let failing = rig.peer.failing.lock().unwrap();
    for call in passed {
        model.newest_passed = model.newest_passed.max(Some(*call));
        model.due.remove(call);
        if !failing.contains(call) {
            model.waiting.remove(call);
            *model.charges.entry(*call).or_default() += 1;
            if model.no_rate.contains(call) {
                model.refused.push(*call);
            }
        }
    }
    assert_eq!(
        rig.queued(),
        model.waiting.iter().copied().collect::<Vec<_>>(),
        "{context}"
    );

    let expired = matches!(limit, Limit::TimeAfter(lookups) if tried.len() >= lookups);
    if !stopped && !expired && tried.len() < budget.tick_events {
        // Nothing limited this pass, so it reached the end of the backlog.
        assert!(model.due.is_empty(), "skipped {:?}: {context}", model.due);
        model.due = model.waiting.clone();
    }
}
