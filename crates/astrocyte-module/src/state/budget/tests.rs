use std::collections::BTreeMap;

use astrocyte_core::attribution::{commit_page, Page, Publisher};
use astrocyte_core::budget_holds::HoldIndex;
use astrocyte_core::budget_totals::{PricedSpend, Scope};
use rusqlite::params;
use serde_json::json;

use super::*;
use crate::ops::{
    dispatch, OP_BASIS_CORRECT, OP_CHARGEABILITY_SETTLE, OP_CORRECTION_INGEST, OP_EVENT_INGEST,
    OP_EVENT_REPRICE,
};
use crate::state::{leased_test_state, test_state};
use crate::test_support::{wait_until, HANG_GUARD};

const NOW: i64 = 1_767_340_800_000;
const PRICE: i64 = 5_000_000_000;
const PRUNE: Upkeep = Upkeep {
    prune: true,
    check: false,
};

mod allowances;
mod clean_close;
mod dated_prices;
mod kept_hours;
mod long_prompts;
mod match_index;
mod media_rules;
mod mirror;
mod paid_extras;
mod run_amount;
mod unknown_payer;
mod verdict;

pub(super) fn waiting_reader(
    state: &SharedState,
    request: &serde_json::Value,
    spender: &str,
    now: i64,
) -> serde_json::Value {
    let format = crate::ops::VerdictFormat {
        spending_unsettled: true,
        ..Default::default()
    };
    crate::ops::op_verdict(state, request, spender, format, || now).unwrap()
}

pub(super) fn assert_unsettled(
    state: &SharedState,
    request: &serde_json::Value,
    spender: &str,
    now: i64,
) {
    let answer = waiting_reader(state, request, spender, now);
    assert_eq!(answer, json!({"decision":"wait", "retry_after_ms":1000}));
}

#[test]
fn health_says_what_is_wrong_with_the_limits_in_one_sentence() {
    let state = test_state();
    state
        .ordered_write(|tx| {
            tx.execute("DELETE FROM source_runtime", [])
                .map_err(|error| error.to_string())?;
            Ok(((), true))
        })
        .unwrap();
    let says = |detail, summary| {
        let health = state.public_projection().health(NOW);
        assert_eq!(health.status.as_str(), "degraded");
        assert_eq!(health.degraded_reason.as_deref(), Some(detail));
        assert_eq!(health.summary.as_deref(), Some(summary));
    };
    let publish = |change: fn(&mut Published)| {
        change(&mut state.0.budget.published.write().unwrap());
    };
    publish(|published| {
        published.zone = BudgetTimezone::UtcFallback;
        published.problem = published.zone.health_detail().map(LimitProblem::TimeZone);
    });
    says(
        "The system time zone is unavailable for spend limits; using UTC.",
        "The time zone of this computer is unknown, so the days and months of spending limits start at midnight UTC.",
    );
    publish(|published| published.card_unavailable = true);
    let approvals = "You can't be asked at a spending limit, because Approvals isn't available. Paid work over a limit is refused until it is.";
    says(
        "The system time zone is unavailable for spend limits; using UTC.; Spend limit cards require a serving Cingulate with card-requester-astrocyte/v1",
        approvals,
    );
    publish(|published| published.problem = None);
    says(
        "Spend limit cards require a serving Cingulate with card-requester-astrocyte/v1",
        approvals,
    );
    publish(|published| {
        published.problem = Some(LimitProblem::Reconciliation(
            "Spend limit reconciliation failed: disk".into(),
        ))
    });
    let limits = "Spending limits could not be brought up to date, so they may be checked with earlier totals. To see why, run `ck health astrocyte --verbose`";
    says(
        "Spend limit reconciliation failed: disk; Spend limit cards require a serving Cingulate with card-requester-astrocyte/v1",
        limits,
    );
    publish(|published| published.card_unavailable = false);
    says("Spend limit reconciliation failed: disk", limits);
}

#[test]
fn budget_time_zone_is_live_optional_and_refuses_invalid_updates() {
    let state = test_state();
    let apply = |limits| crate::managed_settings::apply(&state, json!({"spend_limits": limits}));
    let status = || state.read_budget_status(NOW).unwrap();
    apply(json!({})).unwrap();
    state.reconcile_budget_inner(NOW, None, Upkeep::default());
    assert_eq!(
        status()["time_zone"],
        BudgetTimezone::system().zone().name()
    );

    apply(json!({"time_zone":"Europe/Madrid"})).unwrap();
    state.reconcile_budget_inner(NOW, None, Upkeep::default());
    assert_eq!(status()["time_zone"], "Europe/Madrid");
    let periods = BudgetPeriods::at(NOW, zone("Europe/Madrid").zone()).unwrap();
    assert_eq!(
        status()["overall"]["day"]["resets_at_ms"],
        periods.day.resets_at_ms
    );
    assert_eq!(
        status()["overall"]["month"]["resets_at_ms"],
        periods.month.resets_at_ms
    );
    assert!(state.0.budget.detail().is_none());
    let generation = state.desired_generation();
    let errors = apply(json!({"time_zone":"Mars/Olympus"})).unwrap_err();
    assert!(!errors.is_empty());
    assert_eq!(state.desired_generation(), generation);
    assert_eq!(status()["time_zone"], "Europe/Madrid");
    assert!(state.0.desired.read().unwrap().degraded.is_some());

    apply(json!({})).unwrap();
    state.reconcile_budget_inner(NOW, None, Upkeep::default());
    assert_eq!(
        status()["time_zone"],
        BudgetTimezone::system().zone().name()
    );
}

#[test]
fn budget_reconciliation_publishes_priced_held_and_estimated_together() {
    use astrocyte_core::budget_holds::{store, HoldOwner, Increment, ReservationAmounts};

    let state = test_state();
    let open = ingest(&state, "open", NOW, "metered_api");
    let closed = ingest(&state, "closed", NOW, "metered_api");
    price(&state, &open);
    let mut index = HoldIndex::default();
    let owner = HoldOwner {
        agent_id: Some("agent".into()),
        ..HoldOwner::default()
    };
    let reloaded = state
        .ordered_write(|tx| {
            let mut seed = || -> rusqlite::Result<_> {
                for (event, request, granted) in [
                    // For a step after the call that has its price.
                    (&open, "open", NOW + 1),
                    (&closed, "closed", NOW - 31 * 60_000),
                ] {
                    let hold = index
                        .place(
                            request.into(),
                            owner.clone(),
                            Increment {
                                request_id: request.into(),
                                estimated_nanos: 7_000_000_000,
                                credential_id: Some("payer".into()),
                                granted_at_ms: granted,
                            },
                        )
                        .unwrap();
                    let key = tx.query_row(
                        "SELECT event_key FROM usage_event WHERE event_id=?1",
                        [event],
                        |r| r.get(0),
                    )?;
                    store::save_hold(tx, hold)?;
                    store::save_link(tx, key, request, hold.owner(), NOW)?;
                }
                store::load_holds(tx)
            };
            let reloaded = seed().map_err(|error| error.to_string())?;
            Ok((reloaded, true))
        })
        .unwrap();
    state.0.budget.published.write().unwrap().ledger.holds = reloaded;

    state.reconcile_budget_at(NOW, zone("UTC"));
    let totals = state.budget_totals().unwrap();
    for scope in [
        Scope::Overall,
        Scope::Alfonso("agent".into()),
        Scope::SignIn("payer".into()),
    ] {
        assert_eq!(totals.scopes[&scope].day_nanos, i128::from(PRICE));
        assert_eq!(
            totals.reservations.get(&scope).map(|total| total.day),
            Some(ReservationAmounts {
                held_nanos: 2_000_000_000,
                estimated_nanos: 7_000_000_000,
            })
        );
    }
    let status =
        crate::ops::dispatch_with_clock(&state, "spend.limits.status", json!({}), || NOW).unwrap();
    assert_eq!(
        status["overall"]["day"]["estimated_nanos"],
        7_000_000_000_u64
    );
    assert_eq!(status["overall"]["month"]["held_nanos"], 2_000_000_000_u64);
    assert_eq!(status["unresolved_unmatched_metered_calls"], 0);
}

fn zone(name: &str) -> BudgetTimezone {
    BudgetTimezone::Local(name.parse().unwrap())
}

pub(super) fn ingest(state: &SharedState, reference: &str, at: i64, basis: &str) -> String {
    dispatch(state, OP_EVENT_INGEST, json!({
        "producer":"fixture", "producer_ref":reference,"run_ref":"run",
        "provider":"anthropic", "model":"claude", "occurred_at_ms":at, "charge_basis":basis,
        "measurements":[{"role":"input","unit":"token","kind":"billed","source":"fixture","quantity_units":1_000_000,"quantity_exponent":0}]
    })).unwrap()["event_id"].as_str().unwrap().to_owned()
}

fn price(state: &SharedState, id: &str) {
    price_amount(state, id, PRICE);
}

pub(super) fn price_amount(state: &SharedState, id: &str, nanos: i64) {
    state
        .ordered_write(|tx| {
            let seed = || -> rusqlite::Result<()> {
                tx.execute(
                    "UPDATE usage_event SET pricing_generation=1,currency='USD' WHERE event_id=?1",
                    [id],
                )?;
                tx.execute(
                    "INSERT INTO priced_charge(event_key,role,unit,pricing_generation,outcome,
                charge_basis,basis_covered,currency,charge_nanos,rate_units,rate_exponent,
                floor_state,catalog_source,resolved_at_ms,catalog_entry,origin,recorded_at_ms)
                SELECT event_key,'input','token',1,'priced','metered_api',0,'USD',?2,1,9,
                'none','fixture',?3,'{}','pricing_pass',?3 FROM usage_event WHERE event_id=?1",
                    params![id, nanos, NOW],
                )?;
                Ok(())
            };
            seed().map_err(|error| error.to_string())?;
            Ok(((), true))
        })
        .unwrap();
}

fn late_fact(state: &SharedState, at: i64) {
    state.ordered_write(|tx| {
        let page = Page {
            facts: vec![json!({"fact_id":"late-fact", "subject":{"kind":"run","harness":"broca","run_id":"run"},
                "alfonso":"late-agent","workload":"interactive","project_id":"late-project",
                "effective_from_ms":at,"recorded_at_ms":at})],
            next: None,
            through: json!("through"),
        };
        let changed = commit_page(tx, Publisher::Prefrontal, None, &page, at)?;
        Ok(((), changed))
    }).unwrap();
}

fn fixture() -> (SharedState, String) {
    let state = test_state();
    let id = ingest(&state, "call", NOW, "metered_api");
    price(&state, &id);
    assert_eq!(
        reconcile_and_compare(&state).scopes[&Scope::Overall].day_nanos,
        i128::from(PRICE)
    );
    (state, id)
}

fn reconcile_and_compare(state: &SharedState) -> Arc<BudgetTotals> {
    state.reconcile_budget_at(NOW, zone("UTC"));
    let totals = state.budget_totals().unwrap();
    // The writer fixtures have no links, paying credentials or owner stamps.
    // Scan every call and price row without the budget indexes or filters.
    let expected = state.with_conn(|conn| {
        let scan = || -> rusqlite::Result<_> {
            let mut statement = conn.prepare("SELECT e.occurred_at_ms,e.charge_basis,c.charge_basis,
                c.currency,c.charge_nanos,f.alfonso,f.project_id FROM usage_event e NOT INDEXED
                JOIN priced_charge c NOT INDEXED USING(event_key)
                LEFT JOIN attribution_fact f ON f.subject_run_id=e.run_ref
                WHERE c.charge_key NOT IN (SELECT supersedes FROM priced_charge WHERE supersedes IS NOT NULL)")?;
            let mut rows = statement.query([])?;
            let mut scopes = BTreeMap::from([(Scope::Overall, PricedSpend::default())]);
            while let Some(row) = rows.next()? {
                let at: i64 = row.get(0)?;
                let nanos: Option<i64> = row.get(4)?;
                let Some(nanos) = nanos else { continue };
                if row.get::<_, String>(1)? != "metered_api" || row.get::<_, String>(2)? != "metered_api"
                    || row.get::<_, Option<String>>(3)?.as_deref() != Some("USD") {
                    continue;
                }
                let period = totals.periods.month;
                if !(period.start_ms..period.resets_at_ms).contains(&at) { continue; }
                for scope in [Some(Scope::Overall), row.get::<_, Option<String>>(5)?.map(Scope::Alfonso),
                    row.get::<_, Option<String>>(6)?.map(Scope::Project)].into_iter().flatten() {
                    let spend = scopes.entry(scope).or_default();
                    spend.month_nanos += i128::from(nanos);
                    let period = totals.periods.day;
                    if (period.start_ms..period.resets_at_ms).contains(&at) {
                        spend.day_nanos += i128::from(nanos);
                    }
                }
            }
            Ok(scopes)
        };
        scan().map_err(|error| error.to_string())
    }).unwrap();
    assert_eq!(totals.scopes, expected);
    totals
}

#[test]
fn budget_reconciliation_after_basis_correction_off_metered() {
    let (state, id) = fixture();
    dispatch(
        &state,
        OP_BASIS_CORRECT,
        json!({"event_id":id,"corrected_basis":"subscription_included","reason":"evidence"}),
    )
    .unwrap();
    assert_eq!(
        reconcile_and_compare(&state).scopes[&Scope::Overall],
        PricedSpend::default()
    );
}

#[test]
fn budget_reconciliation_after_event_reprice_counts_the_new_head() {
    use astrocyte_core::catalog_client::CatalogClient;

    let state = test_state();
    let id = ingest(&state, "reprice", NOW, "metered_api");
    // The first pass has no catalog and leaves the event unpriced. The
    // operation can retry an unpriced event, but cannot reprice paid spend.
    dispatch(&state, OP_EVENT_REPRICE, json!({"event_id":id})).unwrap();
    assert_eq!(
        reconcile_and_compare(&state).scopes[&Scope::Overall],
        PricedSpend::default()
    );
    let peer = crate::test_support::catalog::CatalogPeer::start(NOW - 1, 9, NOW);
    let connection = crate::fusiform_client::FusiformClient::for_test(peer.path.clone()).unwrap();
    state
        .install_catalog(Some(CatalogClient::connect(Arc::new(connection)).unwrap()))
        .unwrap();
    let result = dispatch(&state, OP_EVENT_REPRICE, json!({"event_id":id})).unwrap();
    assert_eq!(result["measurements_repriced"], 1);
    let heads = state.with_conn(|conn| conn.query_row("SELECT prior.outcome,current_head.charge_nanos
        FROM priced_charge current_head JOIN priced_charge prior ON prior.charge_key=current_head.supersedes
        JOIN usage_event e ON e.event_key=current_head.event_key WHERE e.event_id=?1", [&id],
        |r| Ok((r.get::<_, String>(0)?, r.get::<_, i64>(1)?))).map_err(|error| error.to_string())).unwrap();
    assert_eq!(heads, ("unpriced".into(), 3_000));
    assert_eq!(
        reconcile_and_compare(&state).scopes[&Scope::Overall].day_nanos,
        3_000
    );
    state.install_catalog(None).unwrap();
    let _ = peer.finish();
}

#[test]
fn budget_reconciliation_after_correction_ingest_excludes_adjustment() {
    let (state, id) = fixture();
    dispatch(
        &state,
        OP_CORRECTION_INGEST,
        json!({"event_id":id,"correction_id":"refund-1",
        "currency":"USD","amount_nanos":-2_000_000_000_i64,"reason":"refund","occurred_at_ms":NOW}),
    )
    .unwrap();
    assert_eq!(
        reconcile_and_compare(&state).scopes[&Scope::Overall].day_nanos,
        i128::from(PRICE)
    );
}

#[test]
fn budget_reconciliation_after_chargeability_settlement_keeps_current_head() {
    let (state, id) = fixture();
    let reply = dispatch(
        &state,
        OP_CHARGEABILITY_SETTLE,
        json!({"event_id":id,"to_state":"written_off","reason":"evidence"}),
    )
    .unwrap();
    assert_eq!(reply["to_state"], "written_off");
    assert_eq!(
        reconcile_and_compare(&state).scopes[&Scope::Overall].day_nanos,
        i128::from(PRICE)
    );
}

#[test]
fn budget_reconciliation_after_late_attribution_fact() {
    let (state, _) = fixture();
    late_fact(&state, NOW);
    let scopes = &reconcile_and_compare(&state).scopes;
    assert_eq!(
        scopes[&Scope::Project("late-project".into())].day_nanos,
        i128::from(PRICE)
    );
    assert_eq!(
        scopes[&Scope::Alfonso("late-agent".into())].month_nanos,
        i128::from(PRICE)
    );
}

#[test]
fn budget_reconciliation_only_signals_committed_metered_batches() {
    let directory = tempfile::tempdir().unwrap();
    let state = leased_test_state(&directory);
    let pending = || state.0.budget.signal.lock().unwrap().pending;
    let result: Result<(), String> = state.ordered_write(|tx| {
        tx.execute(
            "INSERT INTO usage_event(event_id,producer,producer_ref,charge_basis,recorded_at_ms)
            VALUES('rolled-back','test','rolled-back','metered_api',1)",
            [],
        )
        .unwrap();
        assert_eq!(
            tx.query_row("SELECT count(*) FROM temp.budget_dirty", [], |r| r
                .get::<_, i64>(0))
                .unwrap(),
            1
        );
        Err("rollback".into())
    });
    assert_eq!(result, Err("rollback".into()));
    let counts = state
        .with_conn(|conn| {
            conn.query_row(
                "SELECT (SELECT count(*) FROM temp.budget_dirty),
        (SELECT count(*) FROM usage_event WHERE event_id='rolled-back')",
                [],
                |r| Ok((r.get::<_, i64>(0)?, r.get::<_, i64>(1)?)),
            )
            .map_err(|error| error.to_string())
        })
        .unwrap();
    assert_eq!(counts, (0, 0));
    assert!(!pending());

    ingest(&state, "non-metered", NOW, "subscription_included");
    assert!(!pending());
    let id = ingest(&state, "metered", NOW, "metered_api");
    assert!(pending());
    assert_eq!(state.0.budget.wait(Instant::now()), Some(true));
    assert!(!pending());
    price(&state, &id);
    assert!(
        pending(),
        "pricing an existing metered call must wake the worker"
    );
    assert_eq!(state.0.budget.wait(Instant::now()), Some(true));
    state.ordered_write(|_| Ok(((), false))).unwrap();
    assert!(
        !pending(),
        "the previous commit must not wake a second time"
    );
}

#[test]
fn budget_reconciliation_start_and_periodic_pass_cover_untriggered_writes() {
    let state = test_state();
    let at = now_ms();
    let id = ingest(&state, "current", at, "metered_api");
    price(&state, &id);
    assert!(state.budget_totals().is_none());
    crate::hydrate_startup(&state);
    assert_eq!(
        state.budget_totals().unwrap().scopes[&Scope::Overall].month_nanos,
        i128::from(PRICE)
    );

    assert_eq!(state.0.budget.wait(Instant::now()), Some(true));
    late_fact(&state, at);
    assert!(!state.0.budget.signal.lock().unwrap().pending);
    let _worker = BudgetWorker::start(&state, Duration::from_millis(10)).unwrap();
    wait_until(
        "a periodic reconciliation applying the late project",
        || {
            state.budget_totals().is_some_and(|totals| {
                totals
                    .scopes
                    .get(&Scope::Project("late-project".into()))
                    .is_some_and(|spend| spend.month_nanos == i128::from(PRICE))
            })
        },
    );
}

#[test]
fn budget_reconciliation_wake_during_a_read_runs_again_on_the_commits() {
    let directory = tempfile::tempdir().unwrap();
    let state = leased_test_state(&directory);
    let at = now_ms();
    let first = ingest(&state, "first", at, "metered_api");
    let (entered, paused) = std::sync::mpsc::channel();
    let (release, released) = std::sync::mpsc::channel();
    state.pause_next_read_for_test(move |conn| {
        assert_eq!(
            conn.execute("CREATE TABLE write_probe (value)", [])
                .unwrap_err()
                .sqlite_error_code(),
            Some(rusqlite::ErrorCode::ReadOnly)
        );
        // Establish the snapshot before letting later writes commit.
        conn.query_row("SELECT count(*) FROM priced_charge", [], |r| {
            r.get::<_, i64>(0)
        })
        .unwrap();
        entered.send(()).unwrap();
        released.recv_timeout(HANG_GUARD).unwrap();
    });
    let _worker = BudgetWorker::start(&state, Duration::from_secs(3_600)).unwrap();
    paused.recv_timeout(HANG_GUARD).unwrap();
    price(&state, &first);
    let second = ingest(&state, "second", at, "metered_api");
    price(&state, &second);
    assert!(state.0.budget.signal.lock().unwrap().pending);
    release.send(()).unwrap();
    wait_until("the budget worker applying the committed prices", || {
        state.budget_totals().is_some_and(|totals| {
            totals.scopes[&Scope::Overall].month_nanos == 2 * i128::from(PRICE)
        })
    });
    assert!(!state.0.budget.signal.lock().unwrap().pending);
}

#[test]
fn budget_reconciliation_failure_retains_the_snapshot_and_zone_changes_on_success() {
    let state = test_state();
    let prior_utc_day = NOW - 9 * 3_600_000;
    let id = ingest(&state, "previous-utc-day", prior_utc_day, "metered_api");
    price(&state, &id);
    let detail = || state.public_projection().health(NOW).degraded_reason;
    let baseline_detail = detail();
    state.reconcile_budget_at(NOW, BudgetTimezone::UtcFallback);
    let previous = state.budget_totals().unwrap();
    assert_eq!(previous.scopes[&Scope::Overall].day_nanos, 0);
    assert!(detail().unwrap().contains("using UTC"));

    let rename = |from: &str, to: &str| {
        state
            .with_conn(|conn| {
                conn.execute_batch(&format!("ALTER TABLE {from} RENAME TO {to}"))
                    .map_err(|error| error.to_string())
            })
            .unwrap()
    };
    rename("budget_event_stamp", "missing_budget_event_stamp");
    state.reconcile_budget_at(NOW, zone("Pacific/Honolulu"));
    assert!(Arc::ptr_eq(&previous, &state.budget_totals().unwrap()));
    assert!(detail()
        .unwrap()
        .contains("Spend limit reconciliation failed"));

    rename("missing_budget_event_stamp", "budget_event_stamp");
    state.reconcile_budget_at(NOW, zone("Pacific/Honolulu"));
    assert_ne!(previous.periods, state.budget_totals().unwrap().periods);
    assert_eq!(
        state.budget_totals().unwrap().scopes[&Scope::Overall].day_nanos,
        i128::from(PRICE)
    );
    assert_eq!(detail(), baseline_detail);
}
