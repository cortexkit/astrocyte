use super::*;
use crate::attribution::{commit_page, Page, Publisher};
use crate::budget_holds::{store as durable, HoldIndex, HoldOwner, Increment, ReservedSpend};
use crate::ingest::{record_event_in_tx, DeliveryPath, EventRecordRequest};
use rusqlite::{params, Transaction};
use serde_json::{json, Value};

const DAY: i64 = 86_400_000;
const NOW: i64 = 1_767_340_800_000; // 2 January 2026, 08:00 UTC.
const DOLLAR: i64 = 1_000_000_000;

fn periods() -> BudgetPeriods {
    BudgetPeriods::at(NOW, chrono_tz::UTC).unwrap()
}

fn call(tx: &Transaction<'_>, mut fields: Value, recorded: i64) -> String {
    fields["measurements"] = json!([crate::test_support::measurement("input", Some(1))]);
    let paying = fields
        .as_object_mut()
        .unwrap()
        .remove("resolved_credential");
    let mut request: EventRecordRequest = serde_json::from_value(fields).unwrap();
    request.resolved_credential = paying.as_ref().and_then(Value::as_str).map(str::to_owned);
    record_event_in_tx(tx, &request, recorded, DeliveryPath::Pushed)
        .unwrap()
        .event_id
}

fn price(tx: &Transaction<'_>, id: &str, nanos: i64, currency: &str) {
    tx.execute(
        "UPDATE usage_event SET pricing_generation=1,currency=?2 WHERE event_id=?1",
        params![id, currency],
    )
    .unwrap();
    tx.execute(
        "INSERT INTO priced_charge(event_key,role,unit,pricing_generation,outcome,
             charge_basis,basis_covered,currency,charge_nanos,rate_units,rate_exponent,
             floor_state,catalog_source,resolved_at_ms,catalog_entry,origin,recorded_at_ms)
         SELECT event_key,'input','token',1,'priced','metered_api',0,?2,?3,1,9,
             'none','fixture',?4,'{}','pricing_pass',?4 FROM usage_event WHERE event_id=?1",
        params![id, currency, nanos, NOW],
    )
    .unwrap();
}

fn attribution(tx: &Transaction<'_>, run: &str, agent: &str, project: &str) {
    let page = Page {
        facts: vec![json!({"fact_id":format!("fact-{run}"),
            "subject":{"kind":"run","harness":"broca","run_id":run},
            "alfonso":agent,"workload":"interactive","project_id":project,
            "effective_from_ms":NOW - DAY,"recorded_at_ms":NOW})],
        next: None,
        through: json!(run),
    };
    assert!(commit_page(tx, Publisher::Prefrontal, None, &page, NOW).unwrap());
}

fn link(tx: &Transaction<'_>, event_id: &str, agent: Option<&str>, project: Option<&str>) {
    tx.execute(
        "INSERT INTO budget_event_link(event_id,request_id,agent_id,project_id,credential_id,linked_at_ms)
         SELECT event_key,producer_ref,?2,?3,'link-sign-in',?4 FROM usage_event WHERE event_id=?1",
        params![event_id, agent, project, NOW],
    )
    .unwrap();
}

fn amounts(day: i64, month: i64) -> PricedSpend {
    PricedSpend {
        day_nanos: i128::from(day),
        month_nanos: i128::from(month),
    }
}

#[test]
fn budget_reconciliation_counts_heads_by_budget_date_and_resolves_each_owner_field() {
    let conn = crate::test_support::conn();
    let tx = conn.unchecked_transaction().unwrap();
    attribution(&tx, "run", "publisher-agent", "publisher-project");
    let partial = call(
        &tx,
        json!({"producer":"push","producer_ref":"partial",
        "run_ref":"run","charge_basis":"metered_api","owner":{"agent_id":"stamped-agent"},
        "occurred_at_ms":NOW,
        "account_ref":"not-a-sign-in"}),
        NOW,
    );
    price(&tx, &partial, 5 * DOLLAR, "USD");
    for (id, amount) in [("credit", -2 * DOLLAR), ("debit", 2 * DOLLAR)] {
        let adjustment = serde_json::from_value(json!({"event_id":partial,"currency":"USD",
            "amount_nanos":amount,"reason":"vendor_restatement","occurred_at_ms":NOW}))
        .unwrap();
        crate::ingest::record_adjustment_in_tx(
            &tx,
            &adjustment,
            &crate::ingest::AdjustmentWriteContext::correction_ingest(id.into()),
            NOW,
        )
        .unwrap();
        // Check each adjustment independently, not only after they cancel out.
        assert_eq!(
            read_priced(&tx, periods()).unwrap().scopes[&Scope::Overall],
            amounts(5 * DOLLAR, 5 * DOLLAR)
        );
    }
    let broca = call(
        &tx,
        json!({"producer":"broca","producer_ref":"broca","run_ref":"run",
        "charge_basis":"metered_api","auth_selection":"auth-route","project_root":"/not-a-project-id"}),
        NOW,
    );
    tx.execute(
        "INSERT INTO broca_scope_stamp(event_key,agent_id,call_kind)
                SELECT event_key,'broca-agent','model_attempt' FROM usage_event WHERE event_id=?1",
        [&broca],
    )
    .unwrap();
    price(&tx, &broca, 7, "USD");
    let yesterday = call(
        &tx,
        json!({"producer":"push","producer_ref":"yesterday","run_ref":"run",
        "charge_basis":"metered_api","occurred_at_ms":NOW - DAY,"resolved_credential":"payer",
        "owner":{"project_id":"stamped-project","agent_id":"ignored-agent"}}),
        NOW,
    );
    link(&tx, &yesterday, Some("link-agent"), None);
    price(&tx, &yesterday, 11, "USD");
    let linked = call(
        &tx,
        json!({"producer":"push","producer_ref":"linked","run_ref":"run",
        "charge_basis":"metered_api","owner":{"project_id":"ignored-project"}}),
        NOW,
    );
    link(&tx, &linked, None, Some("link-project"));
    price(&tx, &linked, 13, "USD");
    tx.commit().unwrap();
    let totals = read_priced(&conn, periods()).unwrap();
    assert_eq!(
        totals.scopes,
        BTreeMap::from([
            (Scope::Overall, amounts(5 * DOLLAR + 20, 5 * DOLLAR + 31)),
            (
                Scope::Alfonso("stamped-agent".into()),
                amounts(5 * DOLLAR, 5 * DOLLAR)
            ),
            (Scope::Alfonso("broca-agent".into()), amounts(7, 7)),
            (Scope::Alfonso("link-agent".into()), amounts(0, 11)),
            (Scope::Alfonso("publisher-agent".into()), amounts(13, 13)),
            (
                Scope::Project("publisher-project".into()),
                amounts(5 * DOLLAR + 7, 5 * DOLLAR + 7)
            ),
            (Scope::Project("stamped-project".into()), amounts(0, 11)),
            (Scope::Project("link-project".into()), amounts(13, 13)),
            (Scope::SignIn("payer".into()), amounts(0, 11)),
            // Reported without a spending check, it still counts for its key.
            (Scope::SignIn("auth-route".into()), amounts(7, 7)),
            (Scope::SignIn("link-sign-in".into()), amounts(13, 13)),
        ])
    );
}

#[test]
fn budget_reconciliation_keeps_attempt_payers_separate_from_admission_routes() {
    let conn = crate::test_support::conn();
    let tx = conn.unchecked_transaction().unwrap();
    for (name, producer, runner, selection, resolved, nanos) in [
        ("transcript", "opencode", "thalamus", "earlier", None, 1),
        ("side", "thalamus-harness", "thalamus", "side-key", None, 2),
        ("empty", "pi", "thalamus", "", None, 4),
        ("pool", "broca", "broca", "pool-route", None, 8),
        ("key", "broca", "broca", "pool-route", Some("actual"), 16),
    ] {
        let mut request: EventRecordRequest = serde_json::from_value(json!({
            "producer":producer,"producer_ref":name,"charge_basis":"metered_api",
            "occurred_at_ms":NOW,"auth_selection":selection,
            "measurements":[crate::test_support::measurement("input",Some(1))]
        }))
        .unwrap();
        request.runner = Some(runner.into());
        request.resolved_credential = resolved.map(str::to_owned);
        let id = record_event_in_tx(&tx, &request, NOW, DeliveryPath::Read)
            .unwrap()
            .event_id;
        link(&tx, &id, None, None);
        price(&tx, &id, nanos, "USD");
    }
    let scopes = read_priced(&tx, periods()).unwrap().scopes;
    assert_eq!(scopes[&Scope::Overall], amounts(31, 31));
    for (key, nanos) in [
        ("earlier", 1),
        ("side-key", 2),
        ("link-sign-in", 12),
        ("actual", 16),
    ] {
        assert_eq!(scopes[&Scope::SignIn(key.into())], amounts(nanos, nanos));
    }
    assert!(!scopes.contains_key(&Scope::SignIn("pool-route".into())));
}

#[test]
fn budget_reconciliation_indexed_scan_matches_randomized_full_scan() {
    struct ReferenceHold {
        /// When each part was granted, and how much.
        granted: [Option<(i64, i64)>; 2],
        open: bool,
        scopes: Vec<Scope>,
        priced: i64,
        newest_priced: Option<i64>,
        unresolved: Option<i64>,
    }

    let conn = crate::test_support::conn();
    let tx = conn.unchecked_transaction().unwrap();
    attribution(&tx, "run", "fact-agent", "fact-project");
    let periods = periods();
    let mut seed = 0xbff1_7438_u32;
    let mut random = |bound| {
        seed ^= seed << 13;
        seed ^= seed >> 17;
        seed ^= seed << 5;
        seed % bound
    };
    let mut holds = HoldIndex::default();
    let mut reference_holds = BTreeMap::new();
    for i in 0..250 {
        let at = match random(6) {
            0 => periods.month.start_ms - 1,
            1 => periods.month.start_ms,
            2 => periods.day.start_ms - 1,
            3 => periods.day.start_ms,
            4 => periods.day.resets_at_ms,
            _ => periods.month.resets_at_ms,
        };
        let dated = random(2) == 0;
        let metered = random(4) != 0;
        let pushed_agent = (random(3) == 0).then_some("stamp-agent");
        let pushed_project = (random(3) == 0).then_some("stamp-project");
        let resolved = (random(3) == 0).then_some("paid-sign-in");
        let id = call(
            &tx,
            json!({"producer":"push","producer_ref":i.to_string(),"run_ref":"run",
            "charge_basis": if metered { "metered_api" } else { "subscription_included" },
            "occurred_at_ms":dated.then_some(at), "resolved_credential":resolved,
            "auth_selection":"admission-route", "owner":{"agent_id":pushed_agent,"project_id":pushed_project}}),
            if dated { NOW } else { at },
        );
        let linked = random(3) != 0;
        if linked {
            link(
                &tx,
                &id,
                (random(2) == 0).then_some("link-agent"),
                (random(2) == 0).then_some("link-project"),
            );
        }
        if metered && random(4) != 0 {
            let currency = if random(4) == 0 { "EUR" } else { "USD" };
            let nanos = i64::from(random(1_000)) + 1;
            price(&tx, &id, nanos, currency);
        }
        if i % 3 == 0 {
            let request_id = i.to_string();
            let hold_id = format!("hold-{i}");
            let agent = format!("holder-{}", random(3));
            let project = format!("project-{}", random(3));
            let estimated = i64::from(random(700)) + 1;
            let extended = random(2) == 0;
            let additional = i64::from(random(700));
            let open = random(2) == 0;
            let granted_at_ms = NOW - if open { 60_000 } else { 40 * 60_000 };
            let extended_at_ms = granted_at_ms + i64::from(random(3)) * 20_000;
            let mut hold = holds
                .place(
                    hold_id.clone(),
                    HoldOwner {
                        agent_id: Some(agent.clone()),
                        project_id: Some(project.clone()),
                        credential_id: Some("first".into()),
                    },
                    Increment {
                        request_id: request_id.clone(),
                        estimated_nanos: estimated,
                        credential_id: Some("first".into()),
                        granted_at_ms,
                    },
                )
                .unwrap();
            if extended {
                hold = holds
                    .extend(
                        &hold_id,
                        Increment {
                            request_id: format!("extension-{i}"),
                            estimated_nanos: additional,
                            credential_id: Some("second".into()),
                            granted_at_ms: extended_at_ms,
                        },
                    )
                    .unwrap();
            }
            durable::save_hold(&tx, hold).unwrap();

            let mut scopes = vec![
                Scope::Overall,
                Scope::Alfonso(agent),
                Scope::Project(project),
                Scope::SignIn("first".into()),
            ];
            if extended {
                scopes.push(Scope::SignIn("second".into()));
            }
            reference_holds.insert(
                request_id,
                ReferenceHold {
                    granted: [
                        Some((granted_at_ms, estimated)),
                        extended.then_some((extended_at_ms, additional)),
                    ],
                    open,
                    scopes,
                    priced: 0,
                    newest_priced: None,
                    unresolved: None,
                },
            );
        }
    }
    tx.commit().unwrap();

    // Visit every stored call, without a date or basis filter in SQL. Compute
    // scope/period contributions independently from its facts and heads.
    let mut expected = BTreeMap::from([(Scope::Overall, amounts(0, 0))]);
    let mut all_calls = conn
        .prepare(
            "SELECT e.event_key,e.charge_basis,e.occurred_at_ms,e.recorded_at_ms,
         l.agent_id,s.agent_id,l.project_id,s.project_id,e.resolved_credential,l.credential_id,l.request_id,e.auth_selection
        FROM usage_event e NOT INDEXED LEFT JOIN budget_event_link l ON e.event_key=l.event_id
        LEFT JOIN budget_event_stamp s ON e.event_key=s.event_id",
        )
        .unwrap();
    let mut rows = all_calls.query([]).unwrap();
    while let Some(row) = rows.next().unwrap() {
        let basis: String = row.get(1).unwrap();
        let at = row
            .get::<_, Option<i64>>(2)
            .unwrap()
            .unwrap_or(row.get(3).unwrap());
        let month = (periods.month.start_ms..periods.month.resets_at_ms).contains(&at);
        let day = (periods.day.start_ms..periods.day.resets_at_ms).contains(&at);
        if basis != "metered_api" {
            continue;
        }
        let event_key: i64 = row.get(0).unwrap();
        let nanos: Option<i64> = conn
            .query_row(
                "SELECT SUM(charge_nanos) FROM priced_charge
            WHERE event_key=?1 AND currency='USD' AND charge_key NOT IN
                (SELECT supersedes FROM priced_charge WHERE supersedes IS NOT NULL)",
                [event_key],
                |r| r.get(0),
            )
            .unwrap();
        let text = |index| row.get::<_, Option<String>>(index).unwrap();
        if let Some(hold) = text(10).and_then(|id| reference_holds.get_mut(&id)) {
            if let Some(nanos) = nanos {
                hold.priced += nanos;
                hold.newest_priced = hold.newest_priced.max(Some(at));
            } else {
                // Every call in this fixture has exactly one measurement.
                hold.unresolved = Some(hold.unresolved.map_or(at, |earliest| earliest.min(at)));
            }
        }
        if !month {
            continue;
        }
        let Some(nanos) = nanos else { continue };
        let agent = text(4).or(text(5)).unwrap_or_else(|| "fact-agent".into());
        let project = text(6).or(text(7)).unwrap_or_else(|| "fact-project".into());
        let scopes = [
            Some(Scope::Overall),
            Some(Scope::Alfonso(agent)),
            Some(Scope::Project(project)),
            text(8).or(text(9)).or(text(11)).map(Scope::SignIn),
        ];
        for scope in scopes.into_iter().flatten() {
            let total = expected.entry(scope).or_default();
            total.month_nanos += i128::from(nanos);
            total.day_nanos += i128::from(if day { nanos } else { 0 });
        }
    }
    let mut expected_reservations = BTreeMap::<Scope, ReservedSpend>::new();
    for hold in reference_holds.into_values() {
        let grants = || hold.granted.into_iter().flatten();
        let all: i64 = grants().map(|(_, nanos)| nanos).sum();
        // A grant is over once a call at or after it has its price, unless the
        // earliest call without one belongs to it or to an earlier grant.
        let waiting: i64 = grants()
            .filter(|(granted, _)| {
                let priced = hold.newest_priced.is_some_and(|at| at >= *granted);
                let unpriced = hold
                    .unresolved
                    .is_some_and(|at| !grants().any(|(later, _)| later > *granted && later <= at));
                !priced || unpriced
            })
            .map(|(_, nanos)| nanos)
            .sum();
        let remaining = i128::from((all - hold.priced).clamp(0, waiting));
        let day = hold
            .unresolved
            .is_some_and(|at| at >= periods.day.start_ms && at < periods.day.resets_at_ms);
        let month = hold
            .unresolved
            .is_some_and(|at| at >= periods.month.start_ms && at < periods.month.resets_at_ms);
        if remaining == 0 || !(hold.open || day || month) {
            continue;
        }
        for scope in hold.scopes {
            let expected = expected_reservations.entry(scope).or_default();
            if hold.open {
                expected.day.held_nanos += remaining;
                expected.month.held_nanos += remaining;
            } else {
                expected.day.estimated_nanos += if day { remaining } else { 0 };
                expected.month.estimated_nanos += if month { remaining } else { 0 };
            }
        }
    }
    assert!(expected_reservations[&Scope::Overall].day.held_nanos > 0);
    assert!(expected_reservations[&Scope::Overall].day.estimated_nanos > 0);
    let tx = conn.unchecked_transaction().unwrap();
    let reloaded = durable::load_holds(&tx).unwrap();
    let matched = durable::read_matched(&tx).unwrap();
    assert_eq!(
        reloaded.reservations(&matched, periods, NOW).unwrap(),
        expected_reservations
    );
    assert_eq!(read_priced(&tx, periods).unwrap().scopes, expected);
}

#[test]
fn budget_reconciliation_uses_current_heads_and_totals_wider_than_i64() {
    let conn = crate::test_support::conn();
    let tx = conn.unchecked_transaction().unwrap();
    let record = |reference| {
        call(
            &tx,
            json!({"producer":"push","producer_ref":reference,
            "charge_basis":"metered_api","occurred_at_ms":NOW}),
            NOW,
        )
    };
    let revised = record("revised");
    price(&tx, &revised, 17, "USD");
    price(&tx, &record("second"), i64::MAX, "USD");
    tx.execute(
        "UPDATE usage_event SET pricing_generation=2 WHERE event_id=?1",
        [&revised],
    )
    .unwrap();
    tx.execute(
        "INSERT INTO priced_charge(event_key,role,unit,pricing_generation,outcome,
        charge_basis,basis_covered,currency,charge_nanos,rate_units,rate_exponent,
        floor_state,catalog_source,resolved_at_ms,catalog_entry,origin,recorded_at_ms,supersedes)
        SELECT event_key,role,unit,2,outcome,c.charge_basis,basis_covered,c.currency,?2,
        rate_units,rate_exponent,floor_state,catalog_source,resolved_at_ms,catalog_entry,
        'operator_reprice',c.recorded_at_ms,charge_key FROM priced_charge c JOIN usage_event USING(event_key)
        WHERE event_id=?1",
        params![revised, i64::MAX],
    )
    .unwrap();
    tx.commit().unwrap();
    let spend = read_priced(&conn, periods()).unwrap().scopes[&Scope::Overall];
    assert_eq!(spend.day_nanos, 2 * i128::from(i64::MAX));
    assert_eq!(spend.month_nanos, spend.day_nanos);
}

#[test]
#[ignore = "requires a disposable store copy in ASTROCYTE_BUDGET_BENCH_STORE"]
fn budget_reconciliation_live_store_cost() {
    use std::time::{Instant, SystemTime, UNIX_EPOCH};

    use crate::budget_periods::BudgetTimezone;
    use crate::store::{migrate_store, storage_descriptor_at_store};

    // The operator supplies a disposable copy because migration updates it.
    let path = std::env::var("ASTROCYTE_BUDGET_BENCH_STORE").unwrap();
    assert!(std::path::Path::new(&path).is_file());
    let store = cortexkit_store::open_sqlite(&storage_descriptor_at_store(&path)).unwrap();
    migrate_store(&store).unwrap();
    drop(store);
    let now = i64::try_from(
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_millis(),
    )
    .unwrap();
    let periods = BudgetPeriods::at(now, BudgetTimezone::system().zone()).unwrap();
    for run in 1..=3 {
        let reader =
            Connection::open_with_flags(&path, rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY).unwrap();
        crate::report::configure_report_reader(&reader).unwrap();
        // "Cold" means a fresh SQLite connection, not an eviction of the OS cache.
        for heat in ["cold", "warm"] {
            let started = Instant::now();
            let tx = reader.unchecked_transaction().unwrap();
            let (totals, rows, vm_steps) = scan(&tx, periods).unwrap();
            tx.commit().unwrap();
            let ms = started.elapsed().as_secs_f64() * 1_000.0;
            let count =
                |matches: fn(&Scope) -> bool| totals.scopes.keys().filter(|s| matches(s)).count();
            println!("run={run} cache={heat} charge_rows_returned={rows} charge_query_vm_steps={vm_steps} ms={ms:.3} overall={} alfonso={} project={} sign_in={}",
                count(|s| matches!(s, Scope::Overall)), count(|s| matches!(s, Scope::Alfonso(_))),
                count(|s| matches!(s, Scope::Project(_))), count(|s| matches!(s, Scope::SignIn(_))));
        }
    }
}
