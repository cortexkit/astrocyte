use super::{fees::DAY_MS, *};
use crate::{
    attribution::{commit_page, Page, Publisher},
    execution::{self, read, StatusSnapshot},
    ingest::EventRecordRequest,
    run_event::{record_run_event, Kind, RunEvent, Runner},
};
use serde_json::Value;

const NOW: i64 = 4 * DAY_MS;
const HARNESSES: [&str; 9] = [
    "claude-code",
    "codex",
    "gemini",
    "goose",
    "kimi",
    "omp",
    "opencode",
    "opencode-v2",
    "pi",
];

fn publish_facts(conn: &mut Connection, publisher: Publisher, facts: Vec<Value>) {
    let tx = conn.transaction().unwrap();
    commit_page(
        &tx,
        publisher,
        None,
        &Page {
            facts,
            next: None,
            through: json!(0),
        },
        NOW,
    )
    .unwrap();
    let reasons: Vec<String> = tx
        .prepare("SELECT reason FROM set_aside_record")
        .unwrap()
        .query_map([], |row| row.get(0))
        .unwrap()
        .collect::<rusqlite::Result<_>>()
        .unwrap();
    assert!(
        reasons.is_empty(),
        "the fixture's facts must be accepted: {reasons:?}"
    );
    tx.commit().unwrap();
}

fn lifecycle(conn: &mut Connection, run_id: &str, start: i64, end: i64) {
    let tx = conn.transaction().unwrap();
    for (word, kind, at_ms, terminal) in [
        ("start", Kind::Started, start, None),
        ("end", Kind::Ended, end, Some("completed")),
    ] {
        let event_key = format!("{word}-{run_id}");
        record_run_event(
            &tx,
            &RunEvent {
                event_key: &event_key,
                runner: Runner::Broca {
                    run_id,
                    session: None,
                },
                kind,
                session_ref: run_id,
                epoch: None,
                seq: None,
                at_ms,
                terminal,
                error_class: None,
                body: b"fixture",
            },
            &event_key,
            at_ms,
        )
        .unwrap();
    }
    tx.commit().unwrap();
}

struct Usage<'a> {
    name: &'a str,
    at: i64,
    producer: &'a str,
    runner: Option<&'a str>,
    run: Option<&'a str>,
    flow: Option<&'a str>,
    units: i64,
    cost: Option<i64>,
    plan: bool,
}

impl Usage<'_> {
    fn record(self, conn: &mut Connection) {
        let mut request: EventRecordRequest = serde_json::from_value(json!({
            "producer":self.producer,"producer_ref":self.name,"occurred_at_ms":self.at,
            "provider":"provider","model":"A","run_ref":self.run,
            "account_ref":self.plan.then_some("pool"),
            "charge_basis": if self.plan {"subscription_included"} else {"metered_api"},
            "measurements":[
                {"role":"input","unit":"token","kind":"billed","source":"fixture","quantity_units":self.units,"quantity_exponent":0},
                {"role":"output","unit":"token","kind":"billed","source":"fixture","quantity_units":self.units/2,"quantity_exponent":0}
            ]
        })).unwrap();
        request.runner = self.runner.map(str::to_owned);
        request.flow_ref = self.flow.map(str::to_owned);
        let event_id = ingest::record_event(conn, &request, self.at)
            .unwrap()
            .event_id;
        let key = conn
            .query_row(
                "SELECT event_key FROM usage_event WHERE event_id=?1",
                [event_id],
                |row| row.get::<_, i64>(0),
            )
            .unwrap();
        if self.plan {
            conn.execute(
                "UPDATE usage_event SET pricing_generation=1,currency='USD' WHERE event_key=?1",
                [key],
            )
            .unwrap();
            for role in ["input", "output"] {
                conn.execute("INSERT INTO priced_charge(event_key,role,unit,pricing_generation,outcome,charge_basis,basis_covered,currency,charge_nanos,origin,recorded_at_ms) VALUES(?1,?2,'token',1,'covered','subscription_included',1,'USD',0,'pricing_pass',1)",params![key,role]).unwrap();
            }
        } else if let Some(cost) = self.cost {
            recorded_price(conn, key, cost);
        }
    }
}

fn project(conn: &mut Connection) {
    let tx = conn.transaction().unwrap();
    execution::drain_batch(&tx).unwrap();
    assert!(!execution::has_pending(&tx).unwrap());
    tx.commit().unwrap();
}

#[test]
#[ignore = "generates a store to measure Runs projection bytes with dbstat"]
fn runs_v2_generated_store_sizes() {
    let mut conn = conn();
    rate(&conn, "A", 1_234_567);
    plan(&conn, PlanLedger::Account, "provider", "pool", 0, None);
    for batch in 0..16 {
        let mut facts = Vec::new();
        for i in batch * 128..(batch + 1) * 128 {
            let run = format!("run-{:032x}", u64::try_from(i).unwrap() * 1_844_674_407_371);
            let job = format!("job-{:032x}", u64::try_from(i).unwrap() * 732_783_497_123);
            let project = if i % 4 == 0 { "project-a" } else { "project-b" };
            let mut job_fact = job_fact(&job, project);
            if i % 2 == 0 {
                job_fact["task"] = json!("prefrontal.mason");
            }
            facts.extend([run_fact(&run, project, &job), job_fact]);
            let at = i64::from(i % 360) * HOUR_MS + 10_000;
            lifecycle(&mut conn, &run, at, at + 500);
            for j in 0..8 {
                let offset = if i % 5 == 0 && j == 7 { HOUR_MS } else { j };
                Usage {
                    name: &format!("event-{i}-{j}"),
                    at: at + offset,
                    producer: "broca",
                    runner: Some("broca"),
                    run: Some(&run),
                    flow: None,
                    units: 10_000 + i64::from(i) + j,
                    cost: Some(19_000 + j),
                    plan: i % 10 != 0,
                }
                .record(&mut conn);
            }
        }
        publish_facts(&mut conn, Publisher::Prefrontal, facts);
        while execution::has_pending(&conn).unwrap() {
            let tx = conn.transaction().unwrap();
            assert_ne!(execution::drain_batch(&tx).unwrap(), 0);
            tx.commit().unwrap();
        }
    }
    summaries(&mut conn);
    drain_atoms(&conn);
    drain(&mut conn);
    super::super::copy_bench::runs_size_report(&conn);
    allocation_index_comparison(&conn);
}

fn allocation_index_comparison(conn: &Connection) {
    use std::{hint::black_box, time::Instant};

    const THROUGH: i64 = 16 * DAY_MS;
    const ITERATIONS: usize = 41;
    const COVERING: &str = "CREATE INDEX valuation_fee_weights ON
        valuation_cell(kind,hour_number,plan,plan_account,plan_record,list_numerator)
        WHERE plan_record IS NOT NULL";
    let measure = |label, indexed| {
        use crate::report::hourly::valuation::execution::{Valuer, DAY_WEIGHT_ROWS};

        let query_plan: String = conn
            .query_row(
                &format!("EXPLAIN QUERY PLAN {DAY_WEIGHT_ROWS}"),
                [0, 24],
                |row| row.get(3),
            )
            .unwrap();
        assert_eq!(
            query_plan.contains("valuation_fee_weights"),
            indexed,
            "{query_plan}"
        );
        println!("Runs allocation, {label}: {query_plan}");
        let allocate = || {
            let mut valuer = Valuer::new(conn, THROUGH).unwrap();
            valuer.allocation(0, THROUGH).unwrap()
        };
        let result = format!("{:?}", allocate());
        let mut elapsed = Vec::new();
        for _ in 0..ITERATIONS {
            let started = Instant::now();
            black_box(allocate());
            elapsed.push(started.elapsed());
        }
        elapsed.sort_unstable();
        println!(
            "Runs allocation, {label}: median {:?} of {ITERATIONS} warm 16-day reads",
            elapsed[ITERATIONS / 2]
        );
        result
    };
    conn.execute_batch(COVERING).unwrap();
    let covering = measure("covering index", true);
    conn.execute_batch("DROP INDEX valuation_fee_weights")
        .unwrap();
    let without = measure("no fee index", false);
    assert_eq!(covering, without);
}

#[test]
fn runs_v2_zero_fee_weight_keeps_pending_membership_without_a_weight_row() {
    let mut conn = conn();
    rate(&conn, "A", 1_234_567);
    plan(&conn, PlanLedger::Account, "provider", "pool", 0, None);
    lifecycle(&mut conn, "run", NOW, NOW + 100);
    for (name, units, cost, plan) in [
        ("covered-zero", 0, None, true),
        ("metered", 100, Some(17), false),
    ] {
        Usage {
            name,
            at: NOW + 10,
            producer: "broca",
            runner: Some("broca"),
            run: Some("run"),
            flow: None,
            units,
            cost,
            plan,
        }
        .record(&mut conn);
    }
    project(&mut conn);
    let filter = json!({"runner":[{"runner":"broca"}]});
    let uncached = runs(&conn, NOW, NOW + DAY_MS, &filter, false);
    assert_eq!(
        uncached["rows"][0]["range"]["deduced"],
        json!({"currency":"USD","nanos":17,"pending_days":1})
    );
    assert_eq!(
        uncached["totals"]["deduced"],
        uncached["rows"][0]["range"]["deduced"]
    );

    summaries(&mut conn);
    drain_atoms(&conn);
    drain(&mut conn);
    let count = |sql: &str| conn.query_row(sql, [], |row| row.get::<_, i64>(0)).unwrap();
    assert_eq!(count("SELECT count(*) FROM runs_extra_weight"), 0);
    assert_eq!(count("SELECT count(*) FROM runs_extra"), 0);
    for (table, expected) in [
        ("valuation_run_cell", 1),
        ("valuation_run_day", 2),
        ("valuation_run_hour_global", 1),
    ] {
        assert_eq!(count(&format!("SELECT count(*) FROM {table} WHERE weight_member IS NOT NULL AND weight_hi=0 AND weight_lo=0")), expected, "{table}");
    }
    assert_eq!(uncached, runs(&conn, NOW, NOW + DAY_MS, &filter, false));
    assert_eq!(
        uncached["totals"]["deduced"],
        runs(&conn, NOW, NOW + HOUR_MS, &filter, false)["totals"]["deduced"]
    );
}

#[test]
fn runs_v2_sparse_figures_reconcile_across_hour_and_day_cells() {
    let mut conn = conn();
    rate(&conn, "A", 1_234_567);
    lifecycle(&mut conn, "run", 1, 2);
    for (name, at, units, currency, nanos) in [
        ("half-eur", 10, 5, "EUR", 19),
        ("zero-usd", 11, 0, "USD", 17),
        ("half-usd", HOUR_MS + 10, 5, "USD", 23),
    ] {
        let mut request: EventRecordRequest = serde_json::from_value(json!({
            "producer":"broca", "producer_ref":name,
            "provider":"provider", "model":"A", "occurred_at_ms":at, "run_ref":"run",
            "charge_basis":"metered_api", "measurements":[{"role":"input", "unit":"token",
                "kind":"billed", "source":"fixture", "quantity_units":units, "quantity_exponent":-1}]
        })).unwrap();
        request.runner = Some("broca".into());
        let event = ingest::record_event(&mut conn, &request, at)
            .unwrap()
            .event_id;
        conn.execute(
            "UPDATE usage_event SET pricing_generation=1,currency=?2 WHERE event_id=?1",
            params![event, currency],
        )
        .unwrap();
        conn.execute("INSERT INTO priced_charge(event_key,role,unit,pricing_generation,outcome,charge_basis,basis_covered,currency,charge_nanos,rate_units,rate_exponent,floor_state,catalog_source,resolved_at_ms,catalog_entry,origin,recorded_at_ms) SELECT event_key,'input','token',1,'priced',charge_basis,0,?2,?3,1,9,'none','fixture',1,'{}','pricing_pass',1 FROM usage_event WHERE event_id=?1", params![event,currency,nanos]).unwrap();
    }
    project(&mut conn);
    let filter = json!({"runner":[{"runner":"broca"}]});
    let uncached = runs(&conn, 0, DAY_MS, &filter, false);
    let cost = json!([{"currency":"EUR","nanos":19},{"currency":"USD","nanos":40}]);
    assert_eq!(uncached["totals"]["cost"], cost);
    assert_eq!(uncached["rows"][0]["range"]["tokens"]["input"], 1);

    summaries(&mut conn);
    drain_atoms(&conn);
    let (positions, amounts): (i64, i64) = conn.query_row(
        "SELECT (SELECT count(*) FROM runs_extra_quantity), (SELECT count(*) FROM runs_extra_money)",
        [], |row| Ok((row.get(0)?, row.get(1)?)),
    ).unwrap();
    assert_eq!(
        (positions, amounts),
        (2, 1),
        "atom rows keep the fractions and EUR out of line"
    );
    drain(&mut conn);
    let cached = runs(&conn, 0, DAY_MS, &filter, false);
    assert_eq!(cached["rows"], uncached["rows"]);
    assert_eq!(cached["totals"], uncached["totals"]);
    let hourly = runs(&conn, 0, HOUR_MS, &filter, false);
    assert_eq!(
        hourly["totals"]["cost"],
        json!([{"currency":"EUR","nanos":19},{"currency":"USD","nanos":17}])
    );
    assert!(hourly["rows"][0]["range"]["tokens"].get("input").is_none());
}

fn drain_atoms(conn: &Connection) {
    let mut atoms = AtomMaintenance::default();
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(30);
    loop {
        assert!(
            std::time::Instant::now() < deadline,
            "atom queue did not drain"
        );
        let tx = conn.unchecked_transaction().unwrap();
        let ready = atoms.read_chunk(&tx).unwrap();
        tx.commit().unwrap();
        if ready {
            let tx = conn.unchecked_transaction().unwrap();
            assert!(atoms.publish(&tx).unwrap());
            tx.commit().unwrap();
        } else if !atoms.has_pending() {
            return;
        }
    }
}

fn runs(conn: &Connection, from: i64, to: i64, filters: &Value, include: bool) -> Value {
    let request = serde_json::from_value(json!({"v":2,"from_ms":from,"to_ms":to,"limit":200,
        "where":filters,"include_unmanaged":include}))
    .unwrap();
    let tx = conn.unchecked_transaction().unwrap();
    let reply = read::list(
        &tx,
        &request,
        Some("fixture"),
        StatusSnapshot::default(),
        NOW,
    )
    .unwrap();
    let reply = serde_json::to_value(reply).unwrap();
    assert!(reply.get("next").is_none(), "fixture must fit on one page");
    reply
}

#[derive(Clone, Copy)]
struct Window {
    from: i64,
    to: i64,
    grain: &'static str,
    timezone: &'static str,
}

impl Window {
    fn utc_hours(from: i64, to: i64) -> Self {
        Self {
            from,
            to,
            grain: "hour",
            timezone: "UTC",
        }
    }

    fn explore(self, conn: &Connection, filters: &Value) -> SpendReport {
        let Self {
            from,
            to,
            grain,
            timezone,
        } = self;
        let request =
            serde_json::from_value(json!({"grouping":[],"grain":grain,"timezone":timezone,
            "from_ms":from,"to_ms":to,"where":filters}))
            .unwrap();
        let tx = conn.unchecked_transaction().unwrap();
        spend_report(&tx, &request, NOW).unwrap()
    }
}

#[derive(Debug, Default)]
struct Sum {
    calls: u64,
    tokens: BTreeMap<String, u64>,
    cost: BTreeMap<String, i64>,
    list: i64,
    deduced: i64,
    parts: usize,
}

impl Sum {
    fn tokens(&mut self, tokens: &Value) {
        for (role, quantity) in tokens.as_object().unwrap() {
            *self.tokens.entry(role.clone()).or_default() += quantity.as_u64().unwrap();
        }
    }

    fn money(&mut self, currency: &str, nanos: i64) {
        if nanos != 0 {
            *self.cost.entry(currency.to_owned()).or_default() += nanos;
        }
    }

    fn figures(&mut self, figures: &Value) {
        self.calls += figures["calls"].as_u64().unwrap();
        self.tokens(&figures["tokens"]);
        for cost in array(&figures["cost"]) {
            self.money(cost["currency"].as_str().unwrap(), nanos(cost));
        }
        self.list += nanos(&figures["list_value"]);
        self.deduced += nanos(&figures["deduced"]);
        self.parts += 1;
    }

    fn from_explore(report: SpendReport) -> Self {
        let mut sum = Self::default();
        for total in report.totals {
            sum.calls += total.events_total;
            sum.tokens(&serde_json::to_value(total.usage.tokens).unwrap());
            if let Some(currency) = &total.currency {
                sum.money(currency, total.total_nanos);
            }
            sum.list += total.valuation.row.list_value.nanos;
            sum.deduced += total.valuation.row.deduced.map_or(0, |value| value.nanos)
                + total.valuation.deduced_unspread_nanos.unwrap_or_default();
            sum.parts += 1;
        }
        sum
    }

    fn from_runs(reply: &Value) -> Self {
        let mut sum = Self::default();
        let totals = &reply["totals"];
        for figures in array(&reply["rows"])
            .iter()
            .map(|row| &row["range"])
            .chain(array(&totals["earlier_calls"]))
            .chain(totals.get("unmanaged").into_iter().flat_map(array))
        {
            sum.figures(figures);
        }
        sum.deduced += nanos(&totals["unspread_fees"]);
        sum.parts += usize::from(!totals["unspread_fees"].is_null());
        assert_eq!(
            sum.calls,
            totals["deduced_coverage"]["calls"].as_u64().unwrap()
        );
        let cost: BTreeMap<_, _> = array(&totals["cost"])
            .iter()
            .filter(|cost| nanos(cost) != 0)
            .map(|cost| (cost["currency"].as_str().unwrap().to_owned(), nanos(cost)))
            .collect();
        assert_eq!(sum.cost, cost);
        assert!(
            sum.deduced.abs_diff(nanos(&totals["deduced"])) <= u64::try_from(sum.parts).unwrap()
        );
        sum
    }

    fn subtract(&mut self, other: &Self) {
        self.calls -= other.calls;
        for (role, tokens) in &other.tokens {
            *self.tokens.get_mut(role).unwrap() -= tokens;
        }
        for (currency, cost) in &other.cost {
            *self.cost.get_mut(currency).unwrap() -= cost;
        }
        self.deduced -= other.deduced;
        self.list -= other.list;
        self.parts += other.parts;
    }

    fn reconciles(&self, expected: &Self, context: &str) {
        assert_eq!(self.calls, expected.calls, "calls: {context}");
        // A role or currency can disappear when its only group is subtracted.
        let tokens = |t: &Self| {
            t.tokens
                .iter()
                .filter(|(_, n)| **n != 0)
                .map(|(r, n)| (r.clone(), *n))
                .collect::<BTreeMap<_, _>>()
        };
        let cost = |t: &Self| {
            t.cost
                .iter()
                .filter(|(_, n)| **n != 0)
                .map(|(c, n)| (c.clone(), *n))
                .collect::<BTreeMap<_, _>>()
        };
        assert_eq!(tokens(self), tokens(expected), "tokens: {context}");
        assert_eq!(cost(self), cost(expected), "recorded cost: {context}");
        let tolerance = u64::try_from(self.parts + expected.parts).unwrap();
        assert!(
            self.list.abs_diff(expected.list) <= tolerance,
            "list value: {context}, runs {self:?}, Explore {expected:?}"
        );
        assert!(
            self.deduced.abs_diff(expected.deduced) <= tolerance,
            "deduced cost: {context}, runs {self:?}, Explore {expected:?}"
        );
    }
}

fn array(value: &Value) -> &[Value] {
    value.as_array().unwrap()
}

fn nanos(value: &Value) -> i64 {
    if value.is_null() {
        0
    } else {
        value["nanos"].as_i64().unwrap()
    }
}

fn reconcile(conn: &Connection, window: Window, runs_where: Value, explore_where: Value) {
    let Window { from, to, .. } = window;
    let context = format!("[{from},{to}) where {runs_where}");
    let shown = runs(conn, from, to, &runs_where, true);
    let mut expected = Sum::from_explore(window.explore(conn, &explore_where));
    Sum::from_runs(&shown).reconciles(&expected, &context);
    let mut unmanaged = Sum::default();
    for figures in array(&shown["totals"]["unmanaged"]) {
        unmanaged.figures(figures);
    }
    expected.subtract(&unmanaged);
    let hidden = runs(conn, from, to, &runs_where, false);
    assert!(hidden["totals"].get("unmanaged").is_none());
    assert_eq!(shown["rows"], hidden["rows"]);
    assert_eq!(
        shown["totals"]["earlier_calls"],
        hidden["totals"]["earlier_calls"]
    );
    assert_eq!(
        shown["totals"]["unspread_fees"],
        hidden["totals"]["unspread_fees"]
    );
    Sum::from_runs(&hidden).reconciles(&expected, &format!("{context} (unmanaged hidden)"));
}

fn run_fact(run: &str, project: &str, job: &str) -> Value {
    json!({"fact_id":format!("fact-{run}"),"subject":{"kind":"run","harness":"broca","run_id":run},
        "job":{"kind":"worker","id":job},"alfonso":"agent","project_id":project,"workload":"mason",
        "effective_from_ms":0,"recorded_at_ms":1})
}

fn job_fact(job: &str, project: &str) -> Value {
    json!({"fact_id":format!("fact-{job}"),"subject":{"kind":"job","job_kind":"worker","id":job},
        "alfonso":"agent","project_id":project,"workload":"mason","started_at_ms":1,
        "effective_from_ms":0,"recorded_at_ms":1})
}

#[test]
fn runs_v2_reconcile_generated_stores() {
    for seed in [17_u64, 1903, 428_147, 9_181_718] {
        let mut state = seed;
        let mut next = |limit: u64| {
            state = state.wrapping_mul(6364136223846793005).wrapping_add(1);
            (state >> 32) % limit
        };
        let mut conn = conn();
        rate(&conn, "A", 1_234_567);
        plan(&conn, PlanLedger::Account, "provider", "pool", 0, None);
        plan(
            &conn,
            PlanLedger::Account,
            "provider",
            "empty-pool",
            0,
            None,
        );
        let projects = ["project-a", "project-b"];
        let agents = ["head", "worker"];
        let workspaces = ["space-a", "space-b"];
        let workloads = ["mason", "summary"];
        let mut facts = Vec::new();
        for i in 0..8 {
            let run = format!("run-{i}");
            let job = format!("job-{i}");
            let flow = format!("flow-{i}");
            let p = i % 2;
            let mut rf = run_fact(&run, projects[p], &job);
            let mut jf = job_fact(&job, projects[p]);
            let mut ff = json!({"fact_id":&flow,"subject":{"kind":"flow","flow_id":&flow},
                "effective_from_ms":0,"recorded_at_ms":1,"project_id":projects[p]});
            for fact in [&mut rf, &mut jf, &mut ff] {
                fact["alfonso"] = json!(agents[i / 2 % 2]);
                fact["workload"] = json!(workloads[i / 4]);
            }
            jf["ended_at_ms"] = json!(2);
            jf["status"] = json!("succeeded");
            facts.extend([rf, jf, ff]);
            lifecycle(&mut conn, &run, 1, 2);
            for (j, (producer, runner, owned)) in [
                ("broca", Some("broca"), true),
                ("system-one", Some("broca"), true),
                ("pi", Some("thalamus"), false),
                ("opencode", None, false),
                ("magic-context", None, false),
            ]
            .into_iter()
            .enumerate()
            {
                let at = 3 + i64::try_from(next(u64::try_from(2 * DAY_MS - 3).unwrap())).unwrap();
                Usage {
                    name: &format!("e-{i}-{j}"),
                    at,
                    producer,
                    runner,
                    run: owned.then_some(&run),
                    flow: (!owned).then_some(&flow),
                    units: 2 + i64::try_from(next(71)).unwrap(),
                    cost: (next(4) != 0).then(|| 1 + i64::try_from(next(179)).unwrap()),
                    plan: j == 0 || j == 3,
                }
                .record(&mut conn);
            }
        }
        publish_facts(&mut conn, Publisher::Prefrontal, facts);
        publish_facts(&mut conn, Publisher::Entorhinal, projects.into_iter().zip(workspaces)
            .map(|(p, w)| json!({"fact_id":w,"project_id":p,"workspace_id":w,"effective_from_ms":0,"recorded_at_ms":1}))
            .collect());
        project(&mut conn);
        let all_hours = Window::utc_hours(0, 3 * DAY_MS);
        reconcile(&conn, all_hours, json!({}), json!({}));
        summaries(&mut conn);
        drain_atoms(&conn);
        drain(&mut conn);

        let cached: i64 = conn
            .query_row(
                "SELECT count(*) FROM valuation_run_hour WHERE kind=0",
                [],
                |row| row.get(0),
            )
            .unwrap();
        assert!(cached > 0, "valuation maintenance must publish Runs cells");
        let mut valuer =
            crate::report::hourly::valuation::execution::Valuer::new(&conn, NOW).unwrap();
        let hours = valuer.ready_hours(0, 3 * DAY_MS).unwrap();
        assert_eq!(
            valuer.ready_days(0, 3 * DAY_MS, &hours).unwrap(),
            BTreeSet::from([0, 1, 2])
        );
        if seed == 17 {
            let (_, plan) = read::profile::with_plans(|| {
                runs(
                    &conn,
                    0,
                    2 * DAY_MS,
                    &json!({"project_id":[projects[0]]}),
                    false,
                )
            });
            assert!(
                plan.iter()
                    .any(|line| line.contains("SEARCH c USING PRIMARY KEY")
                        && line.contains("day>? AND day<?")),
                "expected a primary-key day-range seek: {plan:?}"
            );
            assert!(
                !plan
                    .iter()
                    .any(|line| line.contains("TEMP B-TREE FOR ORDER BY")),
                "the filtered owners should not be sorted before lookup: {plan:?}"
            );
        }
        reconcile(&conn, all_hours, json!({}), json!({}));
        let reply = runs(&conn, 0, 3 * DAY_MS, &json!({}), true);
        let totals = &reply["totals"];
        assert_eq!(array(&reply["rows"]).len(), 8);
        for row in array(&reply["rows"]) {
            assert_eq!(row["ended_at_ms"], 2);
            assert_eq!(
                row["range"]["calls"], 2,
                "both calls follow the recorded end"
            );
        }
        assert_eq!(totals["covered_by_plan_calls"], 16);
        assert!(nanos(&totals["unspread_fees"]) > 0);

        for (i, names) in [agents, projects, workspaces, workloads]
            .into_iter()
            .enumerate()
        {
            let dimension = ["alfonso", "project_id", "workspace", "workload"][i];
            reconcile(
                &conn,
                Window::utc_hours(0, 2 * DAY_MS),
                if i == 3 {
                    json!({"work":[{"workload":names[0]}]})
                } else {
                    json!({dimension:[names[0]]})
                },
                json!({dimension:[names[0]]}),
            );
        }
        // Explore expands requests to calendar boundaries. Use exact UTC hours
        // or local day boundaries so Runs compares the same instants.
        for (timezone, local_midnight) in [
            ("Asia/Kolkata", DAY_MS - 11 * HOUR_MS / 2),
            ("Australia/Eucla", DAY_MS - 35 * HOUR_MS / 4),
        ] {
            reconcile(
                &conn,
                Window {
                    from: local_midnight,
                    to: local_midnight + DAY_MS,
                    grain: "day",
                    timezone,
                },
                json!({"project_id":[projects[0]]}),
                json!({"project_id":[projects[0]]}),
            );
        }
        for _ in 0..8 {
            let from = i64::try_from(next(24)).unwrap() * HOUR_MS;
            let to = DAY_MS + (1 + i64::try_from(next(24)).unwrap()) * HOUR_MS;
            let mut v2 = json!({});
            let mut report = json!({});
            let dimensions = [
                ("alfonso", agents),
                ("project_id", projects),
                ("workspace", workspaces),
                ("workload", workloads),
            ];
            let first = usize::try_from(next(4)).unwrap();
            let mut selected = 0;
            for (dimension, names) in dimensions.into_iter().cycle().skip(first).take(4) {
                let pick = next(6);
                let values = match pick {
                    0..=1 => vec![Some(names[usize::try_from(pick).unwrap()])],
                    2 => vec![Some(names[0]), Some(names[1])],
                    _ => continue,
                };
                report[dimension] = json!(values);
                if dimension == "workload" {
                    v2["work"] = json!(values
                        .iter()
                        .map(|name| json!({"workload":name}))
                        .collect::<Vec<_>>());
                } else {
                    v2[dimension] = json!(values);
                }
                selected += 1;
                // Explore accepts at most two attribution dimensions in one request.
                if selected == 2 {
                    break;
                }
            }
            reconcile(&conn, Window::utc_hours(from, to), v2, report);
        }
    }
}

#[test]
fn runs_v2_reconcile_divergent_job_and_call_attribution() {
    let mut conn = conn();
    rate(&conn, "A", 1_000_000_000);
    publish_facts(
        &mut conn,
        Publisher::Prefrontal,
        vec![
            run_fact("run", "A", "job"),
            job_fact("job", "B"),
            json!({"fact_id":"flow","subject":{"kind":"flow","flow_id":"flow"},"project_id":"A",
            "workload":"mason","effective_from_ms":0,"recorded_at_ms":1}),
        ],
    );
    for (name, run, flow, units, cost) in [
        ("run", Some("run"), None, 4, 17),
        ("flow", None, Some("flow"), 2, 13),
    ] {
        Usage {
            name,
            at: 5,
            producer: "broca",
            runner: Some("broca"),
            run,
            flow,
            units,
            cost: Some(cost),
            plan: false,
        }
        .record(&mut conn);
    }
    project(&mut conn);
    summaries(&mut conn);
    drain_atoms(&conn);
    drain(&mut conn);

    let project_a = json!({"project_id":["A"]});
    let project_b = json!({"project_id":["B"]});
    let a = runs(&conn, 0, HOUR_MS, &project_a, true);
    let b = runs(&conn, 0, HOUR_MS, &project_b, true);
    for (reply, executions, cost, list, reason) in [
        (&a, 0, 13, 4_000, Some("not_a_run")),
        (&b, 1, 17, 8_000, None),
    ] {
        assert_eq!(reply["totals"]["executions"], executions);
        assert_eq!(
            reply["totals"]["cost"],
            json!([{"currency":"USD","nanos":cost}])
        );
        let sum = Sum::from_runs(reply);
        assert_eq!((sum.calls, sum.list, sum.deduced), (1, list, cost));
        assert_eq!(
            reply["totals"]["earlier_calls"][0]["reason"].as_str(),
            reason
        );
    }
    assert_eq!(b["rows"][0]["project_id"], "B");
    let hour = Window::utc_hours(0, HOUR_MS);
    let a = Sum::from_explore(hour.explore(&conn, &project_a));
    let b = Sum::from_explore(hour.explore(&conn, &project_b));
    assert_eq!(
        (a.calls, a.list, a.deduced, a.cost["USD"]),
        (2, 12_000, 30, 30)
    );
    assert_eq!((b.calls, b.list, b.deduced), (0, 0, 0));
}

#[test]
fn runs_v2_reconcile_hidden_unmanaged_totals_and_exact_classification() {
    let mut conn = conn();
    rate(&conn, "A", 1_000_000_000);
    for harness in HARNESSES {
        Usage {
            name: harness,
            at: 1,
            producer: harness,
            runner: None,
            run: None,
            flow: None,
            units: 4,
            cost: Some(7),
            plan: false,
        }
        .record(&mut conn);
    }
    for (name, producer, runner, run, flow, units, cost) in [
        ("pending", "pi", None, None, None, 8, None),
        (
            "old-thalamus",
            "pi",
            Some("thalamus"),
            None,
            None,
            4,
            Some(17),
        ),
        (
            "run",
            "broca",
            Some("broca"),
            Some("run"),
            None,
            4,
            Some(19),
        ),
        (
            "flow",
            "system-one",
            Some("broca"),
            None,
            Some("batch"),
            4,
            Some(13),
        ),
        ("summary", "magic-context", None, None, None, 4, Some(13)),
        ("embedding", "plexus", None, None, None, 4, Some(13)),
        ("media", "colliculus", None, None, None, 4, Some(13)),
    ] {
        Usage {
            name,
            producer,
            runner,
            run,
            flow,
            at: 2,
            units,
            cost,
            plan: false,
        }
        .record(&mut conn);
    }
    project(&mut conn);
    summaries(&mut conn);
    drain_atoms(&conn);
    drain(&mut conn);

    let shown = runs(&conn, 0, HOUR_MS, &json!({}), true);
    let hidden = runs(&conn, 0, HOUR_MS, &json!({}), false);
    assert!(hidden["totals"].get("unmanaged").is_none());
    let harnesses: Vec<_> = array(&shown["totals"]["unmanaged"])
        .iter()
        .map(|group| group["harness"].as_str().unwrap())
        .collect();
    assert_eq!(harnesses, HARNESSES);
    let earlier = array(&hidden["totals"]["earlier_calls"]);
    assert_eq!(earlier.len(), 2);
    assert_eq!(earlier[0]["reason"], "not_a_run");
    assert_eq!(earlier[0]["calls"], 4);
    assert_eq!(earlier[1]["reason"], "recorded_before_run_data");
    assert_eq!(earlier[1]["calls"], 1);
    assert_eq!(
        shown["totals"]["earlier_calls"],
        hidden["totals"]["earlier_calls"]
    );
    for (reply, calls, tokens, cost, list, pending) in [
        (&shown, 16, 68, 151, 136_000, 2),
        (&hidden, 6, 24, 88, 48_000, 0),
    ] {
        let totals = &reply["totals"];
        assert_eq!(totals["executions"], 1);
        assert_eq!(totals["unknown"], 1);
        assert_eq!(totals["running"], 0);
        assert_eq!(totals["pending_measurements"], pending);
        assert_eq!(totals["unpriced_measurements"], 0);
        assert_eq!(totals["covered_by_plan_calls"], 0);
        assert_eq!(
            totals["deduced_coverage"],
            json!({"calls":calls,"valued_calls":calls})
        );
        assert!(totals["unspread_fees"].is_null());
        let sum = Sum::from_runs(reply);
        assert_eq!(
            (
                sum.calls,
                sum.tokens["input"],
                sum.cost["USD"],
                sum.list,
                sum.deduced
            ),
            (calls, tokens, cost, list, cost)
        );
    }
    let report = Sum::from_explore(Window::utc_hours(0, HOUR_MS).explore(&conn, &json!({})));
    assert_eq!(
        (
            report.calls,
            report.cost["USD"],
            report.list,
            report.deduced
        ),
        (16, 151, 136_000, 151)
    );
}

#[test]
fn runs_v2_valuation_and_days_are_current_before_spend_summaries() {
    let mut conn = conn();
    rate(&conn, "A", 1_000_000_000);
    Usage {
        name: "run",
        at: 5,
        producer: "broca",
        runner: Some("broca"),
        run: Some("run"),
        flow: None,
        units: 4,
        cost: Some(17),
        plan: false,
    }
    .record(&mut conn);
    project(&mut conn);
    drain(&mut conn);
    let readiness = |conn: &Connection| {
        let mut valuer =
            crate::report::hourly::valuation::execution::Valuer::new(conn, NOW).unwrap();
        let hours = valuer.ready_hours(0, DAY_MS).unwrap();
        let days = valuer.ready_days(0, DAY_MS, &hours).unwrap();
        (hours, days)
    };
    assert_eq!(readiness(&conn), (BTreeSet::new(), BTreeSet::new()));
    let exact = runs(&conn, 0, DAY_MS, &json!({}), false);

    drain_atoms(&conn);
    drain(&mut conn);
    assert_eq!(readiness(&conn), (BTreeSet::from([0]), BTreeSet::from([0])));
    assert_eq!(runs(&conn, 0, DAY_MS, &json!({}), false), exact);
    assert!(conn
        .query_row(
            "SELECT EXISTS(SELECT 1 FROM summary_dirty_hour)",
            [],
            |row| row.get::<_, bool>(0)
        )
        .unwrap());

    rate(&conn, "A", 2_000_000_000);
    assert_eq!(readiness(&conn), (BTreeSet::new(), BTreeSet::new()));
    let revalued = runs(&conn, 0, DAY_MS, &json!({}), false);
    let list_value = |reply: &Value| nanos(&reply["rows"][0]["range"]["list_value"]);
    assert_eq!(list_value(&revalued), 2 * list_value(&exact));
    assert!(list_value(&revalued) > 0);
    drain(&mut conn);
    assert_eq!(readiness(&conn), (BTreeSet::from([0]), BTreeSet::from([0])));
    assert_eq!(runs(&conn, 0, DAY_MS, &json!({}), false), revalued);
}

#[test]
fn runs_v2_daily_rollup_moves_charge_after_regrouping() {
    let mut conn = conn();
    rate(&conn, "A", 1_000_000_000);
    let mut initial = run_fact("run", "A", "job");
    initial.as_object_mut().unwrap().remove("job");
    publish_facts(
        &mut conn,
        Publisher::Prefrontal,
        vec![initial, job_fact("job", "B")],
    );
    Usage {
        name: "run",
        at: 5,
        producer: "broca",
        runner: Some("broca"),
        run: Some("run"),
        flow: None,
        units: 4,
        cost: Some(17),
        plan: false,
    }
    .record(&mut conn);
    project(&mut conn);
    summaries(&mut conn);
    drain_atoms(&conn);
    drain(&mut conn);
    let count = |conn: &Connection, kind: &str, id: &str| {
        conn.query_row(
            "SELECT count(*) FROM execution_local_id k
             CROSS JOIN valuation_run_day c ON c.owner_id=k.local_id
             WHERE (k.kind,k.name)=(?1,?2) AND c.day=0",
            params![kind, id],
            |row| row.get::<_, i64>(0),
        )
        .unwrap()
    };
    assert_eq!(count(&conn, "broca", "run"), 1);
    assert_eq!(count(&conn, "worker", "job"), 0);
    let stamp = read::totals_cache_stamp(&conn, StatusSnapshot::default(), NOW).unwrap();

    let mut moved = run_fact("run", "A", "job");
    moved["fact_id"] = json!("moved");
    moved["supersedes"] = json!("fact-run");
    moved["recorded_at_ms"] = json!(2);
    publish_facts(&mut conn, Publisher::Prefrontal, vec![moved]);
    project(&mut conn);
    assert_ne!(
        stamp,
        read::totals_cache_stamp(&conn, StatusSnapshot::default(), NOW).unwrap()
    );
    let plan = json!({"project_id":["B"]});
    let moved_before_rebuild = runs(&conn, 0, DAY_MS, &plan, false);
    assert_eq!(
        moved_before_rebuild["totals"]["cost"],
        json!([{"currency":"USD","nanos":17}])
    );
    assert_eq!(moved_before_rebuild["rows"][0]["range"]["calls"], 1);
    assert_eq!(
        count(&conn, "broca", "run"),
        1,
        "the old day row is still on disk"
    );

    summaries(&mut conn);
    drain(&mut conn);
    assert_eq!(count(&conn, "broca", "run"), 0);
    assert_eq!(count(&conn, "worker", "job"), 1);
    assert_eq!(runs(&conn, 0, DAY_MS, &plan, false), moved_before_rebuild);
}
