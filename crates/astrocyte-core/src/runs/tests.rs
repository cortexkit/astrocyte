use super::*;
use crate::{ingest, report::SummaryMaintenance, test_support::conn};
use serde_json::{json, Value};

fn record(c: &mut Connection, i: u32, state: &str, time: Option<i64>) -> String {
    let producer = match i % 5 {
        0 => "broca",
        1 => "goose",
        2 => "codex",
        _ => "opencode",
    };
    let mut request:ingest::EventRecordRequest=serde_json::from_value(json!({
        "producer":producer,"producer_ref":format!("synthetic-{i}"),
        "session":if producer=="broca"&&i.is_multiple_of(10) {None}else{Some(if producer=="broca"{format!("broca-label-{}",i%3)}else if producer=="goose"{format!("ses_synthetic_goose_{i}")}else{format!("ses_synthetic_{}",i%7)})},
        "run_ref":if producer=="broca" {Some(format!("run-sid-Synthetic{}",i%3))}else{None},
        "provider":if i.is_multiple_of(2){"provider-a"}else{"provider-b"},"model":format!("model-{}",i%3),
        "occurred_at_ms":time,"charge_basis":if state=="covered"{"subscription_included"}else{"metered_api"},
        "measurements":(["input","output","reasoning","cache_read","cache_write"].into_iter().filter(|r|*r!="output"||!i.is_multiple_of(4)).map(|role|json!({"role":role,"unit":"token","kind":"billed","source":"fixture","quantity_units":i64::from(i%13),"quantity_exponent":0})).collect::<Vec<_>>())
    })).unwrap();
    if producer == "broca" && i.is_multiple_of(15) {
        request.run_ref = None;
        request.flow_ref = Some("flow-synthetic".into());
        request.work_class = Some("synthetic-batch".into());
    }
    let id = ingest::record_event(c, &request, 1).unwrap().event_id;
    if state != "pending" {
        charge(
            c,
            &id,
            state,
            1,
            None,
            if i.is_multiple_of(2) { "EUR" } else { "USD" },
        );
    }
    id
}
pub(crate) fn charge(
    c: &mut Connection,
    id: &str,
    state: &str,
    generation: i64,
    amount: Option<i64>,
    currency: &str,
) {
    let tx = c.transaction().unwrap();
    let currency = if state == "unpriced" {
        None
    } else {
        Some(currency)
    };
    tx.execute(
        "UPDATE usage_event SET pricing_generation=?2,currency=?3 WHERE event_id=?1",
        params![id, generation, currency],
    )
    .unwrap();
    let mut stmt=tx.prepare("SELECT m.role,m.unit,(SELECT h.charge_key FROM priced_charge h WHERE h.event_key=m.event_key AND h.role=m.role AND h.unit=m.unit AND NOT EXISTS(SELECT 1 FROM priced_charge child WHERE child.supersedes=h.charge_key)) FROM measurement m JOIN usage_event e USING(event_key) WHERE e.event_id=?1").unwrap();
    let roles = stmt
        .query_map([id], |r| {
            Ok((
                r.get::<_, String>(0)?,
                r.get::<_, String>(1)?,
                r.get::<_, Option<i64>>(2)?,
            ))
        })
        .unwrap()
        .collect::<Result<Vec<_>, _>>()
        .unwrap();
    drop(stmt);
    for (role, unit, predecessor) in roles {
        let priced = state == "priced";
        tx.execute("INSERT INTO priced_charge(event_key,role,unit,pricing_generation,outcome,charge_basis,basis_covered,currency,charge_nanos,unpriced_reason,rate_units,rate_exponent,floor_state,catalog_source,resolved_at_ms,catalog_entry,origin,recorded_at_ms,supersedes) VALUES((SELECT event_key FROM usage_event WHERE event_id=?1),?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,?12,?17,?13,?14,?15,'pricing_pass',1,?16)",params![id,role,unit,generation,state,if state=="covered"{"subscription_included"}else{"metered_api"},i64::from(state=="covered"),currency,if priced{Some(amount.unwrap_or(17))}else if state=="covered"{Some(0)}else{None},if state=="unpriced"{Some("no_rate")}else{None},if priced{Some(1)}else{None},if priced{Some(9)}else{None},if priced{Some("fixture")}else{None},if priced{Some(1)}else{None},if priced{Some("{}")}else{None},predecessor,if priced{Some("none")}else{None}]).unwrap();
    }
    tx.commit().unwrap();
}

fn observed_record(c: &mut Connection, time: i64) {
    let request = serde_json::from_value(json!({
        "producer":"opencode","producer_ref":"readings","session":"observed-session",
        "provider":"provider-a","model":"model-observed","occurred_at_ms":time,
        "charge_basis":"metered_api","measurements":[
            {"role":"duration","unit":"second","kind":"observed","source":"fixture","quantity_units":0,"quantity_exponent":0},
            {"role":"credits","unit":"credit","kind":"observed","source":"fixture","quantity_units":12,"quantity_exponent":0}
        ]
    })).unwrap();
    ingest::record_event(c, &request, 1).unwrap();
}

/// The run totals of the hour starting at `hour * HOUR_MS`, reduced from the
/// ledger.
fn reduced(c: &Connection, hour: i64) -> Cells {
    let (from, to) = (hour * HOUR_MS, (hour + 1) * HOUR_MS);
    let mut cells = Cells::new();
    observe(
        c,
        &format!("occurred_at_ms>={from} AND occurred_at_ms<{to}"),
        &mut cells,
    )
    .unwrap();
    cells
}

/// The one cell an hour holds.
fn only(cells: Cells) -> Cell {
    assert_eq!(cells.len(), 1, "{cells:?}");
    cells.into_values().next().unwrap()
}

/// OpenCode's own summary of a chat is spending of the session, so its tokens
/// and cost count. It is no step of the chat.
#[test]
fn a_compaction_adds_cost_to_its_session_but_no_step() {
    let mut conn = conn();
    let compaction = crate::opencode_compaction::reference("msg_summary");
    for (at, reference, input, model) in [
        (1, "msg_reply", 10, "model"),
        (2, compaction.as_str(), 500, "model"),
        // The only call of its hour, and it names no model.
        (HOUR_MS + 1, "compaction:msg_failed", 700, ""),
    ] {
        let request = serde_json::from_value(json!({
            "producer":"opencode","producer_ref":reference,
            "session":"chat","occurred_at_ms":at,
            "provider":(!model.is_empty()).then_some("provider"),
            "model":(!model.is_empty()).then_some(model),
            "charge_basis":"metered_api","measurements":[
                {"role":"input","unit":"token","kind":"billed","source":"fixture","quantity_units":input,"quantity_exponent":0}
            ]
        }))
        .unwrap();
        ingest::record_event(&mut conn, &request, 1).unwrap();
    }
    let hours = [0, 1].map(|hour| reduced(&conn, hour));
    let figures = hours.clone().map(|cells| {
        let cell = only(cells);
        (
            cell.steps,
            cell.last,
            cell.totals.tokens.input,
            cell.totals.cost.pending_measurements,
        )
    });
    assert_eq!(
        figures,
        [(1, 2, Some(510), 2), (0, HOUR_MS + 1, Some(700), 1)]
    );
    fill(&mut conn);
    assert_eq!([0, 1].map(|hour| stored(&conn, 0, hour).unwrap()), hours);
}

#[test]
fn runs_observed_only_readings_are_unpriced_not_pending_or_free() {
    let mut c = conn();
    observed_record(&mut c, 1);
    let expected = Cost {
        unpriced_measurements: 2,
        unpriced_by_reason: BTreeMap::from([("observed_only".into(), 2)]),
        ..Cost::default()
    };
    let cells = reduced(&c, 0);
    assert_eq!(only(cells.clone()).totals.cost, expected);
    fill(&mut c);
    assert_eq!(stored(&c, 0, 0).unwrap(), cells);
    let key = c
        .query_row("SELECT event_key FROM usage_event", [], |r| r.get(0))
        .unwrap();
    let items = detail_items(&c, &[key]).unwrap();
    assert_eq!(items[0].measurements.len(), 2);
    for m in &items[0].measurements {
        assert_eq!(m.state, "unpriced");
        assert_eq!(m.reason.as_deref(), Some("observed_only"));
        assert_eq!(m.amount_nanos, None);
    }
}
fn fill(c: &mut Connection) {
    let mut maintenance = SummaryMaintenance::default();
    c.execute(
        "UPDATE summary_audit_state SET next_due_ms=9223372036854775807",
        [],
    )
    .unwrap();
    for _ in 0..10000 {
        let dirty: i64 = c
            .query_row("SELECT count(*) FROM summary_dirty_hour", [], |r| r.get(0))
            .unwrap();
        if dirty == 0 {
            return;
        }
        let tx = c.transaction().unwrap();
        let ready = maintenance.read_chunk(&tx, 1).unwrap();
        tx.commit().unwrap();
        if ready {
            let tx = c.transaction().unwrap();
            assert!(!maintenance.publish(&tx, 1).unwrap().deferred);
            tx.commit().unwrap();
        }
    }
    panic!("bounded summary rebuild did not drain");
}

// Independent oracle: query each event's raw role sums and current charge rows,
// then add ordinary integers. It never reads stored summaries or calls the reducer.
#[derive(Debug, Default, PartialEq, Eq)]
struct Figures {
    steps: u64,
    tokens: BTreeMap<String, u64>,
    priced: BTreeMap<String, i64>,
    covered: u64,
    unpriced: u64,
    pending: u64,
    reasons: BTreeMap<String, u64>,
}
impl Figures {
    fn add(&mut self, other: &Self) {
        self.steps += other.steps;
        for (k, v) in &other.tokens {
            *self.tokens.entry(k.clone()).or_default() += v;
        }
        for (k, v) in &other.priced {
            *self.priced.entry(k.clone()).or_default() += v;
        }
        self.covered += other.covered;
        self.unpriced += other.unpriced;
        self.pending += other.pending;
        for (k, v) in &other.reasons {
            *self.reasons.entry(k.clone()).or_default() += v;
        }
    }
    fn of(cell: &Cell) -> Self {
        let sums = &cell.totals.tokens;
        let cost = &cell.totals.cost;
        Self {
            steps: cell.steps,
            tokens: [
                ("input", sums.input),
                ("output", sums.output),
                ("reasoning", sums.reasoning),
                ("cache_read", sums.cache_read),
                ("cache_write", sums.cache_write),
            ]
            .into_iter()
            .filter_map(|(role, sum)| Some((role.to_string(), u64::try_from(sum?).unwrap())))
            .collect(),
            priced: cost.priced.clone(),
            covered: cost.covered_measurements,
            unpriced: cost.unpriced_measurements,
            pending: cost.pending_measurements,
            reasons: cost.unpriced_by_reason.clone(),
        }
    }
}

fn oracle(c: &Connection, hour: i64) -> BTreeMap<CellKey, (i64, i64, Figures)> {
    let mut groups: BTreeMap<CellKey, (i64, i64, Figures)> = BTreeMap::new();
    let mut stmt=c.prepare("SELECT event_key,producer,session,run_ref,flow_ref,provider,model,occurred_at_ms FROM usage_event WHERE occurred_at_ms>=?1 AND occurred_at_ms<?2").unwrap();
    let mut rows = stmt
        .query(params![hour * HOUR_MS, (hour + 1) * HOUR_MS])
        .unwrap();
    while let Some(r) = rows.next().unwrap() {
        let id: i64 = r.get(0).unwrap();
        let producer: String = r.get(1).unwrap();
        let key = if producer == "broca" {
            if let Some(run_id) = r.get::<_, Option<String>>(3).unwrap() {
                RunKey::Run {
                    harness: producer,
                    run_id,
                }
            } else {
                RunKey::Flow {
                    harness: producer,
                    flow_id: r.get::<_, Option<String>>(4).unwrap().unwrap(),
                }
            }
        } else {
            RunKey::Session {
                harness: producer,
                session: r.get::<_, Option<String>>(2).unwrap().unwrap(),
            }
        };
        let time: i64 = r.get(7).unwrap();
        let mut f = Figures {
            steps: 1,
            ..Figures::default()
        };
        let mut s=c.prepare("SELECT role,SUM(quantity_units) FROM measurement WHERE event_key=?1 AND quantity_exponent=0 AND (unit='token' OR unit GLOB 'token_cache_*') GROUP BY role").unwrap();
        for pair in s
            .query_map([id], |r| {
                Ok((r.get::<_, String>(0)?, read_sql_integer::<u64>(r, 1)?))
            })
            .unwrap()
        {
            let (k, v) = pair.unwrap();
            f.tokens.insert(k, v);
        }
        let reasoning = f.tokens.get("reasoning").copied().unwrap_or(0);
        if let Some(output) = f.tokens.get_mut("output") {
            *output += reasoning;
        }
        let mut s=c.prepare("SELECT h.outcome,h.currency,h.charge_nanos,h.unpriced_reason,m.kind FROM measurement m LEFT JOIN priced_charge h ON h.event_key=m.event_key AND h.role=m.role AND h.unit=m.unit AND NOT EXISTS(SELECT 1 FROM priced_charge x WHERE x.supersedes=h.charge_key) WHERE m.event_key=?1").unwrap();
        let mut charges = s.query([id]).unwrap();
        while let Some(r) = charges.next().unwrap() {
            if r.get::<_, String>(4).unwrap() == "observed" {
                f.unpriced += 1;
                *f.reasons.entry("observed_only".into()).or_default() += 1;
                continue;
            }
            match r.get::<_, Option<String>>(0).unwrap().as_deref() {
                Some("priced") => {
                    *f.priced.entry(r.get(1).unwrap()).or_default() += r.get::<_, i64>(2).unwrap()
                }
                Some("covered") => f.covered += 1,
                Some("unpriced") => {
                    f.unpriced += 1;
                    *f.reasons.entry(r.get(3).unwrap()).or_default() += 1;
                }
                None => f.pending += 1,
                _ => panic!("unknown fixture state"),
            }
        }
        let group = groups
            .entry((key, r.get(5).unwrap(), r.get(6).unwrap()))
            .or_insert_with(|| (time, time, Figures::default()));
        group.0 = group.0.min(time);
        group.1 = group.1.max(time);
        group.2.add(&f);
    }
    groups
}

#[test]
fn runs_random_hours_hold_what_the_ledger_says() {
    let mut c = conn();
    observed_record(&mut c, 1);
    let mut random = 1234567_u64;
    for i in 0..240 {
        random = random.wrapping_mul(6364136223846793005).wrapping_add(1);
        let state =
            ["priced", "covered", "unpriced", "pending"][usize::try_from(random % 4).unwrap()];
        record(
            &mut c,
            i,
            state,
            Some(i64::try_from(random % 20_000_000).unwrap() - 2 * HOUR_MS),
        );
    }
    fill(&mut c);
    for hour in -2..4 {
        let expected = oracle(&c, hour);
        assert!(!expected.is_empty());
        for cells in [reduced(&c, hour), stored(&c, 0, hour).unwrap()] {
            let figures: BTreeMap<_, _> = cells
                .into_iter()
                .map(|(key, cell)| (key, (cell.first, cell.last, Figures::of(&cell))))
                .collect();
            assert_eq!(figures, expected, "hour {hour}");
        }
    }
}

#[test]
fn runs_reprice_and_audit_restore_current_money() {
    let mut c = conn();
    let id = record(&mut c, 7, "priced", Some(1));
    record(&mut c, 2, "covered", Some(2));
    record(&mut c, 9, "unpriced", Some(3));
    fill(&mut c);
    let cost = |c: &Connection| {
        let mut total = Cost::default();
        for cell in stored(c, 0, 0).unwrap().values() {
            total.merge(&cell.totals.cost).unwrap();
        }
        total
    };
    let before = cost(&c);
    assert_eq!(before.priced["USD"], 85);
    assert_eq!(before.covered_measurements, 5);
    assert_eq!(before.unpriced_measurements, 5);
    charge(&mut c, &id, "priced", 2, Some(31), "USD");
    fill(&mut c);
    assert_eq!(cost(&c).priced["USD"], 155);
    c.execute("UPDATE summary_run_cell SET steps=steps+1", [])
        .unwrap();
    c.execute(
        "UPDATE summary_audit_state SET next_due_ms=0,after_kind=NULL,after_hour=NULL",
        [],
    )
    .unwrap();
    let mut maintenance = SummaryMaintenance::default();
    let mut mismatch = false;
    for _ in 0..100 {
        let tx = c.transaction().unwrap();
        let ready = maintenance.read_chunk(&tx, 1).unwrap();
        tx.commit().unwrap();
        if ready {
            let tx = c.transaction().unwrap();
            let out = maintenance.publish(&tx, 1).unwrap();
            mismatch |= out.mismatch;
            tx.commit().unwrap();
            if mismatch {
                break;
            }
        }
    }
    assert!(mismatch);
    fill(&mut c);
    assert_eq!(stored(&c, 0, 0).unwrap(), reduced(&c, 0));
}

fn plan(c: &Connection, sql: &str) -> String {
    let mut statement = c.prepare(&format!("EXPLAIN QUERY PLAN {sql}")).unwrap();
    for parameter in 1..=statement.parameter_count() {
        statement
            .raw_bind_parameter(parameter, rusqlite::types::Null)
            .unwrap();
    }
    let mut rows = statement.raw_query();
    let mut text = String::new();
    while let Some(row) = rows.next().unwrap() {
        text.push_str(&row.get::<_, String>(3).unwrap());
        text.push('\n');
    }
    text
}
#[test]
fn runs_query_plans_seek_the_selected_events_and_their_measurements() {
    let c = conn();
    for (selected, index) in [
        (
            "SELECT * FROM usage_event INDEXED BY usage_event_summary_time WHERE occurred_at_ms>=0 AND occurred_at_ms<3600000",
            "usage_event_summary_time",
        ),
        (
            "SELECT * FROM usage_event WHERE event_key IN (SELECT value FROM json_each(?1))",
            "INTEGER PRIMARY KEY",
        ),
    ] {
        let p = plan(&c, &base_sql(selected));
        assert!(p.contains(index), "{p}");
        assert!(p.contains("SEARCH usage_event"), "{p}");
        assert!(!p.contains("SCAN usage_event"), "{p}");
        assert!(!p.contains("SCAN m"), "{p}");
    }
}

fn edge(
    c: &mut Connection,
    reference: &str,
    session: &str,
    time: Option<i64>,
    quantities: Vec<Value>,
) {
    let request=serde_json::from_value(json!({"producer":"opencode","producer_ref":reference,"session":session,"occurred_at_ms":time,"charge_basis":"metered_api","measurements":quantities})).unwrap();
    ingest::record_event(c, &request, 1).unwrap();
}
fn quantity(role: &str, units: i64, exponent: i32) -> Value {
    json!({"role":role,"unit":"token","kind":"billed","source":"fixture","quantity_units":units,"quantity_exponent":exponent})
}
#[test]
fn runs_decimal_quantities_preserve_whole_tokens_and_do_not_round_fractions() {
    let mut c = conn();
    edge(
        &mut c,
        "decimal",
        "ses_decimal",
        Some(1),
        vec![
            quantity("input", 100, -1),
            quantity("output", 1, -1),
            quantity("reasoning", 2, 0),
        ],
    );
    let cells = reduced(&c, 0);
    let totals = only(cells.clone()).totals;
    assert_eq!(totals.tokens.input, Some(10));
    assert_eq!(totals.tokens.output, None);
    assert_eq!(totals.tokens.reasoning, Some(2));
    assert_eq!(totals.cost.pending_measurements, 3);
    fill(&mut c);
    assert_eq!(stored(&c, 0, 0).unwrap(), cells);
    let key = c
        .query_row("SELECT event_key FROM usage_event", [], |r| r.get(0))
        .unwrap();
    assert!(detail_items(&c, &[key]).unwrap()[0]
        .measurements
        .iter()
        .any(|m| m.role == "output"
            && m.quantity
                == Some(Quantity {
                    units: 1,
                    exponent: -1
                })));
}
#[test]
fn runs_wide_counts_do_not_abort_shared_summary_publication() {
    let mut c = conn();
    for i in 0..2 {
        edge(
            &mut c,
            &format!("wide-{i}"),
            "ses_wide",
            Some(1),
            vec![quantity("input", i64::MAX, 0)],
        );
    }
    fill(&mut c);
    assert_eq!(
        only(stored(&c, 0, 0).unwrap()).totals.tokens.input,
        Some(u128::from(u64::MAX - 1))
    );
    let representation: String = c
        .query_row("SELECT typeof(input) FROM summary_run_cell", [], |r| {
            r.get(0)
        })
        .unwrap();
    assert_eq!(representation, "text");
}
#[test]
fn runs_migration_34_requeues_existing_clean_hours_before_reuse() {
    let mut c = Connection::open_in_memory().unwrap();
    crate::store::initialize_connection(&c).unwrap();
    for migration in &crate::store::MIGRATIONS[..33] {
        c.execute_batch(migration.statements).unwrap();
    }
    // Seed the dated session and its quantity at schema 33, before the runs migration.
    c.execute_batch(
        "INSERT INTO usage_event(event_id,producer,producer_ref,session,occurred_at_ms,recorded_at_ms,charge_basis)
         VALUES('old','opencode','old','ses_old',1,1,'metered_api');
         INSERT INTO measurement(event_key,role,unit,kind,source,quantity_units,quantity_exponent)
         VALUES((SELECT event_key FROM usage_event WHERE event_id='old'),'input','token','billed','fixture',12,0);",
    ).unwrap();
    c.execute_batch("UPDATE summary_hour SET built_revision=revision,format_version=1; DELETE FROM summary_dirty_hour;").unwrap();
    c.execute_batch(crate::store::MIGRATIONS[33].statements)
        .unwrap();
    let dirty: i64 = c
        .query_row("SELECT count(*) FROM summary_dirty_hour", [], |r| r.get(0))
        .unwrap();
    assert!(dirty > 0);
    // The current reducer needs the current schema. Check the v34
    // dirty marker before later migrations can requeue hours themselves.
    for migration in &crate::store::MIGRATIONS[34..] {
        c.execute_batch(migration.statements).unwrap();
    }
    let cells = reduced(&c, 0);
    assert_eq!(only(cells.clone()).totals.tokens.input, Some(12));
    fill(&mut c);
    assert_eq!(stored(&c, 0, 0).unwrap(), cells);
}

#[test]
fn ledger_regression_legacy_broca_inclusive_output_is_counted_once() {
    let mut conn = Connection::open_in_memory().unwrap();
    crate::store::initialize_connection(&conn).unwrap();
    let (previous, migration) = crate::store::migration_parts(63);
    for step in previous {
        conn.execute_batch(step.statements).unwrap();
    }
    crate::test_support::add_scope_schema_for_historical_summary(&conn);
    crate::test_support::add_pricing_schema_for_historical_report(&conn);
    let event = serde_json::from_value(json!({"producer":"broca","producer_ref":"legacy-output","run_ref":"old-run","provider":"anthropic","model":"model","occurred_at_ms":1,"charge_basis":"unknown","measurements":[
        {"role":"output","unit":"token","kind":"billed","source":"usage.output_tokens","quantity_units":100,"quantity_exponent":0},
        {"role":"reasoning","unit":"token","kind":"billed","source":"usage.reasoning_tokens","quantity_units":30,"quantity_exponent":0}
    ]})).unwrap();
    ingest::record_event(&mut conn, &event, 1).unwrap();
    record(&mut conn, 3, "priced", Some(HOUR_MS + 1));
    fill(&mut conn);
    // Emulate the old reducer's cached run token total.
    conn.execute(
        "UPDATE summary_run_cell SET output='130' WHERE hour_number=0",
        [],
    )
    .unwrap();
    let state = |conn: &Connection| {
        conn.prepare("SELECT s.hour_number,s.revision,s.built_revision,s.format_version,v.revision,a.summary_revision,a.valuation_revision FROM summary_hour s JOIN valuation_hour v USING(kind,hour_number) JOIN attribution_hour a USING(kind,hour_number) ORDER BY s.hour_number").unwrap()
            .query_map([], |row| Ok((row.get::<_,i64>(0)?,row.get::<_,i64>(1)?,row.get::<_,i64>(2)?,row.get::<_,i64>(3)?,row.get::<_,i64>(4)?,row.get::<_,Option<i64>>(5)?,row.get::<_,Option<i64>>(6)?))).unwrap().collect::<rusqlite::Result<Vec<_>>>().unwrap()
    };
    conn.execute("UPDATE valuation_hour SET state='built'", [])
        .unwrap();
    conn.execute(
        "UPDATE attribution_hour SET summary_revision=1,valuation_revision=1",
        [],
    )
    .unwrap();
    let before = state(&conn);
    conn.execute_batch(migration.statements).unwrap();
    let dirty = state(&conn);
    assert_eq!(dirty[1], before[1]);
    assert_eq!(
        dirty[0],
        (
            0,
            before[0].1 + 1,
            before[0].2,
            6,
            before[0].4 + 1,
            None,
            None
        )
    );
    assert_eq!(
        conn.query_row("SELECT hour_number FROM summary_dirty_hour", [], |row| row
            .get::<_, i64>(
            0
        ))
        .unwrap(),
        0
    );
    for built in [false, true] {
        if built {
            fill(&mut conn);
            let rebuilt = state(&conn);
            assert_eq!(rebuilt[1], before[1]);
            assert_eq!(rebuilt[0].1, rebuilt[0].2);
            let tokens = only(stored(&conn, 0, 0).unwrap()).totals.tokens;
            assert_eq!(tokens.output, Some(100));
            assert_eq!(tokens.reasoning, Some(30));
        }
        let request = crate::report::ReportRequest {
            from_ms: Some(0),
            to_ms: Some(HOUR_MS),
            grain: "hour".into(),
            timezone: "UTC".into(),
            ..Default::default()
        };
        let report = serde_json::to_value(
            crate::report::spend_report(&conn, &request, 2 * HOUR_MS).unwrap(),
        )
        .unwrap();
        assert_eq!(report["totals"][0]["tokens"]["output"], 100);
        assert_eq!(report["totals"][0]["tokens"]["reasoning"], 30);
    }
}
