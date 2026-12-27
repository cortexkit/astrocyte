//! Origin selection tests for ordinary `spend.report`, `first_recorded_ms`,
//! `spend.workclass.report` and `spend.subscription.report`.
use super::*;
use crate::ingest::{self, EventRecordRequest};
use crate::report::fleet;
use crate::test_support::conn as test_conn;
use crate::usage_origin::Origin;
use rusqlite::params;
use serde_json::{json, Value};

const HOUR: i64 = 3_600_000;
const DAY: i64 = 86_400_000;
const NOW: i64 = 30 * DAY;

#[derive(Clone, Copy)]
struct S {
    p: &'static str,
    r: Option<&'static str>,
    at: Option<i64>,
    basis: &'static str,
    m: &'static str,
    class: Option<&'static str>,
    input: i64,
    output: i64,
    price: Option<i64>,
    res_at: i64,
    acct: Option<&'static str>,
    cred: Option<&'static str>,
    covered: bool,
}

impl S {
    fn new(
        p: &'static str,
        r: Option<&'static str>,
        at: Option<i64>,
        basis: &'static str,
        input: i64,
        output: i64,
    ) -> Self {
        Self {
            p,
            r,
            at,
            basis,
            m: "A",
            class: None,
            input,
            output,
            price: None,
            res_at: 50_000,
            acct: None,
            cred: None,
            covered: false,
        }
    }
    fn priced(mut self, nanos: i64, res_at: i64) -> Self {
        self.price = Some(nanos);
        self.res_at = res_at;
        self
    }
    fn covered(mut self) -> Self {
        self.covered = true;
        self
    }
    fn model(mut self, m: &'static str) -> Self {
        self.m = m;
        self
    }
    fn class(mut self, class: &'static str) -> Self {
        self.class = Some(class);
        self
    }
    fn acct(mut self, acct: &'static str) -> Self {
        self.acct = Some(acct);
        self
    }
    fn cred(mut self, cred: &'static str) -> Self {
        self.cred = Some(cred);
        self
    }
    fn fully_priced(&self) -> bool {
        (self.basis == "metered_api" && self.price.is_some())
            || (self.basis == "subscription_included" && self.covered)
    }
    fn list(&self) -> i64 {
        self.input * 1_000 + self.output * 2_000
    }

    // Keep the expected populations independent of the classifier under test.
    fn expected_origin(&self) -> Origin {
        match (self.p, self.r) {
            ("pi" | "codex" | "opencode" | "gemini", None) => Origin::Unmanaged,
            ("magic-context" | "broca", _) | (_, Some("thalamus")) => Origin::CortexKit,
            pair => panic!("missing origin for test call: {pair:?}"),
        }
    }
}

fn price_heads(conn: &Connection, key: i64, covered: bool, nanos: i64, resolved_at_ms: i64) {
    conn.execute(
        "UPDATE usage_event SET pricing_generation=1,currency='USD' WHERE event_key=?1",
        [key],
    )
    .unwrap();
    for (role, amount) in [("input", nanos), ("output", 0)] {
        if covered {
            conn.execute(
                "INSERT INTO priced_charge(event_key,role,unit,pricing_generation,outcome,charge_basis,basis_covered,currency,charge_nanos,origin,recorded_at_ms) VALUES(?1,?2,'token',1,'covered','subscription_included',1,'USD',0,'pricing_pass',?3)",
                params![key, role, resolved_at_ms],
            ).unwrap();
        } else {
            conn.execute(
                "INSERT INTO priced_charge(event_key,role,unit,pricing_generation,outcome,charge_basis,basis_covered,currency,charge_nanos,rate_units,rate_exponent,floor_state,catalog_source,resolved_at_ms,catalog_entry,origin,recorded_at_ms) SELECT ?1,?2,'token',1,'priced',charge_basis,0,'USD',?3,1,9,'none','fixture',?4,'{}','pricing_pass',?4 FROM usage_event WHERE event_key=?1",
                params![key, role, amount, resolved_at_ms],
            ).unwrap();
        }
    }
}

fn add_s(conn: &mut Connection, id: &str, s: S) -> String {
    let mut req: EventRecordRequest = serde_json::from_value(json!({
        "producer": s.p, "producer_ref": id, "provider": "provider", "model": s.m,
        "occurred_at_ms": s.at, "charge_basis": s.basis, "work_class": s.class,
        "account_ref": s.acct, "auth_selection": s.cred,
        "measurements": [
            {"role":"input","unit":"token","kind":"billed","source":"fixture","quantity_units":s.input,"quantity_exponent":0},
            {"role":"output","unit":"token","kind":"billed","source":"fixture","quantity_units":s.output,"quantity_exponent":0}
        ]
    })).unwrap();
    req.runner = s.r.map(str::to_owned);
    req.resolved_credential = s.cred.map(str::to_owned);
    let event_id = ingest::record_event(conn, &req, 1).unwrap().event_id;
    let key: i64 = conn
        .query_row(
            "SELECT event_key FROM usage_event WHERE event_id=?1",
            [&event_id],
            |r| r.get(0),
        )
        .unwrap();
    if s.basis == "subscription_included" && s.covered {
        price_heads(conn, key, true, 0, s.res_at);
    } else if s.basis == "metered_api" {
        if let Some(nanos) = s.price {
            price_heads(conn, key, false, nanos, s.res_at);
        }
    }
    event_id
}

fn correct_to_subscription(conn: &mut Connection, event_id: &str) {
    let plan = crate::subscription::read_basis_correction(
        conn,
        &ingest::BasisCorrectRequest {
            event_id: event_id.to_owned(),
            corrected_basis: ChargeBasis::SubscriptionIncluded,
            reason: "origin test correction".into(),
        },
    )
    .unwrap();
    let resolved = crate::subscription::resolve_reprice_without_catalog(&plan).unwrap();
    let tx = conn.transaction().unwrap();
    ingest::correct_basis_in_tx(&tx, &plan, &resolved, 7).unwrap();
    tx.commit().unwrap();
}

fn build_summaries(conn: &mut Connection) {
    let mut maintenance = SummaryMaintenance::default();
    for _ in 0..10_000 {
        if maintenance.read_chunk(conn, AFTER_EVERY_HOUR_MS).unwrap() {
            let tx = conn.transaction().unwrap();
            maintenance.publish(&tx, AFTER_EVERY_HOUR_MS).unwrap();
            tx.commit().unwrap();
        } else if !maintenance.has_pending() {
            break;
        }
    }
    let stale: i64 = conn.query_row(
        "SELECT (SELECT count(*) FROM summary_dirty_hour) + (SELECT count(*) FROM summary_hour WHERE built_revision IS NOT revision OR format_version IS NOT 6)",
        [], |row| row.get(0),
    ).unwrap();
    assert_eq!(
        stale, 0,
        "summary maintenance must leave no dirty or stale hours"
    );
}

fn build_all(conn: &mut Connection) {
    for _ in 0..1_000 {
        let tx = conn.transaction().unwrap();
        let done = crate::execution::drain_batch(&tx).unwrap();
        tx.commit().unwrap();
        if done == 0 || !crate::execution::has_pending(conn).unwrap() {
            break;
        }
    }
    build_summaries(conn);
    super::drain(conn);
}

fn spend(conn: &Connection, value: Value) -> Value {
    let request: ReportRequest = serde_json::from_value(value).unwrap();
    let tx = conn.unchecked_transaction().unwrap();
    serde_json::to_value(spend_report(&tx, &request, NOW).unwrap()).unwrap()
}

fn spend_q(
    conn: &Connection,
    origin: Option<&str>,
    grouping: &[&str],
    grain: &str,
    range: Option<(i64, i64)>,
    filters: Value,
) -> Value {
    spend(
        conn,
        json!({
            "grouping": grouping, "grain": grain, "timezone": "UTC",
            "from_ms": range.map(|r| r.0), "to_ms": range.map(|r| r.1),
            "where": with_origin(filters, origin),
        }),
    )
}

fn with_origin(mut filters: Value, origin: Option<&str>) -> Value {
    if let Some(origin) = origin {
        filters
            .as_object_mut()
            .unwrap()
            .insert("origin".into(), json!([origin]));
    }
    filters
}

fn events_of(v: &Value) -> u64 {
    v["totals"]
        .as_array()
        .unwrap()
        .iter()
        .map(|t| t["events_total"].as_u64().unwrap())
        .sum()
}

fn token_of(v: &Value, role: &str) -> u64 {
    v["totals"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|t| t["tokens"].get(role).and_then(Value::as_u64))
        .sum()
}

fn list_of(v: &Value) -> i64 {
    v["totals"]
        .as_array()
        .unwrap()
        .iter()
        .map(|t| t["list_value"]["nanos"].as_i64().unwrap_or(0))
        .sum()
}

fn sum_field(v: &Value, field: &str) -> i64 {
    v["totals"]
        .as_array()
        .unwrap()
        .iter()
        .map(|t| t[field].as_i64().unwrap())
        .sum()
}

fn refusal_code(conn: &Connection, value: Value) -> &'static str {
    let request: ReportRequest = serde_json::from_value(value).unwrap();
    let tx = conn.unchecked_transaction().unwrap();
    match spend_report(&tx, &request, NOW) {
        Err(ReportError::Refused(reason)) => reason.code(),
        other => panic!("expected refusal, got {other:?}"),
    }
}

fn equal_json(a: &impl serde::Serialize, b: &impl serde::Serialize) {
    assert_eq!(
        serde_json::to_value(a).unwrap(),
        serde_json::to_value(b).unwrap()
    );
}

fn json_diffs(left: &Value, right: &Value, path: &str, out: &mut Vec<String>) {
    if out.len() >= 30 {
        return;
    }
    match (left, right) {
        (Value::Object(a), Value::Object(b)) => {
            for key in a.keys().chain(b.keys()).collect::<BTreeSet<_>>() {
                json_diffs(
                    a.get(key).unwrap_or(&Value::Null),
                    b.get(key).unwrap_or(&Value::Null),
                    &format!("{path}.{key}"),
                    out,
                );
            }
        }
        (Value::Array(a), Value::Array(b)) if a.len() == b.len() => {
            for (i, (x, y)) in a.iter().zip(b).enumerate() {
                json_diffs(x, y, &format!("{path}[{i}]"), out);
            }
        }
        _ if left != right => out.push(format!("{path}: {left} != {right}")),
        _ => {}
    }
}

fn assert_same_json(label: &str, a: &[Value], b: &[Value]) {
    assert_eq!(a.len(), b.len(), "{label}: length");
    for (i, (x, y)) in a.iter().zip(b).enumerate() {
        let mut diffs = Vec::new();
        json_diffs(x, y, &format!("snapshot[{i}]"), &mut diffs);
        assert!(
            diffs.is_empty(),
            "{label} snapshot {i} differs:\n{}",
            diffs.join("\n")
        );
    }
}

#[test]
fn origin_filter_and_request_shape_rules() {
    let mut conn = test_conn();
    add_s(
        &mut conn,
        "out",
        S::new("pi", None, Some(10), "unknown", 5, 2),
    );
    add_s(
        &mut conn,
        "in-thal",
        S::new("pi", Some("thalamus"), Some(20), "unknown", 7, 3),
    );
    add_s(
        &mut conn,
        "in-push",
        S::new("magic-context", None, Some(30), "unknown", 11, 4),
    );
    add_s(
        &mut conn,
        "in-broca",
        S::new("broca", Some("broca"), Some(40), "unknown", 13, 5),
    );

    for bad in [
        json!([]),
        json!([null]),
        json!(["unmanaged", null]),
        json!(["bogus"]),
        json!(["cortexkit", "unmanaged"]),
        json!(["unmanaged", "unmanaged"]),
        json!([""]),
        json!(["CortexKit"]),
    ] {
        for grouping in [json!([]), json!(["alfonso"]), json!(["provider"])] {
            for grain in ["day", "range"] {
                assert_eq!(
                    refusal_code(
                        &conn,
                        json!({"grouping": grouping, "grain": grain, "timezone": "UTC", "where": {"origin": bad}})
                    ),
                    "invalid_filter",
                    "origin={bad}"
                );
            }
        }
    }
    for grouping in [
        json!(["origin"]),
        json!(["origin", "provider"]),
        json!(["alfonso", "origin"]),
        json!(["provider", "origin"]),
    ] {
        assert_eq!(
            refusal_code(
                &conn,
                json!({"grouping": grouping, "grain": "day", "timezone": "UTC", "where": {}})
            ),
            "invalid_grouping",
            "grouping={grouping}"
        );
    }
    assert!(serde_json::from_value::<ReportRequest>(
        json!({"grouping":[],"grain":"day","timezone":"UTC","origin":"unmanaged"})
    )
    .is_err());

    for combination in [
        json!(["alfonso", "workload", "model"]),
        json!(["alfonso", "project_id", "provider"]),
        json!(["alfonso", "workload"]),
    ] {
        for origin in [None, Some("cortexkit"), Some("unmanaged")] {
            assert!(spend(&conn, json!({"grouping": combination, "grain": "day", "timezone": "UTC", "where": with_origin(json!({}), origin)})).is_object());
        }
    }
    assert_eq!(
        refusal_code(
            &conn,
            json!({"grouping":["alfonso","model","provider"],"grain":"day","timezone":"UTC","where":{"origin":["unmanaged"]}})
        ),
        "combination_unavailable"
    );
    assert_eq!(
        refusal_code(
            &conn,
            json!({"grouping":["alfonso","workload","project_id"],"grain":"day","timezone":"UTC","where":{"origin":["unmanaged"]}})
        ),
        "combination_unavailable"
    );

    let default = spend_q(&conn, None, &["producer"], "day", Some((0, DAY)), json!({}));
    assert_eq!(
        default,
        spend_q(
            &conn,
            Some("cortexkit"),
            &["producer"],
            "day",
            Some((0, DAY)),
            json!({})
        )
    );
    assert_eq!(events_of(&default), 3);
    assert_eq!(
        events_of(&spend_q(
            &conn,
            Some("unmanaged"),
            &["producer"],
            "day",
            Some((0, DAY)),
            json!({})
        )),
        1
    );

    // runner:[null] is a separate predicate within the selected origin.
    let m_null = spend_q(
        &conn,
        None,
        &["runner"],
        "day",
        Some((0, DAY)),
        json!({"runner": [null]}),
    );
    assert_eq!(events_of(&m_null), 1);
    assert_eq!(token_of(&m_null, "input"), 11); // magic-context only
    let u_null = spend_q(
        &conn,
        Some("unmanaged"),
        &["runner"],
        "day",
        Some((0, DAY)),
        json!({"runner": [null]}),
    );
    assert_eq!(events_of(&u_null), 1);
    assert_eq!(token_of(&u_null, "input"), 5); // pi outside call
    assert_eq!(
        events_of(&spend_q(
            &conn,
            Some("unmanaged"),
            &["runner"],
            "day",
            Some((0, DAY)),
            json!({"runner": ["pi"]})
        )),
        0
    );
}

#[derive(Debug, PartialEq, Eq)]
struct ExpectedPop {
    dated: u64,
    undated: u64,
    input: u64,
    output: u64,
    total: i64,
    list: i64,
    unpriced: u64,
    measurements: u64,
    priced_measurements: u64,
    oldest: Option<i64>,
}

fn expected_pop(
    specs: &[S],
    origin: Origin,
    model: Option<&str>,
    range: Option<(i64, i64)>,
) -> ExpectedPop {
    let mut e = ExpectedPop {
        dated: 0,
        undated: 0,
        input: 0,
        output: 0,
        total: 0,
        list: 0,
        unpriced: 0,
        measurements: 0,
        priced_measurements: 0,
        oldest: None,
    };
    for s in specs.iter().filter(|s| {
        origin == s.expected_origin()
            && model.is_none_or(|m| s.m == m)
            && match (s.at, range) {
                (None, Some(_)) => false,
                (Some(at), Some((from, to))) => at >= from && at < to,
                _ => true,
            }
    }) {
        e.measurements += 2;
        if s.basis == "metered_api" && s.price.is_some() {
            e.priced_measurements += 2;
            e.oldest = Some(e.oldest.map_or(s.res_at, |old: i64| old.min(s.res_at)));
        }
        if s.at.is_some() {
            e.dated += 1;
            e.input += u64::try_from(s.input).unwrap();
            e.output += u64::try_from(s.output).unwrap();
            e.list += s.list();
            if s.basis == "metered_api" {
                e.total += s.price.unwrap_or(0);
            }
            if !s.fully_priced() {
                e.unpriced += 1;
            }
        } else {
            e.undated += 1;
        }
    }
    e
}

fn check_report(
    report: &Value,
    specs: &[S],
    origin: Origin,
    model: Option<&str>,
    range: Option<(i64, i64)>,
) -> ExpectedPop {
    let e = expected_pop(specs, origin, model, range);
    assert_eq!(events_of(report), e.dated, "dated events: {report}");
    assert_eq!(token_of(report, "input"), e.input);
    assert_eq!(token_of(report, "output"), e.output);
    assert_eq!(
        sum_field(report, "total_nanos"),
        e.total,
        "total_nanos: {report}"
    );
    assert_eq!(sum_field(report, "metered_nanos"), e.total);
    assert_eq!(list_of(report), e.list, "list_value nanos: {report}");
    let unpriced_totals: u64 = report["totals"]
        .as_array()
        .unwrap()
        .iter()
        .map(|t| t["events_unpriced"].as_u64().unwrap())
        .sum();
    assert_eq!(unpriced_totals, e.unpriced);
    let reason_events: u64 = report["rows"]
        .as_array()
        .unwrap()
        .iter()
        .flat_map(|r| r["unpriced_events_by_reason"].as_object().unwrap().values())
        .map(|v| v.as_u64().unwrap())
        .sum();
    assert_eq!(
        reason_events, e.unpriced,
        "row reason counts sum to unpriced events"
    );
    assert_eq!(
        report["undated"]["events_undated"].as_u64(),
        Some(e.undated)
    );
    assert_eq!(
        report["undated"]["events_report_total"].as_u64(),
        Some(e.dated + e.undated)
    );
    if e.undated > 0 {
        assert_eq!(
            report["undated"]["reasons"]["missing_occurred_at"].as_u64(),
            Some(e.undated)
        );
    }
    let st = &report["rate_staleness"];
    assert_eq!(st["as_of_ms"].as_i64(), Some(NOW), "clock stays global");
    assert_eq!(st["measurements_total"].as_u64(), Some(e.measurements));
    assert_eq!(
        st["priced_measurements"].as_u64(),
        Some(e.priced_measurements)
    );
    assert_eq!(st["oldest_resolved_at_ms"].as_i64(), e.oldest);
    assert_eq!(
        st["age_ms"].as_i64(),
        e.oldest.map(|old| NOW.saturating_sub(old))
    );
    e
}

fn origin_specs() -> Vec<S> {
    let h26 = DAY + 2 * HOUR;
    vec![
        S::new("pi", None, Some(5 * HOUR + 100), "metered_api", 10, 4).priced(111, 30_000),
        S::new("pi", None, Some(5 * HOUR + 200), "unknown", 6, 2),
        S::new("pi", Some("thalamus"), Some(h26 + 10), "metered_api", 10, 5).priced(1_000, 50_000),
        S::new("magic-context", None, Some(h26 + 20), "metered_api", 8, 4).priced(700, 60_000),
        S::new(
            "broca",
            Some("broca"),
            Some(h26 + 30),
            "subscription_included",
            20,
            10,
        )
        .model("B")
        .acct("pool")
        .covered(),
        S::new("pi", None, Some(h26 + 40), "metered_api", 12, 6).priced(2_000, 20_000),
        S::new("codex", None, Some(h26 + 50), "metered_api", 5, 5).priced(300, 25_000),
        S::new("broca", Some("broca"), Some(h26 + 60), "unknown", 7, 3),
        S::new(
            "pi",
            Some("thalamus"),
            Some(DAY + 3 * HOUR + 15),
            "metered_api",
            9,
            1,
        )
        .priced(400, 55_000),
        S::new(
            "opencode",
            None,
            Some(DAY + 3 * HOUR + 25),
            "metered_api",
            11,
            3,
        )
        .priced(600, 35_000),
        S::new("gemini", None, None, "unknown", 3, 1),
        S::new("magic-context", None, None, "unknown", 2, 2),
    ]
}

#[test]
fn ordinary_report_populations_across_states() {
    let specs = origin_specs();
    let mut conn = test_conn();
    rate(&conn, "A", 1_000_000_000);
    rate(&conn, "B", 1_000_000_000);
    plan(&conn, PlanLedger::Account, "provider", "pool", 0, None);
    for (i, s) in specs.iter().enumerate() {
        add_s(&mut conn, &format!("c-{i}"), *s);
    }

    let check_states = |_label: &str, conn: &Connection| {
        let default = spend_q(conn, None, &["provider", "model"], "day", None, json!({}));
        assert_eq!(
            default,
            spend_q(
                conn,
                Some("cortexkit"),
                &["provider", "model"],
                "day",
                None,
                json!({})
            )
        );
        let unmanaged = spend_q(
            conn,
            Some("unmanaged"),
            &["provider", "model"],
            "day",
            None,
            json!({}),
        );
        let m = check_report(&default, &specs, Origin::CortexKit, None, None);
        let u = check_report(&unmanaged, &specs, Origin::Unmanaged, None, None);
        let total_dated = u64::try_from(specs.iter().filter(|s| s.at.is_some()).count()).unwrap();
        let total_input: u64 = specs
            .iter()
            .filter(|s| s.at.is_some())
            .map(|s| u64::try_from(s.input).unwrap())
            .sum();
        let total_list: i64 = specs.iter().filter(|s| s.at.is_some()).map(S::list).sum();
        assert_eq!((m.dated + u.dated, m.undated + u.undated), (total_dated, 2));
        assert_eq!(
            (m.input + u.input, m.list + u.list),
            (total_input, total_list)
        );
        let coverage = ledger_coverage(conn, &LedgerCoverageRequest {}, NOW).unwrap();
        assert_eq!(
            (coverage.events_total, coverage.events_undated),
            (u64::try_from(specs.len()).unwrap(), 2)
        );
        assert_eq!(
            default["undated"]["events_report_total"].as_u64().unwrap()
                + unmanaged["undated"]["events_report_total"]
                    .as_u64()
                    .unwrap(),
            coverage.events_total
        );
        assert_eq!(default["ingest_freshness"], unmanaged["ingest_freshness"]);
        assert_ne!(
            default["rate_staleness"]["oldest_resolved_at_ms"],
            unmanaged["rate_staleness"]["oldest_resolved_at_ms"]
        );

        for (name, origin) in [
            (None, Origin::CortexKit),
            (Some("cortexkit"), Origin::CortexKit),
            (Some("unmanaged"), Origin::Unmanaged),
        ] {
            let filtered = spend_q(
                conn,
                name,
                &["model"],
                "day",
                Some((DAY, 2 * DAY)),
                json!({"model": ["A"]}),
            );
            check_report(&filtered, &specs, origin, Some("A"), Some((DAY, 2 * DAY)));
            let day = spend_q(
                conn,
                name,
                &["model"],
                "day",
                Some((DAY, 3 * DAY)),
                json!({"model": ["A"]}),
            );
            let range = spend_q(
                conn,
                name,
                &["model"],
                "range",
                Some((DAY, 3 * DAY)),
                json!({"model": ["A"]}),
            );
            check_report(&range, &specs, origin, Some("A"), Some((DAY, 3 * DAY)));
            assert_eq!(events_of(&day), events_of(&range));
            assert_eq!(token_of(&day, "input"), token_of(&range, "input"));
            assert_eq!(list_of(&day), list_of(&range));
            for grain in ["day", "range"] {
                let attributed = spend_q(
                    conn,
                    name,
                    &["alfonso", "model"],
                    grain,
                    Some((DAY, 3 * DAY)),
                    json!({"model": ["A"], "alfonso": [null]}),
                );
                check_report(&attributed, &specs, origin, Some("A"), Some((DAY, 3 * DAY)));
                assert_eq!(attributed["totals"], range["totals"]);
            }
            let proj = spend_q(conn, name, &["project"], "day", None, json!({}));
            assert_eq!(proj["hierarchy_resolution"], json!("unavailable"));
        }

        // Fractional-zone day seam (Kolkata +5:30 midnight at 18:30 UTC).
        let zone: chrono_tz::Tz = "Asia/Kolkata".parse().unwrap();
        let d1 = crate::calendar::local_midnight_ms(
            zone,
            crate::calendar::local_date(DAY, zone).unwrap(),
        )
        .unwrap();
        let d2 = crate::calendar::local_midnight_ms(
            zone,
            crate::calendar::local_date(2 * DAY, zone).unwrap(),
        )
        .unwrap();
        for (name, origin) in [
            (None, Origin::CortexKit),
            (Some("unmanaged"), Origin::Unmanaged),
        ] {
            for grain in ["day", "range"] {
                let seam = spend(
                    conn,
                    json!({"grouping":["provider"],"grain":grain,"timezone":"Asia/Kolkata",
                    "from_ms": d1, "to_ms": d2, "where": with_origin(json!({}), name)}),
                );
                check_report(&seam, &specs, origin, None, Some((d1, d2)));
            }
        }

        for origin_name in [None, Some("cortexkit"), Some("unmanaged")] {
            let req: ReportRequest = serde_json::from_value(json!({"grouping":["model"],"grain":"day","timezone":"UTC","where": with_origin(json!({}), origin_name)})).unwrap();
            equal_json(
                &recorded_spend_report(conn, &req, NOW, true).unwrap(),
                &spend_report_base(conn, &req, NOW, None, true).unwrap(),
            );
        }
    };

    let snapshots = |conn: &Connection| -> Vec<Value> {
        let mut out = Vec::new();
        for origin in [None, Some("cortexkit"), Some("unmanaged")] {
            for (grouping, grain) in [
                (json!([]), "day"),
                (json!(["model"]), "day"),
                (json!(["plan", "plan_account"]), "day"),
                (json!(["producer", "runner"]), "range"),
            ] {
                let mut q = json!({"grouping": grouping, "grain": grain, "timezone": "UTC", "where": with_origin(json!({}), origin)});
                if grain != "range" || origin.is_some() {
                    q["from_ms"] = json!(0);
                    q["to_ms"] = json!(2 * DAY);
                }
                let mut report = spend(conn, q);
                // Fee shares in `deduced` stay pending until valuation builds the hour;
                // default vs explicit cortexkit full equality (including `deduced`) is
                // already asserted above in every state.
                for key in ["rows", "totals"] {
                    for row in report[key].as_array_mut().unwrap() {
                        row.as_object_mut().unwrap().remove("deduced");
                    }
                }
                out.push(report);
            }
        }
        out
    };

    // Raw store: raw fallback has origin test in its SQL.
    assert!(hourly::spend(
        &conn,
        &serde_json::from_value(json!({"grouping":[],"grain":"day","timezone":"UTC"})).unwrap(),
        NOW,
        true
    )
    .unwrap()
    .is_none());
    let raw_req = ReportRequest {
        grain: "day".into(),
        timezone: "UTC".into(),
        filters: BTreeMap::from([("origin".into(), vec![Some("unmanaged".into())])]),
        ..ReportRequest::default()
    };
    let (_, raw_sql, _) = super::perf_tests::captured(&conn, || {
        spend_report_base(&conn, &raw_req, NOW, None, true).unwrap()
    });
    let ledger_sql: Vec<_> = raw_sql
        .iter()
        .filter(|s| s.contains("SELECT event_key,occurred_at_ms"))
        .collect();
    assert!(!ledger_sql.is_empty());
    for sql in ledger_sql {
        assert!(
            sql.contains("producer IN (") || sql.contains("producer NOT IN ("),
            "raw origin SQL: {sql}"
        );
    }
    check_states("raw", &conn);
    let raw_snapshots = snapshots(&conn);

    build_all(&mut conn);
    check_states("clean", &conn);
    assert_same_json("clean vs raw", &snapshots(&conn), &raw_snapshots);

    conn.execute(
        "INSERT INTO summary_dirty_hour(kind,hour_number) VALUES(0,?1)",
        [(DAY + 3 * HOUR) / HOUR],
    )
    .unwrap();
    assert!(hourly::spend(
        &conn,
        &serde_json::from_value(
            json!({"grouping":[],"grain":"day","timezone":"UTC","from_ms":DAY,"to_ms":2*DAY})
        )
        .unwrap(),
        NOW,
        true
    )
    .unwrap()
    .is_some());
    check_states("partially-dirty", &conn);
    assert_same_json("partial dirty vs raw", &snapshots(&conn), &raw_snapshots);
}

#[test]
fn first_recorded_follows_origin_ignoring_filters_and_range() {
    let mut conn = test_conn();
    add_s(
        &mut conn,
        "out-old",
        S::new("pi", None, Some(-5_000), "unknown", 3, 1),
    );
    add_s(
        &mut conn,
        "in-mid",
        S::new("pi", Some("thalamus"), Some(10 * HOUR), "unknown", 4, 2),
    );
    add_s(
        &mut conn,
        "out-minus1",
        S::new("codex", None, Some(-1), "unknown", 9, 1),
    );
    add_s(
        &mut conn,
        "in-first",
        S::new("magic-context", None, Some(-100), "unknown", 2, 1),
    );

    for (origin_name, expected) in [
        (None, -100_i64),
        (Some("cortexkit"), -100),
        (Some("unmanaged"), -5_000),
    ] {
        for (range, filters) in [
            (None, json!({})),
            (Some((50 * DAY, 51 * DAY)), json!({})),
            (
                Some((50 * DAY, 51 * DAY)),
                json!({"model": ["no-such-model"], "runner": [null]}),
            ),
            (Some((60 * DAY, 61 * DAY)), json!({"producer": ["broca"]})),
        ] {
            let report = spend(
                &conn,
                json!({"grouping":[],"grain":"day","timezone":"UTC",
                "from_ms": range.map(|r: (i64, i64)| r.0), "to_ms": range.map(|r: (i64, i64)| r.1),
                "where": with_origin(filters, origin_name)}),
            );
            assert_eq!(
                report["first_recorded_ms"].as_i64(),
                Some(expected),
                "origin={origin_name:?} range={range:?}"
            );
            if range.is_some() {
                assert_eq!(report["rows"], json!([]));
            }
        }
        assert_eq!(spend(&conn, json!({"grouping":["alfonso"],"grain":"day","timezone":"UTC","where": with_origin(json!({}), origin_name)}))["first_recorded_ms"].as_i64(), Some(expected));
    }

    let mut only_out = test_conn();
    add_s(
        &mut only_out,
        "only-out",
        S::new("claude-code", None, Some(123), "unknown", 2, 1),
    );
    for grouping in [json!([]), json!(["alfonso"]), json!(["model"])] {
        for origin_name in [None, Some("cortexkit")] {
            let r = spend(
                &only_out,
                json!({"grouping": grouping, "grain": "day", "timezone": "UTC", "where": with_origin(json!({}), origin_name)}),
            );
            assert!(
                r.get("first_recorded_ms").is_none(),
                "empty origin omits member: {r}"
            );
        }
        assert_eq!(spend(&only_out, json!({"grouping": grouping, "grain": "day", "timezone": "UTC", "where": {"origin":["unmanaged"]}}))["first_recorded_ms"].as_i64(), Some(123));
    }
    let mut only_in = test_conn();
    add_s(
        &mut only_in,
        "only-in",
        S::new("pi", Some("thalamus"), Some(456), "unknown", 2, 1),
    );
    assert!(spend(&only_in, json!({"grouping":["alfonso"],"grain":"day","timezone":"UTC","where":{"origin":["unmanaged"]}})).get("first_recorded_ms").is_none());
}

#[derive(Debug)]
struct WalkStats {
    result: Option<i64>,
    seeks: usize,
    steps: u64,
}

fn is_hour_seek(sql: &str) -> bool {
    sql.contains("occurred_at_ms>=?1 AND occurred_at_ms<=?2")
}

fn is_min_query(sql: &str) -> bool {
    sql.contains("WHERE occurred_at_ms IS NOT NULL ORDER BY occurred_at_ms LIMIT 1")
}

fn run_walk(conn: &Connection, origin: Origin) -> WalkStats {
    let (result, statements, steps) =
        super::perf_tests::captured(conn, || first_recorded_ms(conn, origin).unwrap());
    let seeks = statements.iter().filter(|s| is_hour_seek(s)).count();
    let min_queries = statements.iter().filter(|s| is_min_query(s)).count();
    assert_eq!(
        min_queries, 1,
        "one covering global-minimum lookup per walk: {statements:?}"
    );
    for sql in &statements {
        let known = sql.contains("FROM sqlite_schema")
            || sql.contains("FROM summary_value WHERE value IN")
            || sql.contains("FROM summary_hour s")
            || is_hour_seek(sql)
            || is_min_query(sql);
        assert!(known, "unexpected SQL in first_recorded_ms: {sql}");
        if is_hour_seek(sql) {
            assert!(
                sql.contains("INDEXED BY usage_event_summary_time")
                    && sql.contains("LIMIT 1")
                    && sql.contains("ORDER BY occurred_at_ms"),
                "per-hour fetch must be one bounded hour seek: {sql}"
            );
        }
    }
    assert_eq!(
        statements.len(),
        seeks + 4,
        "walk statement count: {statements:?}"
    );
    WalkStats {
        result,
        seeks,
        steps,
    }
}

fn insert_simple(conn: &Connection, id: &str, producer: &str, runner: Option<&str>, at: i64) {
    conn.execute(
        "INSERT INTO usage_event(event_id,producer,producer_ref,producer_lineage,charge_basis,occurred_at_ms,recorded_at_ms,runner) VALUES(?1,?2,?1,'lineage','metered_api',?3,?4,?5)",
        params![id, producer, at, at.max(0), runner],
    ).unwrap();
}

fn ledger_index_names(conn: &Connection) -> Vec<String> {
    conn.prepare("SELECT name FROM sqlite_schema WHERE type='index' AND tbl_name='usage_event' ORDER BY name")
        .unwrap()
        .query_map([], |r| r.get(0))
        .unwrap()
        .map(Result::unwrap)
        .collect()
}

#[test]
fn first_recorded_plans_and_walk_bounds() {
    let conn = test_conn();
    for origin in [Origin::CortexKit, Origin::Unmanaged] {
        let seek_plan: Vec<String> = conn
            .prepare(&format!(
                "EXPLAIN QUERY PLAN {}",
                first_recorded_seek_sql(origin)
            ))
            .unwrap()
            .query_map([i64::MIN, i64::MAX], |r| r.get(3))
            .unwrap()
            .collect::<Result<_, _>>()
            .unwrap();
        assert_eq!(seek_plan.len(), 1, "{origin:?} seek plan: {seek_plan:?}");
        assert!(
            seek_plan[0].starts_with("SEARCH usage_event USING INDEX usage_event_summary_time ")
                && seek_plan[0].ends_with("(occurred_at_ms>? AND occurred_at_ms<?)"),
            "{origin:?} seek: {seek_plan:?}"
        );

        let cand_plan: Vec<String> = conn
            .prepare(&format!(
                "EXPLAIN QUERY PLAN {}",
                first_recorded_candidates_sql(origin, &[1, 2, 3])
            ))
            .unwrap()
            .query_map([hourly::FORMAT, -10], |r| r.get(3))
            .unwrap()
            .collect::<Result<_, _>>()
            .unwrap();
        assert!(
            cand_plan
                .iter()
                .any(|l| l == "SEARCH s USING PRIMARY KEY (kind=? AND hour_number>?)"),
            "{origin:?} candidate PK seek: {cand_plan:?}"
        );
        assert!(
            !cand_plan
                .iter()
                .any(|l| l.contains("TEMP B-TREE") || l.contains("SCAN s")),
            "{origin:?} candidate no sort/scan: {cand_plan:?}"
        );
        assert!(
            cand_plan
                .iter()
                .any(|l| l.contains("SEARCH c USING COVERING INDEX")
                    && l.contains("(kind=? AND hour_number=?)")),
            "{origin:?} cell probe: {cand_plan:?}"
        );
    }
    let min_plan: Vec<String> = conn
        .prepare(&format!("EXPLAIN QUERY PLAN {}", first_dated_ms_sql()))
        .unwrap()
        .query_map([], |r| r.get(3))
        .unwrap()
        .collect::<Result<_, _>>()
        .unwrap();
    assert_eq!(
        min_plan,
        ["SEARCH usage_event USING COVERING INDEX usage_event_summary_time (occurred_at_ms>?)"]
    );

    // Long clean history of the other origin: only the one hitting hour is seeked.
    let clean_history = |clean_hours: i64| -> WalkStats {
        let conn = test_conn();
        for h in 0..clean_hours {
            insert_simple(&conn, &format!("u-{h}"), "pi", None, h * HOUR + 10);
        }
        // Build clean summaries without re-dirtying via raw inserts only.
        let mut c = conn;
        build_summaries(&mut c);
        insert_simple(
            &c,
            "in-target",
            "broca",
            Some("broca"),
            (clean_hours + 50) * HOUR + 432,
        );
        let stats = run_walk(&c, Origin::CortexKit);
        assert_eq!(stats.result, Some((clean_hours + 50) * HOUR + 432));
        assert_eq!(stats.seeks, 1, "only one hitting hour seeked");
        let u = run_walk(&c, Origin::Unmanaged);
        assert_eq!(
            (u.result, u.seeks),
            (Some(10), 1),
            "first clean hour with this origin hits on one seek"
        );
        stats
    };
    let (small, large) = (clean_history(100), clean_history(1_000));
    assert!(
        large.steps - small.steps <= 900_u64 * 600,
        "per summary row step bound: {small:?} vs {large:?}"
    );

    // Leading EMPTY summary_hour rows before the first ledger event: skipped by lower hour bound in SQL.
    let leading_empty = |history: i64, include_in_hit: bool| -> WalkStats {
        let mut conn = test_conn();
        for i in 0..24 {
            insert_simple(&conn, &format!("target-{i}"), "pi", None, 10_008 * HOUR + i);
        }
        if include_in_hit {
            insert_simple(
                &conn,
                "in-later-hour",
                "magic-context",
                None,
                10_020 * HOUR + 50,
            );
        }
        build_summaries(&mut conn);
        conn.execute_batch(&format!(
            "WITH RECURSIVE n(i) AS (SELECT 0 UNION ALL SELECT i+1 FROM n WHERE i+1<{history})
             INSERT INTO summary_hour(kind,hour_number,revision,built_revision,format_version)
             SELECT 0,i,1,1,6 FROM n;"
        ))
        .unwrap();
        let stats = run_walk(
            &conn,
            if include_in_hit {
                Origin::CortexKit
            } else {
                Origin::Unmanaged
            },
        );
        if include_in_hit {
            assert_eq!((stats.result, stats.seeks), (Some(10_020 * HOUR + 50), 1));
        } else {
            assert_eq!((stats.result, stats.seeks), (Some(10_008 * HOUR), 1));
        }
        stats
    };
    for include_in_hit in [false, true] {
        let (a, b) = (
            leading_empty(1_000, include_in_hit),
            leading_empty(10_000, include_in_hit),
        );
        assert!(
            b.steps <= a.steps + 100,
            "leading empty summary rows not walked: {a:?} vs {b:?}"
        );
    }

    // No match at all: zero candidate hours, zero per-hour seeks, member omitted.
    let no_match = test_conn();
    for h in 0..40 {
        insert_simple(
            &no_match,
            &format!("m-{h}"),
            "magic-context",
            None,
            h * HOUR + 5,
        );
    }
    let mut no_match = no_match;
    build_summaries(&mut no_match);
    let none_stats = run_walk(&no_match, Origin::Unmanaged);
    assert_eq!((none_stats.result, none_stats.seeks), (None, 0));

    // False-positive dirty hours before a late hit, with clean other-origin hours skipped in between.
    let false_positives = |fp_hours: i64| -> WalkStats {
        let mut conn = test_conn();
        for h in 0..fp_hours {
            insert_simple(&conn, &format!("fp-{h}"), "pi", None, h * HOUR + 7);
        }
        for h in fp_hours..(fp_hours + 60) {
            insert_simple(&conn, &format!("cu-{h}"), "pi", None, h * HOUR + 7);
        }
        build_summaries(&mut conn);
        conn.execute("INSERT INTO summary_dirty_hour(kind,hour_number) SELECT kind,hour_number FROM summary_hour WHERE kind=0 AND hour_number<?1", [fp_hours]).unwrap();
        let hit_ms = (fp_hours + 95) * HOUR + 321;
        insert_simple(&conn, "late-hit", "magic-context", None, hit_ms);
        let stats = run_walk(&conn, Origin::CortexKit);
        assert_eq!(stats.result, Some(hit_ms));
        assert_eq!(
            stats.seeks,
            usize::try_from(fp_hours + 1).unwrap(),
            "{fp_hours} dirty false positives + 1 hit hour; 60 clean skipped"
        );
        stats
    };
    false_positives(30);
    false_positives(150);

    // Negative times and exact floor hour for first instant (no truncation toward zero).
    let neg = test_conn();
    insert_simple(&neg, "n1", "pi", None, -1);
    insert_simple(&neg, "n2", "magic-context", None, -3_600_001);
    insert_simple(&neg, "n3", "magic-context", None, -100);
    assert_eq!(run_walk(&neg, Origin::CortexKit).result, Some(-3_600_001));
    assert_eq!(run_walk(&neg, Origin::Unmanaged).result, Some(-1));
    for instant in [-1_i64, -HOUR] {
        let floor_conn = test_conn();
        insert_simple(&floor_conn, "floor-out", "pi", None, instant);
        assert_eq!(
            run_walk(&floor_conn, Origin::Unmanaged).result,
            Some(instant),
            "floor hour includes {instant}"
        );
        assert_eq!(run_walk(&floor_conn, Origin::CortexKit).result, None);
    }

    // First and last representable partial hours, with clipped bounds and out-of-domain rows skipped.
    let edge = test_conn();
    insert_simple(&edge, "min-out", "pi", None, i64::MIN);
    insert_simple(&edge, "min-out-2", "codex", None, i64::MIN + 10);
    edge.execute(
        "INSERT INTO summary_hour(kind,hour_number,revision) VALUES(0,?1,1)",
        [i64::MIN.div_euclid(HOUR) - 1],
    )
    .unwrap();
    let u_edge = run_walk(&edge, Origin::Unmanaged);
    assert_eq!((u_edge.result, u_edge.seeks), (Some(i64::MIN), 1));
    assert_eq!(run_walk(&edge, Origin::CortexKit).result, None);

    let last = test_conn();
    insert_simple(&last, "min-only-out", "pi", None, i64::MIN);
    insert_simple(&last, "max-in", "broca", Some("broca"), i64::MAX);
    insert_simple(&last, "max-in-2", "broca", Some("broca"), i64::MAX - 50);
    last.execute(
        "INSERT INTO summary_hour(kind,hour_number,revision) VALUES(0,?1,1)",
        [i64::MAX.div_euclid(HOUR) + 1],
    )
    .unwrap();
    let c_last = run_walk(&last, Origin::CortexKit);
    assert_eq!(
        (c_last.result, c_last.seeks),
        (Some(i64::MAX - 50), 2),
        "one miss in min hour, one hit in max hour, above-domain hour skipped without seek"
    );
    let u_last = run_walk(&last, Origin::Unmanaged);
    assert_eq!((u_last.result, u_last.seeks), (Some(i64::MIN), 1));

    let fresh = ledger_index_names(&test_conn());
    for c in [&conn, &no_match, &neg, &edge, &last] {
        assert_eq!(ledger_index_names(c), fresh, "no new index on usage_event");
    }
}

#[test]
fn range_and_fee_span_start_at_first_hour_any_origin_without_range() {
    let mut conn = test_conn();
    rate(&conn, "A", 1_000_000_000);
    plan(&conn, PlanLedger::Account, "provider", "pool", 0, Some(DAY));
    add_s(
        &mut conn,
        "first-out",
        S::new("pi", None, Some(5 * HOUR + 10), "metered_api", 4, 2).priced(19, 50_000),
    );
    let covered = add_s(
        &mut conn,
        "corrected-out",
        S::new("pi", None, Some(5 * HOUR + 11), "unknown", 8, 2).acct("pool"),
    );
    correct_to_subscription(&mut conn, &covered);
    let assert_fees = |conn: &Connection, first_managed: Option<i64>| {
        for grouping in [json!(["provider"]), json!(["alfonso"])] {
            let managed = spend(
                conn,
                json!({"grouping":grouping,"grain":"day","timezone":"UTC"}),
            );
            assert_eq!(managed["first_recorded_ms"].as_i64(), first_managed);
            assert_eq!(events_of(&managed), u64::from(first_managed.is_some()));
            assert_eq!(managed["totals"][0]["deduced_unspread_nanos"], 645_161_290);
            let unmanaged = spend(
                conn,
                json!({"grouping":grouping,"grain":"day","timezone":"UTC","where":{"origin":["unmanaged"]}}),
            );
            assert_eq!(unmanaged["totals"][0]["total_nanos"], 19);
            assert_eq!(unmanaged["totals"][0]["metered_nanos"], 19);
            assert_eq!(unmanaged["totals"][0]["deduced"]["nanos"], 19);
            assert_eq!(unmanaged["totals"][0]["deduced_unspread_nanos"], 0);
            assert_eq!(events_of(&unmanaged), 2);
            let request = serde_json::from_value(json!({"grouping":grouping,"grain":"day","timezone":"UTC","where":{"origin":["unmanaged"]}})).unwrap();
            let part =
                serde_json::to_value(fleet::read_part(conn, &request, NOW).unwrap()).unwrap();
            for name in ["records", "weights", "not_current"] {
                assert_eq!(part[name], json!([]));
            }
            for row in part["rows"].as_array().unwrap() {
                assert_eq!(row["weights"], json!([]));
            }
        }
    };
    build_all(&mut conn);
    assert_fees(&conn, None);
    add_s(
        &mut conn,
        "first-managed",
        S::new(
            "pi",
            Some("thalamus"),
            Some(DAY + HOUR + 20),
            "metered_api",
            6,
            3,
        )
        .priced(70, 50_000),
    );
    build_all(&mut conn);

    for grouping in [json!(["provider"]), json!(["alfonso"])] {
        for (origin_name, expected_first) in [
            (None, DAY + HOUR + 20),
            (Some("cortexkit"), DAY + HOUR + 20),
            (Some("unmanaged"), 5 * HOUR + 10),
        ] {
            let part = fleet::read_part(&conn, &serde_json::from_value(json!({
                "grouping": grouping, "grain": "day", "timezone": "UTC", "where": with_origin(json!({}), origin_name)
            })).unwrap(), NOW).unwrap();
            assert_eq!(
                part.fee_span.unwrap().start_ms,
                0,
                "fee span starts at store's first hour (day 0), origin {origin_name:?}"
            );
            let report = spend(
                &conn,
                json!({"grouping": grouping, "grain": "day", "timezone": "UTC", "where": with_origin(json!({}), origin_name)}),
            );
            assert_eq!(report["first_recorded_ms"].as_i64(), Some(expected_first));
        }
    }
    assert_fees(&conn, Some(DAY + HOUR + 20));
}

fn schema_at_112(conn: &Connection) {
    crate::store::initialize_connection(conn).unwrap();
    for migration in crate::store::MIGRATIONS.iter().filter(|m| m.version < 113) {
        conn.execute_batch(migration.statements).unwrap();
    }
    conn.execute(
        "UPDATE summary_audit_state SET next_due_ms=9223372036854775807",
        [],
    )
    .unwrap();
}

fn apply_migration_113(conn: &Connection) {
    let migration = crate::store::MIGRATIONS
        .iter()
        .find(|m| m.version == 113)
        .unwrap();
    conn.execute_batch(migration.statements).unwrap();
}

type WRow = (
    String,
    Option<String>,
    Option<String>,
    u64,
    u64,
    Option<i64>,
    Option<i64>,
);
type WProducer = (String, u64, u64, u64, bool);

fn workclass_expected(specs: &[S]) -> (Vec<WRow>, Vec<WProducer>) {
    type Group = (String, Option<String>, Option<String>);
    let mut groups: BTreeMap<Group, (u64, BTreeMap<i64, u64>)> = BTreeMap::new();
    let mut labels: BTreeMap<String, (u64, u64)> = BTreeMap::new();
    for s in specs
        .iter()
        .filter(|s| s.expected_origin() == Origin::CortexKit)
    {
        let currency = if s.basis == "metered_api" && s.price.is_some() {
            Some("USD".to_owned())
        } else {
            None
        };
        let entry = groups
            .entry((s.p.to_owned(), s.class.map(str::to_owned), currency))
            .or_default();
        entry.0 += 1;
        if s.at.is_some() {
            if let Some(price) = s.price.filter(|_| s.basis == "metered_api") {
                *entry.1.entry(price).or_default() += 1;
            }
        }
        let label = labels.entry(s.p.to_owned()).or_default();
        label.0 += 1;
        if s.class.is_some_and(|c| !c.is_empty()) {
            label.1 += 1;
        }
    }
    let rank = |freq: &BTreeMap<i64, u64>, p: usize| -> Option<i64> {
        let n: u64 = freq.values().sum();
        if n == 0 {
            return None;
        }
        let target = u64::try_from((p * usize::try_from(n).unwrap()).div_ceil(100).max(1)).unwrap();
        let mut seen = 0_u64;
        for (value, count) in freq {
            seen += count;
            if seen >= target {
                return Some(*value);
            }
        }
        None
    };
    let rows = groups
        .into_iter()
        .map(|((p, c, cur), (events, freq))| {
            let n: u64 = freq.values().sum();
            (p, c, cur, events, n, rank(&freq, 50), rank(&freq, 90))
        })
        .collect();
    let producers = labels
        .into_iter()
        .map(|(p, (total, labelled))| (p, total, labelled, total - labelled, labelled > 0))
        .collect();
    (rows, producers)
}

fn check_workclass(conn: &Connection, specs: &[S], summary_path: bool) -> WorkClassReport {
    let got = work_class_report(conn, &WorkClassReportRequest {}).unwrap();
    assert_eq!(
        hourly::workclass(conn).unwrap().is_some(),
        summary_path,
        "hourly::workclass path availability"
    );
    let (exp_rows, exp_producers) = workclass_expected(specs);
    let got_rows: Vec<_> = got
        .rows
        .iter()
        .map(|r| {
            assert_eq!(
                r.excluded_from_sample.events,
                r.events_total - r.cost_sample_n
            );
            assert_eq!(r.excluded_from_sample.of_events, r.events_total);
            (
                r.producer.clone(),
                r.work_class.clone(),
                r.currency.clone(),
                r.events_total,
                r.cost_sample_n,
                r.p50_nanos,
                r.p90_nanos,
            )
        })
        .collect();
    assert_eq!(got_rows, exp_rows, "workclass rows");
    let got_producers: Vec<_> = got
        .producers
        .iter()
        .map(|p| {
            (
                p.producer.clone(),
                p.events_total,
                p.events_labelled,
                p.events_unlabelled,
                p.reports_labels,
            )
        })
        .collect();
    assert_eq!(got_producers, exp_producers, "workclass producers");
    assert_eq!(
        work_class_report_base(conn, &WorkClassReportRequest {}).unwrap(),
        got,
        "summary/live equals raw base workclass"
    );
    got
}

fn workclass_fixture(outside_start: i64) -> Vec<S> {
    let mut specs = Vec::new();
    for i in 1..=10 {
        specs.push(
            S::new(
                "pi",
                Some("thalamus"),
                Some(10 * HOUR + i),
                "metered_api",
                10,
                5,
            )
            .class("mason")
            .priced(i * 100, 9_000),
        );
        specs.push(
            S::new("pi", None, Some(10 * HOUR + 100 + i), "metered_api", 10, 5)
                .class("mason")
                .priced(outside_start + i * 100, 9_000),
        );
    }
    for (j, price) in [11_i64, 99].into_iter().enumerate() {
        specs.push(
            S::new(
                "pi",
                Some("thalamus"),
                Some(11 * HOUR + 10 + i64::try_from(j).unwrap()),
                "metered_api",
                10,
                5,
            )
            .class("mason")
            .priced(price, 9_000),
        );
    }
    specs.push(
        S::new(
            "pi",
            Some("thalamus"),
            Some(12 * HOUR + 10),
            "metered_api",
            10,
            5,
        )
        .class("mason")
        .priced(50, 9_000),
    );
    specs.push(S::new("pi", None, Some(12 * HOUR + 20), "unknown", 10, 5).class("mason"));
    for j in 0..20_i64 {
        specs.push(
            S::new(
                "magic-context",
                Some("broca"),
                Some(11 * HOUR + 200 + j),
                "metered_api",
                10,
                5,
            )
            .class("filler")
            .priced(1_000 + j, 9_000),
        );
        specs.push(
            S::new(
                "magic-context",
                Some("broca"),
                Some(12 * HOUR + 200 + j),
                "metered_api",
                10,
                5,
            )
            .class("filler")
            .priced(2_000 + j, 9_000),
        );
    }
    specs
}

fn workclass_tables_snapshot(
    conn: &Connection,
) -> (
    Vec<Vec<rusqlite::types::Value>>,
    Vec<Vec<rusqlite::types::Value>>,
) {
    let dump = |sql: &str| -> Vec<Vec<rusqlite::types::Value>> {
        let mut stmt = conn.prepare(sql).unwrap();
        let width = stmt.column_count();
        stmt.query_map([], |row| {
            (0..width)
                .map(|i| row.get::<_, rusqlite::types::Value>(i))
                .collect()
        })
        .unwrap()
        .map(Result::unwrap)
        .collect()
    };
    (
        dump("SELECT kind,hour_number,revision,built_revision,format_version,events_total FROM summary_hour ORDER BY kind,hour_number"),
        dump("SELECT kind,hour_number,producer,work_class,currency,nanos,samples FROM summary_cost_frequency ORDER BY 1,2,3,4,5,6"),
    )
}

#[test]
fn workclass_cortexkit_112_113_and_raw() {
    for (case, outside_start) in [("equal-prices", 100), ("different-prices", 10_000)] {
        let mut conn = Connection::open_in_memory().unwrap();
        schema_at_112(&conn);
        crate::test_support::add_plan_credit_schema_for_historical_report(&conn);
        let specs = workclass_fixture(outside_start);
        for (i, s) in specs.iter().enumerate() {
            add_s(&mut conn, &format!("{case}-{i}"), *s);
        }
        build_summaries(&mut conn);

        let before = workclass_tables_snapshot(&conn);
        let live_112 = check_workclass(&conn, &specs, true);
        assert_eq!(
            workclass_tables_snapshot(&conn),
            before,
            "{case}: reads never invalidate summaries at 112"
        );

        apply_migration_113(&conn);
        assert_eq!(
            workclass_tables_snapshot(&conn),
            before,
            "{case}: migration 113 does not touch summary rows"
        );
        assert_eq!(
            check_workclass(&conn, &specs, true),
            live_112,
            "{case}: right after 113 upgrade"
        );
        assert_eq!(workclass_tables_snapshot(&conn), before);

        conn.execute(
            "UPDATE summary_hour SET revision=revision+1 WHERE kind=0 AND hour_number=11",
            [],
        )
        .unwrap();
        assert_eq!(
            check_workclass(&conn, &specs, true),
            live_112,
            "{case}: dirty hour reduced live with origin test"
        );
        build_summaries(&mut conn);
        let rebuilt = check_workclass(&conn, &specs, true);
        assert_eq!(rebuilt, live_112, "{case}: rebuilt");

        let pi_row = rebuilt
            .rows
            .iter()
            .find(|r| {
                r.producer == "pi"
                    && r.work_class.as_deref() == Some("mason")
                    && r.currency.as_deref() == Some("USD")
            })
            .unwrap();
        assert_eq!(
            (
                pi_row.events_total,
                pi_row.cost_sample_n,
                pi_row.p50_nanos,
                pi_row.p90_nanos
            ),
            (13, 13, Some(400), Some(900)),
            "{case}"
        );
        let pi_label = rebuilt
            .producers
            .iter()
            .find(|p| p.producer == "pi")
            .unwrap();
        assert_eq!(
            (
                pi_label.events_total,
                pi_label.events_labelled,
                pi_label.events_unlabelled
            ),
            (13, 13, 0)
        );

        // Only hour 10 is reduced live from usage_event; clean hours 11 and 12 use stored frequencies.
        let (traced, sqls, _) = super::perf_tests::captured(&conn, || {
            work_class_report(&conn, &WorkClassReportRequest {}).unwrap()
        });
        assert_eq!(traced, rebuilt);
        let event_sqls: Vec<_> = sqls.iter().filter(|s| s.contains("usage_event")).collect();
        assert!(!event_sqls.is_empty());
        for sql in &event_sqls {
            assert!(
                sql.contains("occurred_at_ms>=36000000") && sql.contains("occurred_at_ms<39600000"),
                "{case}: non-hour-10 ledger read: {sql}"
            );
        }
        let event_selects: Vec<_> = event_sqls
            .iter()
            .filter(|s| s.contains("SELECT event_key,occurred_at_ms"))
            .collect();
        assert!(!event_selects.is_empty());
        for sql in event_selects {
            assert!(
                sql.contains("runner IS NOT NULL OR producer NOT IN"),
                "{case}: workclass live origin SQL: {sql}"
            );
        }

        // Raw fallback with origin in SQL.
        let mut raw_conn = test_conn();
        for (i, s) in specs.iter().enumerate() {
            add_s(&mut raw_conn, &format!("raw-{i}"), *s);
        }
        assert_eq!(check_workclass(&raw_conn, &specs, false), rebuilt);
        let (base_raw, raw_sqls, _) = super::perf_tests::captured(&raw_conn, || {
            work_class_report_base(&raw_conn, &WorkClassReportRequest {}).unwrap()
        });
        assert_eq!(base_raw, rebuilt);
        let raw_event_sqls: Vec<_> = raw_sqls
            .iter()
            .filter(|s| s.contains("FROM usage_event WHERE"))
            .collect();
        assert!(!raw_event_sqls.is_empty());
        for sql in raw_event_sqls {
            assert!(
                sql.contains("runner IS NOT NULL OR producer NOT IN"),
                "raw workclass origin SQL: {sql}"
            );
        }
    }
}

fn month_start(year: i32, month: u32) -> i64 {
    use chrono::TimeZone;
    chrono::Utc
        .with_ymd_and_hms(year, month, 1, 0, 0, 0)
        .single()
        .unwrap()
        .timestamp_millis()
}

fn covered_quantity(role: &str, units: i64) -> CoveredQuantity {
    CoveredQuantity {
        unit: "token".into(),
        role: role.into(),
        quantity_units: units,
        quantity_exponent: 0,
    }
}

#[test]
fn subscription_cortexkit_counts_and_period_fees() {
    let jan1 = month_start(2024, 1);
    let feb1 = month_start(2024, 2);
    let mar1 = month_start(2024, 3);
    let apr1 = month_start(2024, 4);
    let may1 = month_start(2024, 5);
    let jun1 = month_start(2024, 6);

    let build_fixture = || -> Connection {
        let mut conn = test_conn();
        plan(&conn, PlanLedger::Account, "provider", "acct-1", jan1, None);
        plan(
            &conn,
            PlanLedger::Credential,
            "provider",
            "cred-1",
            jan1,
            None,
        );

        // Jan: only a corrected outside call on account plan (row and fee kept, zero counts).
        let id = add_s(
            &mut conn,
            "jan-out",
            S::new("pi", None, Some(jan1 + 2 * DAY), "unknown", 77, 33).acct("acct-1"),
        );
        correct_to_subscription(&mut conn, &id);

        // Feb: only ordinary outside calls (not subscription_included) -> no row.
        add_s(
            &mut conn,
            "feb-metered",
            S::new("codex", None, Some(feb1 + 2 * DAY), "metered_api", 5, 2)
                .acct("acct-1")
                .priced(123, 100),
        );
        add_s(
            &mut conn,
            "feb-unknown",
            S::new("pi", None, Some(feb1 + 3 * DAY), "unknown", 5, 2).acct("acct-1"),
        );

        // Mar: one managed and one corrected outside covered call on acct-1.
        add_s(
            &mut conn,
            "mar-in",
            S::new(
                "pi",
                Some("thalamus"),
                Some(mar1 + 2 * DAY),
                "subscription_included",
                40,
                20,
            )
            .acct("acct-1")
            .covered(),
        );
        let mar_out = add_s(
            &mut conn,
            "mar-out",
            S::new(
                "claude-code",
                None,
                Some(mar1 + 2 * DAY + 50),
                "unknown",
                91,
                13,
            )
            .acct("acct-1"),
        );
        correct_to_subscription(&mut conn, &mar_out);

        // Apr: only a corrected outside call on credential plan cred-1.
        let apr_out = add_s(
            &mut conn,
            "apr-cred-out",
            S::new("pi", None, Some(apr1 + 2 * DAY), "unknown", 55, 11).cred("cred-1"),
        );
        correct_to_subscription(&mut conn, &apr_out);

        // May: one managed and one corrected outside call on credential plan cred-1.
        add_s(
            &mut conn,
            "may-cred-in",
            S::new(
                "broca",
                Some("broca"),
                Some(may1 + 2 * DAY),
                "subscription_included",
                30,
                12,
            )
            .cred("cred-1")
            .covered(),
        );
        let may_out = add_s(
            &mut conn,
            "may-cred-out",
            S::new(
                "opencode",
                None,
                Some(may1 + 2 * DAY + 10),
                "unknown",
                64,
                22,
            )
            .cred("cred-1"),
        );
        correct_to_subscription(&mut conn, &may_out);

        // June coverage controls (managed counted, paired outside ignored).
        add_s(
            &mut conn,
            "cov-undated-in",
            S::new("broca", Some("broca"), None, "subscription_included", 3, 1).covered(),
        );
        add_s(
            &mut conn,
            "cov-undated-out",
            S::new("gemini", None, None, "subscription_included", 8, 4).covered(),
        );
        add_s(
            &mut conn,
            "cov-unpriced-in",
            S::new(
                "broca",
                Some("broca"),
                Some(jun1 + DAY),
                "subscription_included",
                4,
                2,
            ),
        );
        add_s(
            &mut conn,
            "cov-unpriced-out",
            S::new(
                "pi",
                None,
                Some(jun1 + DAY + 10),
                "subscription_included",
                9,
                3,
            ),
        );
        add_s(
            &mut conn,
            "cov-nomatch-in",
            S::new(
                "broca",
                Some("broca"),
                Some(jun1 + 2 * DAY),
                "subscription_included",
                6,
                3,
            )
            .covered()
            .acct("no-such-plan-account"),
        );
        add_s(
            &mut conn,
            "cov-nomatch-out",
            S::new(
                "pi",
                None,
                Some(jun1 + 2 * DAY + 10),
                "subscription_included",
                12,
                6,
            )
            .covered()
            .acct("no-such-plan-account"),
        );
        conn.execute(
            "INSERT INTO usage_event(event_id,producer,producer_ref,charge_basis,occurred_at_ms,recorded_at_ms,runner) VALUES('cov-zero-in','broca','cov-zero-in','subscription_included',?1,1,'broca'),('cov-zero-out','pi','cov-zero-out','subscription_included',?2,1,NULL)",
            params![jun1 + 3 * DAY, jun1 + 3 * DAY + 10],
        ).unwrap();
        conn
    };

    let fee = crate::subscription::recurring_cost_nanos(2_000, 2).unwrap();
    // Ordered by (plan_ref, provider, start_ms). February and June have no covered plan match -> no row.
    let rows_expected = vec![
        SubscriptionRow {
            provider: "provider".into(),
            account_ref: "acct-1".into(),
            period_start_ms: jan1,
            period_end_ms: feb1,
            plan_cost_nanos: fee,
            covered_events: 0,
            covered_measurements: 0,
            quantities: vec![],
        },
        SubscriptionRow {
            provider: "provider".into(),
            account_ref: "acct-1".into(),
            period_start_ms: mar1,
            period_end_ms: apr1,
            plan_cost_nanos: fee,
            covered_events: 1,
            covered_measurements: 2,
            quantities: vec![
                covered_quantity("input", 40),
                covered_quantity("output", 20),
            ],
        },
    ];
    let credential_expected = vec![
        CredentialSubscriptionRow {
            provider: "provider".into(),
            credential_ref: "cred-1".into(),
            period_start_ms: apr1,
            period_end_ms: may1,
            plan_cost_nanos: fee,
            covered_events: 0,
            covered_measurements: 0,
            quantities: vec![],
        },
        CredentialSubscriptionRow {
            provider: "provider".into(),
            credential_ref: "cred-1".into(),
            period_start_ms: may1,
            period_end_ms: jun1,
            plan_cost_nanos: fee,
            covered_events: 1,
            covered_measurements: 2,
            quantities: vec![
                covered_quantity("input", 30),
                covered_quantity("output", 12),
            ],
        },
    ];
    // Managed subscription events: mar-in, may-cred-in, cov-undated-in, cov-unpriced-in, cov-nomatch-in, cov-zero-in (6 total).
    // Dated with no account among them: may-cred-in, cov-unpriced-in, cov-zero-in (3).
    let coverage_expected = SubscriptionCoverage {
        events_total: 6,
        events_unpriced: 3,
        events_undated: 1,
        zero_measurement_events: 1,
        events_without_account: 3,
        events_covered_by_credential: 1,
    };

    let check = |conn: &Connection, label: &str, summary_path: bool| {
        let req = SubscriptionReportRequest {};
        let got = subscription_report(conn, &req).unwrap();
        let base = subscription_report_base(conn, &req, None).unwrap();
        let hourly_got = hourly::subscription(conn, &req).unwrap();
        assert_eq!(
            hourly_got.is_some(),
            summary_path,
            "{label}: hourly::subscription path availability"
        );
        assert_eq!(base, got, "{label}: base equals served");
        assert_eq!(got.rows, rows_expected, "{label}: rows");
        assert_eq!(
            got.credential_rows, credential_expected,
            "{label}: credential_rows"
        );
        assert_eq!(got.coverage, coverage_expected, "{label}: coverage");
        assert_eq!(
            got.ingest_freshness,
            load_ingest_freshness(conn).unwrap(),
            "{label}: ingest freshness global"
        );
        if let Some(h) = hourly_got {
            assert_eq!(h, got, "{label}: hourly equals base");
        }
    };

    let raw = build_fixture();
    check(&raw, "raw", false);

    let mut clean = build_fixture();
    build_summaries(&mut clean);
    check(&clean, "clean", true);

    clean
        .execute(
            "UPDATE summary_hour SET revision=revision+1 WHERE kind=0 AND hour_number=?1",
            [((mar1 + 2 * DAY) / HOUR)],
        )
        .unwrap();
    check(&clean, "dirty-march-hour", true);
}

#[test]
fn attribution_pending_and_undated_follow_the_selected_origin() {
    let mut conn = test_conn();
    rate(&conn, "A", 1_000_000_000);
    add_s(
        &mut conn,
        "dated-managed",
        S::new("pi", Some("thalamus"), Some(20), "unknown", 7, 3),
    );
    add_s(
        &mut conn,
        "pending-outside",
        S::new("codex", None, Some(HOUR + 10), "unknown", 5, 2).model("pending-model"),
    );
    add_s(
        &mut conn,
        "undated-outside",
        S::new("pi", None, None, "unknown", 4, 2),
    );

    let check = |conn: &Connection| {
        let report = |origin| spend_q(conn, origin, &["alfonso", "model"], "day", None, json!({}));
        let managed = report(None);
        assert_eq!(managed, report(Some("cortexkit")), "explicit default");
        let outside = report(Some("unmanaged"));
        for (report, first_ms, input, listed, pending, undated) in [
            (&managed, 20, 7, 13_000, 0, 0),
            (&outside, HOUR + 10, 5, 0, 1, 1),
        ] {
            assert_eq!(events_of(report), 1, "dated calls: {report}");
            assert_eq!(token_of(report, "input"), input, "{report}");
            assert_eq!(report["first_recorded_ms"], first_ms);
            assert_eq!(list_of(report), listed, "{report}");
            assert_eq!(
                report["totals"][0]["list_value"]["not_yet_valued_hours"],
                pending
            );
            assert_eq!(report["undated"]["events_undated"], undated);
            assert_eq!(report["undated"]["events_report_total"], 1 + undated);
            assert_eq!(report["attribution_coverage"]["unattributed_calls"], 1);
            assert_eq!(
                report["rate_staleness"]["measurements_total"],
                (1 + undated) * 2
            );
            assert_eq!(
                report["undated"]["reasons"].get("missing_occurred_at"),
                (undated != 0).then(|| json!(undated)).as_ref()
            );
        }
    };
    check(&conn);
    build_all(&mut conn);
    check(&conn);
}

#[test]
fn pending_hours_origin_scoped_and_module_entry_default() {
    let mut conn = test_conn();
    for (id, p, r, at) in [
        ("h0-out", "pi", None, 10_i64),
        ("h0-in", "pi", Some("thalamus"), 20),
        ("h1-out-only", "codex", None, HOUR + 10),
    ] {
        add_s(
            &mut conn,
            id,
            S::new(p, r, Some(at), "unknown", 5, 3).model("pending-model"),
        );
    }
    let call_in_zone = |conn: &Connection, origin: Option<&str>| {
        let request: ReportRequest = serde_json::from_value(json!({
            "grouping": [], "grain": "day", "timezone": "UTC", "from_ms": 0, "to_ms": DAY, "where": with_origin(json!({}), origin)
        })).unwrap();
        let tx = conn.unchecked_transaction().unwrap();
        serde_json::to_value(spend_report_in_zone(&tx, &request, NOW, chrono_tz::UTC).unwrap())
            .unwrap()
    };
    let default_managed = call_in_zone(&conn, None);
    assert_eq!(
        default_managed,
        call_in_zone(&conn, Some("cortexkit")),
        "module entry default equals explicit cortexkit"
    );
    assert_eq!(events_of(&default_managed), 1);
    assert_eq!(events_of(&call_in_zone(&conn, Some("unmanaged"))), 2);
    assert_eq!(default_managed["totals"].as_array().unwrap().len(), 1);
    assert_eq!(
        default_managed["totals"][0]["list_value"]["not_yet_valued_hours"].as_u64(),
        Some(1),
        "only hour 0 has pending managed calls"
    );
    assert_eq!(
        call_in_zone(&conn, Some("unmanaged"))["totals"][0]["list_value"]["not_yet_valued_hours"]
            .as_u64(),
        Some(2),
        "both hours have pending unmanaged calls"
    );
    assert_eq!(
        default_managed["totals"][0]["list_value"]["nanos"].as_i64(),
        Some(0)
    );

    build_summaries(&mut conn);
    assert_eq!(events_of(&call_in_zone(&conn, None)), 1);
    assert_eq!(events_of(&call_in_zone(&conn, Some("unmanaged"))), 2);
}
