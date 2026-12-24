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

#[test]
fn audit18_run_list_omits_only_the_overflowing_token_total() {
    let mut conn = overflowing_run();
    let request = ListRequest {
        from_ms: 0,
        to_ms: 2 * HOUR_MS,
        harness: None,
        limit: None,
        after: None,
    };
    for built in [false, true] {
        if built {
            fill(&mut conn);
        }
        let result = list(&conn, &request).unwrap();
        assert_eq!(result.rows.len(), 1);
        let row = &result.rows[0];
        assert_eq!(row.steps, 4);
        for tokens in [&row.tokens, &row.models[0].tokens, &result.totals.tokens] {
            let json = serde_json::to_value(tokens).unwrap();
            assert!(json.get("input").is_none());
            assert_eq!(json["output"], 12);
        }
        assert_eq!(row.cost.pending_measurements, 8);
    }
}

#[test]
fn audit18_run_detail_omits_only_the_overflowing_token_total() {
    let mut conn = overflowing_run();
    let request = DetailRequest {
        key: RunKey::Session {
            harness: "opencode".into(),
            session: "overflow-session".into(),
        },
        limit: None,
        after: None,
    };
    for built in [false, true] {
        if built {
            fill(&mut conn);
        }
        let result = detail(&conn, &request).unwrap();
        let json = serde_json::to_value(&result.totals.tokens).unwrap();
        assert!(json.get("input").is_none());
        assert_eq!(json["output"], 12);
        assert_eq!(result.items.len(), 4);
        assert_eq!(
            result.items[0].measurements[0]
                .quantity
                .as_ref()
                .unwrap()
                .units,
            i64::MAX
        );
        assert_eq!(result.totals.cost.pending_measurements, 8);
    }
}

fn overflowing_run() -> Connection {
    let mut conn = conn();
    for (at, input) in [
        (1, i64::MAX),
        (2, i64::MAX),
        (3, i64::MAX),
        (HOUR_MS + 1, 7),
    ] {
        let request = serde_json::from_value(json!({
            "producer":"opencode","producer_ref":format!("overflow-{at}"),
            "session":"overflow-session","occurred_at_ms":at,
            "provider":"provider","model":"model","charge_basis":"metered_api","measurements":[
                {"role":"input","unit":"token","kind":"billed","source":"fixture","quantity_units":input,"quantity_exponent":0},
                {"role":"output","unit":"token","kind":"billed","source":"fixture","quantity_units":3,"quantity_exponent":0}
            ]
        })).unwrap();
        ingest::record_event(&mut conn, &request, 1).unwrap();
    }
    conn
}

/// OpenCode's own summary of a chat is spending of the session, so its tokens
/// and cost count and it is listed. It is no step of the chat and no reply.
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
    for built in [false, true] {
        if built {
            fill(&mut conn);
        }
        let result = list(
            &conn,
            &ListRequest {
                from_ms: 0,
                to_ms: 2 * HOUR_MS,
                harness: None,
                limit: None,
                after: None,
            },
        )
        .unwrap();
        assert_eq!(result.totals.steps, 1);
        assert_eq!(result.totals.tokens.input, Some(1_210));
        let row = &result.rows[0];
        assert_eq!((row.steps, row.last_at_ms), (1, HOUR_MS + 1));
        assert_eq!(row.cost.pending_measurements, 3);
        let models = row
            .models
            .iter()
            .map(|model| (model.model.as_deref(), model.steps, model.tokens.input))
            .collect::<Vec<_>>();
        assert_eq!(
            models,
            [(None, 0, Some(700)), (Some("model"), 1, Some(510))]
        );

        let request = DetailRequest {
            key: row.key.clone(),
            limit: None,
            after: None,
        };
        let detail = detail(&conn, &request).unwrap();
        assert_eq!(detail.totals.tokens.input, Some(1_210));
        let refs = detail.items.iter().map(|item| item.step_ref.as_deref());
        assert_eq!(
            refs.collect::<Vec<_>>(),
            [
                Some("msg_reply"),
                Some("compaction:msg_summary"),
                Some("compaction:msg_failed")
            ]
        );
    }
}

#[test]
fn runs_observed_only_readings_are_unpriced_not_pending_or_free() {
    let mut c = conn();
    observed_record(&mut c, 1);
    let q = ListRequest {
        from_ms: 0,
        to_ms: HOUR_MS,
        harness: None,
        limit: None,
        after: None,
    };
    let scanned = list(&c, &q).unwrap();
    let expected = Cost {
        unpriced_measurements: 2,
        unpriced_by_reason: BTreeMap::from([("observed_only".into(), 2)]),
        ..Cost::default()
    };
    assert_eq!(scanned.rows[0].cost.pending_measurements, 0);
    assert_eq!(scanned.rows[0].cost, expected);
    assert_eq!(scanned.totals.cost, expected);
    fill(&mut c);
    assert_eq!(
        serde_json::to_vec(&list(&c, &q).unwrap()).unwrap(),
        serde_json::to_vec(&scanned).unwrap()
    );
    c.execute("UPDATE summary_hour SET format_version=?1", [FORMAT - 1])
        .unwrap();
    c.execute(
        "UPDATE summary_run_cell SET pending=2,unpriced=0,reasons='{}'",
        [],
    )
    .unwrap();
    assert_eq!(
        serde_json::to_vec(&list(&c, &q).unwrap()).unwrap(),
        serde_json::to_vec(&scanned).unwrap()
    );
    let d = detail(
        &c,
        &DetailRequest {
            key: RunKey::Session {
                harness: "opencode".into(),
                session: "observed-session".into(),
            },
            limit: None,
            after: None,
        },
    )
    .unwrap();
    assert_eq!(d.totals.cost, expected);
    assert_eq!(d.items[0].measurements.len(), 2);
    for m in &d.items[0].measurements {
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
// then add ordinary integers. It never reads stored summaries or calls the Runs list or detail code.
#[derive(Default)]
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
    fn cost(&self) -> Value {
        json!({"priced":self.priced,"covered_measurements":self.covered,"unpriced_measurements":self.unpriced,"pending_measurements":self.pending,"unpriced_by_reason":self.reasons})
    }
}
fn oracle(c: &Connection, q: &ListRequest) -> Value {
    type Group = (RunKey, Option<String>, Option<String>);
    let mut groups: BTreeMap<Group, (i64, i64, Figures)> = BTreeMap::new();
    let mut stmt=c.prepare("SELECT event_key,producer,session,run_ref,flow_ref,provider,model,occurred_at_ms FROM usage_event WHERE occurred_at_ms>=?1 AND occurred_at_ms<?2 AND (?3 IS NULL OR producer=?3)").unwrap();
    let mut rows = stmt.query(params![q.from_ms, q.to_ms, q.harness]).unwrap();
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
    let mut rows: BTreeMap<RunKey, (i64, i64, Figures, Vec<Value>)> = BTreeMap::new();
    for ((key, p, m), (first, last, f)) in groups {
        let row = rows
            .entry(key)
            .or_insert_with(|| (first, last, Figures::default(), vec![]));
        row.0 = row.0.min(first);
        row.1 = row.1.max(last);
        row.2.add(&f);
        row.3.push(
            json!({"provider":p,"model":m,"steps":f.steps,"tokens":f.tokens,"cost":f.cost()}),
        );
    }
    let mut all = Figures::default();
    let population = rows.len();
    let mut values = Vec::new();
    for (key, (first, last, f, models)) in rows {
        all.add(&f);
        let mut row = json!({"key":key,"first_at_ms":first,"last_at_ms":last,"steps":f.steps,"tokens":f.tokens,"cost":f.cost(),"models":models,"pricing_unit":match &key {RunKey::Session{harness,..}if harness=="goose"=>"session_total",RunKey::Session{..}=>"step",_=>"run_segment"}});
        if let RunKey::Run { run_id, .. } = &key {
            let label: Option<String> = c
                .query_row(
                    "SELECT max(session) FROM usage_event WHERE producer='broca' AND run_ref=?1",
                    [run_id],
                    |r| r.get(0),
                )
                .unwrap();
            if let Some(label) = label {
                row["session"] = json!(label);
            }
        }
        if matches!(key, RunKey::Flow { .. }) {
            row["work_class"] = json!("synthetic-batch");
        }
        values.push((serde_json::to_string(&key).unwrap(), row));
    }
    values.sort_by(|(ak, a), (bk, b)| {
        b["last_at_ms"]
            .as_i64()
            .cmp(&a["last_at_ms"].as_i64())
            .then(ak.cmp(bk))
    });
    let values: Vec<_> = values.into_iter().map(|(_, value)| value).collect();
    json!({"rows":values,"totals":{"rows":population,"steps":all.steps,"tokens":all.tokens,"cost":all.cost()}})
}

#[test]
fn runs_random_base_totals_are_byte_identical_filled_dirty_and_partial() {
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
    let query = |from, to, h| ListRequest {
        from_ms: from,
        to_ms: to,
        harness: h,
        limit: Some(200),
        after: None,
    };
    for built in [false, true] {
        if built {
            fill(&mut c);
        }
        for q in [
            query(-HOUR_MS, 4 * HOUR_MS, None),
            query(-123, 12_345_678, None),
            query(-HOUR_MS, 4 * HOUR_MS, Some("opencode".into())),
        ] {
            assert_eq!(
                serde_json::to_vec(&serde_json::to_value(list(&c, &q).unwrap()).unwrap()).unwrap(),
                serde_json::to_vec(&oracle(&c, &q)).unwrap()
            );
        }
    }
    c.execute("INSERT OR IGNORE INTO summary_dirty_hour SELECT kind,hour_number FROM summary_hour WHERE hour_number%2=0",[]).unwrap();
    let q = query(-HOUR_MS, 4 * HOUR_MS, None);
    assert_eq!(
        serde_json::to_value(list(&c, &q).unwrap()).unwrap(),
        oracle(&c, &q)
    );
}

#[test]
fn runs_reprice_states_detail_and_audit_restore_current_money() {
    let mut c = conn();
    let id = record(&mut c, 7, "priced", Some(1));
    record(&mut c, 2, "covered", Some(2));
    record(&mut c, 9, "unpriced", Some(3));
    record(&mut c, 3, "pending", None);
    fill(&mut c);
    let q = ListRequest {
        from_ms: 0,
        to_ms: HOUR_MS,
        harness: None,
        limit: None,
        after: None,
    };
    let before = list(&c, &q).unwrap();
    assert_eq!(before.totals.cost.priced["USD"], 85);
    assert_eq!(before.totals.cost.covered_measurements, 5);
    assert_eq!(before.totals.cost.unpriced_measurements, 5);
    charge(&mut c, &id, "priced", 2, Some(31), "USD");
    assert_eq!(list(&c, &q).unwrap().totals.cost.priced["USD"], 155);
    fill(&mut c);
    assert_eq!(list(&c, &q).unwrap().totals.cost.priced["USD"], 155);
    let d = detail(
        &c,
        &DetailRequest {
            key: RunKey::Session {
                harness: "opencode".into(),
                session: "ses_synthetic_3".into(),
            },
            limit: None,
            after: None,
        },
    )
    .unwrap();
    assert_eq!(d.totals.cost.pending_measurements, 5);
    assert_eq!(d.items[0].occurred_at_ms, None);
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
    assert_eq!(
        serde_json::to_value(list(&c, &q).unwrap()).unwrap(),
        oracle(&c, &q)
    );
}

#[test]
fn runs_cursors_cover_every_row_and_item_once_and_bind_the_request() {
    let mut c = conn();
    for i in 0..70 {
        record(&mut c, i, "pending", Some(i64::from(i % 4)));
    }
    fill(&mut c);
    let mut q = ListRequest {
        from_ms: 0,
        to_ms: HOUR_MS,
        harness: None,
        limit: Some(3),
        after: None,
    };
    let mut keys = std::collections::BTreeSet::new();
    let mut totals = None;
    loop {
        let page = list(&c, &q).unwrap();
        if let Some(total) = &totals {
            assert_eq!(total, &page.totals);
        } else {
            totals = Some(page.totals.clone());
        }
        for row in page.rows {
            assert!(keys.insert(key_text(&row.key).unwrap()));
        }
        q.after = page.next;
        if q.after.is_none() {
            break;
        }
    }
    assert_eq!(u64::try_from(keys.len()).unwrap(), totals.unwrap().rows);
    q.after = list(
        &c,
        &ListRequest {
            after: None,
            ..q.clone()
        },
    )
    .unwrap()
    .next;
    q.to_ms -= 1;
    assert!(matches!(
        list(&c, &q),
        Err(Error::Refusal("invalid_request"))
    ));
    let key = RunKey::Session {
        harness: "opencode".into(),
        session: "ses_synthetic_3".into(),
    };
    let mut req = DetailRequest {
        key,
        limit: Some(1),
        after: None,
    };
    let mut refs = std::collections::BTreeSet::new();
    let whole_measurements:u64=c.query_row("SELECT count(*) FROM measurement m JOIN usage_event e USING(event_key) WHERE e.producer='opencode' AND e.session='ses_synthetic_3'",[],|r|read_sql_integer(r, 0)).unwrap();
    assert!(whole_measurements > 5);
    loop {
        let page = detail(&c, &req).unwrap();
        assert_eq!(page.totals.cost.pending_measurements, whole_measurements);
        for item in page.items {
            assert!(refs.insert(item.step_ref.unwrap()));
        }
        req.after = page.next;
        if req.after.is_none() {
            break;
        }
    }
    let expected:i64=c.query_row("SELECT count(*) FROM usage_event WHERE producer='opencode' AND session='ses_synthetic_3'",[],|r|r.get(0)).unwrap();
    assert_eq!(i64::try_from(refs.len()).unwrap(), expected);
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
fn runs_query_plans_seek_base_ranges_and_batched_keys_without_statistics() {
    let c = conn();
    let clean = "c.kind=0 AND c.hour_number BETWEEN 0 AND 720 AND c.hour_number NOT IN (12)";
    let p = plan(
        &c,
        &fallback_maxima_sql(clean, &["synthetic-a".into(), "synthetic-b".into()]),
    );
    assert!(
        p.contains("SEARCH c USING INDEX summary_run_key_time (run_key=?"),
        "{p}"
    );
    assert!(!p.contains("summary_run_activity"));
    for (filter, index) in [
        (
            "occurred_at_ms>=0 AND occurred_at_ms<3600000",
            "usage_event_summary_time",
        ),
        (
            "session=?1 AND producer=?2 ORDER BY occurred_at_ms,event_key LIMIT 201",
            "usage_event_session_time",
        ),
        (
            "run_ref=?1 AND producer=?2 ORDER BY occurred_at_ms,event_key LIMIT 201",
            "usage_event_run_time",
        ),
        (
            "flow_ref=?1 AND producer=?2 ORDER BY occurred_at_ms,event_key LIMIT 201",
            "usage_event_flow_time",
        ),
    ] {
        let p = plan(
            &c,
            &base_sql(&format!(
                "SELECT * FROM usage_event INDEXED BY {index} WHERE {filter}"
            )),
        );
        assert!(p.contains(index), "{p}");
        assert!(p.contains("SEARCH usage_event"), "{p}");
        assert!(!p.contains("SCAN usage_event"), "{p}");
        assert!(!p.contains("SCAN m"), "{p}");
    }
    let p=plan(&c,&format!("SELECT run_key FROM summary_run_cell c INDEXED BY summary_run_activity WHERE {clean} ORDER BY last_ms DESC,run_key LIMIT 51"));
    assert!(p.contains("summary_run_activity"));
    assert!(!p.contains("TEMP B-TREE"), "{p}");
    // The distinct-run count seeks the clean range through the primary key
    // and groups it in a temporary B-tree. It used to force the run-key
    // index, which has no range on hours and so walked every summarised hour.
    let p = plan(&c, &distinct_runs_sql(clean));
    assert!(
        p.contains("SEARCH c USING PRIMARY KEY (kind=? AND hour_number>? AND hour_number<?)"),
        "{p}"
    );
    assert!(!p.contains("usage_event"));
    let request = ListRequest {
        from_ms: 0,
        to_ms: 721 * HOUR_MS,
        harness: None,
        limit: None,
        after: None,
    };
    let p = plan(&c, &candidates_sql(clean, &request, "1"));
    assert!(
        p.contains("summary_run_activity (kind=? AND last_ms>? AND last_ms<?)"),
        "{p}"
    );
    let p = plan(
        &c,
        &key_hour_seek_sql("session=?1 AND producer=?2", "usage_event_session_time"),
    );
    assert!(
        p.contains("usage_event_session_time (session=? AND occurred_at_ms>?)"),
        "{p}"
    );
    assert!(
        !p.lines()
            .any(|line| line.trim() == "SCAN summary_hour" || line.trim() == "SCAN h"),
        "{p}"
    );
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
    let q = ListRequest {
        from_ms: 0,
        to_ms: HOUR_MS,
        harness: None,
        limit: None,
        after: None,
    };
    for clean in [false, true] {
        if clean {
            fill(&mut c);
        }
        let reply = list(&c, &q).unwrap();
        assert_eq!(reply.totals.tokens.input, Some(10));
        assert_eq!(reply.totals.tokens.output, None);
        assert_eq!(reply.totals.tokens.reasoning, Some(2));
        assert_eq!(reply.totals.cost.pending_measurements, 3);
    }
    let reply = detail(
        &c,
        &DetailRequest {
            key: RunKey::Session {
                harness: "opencode".into(),
                session: "ses_decimal".into(),
            },
            limit: None,
            after: None,
        },
    )
    .unwrap();
    assert!(reply.items[0]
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
    let reply = list(
        &c,
        &ListRequest {
            from_ms: 0,
            to_ms: HOUR_MS,
            harness: None,
            limit: None,
            after: None,
        },
    )
    .unwrap();
    assert_eq!(reply.totals.tokens.input, Some(u64::MAX - 1));
    let representation: String = c
        .query_row("SELECT typeof(input) FROM summary_run_cell", [], |r| {
            r.get(0)
        })
        .unwrap();
    assert_eq!(representation, "text");
}
#[test]
fn runs_emitted_long_cursors_empty_keys_and_undated_boundaries_round_trip() {
    let mut c = conn();
    let long = "x".repeat(5000);
    for (i, session, time) in [
        (0, "", None),
        (1, "", None),
        (2, "", Some(2)),
        (3, long.as_str(), Some(3)),
        (4, long.as_str(), Some(4)),
        (5, "z", Some(1)),
    ] {
        edge(&mut c, &format!("edge-{i}"), session, time, vec![]);
    }
    fill(&mut c);
    for session in ["", long.as_str()] {
        let mut q = DetailRequest {
            key: RunKey::Session {
                harness: "opencode".into(),
                session: session.into(),
            },
            limit: Some(1),
            after: None,
        };
        let mut times = vec![];
        loop {
            let reply = detail(&c, &q).unwrap();
            times.extend(reply.items.into_iter().map(|i| i.occurred_at_ms));
            q.after = reply.next;
            if q.after.is_none() {
                break;
            }
        }
        if session.is_empty() {
            assert_eq!(times, vec![None, None, Some(2)]);
        } else {
            assert_eq!(times, vec![Some(3), Some(4)]);
        }
    }
    let mut q = ListRequest {
        from_ms: 0,
        to_ms: HOUR_MS,
        harness: None,
        limit: Some(1),
        after: None,
    };
    let mut seen = 0;
    loop {
        let reply = list(&c, &q).unwrap();
        seen += reply.rows.len();
        q.after = reply.next;
        if q.after.is_none() {
            break;
        }
    }
    assert_eq!(seen, 3);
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
    let q = ListRequest {
        from_ms: 0,
        to_ms: HOUR_MS,
        harness: None,
        limit: None,
        after: None,
    };
    // The current reader and reducer need the current schema. Check the v34
    // dirty marker before later migrations can requeue hours themselves.
    for migration in &crate::store::MIGRATIONS[34..] {
        c.execute_batch(migration.statements).unwrap();
    }
    let before = serde_json::to_value(list(&c, &q).unwrap()).unwrap();
    fill(&mut c);
    assert_eq!(before, serde_json::to_value(list(&c, &q).unwrap()).unwrap());
}

unsafe extern "C" fn trace_sql(
    _: u32,
    context: *mut std::ffi::c_void,
    statement: *mut std::ffi::c_void,
    _: *mut std::ffi::c_void,
) -> std::ffi::c_int {
    unsafe {
        let sql = rusqlite::ffi::sqlite3_sql(statement.cast());
        if !sql.is_null() {
            let sql = std::ffi::CStr::from_ptr(sql).to_string_lossy();
            if sql.starts_with("SELECT") || sql.starts_with("WITH") {
                (*context.cast::<Vec<String>>()).push(sql.into_owned());
            }
        }
    }
    0
}
#[test]
fn runs_actual_list_and_detail_queries_never_scan_base_events_or_measurements() {
    let mut c = conn();
    for i in 0..30 {
        record(&mut c, i, "pending", Some(i64::from(i) * 100));
    }
    fill(&mut c);
    let mut statements = Box::new(Vec::<String>::new());
    // Capture statements prepared by the real reads, not a parallel test query.
    unsafe {
        rusqlite::ffi::sqlite3_trace_v2(
            c.handle(),
            rusqlite::ffi::SQLITE_TRACE_STMT,
            Some(trace_sql),
            std::ptr::from_mut(statements.as_mut()).cast(),
        );
    }
    for (from, to) in [(0, HOUR_MS), (1, HOUR_MS - 1)] {
        list(
            &c,
            &ListRequest {
                from_ms: from,
                to_ms: to,
                harness: None,
                limit: Some(2),
                after: None,
            },
        )
        .unwrap();
    }
    detail(
        &c,
        &DetailRequest {
            key: RunKey::Session {
                harness: "opencode".into(),
                session: "ses_synthetic_3".into(),
            },
            limit: Some(1),
            after: None,
        },
    )
    .unwrap();
    unsafe {
        rusqlite::ffi::sqlite3_trace_v2(c.handle(), 0, None, std::ptr::null_mut());
    }
    assert!(statements.len() > 12);
    for sql in statements.iter() {
        let p = plan(&c, sql);
        assert!(!p.contains("SCAN usage_event"), "{sql}\n{p}");
        assert!(!p.contains("SCAN m"), "{sql}\n{p}");
    }
}

/// Thirty real events in the first hours, summarised, plus `extra` clean
/// summary hours far later. Those later hours carry one run cell each when
/// `cells` is set. None of them is inside the ranges or keys read below.
fn later_summary_history(extra: i64, cells: bool) -> Connection {
    let mut c = conn();
    for i in 0..30 {
        record(&mut c, i, "priced", Some(i64::from(i) * HOUR_MS / 5));
    }
    fill(&mut c);
    c.execute_batch(&format!(
        "WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i+1 FROM n WHERE i<{extra})
         INSERT INTO summary_hour(kind,hour_number,revision,built_revision,format_version,events_total)
         SELECT 0,100000+i,1,1,{FORMAT},1 FROM n;"
    ))
    .unwrap();
    if cells {
        c.execute_batch(
            "INSERT INTO summary_run_cell
             SELECT c.kind,h.hour_number,'{\"later\":'||h.hour_number||'}',c.provider,c.model,
                    h.hour_number*3600000,h.hour_number*3600000,c.steps,c.input,c.output,c.reasoning,
                    c.cache_read,c.cache_write,c.priced,c.covered,c.unpriced,c.pending,c.reasons,c.session,c.work_class
             FROM (SELECT * FROM summary_run_cell LIMIT 1) c
             CROSS JOIN summary_hour h WHERE h.hour_number>=100000;",
        )
        .unwrap();
    }
    c
}

#[test]
fn runs_list_of_an_old_range_skips_later_summary_cells() {
    let request = ListRequest {
        from_ms: 0,
        to_ms: 24 * HOUR_MS,
        harness: None,
        limit: Some(2),
        after: None,
    };
    let mut steps = Vec::new();
    let mut replies = Vec::new();
    for extra in [200, 2_000] {
        let c = later_summary_history(extra, true);
        let counter = crate::store::VmCounter::start(&c);
        let reply = list(&c, &request).unwrap();
        steps.push(counter.steps());
        assert_eq!(reply.rows.len(), 2);
        assert!(reply.next.is_some());
        replies.push(serde_json::to_value(reply).unwrap());
    }
    assert_eq!(replies[0], replies[1]);
    assert!(
        steps[1] < steps[0] + 100,
        "runs list VM steps grew with later summary cells: {steps:?}"
    );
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
    let key = RunKey::Run {
        harness: "broca".into(),
        run_id: "old-run".into(),
    };
    for built in [false, true] {
        if built {
            fill(&mut conn);
            let rebuilt = state(&conn);
            assert_eq!(rebuilt[1], before[1]);
            assert_eq!(rebuilt[0].1, rebuilt[0].2);
        }
        let detail = detail(
            &conn,
            &DetailRequest {
                key: key.clone(),
                limit: None,
                after: None,
            },
        )
        .unwrap();
        assert_eq!(detail.totals.tokens.output, Some(100));
        assert_eq!(detail.totals.tokens.reasoning, Some(30));
        let list = list(
            &conn,
            &ListRequest {
                from_ms: 0,
                to_ms: HOUR_MS,
                harness: None,
                limit: None,
                after: None,
            },
        )
        .unwrap();
        assert_eq!(list.totals.tokens.output, Some(100));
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

#[test]
fn ledger_regression_run_detail_skips_unrelated_stale_hours() {
    let request = DetailRequest {
        key: RunKey::Session {
            harness: "opencode".into(),
            session: "ses_synthetic_3".into(),
        },
        limit: Some(2),
        after: None,
    };
    let measure = |history| {
        let conn = later_summary_history(history, false);
        conn.execute_batch(
            "INSERT INTO summary_dirty_hour SELECT kind,hour_number FROM summary_hour WHERE hour_number=0 OR hour_number>100000;",
        ).unwrap();
        let counter = crate::store::VmCounter::start(&conn);
        let reply = serde_json::to_value(detail(&conn, &request).unwrap()).unwrap();
        (reply, counter.steps())
    };
    let (small, small_steps) = measure(100);
    let (large, large_steps) = measure(1_000);
    assert_eq!(small, large);
    assert!(small["items"]
        .as_array()
        .is_some_and(|items| !items.is_empty()));
    eprintln!(
        "run detail VM steps with 100/1,000 unrelated stale hours: {small_steps}/{large_steps}"
    );
    assert!(
        large_steps <= small_steps + 100,
        "detail walked the stale backlog"
    );
}

#[test]
fn runs_detail_finds_unclean_hours_without_reading_every_hour() {
    let request = DetailRequest {
        key: RunKey::Session {
            harness: "opencode".into(),
            session: "ses_synthetic_3".into(),
        },
        limit: Some(2),
        after: None,
    };
    let mut steps = Vec::new();
    let mut replies = Vec::new();
    for extra in [200, 2_000] {
        let c = later_summary_history(extra, false);
        let counter = crate::store::VmCounter::start(&c);
        let reply = detail(&c, &request).unwrap();
        steps.push(counter.steps());
        replies.push(serde_json::to_value(reply).unwrap());
    }
    assert_eq!(replies[0], replies[1]);
    assert!(
        steps[1] < steps[0] + 100,
        "runs detail VM steps grew with clean summary hours: {steps:?}"
    );
    // A dirty hour and a stale-format hour are both still found, and the
    // totals reduced from the ledger for them match the summarised ones.
    let c = later_summary_history(10, false);
    let clean = serde_json::to_value(detail(&c, &request).unwrap()).unwrap();
    c.execute_batch(
        "INSERT INTO summary_dirty_hour VALUES(0,0);
         UPDATE summary_hour SET format_version=1 WHERE kind=0 AND hour_number=1;",
    )
    .unwrap();
    let stale = stale_key_hours(
        &c,
        "session=?1 AND producer=?2",
        "usage_event_session_time",
        "ses_synthetic_3",
        "opencode",
    )
    .unwrap();
    assert_eq!(stale, vec![(0, 0)]);
    assert_eq!(
        serde_json::to_value(detail(&c, &request).unwrap()).unwrap(),
        clean
    );
}

/// A Goose chat's costs belong to its single requests, unless some of its usage
/// is only known as a total.
#[test]
fn a_goose_chat_is_priced_per_step_unless_it_has_a_total() {
    let mut c = conn();
    for (time, chat, reference) in [
        (1, "new", "new:1785542400:7"),
        (2, "new", "new:1785542401:8"),
        (3, "old", "old"),
        (4, "both", "both"),
        (5, "both", "both:1785542400:9"),
    ] {
        let request = serde_json::from_value(json!({
            "producer":"goose","producer_lineage":chat,"producer_ref":reference,"session":chat,
            "occurred_at_ms":time,"charge_basis":"unknown","measurements":[]
        }))
        .unwrap();
        ingest::record_event(&mut c, &request, 1).unwrap();
    }
    let rows = list(
        &c,
        &serde_json::from_value(json!({"from_ms":0,"to_ms":10})).unwrap(),
    )
    .unwrap()
    .rows;
    let units: Vec<_> = rows
        .iter()
        .map(|row| {
            let request: DetailRequest = serde_json::from_value(json!({"key":row.key})).unwrap();
            let detail = detail(&c, &request).unwrap();
            assert_eq!(detail.pricing_unit, row.pricing_unit);
            let RunKey::Session { session, .. } = &row.key else {
                panic!("{:?}", row.key);
            };
            (session.as_str(), row.pricing_unit.as_str())
        })
        .collect();
    assert_eq!(
        units,
        [
            ("both", "session_total"),
            ("old", "session_total"),
            ("new", "step")
        ]
    );
}
