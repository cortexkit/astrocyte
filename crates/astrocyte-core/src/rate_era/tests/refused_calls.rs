use super::*;
use crate::ingest::{record_event, EventRecordRequest};
use crate::pricing::{
    commit_reprice_in_tx, read_reprice_in_tx, resolve_reprice, PricingOrigin, RepricePlan,
};
use crate::test_support::{priced_era, TempStoreDirectory, TimelineCatalog, SEPTEMBER_1_MS};
use serde_json::json;

const DOLLAR: i64 = 1_000_000_000;
const HOUR: i64 = 3_600_000;
const DAY: i64 = 24 * HOUR;
const START: i64 = SEPTEMBER_1_MS + 35 * DAY;

fn absent(from_ms: i64, until_ms: i64) -> Value {
    json!({"from_ms":from_ms,"until_ms":until_ms,"state":"absent"})
}

fn new_model(dollars: i64) -> Value {
    json!({"rate.input": [absent(0, START), priced_era(START, None, dollars * DOLLAR)]})
}

struct Ledger {
    conn: Connection,
    version: i64,
}

type Charge = (String, Option<i64>, Option<String>);

fn priced(nanos: i64) -> Charge {
    ("priced".into(), Some(nanos), None)
}

fn refused(reason: &str) -> Charge {
    ("unpriced".into(), None, Some(reason.into()))
}

impl Ledger {
    fn new() -> Self {
        Self {
            conn: conn(),
            version: 0,
        }
    }

    fn call(&mut self, provider: &str, model: &str, at_ms: i64) -> String {
        let reference = format!("{provider}/{model}/{at_ms}");
        let request: EventRecordRequest = serde_json::from_value(json!({
            "producer":"opencode","producer_ref":reference,"provider":provider,"model":model,
            "occurred_at_ms":at_ms,"charge_basis":"metered_api",
            "measurements":[{"role":"input","unit":"token","kind":"billed","source":"fixture",
                "quantity_units":1_000_000,"quantity_exponent":0}],
        }))
        .unwrap();
        record_event(&mut self.conn, &request, at_ms)
            .unwrap()
            .event_id
    }

    fn plan(&self, event_id: &str) -> RepricePlan {
        let tx = self.conn.unchecked_transaction().unwrap();
        read_reprice_in_tx(&tx, event_id).unwrap()
    }

    fn commit(&self, plan: &RepricePlan, catalog: &CatalogClient) {
        let resolved = resolve_reprice(plan, catalog).unwrap();
        let tx = self.conn.unchecked_transaction().unwrap();
        commit_reprice_in_tx(&tx, plan, &resolved, 1, PricingOrigin::PricingPass).unwrap();
        tx.commit().unwrap();
    }

    fn queued(&self) -> Vec<String> {
        self.conn.prepare(
            "SELECT event_id FROM pricing_pending JOIN usage_event USING(event_key) ORDER BY event_key"
        ).unwrap().query_map([], |row| row.get(0)).unwrap().collect::<Result<_, _>>().unwrap()
    }

    fn price(&self, catalog: &CatalogClient) {
        for id in self.queued() {
            self.commit(&self.plan(&id), catalog);
        }
    }

    fn retry_due(&self) {
        let tx = self.conn.unchecked_transaction().unwrap();
        retry_refused_calls_if_due(&tx).unwrap();
        tx.commit().unwrap();
    }

    fn learn(&mut self, catalog: &CatalogClient) {
        self.version += 1;
        discover(&self.conn, 1_000).unwrap();
        prepare(&self.conn, self.version).unwrap();
        for _ in 0..10 {
            let models = pending(&self.conn, 100).unwrap();
            if models.is_empty() {
                self.retry_due();
                return;
            }
            for (provider, model) in models {
                let read = fetch(catalog, &provider, &model).unwrap();
                let tx = self.conn.unchecked_transaction().unwrap();
                publish(&tx, &read, self.version).unwrap();
                tx.commit().unwrap();
            }
        }
        panic!("the rate models did not settle");
    }

    fn charges(&self, id: &str) -> Vec<Charge> {
        let rows: Vec<(Charge, bool)> = self.conn.prepare(
            "SELECT outcome,charge_nanos,unpriced_reason,supersedes IS NOT NULL
             FROM priced_charge JOIN usage_event USING(event_key) WHERE event_id=?1 ORDER BY charge_key"
        ).unwrap().query_map([id], |row| Ok(((row.get(0)?, row.get(1)?, row.get(2)?), row.get(3)?)))
            .unwrap().collect::<Result<_, _>>().unwrap();
        for (index, (_, supersedes)) in rows.iter().enumerate() {
            assert_eq!(*supersedes, index != 0);
        }
        rows.into_iter().map(|(charge, _)| charge).collect()
    }

    fn list_value(&self, provider: &str, model: &str, at_ms: i64) -> i64 {
        let call = EventTokens {
            producer: "opencode".into(),
            provider: provider.into(),
            model: Some(model.into()),
            occurred_at_ms: Some(at_ms),
            mode: None,
            one_request: false,
            roles: vec![(
                "input".into(),
                "token".into(),
                "fixture".into(),
                Some(1_000_000),
                Some(0),
            )],
        };
        let rates = resolve(&self.conn, provider, model, at_ms).unwrap();
        let value = value_event(rates.as_ref(), &call).unwrap();
        let key = (provider.to_string(), model.to_string());
        let frozen = resolved_rates(&self.conn, &BTreeSet::from([key.clone()]), at_ms).unwrap();
        assert_eq!(
            value_event(Some(&frozen.models[&key]), &call)
                .unwrap()
                .numerator,
            value.numerator
        );
        i64::try_from(value.numerator / 1_000_000).unwrap()
    }
}

#[test]
fn no_call_before_the_dated_price_is_charged_or_valued() {
    let known = TimelineCatalog::client(&[("p/new", new_model(2))]);
    let unknown = TimelineCatalog::client(&[]);
    for (learn_first, at_call) in [(true, &known), (false, &unknown), (false, &known)] {
        let mut ledger = Ledger::new();
        let times = [START - 3 * DAY, START - DAY, START - 60_000, START];
        let calls = times.map(|at| ledger.call("p", "new", at));
        if learn_first {
            ledger.learn(&known);
        }
        ledger.price(at_call);
        ledger.learn(&known);
        assert_eq!(
            ledger.queued(),
            if std::ptr::eq(at_call, &unknown) {
                vec![calls[3].clone()]
            } else {
                vec![]
            }
        );
        ledger.price(&known);
        for (i, (at, id)) in times.into_iter().zip(calls).enumerate() {
            let expected = if i == 3 {
                priced(2 * DOLLAR)
            } else {
                refused("no_catalog_coverage")
            };
            let mut rows = ledger.charges(&id);
            assert_eq!(rows.pop().unwrap(), expected);
            if i == 3 && std::ptr::eq(at_call, &unknown) {
                assert_eq!(rows, [refused("no_catalog_coverage")]);
            } else {
                assert!(rows.is_empty());
            }
            assert_eq!(
                ledger.list_value("p", "new", at),
                if i == 3 { 2 * DOLLAR } else { 0 }
            );
        }
    }
}

fn reopen(path: &std::path::Path) -> Connection {
    let conn = Connection::open(path).unwrap();
    crate::store::initialize_connection(&conn).unwrap();
    conn
}

#[test]
fn history_added_weeks_later_prices_only_its_interval_once_after_restart() {
    let directory = TempStoreDirectory::new();
    let path = directory.path().join("ledger.sqlite3");
    let mut ledger = Ledger {
        conn: reopen(&path),
        version: 0,
    };
    for migration in crate::store::MIGRATIONS {
        ledger.conn.execute_batch(migration.statements).unwrap();
    }
    let known = TimelineCatalog::client(&[("p/new", new_model(2))]);
    let start = START - 28 * DAY;
    let end = start + HOUR;
    let calls = [start - 1, start, end - 1, end].map(|at| ledger.call("p", "new", at));
    ledger.learn(&known);
    ledger.price(&known);
    let revised = TimelineCatalog::client(&[(
        "p/new",
        json!({"rate.input": [
            absent(0, start), priced_era(start, Some(end), 7 * DOLLAR), absent(end, START),
            priced_era(START, None, 2 * DOLLAR)
        ]}),
    )]);
    ledger.learn(&revised);
    assert_eq!(ledger.queued(), calls[1..3]);
    ledger.price(&revised);
    ledger.learn(&revised);
    let version = ledger.version;
    drop(ledger);
    let mut ledger = Ledger {
        conn: reopen(&path),
        version,
    };
    ledger.learn(&revised);
    assert!(ledger.queued().is_empty());
    for (i, id) in calls.iter().enumerate() {
        let mut expected = vec![refused("no_catalog_coverage")];
        if [1, 2].contains(&i) {
            expected.push(priced(7 * DOLLAR));
        }
        assert_eq!(ledger.charges(id), expected);
    }
}

#[test]
fn calls_with_a_served_row_keep_their_refusals_when_history_changes() {
    let start = START - DAY;
    let other_role = |rate| json!({"rate.output": [priced_era(start, None, rate)]});
    let mut before = other_role(DOLLAR);
    before["rate.input"] = json!([
        {"from_ms":start,"until_ms":start + 1,"state":"value",
         "value":{"state":"unpriced","reason":"missing_rate"}},
        {"from_ms":start + 1,"until_ms":start + 2,"state":"refused","reason":"correction"}
    ]);
    let known = TimelineCatalog::client(&[("p/new", before)]);
    let mut ledger = Ledger::new();
    let ids = [start, start + 1, start + 2].map(|at| ledger.call("p", "new", at));
    ledger.price(&known);
    ledger.learn(&known);
    assert!(ledger.queued().is_empty());
    let mut after = other_role(DOLLAR);
    after["rate.input"] = json!([priced_era(start, None, 2 * DOLLAR)]);
    let revised = TimelineCatalog::client(&[("p/new", after)]);
    ledger.learn(&revised);
    assert!(ledger.queued().is_empty());
    for (id, reason) in ids.iter().zip(["no_rate", "rate_withheld", "no_rate"]) {
        assert_eq!(ledger.charges(id), [refused(reason)]);
    }
    assert_eq!(ledger.list_value("p", "new", start), 2 * DOLLAR);
}

#[test]
fn a_backfilled_window_uses_the_hour_of_the_call() {
    let midnight = START;
    let row = json!({
        "rate.input": [priced_era(midnight, None, 2 * DOLLAR)],
        "rate.input.window.peak": [priced_era(midnight, None, 6 * DOLLAR)]
    });
    let definition = json!({"provider":"p","window":"peak","multiplier":{"numerator":3,"denominator":1},
        "timezone":"UTC","established_at_ms":midnight,"review_by_ms":0,
        "source_ref":"","quote":"","spans":[{"weekdays":[1,2,3,4,5,6,7],"start_minute":0,"end_minute":120}]});
    let mut ledger = Ledger::new();
    let times = [midnight - HOUR, midnight + HOUR, midnight + 3 * HOUR];
    let calls = times.map(|at| ledger.call("p", "new", at));
    ledger.price(&TimelineCatalog::client(&[]));
    let catalog = TimelineCatalog::with_windows(&[("p/new", row)], vec![definition]);
    ledger.learn(&catalog);
    assert_eq!(ledger.queued(), calls[1..]);
    ledger.price(&catalog);
    for ((id, at), nanos) in calls.iter().zip(times).zip([0, 6 * DOLLAR, 2 * DOLLAR]) {
        let expected = if nanos == 0 {
            refused("no_catalog_coverage")
        } else {
            priced(nanos)
        };
        assert_eq!(ledger.charges(id).pop().unwrap(), expected);
        assert_eq!(ledger.list_value("p", "new", at), nanos);
    }
}

#[test]
fn a_refusal_committed_after_its_dated_price_is_cached_is_retried_without_looping() {
    let missing = TimelineCatalog::client(&[]);
    let catalog = TimelineCatalog::client(&[("p/new", new_model(2))]);
    let mut ledger = Ledger::new();
    let id = ledger.call("p", "new", START);
    let plan = ledger.plan(&id);
    ledger.learn(&catalog);
    ledger.commit(&plan, &missing);
    assert_eq!(ledger.charges(&id), [refused("no_catalog_coverage")]);
    assert_eq!(ledger.queued(), std::slice::from_ref(&id));
    ledger.price(&missing);
    assert_eq!(
        ledger.charges(&id),
        [
            refused("no_catalog_coverage"),
            refused("no_catalog_coverage")
        ]
    );
    assert!(ledger.queued().is_empty());
    publish(&ledger.conn, &synthetic("p", "unrelated", new_model(3)), 2).unwrap();
    ledger.retry_due();
    assert!(ledger.queued().is_empty());
    assert_eq!(ledger.charges(&id).len(), 2);
}

#[test]
fn a_restart_retries_a_mode_referrer_when_its_target_is_first_read() {
    let directory = TempStoreDirectory::new();
    let path = directory.path().join("ledger.sqlite3");
    let mut ledger = Ledger {
        conn: reopen(&path),
        version: 1,
    };
    for migration in crate::store::MIGRATIONS {
        ledger.conn.execute_batch(migration.statements).unwrap();
    }
    let mut row = new_model(2);
    row["rate.input.mode.fast"] = json!([absent(0, START), priced_era(START, None, 5 * DOLLAR)]);
    let aliases = [("p/other", "openai/new")];
    let catalog = CatalogClient::new(
        TimelineCatalog::with_aliases(&[("openai/new", row)], &aliases),
        0,
    );
    let names = [
        ("openai", "new-fast", 5),
        ("openai", "new-high", 2),
        ("p", "other", 2),
        ("openai-codex", "new", 2),
        ("openai-codex", "new-fast", 5),
    ];
    let ids = names.map(|(provider, model, _)| ledger.call(provider, model, START));
    ledger.price(&TimelineCatalog::client(&[]));
    for (provider, model, _) in names {
        publish(&ledger.conn, &fetch(&catalog, provider, model).unwrap(), 1).unwrap();
    }
    ledger.retry_due();
    assert!(ledger.queued().is_empty(), "the target has not been read");
    publish(&ledger.conn, &fetch(&catalog, "openai", "new").unwrap(), 1).unwrap();
    assert!(ledger.queued().is_empty(), "the retry pass has not run");
    drop(ledger);
    let ledger = Ledger {
        conn: reopen(&path),
        version: 1,
    };
    ledger.retry_due();
    assert_eq!(ledger.queued(), std::slice::from_ref(&ids[0]));
    ledger.price(&catalog);
    ledger.retry_due();
    assert!(ledger.queued().is_empty());
    for (index, ((provider, model, dollars), id)) in names.into_iter().zip(ids).enumerate() {
        let mut expected = vec![refused("no_catalog_coverage")];
        if index == 0 {
            expected.push(priced(dollars * DOLLAR));
        }
        assert_eq!(ledger.charges(&id), expected, "{provider}/{model}");
        assert_eq!(ledger.list_value(provider, model, START - HOUR), 0);
        assert_eq!(ledger.list_value(provider, model, START), dollars * DOLLAR);
    }
}

fn seed_legacy_refusal(conn: &Connection, model: &str, id: &str, at: i64, no_row: bool) {
    conn.execute(
        "INSERT INTO usage_event(event_id,producer,producer_ref,provider,model,occurred_at_ms,recorded_at_ms,charge_basis)
         VALUES(?1,'opencode',?1,'p',?2,?3,1,'metered_api')",
        params![id, model, at],
    ).unwrap();
    conn.execute(
        "INSERT INTO measurement(event_key,role,unit,kind,source,quantity_units,quantity_exponent)
         SELECT event_key,'input','token','billed','fixture',1000000,0 FROM usage_event WHERE event_id=?1",
        [id],
    ).unwrap();
    conn.execute(
        "UPDATE usage_event SET pricing_generation=1 WHERE event_id=?1",
        [id],
    )
    .unwrap();
    let (reason, entry) = if no_row {
        ("no_catalog_coverage", None)
    } else {
        (
            "no_rate",
            Some(r#"{"fact_key":"rate.input","state":"absent"}"#),
        )
    };
    conn.execute(
        "INSERT INTO priced_charge(event_key,role,unit,pricing_generation,outcome,
              charge_basis,basis_covered,unpriced_reason,catalog_entry,origin,recorded_at_ms)
         SELECT event_key,'input','token',1,'unpriced','metered_api',0,?2,?3,'pricing_pass',1
         FROM usage_event WHERE event_id=?1",
        params![id, reason, entry],
    )
    .unwrap();
    conn.execute("DELETE FROM pricing_pending WHERE event_key=(SELECT event_key FROM usage_event WHERE event_id=?1)", [id]).unwrap();
}

#[test]
fn upgrade_retries_both_legacy_no_row_refusals_only_at_their_dated_price() {
    let conn = Connection::open_in_memory().unwrap();
    crate::store::initialize_connection(&conn).unwrap();
    let (before, update) = crate::store::MIGRATIONS
        .split_at(crate::store::MIGRATIONS.partition_point(|migration| migration.version <= 109));
    for migration in before {
        conn.execute_batch(migration.statements).unwrap();
    }
    seed_legacy_refusal(&conn, "new", "unknown", START, true);
    seed_legacy_refusal(&conn, "new", "empty", START + 1, false);
    seed_legacy_refusal(&conn, "new", "too-early", START - 1, false);
    seed_legacy_refusal(&conn, "partial", "missing-role", START, false);
    seed_legacy_refusal(&conn, "partial", "known-absent", START - 1, false);
    for model in ["new", "partial"] {
        conn.execute(
            "INSERT INTO rate_model(provider,model,catalog_version) VALUES('p',?1,1)",
            [model],
        )
        .unwrap();
    }
    let rates = [
        ("new", "rate.input", priced_era(START, None, 2 * DOLLAR)),
        (
            "partial",
            "rate.output",
            json!({"from_ms":START,"until_ms":null,"state":"value",
            "value":{"state":"unpriced","reason":"missing_rate"}}),
        ),
    ];
    for (model, key, segment) in rates {
        conn.execute(
            "INSERT INTO rate_era(provider,model,fact_key,from_ms,segment) VALUES('p',?1,?2,?3,?4)",
            params![model, key, START, segment.to_string()],
        )
        .unwrap();
    }
    conn.execute(
        "INSERT INTO rate_era(provider,model,fact_key,from_ms,until_ms,segment)
         VALUES('p','partial','rate.input',0,?1,?2)",
        params![
            START,
            json!({"from_ms":0,"until_ms":START,"state":"refused","reason":"no_coverage"})
                .to_string()
        ],
    )
    .unwrap();
    for migration in update {
        conn.execute_batch(migration.statements).unwrap();
    }
    let mut ledger = Ledger { conn, version: 1 };
    ledger.retry_due();
    assert_eq!(ledger.queued(), ["unknown", "empty"]);
    let known = TimelineCatalog::client(&[("p/new", new_model(2))]);
    ledger.price(&known);
    for (id, reason) in [("unknown", "no_catalog_coverage"), ("empty", "no_rate")] {
        assert_eq!(ledger.charges(id), [refused(reason), priced(2 * DOLLAR)]);
    }
    let modern = ledger.call("p", "partial", START + 1);
    let partial = json!({"rate.output": [priced_era(START, None, DOLLAR)]});
    ledger.price(&TimelineCatalog::client(&[("p/partial", partial)]));
    let with_input = json!({"rate.input": [priced_era(START - 1, None, 3 * DOLLAR)]});
    publish(
        &ledger.conn,
        &synthetic("p", "partial", with_input.clone()),
        2,
    )
    .unwrap();
    assert_eq!(ledger.queued(), ["known-absent"]);
    ledger.price(&TimelineCatalog::client(&[("p/partial", with_input)]));
    assert_eq!(
        ledger.charges("known-absent"),
        [refused("no_rate"), priced(3 * DOLLAR)]
    );
    publish(&ledger.conn, &synthetic("p", "unrelated", new_model(3)), 2).unwrap();
    ledger.retry_due();
    assert!(ledger.queued().is_empty());
    for id in ["too-early", "missing-role", &modern] {
        assert_eq!(ledger.charges(id), [refused("no_rate")]);
    }
}

unsafe extern "C" fn note_statement(
    _: std::ffi::c_uint,
    context: *mut std::ffi::c_void,
    _: *mut std::ffi::c_void,
    sql: *mut std::ffi::c_void,
) -> std::ffi::c_int {
    let statements = unsafe { &mut *context.cast::<Vec<String>>() };
    let sql = unsafe { std::ffi::CStr::from_ptr(sql.cast()) };
    if sql.to_bytes().starts_with(b"SELECT event.event_key") {
        statements.push(sql.to_string_lossy().into_owned());
    }
    0
}

fn refusal_reads(conn: &Connection, work: impl FnOnce()) -> Vec<String> {
    let mut statements = Vec::<String>::new();
    unsafe {
        rusqlite::ffi::sqlite3_trace_v2(
            conn.handle(),
            rusqlite::ffi::SQLITE_TRACE_STMT,
            Some(note_statement),
            std::ptr::from_mut(&mut statements).cast(),
        );
    }
    let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(work));
    unsafe {
        rusqlite::ffi::sqlite3_trace_v2(conn.handle(), 0, None, std::ptr::null_mut());
    }
    if let Err(panic) = result {
        std::panic::resume_unwind(panic);
    }
    statements
}

#[test]
fn publications_seek_the_metered_index_and_share_one_read_for_new_timelines() {
    let ledger = Ledger::new();
    discover(&ledger.conn, 10).unwrap();
    ledger
        .conn
        .execute(
            "INSERT INTO rate_model(provider,model) VALUES('p','unread')",
            [],
        )
        .unwrap();
    assert!(refusal_reads(&ledger.conn, || ledger.retry_due()).is_empty());
    let publish_batch = |dollars, version| {
        for model in ["a", "b", "c"] {
            publish(
                &ledger.conn,
                &synthetic("p", model, new_model(dollars)),
                version,
            )
            .unwrap();
        }
    };
    assert!(refusal_reads(&ledger.conn, || publish_batch(1, 1)).is_empty());
    let retry = refusal_reads(&ledger.conn, || ledger.retry_due());
    assert_eq!(retry.len(), 1);
    assert!(refusal_reads(&ledger.conn, || publish_batch(1, 2)).is_empty());
    let changed = refusal_reads(&ledger.conn, || publish_batch(2, 3));
    assert_eq!(changed.len(), 3);
    assert!(refusal_reads(&ledger.conn, || ledger.retry_due()).is_empty());
    for sql in retry.iter().chain(&changed) {
        let plan: Vec<String> = ledger
            .conn
            .prepare(&format!("EXPLAIN QUERY PLAN {sql}"))
            .unwrap()
            .query_map(params![START, START + HOUR, r#"[["p","a"]]"#], |row| {
                row.get(3)
            })
            .unwrap()
            .collect::<Result<_, _>>()
            .unwrap();
        assert!(
            plan.iter().any(|step| step
                .contains("SEARCH event USING INDEX usage_event_budget_occurred")
                && step.contains("occurred_at_ms>? AND occurred_at_ms<?")),
            "{plan:?}"
        );
        assert!(
            plan.iter()
                .any(|step| step.contains("SEARCH charge") && step.contains("event_key=?")),
            "{plan:?}"
        );
        assert!(
            plan.iter()
                .all(|step| !step.starts_with("SCAN") || step.starts_with("SCAN json_each")),
            "{plan:?}"
        );
    }
}
