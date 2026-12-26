//! The first price of a new model, for calls made shortly before it.

use super::*;
use crate::ingest::{record_event, EventRecordRequest};
use crate::pricing::{
    commit_reprice_in_tx, read_reprice_in_tx, resolve_reprice, PricingOrigin, RepricePlan,
};
use crate::test_support::{priced_era, TimelineCatalog, SEPTEMBER_1_MS};
use serde_json::json;

const DOLLAR: i64 = 1_000_000_000;
const HOUR: i64 = 3_600_000;
const DAY: i64 = 24 * HOUR;
/// When the model gets its first price: noon on Thursday, 10 September 2026.
const FIRST: i64 = SEPTEMBER_1_MS + 9 * DAY + 12 * HOUR;
const REACH: i64 = 3 * DAY;

fn absent(from_ms: i64, until_ms: i64) -> Value {
    json!({"from_ms":from_ms,"until_ms":until_ms,"state":"absent"})
}

/// A model that came at [`FIRST`] at this price for a million input tokens.
fn new_model(dollars: i64) -> Value {
    json!({"rate.input": [absent(0, FIRST), priced_era(FIRST, None, dollars * DOLLAR)]})
}

struct Ledger {
    conn: Connection,
    version: i64,
}

/// Outcome, nanodollars, reason and `first_price_from_ms` of a charge.
type Charge = (String, Option<i64>, Option<String>, Option<i64>);

fn priced(nanos: i64, first: Option<i64>) -> Charge {
    ("priced".into(), Some(nanos), None, first)
}

fn refused(reason: &str) -> Charge {
    ("unpriced".into(), None, Some(reason.into()), None)
}

impl Ledger {
    fn new() -> Self {
        Self {
            conn: conn(),
            version: 0,
        }
    }

    /// Records a metered call with a million input tokens and queues its price.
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
        self.conn
            .prepare(
                "SELECT event_id FROM pricing_pending JOIN usage_event USING(event_key)
                 ORDER BY event_key",
            )
            .unwrap()
            .query_map([], |row| row.get(0))
            .unwrap()
            .collect::<Result<_, _>>()
            .unwrap()
    }

    /// Prices every queued call once, as one pricing pass does.
    fn price(&self, catalog: &CatalogClient) {
        for event_id in self.queued() {
            self.commit(&self.plan(&event_id), catalog);
        }
    }

    /// Reads the timelines of every recorded model from a changed catalog, as the
    /// refresher does.
    fn learn(&mut self, catalog: &CatalogClient) {
        self.version += 1;
        discover(&self.conn, 1_000).unwrap();
        prepare(&self.conn, self.version).unwrap();
        for _ in 0..10 {
            let models = pending(&self.conn, 100).unwrap();
            if models.is_empty() {
                return;
            }
            for (provider, model) in models {
                let read = fetch(catalog, &provider, &model).unwrap();
                publish(&self.conn, &read, self.version).unwrap();
            }
        }
        panic!("the rate models did not settle");
    }

    /// The call's charges, oldest first. Each one supersedes the one before it.
    fn charges(&self, event_id: &str) -> Vec<Charge> {
        let rows: Vec<(Charge, bool)> = self
            .conn
            .prepare(
                "SELECT outcome,charge_nanos,unpriced_reason,
                        json_extract(catalog_entry,'$.first_price_from_ms'),supersedes IS NOT NULL
                 FROM priced_charge JOIN usage_event USING(event_key)
                 WHERE event_id=?1 ORDER BY charge_key",
            )
            .unwrap()
            .query_map([event_id], |row| {
                Ok((
                    (row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?),
                    row.get(4)?,
                ))
            })
            .unwrap()
            .collect::<Result<_, _>>()
            .unwrap();
        for (index, (_, supersedes)) in rows.iter().enumerate() {
            assert_eq!(*supersedes, index != 0);
        }
        rows.into_iter().map(|(charge, _)| charge).collect()
    }

    fn last_charge(&self, event_id: &str) -> Charge {
        self.charges(event_id).pop().unwrap()
    }

    /// The list value of a million input tokens in nanodollars.
    fn list_value(&self, provider: &str, model: &str, at_ms: i64) -> i64 {
        let call = EventTokens {
            producer: "opencode".into(),
            provider: provider.into(),
            occurred_at_ms: Some(at_ms),
            model: Some(model.into()),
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
        let models = BTreeSet::from([key.clone()]);
        // The multiplier freezes the same periods for its days.
        let frozen = resolved_rates(&self.conn, &models, at_ms).unwrap();
        assert_eq!(
            value_event(Some(&frozen.models[&key]), &call)
                .unwrap()
                .numerator,
            value.numerator
        );
        i64::try_from(value.numerator / 1_000_000).unwrap()
    }
}

/// The catalog refuses to answer for a model that it never saw, and answers with
/// nothing for one that it learned after the call. Both mean "no row".
#[test]
fn a_new_models_first_price_counts_for_the_calls_of_the_three_days_before_it() {
    let known = TimelineCatalog::client(&[("p/new", new_model(2))]);
    let unknown = TimelineCatalog::client(&[]);
    for (before_first, catalog_at_the_call) in [(true, &unknown), (true, &known), (false, &known)] {
        let mut ledger = Ledger::new();
        let calls: Vec<_> = [
            (FIRST - REACH - 1, 0),
            (FIRST - REACH, 2 * DOLLAR),
            (FIRST - 1, 2 * DOLLAR),
        ]
        .map(|(at_ms, nanos)| (ledger.call("p", "new", at_ms), at_ms, nanos))
        .into();
        if before_first {
            // Refused first. Then the timeline with the price is cached.
            ledger.price(catalog_at_the_call);
            for (id, _, _) in &calls {
                assert_eq!(ledger.charges(id), [refused("no_catalog_coverage")]);
            }
            ledger.learn(&known);
            assert_eq!(ledger.queued(), [calls[1].0.clone(), calls[2].0.clone()]);
        } else {
            // The timeline is cached before the call is priced for the first time.
            ledger.learn(&known);
        }
        ledger.price(&known);
        for (id, at_ms, nanos) in &calls {
            let expected = match nanos {
                0 => refused("no_catalog_coverage"),
                nanos => priced(*nanos, Some(FIRST)),
            };
            assert_eq!(ledger.last_charge(id), expected);
            let refusals = usize::from(before_first && *nanos != 0);
            assert_eq!(ledger.charges(id).len(), 1 + refusals);
            assert_eq!(ledger.list_value("p", "new", *at_ms), *nanos);
        }
        assert!(ledger.queued().is_empty());

        // A later price is no first price. It changes nothing for these calls.
        let dearer = TimelineCatalog::client(&[(
            "p/new",
            json!({"rate.input": [
                absent(0, FIRST),
                priced_era(FIRST, Some(FIRST + DAY), 2 * DOLLAR),
                priced_era(FIRST + DAY, None, 9 * DOLLAR),
            ]}),
        )]);
        ledger.learn(&dearer);
        assert!(ledger.queued().is_empty());
        assert_eq!(ledger.list_value("p", "new", FIRST - 1), 2 * DOLLAR);
    }
}

/// A row that says `unpriced` is a statement about the model, and one that lacks
/// only this rate is, too. Calls from before that row still have no row.
#[test]
fn a_call_with_a_row_at_its_time_keeps_its_refusal() {
    let said = FIRST - DAY;
    let unpriced = json!({"from_ms":said,"until_ms":FIRST,"state":"value",
        "value":{"state":"unpriced","reason":"missing_rate"}});
    let stated =
        json!({"rate.input": [absent(0, said), unpriced, priced_era(FIRST, None, 2 * DOLLAR)]});
    let other_role = json!({
        "rate.input": [absent(0, FIRST), priced_era(FIRST, None, 2 * DOLLAR)],
        "rate.output": [absent(0, said), priced_era(said, None, DOLLAR)],
    });
    // The first price of the second model is that of the other role.
    for (row, reach) in [(stated, FIRST), (other_role, said)] {
        let mut ledger = Ledger::new();
        let catalog = TimelineCatalog::client(&[("p/new", row)]);
        let before = ledger.call("p", "new", said - 1);
        let after = ledger.call("p", "new", said);
        ledger.price(&catalog);
        ledger.learn(&catalog);
        assert!(!ledger.queued().contains(&after));
        ledger.price(&catalog);
        assert_eq!(ledger.charges(&after), [refused("no_rate")]);
        assert_eq!(ledger.list_value("p", "new", said), 0);
        if reach == FIRST {
            assert_eq!(ledger.last_charge(&before), priced(2 * DOLLAR, Some(FIRST)));
            assert_eq!(ledger.list_value("p", "new", said - 1), 2 * DOLLAR);
        } else {
            assert_eq!(ledger.last_charge(&before).2.as_deref(), Some("no_rate"));
            assert_eq!(ledger.list_value("p", "new", said - 1), 0);
        }
    }
}

/// A price at the very start of the record says when the record begins, not when
/// the model came.
#[test]
fn a_price_at_the_start_of_the_catalogs_record_is_no_first_price() {
    let row = json!({"rate.input": [priced_era(FIRST, None, 2 * DOLLAR)]});
    let mut ledger = Ledger::new();
    let id = ledger.call("p", "old", FIRST - 1);
    ledger.price(&TimelineCatalog::client(&[]));
    let catalog = TimelineCatalog::client(&[("p/old", row)]);
    ledger.learn(&catalog);
    assert!(ledger.queued().is_empty());
    ledger.commit(&ledger.plan(&id), &catalog);
    assert_eq!(ledger.last_charge(&id), refused("no_catalog_coverage"));
    assert_eq!(ledger.list_value("p", "old", FIRST - 1), 0);
}

/// The call's own time decides its price window. Without a definition for that
/// time the base price alone could be wrong.
#[test]
fn an_earlier_call_is_placed_in_the_price_window_of_its_own_time() {
    let mut row = new_model(2);
    row["rate.input.window.peak"] = json!([absent(0, FIRST), priced_era(FIRST, None, 6 * DOLLAR)]);
    let definition = |established_at_ms: i64| {
        json!({"provider":"p","window":"peak","multiplier":{"numerator":3,"denominator":1},
            "timezone":"UTC","established_at_ms":established_at_ms,"review_by_ms":0,
            "source_ref":"","quote":"",
            "spans":[{"weekdays":[1,2,3,4,5,6,7],"start_minute":0,"end_minute":120}]})
    };
    let midnight = FIRST - 12 * HOUR;
    // 01:00 is in the window and 03:00 is not; 23:00 is before the later definition.
    for (established, at_ms, expected) in [
        (0, midnight + HOUR, 6 * DOLLAR),
        (0, midnight + 3 * HOUR, 2 * DOLLAR),
        (0, midnight - HOUR, 2 * DOLLAR),
        (midnight, midnight + HOUR, 6 * DOLLAR),
        (midnight, midnight + 3 * HOUR, 2 * DOLLAR),
        (midnight, midnight - HOUR, 0),
    ] {
        let mut ledger = Ledger::new();
        let id = ledger.call("p", "new", at_ms);
        ledger.price(&TimelineCatalog::client(&[]));
        let catalog =
            TimelineCatalog::with_windows(&[("p/new", row.clone())], vec![definition(established)]);
        ledger.learn(&catalog);
        assert_eq!(ledger.queued().is_empty(), expected == 0);
        ledger.commit(&ledger.plan(&id), &catalog);
        let charge = match expected {
            0 => refused("no_catalog_coverage"),
            nanos => priced(nanos, Some(FIRST)),
        };
        assert_eq!(ledger.last_charge(&id), charge, "{established} {at_ms}");
        assert_eq!(ledger.list_value("p", "new", at_ms), expected);
    }
}

/// The rule follows the model whose timeline prices the call. A mode's name is
/// charged by its base. The other names have only a list value, before and after
/// the first price, because the catalog has no dated row for them.
#[test]
fn the_first_price_reaches_every_name_that_is_priced_by_the_new_model() {
    let mut row = new_model(2);
    row["rate.input.mode.fast"] = json!([absent(0, FIRST), priced_era(FIRST, None, 5 * DOLLAR)]);
    let rows = [("openai/new", row)];
    let aliases = [("p/other", "openai/new")];
    let catalog = CatalogClient::new(TimelineCatalog::with_aliases(&rows, &aliases), 0);
    let mut ledger = Ledger::new();
    let names = [
        ("openai", "new-fast", 5, true),
        ("openai", "new-high", 2, false),
        ("p", "other", 2, false),
        ("openai-codex", "new", 2, false),
        ("openai-codex", "new-fast", 5, false),
    ];
    let calls = names.map(|(provider, model, _, _)| ledger.call(provider, model, FIRST - HOUR));
    ledger.price(&TimelineCatalog::client(&[]));
    ledger.learn(&catalog);
    assert_eq!(ledger.queued(), [calls[0].clone()]);
    ledger.price(&catalog);
    for ((provider, model, dollars, charged), id) in names.iter().zip(&calls) {
        let expected = if *charged {
            priced(dollars * DOLLAR, Some(FIRST))
        } else {
            refused("no_catalog_coverage")
        };
        assert_eq!(ledger.last_charge(id), expected, "{provider}/{model}");
        for (at_ms, nanos) in [
            (FIRST - REACH - 1, 0),
            (FIRST - HOUR, dollars * DOLLAR),
            (FIRST, dollars * DOLLAR),
        ] {
            let value = ledger.list_value(provider, model, at_ms);
            assert_eq!(value, nanos, "{provider}/{model} at {at_ms}");
        }
    }
}

/// An operator's reprice reads its plan, and the refresher caches the timeline
/// before the reprice commits its refusal. Nothing refused was there to queue yet.
#[test]
fn a_refusal_that_is_written_after_the_first_price_was_cached_is_priced_again() {
    let catalog = TimelineCatalog::client(&[("p/new", new_model(2))]);
    let mut ledger = Ledger::new();
    let id = ledger.call("p", "new", FIRST - HOUR);
    let plan = ledger.plan(&id);
    ledger.learn(&catalog);
    ledger.commit(&plan, &catalog);
    assert_eq!(ledger.charges(&id), [refused("no_catalog_coverage")]);
    assert_eq!(ledger.queued(), std::slice::from_ref(&id));
    ledger.price(&catalog);
    assert_eq!(ledger.last_charge(&id), priced(2 * DOLLAR, Some(FIRST)));
    assert!(ledger.queued().is_empty());
}

/// The catalog on this computer can learn a model later than its record says. A
/// call from in between then has a row of its own time.
#[test]
fn a_call_from_before_this_computer_knew_the_model_gets_the_price_of_its_time() {
    /// 2100-01-01, always among the calls of the last days.
    const RECENT: i64 = 4_102_444_800_000;
    let mut ledger = Ledger::new();
    let recent = ledger.call("p", "new", RECENT);
    let old = ledger.call("p", "new", FIRST + DAY);
    ledger.price(&TimelineCatalog::client(&[]));
    let catalog = TimelineCatalog::client(&[("p/new", new_model(2))]);
    ledger.learn(&catalog);
    assert_eq!(ledger.queued(), std::slice::from_ref(&recent));
    ledger.price(&catalog);
    assert_eq!(ledger.last_charge(&recent), priced(2 * DOLLAR, None));
    assert_eq!(ledger.last_charge(&old), refused("no_catalog_coverage"));
}

/// The update looks once at the calls of the last three days, and takes those
/// that the rule prices now. The version before it wrote an empty reply as a
/// missing rate; such a refusal counts only where the catalog had no row.
#[test]
fn an_update_brings_the_first_price_to_the_calls_of_the_last_three_days() {
    let catalog = TimelineCatalog::client(&[
        ("p/new", new_model(2)),
        (
            "p/partial",
            json!({"rate.output": [absent(0, FIRST), priced_era(FIRST, None, DOLLAR)]}),
        ),
        ("p/unpriced", json!({"rate.input": [absent(0, FIRST)]})),
    ]);
    let now = FIRST + HOUR;
    let mut ledger = Ledger::new();
    let old = ledger.call("p", "new", now - REACH - 1);
    let unknown = ledger.call("p", "new", now - REACH);
    let absent_rate = ledger.call("p", "new", FIRST - HOUR);
    let still_unpriced = ledger.call("p", "unpriced", FIRST - HOUR);
    let missing_role = ledger.call("p", "partial", FIRST);
    ledger.learn(&catalog);
    for (id, charge) in [
        (&old, ("no_catalog_coverage", None)),
        (&unknown, ("no_catalog_coverage", None)),
        (
            &absent_rate,
            (
                "no_rate",
                Some(r#"{"fact_key":"rate.input","state":"absent"}"#),
            ),
        ),
        (&still_unpriced, ("no_catalog_coverage", None)),
        (
            &missing_role,
            (
                "no_rate",
                Some(r#"{"fact_key":"rate.input","state":"absent"}"#),
            ),
        ),
    ] {
        // What the version before the rule wrote for these calls.
        let generation = "UPDATE usage_event SET pricing_generation=1 WHERE event_id=?1";
        ledger.conn.execute(generation, [id]).unwrap();
        ledger
            .conn
            .execute(
                "INSERT INTO priced_charge(event_key,role,unit,pricing_generation,outcome,
                     charge_basis,basis_covered,unpriced_reason,catalog_entry,origin,recorded_at_ms)
                 SELECT event_key,'input','token',1,'unpriced','metered_api',0,?2,?3,'pricing_pass',1
                 FROM usage_event WHERE event_id=?1",
                params![id, charge.0, charge.1],
            )
            .unwrap();
    }
    ledger
        .conn
        .execute("DELETE FROM pricing_pending", [])
        .unwrap();
    for (model, hour) in [
        ("new", FIRST - REACH - HOUR),
        ("new", FIRST - REACH),
        ("new", FIRST - HOUR),
        ("new", FIRST),
        ("partial", FIRST - 2 * HOUR),
        ("unpriced", FIRST - 3 * HOUR),
    ] {
        summary_cell(&ledger.conn, "p", model, hour / HOUR);
    }
    let generation = |ledger: &Ledger| -> i64 {
        let sql = "SELECT generation FROM rate_cache_state";
        ledger.conn.query_row(sql, [], |row| row.get(0)).unwrap()
    };
    ledger
        .conn
        .execute("DELETE FROM rate_dirty_hour", [])
        .unwrap();
    let before = generation(&ledger);

    apply_first_prices_once(&ledger.conn, now).unwrap();
    assert_eq!(ledger.queued(), [unknown.clone(), absent_rate.clone()]);
    // The stored list values of exactly these hours follow another rule now.
    let hours: Vec<i64> = ledger
        .conn
        .prepare("SELECT hour_number*3600000 FROM rate_dirty_hour ORDER BY 1")
        .unwrap()
        .query_map([], |row| row.get(0))
        .unwrap()
        .collect::<Result<_, _>>()
        .unwrap();
    assert_eq!(hours, [FIRST - REACH, FIRST - 2 * HOUR, FIRST - HOUR]);
    assert_eq!(generation(&ledger), before + 1);

    ledger.price(&catalog);
    for id in [&unknown, &absent_rate] {
        assert_eq!(ledger.last_charge(id), priced(2 * DOLLAR, Some(FIRST)));
        assert_eq!(ledger.charges(id).len(), 2);
    }
    for id in [&old, &still_unpriced, &missing_role] {
        assert_eq!(ledger.charges(id).len(), 1);
    }
    // Nothing is looked at again, not even a call that would be picked.
    ledger.call("p", "new", FIRST - 2 * HOUR);
    ledger.price(&TimelineCatalog::client(&[]));
    apply_first_prices_once(&ledger.conn, now).unwrap();
    assert!(ledger.queued().is_empty());
}

unsafe extern "C" fn note_statement(
    _: std::ffi::c_uint,
    context: *mut std::ffi::c_void,
    _: *mut std::ffi::c_void,
    sql: *mut std::ffi::c_void,
) -> std::ffi::c_int {
    let statements = unsafe { &mut *context.cast::<Vec<String>>() };
    let sql = unsafe { std::ffi::CStr::from_ptr(sql.cast()) };
    statements.push(sql.to_string_lossy().into_owned());
    0
}

/// The statements that `work` runs, without those inside triggers.
fn statements(conn: &Connection, work: impl FnOnce()) -> Vec<String> {
    let mut statements = Vec::<String>::new();
    unsafe {
        rusqlite::ffi::sqlite3_trace_v2(
            conn.handle(),
            rusqlite::ffi::SQLITE_TRACE_STMT,
            Some(note_statement),
            std::ptr::from_mut(&mut statements).cast(),
        );
    }
    work();
    unsafe {
        rusqlite::ffi::sqlite3_trace_v2(conn.handle(), 0, None, std::ptr::null_mut());
    }
    statements.retain(|sql| !sql.starts_with("--"));
    statements
}

/// A catalog update reads no call and no charge for models that already had a
/// price. A model's first price reads the calls through the index of paid calls.
#[test]
fn a_catalog_update_looks_for_calls_only_when_a_model_gets_its_first_price() {
    let models: Vec<_> = (0..20).map(|index| format!("m{index}")).collect();
    let mut ledger = Ledger::new();
    for model in &models {
        publish(&ledger.conn, &synthetic("p", model, new_model(1)), 1).unwrap();
    }
    apply_first_prices_once(&ledger.conn, FIRST).unwrap();
    let reads_calls = |sql: &String| sql.contains("usage_event") || sql.contains("priced_charge");
    let mut counts = Vec::new();
    for (version, dollars) in [(2, 1), (3, 2)] {
        // The first price stays. In the second round, a later one is new.
        let mut row = new_model(1);
        row["rate.output"] = json!([
            absent(0, FIRST + DAY),
            priced_era(FIRST + DAY, None, dollars * DOLLAR)
        ]);
        if version == 2 {
            row = new_model(1);
        }
        let run = statements(&ledger.conn, || {
            prepare(&ledger.conn, version).unwrap();
            apply_first_prices_once(&ledger.conn, FIRST).unwrap();
            for model in &models {
                publish(&ledger.conn, &synthetic("p", model, row.clone()), version).unwrap();
            }
        });
        assert!(!run.iter().any(reads_calls), "{run:?}");
        counts.push(run.len());
    }
    eprintln!("statements of a catalog update over 20 models, unchanged and changed: {counts:?}");
    // 3 for the pass: the two of `prepare` and the check for the one-time look.
    // 3 for each model; a changed one also writes its 4 segments and 3 marks.
    assert_eq!(counts, [3 + 20 * 3, 3 + 20 * 10]);

    ledger.call("p", "late", FIRST - 1);
    let late = synthetic("p", "late", new_model(1));
    let run = statements(&ledger.conn, || {
        publish(&ledger.conn, &late, 4).unwrap();
    });
    assert_eq!(run.iter().filter(|sql| reads_calls(sql)).count(), 2);
    let sql = run.iter().find(|sql| reads_calls(sql)).unwrap();
    let plan: Vec<String> = ledger
        .conn
        .prepare(&format!("EXPLAIN QUERY PLAN {sql}"))
        .unwrap()
        .query_map(params![0, 1, "p", "late"], |row| row.get(3))
        .unwrap()
        .collect::<Result<_, _>>()
        .unwrap();
    assert!(plan[0].contains("usage_event_budget_occurred"), "{plan:?}");
    assert!(!plan.iter().any(|step| step.contains("SCAN")), "{plan:?}");
}
