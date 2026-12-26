// Calls paid with purchased plan credit or extra usage. The recorded call goes
// through the real read, resolve and commit steps against a served list-price
// row, and each test asserts the stored charge.

const CREDIT_THRESHOLD: i64 = 1_000;
/// Both rules start here. The ChatGPT rule ends at `CREDIT_END`.
const CREDIT_START: i64 = 700;
const CREDIT_END: i64 = 800;
const LIFETIME_30M: &str = "token_cache_30m";

fn claude_rule() -> Value {
    json!({
        "provider_id": "anthropic", "auth_method": "oauth", "basis": "list_price",
        "established_at_ms": CREDIT_START,
        "source": {"ref": "fixture", "quote": "Synthetic rule."},
    })
}

fn chatgpt_rule() -> Value {
    json!({
        "provider_id": "openai", "auth_method": "chatgpt", "basis": "list_price",
        "billed_as": {"rate.cache_write": "rate.input"},
        "above_context": "base", "unstated": ["above_context"],
        "established_at_ms": CREDIT_START, "until_ms": CREDIT_END,
        "source": {"ref": "fixture", "quote": "Synthetic rule."},
    })
}

fn credit_facts(rules: Value) -> ChargeBasisFacts {
    let mut reply: Value = serde_json::from_str(include_str!(
        "../../test-vectors/fusiform-charge-basis-v2/synthetic-at-transition.json"
    ))
    .unwrap();
    reply["credit_billing"] = rules;
    ChargeBasisFacts::from_catalog(serde_json::from_value(reply).unwrap()).unwrap()
}

/// Made-up prices. No two conditions of a role share one, so an amount shows
/// which rate was used.
fn credit_row() -> BTreeMap<String, Value> {
    facts([
        ("rate.input", rate(3_000_000_000)),
        ("rate.input.mode.fast", rate(5_000_000_000)),
        ("rate.input.above_context.1000", rate(6_000_000_000)),
        ("rate.input.above_context.1000.mode.fast", rate(10_000_000_000)),
        ("rate.cache_read", rate(300_000_000)),
        ("rate.cache_read.mode.fast", rate(500_000_000)),
        ("rate.cache_read.above_context.1000", rate(600_000_000)),
        ("rate.cache_read.above_context.1000.mode.fast", rate(1_000_000_000)),
        ("rate.cache_write.ttl.30m", rate(4_000_000_000)),
        ("rate.cache_write.ttl.5m", rate(3_750_000_000)),
        ("rate.cache_write.ttl.1h", rate(7_000_000_000)),
        ("rate.cache_write.mode.fast.ttl.5m", rate(8_000_000_000)),
        (
            "rate.cache_write.above_context.1000.mode.fast.ttl.30m",
            rate(13_000_000_000),
        ),
        ("rate.output", rate(15_000_000_000)),
        ("rate.output.mode.fast", rate(25_000_000_000)),
        ("rate.output.above_context.1000.mode.fast", rate(35_000_000_000)),
        (
            "rate.reasoning",
            json!({"state": "billed_as", "key": "rate.output"}),
        ),
    ])
}

/// A `producer` other than "broca" makes the event one request.
fn credit_call(
    producer: &str,
    provider: &str,
    at_ms: i64,
    mode: Option<&str>,
    measurements: Vec<MeasurementInput>,
) -> EventRecordRequest {
    static NEXT: AtomicUsize = AtomicUsize::new(0);
    let reference = NEXT.fetch_add(1, Ordering::SeqCst).to_string();
    let mut call = tier_call(producer, &reference, (provider, "credit-model"), mode, measurements);
    let method = if provider == "openai" { "chatgpt" } else { "oauth" };
    call.auth_selection = Some(format!("{method}:{provider}:personal"));
    call.occurred_at_ms = Some(at_ms);
    call.plan_credit = PlanCredit::new(true, None);
    call
}

fn written(unit: &str, units: i64) -> MeasurementInput {
    MeasurementInput {
        unit: unit.into(),
        ..measurement("cache_write", Some(units))
    }
}

fn credit_reply(provider: &str, row: BTreeMap<String, Value>) -> Arc<FakeCatalog> {
    reply_for((provider, "credit-model"), row)
}

fn try_credit_call(
    conn: &mut Connection,
    call: &EventRecordRequest,
    fake: &Arc<FakeCatalog>,
    facts: &ChargeBasisFacts,
) -> Result<String, PricingError> {
    let event_id = record_event(conn, call, 900).unwrap().event_id;
    let plan = read_reprice(conn, &event_id)?;
    let resolved = resolve_reprice_with_credit_billing(&plan, &client(fake.clone()), facts)?;
    let tx = conn.transaction()?;
    commit_reprice_in_tx(&tx, &plan, &resolved, 1_000, PricingOrigin::PricingPass)?;
    tx.commit()?;
    Ok(event_id)
}

fn price_credit_call(
    conn: &mut Connection,
    call: &EventRecordRequest,
    fake: &Arc<FakeCatalog>,
    facts: &ChargeBasisFacts,
) -> String {
    try_credit_call(conn, call, fake, facts).unwrap()
}

/// `catalog_entry` of each charge, in the order of [`window_rows`].
fn entries(conn: &Connection, event_id: &str) -> Vec<Option<Value>> {
    conn.prepare(
        "SELECT catalog_entry FROM priced_charge JOIN usage_event USING(event_key)
         WHERE event_id=?1 ORDER BY role,charge_key",
    )
    .unwrap()
    .query_map([event_id], |row| row.get::<_, Option<String>>(0))
    .unwrap()
    .map(|entry| entry.unwrap().map(|json| serde_json::from_str(&json).unwrap()))
    .collect()
}

fn estimates(conn: &Connection, event_id: &str) -> Vec<Option<bool>> {
    entries(conn, event_id)
        .into_iter()
        .map(|entry| entry?["credit_billing"]["price_is_estimated"].as_bool())
        .collect()
}

/// The same call costs the base price under the ChatGPT rule and the price of
/// the crossed tier through an API key.
#[test]
fn plan_credit_rule_changes_only_the_paid_call_of_a_long_fast_prompt() {
    let mut conn = conn();
    let fake = credit_reply("openai", credit_row());
    let facts = credit_facts(json!([claude_rule(), chatgpt_rule()]));
    let mut call = credit_call(
        "codex",
        "openai",
        CREDIT_START,
        Some("fast"),
        vec![
            measurement("input", Some(100)),
            measurement("cache_read", Some(900)),
            written(LIFETIME_30M, 100),
            measurement("output", Some(40)),
            measurement("reasoning", Some(10)),
        ],
    );
    let paid = price_credit_call(&mut conn, &call, &fake, &facts);
    assert_eq!(
        window_rows(&conn, &paid),
        [
            priced_row("cache_read", 450_000, "rate.cache_read.mode.fast"),
            priced_row("cache_write", 500_000, "rate.input.mode.fast"),
            priced_row("input", 500_000, "rate.input.mode.fast"),
            priced_row("output", 1_000_000, "rate.output.mode.fast"),
            priced_row("reasoning", 250_000, "rate.output.mode.fast"),
        ]
    );
    let unit: String = conn
        .query_row(
            "SELECT unit FROM priced_charge WHERE role='cache_write'",
            [],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(unit, LIFETIME_30M);
    for entry in entries(&conn, &paid) {
        let entry = entry.unwrap();
        let key = entry["fact_key"].as_str().unwrap();
        assert_eq!(
            entry,
            json!({
                "fact_key": key, "value": credit_row()[key], "overridden": null,
                "credit_billing": {
                    "provider_id": "openai", "auth_method": "chatgpt",
                    "established_at_ms": CREDIT_START, "price_is_estimated": true,
                },
            })
        );
    }

    call.producer_ref = "api-key".into();
    call.auth_selection = Some("apikey:openai".into());
    call.plan_credit = None;
    let ordinary = price_credit_call(&mut conn, &call, &fake, &facts);
    assert_eq!(
        window_rows(&conn, &ordinary),
        [
            priced_row(
                "cache_read",
                900_000,
                "rate.cache_read.above_context.1000.mode.fast"
            ),
            priced_row(
                "cache_write",
                1_300_000,
                "rate.cache_write.above_context.1000.mode.fast.ttl.30m"
            ),
            priced_row("input", 1_000_000, "rate.input.above_context.1000.mode.fast"),
            priced_row("output", 1_400_000, "rate.output.above_context.1000.mode.fast"),
            priced_row("reasoning", 350_000, "rate.output.above_context.1000.mode.fast"),
        ]
    );
    for entry in entries(&conn, &ordinary) {
        assert_eq!(entry.unwrap().get("credit_billing"), None);
    }
    // Both read the ordinary price list of the call's own time.
    let requests = fake.requests.lock().unwrap();
    let dated: Vec<_> = requests.iter().filter(|request| request.model_id.is_some()).collect();
    assert_eq!(dated.len(), 2);
    for request in dated {
        assert_eq!(request.at_ms, Some(CREDIT_START));
        assert_eq!(request.auth_method, None);
    }
}

/// A rule without an exception takes the tiers, levels and cache lifetimes of
/// the price list. A combination without a price keeps the call's other charges.
#[test]
fn plan_credit_without_exceptions_follows_the_price_list_exactly() {
    let mut conn = conn();
    let fake = credit_reply("anthropic", credit_row());
    let facts = credit_facts(json!([claude_rule()]));
    let mut price = |mode, input| {
        let call = credit_call(
            "claude-code",
            "anthropic",
            CREDIT_START,
            mode,
            vec![
                measurement("input", Some(input)),
                written("token_cache_5m", 20),
                written("token_cache_1h", 30),
            ],
        );
        let event_id = price_credit_call(&mut conn, &call, &fake, &facts);
        let flags = estimates(&conn, &event_id);
        assert_eq!(flags, [Some(false); 3]);
        window_rows(&conn, &event_id)
    };
    assert_eq!(
        price(None, 100),
        [
            priced_row("cache_write", 210_000, "rate.cache_write.ttl.1h"),
            priced_row("cache_write", 75_000, "rate.cache_write.ttl.5m"),
            priced_row("input", 300_000, "rate.input"),
        ]
    );
    assert_eq!(
        price(Some("fast"), 100),
        [
            refused_row("cache_write", "no_rate", Some("rate.cache_write.mode.fast.ttl.1h")),
            priced_row("cache_write", 160_000, "rate.cache_write.mode.fast.ttl.5m"),
            priced_row("input", 500_000, "rate.input.mode.fast"),
        ]
    );
    assert_eq!(
        price(None, 2_000)[2],
        priced_row("input", 12_000_000, "rate.input.above_context.1000")
    );
    // No price for the level: neither the base price nor another level's.
    assert_eq!(
        price(Some("ultrafast"), 100)[2],
        refused_row("input", "no_rate", Some("rate.input.mode.ultrafast"))
    );
}

/// One timeline holds the start and the end of a rule. Outside it, and for a
/// provider or sign-in without a rule, no price is looked up.
#[test]
fn plan_credit_rule_starts_and_ends_exactly_at_its_dates() {
    let mut conn = conn();
    let fake = credit_reply("openai", credit_row());
    let facts = credit_facts(json!([claude_rule(), chatgpt_rule()]));
    let mut price = |at_ms, facts: &ChargeBasisFacts| {
        let call = credit_call(
            "codex",
            "openai",
            at_ms,
            None,
            vec![measurement("input", Some(100))],
        );
        let before = fake.calls.load(Ordering::SeqCst);
        let event_id = price_credit_call(&mut conn, &call, &fake, facts);
        let looked_up = fake.calls.load(Ordering::SeqCst) - before;
        (window_rows(&conn, &event_id).remove(0), looked_up)
    };
    let priced = (priced_row("input", 300_000, "rate.input"), 1);
    let refused = (refused_row("input", "no_rate", None), 0);
    assert_eq!(price(CREDIT_START - 1, &facts), refused);
    assert_eq!(price(CREDIT_START, &facts), priced);
    assert_eq!(price(CREDIT_END - 1, &facts), priced);
    assert_eq!(price(CREDIT_END, &facts), refused);

    assert_eq!(price(CREDIT_START, &credit_facts(json!([]))), refused);
    assert_eq!(price(CREDIT_START, &credit_facts(json!([claude_rule()]))), refused);
    for (member, value) in [
        ("auth_method", "oauth"),
        ("basis", "future_basis"),
        ("above_context", "future_rule"),
    ] {
        let mut rule = chatgpt_rule();
        rule[member] = json!(value);
        assert_eq!(price(CREDIT_START, &credit_facts(json!([rule]))), refused, "{member}");
    }
}

/// A part of a token counts for the prompt's size and is charged exactly.
#[test]
fn plan_credit_places_a_fractional_prompt_strictly_above_the_threshold() {
    let mut conn = conn();
    let facts = credit_facts(json!([claude_rule(), chatgpt_rule()]));
    for (tenths, openai_estimate, claude_key, claude_nanos) in [
        (CREDIT_THRESHOLD * 10, false, "rate.input", 3_000_000),
        (
            CREDIT_THRESHOLD * 10 + 1,
            true,
            "rate.input.above_context.1000",
            6_000_600,
        ),
    ] {
        let mut price = |producer, provider| {
            let mut input = measurement("input", Some(tenths));
            input.quantity_exponent = Some(-1);
            let call = credit_call(producer, provider, CREDIT_START, None, vec![input]);
            let fake = credit_reply(provider, credit_row());
            let event_id = price_credit_call(&mut conn, &call, &fake, &facts);
            (window_rows(&conn, &event_id).remove(0), estimates(&conn, &event_id))
        };
        assert_eq!(
            price("codex", "openai"),
            (
                priced_row("input", tenths * 300, "rate.input"),
                vec![Some(openai_estimate)]
            )
        );
        assert_eq!(
            price("claude-code", "anthropic"),
            (priced_row("input", claude_nanos, claude_key), vec![Some(false)])
        );
    }
}

/// With one part of the prompt uncounted, a rule that fixes the base price still
/// prices the counted parts, and flags those that a threshold could concern. A
/// rule that follows the thresholds refuses the call as an API call is refused.
#[test]
fn plan_credit_prices_an_unknown_prompt_only_when_its_size_decides_no_price() {
    let mut conn = conn();
    let mut row = credit_row();
    row.retain(|key, _| !key.starts_with("rate.output.above_context."));
    let facts = credit_facts(json!([claude_rule(), chatgpt_rule()]));
    let mut price = |producer, provider, cache_read| {
        let measurements = vec![
            measurement("input", Some(100)),
            measurement("cache_read", cache_read),
            measurement("output", Some(40)),
        ];
        let call = credit_call(producer, provider, CREDIT_START, None, measurements);
        let fake = credit_reply(provider, row.clone());
        let event_id = price_credit_call(&mut conn, &call, &fake, &facts);
        (window_rows(&conn, &event_id), estimates(&conn, &event_id))
    };
    let counted = [
        priced_row("input", 300_000, "rate.input"),
        priced_row("output", 600_000, "rate.output"),
    ];
    let (rows, flags) = price("codex", "openai", None);
    assert_eq!(rows[0], refused_row("cache_read", "missing_quantity", None));
    assert_eq!(rows[1..], counted);
    assert_eq!(flags, [None, Some(true), Some(false)]);

    // A sum of several requests above the threshold: base at every size too.
    let cache_read = priced_row("cache_read", 300_000, "rate.cache_read");
    let (rows, flags) = price("broca", "openai", Some(1_000));
    assert_eq!(rows[0], cache_read);
    assert_eq!(rows[1..], counted);
    assert_eq!(flags, [Some(true), Some(true), Some(false)]);
    // Below it no request can be above it, so nothing is unstated.
    let (_, flags) = price("broca", "openai", Some(900));
    assert_eq!(flags, [Some(false); 3]);

    let refused: Vec<_> = ["cache_read", "input", "output"]
        .map(|role| refused_row(role, "rate_tiered", None))
        .into();
    let unmarked = vec![None; 3];
    assert_eq!(price("claude-code", "anthropic", None), (refused.clone(), unmarked.clone()));
    assert_eq!(price("broca", "anthropic", Some(1_000)), (refused, unmarked));

    // Without a threshold the size decides nothing for either rule.
    row.retain(|key, _| !key.contains(".above_context."));
    let call = credit_call(
        "claude-code",
        "anthropic",
        CREDIT_START,
        None,
        vec![measurement("input", Some(100)), measurement("cache_read", None)],
    );
    let fake = credit_reply("anthropic", row);
    let mut conn = crate::test_support::conn();
    let event_id = price_credit_call(&mut conn, &call, &fake, &facts);
    assert_eq!(window_rows(&conn, &event_id)[1], counted[0]);
    assert_eq!(estimates(&conn, &event_id), [None, Some(false)]);
}

/// The catalog's own doubts about a rate stand, and a key that this version
/// cannot read leaves the call queued.
#[test]
fn plan_credit_keeps_the_catalogs_refusals_and_rules() {
    let facts = credit_facts(json!([claude_rule(), chatgpt_rule()]));
    let input = |units| vec![measurement("input", Some(units))];
    let wire = |provider: &str, key: &str| WithheldFactWire {
        model: format!("{provider}/credit-model"),
        fact_key: key.into(),
        corrections: vec![],
    };

    // A withheld tier decides a long prompt; the served base price does not.
    let mut conn = conn();
    let mut row = credit_row();
    row.retain(|key, _| !key.contains(".above_context."));
    let fake = credit_reply("anthropic", row.clone());
    fake.response.lock().unwrap().withheld =
        vec![wire("anthropic", "rate.input.above_context.1000")];
    let call = credit_call("claude-code", "anthropic", CREDIT_START, None, input(2_000));
    let event_id = price_credit_call(&mut conn, &call, &fake, &facts);
    assert_eq!(
        window_rows(&conn, &event_id),
        [refused_row("input", "rate_withheld", Some("rate.input.above_context.1000"))]
    );
    // It also is what makes the base price of a long ChatGPT prompt an estimate.
    let fake = credit_reply("openai", row);
    fake.response.lock().unwrap().withheld = vec![wire("openai", "rate.input.above_context.1000")];
    let call = credit_call("codex", "openai", CREDIT_START, None, input(2_000));
    let event_id = price_credit_call(&mut conn, &call, &fake, &facts);
    assert_eq!(window_rows(&conn, &event_id), [priced_row("input", 6_000_000, "rate.input")]);
    assert_eq!(estimates(&conn, &event_id), [Some(true)]);

    let mut row = credit_row();
    row.insert("rate.input".into(), borrowed(rate(3_000_000_000)));
    let fake = credit_reply("openai", row);
    let call = credit_call("codex", "openai", CREDIT_START, None, input(100));
    let event_id = price_credit_call(&mut conn, &call, &fake, &facts);
    assert_eq!(
        window_rows(&conn, &event_id),
        [refused_row("input", "rate_inherited", Some("rate.input"))]
    );

    // The model's row bills a cache write above the threshold as input.
    let mut row = credit_row();
    row.insert("rate.cache_write".into(), rate(4_000_000_000));
    row.insert(
        "rate.cache_write.above_context.1000".into(),
        json!({"state": "billed_as", "key": "rate.input.above_context.1000"}),
    );
    let fake = credit_reply("anthropic", row);
    let measurements = vec![measurement("cache_write", Some(2_000))];
    let call = credit_call("claude-code", "anthropic", CREDIT_START, None, measurements);
    let event_id = price_credit_call(&mut conn, &call, &fake, &facts);
    assert_eq!(
        window_rows(&conn, &event_id),
        [priced_row("cache_write", 12_000_000, "rate.input.above_context.1000")]
    );

    let fake = credit_reply("openai", credit_row());
    fake.response.lock().unwrap().withheld = vec![wire("openai", "rate.input.above_context.new")];
    let call = credit_call("codex", "openai", CREDIT_START, None, input(100));
    let error = try_credit_call(&mut conn, &call, &fake, &facts).unwrap_err();
    assert!(
        matches!(
            &error,
            PricingError::Catalog(CatalogClientError::UnrecognizedRateFact { fact_key, .. })
                if fact_key == "rate.input.above_context.new"
        ),
        "{error:?}"
    );
    assert_eq!(queued(&conn).len(), 1);
}

/// A search costs its own price per request, never a price per million tokens,
/// also when a rule names a token rate for its class.
#[test]
fn plan_credit_does_not_price_other_units_as_tokens() {
    let mut conn = conn();
    let mut row = credit_row();
    let mut per_request = rate(10_000_000);
    per_request["per"] = json!(1);
    row.insert("rate.request.per_request".into(), per_request);
    let fake = credit_reply("openai", row);
    let search = MeasurementInput {
        unit: "request".into(),
        ..measurement("request", Some(2))
    };
    let mut misdirected = chatgpt_rule();
    misdirected["billed_as"] = json!({"rate.request.per_request": "rate.input"});
    for (rule, expected) in [
        (
            chatgpt_rule(),
            priced_row("request", 20_000_000, "rate.request.per_request"),
        ),
        (misdirected, refused_row("request", "no_rate", None)),
    ] {
        let call = credit_call(
            "codex",
            "openai",
            CREDIT_START,
            None,
            vec![search.clone(), measurement("input", Some(100))],
        );
        let event_id = price_credit_call(&mut conn, &call, &fake, &credit_facts(json!([rule])));
        assert_eq!(
            window_rows(&conn, &event_id),
            [priced_row("input", 300_000, "rate.input"), expected]
        );
    }
}

/// Inside a price window the selected rate must exist for that window.
#[test]
fn plan_credit_takes_the_price_of_the_calls_window() {
    let mut conn = conn();
    let mut row = credit_row();
    row.insert("rate.input.window.peak".into(), rate(6_000_000_000));
    let fake = credit_reply("openai", row);
    let window = json!({
        "provider": "openai", "window": "peak",
        "multiplier": {"numerator": 2, "denominator": 1}, "timezone": "UTC",
        // The calls are in the first minute of 1970, a Thursday.
        "spans": [{"weekdays": [4], "start_minute": 0, "end_minute": 60}],
        "established_at_ms": 0, "review_by_ms": 0, "source_ref": "", "quote": "",
    });
    fake.response.lock().unwrap().time_windows = vec![serde_json::from_value(window).unwrap()];
    let call = credit_call(
        "codex",
        "openai",
        CREDIT_START,
        None,
        vec![written(LIFETIME_30M, 100), measurement("output", Some(40))],
    );
    let facts = credit_facts(json!([chatgpt_rule()]));
    let event_id = price_credit_call(&mut conn, &call, &fake, &facts);
    assert_eq!(
        window_rows(&conn, &event_id),
        [
            priced_row("cache_write", 600_000, "rate.input.window.peak"),
            refused_row("output", "no_rate", Some("rate.output.window.peak")),
        ]
    );
}

/// A model's first price does not count for plan credit, so a refusal for want
/// of a row is final and never goes back into the queue.
#[test]
fn plan_credit_in_force_never_takes_or_waits_for_a_first_price() {
    let mut conn = conn();
    let first_ms = CREDIT_START + 10;
    let publish = |conn: &Connection, version| {
        crate::rate_era::publish(
            conn,
            &crate::rate_era::FetchedModel {
                provider: "openai".into(),
                model: "credit-model".into(),
                reference: None,
                segments: serde_json::from_value(json!({"rate.input": [
                    {"from_ms": 500, "until_ms": first_ms, "state": "absent"},
                    crate::test_support::priced_era(first_ms, None, 3_000_000_000 + version)
                ]}))
                .unwrap(),
            },
            version,
        )
        .unwrap();
    };
    let facts = credit_facts(json!([chatgpt_rule()]));
    let fake = credit_reply("openai", credit_row());
    fake.first_row_ms.store(first_ms, Ordering::SeqCst);
    let price = |conn: &mut Connection| {
        let measurements = vec![measurement("input", Some(100))];
        let call = credit_call("codex", "openai", CREDIT_START, None, measurements);
        let event_id = price_credit_call(conn, &call, &fake, &facts);
        assert_eq!(
            window_rows(conn, &event_id),
            [refused_row("input", "no_catalog_coverage", None)]
        );
        assert_eq!(queued(conn), Vec::<String>::new());
    };
    price(&mut conn);
    publish(&conn, 1);
    assert_eq!(queued(&conn), Vec::<String>::new());
    // The first price is already cached when this one is refused.
    price(&mut conn);
}
