// Calls whose prompt is above a context threshold. The ledger prices them by
// the same rates as the list value, so a report shows one amount for both.

use crate::catalog_client::CACHE_WRITE_TTLS;
use crate::multiplier::rates_from_snapshot;
use crate::valuation::{value_event, EventTokens};

const ASTRA: (&str, &str) = ("openai", "gpt-6.3-astra");
const ASTRA_THRESHOLD: i64 = 272_000;

/// GPT-6.3 Astra's published prices per million tokens: $8 input, $0.40 cache
/// read, $10 cache write and $40 output, and $16, $0.80, $20 and $60 for a
/// prompt above 272,000 tokens. Reasoning is billed as output.
fn astra() -> BTreeMap<String, Value> {
    facts([
        ("rate.input", rate(8_000_000_000)),
        ("rate.input.above_context.272000", rate(16_000_000_000)),
        ("rate.cache_read", rate(400_000_000)),
        ("rate.cache_read.above_context.272000", rate(800_000_000)),
        ("rate.cache_write", rate(10_000_000_000)),
        ("rate.cache_write.above_context.272000", rate(20_000_000_000)),
        ("rate.output", rate(40_000_000_000)),
        ("rate.output.above_context.272000", rate(60_000_000_000)),
        (
            "rate.reasoning",
            json!({"state": "billed_as", "key": "rate.output"}),
        ),
    ])
}

fn reply_for(model: (&str, &str), facts: BTreeMap<String, Value>) -> Arc<FakeCatalog> {
    let fake = FakeCatalog::new(BTreeMap::new());
    fake.response.lock().unwrap().models =
        BTreeMap::from([(format!("{}/{}", model.0, model.1), facts)]);
    fake
}

fn tier_call(
    producer: &str,
    producer_ref: &str,
    model: (&str, &str),
    mode: Option<&str>,
    measurements: Vec<MeasurementInput>,
) -> EventRecordRequest {
    let mut request: EventRecordRequest = serde_json::from_value(json!({
        "producer": producer, "producer_ref": producer_ref, "provider": model.0,
        "model": model.1, "occurred_at_ms": 700, "charge_basis": "metered_api",
        "measurements": measurements,
    }))
    .unwrap();
    request.step_detail.requested_mode = mode.map(str::to_owned);
    request
}

/// A call that sends `prompt` tokens, most of them read from the cache.
fn astra_call(producer: &str, prompt: i64) -> EventRecordRequest {
    let measurements = vec![
        measurement("input", Some(prompt - 270_000)),
        measurement("cache_read", Some(269_000)),
        measurement("cache_write", Some(1_000)),
        measurement("output", Some(500)),
        measurement("reasoning", Some(300)),
    ];
    tier_call(producer, &prompt.to_string(), ASTRA, None, measurements)
}

/// Records and prices a call the way the pricing pass does.
fn price_tier_call(
    conn: &mut Connection,
    call: &EventRecordRequest,
    fake: Arc<FakeCatalog>,
) -> String {
    let event_id = record_event(conn, call, 900).unwrap().event_id;
    reprice_event(
        conn,
        &event_id,
        &client(fake),
        1_000,
        PricingOrigin::PricingPass,
    )
    .unwrap();
    event_id
}

fn all_refused_as_tiered(roles: &[&str]) -> Vec<WindowRow> {
    roles
        .iter()
        .map(|role| refused_row(role, "rate_tiered", None))
        .collect()
}

#[test]
fn a_prompt_above_the_threshold_is_charged_at_the_tier_and_names_its_key() {
    for (prompt, expected) in [
        (
            ASTRA_THRESHOLD,
            vec![
                priced_row("cache_read", 107_600_000, "rate.cache_read"),
                priced_row("cache_write", 10_000_000, "rate.cache_write"),
                priced_row("input", 16_000_000, "rate.input"),
                priced_row("output", 20_000_000, "rate.output"),
                priced_row("reasoning", 12_000_000, "rate.output"),
            ],
        ),
        (
            ASTRA_THRESHOLD + 1,
            vec![
                priced_row(
                    "cache_read",
                    215_200_000,
                    "rate.cache_read.above_context.272000",
                ),
                priced_row(
                    "cache_write",
                    20_000_000,
                    "rate.cache_write.above_context.272000",
                ),
                priced_row("input", 32_016_000, "rate.input.above_context.272000"),
                priced_row("output", 30_000_000, "rate.output.above_context.272000"),
                priced_row("reasoning", 18_000_000, "rate.output.above_context.272000"),
            ],
        ),
    ] {
        let mut conn = conn();
        let call = astra_call("opencode", prompt);
        let event_id = price_tier_call(&mut conn, &call, reply_for(ASTRA, astra()));
        assert_eq!(window_rows(&conn, &event_id), expected, "prompt {prompt}");

        let explained = crate::report::explain_charge(
            &conn,
            &crate::report::ChargeExplainRequest { event_id },
        )
        .unwrap();
        let reasoning = &explained.measurements[4].charges[0];
        let entry = reasoning.catalog_entry.as_ref().unwrap();
        assert_eq!(entry["fact_key"], *expected[4].4.as_ref().unwrap());
        assert_eq!(entry["value"], astra()[expected[4].4.as_ref().unwrap()]);
    }
}

/// A rate that this version cannot read says nothing about the call. Above a
/// threshold it must fail the read as it does below one, so that the call waits
/// in the queue instead of getting a final refusal.
#[test]
fn an_unreadable_rate_keeps_a_call_above_the_threshold_queued() {
    const TIER: &str = "rate.input.above_context.272000";
    let mut per_unit = rate(16_000_000_000);
    per_unit["per"] = json!(1_000);
    let fails = |conn: &mut Connection, event_id: &str, served| {
        let catalog = client(reply_for(ASTRA, served));
        match reprice_event(conn, event_id, &catalog, 1_000, PricingOrigin::PricingPass) {
            Err(PricingError::Catalog(error)) => error,
            other => panic!("the read must fail: {other:?}"),
        }
    };
    let queue = |conn: &Connection, event_id: &str| -> (i64, i64, i64) {
        conn.query_row(
            "SELECT pricing_generation,
                    (SELECT count(*) FROM pricing_pending pending
                     WHERE pending.event_key=event.event_key),
                    (SELECT count(*) FROM priced_charge charge
                     WHERE charge.event_key=event.event_key)
             FROM usage_event event WHERE event_id=?1",
            [event_id],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
        )
        .unwrap()
    };
    for (index, unreadable) in [
        json!({"state": "future_variant"}),
        json!({"state": "unpriced", "reason": "not_established"}),
        json!({"state": "billed_as", "key": "rate.output"}),
        per_unit,
    ]
    .into_iter()
    .enumerate()
    {
        let mut conn = conn();
        let small = astra_call("opencode", ASTRA_THRESHOLD);
        let small = record_event(&mut conn, &small, 900).unwrap().event_id;
        let mut served = astra();
        served.insert("rate.input".into(), unreadable.clone());
        let expected = fails(&mut conn, &small, served);
        assert!(matches!(expected, CatalogClientError::InvalidRate { .. }));

        let call = astra_call("opencode", ASTRA_THRESHOLD + 1);
        let event_id = record_event(&mut conn, &call, 900).unwrap().event_id;
        // The rate the call needs, and one of a mode it doesn't use.
        for key in [TIER, "rate.input.mode.fast"] {
            let mut served = astra();
            served.insert(key.into(), unreadable.clone());
            assert_eq!(
                fails(&mut conn, &event_id, served),
                expected,
                "value {index} at {key}"
            );
            assert_eq!(queue(&conn, &event_id), (0, 1, 0), "value {index} at {key}");
        }

        let catalog = client(reply_for(ASTRA, astra()));
        let pass = PricingOrigin::PricingPass;
        reprice_event(&mut conn, &event_id, &catalog, 2_000, pass).unwrap();
        assert_eq!(
            window_rows(&conn, &event_id)[2],
            priced_row("input", 32_016_000, TIER)
        );
        assert_eq!(queue(&conn, &event_id), (1, 0, 5));
    }
}

/// A withheld fact can carry a tier key that only a newer version can read. The
/// call waits for that version instead of getting a final refusal, below the
/// known threshold and above it.
#[test]
fn a_withheld_tier_that_cannot_be_read_keeps_the_call_queued() {
    const FUTURE: &str = "rate.input.above_context.future";
    for prompt in [ASTRA_THRESHOLD, ASTRA_THRESHOLD + 1] {
        let mut conn = conn();
        let fake = reply_for(ASTRA, astra());
        fake.response.lock().unwrap().withheld = vec![WithheldFactWire {
            model: format!("{}/{}", ASTRA.0, ASTRA.1),
            fact_key: FUTURE.into(),
            corrections: vec![],
        }];
        let call = astra_call("opencode", prompt);
        let event_id = record_event(&mut conn, &call, 900).unwrap().event_id;
        let pass = PricingOrigin::PricingPass;
        let refused = reprice_event(&mut conn, &event_id, &client(fake), 1_000, pass);
        assert!(
            matches!(
                &refused,
                Err(PricingError::Catalog(CatalogClientError::UnrecognizedRateFact {
                    fact_key, ..
                })) if fact_key == FUTURE
            ),
            "{prompt}: {refused:?}"
        );
        let state: (i64, i64) = conn
            .query_row(
                "SELECT (SELECT count(*) FROM pricing_pending),
                        (SELECT count(*) FROM priced_charge)",
                [],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .unwrap();
        assert_eq!(state, (1, 0), "{prompt}");
    }
}

/// The size of an event that sums up several requests says nothing about one of
/// them. The list value uses base rates for it and counts the tokens apart; the
/// ledger records money only where the base rate is certain.
#[test]
fn a_summed_event_is_charged_only_when_no_request_can_be_above_the_threshold() {
    let roles = ["cache_read", "cache_write", "input", "output", "reasoning"];
    let mut conn = conn();
    for producer in ["goose", "broca"] {
        let below = astra_call(producer, ASTRA_THRESHOLD);
        let event_id = price_tier_call(&mut conn, &below, reply_for(ASTRA, astra()));
        let rows = window_rows(&conn, &event_id);
        assert_eq!(rows[2], priced_row("input", 16_000_000, "rate.input"));
        assert!(rows.iter().all(|row| row.1 == "priced"));

        let above = astra_call(producer, ASTRA_THRESHOLD + 1);
        let event_id = price_tier_call(&mut conn, &above, reply_for(ASTRA, astra()));
        assert_eq!(window_rows(&conn, &event_id), all_refused_as_tiered(&roles));
        // No rate could price it, so one that cannot be read changes nothing.
        let mut unreadable = astra();
        unreadable.insert(
            "rate.input.above_context.272000".into(),
            json!({"state": "future_variant"}),
        );
        let mut call = above.clone();
        call.producer_ref = "with-an-unreadable-rate".into();
        let event_id = price_tier_call(&mut conn, &call, reply_for(ASTRA, unreadable));
        assert_eq!(window_rows(&conn, &event_id), all_refused_as_tiered(&roles));
        let (numerator, unvalued) = list_value(&above, &reply_for(ASTRA, astra()));
        assert!(numerator > 0 && unvalued.is_empty());
    }
}

/// Goose has both kinds of events: single requests, and totals of chats from
/// before it kept requests. A request's `producer_ref` goes on after the session
/// id, and a total's is the session id alone.
#[test]
fn a_goose_request_is_charged_at_the_tier_and_a_chat_total_is_refused() {
    let mut conn = conn();
    let mut price = |producer_ref: &str| {
        let mut call = astra_call("goose", ASTRA_THRESHOLD + 1);
        call.producer_lineage = Some("20260801_1".into());
        call.session = Some("20260801_1".into());
        call.producer_ref = producer_ref.into();
        let event_id = price_tier_call(&mut conn, &call, reply_for(ASTRA, astra()));
        window_rows(&conn, &event_id)
    };
    assert_eq!(
        price("20260801_1:1785542400:7")[2],
        priced_row("input", 32_016_000, "rate.input.above_context.272000")
    );
    assert_eq!(
        price("20260801_1"),
        all_refused_as_tiered(&["cache_read", "cache_write", "input", "output", "reasoning"])
    );
}

/// A request that thalamus-harness records without a transcript, such as a
/// compaction, is one request, like a transcript's call.
#[test]
fn every_source_of_single_requests_is_charged_at_the_tier() {
    let mut conn = conn();
    for producer in ["claude-code", "codex", "gemini", "omp", "opencode", "pi", "thalamus-harness"] {
        let call = astra_call(producer, ASTRA_THRESHOLD + 1);
        let event_id = price_tier_call(&mut conn, &call, reply_for(ASTRA, astra()));
        assert_eq!(
            window_rows(&conn, &event_id)[2],
            priced_row("input", 32_016_000, "rate.input.above_context.272000"),
            "{producer}"
        );
    }
}

/// OpenCode's own summary of a chat is priced like a reply of the same model:
/// at the rate of the mode in its name, and in the tier of its prompt.
#[test]
fn an_opencode_compaction_is_priced_like_a_reply() {
    let compaction = crate::opencode_compaction::reference("msg_summary");
    let mut conn = conn();
    let mut rows = |model, facts: fn() -> BTreeMap<String, Value>, input| {
        ["msg_reply", compaction.as_str()].map(|reference| {
            let measurements = vec![measurement("input", Some(input))];
            let reference = format!("{reference}-{}", input);
            let call = tier_call("opencode", &reference, model, None, measurements);
            let event_id = price_tier_call(&mut conn, &call, reply_for(ASTRA, facts()));
            window_rows(&conn, &event_id)
        })
    };
    let [reply, summary] = rows(ASTRA, astra, ASTRA_THRESHOLD + 1);
    assert_eq!(reply[0].4.as_deref(), Some("rate.input.above_context.272000"));
    assert_eq!(summary, reply);

    fn with_fast() -> BTreeMap<String, Value> {
        BTreeMap::from([
            ("rate.input".into(), rate(3_000_000_000)),
            ("rate.input.mode.fast".into(), rate(7_000_000_000)),
        ])
    }
    let fast = format!("{}-fast", ASTRA.1);
    let [reply, summary] = rows((ASTRA.0, &fast), with_fast, 1_000);
    assert_eq!(reply, [priced_row("input", 7_000_000, "rate.input.mode.fast")]);
    assert_eq!(summary, reply);
}

#[test]
fn an_unknown_prompt_on_a_tiered_model_stays_refused() {
    let mut call = astra_call("opencode", ASTRA_THRESHOLD);
    call.measurements[1] = measurement("cache_read", None);
    let mut conn = conn();
    let event_id = price_tier_call(&mut conn, &call, reply_for(ASTRA, astra()));
    let roles = ["cache_read", "cache_write", "input", "output", "reasoning"];
    assert_eq!(window_rows(&conn, &event_id), all_refused_as_tiered(&roles));
}

/// A stated mode without a price of its own above the threshold is not charged
/// at the tier of another mode, nor at its own rate below the threshold.
#[test]
fn a_mode_without_its_own_tier_price_stays_unpriced() {
    let mut served = astra();
    served.insert("rate.input.mode.fast".into(), rate(9_000_000_000));
    served.insert("rate.output.mode.fast".into(), rate(50_000_000_000));
    served.insert(
        "rate.output.above_context.272000.mode.fast".into(),
        rate(70_000_000_000),
    );
    let call = tier_call(
        "opencode",
        "fast",
        ASTRA,
        Some("fast"),
        vec![
            measurement("input", Some(300_000)),
            measurement("output", Some(1_000)),
        ],
    );
    let mut conn = conn();
    let event_id = price_tier_call(&mut conn, &call, reply_for(ASTRA, served));
    assert_eq!(
        window_rows(&conn, &event_id),
        [
            refused_row(
                "input",
                "no_rate",
                Some("rate.input.above_context.272000.mode.fast")
            ),
            priced_row(
                "output",
                70_000_000,
                "rate.output.above_context.272000.mode.fast"
            ),
        ]
    );
}

/// Inside a price window, a call above the threshold needs a rate that names
/// both. The list value says the same.
#[test]
fn a_tier_inside_a_price_window_needs_a_rate_for_both() {
    let both = "rate.input.above_context.100.window.peak";
    for (served, expected) in [
        // Twice the tier's rate, as the served peak multiplier says.
        (Some(600_000_000), priced_row("input", 600_000_000, both)),
        (Some(500_000_000), refused_row("input", "rate_uncertain", Some(both))),
        (None, refused_row("input", "no_rate", Some(both))),
    ] {
        let mut reply = served_reply("deepseek-peak-both-schedules.json");
        let model = reply.models.get_mut("deepseek/deepseek-flash").unwrap();
        model.insert("rate.input.above_context.100".into(), rate(300_000_000));
        if let Some(units) = served {
            model.insert(both.into(), rate(units));
        }
        let at = september(1, 1);
        let mut call = tier_call(
            "opencode",
            "peak",
            DEEPSEEK_FLASH,
            None,
            vec![
                measurement("input", Some(ONE_MILLION)),
                measurement("output", Some(ONE_MILLION)),
            ],
        );
        call.occurred_at_ms = Some(at);
        let fake = FakeCatalog::new(BTreeMap::new());
        *fake.response.lock().unwrap() = reply;
        let mut conn = conn();
        let event_id = price_tier_call(&mut conn, &call, fake.clone());
        // Output has no tier, so its ordinary window rate prices it.
        assert_eq!(
            window_rows(&conn, &event_id),
            [expected, deepseek_peak().remove(1)]
        );
        let input = served.filter(|units| *units == 600_000_000).unwrap_or(0);
        let (numerator, unvalued) = list_value(&call, &fake);
        assert_eq!(numerator, i128::from(input + 1_200_000_000) * NUMERATOR_SCALE);
        assert_eq!(unvalued.len(), usize::from(input == 0));
    }
}

/// An operator reprices a call that was refused before the ledger could choose a
/// tier. A second request finds nothing left to price.
#[test]
fn an_old_tier_refusal_is_superseded_by_a_reprice_exactly_once() {
    let mut conn = conn();
    let call = astra_call("opencode", ASTRA_THRESHOLD + 1);
    let event_id = record_event(&mut conn, &call, 900).unwrap().event_id;
    let plan = read_reprice(&conn, &event_id).unwrap();
    let refusal = unpriced_all(
        &plan,
        UnpricedReason::RateTiered,
        Some("models.dev".into()),
        Some(700),
        None,
    );
    let tx = conn.transaction().unwrap();
    commit_reprice_in_tx(&tx, &plan, &refusal, 1_000, PricingOrigin::PricingPass).unwrap();
    tx.commit().unwrap();

    let catalog = client(reply_for(ASTRA, astra()));
    let operator = PricingOrigin::OperatorReprice;
    let outcome = reprice_event(&mut conn, &event_id, &catalog, 2_000, operator).unwrap();
    assert_eq!(outcome.measurements_repriced, 5);
    assert_eq!(
        event_pricing_outcome(&conn, &event_id).unwrap(),
        EventPricingOutcome::Priced {
            charge_nanos: 215_200_000 + 20_000_000 + 32_016_000 + 30_000_000 + 18_000_000,
            measurement_count: 5,
        }
    );
    let rows = window_rows(&conn, &event_id);
    assert_eq!(
        rows[..2],
        [
            refused_row("cache_read", "rate_tiered", None),
            priced_row(
                "cache_read",
                215_200_000,
                "rate.cache_read.above_context.272000"
            ),
        ]
    );
    assert!(matches!(
        reprice_event(&mut conn, &event_id, &catalog, 3_000, operator),
        Err(PricingError::Refused(PricingRefusal::AlreadyPriced))
    ));
    assert_eq!(window_rows(&conn, &event_id), rows);
}

/// The list value of a call against a reply, before any rounding, and why each
/// measurement without one has none, by its position.
fn list_value(
    call: &EventRecordRequest,
    fake: &Arc<FakeCatalog>,
) -> (i128, BTreeMap<usize, String>) {
    let (provider, model) = (
        call.provider.clone().unwrap(),
        call.model.clone().unwrap(),
    );
    let at = call.occurred_at_ms.unwrap();
    let lookup = client(fake.clone()).get(&provider, &model, at).unwrap();
    let CatalogLookup::Resolved(snapshot) = lookup else {
        panic!("the fake catalog always answers");
    };
    list_value_at(call, &rates_from_snapshot(&snapshot))
}

fn list_value_at(
    call: &EventRecordRequest,
    rates: &ModelResolution,
) -> (i128, BTreeMap<usize, String>) {
    let event = EventTokens {
        producer: call.producer.clone(),
        provider: call.provider.clone().unwrap(),
        occurred_at_ms: call.occurred_at_ms,
        model: call.model.clone(),
        mode: call.step_detail.requested_mode.clone(),
        one_request: false,
        roles: call
            .measurements
            .iter()
            .map(|measured| {
                (
                    measured.role.clone(),
                    measured.unit.clone(),
                    measured.source.clone(),
                    measured.quantity_units,
                    measured.quantity_exponent,
                )
            })
            .collect(),
    };
    let value = value_event(Some(rates), &event).unwrap();
    let unvalued = value
        .unpriced
        .into_iter()
        .flat_map(|part| {
            let reason = part.reason;
            part.measurements
                .into_iter()
                .map(move |index| (index, reason.clone()))
        })
        .collect();
    (value.numerator, unvalued)
}

struct Dice(u64);

impl Dice {
    fn below(&mut self, bound: i64) -> i64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        i64::try_from((self.0 >> 11) % u64::try_from(bound).unwrap()).unwrap()
    }

    fn one_in(&mut self, bound: i64) -> bool {
        self.below(bound) == 0
    }
}

const RANDOM_MODEL: (&str, &str) = ("provider", "model");
const RANDOM_THRESHOLDS: [i64; 3] = [1_000, 2_000, 5_000];

/// A reply with a random part of every key a model can have: tiers, modes, cache
/// lifetimes and their combinations, priced, zero, borrowed, missing, refused
/// and withheld, with and without billing rules.
fn random_reply(dice: &mut Dice) -> Arc<FakeCatalog> {
    let tiers = usize::try_from(dice.below(4)).unwrap();
    let mut served = BTreeMap::new();
    let mut withheld = Vec::new();
    for role in ["input", "output", "cache_read", "cache_write", "reasoning"] {
        let ttls: &[_] = match role {
            "cache_write" => &[None, Some("5m"), Some("1h")],
            _ => &[None],
        };
        for tier in std::iter::once(None).chain(RANDOM_THRESHOLDS[..tiers].iter().map(Some)) {
            for mode in [None, Some("fast"), Some("slow")] {
                for ttl in ttls {
                    let selectors: BTreeMap<String, String> = [
                        ("above_context", tier.map(i64::to_string)),
                        ("mode", mode.map(str::to_owned)),
                        ("ttl", ttl.map(str::to_owned)),
                    ]
                    .into_iter()
                    .filter_map(|(name, value)| Some((name.to_owned(), value?)))
                    .collect();
                    let key = token_rate_key(role, &selectors);
                    let rule = match (role, selectors.len(), tier) {
                        ("reasoning", 0, _) if dice.one_in(2) => Some("rate.output".into()),
                        ("cache_write", 0, _) if dice.one_in(2) => Some("rate.input".into()),
                        ("cache_write", 1, Some(tier)) if dice.one_in(3) => {
                            Some(format!("rate.input.above_context.{tier}"))
                        }
                        _ => None,
                    };
                    if let Some(target) = rule {
                        served.insert(key, json!({"state": "billed_as", "key": target}));
                        continue;
                    }
                    if dice.one_in(if selectors.is_empty() { 8 } else { 2 }) {
                        continue;
                    }
                    // Whole nanodollars per token, so that rounding each charge
                    // and rounding the event's sum give the same amount.
                    let priced = rate((1 + dice.below(60_000)) * 1_000_000);
                    let value = match dice.below(20) {
                        0 => {
                            withheld.push(WithheldFactWire {
                                model: "provider/model".into(),
                                fact_key: key,
                                corrections: vec![],
                            });
                            continue;
                        }
                        1 => stated_zero(),
                        2 => borrowed(priced),
                        3 => borrowed(stated_zero()),
                        4 => json!({"state": "unpriced", "reason": "missing_rate"}),
                        5 => json!({"state": "unpriced", "reason": "unknown_charge_basis"}),
                        _ => priced,
                    };
                    served.insert(key, value);
                }
            }
        }
    }
    let fake = reply_for(RANDOM_MODEL, served);
    fake.response.lock().unwrap().withheld = withheld;
    fake
}

/// Adds a price window that most random calls are in, and for most prices of the
/// model twice that price inside it. The rest are missing or can't be used.
fn add_random_window(dice: &mut Dice, fake: &FakeCatalog) {
    let mut reply = fake.response.lock().unwrap();
    let window = json!({
        "provider": RANDOM_MODEL.0, "window": "peak",
        "multiplier": {"numerator": 2, "denominator": 1},
        "timezone": if dice.one_in(12) { "Asia/Shanghai" } else { "UTC" },
        // The calls are in the first minute of 1970, a Thursday.
        "spans": [{"weekdays": [4], "start_minute": i64::from(dice.one_in(6)), "end_minute": 60}],
        "established_at_ms": 0, "review_by_ms": 0, "source_ref": "", "quote": "",
    });
    reply.time_windows = vec![serde_json::from_value(window).unwrap()];
    let row = reply.models.get_mut("provider/model").unwrap();
    let mut withheld = Vec::new();
    for (key, mut value) in row.clone() {
        let Some(units) = value["units"].as_i64().filter(|_| value["state"] == "priced") else {
            continue;
        };
        value["units"] = json!(2 * units);
        let key = format!("{key}.window.peak");
        match dice.below(16) {
            0 | 1 => continue,
            2 => value["units"] = json!(3 * units),
            3 => value = json!({"state": "unpriced", "reason": "missing_rate"}),
            4 => {
                withheld.push(WithheldFactWire {
                    model: "provider/model".into(),
                    fact_key: key,
                    corrections: vec![],
                });
                continue;
            }
            _ => {}
        }
        row.insert(key, value);
    }
    reply.withheld.extend(withheld);
}

/// Lets the model come only after the calls, some of them too early for its first
/// price, and caches its rate history as the refresher does. In every fourth
/// history the price windows are first defined after the calls.
fn add_random_first_price(dice: &mut Dice, conn: &Connection, fake: &FakeCatalog) {
    const REACH_MS: i64 = 3 * DAY_MS;
    let call_ms = 700;
    let first_ms = call_ms
        + [1, HOUR_MS, REACH_MS, REACH_MS + 1][usize::try_from(dice.below(4)).unwrap()];
    fake.first_row_ms.store(first_ms, Ordering::SeqCst);
    fake.refuses_without_row.store(dice.one_in(2), Ordering::SeqCst);
    let mut reply = fake.response.lock().unwrap();
    if dice.one_in(4) {
        for window in &mut reply.time_windows {
            window.established_at_ms = call_ms + 1;
        }
    }
    let facts = &reply.models["provider/model"];
    let withheld = reply.withheld.iter().map(|fact| &fact.fact_key);
    let segments: BTreeMap<_, _> = facts
        .iter()
        .map(|(key, value)| (key, json!({"state": "value", "value": value})))
        .chain(withheld.map(|key| (key, json!({"state": "refused", "reason": "correction"}))))
        .map(|(key, mut segment)| {
            segment["from_ms"] = json!(first_ms);
            segment["until_ms"] = Value::Null;
            let before = json!({"from_ms": 500, "until_ms": first_ms, "state": "absent"});
            (key.clone(), json!([before, segment]))
        })
        .collect();
    let history = serde_json::from_value(json!({
        "source": "fake", "provider_id": RANDOM_MODEL.0, "model_id": RANDOM_MODEL.1,
        "fact_prefix": "rate.", "served_by_key": segments, "eras": [],
        "time_windows": reply.time_windows,
    }))
    .unwrap();
    crate::test_support::publish_windows(conn, history);
}

/// A call whose prompt lies just below, at or above a threshold, or anywhere.
fn random_call(dice: &mut Dice, reference: &str) -> EventRecordRequest {
    let threshold = RANDOM_THRESHOLDS[usize::try_from(dice.below(3)).unwrap()];
    let prompt = if dice.one_in(3) {
        dice.below(7_000)
    } else {
        threshold - 1 + dice.below(3)
    };
    let cache_read = dice.below(prompt + 1);
    let written = dice.below(prompt - cache_read + 1);
    let mut measurements = vec![
        measurement("input", Some(prompt - cache_read - written)),
        measurement("cache_read", Some(cache_read)),
    ];
    if dice.one_in(2) {
        measurements.push(measurement("cache_write", Some(written)));
    } else {
        let short = dice.below(written + 1);
        for (ttl, quantity) in [("5m", short), ("1h", written - short)] {
            let (unit, _) = CACHE_WRITE_TTLS.iter().find(|(_, name)| *name == ttl).unwrap();
            measurements.push(MeasurementInput {
                unit: (*unit).into(),
                ..measurement("cache_write", Some(quantity))
            });
        }
    }
    let output = (!dice.one_in(12)).then(|| dice.below(500));
    measurements.push(measurement("output", output));
    measurements.push(measurement("reasoning", Some(dice.below(500))));
    let producer = crate::valuation::PER_REQUEST_PRODUCERS
        [usize::try_from(dice.below(7)).unwrap()];
    // The catalog never serves "priority" here.
    let mode = [None, Some("standard"), Some("fast"), Some("slow"), Some("priority")]
        [usize::try_from(dice.below(5)).unwrap()];
    tier_call(producer, reference, RANDOM_MODEL, mode, measurements)
}

/// The ledger's amount equals the list value to the nanodollar, or neither has
/// one, measurement by measurement. One difference is intended and allowed here:
///
/// - a zero that the provider states beside an own rate above zero is a charge
///   of 0 in the ledger and has no list value.
///
/// A third of the calls are older than the model, so that its first price counts for
/// them or doesn't. Their list value comes from the cached rate history.
///
/// The others need a call or a reply that this test does not generate:
///
/// - an event that sums up requests and is above a threshold has a list value at
///   base rates only
///   (`a_summed_event_is_charged_only_when_no_request_can_be_above_the_threshold`);
/// - a price borrowed under an alias is valued at the aliased model's rates once
///   the rate cache has followed the alias. Against one reply neither side takes
///   a borrowed price, which this test does check;
/// - a price in another currency is charged in that currency and has no list
///   value in dollars; and
/// - rounding to a quantum and a minimum quantity are applied to charges only.
#[test]
fn the_ledger_charges_what_the_list_value_says_for_random_replies_and_calls() {
    #[derive(Debug, Default)]
    struct Seen {
        tier: usize,
        tier_mode: usize,
        tier_lifetime: usize,
        tier_of_other_role: usize,
        base_beside_tier: usize,
        window: usize,
        window_tier: usize,
        window_of_other_role: usize,
        base_beside_window: usize,
        first_price: usize,
        first_price_in_window: usize,
        no_first_price: usize,
        zero_only_in_ledger: usize,
        neither: usize,
    }
    let mut seen = Seen::default();
    let mut conn = conn();
    for case in 0..4_000_u64 {
        let mut dice = Dice((case + 1).wrapping_mul(0x9e37_79b9_7f4a_7c15));
        let fake = random_reply(&mut dice);
        let call = random_call(&mut dice, &case.to_string());
        let windowed = case % 2 == 0;
        if windowed {
            add_random_window(&mut dice, &fake);
        }
        let new_model = case % 3 == 0;
        if new_model {
            add_random_first_price(&mut dice, &conn, &fake);
        }
        let event_id = price_tier_call(&mut conn, &call, fake.clone());
        let (numerator, unvalued) = if new_model {
            let (provider, model) = RANDOM_MODEL;
            let rates = crate::rate_era::resolve(&conn, provider, model, 700).unwrap();
            list_value_at(&call, &rates.unwrap())
        } else {
            list_value(&call, &fake)
        };
        let context = || {
            let reply = fake.response.lock().unwrap().models.clone();
            format!("case {case}: {call:?} against {reply:#?}")
        };
        let mut charged = 0;
        let mut keys = Vec::new();
        for (index, measured) in call.measurements.iter().enumerate() {
            let (outcome, nanos, reason, key): (String, Option<i64>, Option<String>, Option<String>) =
                conn.query_row(
                    "SELECT outcome,charge_nanos,unpriced_reason,
                            json_extract(catalog_entry,'$.fact_key')
                     FROM priced_charge JOIN usage_event USING(event_key)
                     WHERE event_id=?1 AND role=?2 AND unit=?3",
                    params![event_id, measured.role, measured.unit],
                    |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?)),
                )
                .unwrap();
            charged += i128::from(nanos.unwrap_or(0));
            if measured.quantity_units == Some(0) {
                assert_eq!(nanos.unwrap_or(0), 0, "{}", context());
                continue;
            }
            match unvalued.get(&index).map(String::as_str) {
                None => {
                    assert_eq!(outcome, "priced", "{index} {reason:?} {}", context());
                    keys.push((measured.role.as_str(), key.unwrap()));
                }
                Some("stated_zero_requires_policy") if outcome == "priced" => {
                    assert_eq!(nanos, Some(0), "{index} {}", context());
                    seen.zero_only_in_ledger += 1;
                }
                Some(list_reason) => {
                    assert_eq!(outcome, "unpriced", "{index} {list_reason} {}", context());
                    seen.neither += 1;
                }
            }
        }
        assert_eq!(charged * NUMERATOR_SCALE, numerator, "{}", context());

        if new_model {
            let in_window = keys.iter().any(|(_, key)| key.ends_with(".window.peak"));
            seen.first_price += usize::from(!keys.is_empty());
            seen.first_price_in_window += usize::from(in_window);
            seen.no_first_price += usize::from(keys.is_empty());
        }
        let tiered = |key: &str| key.contains(".above_context.");
        for (role, key) in keys.iter().filter(|(_, key)| tiered(key)) {
            seen.tier += 1;
            seen.tier_mode += usize::from(key.contains(".mode."));
            seen.tier_lifetime += usize::from(key.contains(".ttl."));
            seen.tier_of_other_role += usize::from(!key.starts_with(&format!("rate.{role}.")));
        }
        for (role, key) in keys.iter().filter(|(_, key)| key.ends_with(".window.peak")) {
            seen.window += 1;
            seen.window_tier += usize::from(tiered(key));
            seen.window_of_other_role += usize::from(!key.starts_with(&format!("rate.{role}.")));
        }
        seen.base_beside_window += usize::from(
            windowed && keys.iter().any(|(_, key)| !key.ends_with(".window.peak")),
        );
        seen.base_beside_tier += usize::from(
            keys.iter().any(|(_, key)| tiered(key)) && keys.iter().any(|(_, key)| !tiered(key)),
        );
    }
    let Seen {
        tier,
        tier_mode,
        tier_lifetime,
        tier_of_other_role,
        base_beside_tier,
        window,
        window_tier,
        window_of_other_role,
        base_beside_window,
        first_price,
        first_price_in_window,
        no_first_price,
        zero_only_in_ledger,
        neither,
    } = seen;
    assert!(
        [
            tier,
            tier_mode,
            tier_lifetime,
            tier_of_other_role,
            base_beside_tier,
            window,
            window_tier,
            window_of_other_role,
            base_beside_window,
            first_price,
            first_price_in_window,
            no_first_price,
            zero_only_in_ledger,
            neither
        ]
        .iter()
        .all(|count| *count > 50),
        "{seen:?}"
    );
}
