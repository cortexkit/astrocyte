use std::path::Path;

use astrocyte_core::budget_holds::store::{CardContext, CardFilingRequest, CardFormat, LimitKey};
use astrocyte_core::budget_holds::{RequestTerms, SavedField};
use serde_json::json;

use super::super::filing;
use super::*;

const DOLLAR: i64 = 1_000_000_000;
const CENT: i64 = DOLLAR / 100;

fn saved_card() -> BudgetCard {
    BudgetCard {
        card_id: "example-card".into(),
        request_id: "example-request".into(),
        hold_request_id: "example-request".into(),
        hold_id: None,
        limit: LimitKey {
            scope: "overall".into(),
            scope_id: "overall".into(),
            period_kind: "day".into(),
            period_start_ms: 0,
            limit_nanos: 5 * DOLLAR,
        },
        further_limits: Vec::new(),
        estimated_nanos: 4 * DOLLAR,
        counted_nanos: 280 * CENT,
        held_nanos: None,
        agent_id: Some("example-agent".into()),
        project_id: None,
        credential_id: Some("example-sign-in".into()),
        created_at_ms: 1,
        sent_state: "unsent".into(),
        state: "pending".into(),
        answered_at_ms: None,
        require_presence: true,
        explain_no_answer: true,
        elicitation_id: None,
        card_expires_at_ms: None,
        media_context: None,
        filing_request: Some(CardFilingRequest {
            spender_module: "example-spender".into(),
            format: CardFormat::English,
            round_money: false,
            round_run_total: false,
            wording: None,
            balance: Some(CardBalance {
                paid_nanos: DOLLAR,
                held_nanos: 180 * CENT,
                estimated_nanos: 0,
                increase_nanos: None,
            }),
            run: SavedField::Absent,
        }),
        proof: SavedField::Absent,
    }
}

fn fixture(path: &str) -> Value {
    let path = Path::new(env!("CARGO_MANIFEST_DIR")).join(path);
    serde_json::from_slice(&std::fs::read(path).unwrap()).unwrap()
}

fn p(code: &str, values: Value) -> Value {
    if values.is_null() {
        json!({"code":code,"module":"astrocyte"})
    } else {
        json!({"code":code,"module":"astrocyte","values":values})
    }
}

fn p0(code: &str) -> Value {
    p(code, Value::Null)
}

fn usd(nanos: i64) -> Value {
    json!({"currency":"USD","nanos":nanos})
}

fn cash(code: &str, nanos: i64) -> Value {
    p(code, json!({"amount":usd(nanos)}))
}

fn row(label: &str, value: Value) -> Value {
    json!({"label":p0(label),"value":value})
}

fn expected(
    title: Value,
    sentences: Vec<Value>,
    facts: Vec<Value>,
    allow: (&str, Value),
    blocked: Option<&str>,
) -> Value {
    let mut words = json!({
        "title":title, "prompt":{"join":"sentences","of":sentences},
        "facts":facts, "target":{"label":p0("tracker")},
        "options":{(allow.0):{"label":allow.1}, "deny":{"label":p0("deny")}}
    });
    if let Some(code) = blocked {
        words["no_answer"] = p0(code);
    }
    words
}

fn once() -> (&'static str, Value) {
    ("allow_once", p0("allow_once"))
}

fn assert_words(name: &str, card: &BudgetCard, params: &Value, want: Value) {
    let words = project(card).unwrap_or_else(|| panic!("missing words for {name}"));
    assert_eq!(words, want, "{name}");
    let list = cortexkit_causes::CauseList::parse(include_bytes!(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/test-vectors/causes-astrocyte.json"
    )))
    .unwrap();
    for text in [&words["title"], &words["prompt"], &words["target"]["label"]]
        .into_iter()
        .chain(words.get("no_answer"))
        .chain(
            words["facts"]
                .as_array()
                .unwrap()
                .iter()
                .flat_map(|row| [&row["label"], &row["value"]]),
        )
        .chain(
            words["options"]
                .as_object()
                .unwrap()
                .values()
                .map(|option| &option["label"]),
        )
    {
        let text = Text::from_json(text).unwrap();
        assert!(text.phrases().next().is_some());
        assert_eq!(list.allows_text(&text).unwrap(), 0, "foreign phrase");
    }
    assert!(params.get("words").is_none());
    assert_eq!(
        words.get("no_answer").is_some(),
        params.get("no_answer").is_some()
    );
    let options = params["options"].as_array().unwrap();
    assert_eq!(words["options"].as_object().unwrap().len(), options.len());
    for option in options {
        let id = option["id"].as_str().unwrap();
        assert!(words["options"][id].get("label").is_some(), "{name}: {id}");
    }
    assert_eq!(
        words["facts"].as_array().unwrap().len(),
        params["facts"].as_array().unwrap().len()
    );

    let mut translated = card.clone();
    translated.filing_request.as_mut().unwrap().format = CardFormat::Translatable;
    let mut actual = filing(&translated).unwrap();
    assert_eq!(actual.as_object_mut().unwrap().remove("words"), Some(words));
    assert_eq!(&actual, params);
    if let Some(dir) = std::env::var_os("ASTROCYTE_WORD_EXAMPLES") {
        let dir = Path::new(&dir);
        std::fs::create_dir_all(dir).unwrap();
        translated.card_id = format!("example-{name}");
        let params = filing(&translated).unwrap();
        let mut bytes =
            serde_json::to_vec_pretty(&json!({"method":"consent.request","params":params}))
                .unwrap();
        bytes.push(b'\n');
        std::fs::write(dir.join(format!("{name}.json")), bytes).unwrap();
    }
}

fn remaining(scope: &str, period: &str, cap: i64, left: i64) -> Value {
    p(
        "limit_remaining",
        json!({"scope":scope,"period":period,"limit":usd(cap),"left":usd(left)}),
    )
}

fn used(scope: &str, period: &str, cap: i64) -> Value {
    p(
        "limit_used",
        json!({"scope":scope,"period":period,"limit":usd(cap)}),
    )
}

fn balance_facts(
    scope: &str,
    period: &str,
    cap: i64,
    paid: i64,
    held: i64,
    pending: i64,
) -> Vec<Value> {
    let paid_label = if period == "day" {
        "paid_today"
    } else {
        "paid_month"
    };
    vec![
        json!({"label":p("other_limit", json!({"scope":scope,"period":period})),"value":cash("amount",cap)}),
        row(paid_label, cash("amount", paid)),
        row("reserved", cash("amount", held)),
        row("pending_price", cash("amount", pending)),
    ]
}

fn optional_str(value: &Value) -> Option<String> {
    value.as_str().map(str::to_owned)
}

#[test]
fn words_match_all_spend_card_balance_filings() {
    // Amounts in cents. The vectors expose the total, not the saved split.
    let samples = [
        ("fleet", 150, 325, 115, 410, None),
        ("fonso", 0, 200, 0, 300, None),
        ("project", 0, 200, 0, 300, None),
        ("remaining", 100, 180, 0, 220, None),
        ("restored-run", 0, 500, 0, 500, Some(800)),
        ("search", 100, 180, 0, 220, None),
        ("several-limits", 0, 200, 0, 300, None),
        ("sign-in", 0, 200, 0, 300, None),
        ("unpriced", 500, 0, 0, 0, None),
        ("used-up", 500, 0, 0, 0, None),
    ];
    for (name, paid, held, pending, left, increase) in samples {
        let sample = fixture(&format!("test-vectors/spend-card-balance-v1/{name}.json"));
        let request = &sample["request"]["params"];
        let reply = &sample["reply"]["result"];
        let limit = &reply["limit"];
        let scope = limit["scope"].as_str().unwrap();
        let period = limit["period"].as_str().unwrap();
        let cap = limit["limit_nanos"].as_i64().unwrap();
        let mut card = saved_card();
        card.limit = LimitKey {
            scope: scope.into(),
            scope_id: limit["id"].as_str().unwrap_or("overall").into(),
            period_kind: period.into(),
            period_start_ms: 0,
            limit_nanos: cap,
        };
        card.request_id = request["request_id"].as_str().unwrap().into();
        card.agent_id = optional_str(&request["agent_id"]);
        card.project_id = optional_str(&request["project_id"]);
        card.credential_id = optional_str(&request["credential_id"]);
        card.hold_id = optional_str(&request["hold_id"]);
        card.counted_nanos = limit["spent_nanos"].as_i64().unwrap();
        let estimate = request["est_cost_nanos"].as_i64();
        card.estimated_nanos = estimate.unwrap_or_default();
        if estimate.is_none() {
            card.media_context = Some(CardContext {
                terms: RequestTerms::default(),
                rule_id: None,
                rule: None,
                crossed_media: Vec::new(),
                crossed_ordinary: Vec::new(),
            });
        }
        let saved = card.filing_request.as_mut().unwrap();
        saved.wording = (name == "search").then_some(CardWaitWording::SearchV1);
        saved.balance = Some(CardBalance {
            paid_nanos: paid * CENT,
            held_nanos: held * CENT,
            estimated_nanos: pending * CENT,
            increase_nanos: increase.map(|cents| cents * CENT),
        });

        let mut sentences = vec![if left == 0 {
            used(scope, period, cap)
        } else {
            remaining(scope, period, cap, left * CENT)
        }];
        let mut facts = balance_facts(scope, period, cap, paid * CENT, held * CENT, pending * CENT);
        if let Some(estimate) = estimate {
            sentences.push(cash("request_cost", estimate));
            facts.push(row("estimated_request", cash("amount", estimate)));
        } else {
            sentences.push(p0("price_unknown"));
            facts.push(row("price", p0("not_known")));
        }
        if let Some(increase) = increase {
            sentences.push(cash("restored_reservation", increase * CENT));
        }
        if name == "several-limits" {
            card.further_limits = vec![
                json!({"scope":"alfonso","period":"month","limit_nanos":2*DOLLAR,"spent_nanos":2*DOLLAR}),
                json!({"scope":"project","period":"day","limit_nanos":4*DOLLAR,"spent_nanos":2*DOLLAR}),
                json!({"scope":"overall","period":"month","limit_nanos":5*DOLLAR,"spent_nanos":350*CENT}),
            ];
            sentences.extend([
                used("alfonso", "month", 2 * DOLLAR),
                remaining("project", "day", 4 * DOLLAR, 2 * DOLLAR),
                remaining("overall", "month", 5 * DOLLAR, 150 * CENT),
            ]);
            facts.extend([
                other_limit("alfonso", "month", 2 * DOLLAR, 2 * DOLLAR, 0),
                other_limit("project", "day", 4 * DOLLAR, 2 * DOLLAR, 2 * DOLLAR),
                other_limit("overall", "month", 5 * DOLLAR, 350 * CENT, 150 * CENT),
            ]);
        }
        if name == "search" {
            sentences.extend([p0("search_waiting"), p0("search_resume")]);
        } else {
            sentences.push(p0("ask_once"));
        }
        let mut original = card.clone();
        original.filing_request.as_mut().unwrap().format = CardFormat::Original;
        assert_eq!(
            filing(&original).unwrap(),
            sample["filing"]["params"],
            "{name}"
        );
        let params = filing(&card).unwrap();
        assert_words(
            name,
            &card,
            &params,
            expected(
                p0("request_title"),
                sentences,
                facts,
                once(),
                Some("blocked_request"),
            ),
        );
    }
}

fn other_limit(scope: &str, period: &str, cap: i64, counted: i64, left: i64) -> Value {
    json!({"label":p("other_limit", json!({"scope":scope,"period":period})),
        "value":p("limit_balance", json!({"limit":usd(cap),"counted":usd(counted),"left":usd(left)}))})
}

#[test]
fn words_match_run_and_step_filings() {
    let samples = [
        (
            "remaining",
            280,
            400,
            500,
            true,
            "run_over_limit",
            "day",
            Some("blocked_request"),
        ),
        (
            "over",
            700,
            8,
            100,
            true,
            "run_from_total",
            "day",
            Some("blocked_request"),
        ),
        (
            "once",
            280,
            800,
            580,
            false,
            "step_over_limit",
            "day",
            Some("blocked_request"),
        ),
        (
            "step-over-total",
            700,
            800,
            900,
            false,
            "step_from_total",
            "month",
            None,
        ),
    ];
    for (name, counted, estimate, extra, reusable, question, period, blocked) in samples {
        let mut card = saved_card();
        card.agent_id = Some("sage".into());
        card.limit.period_kind = period.into();
        card.counted_nanos = counted * CENT;
        card.estimated_nanos = estimate * CENT;
        card.explain_no_answer = blocked.is_some();
        let saved = card.filing_request.as_mut().unwrap();
        saved.spender_module = "broca".into();
        let held = (counted - 100) * CENT;
        let increase = (name == "step-over-total").then_some(9 * DOLLAR);
        saved.balance.as_mut().unwrap().held_nanos = held;
        saved.balance.as_mut().unwrap().increase_nanos = increase;
        saved.run = SavedField::Valid(RunQuestion {
            run_id: "example-run".into(),
            computer: "00000000000000000000000000000001".into(),
            resets_at_ms: 86_400_000,
            run_counted_nanos: 0,
            projected_nanos: u64::try_from(
                card.counted_nanos + increase.unwrap_or(card.estimated_nanos),
            )
            .unwrap(),
            extra_nanos: u64::try_from(extra * CENT).unwrap(),
            reusable,
        });
        let params = filing(&card).unwrap();
        let mut question_values = json!({"extra":usd(extra * CENT)});
        let mut sentences = if counted > 500 {
            question_values["total"] = usd(counted * CENT);
            vec![
                p(
                    "limit_amount",
                    json!({"scope":"overall", "period":period, "limit":usd(5*DOLLAR)}),
                ),
                p(
                    "already_counted",
                    json!({"period":period,"total":usd(counted*CENT)}),
                ),
            ]
        } else {
            vec![remaining("overall", period, 5 * DOLLAR, 220 * CENT)]
        };
        sentences.push(cash("step_cost", estimate * CENT));
        let mut original = card.clone();
        original.filing_request.as_mut().unwrap().format = CardFormat::Original;
        let earlier = filing(&original).unwrap();
        if let Some(increase) = increase {
            sentences.push(cash("restored_reservation", increase));
            assert_eq!(earlier["prompt"], "Your $5.00 monthly limit is used up. The next step could cost $8.00. Including the earlier reservation, this would add $9.00 to the total. Allow only this step, $9.00 above the current total of $7.00 this month?");
            assert_eq!(params["prompt"], "Your monthly limit is $5.00. This month's total is already $7.00, including reservations. The next step could cost $8.00. Counting the earlier reservation for this work, the total would rise by $9.00. Allow this step up to $9.00 above $7.00?");
        } else {
            let recorded = fixture(&format!(
                "tests/vectors/consent-requester-astrocyte-run-v1/{name}-requester-get-reply.json"
            ));
            for key in [
                "title",
                "prompt",
                "facts",
                "options",
                "target",
                "no_answer",
                "scope",
            ] {
                assert_eq!(earlier[key], recorded["result"][key], "{name}: {key}");
            }
        }
        let title = p(question, question_values.clone());
        sentences.push(title.clone());
        let (label, allow) = if reusable {
            (
                "extra_run",
                (
                    "allow_run",
                    p(
                        if counted > 500 {
                            "allow_from_total"
                        } else {
                            "allow_over_limit"
                        },
                        question_values,
                    ),
                ),
            )
        } else {
            ("extra_step", once())
        };
        let mut facts = balance_facts("overall", period, 5 * DOLLAR, DOLLAR, held, 0);
        facts.extend([
            row("estimated_step", cash("amount", estimate * CENT)),
            row(label, cash("amount", extra * CENT)),
            json!({"label":p("approval_ceiling",json!({"period":period})),"value":cash("amount", (counted.max(500)+extra)*CENT)}),
        ]);
        let want = expected(title, sentences, facts, allow, blocked);
        assert_words(&format!("run-{name}"), &card, &params, want);
    }
}

fn media_card(params: &Value) -> BudgetCard {
    let scope = &params["scope"];
    let saved = &scope["media"];
    let mut card = saved_card();
    card.agent_id = optional_str(&scope["agent_id"]);
    card.project_id = optional_str(&scope["project_id"]);
    card.request_id = scope["request_id"].as_str().unwrap().into();
    card.estimated_nanos = saved["est_cost_nanos"].as_i64().unwrap();
    card.counted_nanos = 0;
    card.require_presence = params["require_presence"] == true;
    card.explain_no_answer = params.get("no_answer").is_some();
    card.filing_request.as_mut().unwrap().balance = None;
    card.media_context = Some(CardContext {
        terms: RequestTerms {
            media: Some(serde_json::from_value(saved.clone()).unwrap()),
            est_cost_nanos: saved["est_cost_nanos"].as_u64(),
            max_cost_nanos: saved["max_cost_nanos"].as_u64(),
            workspace_id: optional_str(&scope["workspace_id"]),
            ..RequestTerms::default()
        },
        rule_id: optional_str(&saved["rule_id"]),
        rule: if saved["reason"] == "default_ask" {
            Some(json!({"scope":"overall", "covers":"media", "mode":"ask", "default":true}))
        } else {
            saved.get("rule").cloned()
        },
        crossed_media: saved["allowances"].as_array().unwrap().clone(),
        crossed_ordinary: saved["limits"].as_array().unwrap().clone(),
    });
    card
}

#[test]
fn budget_saved_fractional_cards_refile_byte_for_byte() {
    let media = fixture("test-vectors/spending-media-words-v1/transcription.card.json");
    let mut saved_media = media_card(&media);
    saved_media.filing_request.as_mut().unwrap().format = CardFormat::Translatable;
    saved_media
        .media_context
        .as_mut()
        .unwrap()
        .terms
        .output_facts = Some(Box::new(json!({"duration_ms":1250})));

    for (name, card, body) in [
        legacy_limit_filing(false),
        legacy_limit_filing(true),
        ("media", saved_media, media),
    ] {
        let state = crate::state::test_state();
        state
            .ordered_write(|tx| {
                astrocyte_core::budget_holds::store::save_card(tx, &card)
                    .map_err(|error| error.to_string())?;
                Ok(((), true))
            })
            .unwrap();
        let saved = state
            .with_conn(|db| {
                let context: String = db
                    .query_row("SELECT media_context FROM budget_card", [], |row| {
                        row.get(0)
                    })
                    .map_err(|error| error.to_string())?;
                let context: Value = serde_json::from_str(&context).unwrap();
                assert!(context["filing_request"].get("round_money").is_none());
                astrocyte_core::budget_holds::store::load_cards(db)
                    .map_err(|error| error.to_string())
            })
            .unwrap();
        assert_eq!(saved.len(), 1);
        let refiled = filing(&saved[0]).unwrap();
        assert_eq!(
            serde_json::to_vec(&refiled).unwrap(),
            serde_json::to_vec(&body).unwrap(),
            "{name}: {refiled}",
        );
    }
}

fn legacy_limit_filing(run: bool) -> (&'static str, BudgetCard, Value) {
    let mut card = saved_card();
    let request = card.filing_request.as_mut().unwrap();
    request.format = CardFormat::Translatable;
    request.balance.as_mut().unwrap().paid_nanos += 1;
    card.counted_nanos += 1;
    card.estimated_nanos += 1;
    let mut body =
        fixture("test-vectors/spend-card-balance-v2/remaining.json")["filing"]["params"].take();
    body["scope"]["agent_id"] = json!("example-agent");
    body["facts"][1]["value"] = json!("$1.000000001");
    body["facts"][4]["value"] = json!("$4.000000001");
    let mut sentences = vec![remaining("overall", "day", 5 * DOLLAR, 2_199_999_999)];
    let mut facts = balance_facts("overall", "day", 5 * DOLLAR, DOLLAR + 1, 180 * CENT, 0);
    let (name, title, allow) = if run {
        request.spender_module = "broca".into();
        request.run = SavedField::Valid(RunQuestion {
            run_id: "old-run".into(),
            computer: "00000000000000000000000000000001".into(),
            resets_at_ms: 86_400_000,
            run_counted_nanos: 0,
            projected_nanos: 6_800_000_002,
            extra_nanos: 5_000_000_000,
            reusable: true,
        });
        body["prompt"] = json!("Your $5.00 daily limit has $2.199999999 left, counting reservations. The next step could cost $4.000000001. Allow this run up to $5.00 over the limit?");
        body["title"] = json!("Allow this run up to $5.00 over the limit?");
        body["options"][0] =
            json!({"id":"allow_run","label":"Allow up to $5.00 over the limit","effect":"grant"});
        body["facts"][4]["label"] = json!("Estimated step cost");
        body["facts"].as_array_mut().unwrap().extend([
            json!({"label":"Extra for this run only","value":"$5.00"}),
            json!({"label":"Approval ceiling today","value":"$10.00"}),
        ]);
        let extra = json!({"extra":usd(5 * DOLLAR)});
        let title = p("run_over_limit", extra.clone());
        sentences.extend([cash("step_cost", 4 * DOLLAR + 1), title.clone()]);
        facts.extend([
            row("estimated_step", cash("amount", 4 * DOLLAR + 1)),
            row("extra_run", cash("amount", 5 * DOLLAR)),
            json!({"label":p("approval_ceiling",json!({"period":"day"})),"value":cash("amount", 10 * DOLLAR)}),
        ]);
        ("run", title, ("allow_run", p("allow_over_limit", extra)))
    } else {
        body["prompt"] = json!("Your $5.00 daily limit has $2.199999999 left, counting reservations. This request could cost $4.000000001. Allow it once?");
        sentences.extend([cash("request_cost", 4 * DOLLAR + 1), p0("ask_once")]);
        facts.push(row("estimated_request", cash("amount", 4 * DOLLAR + 1)));
        ("ordinary", p0("request_title"), once())
    };
    body["words"] = expected(title, sentences, facts, allow, Some("blocked_request"));
    (name, card, body)
}

#[test]
fn words_keep_the_entire_media_card_in_english() {
    for name in [
        "default-ask",
        "rule-ask",
        "allowance-exhausted",
        "ordinary-limit-only",
        "scoped-limit",
    ] {
        let original = fixture(&format!("test-vectors/budget-media-v1.7/{name}.card.json"));
        let mut card = media_card(&original);
        card.filing_request.as_mut().unwrap().format = CardFormat::Original;
        assert_eq!(filing(&card).unwrap(), original);
        card.filing_request.as_mut().unwrap().format = CardFormat::Translatable;
        let current = filing(&card).unwrap();
        assert_eq!(current["scope"], original["scope"]);
        assert_eq!(current["title"], "Allow spending for media?");
        assert!(current.get("words").is_none());
        assert!(project(&card).is_none());
    }
}

#[test]
fn saved_media_status_rows_refile_the_base_approval_byte_for_byte() {
    let expected = fixture("test-vectors/spending-media-words-v1/allowances.card.json");
    let mut card = media_card(&expected);
    card.filing_request.as_mut().unwrap().format = CardFormat::Translatable;
    let context = card.media_context.as_mut().unwrap();
    context.terms.output_facts = Some(Box::new(json!({"count":1,"duration_ms":2000})));
    for row in &mut context.crossed_media {
        // Earlier cards stored the whole allowance status, then projected only
        // the shown terms into the filing. The one-off start was saved as well.
        row["mode"] = json!("limit");
        row["spent_nanos"] = json!(0);
        row["priced_nanos"] = json!(0);
        row["held_nanos"] = json!(0);
        row["estimated_nanos"] = json!(0);
        row["reached"] = json!(false);
        row["since_ms"] = json!(1_767_312_000_000_i64);
    }
    let stored = serde_json::to_string(context).unwrap();
    card.media_context = Some(serde_json::from_str(&stored).unwrap());
    assert_eq!(
        serde_json::to_vec(&filing(&card).unwrap()).unwrap(),
        serde_json::to_vec(&expected).unwrap(),
    );
}

#[test]
fn words_do_not_turn_a_missing_period_into_a_monthly_limit() {
    let original = fixture("test-vectors/budget-media-v1.7/ordinary-limit-only.card.json");
    let mut card = media_card(&original);
    card.media_context.as_mut().unwrap().crossed_ordinary[0]["period"] = Value::Null;
    assert_eq!(
        filing(&card).unwrap_err(),
        "Saved media card has an invalid spending period."
    );
}

#[test]
fn words_keep_exact_nanos_and_unpriced_increases() {
    let mut card = saved_card();
    card.limit.limit_nanos = 5 * DOLLAR + 1;
    card.estimated_nanos = 0;
    card.media_context = Some(CardContext {
        terms: RequestTerms::default(),
        rule_id: None,
        rule: None,
        crossed_media: Vec::new(),
        crossed_ordinary: Vec::new(),
    });
    card.filing_request
        .as_mut()
        .unwrap()
        .balance
        .as_mut()
        .unwrap()
        .increase_nanos = Some(3 * DOLLAR + 2);
    let params = filing(&card).unwrap();
    assert_eq!(
        params["no_answer"],
        "The request stays blocked without approval."
    );
    let sentences = vec![
        remaining("overall", "day", 5 * DOLLAR + 1, 220 * CENT + 1),
        p0("price_unknown"),
        cash("restored_reservation", 3 * DOLLAR + 2),
        p0("ask_once"),
    ];
    let mut facts = balance_facts("overall", "day", 5 * DOLLAR + 1, DOLLAR, 180 * CENT, 0);
    facts.push(row("price", p0("not_known")));
    assert_words(
        "unpriced-increase",
        &card,
        &params,
        expected(
            p0("request_title"),
            sentences,
            facts,
            once(),
            Some("blocked_request"),
        ),
    );
}

#[test]
fn words_omit_legacy_and_invalid_snapshots_as_a_whole() {
    let mut card = saved_card();
    card.filing_request.as_mut().unwrap().balance = None;
    assert_eq!(filing(&card).unwrap()["title"], "Spending limit reached");
    assert!(project(&card).is_none());

    let mut card = saved_card();
    card.filing_request.as_mut().unwrap().run = SavedField::Damaged;
    assert!(project(&card).is_none());

    let mut card = saved_card();
    card.limit.limit_nanos = i64::try_from(MAX_NANOS + 1).unwrap();
    assert!(project(&card).is_none());

    for row in [
        json!({"scope":"project","period":"month","limit_nanos":DOLLAR}),
        json!({"scope":"project","period":"year","limit_nanos":DOLLAR,"spent_nanos":DOLLAR}),
        json!({"scope":"workspace","period":"month","limit_nanos":DOLLAR,"spent_nanos":DOLLAR}),
        json!({"scope":"project","period":"day","limit_nanos":DOLLAR,"spent_nanos":MAX_NANOS + 1}),
    ] {
        let mut card = saved_card();
        card.further_limits = vec![row];
        assert!(project(&card).is_none());
    }

    let example = fixture("test-vectors/budget-media-v1.7/allowance-exhausted.card.json");
    let mut card = media_card(&example);
    card.filing_request = None;
    assert_eq!(filing(&card).unwrap(), example);
    assert!(project(&card).is_none());
}

#[test]
fn words_omit_excessive_joins() {
    let mut card = saved_card();
    let row = json!({"scope":"project","period":"month","limit_nanos":DOLLAR,"spent_nanos":0});
    card.further_limits = vec![row.clone(); 29];
    assert_eq!(
        project(&card).unwrap()["prompt"]["of"]
            .as_array()
            .unwrap()
            .len(),
        32
    );
    card.further_limits.push(row);
    assert!(project(&card).is_none());
}

/// A yes to a run or a step names the total that it starts from. The card shows it in
/// cents like every other amount, and never less than what the yes allows.
#[test]
fn a_run_card_rounds_its_starting_total_unless_it_was_saved_before() {
    let counted = 933 * DOLLAR + 885_075_250;
    for (reusable, extra, ask, exact_extra, ceiling, exact_ceiling) in [
        (true, DOLLAR, "run", "$1.00", "$934.89", "$934.88507525"),
        (
            false,
            37_644_100,
            "step",
            "$0.0376441",
            "$933.93",
            "$933.92271935",
        ),
    ] {
        for rounds in [false, true] {
            let mut card = saved_card();
            card.counted_nanos = counted;
            card.estimated_nanos = 37_644_100;
            // Ten steps of a run may cost more than the whole limit; then only one is offered.
            card.limit.limit_nanos = if reusable { DOLLAR } else { 1 };
            let saved = card.filing_request.as_mut().unwrap();
            saved.spender_module = "broca".into();
            saved.format = CardFormat::Translatable;
            saved.round_money = true;
            saved.round_run_total = rounds;
            let balance = saved.balance.as_mut().unwrap();
            (
                balance.paid_nanos,
                balance.held_nanos,
                balance.estimated_nanos,
            ) = (counted, 0, 0);
            saved.run = SavedField::Valid(RunQuestion {
                run_id: "example-run".into(),
                computer: "00000000000000000000000000000001".into(),
                resets_at_ms: 86_400_000,
                run_counted_nanos: 0,
                projected_nanos: u64::try_from(counted + card.estimated_nanos).unwrap(),
                extra_nanos: u64::try_from(extra).unwrap(),
                reusable,
            });
            let params = filing(&card).unwrap();
            let (total, shown_extra, shown_ceiling) = if rounds {
                let extra = if reusable { "$1.00" } else { "$0.04" };
                ("$933.89", extra, ceiling)
            } else {
                ("$933.88507525", exact_extra, exact_ceiling)
            };
            let title = format!("Allow this {ask} up to {shown_extra} above {total}?");
            assert_eq!(params["title"], title);
            assert!(params["prompt"].as_str().unwrap().ends_with(&title));
            if reusable {
                let label = format!("Allow up to {shown_extra} above {total}");
                assert_eq!(params["options"][0]["label"], label);
            }
            let last = params["facts"].as_array().unwrap().last().unwrap();
            assert_eq!(last["label"], "Approval ceiling today");
            assert_eq!(last["value"], shown_ceiling);

            // The translated card shows the same amounts, and its ceiling covers the real one.
            let words = &params["words"];
            let amounts = &words["title"]["values"];
            let cents = |value: i64| (value + 9_999_999) / 10_000_000 * 10_000_000;
            let shown = |value: i64| if rounds { cents(value) } else { value };
            assert_eq!(amounts["total"], usd(shown(counted)), "{words}");
            assert_eq!(amounts["extra"], usd(shown(extra)), "{words}");
            let facts = words["facts"].as_array().unwrap();
            let value = &facts.last().unwrap()["value"]["values"]["amount"];
            assert_eq!(value, &usd(shown(counted + extra)), "{words}");
            // What the yes allows is saved exactly, whatever the card shows.
            let saved = card.filing_request.as_ref().unwrap().run.as_ref().unwrap();
            assert_eq!(saved.extra_nanos, u64::try_from(extra).unwrap());
        }
    }
}
