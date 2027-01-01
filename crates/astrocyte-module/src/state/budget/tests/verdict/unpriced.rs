//! `budget.verdict` without `est_cost_nanos`: an unknown price is never read as zero.

use super::*;
use crate::ops::OP_LIMITS_STATUS;

mod extensions;
mod vectors;

const DOLLAR: i64 = 1_000_000_000;
const AFTER_EXPIRY: i64 = NOW + 31 * 60_000;

fn unpriced(id: &str) -> Value {
    json!({"request_id": id, "kind": "embedding", "project_id": "pj-example"})
}

fn with_estimate(id: &str, nanos: i64) -> Value {
    let mut params = unpriced(id);
    params["est_cost_nanos"] = json!(nanos);
    params
}

fn refusal(state: &SharedState, params: Value) -> (String, String) {
    dispatch_with_clock(state, OP_VERDICT, params, || NOW + 1).unwrap_err()
}

fn malformed(field: &str) -> (String, String) {
    ("malformed".into(), field.into())
}

fn report(state: &SharedState, request_id: &str, at: i64) -> String {
    dispatch(state, OP_EVENT_INGEST, json!({
        "producer":"fixture", "producer_ref":format!("usage-{request_id}"),
        "budget_request_id":request_id, "occurred_at_ms":at, "charge_basis":"metered_api",
        "provider":"example-provider", "model":"example-model",
        "measurements":[{"role":"input","unit":"token","kind":"billed","source":"fixture","quantity_units":1,"quantity_exponent":0}]
    }))
    .unwrap()["event_id"]
        .as_str()
        .unwrap()
        .to_owned()
}

fn status(state: &SharedState, now: i64) -> Value {
    dispatch_with_clock(state, OP_LIMITS_STATUS, json!({}), || now).unwrap()
}

fn assert_counts(status: &Value, priced: i64) {
    for period in ["day", "month"] {
        let row = &status["overall"][period];
        assert_eq!(row["priced_nanos"], priced, "{period}");
        assert_eq!(row["held_nanos"], 0, "{period}");
        assert_eq!(row["estimated_nanos"], 0, "{period}");
    }
}

/// A five-dollar daily limit with `spent` already counted against it.
fn five_dollar_limit(at_limit: &str, spent: i64) -> SharedState {
    let state = test_state();
    limits(
        &state,
        json!({"overall":{"day_usd":5}, "at_limit":at_limit}),
    );
    if spent > 0 {
        let event = ingest(&state, "earlier", NOW, "metered_api");
        price_amount(&state, &event, spent);
    }
    state.reconcile_budget_at(NOW, zone("UTC"));
    state.publish_card_capabilities(Some(cards::tests::capabilities_with_presence(true)));
    state
}

#[test]
fn budget_unpriced_hold_reserves_nothing_and_stays_unpriced_after_a_restart() {
    let state = five_dollar_limit("refuse", 5 * DOLLAR - 1);
    let granted = verdict(&state, unpriced("lookup"), NOW);
    let hold_id = hold(&granted).to_owned();
    assert!(granted["hold_expires_at_ms"].is_u64());
    assert_counts(&status(&state, NOW), 5 * DOLLAR - 1);

    assert!(state.flush_budget_mirror().unwrap());
    let terms: String = state
        .with_conn(|conn| {
            conn.query_row(
                "SELECT request_terms FROM budget_increment WHERE request_id='lookup'",
                [],
                |row| row.get(0),
            )
            .map_err(|error| error.to_string())
        })
        .unwrap();
    assert_eq!(
        serde_json::from_str::<Value>(&terms).unwrap()["est_cost_nanos"],
        Value::Null
    );

    state.reload_budget().unwrap();
    assert_eq!(verdict(&state, unpriced("lookup"), NOW + 1), granted);
    for estimate in [0, 1, DOLLAR] {
        assert_eq!(
            verdict(&state, with_estimate("lookup", estimate), NOW + 1),
            granted
        );
    }
    let mut media = with_estimate("lookup", 1);
    media["kind"] = json!("media");
    media["media"] = json!({"kind":"speech", "use":"stack", "provider":"example-provider",
        "model":"example-model", "output":"one greeting"});
    assert_eq!(refusal(&state, media), malformed("media"));
    state.with_budget_ledger(|ledger, _, _| {
        let hold = ledger.holds.by_hold_id(&hold_id).unwrap();
        assert_eq!(hold.original_estimate("lookup"), None);
        assert_eq!(hold.reservation(Default::default()).unwrap(), 0);
        assert!(ledger.events().is_empty());
    });
}

#[test]
fn budget_unpriced_without_a_limit_allows_without_a_hold() {
    let state = test_state();
    assert_eq!(
        verdict(&state, unpriced("lookup"), NOW),
        json!({"decision":"allow"})
    );
    assert_no_acknowledgement(&state, "lookup");
}

#[test]
fn budget_unpriced_refuses_once_the_limit_is_reached_and_not_before() {
    let below = five_dollar_limit("refuse", 5 * DOLLAR - 1);
    hold(&verdict(&below, unpriced("lookup"), NOW));

    let reached = five_dollar_limit("refuse", 5 * DOLLAR);
    let refused = verdict(&reached, unpriced("lookup"), NOW);
    assert_eq!(
        refused,
        verdict(&reached, with_estimate("priced", DOLLAR), NOW)
    );
    assert_eq!(refused["decision"], "refuse");
    assert_eq!(refused["limit"]["spent_nanos"], 5 * DOLLAR);
    reached.with_budget_ledger(|ledger, _, _| {
        assert!(ledger.holds.by_request("lookup").is_none());
        assert_eq!(ledger.events().len(), 1);
    });

    // A refusal places no hold, so the repeat is checked fresh.
    limits(&reached, json!({"overall":{"day_usd":6}}));
    hold(&verdict(&reached, unpriced("lookup"), NOW));
}

#[test]
fn budget_unpriced_before_totals_are_known_refuses_like_a_priced_request() {
    let state = test_state();
    limits(&state, json!({"overall":{"day_usd":5}}));
    assert_eq!(
        verdict(&state, unpriced("lookup"), NOW)["decision"],
        "refuse"
    );
    assert_no_acknowledgement(&state, "lookup");
}

#[tokio::test]
async fn budget_unpriced_card_says_the_price_is_unknown_and_approval_reserves_nothing() {
    let state = five_dollar_limit("card", 5 * DOLLAR);
    let mut quiet = unpriced("quiet");
    quiet["card"] = json!("never");
    assert_eq!(verdict(&state, quiet, NOW)["decision"], "refuse");
    assert!(state.with_budget_ledger(|ledger, _, _| ledger.cards().is_empty()));

    let pending = verdict(&state, unpriced("lookup"), NOW);
    assert_eq!(pending["decision"], "pending");
    let card_id = pending["card_id"].as_str().unwrap().to_owned();
    assert!(state.flush_budget_mirror().unwrap());
    state.reload_budget().unwrap();
    assert_eq!(verdict(&state, unpriced("lookup"), NOW + 1), pending);
    assert_eq!(
        verdict(&state, with_estimate("lookup", DOLLAR), NOW + 1),
        pending
    );

    let mut card = state.with_budget_ledger(|ledger, _, _| ledger.cards()[&card_id].clone());
    card.explain_no_answer = true;
    let filed = cards::filing(&card).unwrap();
    assert_eq!(
        filed["prompt"],
        "Your $5.00 daily limit is used up. The price of this request isn't known. Allow it once?"
    );
    assert_eq!(
        filed["facts"],
        json!([
            {"label":"Overall daily limit", "value":"$5.00"},
            {"label":"Paid today", "value":"$5.00"},
            {"label":"Reserved", "value":"$0.00"},
            {"label":"Estimated, price pending", "value":"$0.00"},
            {"label":"Price", "value":"Not known"}
        ])
    );
    assert_eq!(
        filed["no_answer"],
        "The request stays blocked without approval."
    );

    cards::tests::approve_once(&state, &card_id, NOW + 2).await;
    let granted = verdict(&state, with_estimate("lookup", DOLLAR), NOW + 3);
    hold(&granted);
    assert_counts(&status(&state, NOW + 3), 5 * DOLLAR);
    assert!(state.flush_budget_mirror().unwrap());
    state.reload_budget().unwrap();
    assert_eq!(
        verdict(&state, with_estimate("lookup", DOLLAR), NOW + 4),
        granted
    );
    assert_eq!(verdict(&state, unpriced("lookup"), NOW + 4), granted);
}

#[tokio::test]
async fn budget_priced_request_keeps_its_estimate_when_the_spender_loses_the_price() {
    let state = five_dollar_limit("card", 0);
    let granted = verdict(&state, with_estimate("known", 2 * DOLLAR), NOW);
    assert_eq!(verdict(&state, unpriced("known"), NOW + 1), granted);

    let pending = verdict(&state, with_estimate("carded", 4 * DOLLAR), NOW + 1);
    assert_eq!(verdict(&state, unpriced("carded"), NOW + 2), pending);
    let card_id = pending["card_id"].as_str().unwrap();
    cards::tests::approve_once(&state, card_id, NOW + 3).await;
    hold(&verdict(&state, unpriced("carded"), NOW + 4));
    assert_eq!(
        status(&state, NOW + 4)["overall"]["day"]["held_nanos"],
        6 * DOLLAR
    );
    state.with_budget_ledger(|ledger, _, _| {
        let hold = ledger.holds.by_request("carded").unwrap();
        assert_eq!(hold.original_estimate("carded"), Some(4_000_000_000));
    });
}

#[test]
fn budget_unpriced_expiry_counts_as_unknown_spend_until_its_report_is_priced() {
    let state = five_dollar_limit("refuse", 0);
    for id in ["silent", "released", "reported"] {
        hold(&verdict(&state, unpriced(id), NOW));
    }
    // A priced hold that lapses unused has a known estimate and isn't counted here.
    hold(&verdict(&state, with_estimate("priced", 1), NOW));
    let released = state.with_budget_ledger(|ledger, _, _| {
        ledger
            .holds
            .by_request("released")
            .unwrap()
            .hold_id()
            .to_owned()
    });
    dispatch_with_clock(
        &state,
        OP_BUDGET_RELEASE,
        json!({"hold_id":released}),
        || NOW + 1,
    )
    .unwrap();
    let event = report(&state, "reported", NOW + 2);
    state.reconcile_budget_at(NOW + 2, zone("UTC"));

    let open = status(&state, NOW + 29 * 60_000);
    assert!(open.get("unknown_cost_requests").is_none());
    let expired = status(&state, AFTER_EXPIRY);
    assert_eq!(expired["unknown_cost_requests"], 2);
    assert_counts(&expired, 0);

    price_amount(&state, &event, 3 * DOLLAR);
    state.reconcile_budget_at(AFTER_EXPIRY, zone("UTC"));
    assert!(state.flush_budget_mirror().unwrap());
    state.reload_budget().unwrap();
    let priced = status(&state, AFTER_EXPIRY);
    assert_eq!(priced["unknown_cost_requests"], 1);
    assert_counts(&priced, 3 * DOLLAR);

    let late = report(&state, "silent", NOW + 3);
    price_amount(&state, &late, DOLLAR);
    state.reconcile_budget_at(AFTER_EXPIRY, zone("UTC"));
    let settled = status(&state, AFTER_EXPIRY);
    assert!(settled.get("unknown_cost_requests").is_none());
    assert_counts(&settled, 4 * DOLLAR);
}

/// Third-Party Harnesses asks without an amount before each step of a run that has
/// no hold, so that a limit set while the run is at work holds from its next step.
#[test]
fn budget_unpriced_thalamus_finds_a_limit_that_was_set_during_the_run() {
    const SAMPLES: &str = "thalamus-budget-bodies-v4-pretag";
    assert_checksums(
        SAMPLES,
        "26aa6185376ffc29b94e66b3db2d7301806219539738166fadda4c9ba715cc9f",
    );
    let bodies = read_sample(SAMPLES, "requests.json");
    let ask = |state: &SharedState, params: &Value, now: i64| {
        crate::ops::budget_verdict_for_module_with_clock(state, params, "thalamus-harness", || now)
            .unwrap()
    };
    for (at_limit, run) in [("refuse", false), ("card", false), ("card", true)] {
        let body = |name: &str, hold: Option<&str>| {
            let mut params = bodies[name].clone();
            if let Some(hold) = hold {
                assert_eq!(params["hold_id"], "hold-late");
                params["hold_id"] = json!(hold);
            }
            if run {
                params["run_id"] = json!("example-run");
            }
            params
        };
        let first = body("without-a-hold", None);
        let state = five_dollar_limit(at_limit, 2 * DOLLAR);
        // A card for a run names the computer, which the service tells in its hello.
        state.identify_budget_computer_from_hello_at(Some(&"1a".repeat(16)), NOW - 1);
        let set = |key: Value| {
            limits(
                &state,
                json!({"at_limit":at_limit, "sign_in":{"key-a":key}}),
            );
        };
        set(json!({}));
        assert_eq!(ask(&state, &first, NOW), json!({"decision":"allow"}));

        // Below the limit that is set now, the same question places the hold.
        let event = ingest(&state, "on-the-key", NOW, "metered_api");
        price_amount(&state, &event, 0);
        set(json!({"day_usd":1}));
        let granted = ask(&state, &first, NOW + 1);
        let placed = hold(&granted).to_owned();
        assert_eq!(ask(&state, &first, NOW + 2), granted);
        let unknown = body("on-the-new-hold", Some(&placed));
        assert_eq!(hold(&ask(&state, &unknown, NOW + 3)), placed);
        let priced = body("next-step", Some(&placed));
        assert_eq!(hold(&ask(&state, &priced, NOW + 4)), placed);
        assert_eq!(
            status(&state, NOW + 4)["sign_in"]["key-a"]["day"]["held_nanos"],
            86_000
        );

        // At a limit that is reached already, the step doesn't go out.
        let mut later = first.clone();
        later["request_id"] = json!("another-admission");
        assert!(state.budget_release(&placed, NOW + 5));
        set(json!({"day_usd":0}));
        let answer = ask(&state, &later, NOW + 6);
        assert_eq!(answer["limit"]["scope"], "sign_in");
        assert_eq!(answer["limit"]["id"], "key-a");
        if at_limit == "refuse" {
            assert_eq!(answer["decision"], "refuse");
            continue;
        }
        assert_eq!(answer["decision"], "pending");
        let card = answer["card_id"].as_str().unwrap();
        let stored = state.with_budget_ledger(|ledger, _, _| ledger.cards()[card].clone());
        // Without a price the card can't name an amount for the whole run.
        let choices: Vec<_> = cards::filing(&stored).unwrap()["options"]
            .as_array()
            .unwrap()
            .iter()
            .map(|option| option["id"].clone())
            .collect();
        assert_eq!(choices, ["allow_once", "deny"]);
    }
}
