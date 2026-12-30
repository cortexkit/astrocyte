//! What a new spending card says about the room left and what the counted total is made of.

use std::collections::BTreeMap;
use std::fmt::Write as _;

use subc_client_rs::HandlerOutcome;
use subc_protocol::MachineId;

use super::fleet::{receive, record, OWN, PEER};
use super::*;

const DOLLAR: i64 = 1_000_000_000;
const CENT: i64 = DOLLAR / 100;
const SET: &str = "spend-card-balance-v2";
const SPENDER: &str = "example-spender";

fn asking(mut settings: Value) -> SharedState {
    let state = test_state();
    settings["at_limit"] = json!("card");
    limits(&state, settings);
    state.reconcile_budget_at(NOW, zone("UTC"));
    state.publish_card_capabilities(Some(cards::tests::full_capabilities()));
    state
}

fn pay(state: &SharedState, nanos: i64, now: i64) {
    let event = ingest(state, "example-paid", NOW, "metered_api");
    price_amount(state, &event, nanos);
    state.reconcile_budget_at(now, zone("UTC"));
}

fn asked(id: &str, nanos: i64) -> Value {
    json!({"request_id": id, "kind": "model", "est_cost_nanos": nanos,
        "agent_id": "example-fonso", "project_id": "example-project",
        "credential_id": "example-sign-in"})
}

fn reserve(state: &SharedState, nanos: i64, now: i64) -> String {
    hold(&verdict(state, asked("example-reserved", nanos), now)).to_owned()
}

/// Ask through the served operation and file the card with a fake Approvals peer.
async fn sample(state: &SharedState, params: &Value, now: i64) -> Value {
    let outcome = crate::ops::budget_verdict_for_module_with_clock(state, params, SPENDER, || now);
    let HandlerOutcome::Response(body) = crate::route_reply::from_dispatch(OP_VERDICT, outcome)
    else {
        panic!("expected a served verdict for {params}");
    };
    cortexkit_role_budget::decode_verdict_reply_with_approval(&body).unwrap();
    let mut reply: Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(reply["result"]["decision"], "pending", "{reply}");
    // Older runners refuse a verdict with a member they don't know.
    assert!(reply["result"]["limit"].get("held_nanos").is_none());

    let mut filings = cards::tests::filed(state, now).await;
    assert_eq!(filings.len(), 1);
    let mut filing = filings.remove(0);
    assert_eq!(
        filing["title"],
        "Allow this request to exceed a spending limit?"
    );
    assert_eq!(filing["default"], "deny");
    assert_eq!(filing["require_presence"], true);
    for member in ["args_digest", "dedup_key", "requester_ref"] {
        assert_eq!(filing[member], reply["result"]["card_id"]);
        filing[member] = json!("example-card");
    }
    reply["result"]["card_id"] = json!("example-card");
    json!({
        "spender_principal": SPENDER,
        "request": {"method": OP_VERDICT, "params": params},
        "reply": reply,
        "filing": {"method": "consent.request", "params": filing},
    })
}

fn prompt(sample: &Value) -> &str {
    sample["filing"]["params"]["prompt"].as_str().unwrap()
}

fn facts(sample: &Value) -> Vec<(&str, &str)> {
    let facts = sample["filing"]["params"]["facts"].as_array().unwrap();
    facts
        .iter()
        .map(|fact| {
            (
                fact["label"].as_str().unwrap(),
                fact["value"].as_str().unwrap(),
            )
        })
        .collect()
}

/// A five-dollar daily limit with one dollar paid and $1.80 reserved.
fn partly_used() -> SharedState {
    let state = asking(json!({"overall": {"day_usd": 5}}));
    pay(&state, DOLLAR, NOW);
    reserve(&state, 180 * CENT, NOW);
    state
}

#[test]
fn budget_reserved_amount_on_a_pending_card_uses_the_saved_split() {
    let state = partly_used();
    let params = asked("switch-route", 4 * DOLLAR);
    let ask = |open_spend_limit, at| {
        let format = crate::ops::VerdictFormat {
            open_spend_limit,
            limits_known: true,
            ..Default::default()
        };
        crate::ops::op_verdict(&state, &params, SPENDER, format, || at).unwrap()
    };
    let original = ask(false, NOW);
    assert_eq!(original["decision"], "pending");
    assert!(original.get("limits").is_none());
    assert!(original["limit"].get("held_nanos").is_none());
    assert_eq!(original["limit"]["spent_nanos"], 280 * CENT);
    let extra = verdict(&state, asked("another", CENT), NOW + 1);
    assert_eq!(extra["decision"], "allow");
    let mut with_split = ask(true, NOW + 2);
    assert_eq!(
        with_split["limit"]
            .as_object_mut()
            .unwrap()
            .remove("held_nanos"),
        Some(json!(180 * CENT))
    );
    assert_eq!(with_split, original);
    assert_eq!(ask(false, NOW + 3), original);
}

async fn remaining_and_used() -> [(&'static str, Value); 4] {
    let remaining = sample(&partly_used(), &asked("example-request", 4 * DOLLAR), NOW).await;
    assert_eq!(
        prompt(&remaining),
        "Your $5.00 daily limit has $2.20 left, counting reservations. \
         This request could cost $4.00. Allow it once?"
    );
    assert_eq!(
        facts(&remaining),
        [
            ("Overall daily limit", "$5.00"),
            ("Paid today", "$1.00"),
            ("Reserved", "$1.80"),
            ("Estimated, price pending", "$0.00"),
            ("Estimated request cost", "$4.00"),
        ]
    );

    let mut search = asked("example-search", 4 * DOLLAR);
    search["kind"] = json!("search");
    let search = sample(&partly_used(), &search, NOW).await;
    assert_eq!(
        prompt(&search),
        "Your $5.00 daily limit has $2.20 left, counting reservations. \
         This request could cost $4.00. “Allow once” runs this search if the program that requested it is still waiting. \
         Otherwise, that program must resume the same search."
    );

    let full = asking(json!({"overall": {"day_usd": 5}}));
    pay(&full, 5 * DOLLAR, NOW);
    let used = sample(&full, &asked("example-request", 4 * DOLLAR), NOW).await;
    assert_eq!(
        prompt(&used),
        "Your $5.00 daily limit is used up. This request could cost $4.00. Allow it once?"
    );
    assert_eq!(facts(&used)[1], ("Paid today", "$5.00"));

    let full = asking(json!({"overall": {"day_usd": 5}}));
    pay(&full, 5 * DOLLAR, NOW);
    let mut unpriced = asked("example-request", 0);
    unpriced.as_object_mut().unwrap().remove("est_cost_nanos");
    let unpriced = sample(&full, &unpriced, NOW).await;
    assert_eq!(
        prompt(&unpriced),
        "Your $5.00 daily limit is used up. The price of this request isn't known. Allow it once?"
    );
    assert_eq!(facts(&unpriced)[4], ("Price", "Not known"));
    assert_eq!(
        unpriced["filing"]["params"]["no_answer"],
        "The request stays blocked without approval."
    );
    [
        ("remaining.json", remaining),
        ("search.json", search),
        ("unpriced.json", unpriced),
        ("used-up.json", used),
    ]
}

async fn scopes() -> Vec<(&'static str, Value)> {
    let mut samples = Vec::new();
    for (name, settings, sentence, limit_label, paid_label) in [
        (
            "sign-in.json",
            json!({"sign_in": {"example-sign-in": {"day_usd": 5}}}),
            "This sign-in's $5.00 daily limit has $3.00 left, counting reservations.",
            "Sign-in daily limit",
            "Paid today",
        ),
        (
            "project.json",
            json!({"project": {"example-project": {"month_usd": 5}}}),
            "This project's $5.00 monthly limit has $3.00 left, counting reservations.",
            "Project monthly limit",
            "Paid this month",
        ),
        (
            "fonso.json",
            json!({"alfonso": {"example-fonso": {"month_usd": 5}}}),
            "This Fonso's $5.00 monthly limit has $3.00 left, counting reservations.",
            "Fonso monthly limit",
            "Paid this month",
        ),
    ] {
        let state = asking(settings);
        reserve(&state, 2 * DOLLAR, NOW);
        let sample = sample(&state, &asked("example-request", 4 * DOLLAR), NOW).await;
        assert_eq!(
            prompt(&sample),
            format!("{sentence} This request could cost $4.00. Allow it once?")
        );
        assert_eq!(
            facts(&sample)[..3],
            [
                (limit_label, "$5.00"),
                (paid_label, "$0.00"),
                ("Reserved", "$2.00")
            ]
        );
        samples.push((name, sample));
    }
    samples
}

async fn several_limits() -> Value {
    let state = asking(json!({
        "sign_in": {"example-sign-in": {"day_usd": 5, "month_usd": 100}},
        "alfonso": {"example-fonso": {"month_usd": 2}},
        "project": {"example-project": {"day_usd": 4}},
        "overall": {"day_usd": 20, "month_usd": 5}}));
    pay(&state, 150 * CENT, NOW);
    reserve(&state, 2 * DOLLAR, NOW);
    let sample = sample(&state, &asked("example-request", 4 * DOLLAR), NOW).await;
    assert_eq!(
        prompt(&sample),
        "This sign-in's $5.00 daily limit has $3.00 left, counting reservations. \
         This request could cost $4.00. \
         This Fonso's $2.00 monthly limit is used up. \
         This project's $4.00 daily limit has $2.00 left, counting reservations. \
         Your $5.00 monthly limit has $1.50 left, counting reservations. Allow it once?"
    );
    assert_eq!(
        facts(&sample)[5..],
        [
            (
                "Fonso monthly limit",
                "$2.00 limit, $2.00 counted, $0.00 left"
            ),
            (
                "Project daily limit",
                "$4.00 limit, $2.00 counted, $2.00 left"
            ),
            (
                "Overall monthly limit",
                "$5.00 limit, $3.50 counted, $1.50 left"
            ),
        ]
    );
    sample
}

/// Each kind of spend counts on this computer and on another one.
async fn fleet_spend() -> Value {
    let state = test_state();
    state.identify_budget_computer(Some(MachineId::parse(OWN).unwrap()));
    limits(
        &state,
        json!({"overall": {"day_usd": 10}, "at_limit": "card"}),
    );
    state.reconcile_budget_at(NOW, zone("UTC"));
    state.publish_card_capabilities(Some(cards::tests::full_capabilities()));
    hold(&verdict(
        &state,
        asked("example-unresolved", 40 * CENT),
        NOW,
    ));
    report_call(&state, "example-unresolved", NOW + 1, None, NOW + 1);

    let now = NOW + HOLD_TIME;
    pay(&state, DOLLAR, now);
    reserve(&state, 2 * DOLLAR, now);
    let elsewhere = json!([{"scope": "overall", "day": {
        "priced_nanos": 50 * CENT, "held_nanos": 125 * CENT, "estimated_nanos": 75 * CENT}}]);
    let elsewhere = record(PEER, now, elsewhere.as_array().unwrap().clone());
    assert!(receive(&state, &elsewhere, now).unwrap());

    let sample = sample(&state, &asked("example-request", 5 * DOLLAR), now).await;
    assert_eq!(
        prompt(&sample),
        "Your $10.00 daily limit has $4.10 left, counting reservations. \
         This request could cost $5.00. Allow it once?"
    );
    assert_eq!(
        facts(&sample),
        [
            ("Overall daily limit", "$10.00"),
            ("Paid today", "$1.50"),
            ("Reserved", "$3.25"),
            ("Estimated, price pending", "$1.15"),
            ("Estimated request cost", "$5.00"),
        ]
    );
    assert_eq!(
        sample["reply"]["result"]["limit"]["spent_nanos"],
        590 * CENT
    );
    sample
}

/// The step of a run whose eight-dollar reservation has ended, with five other dollars
/// reserved since.
async fn resumed_run(estimate: Option<i64>) -> Value {
    let state = asking(json!({"overall": {"day_usd": 10}}));
    let mut run = asked("example-run", 8 * DOLLAR);
    run["est_covers"] = json!("run");
    let ended = hold(&verdict(&state, run, NOW)).to_owned();
    let now = NOW + HOLD_TIME;
    reserve(&state, 5 * DOLLAR, now);
    let mut step = asked("example-step", 0);
    step["est_cost_nanos"] = json!(estimate);
    if estimate.is_none() {
        step.as_object_mut().unwrap().remove("est_cost_nanos");
    }
    step["hold_id"] = json!(ended);
    let mut sample = sample(&state, &step, now + 1).await;
    sample["request"]["params"]["hold_id"] = json!("example-hold");
    sample
}

#[tokio::test]
async fn budget_card_says_what_a_restored_reservation_adds() {
    for (estimate, cost) in [
        (Some(DOLLAR), "This request could cost $1.00."),
        (Some(0), "This request could cost $0.00."),
        (None, "The price of this request isn't known."),
    ] {
        let body = resumed_run(estimate).await;
        if estimate.is_none() {
            assert_eq!(
                body["filing"]["params"]["no_answer"],
                "The request stays blocked without approval."
            );
        }
        assert_eq!(
            prompt(&body),
            format!(
                "Your $10.00 daily limit has $5.00 left, counting reservations. {cost} \
                 Counting the earlier reservation for this work, the total would rise by $8.00. \
                 Allow it once?"
            )
        );
    }

    // A step of a run that is still open adds its own estimate and nothing else.
    let state = asking(json!({"overall": {"day_usd": 10}}));
    let open = reserve(&state, 8 * DOLLAR, NOW);
    let mut step = asked("example-step", 3 * DOLLAR);
    step["hold_id"] = json!(open);
    assert_eq!(
        prompt(&sample(&state, &step, NOW + 1).await),
        "Your $10.00 daily limit has $2.00 left, counting reservations. \
         This request could cost $3.00. Allow it once?"
    );
}

#[tokio::test]
async fn budget_card_counts_the_existing_reservation_on_a_newly_named_sign_in() {
    let state = asking(json!({
        "overall": {"day_usd": 20},
        "sign_in": {"example-sign-in": {"day_usd": 5}}
    }));
    let mut placement = asked("first", 4 * DOLLAR);
    placement.as_object_mut().unwrap().remove("credential_id");
    let granted = verdict(&state, placement, NOW);
    let mut step = asked("step", 2 * DOLLAR);
    step["hold_id"] = json!(hold(&granted));
    let body = sample(&state, &step, NOW + 1).await;
    assert_eq!(
        prompt(&body),
        "This sign-in's $5.00 daily limit has $5.00 left, counting reservations. \
         This request could cost $2.00. Counting the earlier reservation for this work, the total would rise by $6.00. \
         Allow it once?"
    );
    assert_eq!(facts(&body)[2], ("Reserved", "$0.00"));
}

#[tokio::test]
async fn budget_card_rounds_costs_up_and_exact_room_down_in_both_presentations() {
    let capabilities = cards::tests::words_capabilities();
    for (left, cost, cost_view, cost_nanos, left_view, left_nanos) in [
        (CENT + 1, 2 * CENT + 1, "$0.03", 3 * CENT, "$0.01", CENT),
        (
            CENT - 1,
            2 * CENT - 1,
            "$0.02",
            2 * CENT,
            "$0.0099",
            9_900_000,
        ),
        (9_950_001, 9_960_000, "$0.01", CENT, "$0.0099", 9_900_000),
        (1, 2, "$0.000000002", 2, "$0.000000001", 1),
    ] {
        let state = asking(json!({"overall": {"day_usd": 5}}));
        state.publish_card_capabilities(Some(capabilities));
        pay(&state, 5 * DOLLAR - left, NOW);
        let reply = verdict(&state, asked("over", cost), NOW);
        assert_eq!(reply["decision"], "pending");
        assert_eq!(reply["limit"]["spent_nanos"], 5 * DOLLAR - left);
        let filed = cards::tests::filed_with_capabilities(&state, capabilities, NOW).await;
        let [card] = filed.as_slice() else {
            panic!("expected one filing, got {filed:?}");
        };
        let prompt = card["prompt"].as_str().unwrap();
        assert!(
            prompt.contains(&format!("has {left_view} left")),
            "{prompt}"
        );
        assert!(
            prompt.contains(&format!("could cost {cost_view}.")),
            "{prompt}"
        );
        assert_eq!(card["facts"][4]["value"], cost_view);
        let words = &card["words"];
        assert_eq!(words["prompt"]["of"][0]["code"], "limit_remaining");
        assert_eq!(
            words["prompt"]["of"][0]["values"]["left"]["nanos"],
            left_nanos
        );
        assert_eq!(
            words["prompt"]["of"][1]["values"]["amount"]["nanos"],
            cost_nanos
        );
        assert_eq!(
            words["facts"][4]["value"]["values"]["amount"]["nanos"],
            cost_nanos
        );
    }
}

#[tokio::test]
async fn budget_card_keeps_a_real_last_nano_and_shows_when_a_limit_is_used_up() {
    let state = asking(json!({"overall": {"day_usd": 5}}));
    pay(&state, 5 * DOLLAR - 1, NOW);
    let sample_of_last_nano = sample(&state, &asked("example-request", 2), NOW).await;
    assert_eq!(
        prompt(&sample_of_last_nano),
        "Your $5.00 daily limit has $0.000000001 left, counting reservations. \
         This request could cost $0.000000002. Allow it once?"
    );
    assert_eq!(facts(&sample_of_last_nano)[1], ("Paid today", "$5.00"));

    let state = asking(json!({"overall": {"day_usd": 0}}));
    let zero = sample(&state, &asked("example-request", DOLLAR), NOW).await;
    assert_eq!(
        prompt(&zero),
        "Your $0.00 daily limit is used up. This request could cost $1.00. Allow it once?"
    );
}

#[tokio::test]
async fn budget_card_keeps_an_unroundable_cost_exact_at_the_translation_bound() {
    let max = cortexkit_role_budget::MAX_NANOS;
    let state = asking(json!({"overall": {"day_usd": 5}}));
    let capabilities = cards::tests::words_capabilities();
    state.publish_card_capabilities(Some(capabilities));
    let reply = verdict(&state, asked("over", i64::try_from(max).unwrap()), NOW);
    assert_eq!(reply["decision"], "pending");
    let filed = cards::tests::filed_with_capabilities(&state, capabilities, NOW).await;
    let [card] = filed.as_slice() else {
        panic!("expected one filing, got {filed:?}");
    };
    assert_eq!(card["facts"][4]["value"], "$9007199.254740991");
    assert_eq!(
        card["words"]["facts"][4]["value"]["values"]["amount"]["nanos"],
        max
    );
}

#[tokio::test]
async fn spend_card_balance_v2_served_vectors() {
    let mut samples = BTreeMap::from(remaining_and_used().await);
    samples.extend(scopes().await);
    samples.insert("fleet.json", fleet_spend().await);
    samples.insert("restored-run.json", resumed_run(Some(DOLLAR)).await);
    samples.insert("several-limits.json", several_limits().await);

    let dir = sample_dir(SET);
    let export = std::env::var_os("ASTROCYTE_WRITE_SPEND_CARD_BALANCE_VECTORS").map(PathBuf::from);
    if let Some(output) = &export {
        std::fs::create_dir_all(output).unwrap();
    }
    let check_or_export = |name: &str, bytes: &[u8]| {
        if let Some(output) = &export {
            std::fs::write(output.join(name), bytes).unwrap();
        } else {
            assert_eq!(std::fs::read(dir.join(name)).unwrap(), bytes, "{name}");
        }
    };
    let readme = std::fs::read(dir.join("README.md")).unwrap();
    let mut hashes = format!("{:x}  README.md\n", Sha256::digest(readme));
    for (name, sample) in samples {
        let mut original: Value = serde_json::from_slice(
            &std::fs::read(sample_dir("spend-card-balance-v1").join(name)).unwrap(),
        )
        .unwrap();
        let id = sample["reply"]["result"]["card_id"].clone();
        assert_eq!(id, original["reply"]["result"]["card_id"]);
        for key in ["title", "prompt", "no_answer"] {
            original["filing"]["params"][key] = sample["filing"]["params"][key].clone();
        }
        original["filing"]["params"]["facts"][0]["label"] =
            sample["filing"]["params"]["facts"][0]["label"].clone();
        assert_eq!(original, sample, "only the wording changes: {name}");
        let mut bytes = serde_json::to_vec_pretty(&sample).unwrap();
        bytes.push(b'\n');
        writeln!(hashes, "{:x}  {name}", Sha256::digest(&bytes)).unwrap();
        check_or_export(name, &bytes);
    }
    check_or_export("SHA256SUMS", hashes.as_bytes());
}
