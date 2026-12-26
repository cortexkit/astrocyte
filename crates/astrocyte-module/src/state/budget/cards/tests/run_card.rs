use super::*;
use astrocyte_core::budget_holds::store::RunQuestion;

const CENT: u64 = ONE_DOLLAR / 100;

/// Build a synthetic saved question. These tests cover the consent exchange,
/// not the runner's request or the subsequent decision to allow a step.
fn example(counted: u64, step: u64, extra: u64, reusable: bool) -> BudgetCard {
    let state = test_state();
    prepare(&state, 5, 100);
    let reply = verdict(&state, request("over", 6, None), FIRST_OF_MONTH);
    let mut card =
        state.with_budget_ledger(|ledger, _, _| ledger.cards()[pending_id(&reply)].clone());
    card.card_id = "example-card".into();
    card.credential_id = Some("example-key".into());
    card.counted_nanos = i64::try_from(counted).unwrap();
    card.estimated_nanos = i64::try_from(step).unwrap();
    let held = counted - ONE_DOLLAR;
    card.held_nanos = Some(held);
    let request = card.filing_request.as_mut().unwrap();
    request.spender_module = "broca".into();
    request.balance = Some(CardBalance {
        paid_nanos: 1_000_000_000,
        held_nanos: i64::try_from(held).unwrap(),
        estimated_nanos: 0,
        increase_nanos: None,
    });
    request.run = Some(RunQuestion {
        run_id: "example-run".into(),
        computer: "00000000000000000000000000000001".into(),
        resets_at_ms: FIRST_OF_MONTH + 86_400_000,
        run_counted_nanos: 0,
        projected_nanos: counted + step,
        extra_nanos: extra,
        reusable,
    });
    card
}

#[test]
fn run_card_shows_the_frozen_limit_and_distinguishes_one_step() {
    let samples = [
        ("remaining", example(280*CENT,400*CENT,500*CENT,true),
         "Your $5.00 daily limit has $2.20 left after reservations. The next step could cost $4.00. Allow this run to go up to $5.00 over the limit today?",
         "Allow up to $5.00 extra for this run?", "Allow up to $5.00 extra", ALLOW_RUN),
        ("over", example(700*CENT,8*CENT,100*CENT,true),
         "Your $5.00 daily limit is used up. The next step could cost $0.08. Allow this run to go up to $1.00 above the current total of $7.00 today?",
         "Allow up to $1.00 extra for this run?", "Allow up to $1.00 extra", ALLOW_RUN),
        ("once", example(280*CENT,800*CENT,580*CENT,false),
         "Your $5.00 daily limit has $2.20 left after reservations. The next step could cost $8.00. Allow only this step, $5.80 over the limit today?",
         "Allow $5.80 extra for this step?", "Allow once", ALLOW),
    ];
    for (name, card, prompt, title, label, id) in samples {
        let body = filing(&card).unwrap();
        assert_eq!(body["title"], title);
        assert_eq!(body["prompt"], prompt);
        assert_eq!(
            body["options"][0],
            json!({"id":id,"label":label,"effect":"grant"})
        );
        assert_eq!(body["default"], DENY);
        assert_eq!(body["on_expiry"], DENY);
        assert_eq!(body["require_presence"], true);
        assert_eq!(body["facts"][1]["value"], "$1.00");
        assert_eq!(body["facts"][2]["label"], "Reserved");
        assert_eq!(
            body["scope"],
            json!({"spend_kind":"limit","limit":"overall","agent_id":"sage"})
        );
        let fresh = test_state();
        fresh
            .ordered_write(|tx| {
                store::save_card(tx, &card).map_err(|error| error.to_string())?;
                Ok(((), true))
            })
            .unwrap();
        let loaded = fresh
            .with_conn(|db| store::load_cards(db).map_err(|error| error.to_string()))
            .unwrap();
        assert_eq!(loaded.len(), 1);
        let restored = loaded.into_iter().next().unwrap();
        assert_eq!(filing(&restored).unwrap(), body);
        if let Some(dir) = std::env::var_os("ASTROCYTE_RUN_CARD_EXAMPLES") {
            let bytes =
                serde_json::to_vec_pretty(&json!({"method":"consent.request","params":body}))
                    .unwrap();
            std::fs::write(
                std::path::Path::new(&dir).join(format!("{name}.json")),
                bytes,
            )
            .unwrap();
        }
    }
}

#[test]
fn run_card_accepts_only_its_own_verified_choice() {
    for reusable in [false, true] {
        let mut card = example(280 * CENT, 400 * CENT, 500 * CENT, true);
        if !reusable {
            card.filing_request.as_mut().unwrap().run = None;
        }
        card.elicitation_id = Some("el_1".into());
        let (right, wrong) = if reusable {
            (ALLOW_RUN, ALLOW)
        } else {
            (ALLOW, ALLOW_RUN)
        };
        let mut answer: ConsentRecord = serde_json::from_value(json!({
            "kind": "consent", "requester_ref": card.card_id, "elicitation_id": "el_1",
            "answered_choice_id": right, "state": "answered", "presence": "verified"
        }))
        .unwrap();
        assert_eq!(answer.outcome(&card), Some("approved"));
        answer.answered_choice_id = Some(wrong.into());
        assert_eq!(answer.outcome(&card), Some("denied"));
        answer.answered_choice_id = Some(right.into());
        answer.presence = None;
        assert_eq!(answer.outcome(&card), Some("denied"));
        answer.presence = Some("verified".into());
        answer.elicitation_id = "el_2".into();
        assert_eq!(answer.outcome(&card), None);
        card.elicitation_id = None;
        assert_eq!(answer.outcome(&card), Some("approved"));
        answer.requester_ref = None;
        assert_eq!(answer.outcome(&card), None);
    }
}

#[test]
fn run_card_reads_recorded_replies_from_approvals() {
    // Approvals recorded the three synthetic questions together, so each
    // question has a different requester reference and approval ID.
    let samples = [
        (
            "once",
            "el_1",
            example(280 * CENT, 800 * CENT, 580 * CENT, false),
            "approved",
        ),
        (
            "over",
            "el_2",
            example(700 * CENT, 8 * CENT, 100 * CENT, true),
            "approved",
        ),
        (
            "remaining",
            "el_3",
            example(280 * CENT, 400 * CENT, 500 * CENT, true),
            "denied",
        ),
    ];
    for (name, id, mut card, expected) in samples {
        card.card_id = format!("example-card-{name}");
        card.elicitation_id = Some(id.into());
        let file = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("tests/vectors/consent-requester-astrocyte-run-v1")
            .join(format!("{name}-requester-get-reply.json"));
        let bytes = std::fs::read(file).unwrap();
        let answer: Envelope<ConsentRecord> = serde_json::from_slice(&bytes).unwrap();
        let shown = serde_json::from_slice::<Value>(&bytes).unwrap();
        let sent = filing(&card).unwrap();
        for field in [
            "title",
            "prompt",
            "facts",
            "options",
            "scope",
            "require_presence",
        ] {
            assert_eq!(sent[field], shown["result"][field], "{name}: {field}");
        }
        assert_eq!(answer.result.outcome(&card), Some(expected), "{name}");
        card.elicitation_id = None;
        assert_eq!(answer.result.outcome(&card), Some(expected), "{name}");
        card.card_id = "a-different-request".into();
        assert_eq!(answer.result.outcome(&card), None, "{name}");
    }
}

#[test]
fn run_card_never_rewords_a_damaged_grant() {
    let good = example(700 * CENT, 8 * CENT, 100 * CENT, true);
    for change in 0..8 {
        let mut card = good.clone();
        let request = card.filing_request.as_mut().unwrap();
        let run = request.run.as_mut().unwrap();
        match change {
            0 => run.extra_nanos += 1,
            1 => card.require_presence = false,
            2 => card.credential_id = None,
            3 => request.spender_module = "striatum".into(),
            4 => run.reusable = false,
            5 => run.run_id.clear(),
            6 => request.balance = None,
            _ => card
                .further_limits
                .push(json!({"limit_nanos":1,"spent_nanos":0})),
        }
        assert!(filing(&card).is_err(), "{change}");
    }
}
