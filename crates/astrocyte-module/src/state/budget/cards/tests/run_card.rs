use super::*;
use astrocyte_core::budget_holds::store::{
    CardParticipant, CardProof, CardTarget, FirstUse, ParticipantJoin, RunMark, RunQuestion,
};
use astrocyte_core::budget_holds::{PlacementId, RunIdentity, RunSpender, SavedField};

const CENT: u64 = ONE_DOLLAR / 100;

mod claim;
mod lifecycle;
mod restored;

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
    request.run = SavedField::Valid(RunQuestion {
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
         "Your $5.00 daily limit has $2.20 left, counting reservations. The next step could cost $4.00. Allow this run up to $5.00 over the limit?",
         "Allow this run up to $5.00 over the limit?", "Allow up to $5.00 over the limit", ALLOW_RUN),
        ("over", example(700*CENT,8*CENT,100*CENT,true),
         "Your daily limit is $5.00. Today's total is already $7.00, including reservations. The next step could cost $0.08. Allow this run up to $1.00 above $7.00?",
         "Allow this run up to $1.00 above $7.00?", "Allow up to $1.00 above $7.00", ALLOW_RUN),
        ("once", example(280*CENT,800*CENT,580*CENT,false),
         "Your $5.00 daily limit has $2.20 left, counting reservations. The next step could cost $8.00. Allow this step up to $5.80 over the limit?",
         "Allow this step up to $5.80 over the limit?", "Allow once", ALLOW),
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
        let (nanos, amount) = match name {
            "remaining" => (10 * ONE_DOLLAR, "$10.00"),
            "over" => (8 * ONE_DOLLAR, "$8.00"),
            "once" => (1080 * CENT, "$10.80"),
            _ => unreachable!(),
        };
        assert_eq!(
            body["facts"][6],
            json!({"label":"Approval ceiling today", "value":amount})
        );
        let run_share = card
            .filing_request
            .as_ref()
            .unwrap()
            .run
            .as_ref()
            .unwrap()
            .extra_nanos;
        assert!(card.frozen_run_covers(nanos, run_share));
        assert!(!card.frozen_run_covers(nanos + 1, run_share));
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
fn run_card_rounds_the_step_but_not_what_it_asks_to_approve() {
    let mut card = example(7 * ONE_DOLLAR + 1, CENT + 1, ONE_DOLLAR, true);
    card.limit.limit_nanos = 50_000_001;
    let filing_request = card.filing_request.as_mut().unwrap();
    filing_request.format = CardFormat::Translatable;
    let mut run = filing_request.run.as_ref().unwrap().clone();
    run.extra_nanos = 50_000_001;
    filing_request.run = SavedField::Valid(run);

    let body = filing(&card).unwrap();
    assert_eq!(
        body["prompt"],
        "Your daily limit is $0.050000001. Today's total is already $7.01, including reservations. The next step could cost $0.02. Allow this run up to $0.050000001 above $7.000000001?"
    );
    let words = &body["words"];
    for (index, display, nanos) in [
        (0, "$0.050000001", 50_000_001),
        (4, "$0.02", 20_000_000),
        (5, "$0.050000001", 50_000_001),
        (6, "$7.050000002", 7_050_000_002_i64),
    ] {
        assert_eq!(body["facts"][index]["value"], display);
        assert_eq!(
            words["facts"][index]["value"]["values"]["amount"]["nanos"],
            nanos
        );
    }
    assert_eq!(
        words["prompt"]["of"][1]["values"]["total"]["nanos"],
        7_010_000_000_i64
    );
    assert_eq!(
        words["title"]["values"]["total"]["nanos"],
        7_000_000_001_i64
    );
    assert_eq!(
        words["options"][ALLOW_RUN]["label"]["values"]["extra"]["nanos"],
        50_000_001
    );
}

#[test]
fn run_card_ceiling_stops_at_the_largest_representable_check() {
    let max = cortexkit_role_budget::MAX_NANOS;
    let mut card = example(max - CENT, CENT, ONE_DOLLAR, true);
    card.filing_request.as_mut().unwrap().format = CardFormat::Translatable;
    let body = filing(&card).unwrap();
    assert_eq!(body["facts"][6]["value"], "$9007199.254740991");
    assert_eq!(
        body["words"]["facts"][6]["value"]["values"]["amount"]["nanos"],
        max
    );
    assert_eq!(
        super::super::super::admission::wire_amount(i128::from(max) + 1),
        None
    );
}

#[test]
fn run_card_accepts_only_its_own_verified_choice() {
    for reusable in [false, true] {
        let mut card = if reusable {
            example(280 * CENT, 400 * CENT, 500 * CENT, true)
        } else {
            example(280 * CENT, 800 * CENT, 580 * CENT, false)
        };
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
        answer.kind = Some("question".into());
        assert_eq!(answer.outcome(&card), None);
        answer.kind = Some("consent".into());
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
        // These captures predate the format field. Reopen the original
        // question, not a new question for the same amount.
        let mut saved = serde_json::to_value(card.filing_request.as_ref().unwrap()).unwrap();
        assert_eq!(
            saved.as_object_mut().unwrap().remove("format"),
            Some(json!("english"))
        );
        card.filing_request = Some(serde_json::from_value(saved).unwrap());
        assert!(original(&card));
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

#[test]
fn run_card_saved_first_use_and_participants_round_trip_without_an_active_request_card() {
    let state = test_state();
    prepare(&state, 5, 100);
    let mut approved = example(700 * CENT, 8 * CENT, 100 * CENT, true);
    approved.state = "approved".into();
    approved.answered_at_ms = Some(FIRST_OF_MONTH + 10);
    approved.proof = SavedField::Valid(CardProof {
        target: SavedField::Valid(CardTarget::New {
            highest_issued_incarnation: 4,
        }),
        first_use: SavedField::Valid(FirstUse {
            used_at_ms: FIRST_OF_MONTH + 11,
        }),
        participants: SavedField::Valid(vec![CardParticipant {
            placement: PlacementId {
                request_id: "later-placement".into(),
                hold_id: "later-hold".into(),
                incarnation: 6,
            },
            last_ordinal: 0,
            join: Some(ParticipantJoin {
                joined_at_ms: FIRST_OF_MONTH + 12,
                deduction_nanos: None,
            }),
        }]),
        ..CardProof::default()
    });
    let body = filing(&approved).unwrap();
    state
        .ordered_write(|tx| {
            store::save_card(tx, &approved).map_err(|error| error.to_string())?;
            Ok(((), false))
        })
        .unwrap();
    state
        .reload_budget_with_clock(|| FIRST_OF_MONTH + 12)
        .unwrap();
    state.with_budget_ledger(|ledger, _, _| {
        let loaded = &ledger.cards()[&approved.card_id];
        assert_eq!(loaded, &approved);
        assert_eq!(filing(loaded).unwrap(), body);
        assert!(ledger.active_card(&approved.request_id).is_none());
        assert_eq!(ledger.holds.highest_incarnation(), 6);
    });
}

#[test]
fn run_card_saved_question_is_fileable_but_not_claimed_without_a_machine_identity() {
    for marked_only in [false, true] {
        let state = test_state();
        prepare(&state, 5, 100);
        let mut saved = example(700 * CENT, 8 * CENT, 100 * CENT, true);
        let mut proof = CardProof {
            target: SavedField::Valid(CardTarget::New {
                highest_issued_incarnation: 4,
            }),
            ..CardProof::default()
        };
        if marked_only {
            let request = saved.filing_request.as_mut().unwrap();
            let q = request.run.as_ref().unwrap();
            proof.run_mark = SavedField::Valid(RunMark {
                run: RunIdentity {
                    runner: RunSpender::Broca,
                    run_id: q.run_id.clone(),
                },
                computer: q.computer.clone(),
                resets_at_ms: Some(q.resets_at_ms),
            });
            request.run = SavedField::Absent;
        }
        saved.proof = SavedField::Valid(proof);
        state.with_budget_ledger(|ledger, _, _| {
            ledger.stage_card(saved.clone(), FIRST_OF_MONTH);
            assert!(ledger.active_card(&saved.request_id).is_none());
        });
        assert!(state.flush_budget_mirror().unwrap());
        state
            .reload_budget_with_clock(|| FIRST_OF_MONTH + 1)
            .unwrap();
        assert_eq!(
            state.pending_card_work(|| FIRST_OF_MONTH + 1),
            [saved.clone()]
        );
        state.with_budget_ledger(|ledger, _, _| assert_eq!(ledger.cards()[&saved.card_id], saved));

        saved.state = "approved".into();
        saved.answered_at_ms = Some(FIRST_OF_MONTH + 2);
        state.with_budget_ledger(|ledger, _, _| {
            ledger.stage_card(saved.clone(), FIRST_OF_MONTH + 2)
        });
        assert!(state.flush_budget_mirror().unwrap());
        state
            .reload_budget_with_clock(|| FIRST_OF_MONTH + 3)
            .unwrap();

        let mut retry = request(&saved.request_id, 6, None);
        retry["card"] = json!("never");
        assert_eq!(
            crate::ops::budget_verdict_for_module_with_clock(&state, &retry, "broca", || {
                FIRST_OF_MONTH + 3
            })
            .unwrap()["decision"],
            "refuse"
        );
        state.with_budget_ledger(|ledger, _, _| {
            assert!(ledger.holds.by_increment(&saved.request_id).is_none());
            assert_eq!(ledger.cards()[&saved.card_id], saved);
            assert_eq!(ledger.holds.highest_incarnation(), 4);
        });
    }
}
