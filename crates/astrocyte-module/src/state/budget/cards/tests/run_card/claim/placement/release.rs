//! What ends the approval of a run that was given at its placement.

use cortexkit_role_budget::ReleaseRequest;

use super::*;
use crate::ops::OP_EVENT_INGEST;
use crate::state::budget::tests::price_amount;

fn release(state: &SharedState, hold: &str, module: &str, ended: bool, now: i64) {
    let mut request = ReleaseRequest::new(hold);
    if ended {
        request = request.with_ended_run_id("run");
    }
    assert!(state
        .budget_release_for_module(request, module, now)
        .unwrap());
}

/// The bill of the first step, which names the placement and not the hold.
fn bill(state: &SharedState, basis: &str, nanos: u64, now: i64) {
    let event = dispatch_with_clock(
        state,
        OP_EVENT_INGEST,
        json!({
            "producer":"fixture", "producer_ref":"first-step", "budget_request_id":"message",
            "provider":"anthropic", "model":"claude", "occurred_at_ms":now, "charge_basis":basis,
            "measurements":[{"role":"input", "unit":"token", "kind":"billed", "source":"fixture",
                "quantity_units":1, "quantity_exponent":0}]
        }),
        || now,
    )
    .unwrap();
    if basis == "metered_api" {
        price_amount(
            state,
            event["event_id"].as_str().unwrap(),
            i64::try_from(nanos).unwrap(),
        );
    }
    state.reconcile_budget_at(
        now,
        crate::state::budget::BudgetTimezone::Local("UTC".parse().unwrap()),
    );
}

fn step_passes(state: &SharedState, id: &str, nanos: u64, hold: Option<&str>, now: i64) -> bool {
    let reply = approve_again(state, &no_card(&step(id, nanos, hold)), now);
    assert_eq!(holds(state, id).is_some(), reply["decision"] == "allow");
    reply["decision"] == "allow"
}

#[tokio::test]
async fn placement_run_yes_ends_with_the_release_of_an_unused_hold() {
    for module in ["striatum", "broca", "unknown"] {
        for now in [AT + 5, AT + FORTY_MINUTES] {
            let state = test_state();
            ready(&state, 5);
            let (id, hold) = placed_by_a_yes(&state, &place("message", FIRST)).await;
            reload_at(&state, AT + 4);
            release(&state, &hold, module, false, now);
            reload_at(&state, now);
            assert_eq!(saved(&state, &id).state, "abandoned", "{module} {now}");
            // The run may have started after all. It is asked about again.
            set_paid(&state, 0, 5 * ONE_DOLLAR);
            assert!(!step_passes(
                &state,
                "step-2",
                6 * CENT,
                Some(&hold),
                now + 1
            ));
            assert_eq!(card_count(&state), 1);
        }
    }
}

#[tokio::test]
async fn placement_run_yes_outlives_the_release_of_a_used_hold_until_the_run_ends() {
    for used_by in ["step", "metered_api", "subscription_included"] {
        for end in ["release", "record"] {
            let state = test_state();
            ready(&state, 5);
            let (id, hold) = placed_by_a_yes(&state, &place("message", FIRST)).await;
            if used_by == "step" {
                assert!(step_passes(&state, "step-2", 1, Some(&hold), AT + 4));
            } else {
                bill(&state, used_by, FIRST, AT + 4);
            }
            reload_at(&state, AT + 5);
            release(&state, &hold, "broca", false, AT + 5);
            reload_at(&state, AT + 6);
            assert_eq!(saved(&state, &id).state, "approved", "{used_by}");
            // The run goes on with a new hold.
            assert!(step_passes(&state, "step-3", 1, None, AT + 6), "{used_by}");

            if end == "release" {
                let last = holds(&state, "step-3").unwrap();
                release(&state, last.hold_id(), "broca", true, AT + 7);
            } else {
                state.retire_ended_runs([the_run()]);
            }
            assert_eq!(saved(&state, &id).state, "abandoned", "{used_by} {end}");
            assert!(!step_passes(&state, "step-4", 1, None, AT + 8));
        }
    }
}

/// The first step doesn't ask, so its hold can expire while the step still runs.
#[tokio::test]
async fn placement_run_yes_outlives_an_expired_hold_and_still_counts_the_first_step() {
    let rest = ONE_DOLLAR - FIRST;
    for billed in [false, true] {
        for (nanos, fits) in [(rest, true), (rest + 1, false)] {
            let state = test_state();
            // The other reservation must not expire with the hold.
            ready(&state, 5);
            let (id, hold) = placed_by_a_yes(&state, &place("message", FIRST)).await;
            set_paid(&state, 0, 5 * ONE_DOLLAR);
            let now = AT + FORTY_MINUTES;
            if billed {
                bill(&state, "metered_api", FIRST, now);
                set_paid(&state, 0, 5 * ONE_DOLLAR + FIRST);
            }
            state.upkeep_run_cards(|| now);
            reload_at(&state, now);
            assert!(!holds(&state, "message").unwrap().is_open(now));
            assert_eq!(saved(&state, &id).state, "approved", "{billed}");
            assert_eq!(
                step_passes(&state, "step-2", nanos, Some(&hold), now + 1),
                fits,
                "{billed} {nanos}"
            );
            assert_eq!(
                saved(&state, &id).state,
                if fits { "approved" } else { "abandoned" }
            );
        }
    }
}

#[tokio::test]
async fn placement_run_yes_is_ended_only_by_the_hold_it_was_given_for() {
    let state = test_state();
    ready(&state, 5);
    let (id, first) = placed_by_a_yes(&state, &place("message", FIRST)).await;
    // The same approval lets Routing place a second hold for the run.
    let second = routing(&state, &no_card(&place("again", 1)), AT + 4);
    release(
        &state,
        second["hold_id"].as_str().unwrap(),
        "striatum",
        false,
        AT + 5,
    );
    assert_eq!(saved(&state, &id).state, "approved");
    release(&state, &first, "striatum", false, AT + 6);
    assert_eq!(saved(&state, &id).state, "abandoned");

    // A runner that asked for its own step says itself when its run is over.
    let state = test_state();
    ready(&state, 5);
    reserve(&state, "other", 5 * ONE_DOLLAR);
    let ask = step("own", FIRST, None);
    let id = approve(&state, &approve_again(&state, &ask, AT), ALLOW_RUN, None).await;
    let placed = approve_again(&state, &ask, AT + 3);
    release(
        &state,
        placed["hold_id"].as_str().unwrap(),
        "broca",
        false,
        AT + 4,
    );
    assert_eq!(saved(&state, &id).state, "approved");
}
