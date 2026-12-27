use super::*;
use astrocyte_core::budget_holds::PredecessorSummary;

mod match_evidence;
mod mirror_cases;
mod precedence;
mod served_replays;

const ID: &str = "placement";
const OLD: i64 = NOW - 31 * 60_000;

pub(in super::super) fn quote(cost: u64) -> Value {
    json!({"request_id":ID, "kind":"model", "est_cost_nanos":cost,
        "credential_id":"a", "strict_placement":true})
}

pub(in super::super) fn routing(state: &SharedState, proposal: &Value, now: i64) -> Value {
    crate::ops::budget_verdict_for_module_with_clock(state, proposal, "striatum", || now).unwrap()
}

fn release(state: &SharedState, id: &str, now: i64) -> bool {
    dispatch_with_clock(state, OP_BUDGET_RELEASE, json!({"hold_id":id}), || now).unwrap()
        ["released"]
        .as_bool()
        .unwrap()
}

pub(in super::super) fn ask_at_limit(state: &SharedState, now: i64) {
    limits(state, json!({"overall":{"day_usd":1}, "at_limit":"card"}));
    state.0.budget.published.write().unwrap().card_capabilities =
        Some(cards::Capabilities::default());
    state.reconcile_budget_at(now, zone("UTC"));
}

fn approve(state: &SharedState, proposal: &Value, now: i64) -> String {
    let pending = routing(state, proposal, now);
    assert_eq!(pending["decision"], "pending");
    let card_id = pending["card_id"].as_str().unwrap().to_owned();
    state.with_budget_ledger(|ledger, _, _| {
        let mut card = ledger.cards()[&card_id].clone();
        card.state = "approved".into();
        card.answered_at_ms = Some(now);
        ledger.stage_card(card, now);
    });
    assert!(state.flush_budget_mirror().unwrap());
    card_id
}

fn linked(state: &SharedState, reference: &str, basis: &str) -> String {
    linked_with_measurements(state, reference, basis, json!([]))
}

fn linked_with_measurements(
    state: &SharedState,
    reference: &str,
    basis: &str,
    measurements: Value,
) -> String {
    dispatch(
        state,
        OP_EVENT_INGEST,
        json!({
            "producer":"fixture", "producer_ref":reference, "budget_request_id":ID,
            "run_ref":"unrelated-run", "provider":"anthropic", "model":"claude",
            "occurred_at_ms":NOW, "charge_basis":basis, "measurements":measurements
        }),
    )
    .unwrap()["event_id"]
        .as_str()
        .unwrap()
        .to_owned()
}

fn assert_mismatch(state: &SharedState, proposal: &Value, now: i64) {
    assert_eq!(
        routing(state, proposal, now),
        json!({"decision":"placement_mismatch"})
    );
}

fn placed(state: &SharedState) -> Option<astrocyte_core::budget_holds::Hold> {
    state.with_budget_ledger(|ledger, _, _| ledger.holds.by_request(ID).cloned())
}

#[test]
fn budget_strict_placement_uses_saved_quote_and_spender_after_restart() {
    let state = test_state();
    ask_at_limit(&state, NOW);
    let mut original = quote(100);
    original["max_cost_nanos"] = json!(150);
    original["agent_id"] = json!("agent");
    original["project_id"] = json!("project");
    original["decision_id"] = json!("original-decision");
    let grant = routing(&state, &original, NOW);
    assert!(grant["hold_id"].is_string());
    let snapshot = placed(&state).unwrap();
    let terms = snapshot.placement_terms().unwrap();
    assert_eq!(terms.est_cost_nanos, Some(100));
    assert_eq!(terms.max_cost_nanos, Some(150));
    assert_eq!(terms.placement.as_ref().unwrap().spender_module, "striatum");
    assert!(terms.is_strict_placement());
    assert_eq!(snapshot.original_estimate(ID), Some(150));
    assert!(state.flush_budget_mirror().unwrap());
    for restart in [false, true] {
        if restart {
            state.reload_budget().unwrap();
        }
        let mut covered = original.clone();
        covered["est_cost_nanos"] = json!(99);
        covered["max_cost_nanos"] = json!(149);
        covered["decision_id"] = json!("another-decision");
        assert_eq!(routing(&state, &covered, NOW + 1), grant);
        for (field, value) in [
            ("credential_id", json!("b")),
            ("est_cost_nanos", json!(101)),
            ("max_cost_nanos", json!(151)),
            ("est_covers", json!("run")),
            ("agent_id", json!("other-agent")),
            ("project_id", json!("other-project")),
        ] {
            let mut changed = original.clone();
            changed[field] = value;
            assert_mismatch(&state, &changed, NOW + 1);
        }
        let mut unpriced = original.clone();
        for field in ["est_cost_nanos", "max_cost_nanos"] {
            unpriced.as_object_mut().unwrap().remove(field);
        }
        assert_mismatch(&state, &unpriced, NOW + 1);
        let mut no_agent = original.clone();
        no_agent.as_object_mut().unwrap().remove("agent_id");
        assert_mismatch(&state, &no_agent, NOW + 1);
        assert_eq!(placed(&state), Some(snapshot.clone()));
        assert!(!state.flush_budget_mirror().unwrap());
    }
}

#[test]
fn budget_strict_placement_cannot_replay_another_attested_spender() {
    let state = test_state();
    ask_at_limit(&state, NOW);
    let strict = quote(100);
    let mut unmarked = strict.clone();
    unmarked.as_object_mut().unwrap().remove("strict_placement");
    let first =
        crate::ops::budget_verdict_for_module_with_clock(&state, &unmarked, "broca", || NOW)
            .unwrap();
    assert!(first["hold_id"].is_string());
    let snapshot = placed(&state).unwrap();
    let terms = snapshot
        .placement_terms()
        .unwrap()
        .placement
        .as_ref()
        .unwrap();
    assert_eq!(terms.spender_module, "broca");
    assert!(!terms.strict);
    assert!(state.flush_budget_mirror().unwrap());
    state.reload_budget().unwrap();
    assert_mismatch(&state, &strict, NOW + 1);
    assert_eq!(placed(&state), Some(snapshot));
    assert!(!state.flush_budget_mirror().unwrap());
}

#[test]
fn budget_strict_placement_lost_first_grant_abandons_spent_card() {
    let directory = tempfile::tempdir().unwrap();
    let state = leased_test_state(&directory);
    ask_at_limit(&state, NOW);
    let b = quote(2_000_000_000);
    let card_id = approve(&state, &b, NOW);
    let grant = routing(&state, &b, NOW + 1);
    assert!(grant["hold_id"].is_string());
    linked(&state, "b", "metered_api");
    drop(state); // The approval and bill are saved, but their grant is not.

    for restart in 0..2 {
        let state = leased_test_state(&directory);
        ask_at_limit(&state, NOW + 2);
        assert!(placed(&state).is_none());
        state.with_budget_ledger(|ledger, _, _| {
            assert_eq!(ledger.cards()[&card_id].state, "abandoned");
            assert_eq!(ledger.cards()[&card_id].answered_at_ms, Some(NOW));
            assert!(ledger.active_card(ID).is_none());
        });
        assert_eq!(state.flush_budget_mirror().unwrap(), restart == 0);
        assert_mismatch(&state, &b, NOW + 2);
        assert_mismatch(&state, &quote(2_000_000_001), NOW + 2);
        assert!(placed(&state).is_none());
        assert!(!state.flush_budget_mirror().unwrap());
        let zero = verdict(
            &state,
            json!({"request_id":ID,"kind":"model","est_cost_nanos":0,"card":"never"}),
            NOW + 2,
        );
        assert_ne!(zero["hold_id"], grant["hold_id"]);
        assert_eq!(placed(&state).unwrap().original_estimate(ID), Some(0));
        // Do not save an unrelated zero grant from this process.
    }
}

#[test]
fn budget_strict_placement_lost_successor_outlives_link_evidence() {
    use super::super::super::match_index::MatchState::{Matched, Unrecorded};
    use astrocyte_core::budget_holds::store::CardTarget;

    let a = quote(100);
    let b = quote(2_000_000_000);
    for (basis, correct, prune) in [
        ("metered_api", false, false),
        ("subscription_included", false, false),
        ("metered_api", true, false),
        ("metered_api", false, true),
    ] {
        let directory = tempfile::tempdir().unwrap();
        let state = leased_test_state(&directory);
        ask_at_limit(&state, OLD);
        let first = routing(&state, &a, OLD);
        let old = placed(&state).unwrap();
        assert!(state.flush_budget_mirror().unwrap());
        ask_at_limit(&state, NOW);
        let card_id = approve(&state, &b, NOW);
        state.with_budget_ledger(|ledger, _, _| {
            let proof = ledger.cards()[&card_id].proof.as_ref().unwrap();
            assert_eq!(
                proof.target.as_ref(),
                Some(&CardTarget::New {
                    highest_issued_incarnation: old.incarnation()
                })
            );
        });
        let later = routing(&state, &b, NOW + 1);
        assert_ne!(hold(&first), hold(&later));
        let incarnation = placed(&state).unwrap().incarnation();
        let event = if correct {
            linked_with_measurements(
                &state,
                "successor",
                basis,
                json!([
                    {"role":"input", "unit":"token", "kind":"billed", "source":"fixture",
                     "quantity_units":1, "quantity_exponent":0}
                ]),
            )
        } else {
            linked(&state, "successor", basis)
        };
        state
            .with_conn(|conn| {
                let linked = conn
                    .query_row(
                        "SELECT incarnation FROM budget_event_link WHERE request_id=?1",
                        [ID],
                        |row| row.get::<_, i64>(0),
                    )
                    .unwrap();
                assert_eq!(linked, incarnation);
                Ok(())
            })
            .unwrap();
        drop(state);

        for restart in 0..2 {
            let state = leased_test_state(&directory);
            if restart == 0 && correct {
                dispatch(&state, OP_BASIS_CORRECT, json!({
                    "event_id":event, "corrected_basis":"subscription_included", "reason":"bill corrected"
                })).unwrap();
            }
            if restart == 0 && prune {
                // Persist the lost successor even when the same batch prunes its only evidence.
                state
                    .with_budget_ledger(|ledger, _, _| ledger.stage_prune(Vec::new(), i64::MAX, 0));
                assert!(state.flush_budget_mirror().unwrap());
            }
            ask_at_limit(&state, NOW + 2);
            let represented = placed(&state).unwrap();
            assert!(!represented.is_open(NOW + 2));
            assert_eq!(represented.placement_id(), old.placement_id());
            assert_eq!(
                represented.predecessor_summary(),
                &PredecessorSummary::LostSuccessor,
                "{basis}, correction={correct}, prune={prune}, restart={restart}"
            );
            assert!(represented.has_attribution_evidence());
            state.with_budget_ledger(|ledger, _, _| {
                assert!(ledger.active_card(ID).is_none());
                assert_eq!(ledger.cards()[&card_id].state, "abandoned");
            });
            assert_eq!(
                state.0.budget.published.read().unwrap().matched.state(ID),
                if basis == "metered_api" && !correct && !prune {
                    Matched
                } else {
                    Unrecorded
                }
            );
            assert_eq!(state.flush_budget_mirror().unwrap(), restart == 0 && !prune);
            assert_mismatch(&state, &a, NOW + 2);
            assert_mismatch(&state, &b, NOW + 2);
            assert_eq!(placed(&state), Some(represented));
            assert!(!state.flush_budget_mirror().unwrap());
            let zero = verdict(
                &state,
                json!({"request_id":ID,"kind":"model","est_cost_nanos":0,"card":"never"}),
                NOW + 2,
            );
            assert_ne!(zero["hold_id"], later["hold_id"]);
            assert_eq!(placed(&state).unwrap().original_estimate(ID), Some(0));
        }
    }
}

#[test]
fn budget_strict_placement_unlinked_or_legacy_link_leaves_answer_claimable() {
    for legacy_link in [false, true] {
        let state = test_state();
        ask_at_limit(&state, NOW);
        let b = quote(2_000_000_000);
        let card_id = approve(&state, &b, NOW);
        if legacy_link {
            // The grant is lost but the older-format link cannot prove which hold supplied it.
            assert!(routing(&state, &b, NOW + 1)["hold_id"].is_string());
            linked(&state, "legacy", "metered_api");
            state
                .with_conn(|conn| {
                    conn.execute("UPDATE budget_event_link SET incarnation=NULL", [])
                        .unwrap();
                    Ok(())
                })
                .unwrap();
        }
        state.reload_budget().unwrap();
        ask_at_limit(&state, NOW + 2);
        state.with_budget_ledger(|ledger, _, _| {
            assert_eq!(ledger.active_card(ID).unwrap().card_id, card_id)
        });
        assert_mismatch(&state, &quote(2_000_000_001), NOW + 2);
        let retry = routing(&state, &quote(1_000_000_001), NOW + 2);
        assert!(retry["hold_id"].is_string());
        assert_eq!(
            placed(&state)
                .unwrap()
                .placement_terms()
                .unwrap()
                .est_cost_nanos,
            Some(2_000_000_000)
        );
    }
}
