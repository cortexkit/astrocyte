use super::*;

#[tokio::test]
async fn run_card_claim_requires_the_saved_quote_fields_but_never_uses_changed_amounts() {
    for (omission, reserve) in [
        (Some("est_cost_nanos"), 6 * ONE_DOLLAR),
        (Some("max_cost_nanos"), 7 * ONE_DOLLAR),
        (None, 7 * ONE_DOLLAR),
    ] {
        let state = test_state();
        ready(&state, 5);
        let mut original = step("step", 6 * ONE_DOLLAR, None);
        if reserve == 7 * ONE_DOLLAR {
            original["max_cost_nanos"] = json!(reserve);
        }
        let pending = approve_again(&state, &original, AT);
        let id = approve(&state, &pending, ALLOW_RUN, None).await;
        reload_at(&state, AT + 3);

        let mut retry = original.clone();
        if let Some(field) = omission {
            retry.as_object_mut().unwrap().remove(field);
        } else {
            retry["est_cost_nanos"] = json!(1);
            retry["max_cost_nanos"] = json!(2);
        }
        let reply = approve_again(&state, &retry, AT + 3);
        assert_eq!(reply["decision"], "allow");
        assert_eq!(
            holds(&state, "step").unwrap().original_estimate("step"),
            Some(reserve)
        );
        reload_at(&state, AT + 4);
        assert_eq!(approve_again(&state, &original, AT + 4), reply);
        let settled = saved(&state, &id);
        assert_eq!(settled.first_use().is_some(), omission.is_none());
        assert_eq!(
            settled.state,
            if omission.is_none() {
                "approved"
            } else {
                "abandoned"
            }
        );
        let mut next = step("next", 1, reply["hold_id"].as_str());
        next["card"] = json!("never");
        assert_eq!(
            approve_again(&state, &next, AT + 5)["decision"],
            if omission.is_none() {
                "allow"
            } else {
                "refuse"
            }
        );
    }
}
