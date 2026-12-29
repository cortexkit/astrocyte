use super::*;
use crate::ops::{dispatch_with_clock, OP_LIMITS_MEDIA_CHECK, OP_LIMITS_STATUS, OP_VERDICT};
use crate::state::CallDelivery;
use astrocyte_core::allowance::Setting;
use astrocyte_core::charge_basis::{VaultAllowance, VaultAnswer, VaultBasis};
use astrocyte_core::fact::ChargeBasis;
use astrocyte_core::ingest::EventRecordRequest;
use astrocyte_core::plan_credit::PlanCredit;
use cortexkit_role_budget::MAX_NANOS;
use serde_json::Value;

mod fleet;
mod vectors;

const SIGN_IN: &str = "oauth:anthropic:fixture";
const OWN: &str = "00000000000000000000000000000001";
const USD: i64 = 1_000_000_000;
const DAY: i64 = 86_400_000;
const HOUR: i64 = 3_600_000;
const GOOD: &str = r#"{"credit_billing":{"price_is_estimated":false}}"#;
const ESTIMATED: &str = r#"{"credit_billing":{"price_is_estimated":true}}"#;
const CONFIRMED: PlanCredit = PlanCredit {
    paid_credits: false,
    provider_paid_credits: Some(true),
};
const ROUTED: PlanCredit = PlanCredit {
    paid_credits: true,
    provider_paid_credits: None,
};

fn limits(state: &SharedState, value: Value) {
    state.0.desired.write().unwrap().config.spend_limits = serde_json::from_value(value).unwrap();
}

fn read(state: &SharedState, op: &str, body: Value, at: i64) -> Value {
    dispatch_with_clock(state, op, body, || at).unwrap()
}

fn status(state: &SharedState, at: i64) -> Value {
    read(state, OP_LIMITS_STATUS, json!({}), at)
}

fn extras(nanos: i64, estimate: i64, calls: u64, estimated_calls: u64, unpriced: u64) -> Value {
    json!({"nanos":nanos,"estimated_nanos":estimate,"calls":calls,
        "estimated_calls":estimated_calls,"unpriced_calls":unpriced})
}

fn measurement(role: &str, units: i64) -> Value {
    json!({"role":role,"unit":"token","kind":"billed","source":"fixture",
        "quantity_units":units,"quantity_exponent":0})
}

fn call(
    state: &SharedState,
    name: &str,
    (occurred, recorded): (Option<i64>, i64),
    agent: &str,
    mark: Option<PlanCredit>,
    measurements: &[Value],
) -> String {
    let mut event: EventRecordRequest = serde_json::from_value(json!({
        "producer":"broca", "producer_ref":name, "session":"fixture-session",
        "provider":"anthropic", "model":"fixture", "charge_basis":"metered_api",
        "occurred_at_ms":occurred, "owner":{"agent_id":agent,"project_id":"fixture-project"},
        "measurements":measurements,
    }))
    .unwrap();
    event.resolved_credential = Some(SIGN_IN.into());
    event.runner = Some("broca".into());
    event.budget_request_id = Some(format!("fixture-{name}"));
    event.plan_credit = mark;
    state
        .ordered_write(|tx| {
            let id = state
                .record_call_in_tx(tx, &event, recorded, CallDelivery::Transcript)
                .map_err(|error| format!("{error:?}"))?
                .event_id;
            Ok((id, true))
        })
        .unwrap()
}

/// A new head, not an edit to the earlier billed decision.
fn head(state: &SharedState, id: &str, role: &str, price: Option<(&str, i64, &str)>) {
    let (currency, nanos, catalog) =
        price.map_or((None, None, None), |(c, n, j)| (Some(c), Some(n), Some(j)));
    state.ordered_write(|tx| {
        let seed = || -> rusqlite::Result<()> {
            tx.execute("UPDATE usage_event SET pricing_generation=pricing_generation+1,
                            currency=COALESCE(currency,?2) WHERE event_id=?1", params![id,currency])?;
            tx.execute(
                "INSERT INTO priced_charge(event_key,role,unit,pricing_generation,outcome,
                    charge_basis,basis_covered,currency,charge_nanos,unpriced_reason,rate_units,rate_exponent,
                    floor_state,catalog_source,resolved_at_ms,catalog_entry,origin,recorded_at_ms,supersedes)
                 SELECT e.event_key,?2,'token',e.pricing_generation,
                    CASE WHEN ?3 IS NULL THEN 'unpriced' ELSE 'priced' END,
                    'metered_api',0,?3,?4,CASE WHEN ?3 IS NULL THEN 'no_rate' END,
                    CASE WHEN ?3 IS NOT NULL THEN 1 END,CASE WHEN ?3 IS NOT NULL THEN 9 END,
                    CASE WHEN ?3 IS NOT NULL THEN 'none' END,CASE WHEN ?3 IS NOT NULL THEN 'fixture' END,
                    CASE WHEN ?3 IS NOT NULL THEN e.recorded_at_ms END,?5,'pricing_pass',e.recorded_at_ms,
                    (SELECT max(c.charge_key) FROM priced_charge c WHERE c.event_key=e.event_key AND c.role=?2)
                 FROM usage_event e WHERE e.event_id=?1",
                params![id,role,currency,nanos,catalog],
            )?;
            Ok(())
        };
        seed().map_err(|error| error.to_string())?;
        Ok(((), true))
    }).unwrap();
}

#[test]
fn budget_paid_extras_keep_the_attempt_payer_when_the_reservation_names_another_key() {
    let state = test_state();
    let later = "apikey:anthropic:later";
    limits(
        &state,
        json!({"sign_in":{(SIGN_IN):{"day_usd":5},(later):{"day_usd":5}}}),
    );
    state.reconcile_budget_at(NOW, zone("UTC"));
    let reply = crate::ops::budget_verdict_for_module_with_clock(
        &state,
        &json!({"request_id":"switch","kind":"model","credential_id":later,"est_cost_nanos":USD}),
        "thalamus-harness",
        || NOW,
    )
    .unwrap();
    assert!(reply["hold_id"].is_string());
    let mut event: EventRecordRequest = serde_json::from_value(json!({
        "producer":"thalamus-harness", "producer_ref":"side-answer", "session":"fixture-session",
        "provider":"anthropic", "model":"fixture", "charge_basis":"metered_api",
        "auth_selection":SIGN_IN,"occurred_at_ms":NOW,"measurements":[measurement("input",1)]
    }))
    .unwrap();
    event.runner = Some("thalamus".into());
    event.budget_request_id = Some("switch".into());
    event.plan_credit = Some(ROUTED);
    let id = state
        .ordered_write(|tx| {
            let id = state
                .record_call_in_tx(tx, &event, NOW + 1, CallDelivery::Transcript)
                .map_err(|e| format!("{e:?}"))?
                .event_id;
            let linked: String = tx
                .query_row(
                    "SELECT credential_id FROM budget_event_link WHERE request_id='switch'",
                    [],
                    |row| row.get(0),
                )
                .unwrap();
            assert_eq!(linked, later);
            Ok((id, true))
        })
        .unwrap();
    head(&state, &id, "input", Some(("USD", USD, GOOD)));
    state.reconcile_budget_at(NOW + 2, zone("UTC"));
    let answer = status(&state, NOW + 2);
    for period in ["day", "month"] {
        let earlier = &answer["sign_in"][SIGN_IN][period];
        let other = &answer["sign_in"][later][period];
        assert_eq!(earlier["priced_nanos"], USD);
        assert_eq!(earlier["paid_extras"], extras(USD, USD, 1, 1, 0));
        assert_eq!(other["priced_nanos"], 0);
        assert!(other["paid_extras"].is_null());
    }
}

#[test]
fn budget_paid_extras_keeps_the_recorded_amount_before_allowances_on_each_scope() {
    let state = test_state();
    limits(
        &state,
        json!({"overall":{"day_usd":5},"alfonso":{"writer":{"month_usd":5}},
        "project":{"fixture-project":{"day_usd":5}},"sign_in":{(SIGN_IN):{"day_usd":5}}}),
    );
    state.identify_budget_computer_at(Some(OWN.parse().unwrap()), NOW);
    one_dollar_allowance(&state, NOW);
    let paid = call(
        &state,
        "billed",
        (Some(NOW), NOW),
        "writer",
        Some(CONFIRMED),
        &[measurement("input", 1), measurement("output", 1)],
    );
    head(&state, &paid, "input", Some(("USD", 2 * USD, GOOD)));
    head(&state, &paid, "output", Some(("USD", USD, ESTIMATED)));
    state.reconcile_budget_at(NOW, zone("UTC"));
    let answer = status(&state, NOW);
    for row in [
        &answer["overall"],
        &answer["alfonso"]["writer"],
        &answer["project"]["fixture-project"],
        &answer["sign_in"][SIGN_IN],
    ] {
        for period in ["day", "month"] {
            let amount = &row[period];
            assert_eq!(amount["paid_extras"], extras(3 * USD, USD, 1, 1, 0));
            assert_eq!(amount["priced_nanos"], 2 * USD);
            assert_eq!(
                amount["by_computer"][OWN]["paid_extras"],
                amount["paid_extras"]
            );
            assert_eq!(amount["by_computer"][OWN]["priced_nanos"], 2 * USD);
        }
    }
    let media = read(
        &state,
        OP_LIMITS_MEDIA_CHECK,
        json!({"agent_id":"writer","project_id":"fixture-project"}),
        NOW,
    );
    assert_eq!(media["ordinary_limits"].as_array().unwrap().len(), 3);
    assert!(!media.to_string().contains("paid_extras"));
}

fn one_dollar_allowance(state: &SharedState, at: i64) {
    // The local budget reader can represent this synthetic OAuth allowance.
    state.replace_vault_answers(BTreeMap::from([(
        SIGN_IN.into(),
        VaultAnswer {
            decision: VaultBasis {
                basis: ChargeBasis::MeteredApi,
                source: None,
            },
            allowance: Some(VaultAllowance {
                setting: Setting {
                    amount: "1".into(),
                    unit: "usd".into(),
                },
                provider: Some("anthropic".into()),
                first_seen_month: "2026-01".into(),
            }),
            retired: false,
        },
    )]));
    state
        .ordered_write(|tx| {
            tx.execute(
                "INSERT INTO vault_allowance_history VALUES(?1,'2026-01','1','usd',?2)",
                (SIGN_IN, at),
            )
            .unwrap();
            Ok(((), false))
        })
        .unwrap();
}

#[test]
fn budget_paid_extras_uses_one_call_per_subset_and_does_not_list_unfunded_scopes() {
    let path = tempfile::tempdir().unwrap();
    let state = leased_test_state(&path);
    // The local day and month open halfway through a UTC hour.
    let offset = zone("Asia/Kolkata");
    let at = "2026-01-01T00:15:00+05:30"
        .parse::<chrono::DateTime<chrono::FixedOffset>>()
        .unwrap()
        .timestamp_millis();
    let edge = at - 15 * 60_000;
    let earlier = call(
        &state,
        "earlier",
        (Some(edge - 1), at),
        "writer",
        Some(CONFIRMED),
        &[measurement("input", 1)],
    );
    head(&state, &earlier, "input", Some(("USD", 2 * USD, GOOD)));
    let mixed = call(
        &state,
        "mixed",
        (None, edge),
        "writer",
        Some(ROUTED),
        &[measurement("input", 1), measurement("output", 1)],
    );
    head(&state, &mixed, "input", Some(("USD", USD, GOOD)));
    let zero = call(
        &state,
        "declined-zero",
        (Some(edge), at),
        "writer",
        Some(CONFIRMED),
        &[measurement("input", 0)],
    );
    head(&state, &zero, "input", None);
    let eur = call(
        &state,
        "eur",
        (Some(edge), at),
        "writer",
        Some(ROUTED),
        &[measurement("input", 1)],
    );
    // Unusable price evidence in EUR must not hide USD extras.
    head(&state, &eur, "input", Some(("EUR", 2 * USD, "{}")));
    let not_paid = PlanCredit {
        paid_credits: true,
        provider_paid_credits: Some(false),
    };
    call(
        &state,
        "explicit-false",
        (Some(edge), at),
        "writer",
        Some(not_paid),
        &[],
    );
    call(
        &state,
        "no-measurement",
        (Some(at + HOUR), at),
        "unlisted",
        Some(ROUTED),
        &[],
    );
    state.reconcile_budget_at(at, offset);
    let answer = status(&state, at);
    assert_eq!(
        answer["overall"]["day"]["paid_extras"],
        extras(USD, USD, 3, 2, 2)
    );
    assert_eq!(
        answer["overall"]["month"]["paid_extras"],
        extras(USD, USD, 3, 2, 2)
    );
    assert_eq!(
        answer["alfonso"]["writer"]["day"]["paid_extras"],
        extras(USD, USD, 2, 1, 1)
    );
    assert!(answer["alfonso"].get("unlisted").is_none());
    assert_eq!(answer["overall"]["day"]["held_nanos"], 0);
    assert_eq!(answer["overall"]["day"]["priced_nanos"], USD);
    state.save_budget_hours(at, true).unwrap();
    drop(state);

    let state = leased_test_state(&path);
    limits(&state, json!({"alfonso":{"unlisted":{"month_usd":9}}}));
    state.reconcile_budget_at(at, offset);
    let reads = state.0.budget.hours.lock().unwrap().reads();
    assert_eq!((reads.saved, reads.hours, reads.measurements), (3, 0, 0));
    let answer = status(&state, at);
    assert_eq!(
        answer["overall"]["day"]["paid_extras"],
        extras(USD, USD, 3, 2, 2)
    );
    assert_eq!(
        answer["alfonso"]["unlisted"]["day"]["paid_extras"],
        extras(0, 0, 1, 1, 1)
    );
    assert_eq!(answer["alfonso"]["unlisted"]["day"]["priced_nanos"], 0);
}

#[test]
fn budget_paid_extras_zero_price_updates_only_status_at_a_frozen_clock() {
    let state = test_state();
    limits(&state, json!({"alfonso":{"writer":{"month_usd":9}}}));
    let id = call(
        &state,
        "declined-zero",
        (Some(NOW), NOW),
        "writer",
        Some(CONFIRMED),
        &[measurement("input", 0)],
    );
    head(&state, &id, "input", None);
    state.reconcile_budget_at(NOW, zone("UTC"));
    let before = status(&state, NOW);
    assert_eq!(
        before["alfonso"]["writer"]["day"]["paid_extras"],
        extras(0, 0, 1, 0, 0)
    );
    let verdict = || {
        read(
            &state,
            OP_VERDICT,
            json!({"request_id":"new","kind":"model","est_cost_nanos":USD}),
            NOW,
        )
    };
    let allowed = verdict();
    let cursor = state.budget_events_cursor();
    head(&state, &id, "input", Some(("USD", 0, ESTIMATED)));
    state.reconcile_budget_at(NOW, zone("UTC"));
    let after = status(&state, NOW);
    assert_eq!(
        after["alfonso"]["writer"]["day"]["paid_extras"],
        extras(0, 0, 1, 1, 0)
    );
    assert!(
        after["status_revision"].as_u64().unwrap() > before["status_revision"].as_u64().unwrap()
    );
    assert_eq!(ordinary(after), ordinary(before));
    assert_eq!(verdict(), allowed);
    assert_eq!(state.budget_events_cursor(), cursor);
}

#[test]
fn budget_paid_extras_omits_only_the_scopes_and_periods_above_the_display_range() {
    let state = test_state();
    state.identify_budget_computer_at(Some(OWN.parse().unwrap()), NOW);
    let old = NOW - DAY;
    let large = call(
        &state,
        "large",
        (Some(old), old),
        "large",
        Some(CONFIRMED),
        &[measurement("input", 1)],
    );
    head(
        &state,
        &large,
        "input",
        Some(("USD", i64::try_from(MAX_NANOS).unwrap() + 1, GOOD)),
    );
    let small = call(
        &state,
        "small",
        (Some(NOW), NOW),
        "small",
        Some(CONFIRMED),
        &[measurement("input", 1)],
    );
    head(&state, &small, "input", Some(("USD", USD, GOOD)));
    state.reconcile_budget_at(NOW, zone("UTC"));
    let answer = status(&state, NOW);
    assert_eq!(
        answer["overall"]["day"]["paid_extras"],
        extras(USD, 0, 1, 0, 0)
    );
    let month = &answer["overall"]["month"];
    assert!(month.get("paid_extras").is_none());
    assert!(month["by_computer"][OWN].get("paid_extras").is_none());
    assert_eq!(month["priced_nanos"], MAX_NANOS);
    assert!(answer["alfonso"]["large"]["month"]
        .get("paid_extras")
        .is_none());
    assert_eq!(
        answer["alfonso"]["small"]["month"]["paid_extras"],
        extras(USD, 0, 1, 0, 0)
    );
}

fn ordinary(mut body: Value) -> Value {
    fn remove_credit(value: &mut Value) {
        if let Some(fields) = value.as_object_mut() {
            fields.remove("paid_extras");
            fields.values_mut().for_each(remove_credit);
        }
    }
    body.as_object_mut().unwrap().remove("status_revision");
    remove_credit(&mut body);
    body
}

#[test]
fn budget_paid_extras_fault_isolated_from_admission_and_kept_until_recovery() {
    for mode in ["stop", "keep_going"] {
        let path = tempfile::tempdir().unwrap();
        let state = leased_test_state(&path);
        let prepare = |state: &SharedState| {
            limits(
                state,
                json!({"overall":{"day_usd":5},"at_limit":"refuse","when_unreachable":mode}),
            );
            state.identify_budget_computer_at(Some(OWN.parse().unwrap()), NOW);
            state.note_fleet_totals_published(NOW, NOW, None);
            state.note_fleet_totals_read(NOW);
            state.reconcile_budget_at(NOW, zone("UTC"));
        };
        let priced = |state: &SharedState, name: &str, at| {
            let id = call(
                state,
                name,
                (Some(at), at),
                "writer",
                Some(CONFIRMED),
                &[measurement("input", 1)],
            );
            head(state, &id, "input", Some(("USD", USD, GOOD)));
            id
        };
        let earlier = NOW - 4 * DAY;
        let old = call(
            &state,
            "old-bad-mark",
            (Some(earlier), earlier),
            "writer",
            None,
            &[],
        );
        state.ordered_write(|tx| {
            tx.execute_batch("PRAGMA ignore_check_constraints=ON").unwrap();
            let inserted = tx.execute("INSERT INTO plan_credit SELECT event_key,2,NULL FROM usage_event WHERE event_id=?1",[old]);
            tx.execute_batch("PRAGMA ignore_check_constraints=OFF").unwrap();
            assert_eq!(inserted.unwrap(),1);
            Ok(((),true))
        }).unwrap();
        let damaged = priced(&state, "to-damage", NOW);
        priced(&state, "other-paid-hour", NOW - HOUR);
        prepare(&state);
        let verdict = |state: &SharedState| {
            read(
                state,
                OP_VERDICT,
                json!({"request_id":"new","kind":"model","est_cost_nanos":USD}),
                NOW,
            )
        };
        let allowed = verdict(&state);
        assert_eq!(allowed["decision"], "allow");
        assert!(allowed["hold_id"].is_string());
        state.flush_budget_mirror().unwrap();
        let clean = status(&state, NOW);
        assert_eq!(
            clean["overall"]["day"]["paid_extras"],
            extras(2 * USD, 0, 2, 0, 0)
        );
        assert_eq!(clean["overall"]["day"]["held_nanos"], USD);
        assert_eq!(clean["synced_at_ms"], NOW);

        head(&state, &damaged, "input", Some(("USD", USD, "{}")));
        let check_hidden = |state: &SharedState| {
            let faulted = status(state, NOW);
            assert!(!faulted.to_string().contains("paid_extras"));
            assert_eq!(ordinary(faulted), ordinary(clean.clone()));
            assert_eq!(verdict(state), allowed);
        };
        state.reconcile_budget_at(NOW, zone("UTC"));
        check_hidden(&state);
        state.reconcile_budget_inner(
            NOW,
            Some(zone("UTC")),
            Upkeep {
                check: true,
                prune: false,
            },
        );
        assert_eq!(state.0.budget.hours.lock().unwrap().reads().hours, 0);
        check_hidden(&state);
        assert!(state.0.budget.detail().is_none());
        state.save_budget_hours(NOW, true).unwrap();
        let saved = state
            .with_conn(|conn| {
                conn.query_row("SELECT count(*) FROM budget_hour_saved", [], |row| {
                    row.get::<_, i64>(0)
                })
                .map_err(|error| error.to_string())
            })
            .unwrap();
        assert_eq!(saved, 1);
        drop(state);

        let state = leased_test_state(&path);
        state.reload_budget().unwrap();
        prepare(&state);
        let reads = state.0.budget.hours.lock().unwrap().reads();
        assert_eq!((reads.saved, reads.hours), (1, 2));
        check_hidden(&state);
        head(&state, &damaged, "input", Some(("USD", USD, GOOD)));
        state.reconcile_budget_at(NOW, zone("UTC"));
        assert_eq!(state.0.budget.hours.lock().unwrap().reads().hours, 1);
        let recovered = status(&state, NOW);
        assert_eq!(ordinary(recovered.clone()), ordinary(clean));
        assert_eq!(
            recovered["overall"]["day"]["paid_extras"],
            extras(2 * USD, 0, 2, 0, 0)
        );
        state.save_budget_hours(NOW, true).unwrap();
        drop(state);

        let state = leased_test_state(&path);
        prepare(&state);
        let reads = state.0.budget.hours.lock().unwrap().reads();
        // The invalid paid-credit mark from December was not saved and is read again.
        assert_eq!((reads.saved, reads.hours), (2, 1));
        assert_eq!(
            status(&state, NOW)["overall"]["month"]["paid_extras"],
            extras(2 * USD, 0, 2, 0, 0)
        );
    }
}

#[test]
fn budget_paid_extras_bad_reprice_retires_a_previously_saved_hour() {
    let path = tempfile::tempdir().unwrap();
    let state = leased_test_state(&path);
    let id = call(
        &state,
        "saved-before-reprice",
        (Some(NOW), NOW),
        "writer",
        Some(CONFIRMED),
        &[measurement("input", 1)],
    );
    let saved = || {
        state
            .with_conn(|conn| {
                conn.query_row("SELECT count(*) FROM budget_hour_saved", [], |row| {
                    row.get::<_, i64>(0)
                })
                .map_err(|error| error.to_string())
            })
            .unwrap()
    };
    head(&state, &id, "input", Some(("USD", USD, GOOD)));
    state.reconcile_budget_at(NOW, zone("UTC"));
    state.save_budget_hours(NOW, true).unwrap();
    assert_eq!(saved(), 1);

    // The new price is usable but no longer says whether it was estimated.
    // The saved row must go, not be replaced with a claim of no extras.
    head(&state, &id, "input", Some(("USD", 2 * USD, "{}")));
    state.reconcile_budget_at(NOW, zone("UTC"));
    assert_eq!(saved(), 1);
    state.save_budget_hours(NOW, true).unwrap();
    assert_eq!(saved(), 0);
    let before = status(&state, NOW);
    assert_eq!(before["overall"]["day"]["priced_nanos"], 2 * USD);
    assert!(!before.to_string().contains("paid_extras"));
    drop(state);

    let state = leased_test_state(&path);
    state.reconcile_budget_at(NOW, zone("UTC"));
    assert_eq!(state.0.budget.hours.lock().unwrap().reads().saved, 0);
    assert_eq!(status(&state, NOW)["overall"], before["overall"]);
}

#[test]
fn budget_paid_extras_daily_audit_repairs_a_display_only_saved_hour_difference() {
    let path = tempfile::tempdir().unwrap();
    let state = leased_test_state(&path);
    let id = call(
        &state,
        "saved",
        (Some(NOW), NOW),
        "writer",
        Some(CONFIRMED),
        &[measurement("input", 1)],
    );
    head(&state, &id, "input", Some(("USD", USD, GOOD)));
    state.reconcile_budget_at(NOW, zone("UTC"));
    let expected = status(&state, NOW);
    state.save_budget_hours(NOW, true).unwrap();
    state.ordered_write(|tx| {
        assert_eq!(tx.execute("UPDATE budget_hour_saved SET body=json_set(body,'$.credit[0].extras.nanos',90)",[]).unwrap(),1);
        Ok(((),false))
    }).unwrap();
    drop(state);

    let state = leased_test_state(&path);
    state
        .0
        .budget
        .check_every_pass
        .store(false, std::sync::atomic::Ordering::Relaxed);
    state.reconcile_budget_at(NOW, zone("UTC"));
    let stale = status(&state, NOW);
    assert_eq!(ordinary(stale.clone()), ordinary(expected.clone()));
    assert_eq!(
        stale["overall"]["day"]["paid_extras"],
        extras(90, 0, 1, 0, 0)
    );
    state.reconcile_budget_inner(
        NOW,
        Some(zone("UTC")),
        Upkeep {
            check: true,
            prune: false,
        },
    );
    let repaired = status(&state, NOW);
    assert_eq!(ordinary(repaired.clone()), ordinary(expected));
    assert_eq!(
        repaired["overall"]["day"]["paid_extras"],
        extras(USD, 0, 1, 0, 0)
    );
}
