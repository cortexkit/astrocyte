use super::*;
use astrocyte_core::budget_fleet::load_records;
use astrocyte_core::budget_totals::PricedSpend;
use subc_protocol::MachineId;

const PEER: &str = "00000000000000000000000000000002";
const NEW_KEY: &str = "00000000000000000000000000000003";

fn identify(state: &SharedState, id: &str, at: i64) {
    state.identify_budget_computer_at(Some(id.parse().unwrap()), at);
    state.reconcile_budget_at(at, zone("UTC"));
}

fn sent(state: &SharedState, at: i64) -> Vec<u8> {
    state.fleet_totals_record(at, None).unwrap().unwrap()
}

fn receive(state: &SharedState, id: &str, bytes: &[u8], at: i64) -> bool {
    state
        .receive_fleet_totals(&MachineId::parse(id).unwrap(), bytes, at)
        .unwrap()
}

fn row<'a>(record: &'a Value, scope: &str, id: Option<&str>) -> Option<&'a Value> {
    record["scopes"]
        .as_array()
        .unwrap()
        .iter()
        .find(|row| row["scope"] == scope && row["id"].as_str() == id)
}

fn billed(state: &SharedState, name: &str, at: i64, nanos: i64, catalog: &str) -> String {
    let id = call(
        state,
        name,
        (Some(at), at),
        "writer",
        Some(CONFIRMED),
        &[measurement("input", 1)],
    );
    head(state, &id, "input", Some(("USD", nanos, catalog)));
    id
}

#[test]
fn budget_fleet_paid_extras_follow_scope_selection_and_roll_over_by_period() {
    let source_path = tempfile::tempdir().unwrap();
    let source = leased_test_state(&source_path);
    call(
        &source,
        "unknown",
        (Some(NOW), NOW),
        "writer",
        Some(ROUTED),
        &[],
    );
    identify(&source, PEER, NOW);
    let receiver_path = tempfile::tempdir().unwrap();
    let receiver = leased_test_state(&receiver_path);
    identify(&receiver, OWN, NOW);
    let unconfigured = sent(&source, NOW);
    let record: Value = serde_json::from_slice(&unconfigured).unwrap();
    assert_eq!(record["scopes"].as_array().unwrap().len(), 1);
    assert_eq!(
        record["scopes"][0]["day_paid_extras"],
        extras(0, 0, 1, 1, 1)
    );
    assert!(receive(&receiver, PEER, &unconfigured, NOW));
    assert!(status(&receiver, NOW)["alfonso"].get("writer").is_none());

    let settings = json!({"alfonso":{"writer":{"month_usd":9}}});
    limits(&source, settings.clone());
    let configured = sent(&source, NOW);
    let record: Value = serde_json::from_slice(&configured).unwrap();
    let writer = row(&record, "alfonso", Some("writer")).unwrap();
    assert_eq!(writer["day_paid_extras"], extras(0, 0, 1, 1, 1));
    assert!(writer.get("day").is_none() && writer.get("month").is_none());
    assert!(receive(&receiver, PEER, &configured, NOW + 1));
    assert!(status(&receiver, NOW)["alfonso"].get("writer").is_none());
    limits(&receiver, settings.clone());
    assert_eq!(
        status(&receiver, NOW)["alfonso"]["writer"]["day"]["paid_extras"],
        extras(0, 0, 1, 1, 1)
    );

    billed(&source, "older-confirmed", NOW - DAY, 4_000_000, GOOD);
    billed(
        &source,
        "older-estimated",
        NOW - DAY + HOUR,
        3_000_000,
        ESTIMATED,
    );
    source.reconcile_budget_at(NOW, zone("UTC"));
    let complete = sent(&source, NOW + 1);
    let record: Value = serde_json::from_slice(&complete).unwrap();
    let day = extras(0, 0, 1, 1, 1);
    let month = extras(7_000_000, 3_000_000, 3, 2, 1);
    assert_eq!(
        row(&record, "alfonso", Some("writer")).unwrap(),
        &json!({
            "scope":"alfonso", "id":"writer",
            "month":{"priced_nanos":7_000_000,"held_nanos":0,"estimated_nanos":0},
            "day_paid_extras":day,"month_paid_extras":month,
        })
    );
    assert!(receive(&receiver, PEER, &complete, NOW + 1));
    assert!(receive(&receiver, PEER, &complete, NOW + 1));
    receiver.save_fleet_totals(NOW + 1).unwrap();
    let persisted = receiver
        .with_conn(|conn| load_records(conn).map_err(|error| error.to_string()))
        .unwrap();
    assert_eq!(persisted.len(), 1);
    assert_eq!(persisted[0].record.as_bytes(), complete);
    drop(receiver);

    let receiver = leased_test_state(&receiver_path);
    limits(&receiver, settings);
    identify(&receiver, OWN, NOW + 1);
    let check = |at, key: &str| {
        let body = status(&receiver, at);
        let writer = &body["alfonso"]["writer"];
        assert_eq!(writer["day"]["paid_extras"], day);
        assert_eq!(writer["month"]["paid_extras"], month);
        assert_eq!(writer["day"]["by_computer"][key]["paid_extras"], day);
        assert_eq!(writer["month"]["by_computer"][key]["paid_extras"], month);
    };
    check(NOW + 1, PEER);
    identify(&source, NEW_KEY, NOW + 2);
    let moved = sent(&source, NOW + 2);
    assert!(receive(&receiver, NEW_KEY, &moved, NOW + 2));
    check(NOW + 2, NEW_KEY);
    assert!(
        status(&receiver, NOW + 2)["overall"]["month"]["by_computer"]
            .get(PEER)
            .is_none()
    );

    let next_day = status(&receiver, NOW + DAY);
    let writer = &next_day["alfonso"]["writer"];
    assert!(writer["day"].get("paid_extras").is_none());
    assert!(writer["day"]["by_computer"].get(NEW_KEY).is_none());
    assert_eq!(writer["month"]["paid_extras"], month);
    let next_month = status(&receiver, NOW + 31 * DAY);
    assert!(next_month["alfonso"]["writer"]["month"]
        .get("paid_extras")
        .is_none());
}

#[test]
fn budget_fleet_paid_extras_drop_together_when_full_and_stay_dropped_after_restart() {
    let source = test_state();
    limits(&source, json!({"alfonso":{"writer":{"month_usd":9}}}));
    billed(&source, "billed", NOW, 3 * USD, ESTIMATED);
    identify(&source, PEER, NOW);
    let receiver_path = tempfile::tempdir().unwrap();
    let receiver = leased_test_state(&receiver_path);
    identify(&receiver, OWN, NOW);
    let expected = extras(3 * USD, 3 * USD, 1, 1, 0);
    assert!(receive(&receiver, PEER, &sent(&source, NOW), NOW));
    assert_eq!(
        status(&receiver, NOW)["overall"]["day"]["paid_extras"],
        expected
    );
    receiver.save_fleet_totals(NOW).unwrap();

    let normal = {
        let mut published = source.0.budget.published.write().unwrap();
        let normal = published.totals.clone();
        let totals = Arc::make_mut(published.totals.as_mut().unwrap());
        for number in 0..1000 {
            totals.scopes.insert(
                Scope::Project(format!("project-{number:04}-{}", "x".repeat(40))),
                PricedSpend {
                    day_nanos: 0,
                    month_nanos: i128::from(1000 - number) * i128::from(USD),
                },
            );
        }
        normal
    };
    let current = sent(&source, NOW + 1);
    assert!(current.len() > 62 * 1024 && current.len() < 64 * 1024);
    let local_extras = {
        let mut published = source.0.budget.published.write().unwrap();
        std::mem::take(&mut published.paid_extras)
    };
    assert_eq!(current, sent(&source, NOW + 1));
    {
        let mut published = source.0.budget.published.write().unwrap();
        published.paid_extras = local_extras;
        published.totals = normal;
    }
    assert!(receive(&receiver, PEER, &current, NOW + 1));
    let without = status(&receiver, NOW + 1);
    assert_eq!(without["overall"]["day"]["priced_nanos"], 3 * USD);
    assert!(without["overall"]["day"].get("paid_extras").is_none());
    assert!(without["overall"]["day"]["by_computer"][PEER]
        .get("paid_extras")
        .is_none());
    receiver.save_fleet_totals(NOW + 1).unwrap();
    drop(receiver);

    let receiver = leased_test_state(&receiver_path);
    identify(&receiver, OWN, NOW + 1);
    let restored = status(&receiver, NOW + 1);
    assert_eq!(restored["overall"], without["overall"]);
    assert!(receive(&receiver, PEER, &sent(&source, NOW + 2), NOW + 2));
    assert_eq!(
        status(&receiver, NOW + 2)["overall"]["day"]["paid_extras"],
        expected
    );
}

fn peer_body(at: i64, scopes: Vec<Value>) -> Value {
    let periods = BudgetPeriods::at(at, zone("UTC").zone()).unwrap();
    json!({"v":1,"computer":PEER,"written_at_ms":at,"time_zone":"UTC",
        "day_start_ms":periods.day.start_ms,"month_start_ms":periods.month.start_ms,
        "limits_fingerprint":"a".repeat(64),"scopes":scopes})
}

fn ordinary_amount(priced: i64, held: i64) -> Value {
    json!({"priced_nanos":priced,"held_nanos":held,"estimated_nanos":0})
}

#[test]
fn budget_fleet_paid_extras_discard_invalid_members_without_changing_sync_or_admission() {
    let mut invalid = vec![Value::Null, json!([0, 0, 1, 0, 0]), json!("0")];
    let mut missing = extras(0, 0, 1, 0, 0);
    missing.as_object_mut().unwrap().remove("unpriced_calls");
    invalid.push(missing);
    for (field, value) in [
        ("calls", json!(0)),
        ("calls", json!("1")),
        ("nanos", json!(-1)),
        ("nanos", json!(MAX_NANOS + 1)),
        ("estimated_nanos", json!(-1)),
        ("estimated_nanos", json!(1)),
        ("estimated_calls", json!(2)),
        ("unpriced_calls", json!(2)),
    ] {
        let mut extra = extras(0, 0, 1, 0, 0);
        extra[field] = value;
        invalid.push(extra);
    }
    invalid.push(extras(1, 1, 1, 0, 0));
    let mut accepted = extras(6 * USD, 3 * USD, 1, 1, 1);
    accepted["future_member"] = json!({"extra":true});

    for mode in ["stop", "keep_going"] {
        let prepare = |state: &SharedState| {
            limits(
                state,
                json!({"overall":{"day_usd":10},"at_limit":"refuse","when_unreachable":mode,
                                 "project":{"fixture-project":{"month_usd":10}}}),
            );
            identify(state, OWN, NOW);
        };
        let sync = |state: &SharedState| {
            state.note_fleet_totals_published(NOW, NOW, None);
            state.note_fleet_totals_read(NOW);
        };
        let path = tempfile::tempdir().unwrap();
        let state = leased_test_state(&path);
        prepare(&state);
        let mut body = peer_body(
            NOW,
            vec![
                json!({"scope":"overall", "day":ordinary_amount(5 * USD, 2 * USD)}),
                json!({"scope":"project", "id":"fixture-project"}),
            ],
        );
        let receive_at = |state: &SharedState, body: &Value, ordinal: usize| {
            assert!(receive(
                state,
                PEER,
                &serde_json::to_vec(body).unwrap(),
                NOW + i64::try_from(ordinal).unwrap()
            ));
        };
        receive_at(&state, &body, 0);
        let verdict = |state: &SharedState| {
            read(
                state,
                OP_VERDICT,
                json!({"request_id":"crossing","kind":"model","est_cost_nanos":4 * USD}),
                NOW,
            )
        };
        let unreachable = verdict(&state);
        assert_eq!(unreachable["decision"], "refuse");
        sync(&state);
        let expected = verdict(&state);
        assert_eq!(expected["limit"]["spent_nanos"], 7 * USD);
        assert_ne!(expected["limit"]["reason"], "totals_unsynced");
        state.flush_budget_mirror().unwrap();
        let clean = ordinary(status(&state, NOW));
        assert_eq!(clean["overall"]["day"]["held_nanos"], 2 * USD);
        assert_eq!(clean["synced_at_ms"], NOW);

        body["scopes"][0]["month_paid_extras"] = accepted.clone();
        let (_listening, problems) = crate::test_support::listen_to_problems();
        for (i, extra) in invalid.iter().enumerate() {
            body["scopes"][0]["day_paid_extras"] = extra.clone();
            body["scopes"][1]["month_paid_extras"] = extra.clone();
            receive_at(&state, &body, i + 1);
            receive_at(&state, &body, i + 1);
            let fault = status(&state, NOW);
            assert!(
                fault["overall"]["day"].get("paid_extras").is_none(),
                "{extra}"
            );
            assert!(fault["project"]["fixture-project"]["month"]
                .get("paid_extras")
                .is_none());
            assert_eq!(
                fault["overall"]["month"]["paid_extras"],
                extras(6 * USD, 3 * USD, 1, 1, 1)
            );
            assert_eq!(ordinary(fault), clean);
            assert_eq!(verdict(&state), expected);
            assert!(!state.fleet_record_unreadable(NOW));
        }
        state.save_fleet_totals(NOW).unwrap();
        drop(state);

        let state = leased_test_state(&path);
        prepare(&state);
        assert_eq!(verdict(&state), unreachable);
        let restored = status(&state, NOW);
        assert!(restored["overall"]["day"].get("paid_extras").is_none());
        assert_eq!(
            restored["overall"]["month"]["paid_extras"],
            extras(6 * USD, 3 * USD, 1, 1, 1)
        );
        receive_at(&state, &body, invalid.len());
        sync(&state);
        assert_eq!(verdict(&state), expected);
        assert_eq!(ordinary(status(&state, NOW)), clean);
        assert_eq!(
            problems
                .lock()
                .unwrap()
                .iter()
                .filter(|line| line.contains("Ignored invalid paid extras"))
                .count(),
            invalid.len()
        );

        body["scopes"][0]["day_paid_extras"] = extras(0, 0, 1, 1, 1);
        body["scopes"][1]
            .as_object_mut()
            .unwrap()
            .remove("month_paid_extras");
        receive_at(&state, &body, invalid.len() + 1);
        let recovered = status(&state, NOW);
        assert_eq!(
            recovered["overall"]["day"]["paid_extras"],
            extras(0, 0, 1, 1, 1)
        );
        assert_eq!(ordinary(recovered), clean);
        assert_eq!(verdict(&state), expected);
    }
}

#[test]
fn budget_fleet_paid_extras_omit_overflow_per_scope_and_period_without_capping() {
    let state = test_state();
    one_dollar_allowance(&state, NOW - DAY);
    let cap = i64::try_from(MAX_NANOS).unwrap();
    let previous = billed(&state, "previous", NOW - DAY, cap - USD - 1, GOOD);
    billed(&state, "today", NOW, 1, GOOD);
    identify(&state, OWN, NOW);
    let remote = extras(2 * USD, USD, 2, 1, 0);
    let body = peer_body(
        NOW,
        vec![json!({"scope":"overall", "month":ordinary_amount(USD, 0),
        "month_paid_extras":remote})],
    );
    assert!(receive(
        &state,
        PEER,
        &serde_json::to_vec(&body).unwrap(),
        NOW
    ));
    let (_listening, problems) = crate::test_support::listen_to_problems();
    for _ in 0..2 {
        let answer = status(&state, NOW);
        let month = &answer["overall"]["month"];
        assert!(month.get("paid_extras").is_none());
        assert_eq!(
            month["by_computer"][OWN]["paid_extras"],
            extras(cap - USD, 0, 2, 0, 0)
        );
        assert_eq!(month["by_computer"][PEER]["paid_extras"], remote);
        assert_eq!(
            answer["overall"]["day"]["paid_extras"],
            extras(1, 0, 1, 0, 0)
        );
        assert_eq!(
            answer["alfonso"]["writer"]["month"]["paid_extras"],
            extras(cap - USD, 0, 2, 0, 0)
        );
    }
    let published: Value = serde_json::from_slice(&sent(&state, NOW)).unwrap();
    assert_eq!(
        row(&published, "overall", None).unwrap()["month_paid_extras"],
        extras(cap - USD, 0, 2, 0, 0)
    );
    assert_eq!(
        problems
            .lock()
            .unwrap()
            .iter()
            .filter(|line| line.contains("Fleet paid extras exceed"))
            .count(),
        1
    );

    // The full recorded amount is now too large, but allowance-net spend still fits.
    head(&state, &previous, "input", Some(("USD", cap, GOOD)));
    state.reconcile_budget_at(NOW, zone("UTC"));
    let answer = status(&state, NOW);
    let month = &answer["overall"]["month"];
    assert!(month.get("paid_extras").is_none());
    assert!(month["by_computer"][OWN].get("paid_extras").is_none());
    assert_eq!(month["by_computer"][PEER]["paid_extras"], remote);
    let published: Value = serde_json::from_slice(&sent(&state, NOW)).unwrap();
    let overall = row(&published, "overall", None).unwrap();
    assert!(overall.get("month_paid_extras").is_none());
    assert_eq!(overall["month"]["priced_nanos"], cap - USD + 1);
    assert_eq!(overall["day_paid_extras"], extras(1, 0, 1, 0, 0));
}

#[test]
fn budget_fleet_paid_extras_bad_local_evidence_hides_only_own_breakdown() {
    let state = test_state();
    let bad = billed(&state, "event", NOW, USD, GOOD);
    identify(&state, OWN, NOW);
    let peer = extras(2 * USD, USD, 2, 1, 1);
    let remote = peer_body(
        NOW,
        vec![json!({"scope":"overall","day":ordinary_amount(USD, 0),
        "month":ordinary_amount(USD, 0),"day_paid_extras":peer,"month_paid_extras":peer})],
    );
    assert!(receive(
        &state,
        PEER,
        &serde_json::to_vec(&remote).unwrap(),
        NOW
    ));
    let before = status(&state, NOW);
    assert_eq!(
        before["overall"]["day"]["paid_extras"],
        extras(3 * USD, USD, 3, 1, 1)
    );
    let before_bytes = sent(&state, NOW);
    let before_sent: Value = serde_json::from_slice(&before_bytes).unwrap();
    assert_eq!(
        before_sent["scopes"][0]["day_paid_extras"],
        extras(USD, 0, 1, 0, 0)
    );

    head(&state, &bad, "input", Some(("USD", USD, "{}")));
    state.reconcile_budget_at(NOW, zone("UTC"));
    let fault = status(&state, NOW);
    assert_eq!(ordinary(fault.clone()), ordinary(before.clone()));
    for period in ["day", "month"] {
        assert_eq!(fault["overall"][period]["paid_extras"], peer);
        assert!(fault["overall"][period]["by_computer"][OWN]
            .get("paid_extras")
            .is_none());
    }
    let text = sent(&state, NOW);
    assert!(!std::str::from_utf8(&text).unwrap().contains("paid_extras"));
    let fault_sent: Value = serde_json::from_slice(&text).unwrap();
    for period in ["day", "month"] {
        assert_eq!(
            fault_sent["scopes"][0][period],
            before_sent["scopes"][0][period]
        );
    }

    head(&state, &bad, "input", Some(("USD", USD, GOOD)));
    state.reconcile_budget_at(NOW, zone("UTC"));
    assert_eq!(status(&state, NOW)["overall"], before["overall"]);
    assert_eq!(sent(&state, NOW), before_bytes);
}
