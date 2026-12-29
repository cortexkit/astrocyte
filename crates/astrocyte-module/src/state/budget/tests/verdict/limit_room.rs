//! What a caller can learn from `spend.limits.status` after a limit has refused
//! its run: whether that limit still holds, or has more room than it had then.

use super::*;
use crate::ops::OP_LIMITS_STATUS;

const SET: &str = "spend-limit-room-v1";
const KEY: &str = "apikey:example";
const AGENT: &str = "example-agent";
const DOLLAR: u64 = 1_000_000_000;

fn asked(mut params: Value) -> Value {
    params["credential_id"] = json!(KEY);
    params["agent_id"] = json!(AGENT);
    params
}

/// A limit of $10, a run that has reserved $9 of it, and one for $3 that no
/// longer fits.
fn refused(settings: Value) -> (SharedState, String, Value) {
    let state = test_state();
    limits(&state, settings);
    state.reconcile_budget_at(NOW, zone("UTC"));
    let first = verdict(&state, asked(request("first-run", 9)), NOW);
    let refusal = verdict(&state, asked(request("second-run", 3)), NOW + 1);
    assert_eq!(refusal["decision"], "refuse");
    (state, hold(&first).to_owned(), refusal["limit"].clone())
}

fn month_of_key(dollars: u64) -> Value {
    json!({"sign_in":{KEY:{"month_usd":dollars}}})
}

/// The limit in the status that a refusal names, or null when none is set.
fn period(status: &Value, limit: &Value) -> Value {
    let period = limit["period"].as_str().unwrap();
    match limit["scope"].as_str().unwrap() {
        "overall" => status["overall"][period].clone(),
        scope => {
            let row = &status[scope][limit["id"].as_str().unwrap()][period];
            if row.is_null() && scope == "alfonso" {
                json!({"limit_nanos": status["alfonso_default"][format!("{period}_nanos")]})
            } else {
                row.clone()
            }
        }
    }
}

/// The rule that the README gives to callers.
fn still_holds(status: &Value, refused: &Value) -> bool {
    let now = period(status, refused);
    let number = |of: &Value, name: &str| of[name].as_u64().unwrap_or_default();
    let Some(limit) = now["limit_nanos"].as_u64() else {
        return false;
    };
    if number(&now, "resets_at_ms") > number(refused, "resets_at_ms") {
        return false;
    }
    let counted: u64 = ["priced_nanos", "held_nanos", "estimated_nanos"]
        .iter()
        .map(|part| number(&now, part))
        .sum();
    let before = number(refused, "limit_nanos").saturating_sub(number(refused, "spent_nanos"));
    limit.saturating_sub(counted) <= before
}

#[test]
fn budget_limit_room_after_a_refusal_matches_the_recorded_replies() {
    let mut files = Vec::new();
    let mut record = |name: &str, state: &SharedState, limit: &Value, now: i64, holds: bool| {
        state.reset_budget_watch_clock_for_test();
        let status = dispatch_with_clock(state, OP_LIMITS_STATUS, json!({}), || now).unwrap();
        assert_eq!(still_holds(&status, limit), holds, "{name}: {status}");
        let sample = json!({
            "refused_by": limit,
            "now_ms": now,
            "request": {"method": OP_LIMITS_STATUS, "params": {}},
            "reply": {"result": status},
            "limit_still_holds": holds,
        });
        let mut bytes = serde_json::to_vec_pretty(&sample).unwrap();
        bytes.push(b'\n');
        files.push((format!("{name}.json"), bytes));
        period(&status, limit)
    };

    let (state, _, limit) = refused(month_of_key(10));
    assert_eq!(
        (&limit["scope"], &limit["id"]),
        (&json!("sign_in"), &json!(KEY))
    );
    let row = record("key-month-full", &state, &limit, NOW + 2, true);
    assert_eq!(row["held_nanos"], limit["spent_nanos"]);
    limits(&state, month_of_key(20));
    state.reconcile_budget_at(NOW + 3, zone("UTC"));
    record("key-month-raised", &state, &limit, NOW + 4, false);
    limits(&state, json!({}));
    state.reconcile_budget_at(NOW + 5, zone("UTC"));
    record("key-month-removed", &state, &limit, NOW + 6, false);

    let (state, first, limit) = refused(month_of_key(10));
    assert!(state.budget_release(&first, NOW + 2));
    // Until its bill can no longer be expected, a released hold still counts.
    let waited = NOW + 2 + 120_000;
    record("key-month-just-released", &state, &limit, waited - 1, true);
    let row = record("key-month-room-again", &state, &limit, waited, false);
    assert_eq!(
        (&row["reached"], &row["held_nanos"]),
        (&json!(true), &json!(0))
    );

    let default_day = |dollars: u64| json!({"alfonso_default":{"day_usd":dollars}});
    let (state, _, limit) = refused(default_day(10));
    assert_eq!(
        (&limit["scope"], &limit["id"]),
        (&json!("alfonso"), &json!(AGENT))
    );
    record("fonso-default-day-full", &state, &limit, NOW + 2, true);
    let next_day = i64::try_from(limit["resets_at_ms"].as_u64().unwrap()).unwrap();
    state.reconcile_budget_at(next_day, zone("UTC"));
    record("fonso-default-next-day", &state, &limit, next_day, false);

    let (state, _, limit) = refused(json!({"overall":{"day_usd":10}}));
    assert_eq!(limit.get("id"), None);
    let row = record("overall-day-full", &state, &limit, NOW + 2, true);
    assert_eq!(row["held_nanos"].as_u64(), Some(9 * DOLLAR));

    let dir = sample_dir(SET);
    let sums: String = files
        .iter()
        .map(|(name, bytes)| format!("{:x}  {name}\n", Sha256::digest(bytes)))
        .collect();
    files.push(("SHA256SUMS".into(), sums.into_bytes()));
    if std::env::var_os("ASTROCYTE_WRITE_LIMIT_ROOM_VECTORS").is_some() {
        std::fs::create_dir_all(&dir).unwrap();
        for (name, bytes) in &files {
            std::fs::write(dir.join(name), bytes).unwrap();
        }
    }
    for (name, bytes) in &files {
        assert_eq!(&std::fs::read(dir.join(name)).unwrap(), bytes, "{name}");
    }
}
