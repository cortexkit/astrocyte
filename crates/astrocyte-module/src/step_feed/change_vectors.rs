//! A chart reload can finish while older changes are still on the way. These
//! examples use the actual handler, including its cursor expiry detail.

use super::*;
use crate::ops::{dispatch, OP_STEPS_READ, OP_STEPS_SUMMARY};
use crate::state::test_state;

const NOW: i64 = 4_000_000_000_000;

fn append(
    state: &SharedState,
    session: &str,
    reference: &str,
    prompt: u64,
    at: i64,
    outside: bool,
) {
    let source = if outside { "file" } else { "runner" };
    let row = json!({
        "harness":"pi", "session":session,"step_ref":reference,"occurred_at_ms":at,
        "prompt":prompt,"model":"example","provider":"demo","source":source,
        "verdict":"unknown","account_ref":"not in a change","output":7
    });
    state
        .with_conn(|db| {
            db.execute(
                "INSERT INTO step_feed(harness,step_ref,source,session,committed_at_ms,row_json)
                    VALUES('pi',?1,?2,?3,?4,?5)",
                rusqlite::params![reference, source, session, NOW, row.to_string()],
            )
            .unwrap();
            if outside {
                db.execute(
                    "INSERT INTO unmanaged_feed_step VALUES(?1)",
                    [feed::through(db).unwrap()],
                )
                .unwrap();
            }
            Ok(())
        })
        .unwrap();
}

#[test]
fn step_changes_snapshot_and_bounded_catch_up_are_the_served_bytes() {
    let state = test_state();
    state.step_feed().set_now_for_test(NOW);
    let mut cases = Vec::new();
    let mut ask = |method, params: Value| {
        let result = dispatch(&state, method, params.clone()).unwrap();
        let reply = json!({"result":result});
        if method == OP_STEPS_READ {
            let HandlerOutcome::Response(body) = read_outcome(&state, params.clone()) else {
                panic!("refused {params}")
            };
            assert_eq!(body, serde_json::to_vec(&reply).unwrap());
        }
        cases.push(json!({"request":{"method":method,"params":params},"reply":reply}));
        result
    };
    append(&state, "before", "shared", 10, NOW - 4, false);
    let old = ask(OP_STEPS_SUMMARY, json!({"sessions":["before","after"]}));
    assert_eq!(old["through"], "c1");
    append(&state, "after", "shared", 20, NOW - 3, false);
    let moved = ask(OP_STEPS_READ, json!({"view":"changes","after":"c1"}));
    assert_eq!(
        moved,
        json!({"through":"c2","next":null,"refresh":["before"],
        "as_of_ms":NOW,"newest_ms":NOW-3,"newest_valid_until_ms":NOW+feed::FEED_WINDOW_MS+1,
        "rows":[{"session":"after","harness":"pi","step_ref":"shared","source":"runner","order":1,
            "committed_at_ms":NOW,"occurred_at_ms":NOW-3,"prompt":20,"provider":"demo","model":"example","verdict":"unknown"}]})
    );

    append(&state, "after", "zero", 0, NOW - 2, false);
    append(&state, "private", "shared", 100, NOW + 88, true);
    let refresh = ask(OP_STEPS_SUMMARY, json!({"sessions":["before"]}));
    assert_eq!(refresh["through"], "c4");
    assert_eq!(refresh["newest_ms"], NOW - 2);
    assert_eq!(
        refresh["sessions"],
        json!([{"session":"before","steps":[]}])
    );
    append(&state, "before", "later", 30, NOW - 1, false);
    let first = ask(
        OP_STEPS_READ,
        json!({"view":"changes","after":"c2","until":"c4","limit":1}),
    );
    assert_eq!(first["through"], "c4");
    assert_eq!(first["next"], "c3");
    assert_eq!(first["rows"][0]["prompt"], 0);
    assert!(first.get("newest_ms").is_none());
    assert!(first.get("newest_valid_until_ms").is_none());
    let last = ask(
        OP_STEPS_READ,
        json!({"view":"changes","after":"c3","until":"c4","limit":1}),
    );
    assert_eq!(
        last,
        json!({"through":"c4","next":null,"refresh":["after"],"rows":[],"as_of_ms":NOW})
    );
    let latest = ask(OP_STEPS_READ, json!({"view":"changes","after":"c4"}));
    assert_eq!(latest["through"], "c5");
    assert_eq!(latest["newest_ms"], NOW - 1);
    assert_eq!(latest["rows"][0]["step_ref"], "later");
    let quiet = ask(OP_STEPS_READ, json!({"view":"changes","after":"c5"}));
    assert_eq!(quiet["rows"], json!([]));
    assert_eq!(quiet["through"], "c5");
    assert_eq!(quiet["newest_ms"], NOW - 1);
    let HandlerOutcome::ErrorWithDetail { code, detail, .. } =
        read_outcome(&state, json!({"view":"changes","after":"c6"}))
    else {
        panic!("future cursor accepted")
    };
    assert_eq!(code, "cursor_expired");
    assert_eq!(detail, json!({"through":"c5"}));

    let text = serde_json::to_string_pretty(&cases).unwrap() + "\n";
    assert!(!text.contains("private"));
    assert!(!text.contains("account_ref"));
    let file = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("test-vectors/usage-steps-summary-v1/changes.json");
    if std::env::var_os("ASTROCYTE_REGENERATE_STEP_SUMMARY").is_some() {
        std::fs::write(&file, &text).unwrap();
    }
    assert_eq!(std::fs::read_to_string(file).unwrap(), text);
}
