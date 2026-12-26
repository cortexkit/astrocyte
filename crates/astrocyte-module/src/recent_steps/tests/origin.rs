use super::*;
use crate::ops::{dispatch, OP_CACHE_SESSIONS, OP_CACHE_STEPS};
use serde_json::json;

#[test]
fn mixed_origin_cache_pages_use_only_the_managed_window_in_memory() {
    let state = ready_state();
    let now = crate::state::now_ms();
    state.set_recent_steps_now_for_test(now);
    let outside = |session, index, at| EventRecordRequest {
        runner: None,
        ..request(session, index, at, 500, None)
    };
    let project = |session, index, at| EventRecordRequest {
        project_root: Some("/managed".into()),
        ..request(session, index, at, 20, Some("stop"))
    };
    let managed_query = query("shared", 2);
    let outside_query = StepsQuery {
        origin: StepOrigin::Unmanaged,
        ..managed_query.clone()
    };
    let managed = json!({"harness":"pi","session":"shared","limit":2});
    let unmanaged = json!({"harness":"pi","session":"shared","limit":2,"origin":"unmanaged"});
    record(
        &state,
        &[
            outside("shared", 0, now - 60),
            project("shared", 1, now - 50),
            outside("shared", 2, now - 40),
            project("shared", 3, now - 30),
        ],
    );
    // The first commit loads the whole window. A later one takes the
    // incremental path, which must keep the same steps out of memory.
    assert!(state.recent_steps_answer(&managed_query).is_some());
    record(
        &state,
        &[
            outside("shared", 4, now - 20),
            outside("other", 0, now - 10),
            EventRecordRequest {
                occurred_at_ms: None,
                ..outside("shared", 5, now)
            },
        ],
    );
    for rebuild in [false, true] {
        if rebuild {
            state.rebuild_recent_steps();
        }
        state.with_recent_steps_for_test(|memory| {
            assert_eq!(memory.kept("pi", "shared"), Some(2));
            assert_eq!(memory.kept("pi", "other"), None);
        });
        assert!(state.recent_steps_answer(&managed_query).is_some());
        assert!(state.recent_steps_answer(&outside_query).is_none());
        let m = dispatch(&state, OP_CACHE_STEPS, managed.clone()).unwrap();
        let u = dispatch(&state, OP_CACHE_STEPS, unmanaged.clone()).unwrap();
        assert_eq!(m, json!(from_store(&state, &managed_query)));
        assert_eq!(u, json!(from_store(&state, &outside_query)));
        assert_eq!(m["steps"][0]["step_ref"], "shared:1");
        assert_eq!(m["steps"][1]["step_ref"], "shared:3");
        assert_eq!(m["earlier_steps"], false);
        assert_eq!(m["undated_steps"], 0);
        assert_eq!(u["steps"][0]["step_ref"], "shared:2");
        assert_eq!(u["steps"][1]["step_ref"], "shared:4");
        assert_eq!(u["earlier_steps"], true);
        assert_eq!(u["undated_steps"], 1);

        let mut after = managed.clone();
        after["after_cursor"] = m["steps"][0]["cursor"].clone();
        let query = StepsQuery {
            after_cursor: after["after_cursor"].as_i64(),
            ..managed_query.clone()
        };
        assert!(state.recent_steps_answer(&query).is_some());
        let got = dispatch(&state, OP_CACHE_STEPS, after).unwrap();
        assert_eq!(got, json!(from_store(&state, &query)));
        assert_eq!(got["steps"], json!([m["steps"][1]]));

        let mut before = unmanaged.clone();
        before["before_cursor"] = u["steps"][0]["cursor"].clone();
        let earlier = dispatch(&state, OP_CACHE_STEPS, before.clone()).unwrap();
        assert_eq!(earlier["steps"][0]["step_ref"], "shared:0");
        before["before_cursor"] = m["steps"][0]["cursor"].clone();
        assert_eq!(
            dispatch(&state, OP_CACHE_STEPS, before).unwrap_err().0,
            "invalid_request"
        );
    }
    let mut explicit = managed.clone();
    explicit["origin"] = json!("cortexkit");
    assert_eq!(
        dispatch(&state, OP_CACHE_STEPS, managed).unwrap(),
        dispatch(&state, OP_CACHE_STEPS, explicit).unwrap()
    );

    let mut list = json!({"harness":"pi","since_ms":now-120,"limit":1});
    let managed = dispatch(&state, OP_CACHE_SESSIONS, list.clone()).unwrap();
    assert_eq!(managed["sessions"].as_array().unwrap().len(), 1);
    assert_eq!(managed["sessions"][0]["session"], "shared");
    assert_eq!(managed["sessions"][0]["project_root"], "/managed");
    assert_eq!(managed["sessions"][0]["last_activity_ms"], now - 30);
    list["origin"] = json!("unmanaged");
    let unmanaged = dispatch(&state, OP_CACHE_SESSIONS, list).unwrap();
    assert_eq!(unmanaged["sessions"].as_array().unwrap().len(), 1);
    assert_eq!(unmanaged["sessions"][0]["session"], "other");
    assert_eq!(unmanaged["sessions"][0]["last_activity_ms"], now - 10);
}

#[test]
fn invalid_cache_origin_is_malformed_at_both_handlers() {
    let state = ready_state();
    for origin in [
        json!(null),
        json!(false),
        json!(""),
        json!("managed"),
        json!("Cortexkit"),
        json!("all"),
    ] {
        for (op, params) in [
            (OP_CACHE_SESSIONS, json!({"origin":origin})),
            (
                OP_CACHE_STEPS,
                json!({"harness":"pi","session":"shared","origin":origin}),
            ),
        ] {
            let (code, message) = dispatch(&state, op, params).unwrap_err();
            assert_eq!(code, "malformed", "{op}, {origin}");
            assert!(message.contains("cache"), "{message}");
        }
    }
}
