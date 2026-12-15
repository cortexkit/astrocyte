use super::{
    check::Vectors,
    v2::{broca_key, fixture, save},
    v2_3::{self, broca_start, detail, linked_call, locator, record_attempts, turn_end, turn_key},
};
use serde_json::json;

fn summary_chat(vectors: &mut Vectors) {
    let state = fixture();
    let turn = "turn-opencode2-summary";
    let chat = "ses_000000000000000000000010:mc-summary:12-48:dec_sample:turn-one";
    let host = "ses_000000000000000000000011";
    let start = "msg_000000000000000000000010";
    let first_reply = "msg_000000000000000000000011";
    turn_end(
        &state,
        "opencode2",
        turn,
        "completed",
        json!({"session":chat,"start_message":start,"first_reply":first_reply}),
    );
    linked_call(&state, "opencode", host, turn, Some(first_reply));

    let reply = detail(&state, turn_key(turn));
    assert_eq!(
        locator(&reply),
        &json!({
            "runner":"thalamus","session_ref":"bind-opencode2","run_id":format!("{turn}:host-run"),
            "host_harness":"opencode","host_session":host,"chat":{"harness":"opencode2","session":chat},
            "start_mid":start,"first_reply_mid":first_reply,
        })
    );
    let items = reply["result"]["items"].as_array().unwrap();
    assert_eq!(items.len(), 1);
    assert_eq!(items[0]["step_ref"], first_reply);
    assert_eq!(items[0]["reply_mid"], first_reply);
    save(vectors, "detail-opencode2-summary-chat.json", &reply);
}

fn failed_turns(vectors: &mut Vectors) {
    for (case, session, start) in [
        ("no-mids", "ses_000000000000000000000020", None),
        (
            "start-only",
            "ses_000000000000000000000021",
            Some("msg_000000000000000000000021"),
        ),
    ] {
        let state = fixture();
        let turn = format!("turn-failed-{case}");
        let mut body = json!({"session":session,"error_class":"unknown"});
        let mut expected = json!({
            "runner":"thalamus","session_ref":"bind-opencode2",
            "chat":{"harness":"opencode2","session":session},
        });
        if let Some(mid) = start {
            body["start_message"] = json!(mid);
            expected["start_mid"] = json!(mid);
        }
        turn_end(&state, "opencode2", &turn, "failed", body);

        let reply = detail(&state, turn_key(&turn));
        assert_eq!(reply["result"]["row"]["status"], "failed");
        assert_eq!(locator(&reply), &expected);
        assert_eq!(reply["result"]["items"], json!([]));
        save(
            vectors,
            &format!("detail-thalamus-failed-{case}.json"),
            &reply,
        );
    }
}

fn model_runner_start_only(vectors: &mut Vectors) {
    let state = fixture();
    let run = "run_000000000000000000000030";
    let chat = "sample-start-only-chat";
    let start = "mid_000000000000000000000030";
    broca_start(
        &state,
        run,
        None,
        "start-only:started",
        json!({"session":chat,"start_mid":start}),
    );
    record_attempts(&state, run, chat, &[(1, 1, 1, 91, None)]);

    let reply = detail(&state, broca_key(run));
    assert_eq!(
        locator(&reply),
        &json!({
            "runner":"broca","run_id":run,"session_ref":"broca-sample-bind",
            "session":chat,"chat":{"harness":"broca","session":chat},"start_mid":start,
        })
    );
    let items = reply["result"]["items"].as_array().unwrap();
    assert_eq!(items.len(), 1);
    assert!(items[0].get("reply_mid").is_none());
    save(vectors, "detail-model-runner-start-only.json", &reply);
}

fn model_runner_first_row_no_reply(vectors: &mut Vectors) {
    let state = fixture();
    let run = "run_000000000000000000000040";
    let chat = "sample-retried-chat";
    let start = "mid_000000000000000000000040";
    let first_reply = "mid_000000000000000000000041";
    broca_start(
        &state,
        run,
        None,
        "retried:started",
        json!({"session":chat,"start_mid":start}),
    );
    record_attempts(
        &state,
        run,
        chat,
        &[(1, 1, 1, 91, None), (2, 1, 2, 95, Some(first_reply))],
    );

    let reply = detail(&state, broca_key(run));
    assert_eq!(locator(&reply)["first_reply_mid"], first_reply);
    let items = reply["result"]["items"].as_array().unwrap();
    assert_eq!(items.len(), 2);
    assert_eq!(items[0]["step_ref"], format!("model_attempt:{:064x}:0", 1));
    assert!(items[0].get("reply_mid").is_none());
    assert_eq!(items[1]["step_ref"], format!("model_attempt:{:064x}:0", 2));
    assert_eq!(items[1]["reply_mid"], first_reply);
    save(
        vectors,
        "detail-model-runner-first-row-no-reply.json",
        &reply,
    );
}

#[test]
fn runs_v2_vectors_v2_4_match_real_dispatch_and_sha256sums() {
    let mut vectors = Vectors::new("usage-runs-v2.4");
    v2_3::record_cases(&mut vectors);
    summary_chat(&mut vectors);
    failed_turns(&mut vectors);
    model_runner_start_only(&mut vectors);
    model_runner_first_row_no_reply(&mut vectors);
    vectors.finish();
}
