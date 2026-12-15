use super::{
    check::Vectors,
    v2::{broca_key, commit_facts, fixture, key, read, save, NOW},
};
use crate::{
    ops,
    refresher::{broca_source, drain_once},
    state::SharedState,
};
use astrocyte_core::{
    execution,
    ingest::{self, DeliveryPath, EventRecordRequest},
    run_event::{record_run_event, Kind, RunEvent, Runner},
};
use rusqlite::params;
use serde_json::{json, Value};

const HEAD_RUN: &str = "run_000000000000000000000001";
const HEAD_HEADER: &str = "sample-head-header";
const PI_SESSION: &str = "sample-pi-chat";

pub(super) fn detail(state: &SharedState, key: Value) -> Value {
    let reply = read(state, ops::OP_RUNS_DETAIL, json!({"v":2,"key":key}));
    assert_eq!(reply["result"]["row"]["key"], key, "{reply}");
    reply
}

pub(super) fn locator(reply: &Value) -> &Value {
    &reply["result"]["row"]["transcript"]
}

pub(super) fn broca_start(
    state: &SharedState,
    run_id: &str,
    session: Option<&str>,
    event_key: &str,
    extra: Value,
) {
    let mut body =
        json!({"v":1,"run_id":run_id,"at_ms":80,"session_ref":"broca-sample-bind","seq":1});
    body.as_object_mut()
        .unwrap()
        .extend(extra.as_object().unwrap().clone());
    record_lifecycle(
        state,
        RunEvent {
            event_key,
            runner: Runner::Broca { run_id, session },
            kind: Kind::Started,
            session_ref: "broca-sample-bind",
            epoch: Some("1"),
            seq: Some(1),
            at_ms: 80,
            terminal: None,
            error_class: None,
            body: body.to_string().as_bytes(),
        },
    );
}

fn record_lifecycle(state: &SharedState, event: RunEvent<'_>) {
    state
        .ordered_write(|tx| {
            record_run_event(tx, &event, event.event_key, NOW).unwrap();
            execution::drain_batch(tx)?;
            Ok(((), true))
        })
        .unwrap();
}

pub(super) type SampleAttempt<'a> = (i64, u64, u64, i64, Option<&'a str>);

pub(super) fn record_attempts(
    state: &SharedState,
    run_id: &str,
    chat_session: &str,
    attempts: &[SampleAttempt<'_>],
) {
    use broca_source::tests::{add_segment, create_store, source};

    let temp = tempfile::tempdir().unwrap();
    let path = temp.path().join("run-index.db");
    create_store(&path, "sample-broca", 1);
    for &(seq, step, attempt, time, reply_mid) in attempts {
        let fact_id = format!("{seq:064x}");
        let mut body = json!({
            "kind":"model_attempt","fact_id":fact_id,"run_id":run_id,
            "session":{"harness":"broca","session":chat_session},
            "step_id":step,"attempt":attempt,"attempt_id":format!("attempt-{seq}"),
            "outcome":if reply_mid.is_some() { "complete" } else { "http_error" },
            "http_status":if reply_mid.is_some() { 200 } else { 503 },
            "provider":"sample-provider","model":"sample-model",
            "reasoning_included_in_output":true,"requested_service_tier":"standard",
            "content_received":reply_mid.is_some(), "response_bytes":80,
            "auth_selection":"sample-auth","charge_basis":"metered_api",
            "sent_at_ms":time,"recorded_at_ms":time+1,
        });
        if let Some(mid) = reply_mid {
            body["reply_mid"] = json!(mid);
            body["usage_by_model"] = json!([{
                "provider":"sample-provider","model":"sample-model",
                "usage":{"input_tokens":11,"output_tokens":7},
                "segment_fact_id":format!("{:064x}", seq+10),
            }]);
        }
        add_segment(&path, seq, &fact_id, &body.to_string());
    }
    let result = drain_once(
        state,
        &source(&path),
        broca_source::BROCA_SOURCE_KEY,
        broca_source::PAGE_LIMIT,
        NOW,
    )
    .unwrap();
    assert_eq!(result.events_recorded, attempts.len());
    state
        .ordered_write(|tx| Ok(((), execution::drain_batch(tx)? != 0)))
        .unwrap();
}

pub(super) fn turn_end(
    state: &SharedState,
    harness: &str,
    turn: &str,
    outcome: &str,
    extra: Value,
) {
    let bind = format!("bind-{harness}");
    let event_key = format!("{bind}:turn_ended:1");
    let mut body = json!({
        "turn_id":turn,"session_ref":bind,"scope":{"epoch":1},"harness":harness,
        "seq":1,"at_ms":100,"ended_at_ms":100,"outcome":outcome,
    });
    body.as_object_mut()
        .unwrap()
        .extend(extra.as_object().unwrap().clone());
    record_lifecycle(
        state,
        RunEvent {
            event_key: &event_key,
            runner: Runner::Thalamus {
                turn_id: turn,
                harness,
                ended_at_ms: Some(100),
            },
            kind: Kind::Ended,
            session_ref: &bind,
            epoch: Some("1"),
            seq: Some(1),
            at_ms: 100,
            terminal: Some(outcome),
            error_class: body["error_class"].as_str(),
            body: body.to_string().as_bytes(),
        },
    );
}

pub(super) fn linked_call(
    state: &SharedState,
    producer: &str,
    host: &str,
    turn: &str,
    mid: Option<&str>,
) {
    let attempt = format!("{turn}:payer");
    let host_run = format!("{turn}:host-run");
    let mut request: EventRecordRequest = serde_json::from_value(json!({
        "producer":producer,"producer_ref":mid.unwrap_or(&attempt),
        "session":host,"occurred_at_ms":95,
        "provider":"sample-provider","model":"sample-model","charge_basis":"metered_api",
        "measurements":[{"role":"input","unit":"token","kind":"billed","source":"sample",
        "quantity_units":11,"quantity_exponent":0}],
    }))
    .unwrap();
    request.runner = Some("thalamus".into());
    request.step_detail.message_id = mid.map(str::to_owned);
    state.ordered_write(|tx| {
        let event_id = ingest::record_event_in_tx(tx, &request, NOW, DeliveryPath::Read).unwrap().event_id;
        tx.execute(
            "INSERT INTO thalamus_payer_record
             (attempt_id,seq,incarnation,harness,session,request_kind,recorded_at_ms,provider,model,auth_selection)
             VALUES(?1,1,'sample',?2,?3,'main',95,'sample-provider','sample-model','sample-auth')",
            params![attempt, producer, host],
        ).unwrap();
        tx.execute("INSERT INTO thalamus_payer_call_identity VALUES(?1,?2)", params![attempt, event_id]).unwrap();
        tx.execute("INSERT INTO thalamus_payer_run_link VALUES(?1,?2,?3)", params![attempt, turn, host_run]).unwrap();
        execution::drain_batch(tx)?;
        Ok(((), true))
    }).unwrap();
}

pub(super) fn turn_key(turn_id: &str) -> Value {
    key("run", json!({"runner":"thalamus","turn_id":turn_id}))
}

fn thalamus_cases(state: &SharedState, vectors: &mut Vectors) -> Value {
    let mut pi = Value::Null;
    for (harness, producer, session, start, first_reply) in [
        (
            "opencode2",
            "opencode",
            "ses_000000000000000000000001",
            "msg_000000000000000000000001",
            "msg_000000000000000000000002",
        ),
        ("pi", "pi", PI_SESSION, "fc101001", "fc101002"),
        (
            "claude-code",
            "claude-code",
            "dddddddd-dddd-4ddd-8ddd-dddddddddddd",
            "eeeeeeee-eeee-4eee-8eee-eeeeeeeeeeee",
            "msg_01SyntheticReply00000001",
        ),
    ] {
        let turn = format!("turn-{harness}");
        turn_end(
            state,
            harness,
            &turn,
            "completed",
            json!({"session":session,"start_message":start,"first_reply":first_reply}),
        );
        linked_call(state, producer, session, &turn, Some(first_reply));
        let reply = detail(state, turn_key(&turn));
        assert_eq!(
            locator(&reply),
            &json!({
                "runner":"thalamus","session_ref":format!("bind-{harness}"),"host_harness":producer,
                "host_session":session,"run_id":format!("{turn}:host-run"),
                "chat":{"harness":harness,"session":session},"start_mid":start,"first_reply_mid":first_reply,
            })
        );
        assert_eq!(reply["result"]["items"][0]["reply_mid"], first_reply);
        save(vectors, &format!("detail-{harness}.json"), &reply);
        if harness == "pi" {
            pi = locator(&reply).clone();
        }
    }
    pi
}

fn head_case(state: &SharedState, vectors: &mut Vectors) -> Value {
    broca_start(
        state,
        HEAD_RUN,
        Some(HEAD_HEADER),
        "head:started",
        json!({
            "session":"sample-head-chat","start_mid":"mid_000000000000000000000001",
        }),
    );
    record_attempts(
        state,
        HEAD_RUN,
        "sample-head-chat",
        &[
            (1, 1, 1, 91, None),
            (2, 1, 2, 95, Some("mid_000000000000000000000002")),
            (3, 2, 1, 90, Some("mid_000000000000000000000003")),
        ],
    );
    let reply = detail(state, broca_key(HEAD_RUN));
    assert_eq!(
        locator(&reply),
        &json!({
            "runner":"broca","run_id":HEAD_RUN,"session_ref":"broca-sample-bind","session":HEAD_HEADER,
            "chat":{"harness":"broca","session":"sample-head-chat"},
            "start_mid":"mid_000000000000000000000001","first_reply_mid":"mid_000000000000000000000002",
        })
    );
    let items = reply["result"]["items"].as_array().unwrap();
    assert_eq!(items.len(), 3);
    assert_eq!(items[0]["reply_mid"], "mid_000000000000000000000003");
    assert_eq!(items[1]["step_ref"], format!("model_attempt:{:064x}:0", 1));
    assert!(items[1].get("reply_mid").is_none());
    assert_eq!(items[2]["step_ref"], format!("model_attempt:{:064x}:0", 2));
    assert_eq!(items[2]["reply_mid"], "mid_000000000000000000000002");
    save(vectors, "detail-model-runner-head.json", &reply);
    locator(&reply).clone()
}

fn partial_cases(state: &SharedState, vectors: &mut Vectors) {
    broca_start(
        state,
        "run_summary",
        None,
        "summary:started",
        json!({
            "session":"sample-summary-chat","system_mid":"mid_000000000000000000000010",
            "start_mid":"mid_000000000000000000000011",
        }),
    );
    let summary = detail(state, broca_key("run_summary"));
    assert_eq!(
        locator(&summary),
        &json!({
            "runner":"broca","run_id":"run_summary","session_ref":"broca-sample-bind",
            "chat":{"harness":"broca","session":"sample-summary-chat"},
            "system_mid":"mid_000000000000000000000010","start_mid":"mid_000000000000000000000011",
        })
    );
    assert_eq!(summary["result"]["items"], json!([]));
    save(vectors, "detail-model-runner-summary.json", &summary);

    let long = format!("sample-long-chat-{}", "x".repeat(500));
    broca_start(
        state,
        "run_long",
        Some(&long),
        "long:started",
        json!({
            "start_mid":"mid_000000000000000000000021",
        }),
    );
    let reply = detail(state, broca_key("run_long"));
    assert_eq!(
        locator(&reply)["chat"],
        json!({"harness":"broca","session":long})
    );
    assert_eq!(locator(&reply)["start_mid"], "mid_000000000000000000000021");
    save(vectors, "detail-model-runner-long-session.json", &reply);

    broca_start(state, "run_old", None, "old:started", json!({}));
    let old = detail(state, broca_key("run_old"));
    assert_eq!(
        locator(&old),
        &json!({
            "runner":"broca","run_id":"run_old","session_ref":"broca-sample-bind",
        })
    );
    save(vectors, "detail-model-runner-old.json", &old);

    linked_call(
        state,
        "opencode",
        "ses_old_chat",
        "turn-old-file",
        Some("msg_000000000000000000000004"),
    );
    let old_file = detail(state, turn_key("turn-old-file"));
    assert!(locator(&old_file).get("chat").is_none());
    assert_eq!(
        old_file["result"]["items"][0]["reply_mid"],
        "msg_000000000000000000000004"
    );
    save(vectors, "detail-opencode2-old-file.json", &old_file);

    linked_call(
        state,
        "thalamus-harness",
        "sample-payer-session",
        "turn-payer-only",
        None,
    );
    let payer_only = detail(state, turn_key("turn-payer-only"));
    assert!(payer_only["result"]["items"][0].get("reply_mid").is_none());
    save(vectors, "detail-thalamus-payer-only.json", &payer_only);
}

fn job_case(state: &SharedState, vectors: &mut Vectors, head: Value, pi: Value) {
    const JOB: &str = "bg_run_references_sample";
    commit_facts(
        state,
        vec![
            json!({
                "fact_id":"sample-job-broca","subject":{"kind":"session","runner":"broca","harness":"broca","session":HEAD_HEADER},
                "effective_from_ms":1,"recorded_at_ms":1,"workload":"mason","job":{"kind":"worker","id":JOB},
            }),
            json!({
                "fact_id":"sample-job-pi","subject":{"kind":"session","runner":"thalamus-harness","harness":"pi","session":PI_SESSION},
                "effective_from_ms":1,"recorded_at_ms":1,"workload":"mason","job":{"kind":"worker","id":JOB},
            }),
        ],
    );
    state.job_fact_currency().caught_up_for_test();
    state
        .ordered_write(|tx| Ok(((), execution::drain_batch(tx)? != 0)))
        .unwrap();
    let reply = detail(state, key("job", json!({"job_kind":"worker","id":JOB})));
    assert_eq!(locator(&reply), &json!({"runs":[head,pi]}));
    save(vectors, "detail-job.json", &reply);
}

pub(super) fn record_cases(vectors: &mut Vectors) {
    let state = fixture();
    let pi = thalamus_cases(&state, vectors);
    let head = head_case(&state, vectors);
    partial_cases(&state, vectors);
    job_case(&state, vectors, head, pi);
}

#[test]
fn runs_v2_vectors_v2_3_match_real_dispatch_and_sha256sums() {
    let mut vectors = Vectors::new("usage-runs-v2.3");
    record_cases(&mut vectors);
    vectors.finish();
}

#[test]
fn runs_v2_detail_omits_disputed_references_without_choosing_an_event() {
    let state = fixture();
    for (event, start) in [
        ("start-1", "mid_first"),
        ("start-2", "mid_first"),
        ("start-3", "mid_other"),
    ] {
        broca_start(
            &state,
            "run_replayed",
            None,
            event,
            json!({"session":"sample-chat","start_mid":start}),
        );
        let reply = detail(&state, broca_key("run_replayed"));
        assert_eq!(
            locator(&reply)["chat"],
            json!({"harness":"broca","session":"sample-chat"})
        );
        if event == "start-3" {
            assert!(locator(&reply).get("start_mid").is_none());
        } else {
            assert_eq!(locator(&reply)["start_mid"], start);
        }
    }
}
