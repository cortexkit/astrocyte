use super::{fixture, key, ops, published_schema, seed_call_and_run, COMPUTER, HOUR, RUN};
use crate::ops::share_read::{
    decode_figure_reply, dispatch_routed, encode, FigureReply, SharePart,
};
use astrocyte_core::{
    execution,
    fleet_runs::RunsPart,
    ingest::{record_event_in_tx, DeliveryPath, EventRecordRequest},
    report::allowances::shared::{CalendarRequest, CreditConflicts, EvidenceRequest},
};
use serde_json::{json, Value};
use subc_client_rs::HandlerOutcome;

const DAY: i64 = 24 * HOUR;
const FRAME: usize = subc_protocol::MAX_DELIVERED_FRAME_LEN;

fn routed_value(state: &crate::state::SharedState, request: Value) -> crate::ops::OpResult {
    match dispatch_routed(state, request) {
        HandlerOutcome::Response(body) => {
            let mut wrapper: Value = serde_json::from_slice(&body).unwrap();
            Ok(wrapper.get_mut("result").unwrap().take())
        }
        HandlerOutcome::Error { code, message } => Err((code, message)),
        _ => panic!("expected a share result or an ordinary refusal"),
    }
}

fn calendar() -> Value {
    json!({"v":1,"part":"allowance_calendar","origin":"cortexkit","time_zone":"UTC",
        "spans":[{"first":"1970-01","last":"1970-03"}]})
}

fn evidence() -> Value {
    json!({"v":1,"part":"allowance_evidence","origin":"cortexkit","time_zone":"UTC",
        "first":"1970-01","last":"1970-01","credentials":["payer","unused"]})
}

fn part_members(mut request: Value) -> Value {
    let members = request.as_object_mut().unwrap();
    members.remove("v");
    members.remove("part");
    members.remove("origin");
    request
}

#[cfg(target_os = "linux")]
#[test]
fn shared_credit_share_published_month_pattern_matches_canonical_text() {
    let schema = published_schema();
    let evidence = schema["oneOf"]
        .as_array()
        .unwrap()
        .iter()
        .find(|part| part["properties"]["part"]["enum"] == json!(["allowance_evidence"]))
        .unwrap();
    let pattern = evidence["properties"]["first"]["pattern"].as_str().unwrap();
    // The Linux CI checks already use Python 3. Run the published
    // pattern as an unanchored search, as JSON Schema does.
    let output = std::process::Command::new("python3")
        .args([
            "-c",
            r#"
import re, sys
pattern = re.compile(sys.argv[1])
for month in ['0001-01', '2026-02', '9999-12']:
    assert pattern.search(month), repr(month)
for month in ['0000-01', '10000-01', '2026-00', '2026-13', '2026-1', '26-01',
              '2026-01-03', '+2026-01', ' 2026-01', '2026-01 ', '2026-01\n',
              '\u0662\u0660\u0662\u0666-01']:
    assert not pattern.search(month), repr(month)
"#,
            pattern,
        ])
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
}

#[test]
fn shared_credit_share_reads_calendar_and_all_seeded_evidence_days() {
    let state = fixture();
    state.with_conn(|conn| {
        conn.execute_batch("INSERT INTO vault_allowance_history VALUES
            ('payer','1970-01','10','request',30),
            ('payer','1970-02','20','request',20),
            ('payer','1970-03',NULL,NULL,40);
            INSERT INTO usage_event(event_id,producer,producer_ref,charge_basis,occurred_at_ms,recorded_at_ms,auth_selection,resolved_credential)
            VALUES ('e1','broca','e1','metered_api',100,110,'alias','payer'),
                   ('e2','broca','e2','metered_api',NULL,86400110,'payer',NULL);
            INSERT INTO measurement(event_key,role,unit,kind,source,quantity_units,quantity_exponent)
            SELECT event_key,'input','request','billed','fixture',CASE event_id WHEN 'e1' THEN 1 ELSE 2 END,0
            FROM usage_event WHERE event_id IN ('e1','e2');")
            .map_err(|error| error.to_string())
    }).unwrap();
    let period_reply = routed_value(&state, calendar()).unwrap();
    assert_eq!(
        period_reply,
        json!({"periods":[{"credential":"payer","first":"1970-01","last":"1970-02"}]})
    );
    let calendar_request = CalendarRequest::decode(part_members(calendar())).unwrap();
    assert!(calendar_request.decode_part(period_reply).is_ok());

    let evidence_reply = routed_value(&state, evidence()).unwrap();
    assert_eq!(
        evidence_reply,
        json!({"months":[{"month":"1970-01","entries":[
            {"credential":"payer","state":"active","amount":"10","unit":"request",
             "days":[["1970-01-01","1"],["1970-01-02","2"]]},
            {"credential":"unused","state":"unused"}
        ]}]})
    );
    let evidence_request = EvidenceRequest::decode(part_members(evidence()), FRAME).unwrap();
    assert!(evidence_request.decode_part(evidence_reply).is_ok());
}

#[test]
fn shared_credit_share_validates_history_request_shapes_and_bounds() {
    let state = fixture();
    let schema = published_schema();
    for (part, request, required) in [
        (
            SharePart::AllowanceCalendar,
            calendar(),
            &["origin", "time_zone", "spans"][..],
        ),
        (
            SharePart::AllowanceEvidence,
            evidence(),
            &["origin", "time_zone", "first", "last", "credentials"][..],
        ),
    ] {
        assert!(ops::tests::schema_accepts(&schema, &request).is_ok());
        let mut members = request.clone();
        members.as_object_mut().unwrap().remove("v");
        members.as_object_mut().unwrap().remove("part");
        assert_eq!(encode(part, members).unwrap(), request);
        for &field in required {
            let mut missing = request.clone();
            missing.as_object_mut().unwrap().remove(field);
            bad_request(&state, &schema, missing, false);
            let mut null = request.clone();
            null[field] = Value::Null;
            bad_request(&state, &schema, null, false);
        }
        for (field, value) in [("origin", json!("unmanaged")), ("unknown", json!(true))] {
            let mut invalid = request.clone();
            invalid[field] = value;
            bad_request(&state, &schema, invalid, false);
        }
    }
    for (spans, schema_valid) in [
        (json!([{"last":"1970-01","first":null}]), false),
        (json!([{"last":"1970-01","unknown":true}]), false),
        (json!([{"last":"1970-00"}]), false),
        (json!([{"first":"1970-03","last":"1970-01"}]), true),
        (
            json!([{"first":"1970-01","last":"1970-02"},{"first":"1970-02","last":"1970-03"}]),
            true,
        ),
        (
            json!([{"last":"1970-01"},{"first":"1970-02","last":"1970-03"}]),
            false,
        ),
    ] {
        let mut request = calendar();
        request["spans"] = spans;
        bad_request(&state, &schema, request, schema_valid);
    }
    for (field, value, schema_valid) in [
        ("credentials", json!(["payer", "payer"]), false),
        ("credentials", json!([""]), false),
        ("time_zone", json!("not/a/zone"), true),
        ("first", json!("0000-01"), false),
        ("first", json!("1970-02"), true),
        ("last", json!("9999-12"), true),
    ] {
        let mut request = evidence();
        request[field] = value;
        bad_request(&state, &schema, request, schema_valid);
    }
    let mut request = evidence();
    request["last"] = json!("1971-02");
    // The string fits in one request, but counting it once per month exceeds the budget.
    request["credentials"] = json!(["a".repeat(FRAME / 14)]);
    assert!(serde_json::to_vec(&request).unwrap().len() < FRAME);
    assert_eq!(
        routed_value(&state, request).unwrap_err(),
        (
            "malformed".into(),
            "share read params: shared allowance request exceeds its size limit".into(),
        )
    );
}

fn bad_request(
    state: &crate::state::SharedState,
    schema: &Value,
    request: Value,
    schema_valid: bool,
) {
    assert_eq!(
        ops::tests::schema_accepts(schema, &request).is_ok(),
        schema_valid,
        "{request}"
    );
    assert_eq!(routed_value(state, request).unwrap_err().0, "malformed");
}

fn figures() -> [Value; 5] {
    let report = json!({"v":1,"part":"report","now_ms":2*DAY,"grouping":[],"grain":"day",
        "timezone":"UTC","where":{"origin":["cortexkit"]},"from_ms":0,"to_ms":2*DAY});
    let overview = json!({"v":1,"part":"overview","now_ms":2*DAY,
        "timezone":"UTC","where":{"origin":["cortexkit"]},
        "current":{"from_ms":0,"to_ms":2*DAY,"compare_to_ms":2*DAY},
        "previous":{"from_ms":-2*DAY,"to_ms":0,"compare_to_ms":0},"grain":"day","split":"model","lists":[]});
    let list = json!({"v":1,"part":"runs_list","now_ms":2*DAY,"from_ms":0,"to_ms":2*DAY,"include_unmanaged":true});
    let detail = json!({"v":1,"part":"runs_detail","now_ms":2*DAY,"key":key(COMPUTER),"limit":1});
    let summary =
        json!({"v":1,"part":"runs_detail","now_ms":2*DAY,"key":key(COMPUTER),"view":"summary"});
    [report, overview, list, detail, summary]
}

fn conflicts() -> Value {
    json!({"time_zone":"UTC","pairs":[["absent","1970-01"],["payer","1970-01"],["unmanaged","1970-01"]]})
}

fn seed_priced_calls(state: &crate::state::SharedState) {
    seed_call_and_run(state);
    state.ordered_write(|tx| {
        let managed = json!({
            "producer":"broca","producer_ref":"fixture-paid","provider":"anthropic","model":"sample-model",
            "account_ref":"fixture-account","session":"fixture-session","run_ref":RUN,"occurred_at_ms":DAY+71,
            "charge_basis":"metered_api","auth_selection":"alias",
            "measurements":[{"role":"input","unit":"token","kind":"billed",
                "source":"fixture","quantity_units":1000,"quantity_exponent":0}]
        });
        let mut outside = managed.clone();
        outside["producer"] = json!("opencode");
        outside["producer_ref"] = json!("fixture-outside");
        for field in ["run_ref", "session"] {
            outside.as_object_mut().unwrap().remove(field);
        }
        for (request, credential) in [(managed, "payer"), (outside, "unmanaged")] {
            let mut request: EventRecordRequest = serde_json::from_value(request).unwrap();
            request.resolved_credential = Some(credential.into());
            record_event_in_tx(tx, &request, DAY+100, DeliveryPath::Read).unwrap();
        }
        tx.execute_batch("UPDATE usage_event SET pricing_generation=1,currency='USD'
             WHERE producer_ref IN ('fixture-paid','fixture-outside');
             INSERT INTO priced_charge(event_key,role,unit,pricing_generation,outcome,charge_basis,
                 basis_covered,currency,charge_nanos,rate_units,rate_exponent,floor_state,catalog_source,
                 resolved_at_ms,catalog_entry,origin,recorded_at_ms)
             SELECT event_key,'input','token',1,'priced','metered_api',0,'USD',575,1,9,'unknown',
                 'fixture',100,'{}','pricing_pass',100 FROM usage_event
             WHERE producer_ref IN ('fixture-paid','fixture-outside');").unwrap();
        execution::drain_batch(tx)?;
        Ok(((), true))
    }).unwrap();
}

#[test]
fn shared_credit_share_only_wraps_augmented_figures_and_reports_seeded_hits() {
    let state = fixture();
    seed_priced_calls(&state);
    let schema = published_schema();
    let conflicts = conflicts();
    for mut request in figures() {
        let legacy = routed_value(&state, request.clone()).unwrap();
        assert!(legacy.get("figures").is_none());
        assert!(legacy.get("credit_hits").is_none());
        request["credit_conflicts"] = conflicts.clone();
        assert!(
            ops::tests::schema_accepts(&schema, &request).is_ok(),
            "{request}"
        );
        let answer = routed_value(&state, request.clone()).unwrap();
        assert_eq!(answer["figures"], legacy, "{}", request["part"]);
        assert_eq!(answer["credit_hits"], json!([1]), "{}", request["part"]);
        if request["part"] == "runs_list" {
            assert_eq!(answer["row_hits"], json!([[1]]));
            assert_eq!(
                answer["figures"]["totals"]["unmanaged"][0]["cost"],
                json!([{"currency":"USD","nanos":575}])
            );
            request["figures_only"] = json!(true);
            let totals = routed_value(&state, request).unwrap();
            assert_eq!(totals["credit_hits"], json!([1]));
            assert_eq!(totals["row_hits"], json!([]));
            assert_eq!(totals["figures"]["rows"], json!([]));
        } else {
            assert!(answer.get("row_hits").is_none());
        }
    }
}

#[test]
fn shared_credit_share_refuses_invalid_conflicts_before_reading_figures() {
    let state = fixture();
    let schema = published_schema();
    for mut request in figures() {
        request["credit_conflicts"] = conflicts();
        let mut null = request.clone();
        null["credit_conflicts"] = Value::Null;
        bad_request(&state, &schema, null, false);
        for (wire, schema_valid) in [
            (json!(["UTC", [["payer", "1970-01"]]]), false),
            (json!({"time_zone":"UTC"}), false),
            (json!({"time_zone":"UTC","pairs":[],"extra":true}), false),
            (
                json!({"time_zone":"UTC","pairs":[["payer","1970-01","extra"]]}),
                false,
            ),
            (
                json!({"time_zone":"UTC","pairs":[["payer","1970-01"],["payer","1970-01"]]}),
                false,
            ),
            (
                json!({"time_zone":"UTC","pairs":[["payer","1970-01"],["absent","1970-01"]]}),
                true,
            ),
            (
                json!({"time_zone":"UTC","pairs":[["payer","1970-13"]]}),
                false,
            ),
        ] {
            let mut invalid = request.clone();
            invalid["credit_conflicts"] = wire;
            bad_request(&state, &schema, invalid, schema_valid);
        }
        for allowance in [
            json!({"time_zone":"UTC","fractions":{"payer":{"1970-01-02":["1","2"]}}}),
            json!({"time_zone":"America/New_York","fractions":{}}),
        ] {
            let mut invalid = request.clone();
            invalid["allowance"] = allowance;
            bad_request(&state, &schema, invalid, true);
        }
        let part = request["part"].as_str().unwrap();
        let op = match part {
            "report" => ops::OP_REPORT,
            "overview" => ops::OP_OVERVIEW,
            "runs_list" => ops::OP_RUNS_LIST,
            "runs_detail" => ops::OP_RUNS_DETAIL,
            other => panic!("unexpected part {other}"),
        };
        if matches!(part, "report" | "overview") {
            let mut outside = request.clone();
            outside["where"]["origin"] = json!(["unmanaged"]);
            bad_request(&state, &schema, outside, false);
        }
        let mut public = request.clone();
        for field in ["v", "part", "now_ms"] {
            public.as_object_mut().unwrap().remove(field);
        }
        if matches!(op, ops::OP_RUNS_LIST | ops::OP_RUNS_DETAIL) {
            public["v"] = json!(2);
        }
        assert_eq!(
            ops::dispatch(&state, op, public).unwrap_err().0,
            if op == ops::OP_REPORT || op == ops::OP_OVERVIEW {
                "malformed"
            } else {
                "invalid_request"
            }
        );

        let mut public_only = request;
        public_only["credit_history"] = json!("shared");
        bad_request(&state, &schema, public_only, false);
    }
    for mut request in [
        calendar(),
        evidence(),
        json!({"v":1,"part":"quota","from_ms":0,"to_ms":300,"grain":"hour"}),
    ] {
        request["credit_conflicts"] = conflicts();
        bad_request(&state, &schema, request, false);
    }
}

#[test]
fn shared_credit_share_decoder_checks_hit_arrays_and_keeps_inner_figure_types() {
    let state = fixture();
    seed_priced_calls(&state);
    let conflicts = CreditConflicts::decode(conflicts(), None).unwrap();
    let [_, _, mut request, _, _] = figures();
    let legacy = routed_value(&state, request.clone()).unwrap();
    let row_count = Some((|part: &RunsPart| part.rows.len()) as fn(&RunsPart) -> usize);
    let legacy: FigureReply<RunsPart> = decode_figure_reply(legacy, None, row_count).unwrap();
    assert_eq!(legacy.figures.rows.len(), 1);
    assert!(legacy.credit_hits.is_empty());
    assert_eq!(legacy.row_hits, None);

    request["credit_conflicts"] = json!(conflicts);
    let response = routed_value(&state, request).unwrap();
    let decoded = decode_figure_reply(response.clone(), Some(&conflicts), row_count).unwrap();
    assert_eq!(decoded.figures.rows.len(), 1);
    assert_eq!(decoded.credit_hits, [1]);
    assert_eq!(decoded.row_hits.unwrap(), [vec![1]]);

    let mut empty = response.clone();
    empty["credit_hits"] = json!([]);
    empty["row_hits"] = json!([[]]);
    assert!(decode_figure_reply(empty, Some(&conflicts), row_count).is_ok());
    for member in ["figures", "credit_hits", "row_hits"] {
        let mut missing = response.clone();
        missing.as_object_mut().unwrap().remove(member);
        assert!(decode_figure_reply(missing, Some(&conflicts), row_count).is_err());
        let mut null = response.clone();
        null[member] = Value::Null;
        assert!(decode_figure_reply(null, Some(&conflicts), row_count).is_err());
    }
    for (member, value) in [
        ("extra", json!(true)),
        ("figures", json!([])),
        ("credit_hits", json!([1.0])),
        ("credit_hits", json!([-1])),
        ("credit_hits", json!(["1"])),
        ("credit_hits", json!([3])),
        ("credit_hits", json!([1, 1])),
        ("row_hits", json!([])),
        ("row_hits", json!([[], []])),
        ("row_hits", json!([[1, 1]])),
        ("row_hits", json!([null])),
    ] {
        let mut invalid = response.clone();
        invalid[member] = value;
        assert!(
            decode_figure_reply(invalid, Some(&conflicts), row_count).is_err(),
            "{member}"
        );
    }
    let mut inner = response.clone();
    inner["figures"]["rows"] = json!({});
    assert!(decode_figure_reply(inner, Some(&conflicts), row_count).is_err());
    assert!(decode_figure_reply::<RunsPart>(response, Some(&conflicts), None).is_err());
}
