use super::*;

const CASES: &str = include_str!("../../../../test-vectors/analytics-origin-v1/cases.json");
const SUMS: &str = include_str!("../../../../test-vectors/analytics-origin-v1/SHA256SUMS");

#[derive(Deserialize)]
struct OriginCase {
    name: String,
    method: String,
    params: Value,
    refusal: Option<(String, String)>,
    fields: Option<Map<String, Value>>,
}

#[test]
fn analytics_origin_samples_match_the_wire_handlers_and_schemas() {
    assert_eq!(SUMS, format!("{:x}  cases.json\n", Sha256::digest(CASES)));
    let state = fixture();
    seed_call_and_run(&state);
    state.ordered_write(|tx| {
        let request = serde_json::from_value(json!({
            "producer":"pi","producer_ref":"fixture-outside","provider":"anthropic","model":"sample-model",
            "occurred_at_ms":35, "charge_basis":"unknown",
            "measurements":[{"role":"input","unit":"token","kind":"billed",
            "source":"fixture","quantity_units":2,"quantity_exponent":0}]
        })).unwrap();
        astrocyte_core::ingest::record_event_in_tx(tx, &request, 400, astrocyte_core::ingest::DeliveryPath::Read).unwrap();
        Ok(((), true))
    }).unwrap();

    let share_schema = published_schema();
    let public_schema = operation_params_schema(ops::OP_REPORT);
    for case in serde_json::from_str::<Vec<OriginCase>>(CASES).unwrap() {
        let share = match case.method.as_str() {
            ops::OP_SHARE_READ => true,
            ops::OP_REPORT => false,
            method => panic!("unknown method in sample: {method}"),
        };
        let schema = if share { &share_schema } else { &public_schema };
        assert_eq!(
            ops::tests::schema_accepts(schema, &case.params).is_ok(),
            case.refusal.is_none(),
            "{}",
            case.name
        );
        let reply = if share {
            let mut members = case.params.as_object().unwrap().clone();
            members.remove("v");
            let tag = members.remove("part").unwrap();
            let part = SharePart::ALL.into_iter().find(|p| tag == p.tag()).unwrap();
            assert_eq!(
                encode(part, members.into()),
                case.refusal
                    .clone()
                    .map_or_else(|| Ok(case.params.clone()), Err),
                "{}",
                case.name
            );
            dispatch_share_read(&state, case.params)
        } else {
            ops::dispatch_with_clock(&state, ops::OP_REPORT, case.params, || 400)
        };
        if let Some(expected) = case.refusal {
            assert_eq!(reply.unwrap_err(), expected, "{}", case.name);
        } else {
            let reply = reply.unwrap();
            for (pointer, value) in case.fields.unwrap() {
                assert_eq!(
                    reply.pointer(&pointer),
                    Some(&value),
                    "{} {pointer}",
                    case.name
                );
            }
        }
    }
}
