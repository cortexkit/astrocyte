use super::{check::Vectors, v2::broca_key, v2_5};
use crate::{ops, state::SharedState};
use astrocyte_core::{
    execution::read::WholePricing,
    ingest::{self, DeliveryPath},
};
use serde::Serialize;
use serde_json::{json, Value};

#[derive(Serialize)]
struct Case {
    method: &'static str,
    params: Value,
    #[serde(flatten)]
    reply: Reply,
}

#[derive(Serialize)]
#[serde(rename_all = "snake_case")]
enum Reply {
    Result(Value),
    Error(Refusal),
}

#[derive(Serialize)]
struct Refusal {
    code: String,
    message: String,
}

impl Case {
    fn read(state: &SharedState, params: Value) -> Self {
        let method = ops::OP_RUNS_DETAIL;
        let reply = match ops::dispatch_with_clock(state, method, params.clone(), || v2_5::END) {
            Ok(result) => Reply::Result(result),
            Err((code, message)) => Reply::Error(Refusal { code, message }),
        };
        Self {
            method,
            params,
            reply,
        }
    }

    fn result(&self) -> &Value {
        match &self.reply {
            Reply::Result(value) => value,
            Reply::Error(error) => panic!("{}: {}", error.code, error.message),
        }
    }
}

fn gap(state: &SharedState, run: &str) {
    let at = v2_5::SECOND_DAY + 1;
    let request = serde_json::from_value(json!({
        "producer":"broca","producer_ref":"gap-call","session":run,"run_ref":run,
        "provider":"anthropic","model":"sample-model","occurred_at_ms":at,
        "charge_basis":"metered_api","measurements":[
            {"role":"duration","unit":"second","kind":"observed","source":"sample","quantity_units":0,"quantity_exponent":0},
            {"role":"output","unit":"token","kind":"billed","source":"sample","quantity_units":1,"quantity_exponent":0}
        ]
    })).unwrap();
    state
        .ordered_write(|tx| {
            ingest::record_event_in_tx(tx, &request, at, DeliveryPath::Read).unwrap();
            astrocyte_core::execution::drain_batch(tx)?;
            Ok(((), true))
        })
        .unwrap();
}

fn pair(state: &SharedState, mut params: Value, expected_cost: i64) -> [Case; 2] {
    let page = Case::read(state, params.clone());
    params["view"] = json!("summary");
    let summary = Case::read(state, params);
    let result = summary.result();
    assert_eq!(page.result()["row"], result["row"]);
    assert_eq!(page.result()["computers"], result["computers"]);
    assert_eq!(result["row"]["range"]["calls"], 1);
    assert_eq!(result["row"]["whole"]["calls"], 3);
    assert_eq!(result["row"]["whole"]["cost"][0]["nanos"], expected_cost);
    assert_eq!(page.result()["items"].as_array().unwrap().len(), 3);
    assert!(result.get("items").is_none());
    assert!(result.get("next").is_none());
    assert_eq!(
        serde_json::from_value::<WholePricing>(result["whole_pricing"].clone()).unwrap(),
        WholePricing {
            calls: 3,
            unpriced_measurements: 1,
            pending_measurements: 1
        }
    );
    [page, summary]
}

#[test]
fn runs_summary_vectors_match_dispatch_and_sha256sums() {
    let (local, peer) = v2_5::computers();
    gap(&local, "sample-run");
    gap(&peer, "sample-peer-run");
    let mut vectors = Vectors::new("usage-runs-summary-v1");
    let local_params = json!({"v":2,"key":broca_key("sample-run"),
        "from_ms":v2_5::FIRST_DAY,"to_ms":v2_5::SECOND_DAY});
    let cases = pair(&local, local_params.clone(), 1_250_001);
    assert_eq!(cases[1].result()["row"]["range"]["cost"][0]["nanos"], 0);
    vectors.record("local.json", &serde_json::to_vec(&cases).unwrap());

    let daemon = v2_5::fleet(&peer, false);
    daemon.install(&local);
    let mut fleet_params = local_params.clone();
    fleet_params["key"] = broca_key("sample-peer-run");
    fleet_params["key"]["computer"] = json!(v2_5::PEER);
    fleet_params["computers"] = json!("fleet");
    let cases = pair(&local, fleet_params.clone(), 2_181_819);
    let detail_requests: Vec<_> = daemon
        .requests()
        .into_iter()
        .filter(|(_, request)| request["params"]["part"] == "runs_detail")
        .collect();
    assert_eq!(detail_requests.len(), 2);
    assert!(detail_requests[0].1["params"].get("view").is_none());
    assert_eq!(detail_requests[1].1["params"]["view"], "summary");
    assert!(detail_requests[1].1["params"].get("allowance").is_some());
    assert_eq!(cases[1].result()["computers"].as_array().unwrap().len(), 2);
    assert!(cases[1].result()["row"]["whole"].get("deduced").is_none());
    vectors.record("fleet.json", &serde_json::to_vec(&cases).unwrap());

    let mut summary = local_params;
    summary["view"] = json!("summary");
    let mut null_limit = summary.clone();
    null_limit["limit"] = Value::Null;
    let mut half_range = summary.clone();
    half_range.as_object_mut().unwrap().remove("to_ms");
    let mut unknown_view = summary;
    unknown_view["view"] = json!("full");
    fleet_params["view"] = json!("summary");
    fleet_params["key"]["computer"] = json!("00000000000000000000000000000003");
    let refusals = [null_limit, half_range, unknown_view, fleet_params]
        .map(|params| Case::read(&local, params));
    for (case, expected) in refusals.iter().zip([
        "invalid_request",
        "invalid_range",
        "invalid_request",
        "not_found",
    ]) {
        assert!(matches!(&case.reply, Reply::Error(error) if error.code == expected));
    }
    vectors.record("refusals.json", &serde_json::to_vec(&refusals).unwrap());
    vectors.finish();
}
