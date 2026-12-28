use super::*;
use astrocyte_core::report::overview::OverviewPart;
use astrocyte_core::{ingest, rate_era};
use sha2::{Digest, Sha256};
use std::path::Path;

const DIR: &str = concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/test-vectors/analytics-allowance-v1"
);
pub(super) const AT: i64 = 1_736_942_400_000; // 2025-01-15 12:00 UTC
pub(super) const NOW: i64 = AT + 86_400_000;
pub(super) const KEY: &str = "apikey:anthropic:fixture-allowance";

pub(super) fn seed(state: &SharedState, allowance: bool) {
    seed_metered(state, allowance, 6_000_000, "broca");
}

pub(super) fn seed_metered(state: &SharedState, allowance: bool, nanos: i64, producer: &str) {
    seed_call(
        state,
        allowance,
        producer,
        &format!("fixture-call-{producer}"),
        Call {
            nanos,
            ..Call::default()
        },
    );
}

pub(super) struct Call<'a> {
    pub at: i64,
    pub nanos: i64,
    pub model: &'a str,
    pub key: &'a str,
    pub run: Option<&'a str>,
    pub request: bool,
}

impl Default for Call<'_> {
    fn default() -> Self {
        Self {
            at: AT,
            nanos: 6_000_000,
            model: "sample-model",
            key: KEY,
            run: None,
            request: false,
        }
    }
}

pub(super) fn seed_call(
    state: &SharedState,
    allowance: bool,
    producer: &str,
    id: &str,
    call: Call<'_>,
) {
    let recorded = NOW.max(call.at);
    state.ordered_write(|tx| {
        if allowance {
            tx.execute("INSERT INTO vault_allowance_history VALUES(?1,'2025-01','0.01','usd',?2)", (KEY, AT))
                .unwrap();
        }
        let history = serde_json::from_value(json!({
            "source":"fixture","provider_id":"anthropic","model_id":call.model,"fact_prefix":"rate.",
            "eras":[],"served_by_key":{"rate.input":[{"from_ms":0,"until_ms":null,"state":"value",
                "value":{"state":"priced","units":call.nanos,"exponent":9,"currency":"USD","unit_provenance":{"kind":"stated"}}}]}
        })).unwrap();
        let fetched = rate_era::fetched(history, "anthropic", call.model, None).unwrap();
        rate_era::publish(tx, &fetched, 1).unwrap();
        let mut event: ingest::EventRecordRequest = serde_json::from_value(json!({
            "producer":producer,"producer_ref":id,"provider":"anthropic","model":call.model,
            "occurred_at_ms":call.at,"charge_basis":"metered_api","auth_selection":"fixture-alias",
            "session":call.run,"run_ref":call.run,
            "measurements":[{"role":"input","unit":"token","kind":"billed","source":"fixture","quantity_units":1000000,"quantity_exponent":0}]
        })).unwrap();
        if call.request {
            event.measurements.push(ingest::MeasurementInput {
                role: "requests".into(), unit: "request".into(), kind: "billed".into(), source: "fixture".into(),
                quantity_units: Some(1), quantity_exponent: Some(0),
            });
        }
        event.resolved_credential = Some(call.key.into());
        let id = ingest::record_event_in_tx(tx, &event, recorded, ingest::DeliveryPath::Read).unwrap().event_id;
        tx.execute("UPDATE usage_event SET pricing_generation=1,currency='USD' WHERE event_id=?1", [&id]).unwrap();
        tx.execute("INSERT INTO priced_charge(event_key,role,unit,pricing_generation,outcome,charge_basis,basis_covered,currency,charge_nanos,rate_units,rate_exponent,floor_state,catalog_source,resolved_at_ms,catalog_entry,origin,recorded_at_ms)
            SELECT event_key,'input','token',1,'priced','metered_api',0,'USD',?3,?3,9,'none','fixture',?2,'{}','pricing_pass',?2 FROM usage_event WHERE event_id=?1", (&id, recorded, call.nanos)).unwrap();
        if call.run.is_some() {
            astrocyte_core::execution::drain_batch(tx)?;
        }
        Ok(((), true))
    }).unwrap();
}

fn samples() -> [(&'static str, String); 2] {
    let local = state(LOCAL);
    let peer = state(OWNER);
    seed(&local, true);
    seed(&peer, false);
    let daemon = Daemon::start(move |target, request| {
        let peer = peer.clone();
        async move {
            if open(&request) {
                return Reply::Invalid;
            }
            if target == "callosum" {
                return roster(vec![
                    computer(OWNER, "owner", json!("Peer"), true, true),
                    computer(OTHER, "older", json!("Older peer"), true, true),
                ]);
            }
            if target == "fed:older:astrocyte" {
                assert_eq!(request["params"]["part"], "allowance_usage");
                return Reply::Refusal("malformed", "share_part_unsupported: unknown part");
            }
            assert_eq!(target, "fed:owner:astrocyte");
            tokio::task::spawn_blocking(move || {
                dispatch_share_read(&peer, request["params"].clone())
            })
            .await
            .unwrap()
            .into()
        }
    });
    daemon.install(&local);
    let params =
        json!({"grain":"day","timezone":"UTC","grouping":["model"],"from_ms":AT,"to_ms":AT+1});
    let report = |params: &Value| {
        ops::dispatch_with_clock(&local, ops::OP_REPORT, params.clone(), || NOW).unwrap()
    };
    let local_report = report(&params);
    assert_eq!(local_report["rows"][0]["metered_nanos"], 0);
    assert_eq!(
        local_report["totals"][0]["allowance_credit"],
        json!({"currency":"USD","nanos":6_000_000})
    );
    assert_eq!(local_report["rows"][0]["list_value"]["nanos"], 6_000_000);

    let mut fleet_params = params.clone();
    fleet_params["computers"] = json!("fleet");
    let fleet_report = report(&fleet_params);
    assert_eq!(fleet_report["rows"][0]["metered_nanos"], 2_000_000);
    assert_eq!(
        fleet_report["totals"][0]["allowance_credit"],
        json!({"currency":"USD","nanos":10_000_000})
    );
    assert_eq!(fleet_report["rows"][0]["list_value"]["nanos"], 12_000_000);
    let computers = fleet_report["computers"].as_array().unwrap();
    assert_eq!(
        computers.iter().find(|c| c["computer"] == OTHER).unwrap()["reason"],
        "older_build"
    );
    assert_eq!(
        computers.iter().find(|c| c["computer"] == OWNER).unwrap()["totals"][0]["metered_nanos"],
        1_000_000
    );
    let peer_requests: Vec<_> = daemon
        .requests()
        .into_iter()
        .filter(|(target, _)| target == "fed:owner:astrocyte")
        .collect();
    assert_eq!(peer_requests[0].1["params"]["part"], "allowance_usage");
    assert_eq!(peer_requests[0].1["params"]["origin"], "cortexkit");
    assert_eq!(
        peer_requests[0].1["params"]["keys"],
        json!([{"credential":KEY,"unit":"usd"}])
    );
    assert_eq!(peer_requests[1].1["params"]["part"], "report");
    assert_eq!(
        peer_requests[1].1["params"]["where"]["origin"],
        json!(["cortexkit"])
    );
    assert_eq!(
        peer_requests[1].1["params"]["allowance"]["fractions"][KEY]
            .as_object()
            .unwrap()
            .values()
            .next()
            .unwrap(),
        &json!(["2000000", "12000000"])
    );

    [
        ("local-report.json", params, local_report),
        ("fleet-report.json", fleet_params, fleet_report),
    ]
    .map(|(name, params, mut result)| {
        // Keep the published allowance fixture on its original report shape.
        assert_eq!(
            result.as_object_mut().unwrap().remove("first_recorded_ms"),
            Some(json!(AT))
        );
        (
            name,
            format!(
                "{}\n",
                serde_json::to_string_pretty(&json!({"params":params,"result":result})).unwrap()
            ),
        )
    })
}

fn checksums(samples: &[(&str, String)]) -> String {
    samples
        .iter()
        .map(|(name, bytes)| format!("{:x}  {name}\n", Sha256::digest(bytes)))
        .collect()
}

#[test]
fn overview_share_uses_the_askers_fraction_even_without_a_local_allowance() {
    let peer = state(OWNER);
    seed(&peer, false);
    let window = json!({"from_ms":AT,"to_ms":AT+1,"compare_to_ms":AT});
    let mut params = json!({
        "part":"overview", "v":1, "now_ms":NOW, "timezone":"UTC",
        "where":{"origin":["cortexkit"]},"current":window,"previous":window,
        "grain":"day","split":"model","lists":["provider","alfonso"],"compare_grain":"hour"
    });
    for (fraction, expected) in [(None, 6_000_000), (Some(["1", "3"]), 2_000_000)] {
        if let Some(fraction) = fraction {
            params["allowance"] = json!({
                "time_zone":"UTC", "fractions":{(KEY):{"2025-01-15":fraction}}
            });
        }
        let reply = dispatch_share_read(&peer, params.clone()).unwrap();
        let part = OverviewPart::decode_compact(reply["overview_v1"].as_str().unwrap()).unwrap();
        let part = serde_json::to_value(part).unwrap();
        let reports = part["reports"].as_array().unwrap();
        assert_eq!(reports.len(), 5);
        for entry in reports {
            let report = &entry["report"];
            assert_eq!(
                report["rows"][0]["metered_nanos"], expected,
                "{}",
                entry["slot"]
            );
            assert_eq!(
                report["totals"][0]["metered_nanos"], expected,
                "{}",
                entry["slot"]
            );
        }
    }
}

#[test]
fn allowance_local_and_fleet_report_samples_match_handlers() {
    let samples = samples();
    for (name, result) in &samples {
        assert_eq!(
            &std::fs::read_to_string(Path::new(DIR).join(name)).unwrap(),
            result,
            "{name}"
        );
    }
    assert_eq!(
        std::fs::read_to_string(Path::new(DIR).join("SHA256SUMS")).unwrap(),
        checksums(&samples)
    );
}

#[test]
#[ignore = "regenerates the monthly allowance report samples"]
fn allowance_write_report_samples() {
    let path = std::env::var_os("ASTROCYTE_ALLOWANCE_VECTOR_DIR");
    let dir = path.as_deref().map_or_else(|| Path::new(DIR), Path::new);
    let samples = samples();
    for (name, result) in &samples {
        std::fs::write(dir.join(name), result).unwrap();
    }
    std::fs::write(dir.join("SHA256SUMS"), checksums(&samples)).unwrap();
}
