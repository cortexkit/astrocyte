use super::*;
use astrocyte_core::ingest;
use astrocyte_module::test_support::{computer, roster, FleetDaemon, FleetReply};
use sha2::{Digest, Sha256};
use std::{fs, path::Path};

const DIR: &str = concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/test-vectors/spend-overview-v1"
);
const HOUR: i64 = 3_600_000;
const DAY: i64 = 24 * HOUR;
const CURRENT: i64 = 1_736_899_200_000; // January 15, 2025, UTC.
const PREVIOUS: i64 = CURRENT - 2 * DAY;
const NOW: i64 = CURRENT + 2 * DAY;
const PEER: &str = "00000000000000000000000000000001";
const OLD: &str = "00000000000000000000000000000002";

fn record(state: &SharedState, at: i64, currency: &str, tokens: i64, project: Option<&str>) {
    state.with_conn(|conn| {
        let tx = conn.unchecked_transaction().unwrap();
        let event = serde_json::from_value(json!({
            "producer":"fixture", "producer_ref":format!("call-{at}"),
            "provider":"sample-provider", "model":"sample-model", "project_root":project,
            "occurred_at_ms":at, "charge_basis":"metered_api",
            "measurements":[{"role":"input","unit":"token","kind":"billed",
                "source":"fixture","quantity_units":tokens,"quantity_exponent":0}]
        })).unwrap();
        let id = ingest::record_event_in_tx(&tx, &event, NOW, ingest::DeliveryPath::Read).unwrap().event_id;
        tx.execute("UPDATE usage_event SET pricing_generation=1,currency=?2 WHERE event_id=?1", (&id, currency)).unwrap();
        tx.execute("INSERT INTO priced_charge(event_key,role,unit,pricing_generation,outcome,charge_basis,basis_covered,currency,charge_nanos,rate_units,rate_exponent,floor_state,catalog_source,resolved_at_ms,catalog_entry,origin,recorded_at_ms)
            SELECT event_key,'input','token',1,'priced','metered_api',0,?2,?3,1000000000,9,'none','fixture',?4,'{}','pricing_pass',?4 FROM usage_event WHERE event_id=?1",
            (&id, currency, tokens * 1_000, NOW)).unwrap();
        tx.commit().unwrap();
        Ok(())
    }).unwrap();
}

fn params() -> Value {
    json!({
        "timezone":"UTC", "grain":"day", "split":"model", "lists":["provider","alfonso"],
        "current":{"from_ms":CURRENT + 1,"to_ms":CURRENT + DAY,"compare_to_ms":CURRENT + DAY},
        "previous":{"from_ms":PREVIOUS + 1,"to_ms":PREVIOUS + DAY,"compare_to_ms":PREVIOUS + 1},
        "compare_grain":"hour"
    })
}

async fn credit_case() -> Value {
    use astrocyte_core::plan_credit::PlanCredit;
    let state = test_state();
    state.set_dispatch_now_for_test(NOW);
    state.with_conn(|conn| {
        let tx = conn.unchecked_transaction().unwrap();
        for (reference, nanos, estimated) in [
            ("confirmed", Some(125_000_000), false),
            ("estimated", Some(50_000_000), true),
            ("waiting", None, false),
        ] {
            let mut call: ingest::EventRecordRequest = serde_json::from_value(json!({
                "producer":"broca", "producer_ref":reference, "model":"sample-model",
                "provider":"openai", "occurred_at_ms":CURRENT + HOUR,
                "charge_basis":"metered_api", "auth_selection":"fixture-route",
                "measurements":[{"role":"input","unit":"token","kind":"billed",
                    "source":"fixture","quantity_units":1000,"quantity_exponent":0}]
            })).unwrap();
            call.runner = Some("broca".into());
            call.resolved_credential = Some("chatgpt:openai:sample".into());
            call.plan_credit = PlanCredit::new(false, Some(true));
            let id = ingest::record_event_in_tx(&tx, &call, NOW, ingest::DeliveryPath::Read).unwrap().event_id;
            if let Some(amount) = nanos {
                let price = json!({"credit_billing":{"price_is_estimated":estimated}}).to_string();
                tx.execute("UPDATE usage_event SET pricing_generation=1,currency='USD' WHERE event_id=?1", [&id]).unwrap();
                tx.execute("INSERT INTO priced_charge(event_key,role,unit,pricing_generation,outcome,charge_basis,basis_covered,currency,charge_nanos,rate_units,rate_exponent,floor_state,catalog_source,resolved_at_ms,catalog_entry,origin,recorded_at_ms)
                    SELECT event_key,'input','token',1,'priced','metered_api',0,'USD',?2,?2,9,'none','fixture',?3,?4,'pricing_pass',?3 FROM usage_event WHERE event_id=?1",
                    (&id, amount, NOW, price)).unwrap();
            }
        }
        tx.commit().unwrap();
        Ok(())
    }).unwrap();
    let mut route = ServingRoute::start_with(state, LOCAL_BOX).await;
    route.bind(5, Principal::Direct, "local", None, false).await;
    let mut request = params();
    request.as_object_mut().unwrap().remove("compare_grain");
    let case = capture(&mut route, 5, request, None).await;
    route.finish().await;
    let result = &case["reply"]["result"];
    let totals = result["current"]["totals"].as_array().unwrap();
    assert_eq!(totals.len(), 2);
    for (currency, nanos, estimated, calls, estimated_calls, unpriced) in [
        (json!("USD"), 175_000_000, 50_000_000, 2, 1, 0),
        (json!(null), 0, 0, 1, 0, 1),
    ] {
        let total = totals
            .iter()
            .find(|t| t.get("currency") == Some(&currency))
            .unwrap();
        assert_eq!(total["total_nanos"], nanos);
        assert_eq!(
            total["paid_extras"],
            json!({"nanos":nanos, "estimated_nanos":estimated,
            "calls":calls, "estimated_calls":estimated_calls, "unpriced_calls":unpriced})
        );
    }
    assert_eq!(result.to_string().matches("\"paid_extras\"").count(), 2);
    case
}

async fn capture(
    route: &mut ServingRoute,
    channel: u16,
    params: Value,
    refusal: Option<&str>,
) -> Value {
    let request = json!({"method":ops::OP_OVERVIEW,"params":params});
    let frame = route
        .raw(channel, &serde_json::to_vec(&request).unwrap())
        .await;
    if let Some(code) = refusal {
        assert_refused(&frame, code, &request.to_string());
    } else {
        assert_eq!(
            frame.header.ty,
            FrameType::Response,
            "{request}: {:?}",
            frame.body
        );
    }
    let reply: Value = serde_json::from_slice(&frame.body).unwrap();
    json!({"request":request,"reply":reply})
}

fn check_rows(rows: &Value, bucket: Option<(i64, i64)>) {
    let rows = rows.as_array().unwrap();
    assert!(!rows.is_empty());
    for row in rows {
        if let Some((start, end)) = bucket {
            assert_eq!(row["bucket_start_ms"], start);
            assert_eq!(row["bucket_end_ms"], end);
        } else {
            assert!(row.get("bucket_start_ms").is_none());
            assert!(row.get("bucket_end_ms").is_none());
        }
    }
}

async fn cases() -> Value {
    let local = test_state();
    local.set_dispatch_now_for_test(NOW);
    record(&local, PREVIOUS + HOUR + 1, "USD", 10, Some("/example/old"));
    record(&local, CURRENT + HOUR + 1, "USD", 20, Some("/example/demo"));

    let peer = test_state();
    record(&peer, CURRENT + HOUR + 1, "EUR", 30, None);
    let daemon = FleetDaemon::start(move |target, request| {
        let peer = peer.clone();
        async move {
            if request["op"] == "route.open" {
                return FleetReply::Invalid;
            }
            if target == "callosum" {
                assert_eq!(request["method"], "callosum.remote_providers_read");
                return roster(vec![
                    computer(PEER, PEER, json!("Sample peer"), true, true),
                    computer(OLD, OLD, json!("Older peer"), true, true),
                ]);
            }
            assert_eq!(request["method"], ops::OP_SHARE_READ);
            assert_eq!(request["params"]["part"], "overview");
            if target == format!("fed:{OLD}:astrocyte") {
                return FleetReply::Refusal("malformed", "share_part_unsupported: unknown part");
            }
            assert_eq!(target, format!("fed:{PEER}:astrocyte"));
            tokio::task::spawn_blocking(move || {
                ops::dispatch_share_read(&peer, request["params"].clone())
            })
            .await
            .unwrap()
            .into()
        }
    });
    daemon.install(&local);
    let mut route = ServingRoute::start_with(local, LOCAL_BOX).await;
    route.bind(5, Principal::Direct, "local", None, false).await;
    route
        .bind(
            6,
            reserved("callosum"),
            &format!("fed-app:{PEER_FINGERPRINT}"),
            Some(FederatedPeerClass::App),
            false,
        )
        .await;

    let local = capture(&mut route, 5, params(), None).await;
    let result = &local["reply"]["result"];
    assert_eq!(result["first_recorded_ms"], PREVIOUS + HOUR + 1);
    check_rows(&result["current"]["rows"], Some((CURRENT, CURRENT + DAY)));
    check_rows(
        &result["compare"]["rows"],
        Some((PREVIOUS + HOUR, PREVIOUS + 2 * HOUR)),
    );
    for list in ["provider", "alfonso"] {
        check_rows(&result["lists"][list]["rows"], None);
    }
    assert_eq!(
        result["lists"]["alfonso"]["rows"][0]["alfonso"],
        Value::Null
    );
    assert_eq!(
        result["changes"]["calls"]["rows"],
        json!([
            {"key":"sample-model","previous":0,"current":1}
        ])
    );

    let mut empty = params();
    empty.as_object_mut().unwrap().remove("compare_grain");
    empty["where"] = json!({"origin":["unmanaged"]});
    empty["lists"] = json!(["provider"]);
    let empty = capture(&mut route, 5, empty, None).await;
    let result = &empty["reply"]["result"];
    assert_eq!(result["current"]["rows"], json!([]));
    assert_eq!(result["lists"]["provider"]["rows"], json!([]));
    assert!(result.get("compare").is_none());
    assert!(result.get("first_recorded_ms").is_none());

    let mut fleet = params();
    fleet.as_object_mut().unwrap().remove("compare_grain");
    fleet["computers"] = json!("fleet");
    fleet["split"] = json!("project");
    fleet["lists"] = json!(["provider"]);
    let fleet = capture(&mut route, 6, fleet, None).await;
    let result = &fleet["reply"]["result"];
    assert!(result["current"].get("rows").is_none());
    let paths = &result["paths"]["calls"];
    let keys = paths["keys"].as_array().unwrap();
    assert!(keys.contains(&json!("/example/demo")) && keys.contains(&Value::Null));
    assert_eq!(paths["bars"][0]["whole"]["amount"], 2);
    let list = &result["lists"]["provider"]["rows"];
    check_rows(list, None);
    for (currency, nanos) in [("USD", 20_000), ("EUR", 30_000)] {
        let row = list
            .as_array()
            .unwrap()
            .iter()
            .find(|row| row["currency"] == currency)
            .unwrap();
        assert_eq!(row["total_nanos"], nanos);
    }
    assert_eq!(
        result["computers"],
        json!([
            {"computer":LOCAL_BOX,"name":null,"included":true},
            {"computer":PEER,"name":"Sample peer","included":true},
            {"computer":OLD,"name":"Older peer","included":false,"reason":"older_build"}
        ])
    );

    let mut samples = json!({"local_compare":local,"empty_unmanaged":empty,"fleet_paths":fleet});
    for (name, field, value, code) in [
        ("null_compare", "compare_grain", Value::Null, "malformed"),
        (
            "invalid_origin",
            "where",
            json!({"origin":[null]}),
            "invalid_filter",
        ),
        (
            "split_in_lists",
            "lists",
            json!(["model"]),
            "invalid_grouping",
        ),
        (
            "cutoff_outside_window",
            "current",
            json!({
                "from_ms":CURRENT + 1,"to_ms":CURRENT + DAY,"compare_to_ms":CURRENT
            }),
            "invalid_range",
        ),
    ] {
        let mut invalid = params();
        invalid[field] = value;
        samples[name] = capture(&mut route, 5, invalid, Some(code)).await;
    }
    route.finish().await;
    samples["paid_extras"] = credit_case().await;
    samples
}

fn request_schemas() -> Value {
    let artifact = ops::operation_schemas();
    let params = |name| {
        &artifact["operations"]
            .as_array()
            .unwrap()
            .iter()
            .find(|item| item["name"] == name)
            .unwrap()["params"]
    };
    let mut share = params(ops::OP_SHARE_READ)["oneOf"]
        .as_array()
        .unwrap()
        .iter()
        .find(|part| part["properties"]["part"]["enum"] == json!(["overview"]))
        .unwrap()
        .clone();
    share["properties"]
        .as_object_mut()
        .unwrap()
        .remove("credit_conflicts");
    share.as_object_mut().unwrap().remove("allOf");
    let mut public = params(ops::OP_OVERVIEW).clone();
    public.as_object_mut().unwrap().remove("allOf");
    public["properties"]
        .as_object_mut()
        .unwrap()
        .remove("credit_history");
    json!({"spend.overview":public, "spend.share.read":share})
}

async fn artifacts() -> [(&'static str, String); 3] {
    let pretty = |value: &Value| format!("{}\n", serde_json::to_string_pretty(value).unwrap());
    let cases = pretty(&cases().await);
    let schema = pretty(&request_schemas());
    let sums = [("cases.json", &cases), ("schema.json", &schema)]
        .map(|(name, bytes)| format!("{:x}  {name}\n", Sha256::digest(bytes)));
    [
        ("cases.json", cases),
        ("schema.json", schema),
        ("SHA256SUMS", sums.concat()),
    ]
}

#[tokio::test(flavor = "multi_thread")]
async fn spend_overview_samples_match_served_frames_and_request_schemas() {
    for (name, bytes) in artifacts().await {
        assert_eq!(
            fs::read_to_string(Path::new(DIR).join(name)).unwrap(),
            bytes,
            "{name}"
        );
    }
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "regenerates the spend overview samples and schemas"]
async fn write_spend_overview_samples() {
    let path = std::env::var_os("ASTROCYTE_OVERVIEW_VECTOR_DIR");
    let dir = path.as_deref().map_or_else(|| Path::new(DIR), Path::new);
    for (name, bytes) in artifacts().await {
        fs::write(dir.join(name), bytes).unwrap();
    }
}
