use super::*;

#[test]
fn valuation_live_rate_tiers_match_parsing_each_call_in_both_modes() {
    let mut conn = conn();
    let segment = |units: i64| json!([{"from_ms":0,"until_ms":null,"state":"value","value":{"state":"priced","units":units,"exponent":9,"currency":"USD","unit_provenance":{"kind":"stated"}}}]);
    let history = serde_json::from_value(json!({
        "source":"test","provider_id":"provider","model_id":"A","fact_prefix":"rate.","eras":[],
        "served_by_key":{
            "rate.input":segment(1_000_000_000),
            "rate.input.above_context.100":segment(3_000_000_000),
            "rate.input.mode.fast":segment(4_000_000_000),
            "rate.input.above_context.100.mode.fast":segment(8_000_000_000),
        }
    }))
    .unwrap();
    publish(&conn, &fetched(history, "provider", "A", None).unwrap(), 1).unwrap();
    for (at, quantity, mode) in [
        (1, 99, "standard"),
        (2, 101, "standard"),
        (3, 99, "fast"),
        (4, 101, "fast"),
    ] {
        let id = format!("mode-{at}");
        let request = serde_json::from_value(json!({"producer":"broca","producer_ref":id,"provider":"provider","model":"A","occurred_at_ms":at,"charge_basis":"metered_api","measurements":[{"role":"input","unit":"token","kind":"billed","source":"fixture","quantity_units":quantity,"quantity_exponent":0}]})).unwrap();
        let outcome = ingest::record_event(&mut conn, &request, 1).unwrap();
        conn.execute("INSERT INTO broca_attempt_detail(event_key,fact_id,share_index,attempt_id,step_id,attempt,outcome,content_received,response_bytes,recorded_at_ms,requested_service_tier,mode) VALUES((SELECT event_key FROM usage_event WHERE event_id=?1),?2,0,?2,1,0,'complete',1,1,1,'standard',?3)",params![outcome.event_id,id,mode]).unwrap();
    }
    prepare(&mut conn);
    let query = request(json!({"grouping":["model","alfonso"]}));
    LEGACY_CONTEXT_TIERS.set(true);
    let uncached = spend_report(&conn, &query, 10);
    LEGACY_CONTEXT_TIERS.set(false);
    let indexed = spend_report(&conn, &query, 10).unwrap();
    assert_eq!(indexed.totals[0].events_total, 4);
    assert_eq!(indexed.totals[0].valuation.row.list_value.nanos, 1_606_000);
    assert_eq!(
        serde_json::to_string(&indexed).unwrap(),
        serde_json::to_string(&uncached.unwrap()).unwrap()
    );
}
