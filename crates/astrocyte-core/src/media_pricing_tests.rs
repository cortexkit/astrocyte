#[test]
fn media_token_roles_price_only_from_their_own_per_million_keys() {
    let mut conn = conn();
    let id = record(
        &mut conn,
        "media-tokens",
        ChargeBasis::MeteredApi,
        Some(700),
        vec![
            measurement("input_image", Some(250_000)),
            measurement("cached_input_image", Some(1_000_000)),
            measurement("input_video", Some(3_000_000)),
            measurement("cached_input_video", Some(2_000_000)),
            measurement("output_image", Some(500_000)),
            measurement("output_video", Some(2_000_000)),
        ],
    );
    let catalog = client(FakeCatalog::new(BTreeMap::from([
        ("rate.input".into(), rate(1_000_000_000)),
        ("rate.output".into(), rate(2_000_000_000)),
        ("rate.cache_read".into(), rate(500_000_000)),
        ("rate.input_image".into(), rate(7_000_000_000)),
        ("rate.cached_input_image".into(), rate(3_000_000_000)),
        ("rate.input_video".into(), rate(5_000_000_000)),
        ("rate.cached_input_video".into(), rate(4_000_000_000)),
        ("rate.output_image".into(), rate(8_000_000_000)),
        ("rate.output_video".into(), rate(9_000_000_000)),
    ])));
    reprice_event(&mut conn, &id, &catalog, 1_000, PricingOrigin::PricingPass).unwrap();
    let rows = conn
        .prepare(
            "SELECT role,unit,outcome,charge_nanos,json_extract(catalog_entry,'$.fact_key')
             FROM priced_charge ORDER BY role",
        )
        .unwrap()
        .query_map([], |row| {
            Ok((
                row.get::<_, String>(0)?,
                row.get::<_, String>(1)?,
                row.get::<_, String>(2)?,
                row.get::<_, i64>(3)?,
                row.get::<_, String>(4)?,
            ))
        })
        .unwrap()
        .collect::<rusqlite::Result<Vec<_>>>()
        .unwrap();
    assert_eq!(
        rows,
        vec![
            (
                "cached_input_image".into(),
                "token".into(),
                "priced".into(),
                3_000_000_000,
                "rate.cached_input_image".into(),
            ),
            (
                "cached_input_video".into(),
                "token".into(),
                "priced".into(),
                8_000_000_000,
                "rate.cached_input_video".into(),
            ),
            (
                "input_image".into(),
                "token".into(),
                "priced".into(),
                1_750_000_000,
                "rate.input_image".into(),
            ),
            (
                "input_video".into(),
                "token".into(),
                "priced".into(),
                15_000_000_000,
                "rate.input_video".into(),
            ),
            (
                "output_image".into(),
                "token".into(),
                "priced".into(),
                4_000_000_000,
                "rate.output_image".into(),
            ),
            (
                "output_video".into(),
                "token".into(),
                "priced".into(),
                18_000_000_000,
                "rate.output_video".into(),
            ),
        ]
    );
}

#[test]
fn media_token_roles_without_own_keys_stay_no_rate_despite_text_rates() {
    let mut conn = conn();
    let id = record(
        &mut conn,
        "missing-media-token-rates",
        ChargeBasis::MeteredApi,
        Some(700),
        vec![
            measurement("cached_input_image", Some(1_000_000)),
            measurement("input_video", Some(1_000_000)),
            measurement("cached_input_video", Some(1_000_000)),
            measurement("output_image", Some(1_000_000)),
            measurement("output_video", Some(1_000_000)),
        ],
    );
    // Neither image nor video borrows the text, cached-text or other media
    // prices when its own key is absent.
    let catalog = client(FakeCatalog::new(BTreeMap::from([
        ("rate.input".into(), rate(1_000_000_000)),
        ("rate.output".into(), rate(2_000_000_000)),
        ("rate.cache_read".into(), rate(500_000_000)),
        ("rate.input_image".into(), rate(7_000_000_000)),
    ])));
    reprice_event(&mut conn, &id, &catalog, 1_000, PricingOrigin::PricingPass).unwrap();
    let rows = conn
        .prepare(
            "SELECT role,outcome,charge_nanos,unpriced_reason,catalog_entry
             FROM priced_charge ORDER BY role",
        )
        .unwrap()
        .query_map([], |row| {
            let entry: Option<String> = row.get(4)?;
            Ok((
                row.get::<_, String>(0)?,
                row.get::<_, String>(1)?,
                row.get::<_, Option<i64>>(2)?,
                row.get::<_, String>(3)?,
                entry.map(|entry| serde_json::from_str::<Value>(&entry).unwrap()),
            ))
        })
        .unwrap()
        .collect::<rusqlite::Result<Vec<_>>>()
        .unwrap();
    assert_eq!(
        rows,
        vec![
            (
                "cached_input_image".into(),
                "unpriced".into(),
                None,
                "no_rate".into(),
                Some(json!({"fact_key":"rate.cached_input_image", "state":"absent"})),
            ),
            (
                "cached_input_video".into(),
                "unpriced".into(),
                None,
                "no_rate".into(),
                Some(json!({"fact_key":"rate.cached_input_video", "state":"absent"})),
            ),
            (
                "input_video".into(),
                "unpriced".into(),
                None,
                "no_rate".into(),
                Some(json!({"fact_key":"rate.input_video", "state":"absent"})),
            ),
            (
                "output_image".into(),
                "unpriced".into(),
                None,
                "no_rate".into(),
                Some(json!({"fact_key":"rate.output_image", "state":"absent"})),
            ),
            (
                "output_video".into(),
                "unpriced".into(),
                None,
                "no_rate".into(),
                Some(json!({"fact_key":"rate.output_video", "state":"absent"})),
            ),
        ]
    );
}

fn media_price_record(
    conn: &mut Connection,
    id: &str,
    selectors: Value,
    measure: &str,
    auth: Option<&str>,
) -> String {
    let wire = json!({"record_id":id,"principal":"person-a","job_id":"job-1","provider":"provider","model":"model","charge_basis":"vendor","auth_method":auth,"started_at_ms":700,"finished_at_ms":800,"status":"cancelled","selectors":selectors,"measurements":[{"role":"input_audio","unit":"second","quantity":"90","measure":measure,"source":"vendor_reply"}]});
    let record = serde_json::from_value(wire).unwrap();
    let (request, facts) = crate::media::map_record(&record).unwrap().unwrap();
    let tx = conn.transaction().unwrap();
    let outcome = crate::ingest::record_media_event_in_tx(&tx, &request, &facts, 900).unwrap();
    tx.commit().unwrap();
    outcome.event_id
}

#[test]
fn observed_only_media_ingest_does_not_queue_pricing() {
    let mut conn = conn();
    let id = media_price_record(
        &mut conn,
        "observed-ingest",
        json!({}),
        "observed",
        Some("api_key"),
    );
    assert!(pending_events(&conn, PendingRun::After(0), 10)
        .unwrap()
        .0
        .is_empty());
    assert_eq!(
        conn.query_row(
            "SELECT COUNT(*) FROM measurement WHERE kind='observed'",
            [],
            |row| row.get::<_, i64>(0)
        )
        .unwrap(),
        1
    );
    assert_eq!(enqueue_if_unpriced_in_tx(&conn, &id).unwrap(), 0);
}

#[test]
fn observed_only_media_reconciliation_does_not_queue_pricing() {
    let mut conn = conn();
    let id = media_price_record(
        &mut conn,
        "observed-reconcile",
        json!({}),
        "observed",
        Some("api_key"),
    );
    // Start with the queue empty to exercise reconciliation independently of ingest.
    conn.execute("DELETE FROM pricing_pending", []).unwrap();
    let tx = conn.transaction().unwrap();
    assert_eq!(
        reconcile_pending_range_in_tx(&tx, None, Some(&id)).unwrap(),
        0
    );
    tx.commit().unwrap();
    assert!(pending_events(&conn, PendingRun::After(0), 10)
        .unwrap()
        .0
        .is_empty());
}

#[test]
fn observed_only_media_operator_reprice_still_refuses() {
    let mut conn = conn();
    let id = media_price_record(
        &mut conn,
        "observed-reprice",
        json!({}),
        "observed",
        Some("api_key"),
    );
    let catalog = client(FakeCatalog::new(BTreeMap::new()));
    assert!(matches!(
        reprice_event(
            &mut conn,
            &id,
            &catalog,
            1_000,
            PricingOrigin::OperatorReprice
        ),
        Err(PricingError::Refused(PricingRefusal::NoMeasurementsToPrice))
    ));
    assert_eq!(
        conn.query_row("SELECT COUNT(*) FROM priced_charge", [], |row| row
            .get::<_, i64>(0))
            .unwrap(),
        0
    );
}

#[test]
fn media_transcribe_prices_90_seconds_to_6750000_nanodollars_end_to_end() {
    let mut conn = conn();
    let id = media_price_record(
        &mut conn,
        "transcribe",
        json!({}),
        "billed",
        Some("api_key"),
    );
    let catalog = client(FakeCatalog::new(BTreeMap::from([(
        "rate.input_audio.per_second".into(),
        unit_billing_rate(Some(60), json!({"kind":"none"}), json!({"kind":"none"})),
    )])));
    reprice_event(&mut conn, &id, &catalog, 1_000, PricingOrigin::PricingPass).unwrap();
    assert_eq!(unit_billing_stored(&conn).0, Some(6_750_000));
    assert_eq!(
        unit_billing_stored(&conn).1["fact_key"],
        "rate.input_audio.per_second"
    );
    assert_eq!(
        conn.query_row("SELECT terminal_status FROM usage_event", [], |row| row
            .get::<_, String>(
            0
        ))
        .unwrap(),
        "cancelled"
    );
}

/// A live call billed by session time. Every call second prices at
/// `rate.input_audio.per_second`. Seconds with the camera on also price at
/// `rate.input_video.per_second`, a camera add-on on top of the audio rate,
/// not a replacement for it. The two charges add, and each comes from its
/// own key.
#[test]
fn media_session_seconds_price_audio_and_video_from_their_own_keys() {
    let mut conn = conn();
    let wire = json!({"record_id":"live-session","principal":"person-a","job_id":"job-1","provider":"provider","model":"model","charge_basis":"vendor","auth_method":"api_key","started_at_ms":700,"finished_at_ms":800,"status":"ended","selectors":{},"measurements":[
        {"role":"input_audio","unit":"second","quantity":"120","measure":"billed","source":"vendor_reply"},
        {"role":"input_video","unit":"second","quantity":"30.5","measure":"billed","source":"vendor_reply"}]});
    let record = serde_json::from_value(wire).unwrap();
    let (request, facts) = crate::media::map_record(&record).unwrap().unwrap();
    let tx = conn.transaction().unwrap();
    let id = crate::ingest::record_media_event_in_tx(&tx, &request, &facts, 900)
        .unwrap()
        .event_id;
    tx.commit().unwrap();
    // $0.09 a minute for every call second, and $0.015 a minute for the camera.
    let per_minute = |units| {
        let mut rate =
            unit_billing_rate(Some(60), json!({"kind":"none"}), json!({"kind":"none"}));
        rate["units"] = json!(units);
        rate
    };
    let catalog = client(FakeCatalog::new(BTreeMap::from([
        ("rate.input_audio.per_second".into(), per_minute(90_000_000)),
        ("rate.input_video.per_second".into(), per_minute(15_000_000)),
    ])));
    reprice_event(&mut conn, &id, &catalog, 1_000, PricingOrigin::PricingPass).unwrap();
    let rows = conn
        .prepare(
            "SELECT role,charge_nanos,json_extract(catalog_entry,'$.fact_key')
             FROM priced_charge ORDER BY role",
        )
        .unwrap()
        .query_map([], |row| {
            Ok((
                row.get::<_, String>(0)?,
                row.get::<_, i64>(1)?,
                row.get::<_, String>(2)?,
            ))
        })
        .unwrap()
        .collect::<rusqlite::Result<Vec<_>>>()
        .unwrap();
    assert_eq!(
        rows,
        vec![
            (
                "input_audio".into(),
                180_000_000,
                "rate.input_audio.per_second".into()
            ),
            (
                "input_video".into(),
                7_625_000,
                "rate.input_video.per_second".into()
            ),
        ]
    );
    assert_eq!(
        rows.iter().map(|(_, nanos, _)| *nanos).sum::<i64>(),
        180_000_000 + 7_625_000
    );
}

/// `rate.standby.per_second` is a known unit rate. A catalog reply that
/// prices it at $0.02 per 60 seconds is accepted, not refused as an unknown role.
#[test]
fn standby_per_second_parses_with_per_60_in_a_catalog_reply() {
    let parsed = crate::catalog_client::parse_rate_key("rate.standby.per_second").unwrap();
    assert_eq!(parsed.role, "standby");
    assert_eq!(parsed.unit, Some("second"));
    assert!(parsed.selectors.is_empty());
    let mut entry = unit_billing_rate(Some(60), json!({"kind":"none"}), json!({"kind":"none"}));
    entry["units"] = json!(20_000_000);
    let facts = BTreeMap::from([("rate.standby.per_second".into(), entry)]);
    let lookup = client(FakeCatalog::new(facts.clone()))
        .get("provider", "model", 700)
        .unwrap();
    let CatalogLookup::Resolved(snapshot) = lookup else {
        panic!("standby catalog reply did not resolve: {lookup:?}");
    };
    assert_eq!(snapshot.facts, facts);
    let decoded = serde_json::from_value::<RateValue>(
        snapshot.facts["rate.standby.per_second"].clone(),
    )
    .unwrap();
    assert!(matches!(decoded, RateValue::Priced { per: Some(60), .. }));
}

/// Paused seconds on a live call price at `rate.standby.per_second`. Audio
/// seconds and camera seconds on the same call keep their own rates.
#[test]
fn media_standby_seconds_price_from_their_own_key() {
    let mut conn = conn();
    let wire = json!({"record_id":"live-standby","principal":"person-a","job_id":"job-1","provider":"provider","model":"model","charge_basis":"vendor","auth_method":"api_key","started_at_ms":700,"finished_at_ms":800,"status":"ended","selectors":{},"measurements":[
        {"role":"input_audio","unit":"second","quantity":"120","measure":"billed","source":"vendor_reply"},
        {"role":"input_video","unit":"second","quantity":"30","measure":"billed","source":"vendor_reply"},
        {"role":"standby","unit":"second","quantity":"30","measure":"billed","source":"vendor_reply"}]});
    let record = serde_json::from_value(wire).unwrap();
    let (request, facts) = crate::media::map_record(&record).unwrap().unwrap();
    let tx = conn.transaction().unwrap();
    let id = crate::ingest::record_media_event_in_tx(&tx, &request, &facts, 900)
        .unwrap()
        .event_id;
    tx.commit().unwrap();
    // $0.06, $0.015 and $0.02 a minute. 30 standby seconds at $0.02 per 60s
    // is 10,000,000 nanos.
    let per_minute = |units| {
        let mut rate =
            unit_billing_rate(Some(60), json!({"kind":"none"}), json!({"kind":"none"}));
        rate["units"] = json!(units);
        rate
    };
    let catalog = client(FakeCatalog::new(BTreeMap::from([
        ("rate.input_audio.per_second".into(), per_minute(60_000_000)),
        ("rate.input_video.per_second".into(), per_minute(15_000_000)),
        ("rate.standby.per_second".into(), per_minute(20_000_000)),
    ])));
    reprice_event(&mut conn, &id, &catalog, 1_000, PricingOrigin::PricingPass).unwrap();
    let rows = conn
        .prepare(
            "SELECT role,charge_nanos,json_extract(catalog_entry,'$.fact_key'),json_extract(catalog_entry,'$.per')
             FROM priced_charge ORDER BY role",
        )
        .unwrap()
        .query_map([], |row| {
            Ok((
                row.get::<_, String>(0)?,
                row.get::<_, i64>(1)?,
                row.get::<_, String>(2)?,
                row.get::<_, i64>(3)?,
            ))
        })
        .unwrap()
        .collect::<rusqlite::Result<Vec<_>>>()
        .unwrap();
    assert_eq!(
        rows,
        vec![
            (
                "input_audio".into(),
                120_000_000,
                "rate.input_audio.per_second".into(),
                60,
            ),
            (
                "input_video".into(),
                7_500_000,
                "rate.input_video.per_second".into(),
                60,
            ),
            (
                "standby".into(),
                10_000_000,
                "rate.standby.per_second".into(),
                60,
            ),
        ]
    );
}

/// A standby measurement with no `rate.standby.per_second` stays unpriced.
/// It does not borrow the audio or camera rate served on the same call.
#[test]
fn media_standby_without_its_rate_stays_unpriced() {
    let mut conn = conn();
    let wire = json!({"record_id":"live-standby-missing","principal":"person-a","job_id":"job-1","provider":"provider","model":"model","charge_basis":"vendor","auth_method":"api_key","started_at_ms":700,"finished_at_ms":800,"status":"ended","selectors":{},"measurements":[
        {"role":"input_audio","unit":"second","quantity":"60","measure":"billed","source":"vendor_reply"},
        {"role":"input_video","unit":"second","quantity":"30","measure":"billed","source":"vendor_reply"},
        {"role":"standby","unit":"second","quantity":"30","measure":"billed","source":"vendor_reply"}]});
    let record = serde_json::from_value(wire).unwrap();
    let (request, facts) = crate::media::map_record(&record).unwrap().unwrap();
    let tx = conn.transaction().unwrap();
    let id = crate::ingest::record_media_event_in_tx(&tx, &request, &facts, 900)
        .unwrap()
        .event_id;
    tx.commit().unwrap();
    let per_minute = |units| {
        let mut rate =
            unit_billing_rate(Some(60), json!({"kind":"none"}), json!({"kind":"none"}));
        rate["units"] = json!(units);
        rate
    };
    let catalog = client(FakeCatalog::new(BTreeMap::from([
        ("rate.input_audio.per_second".into(), per_minute(60_000_000)),
        ("rate.input_video.per_second".into(), per_minute(15_000_000)),
    ])));
    reprice_event(&mut conn, &id, &catalog, 1_000, PricingOrigin::PricingPass).unwrap();
    let rows = conn
        .prepare(
            "SELECT role,outcome,charge_nanos,unpriced_reason,
                    json_extract(catalog_entry,'$.fact_key'),
                    json_extract(catalog_entry,'$.state')
             FROM priced_charge ORDER BY role",
        )
        .unwrap()
        .query_map([], |row| {
            Ok((
                row.get::<_, String>(0)?,
                row.get::<_, String>(1)?,
                row.get::<_, Option<i64>>(2)?,
                row.get::<_, Option<String>>(3)?,
                row.get::<_, Option<String>>(4)?,
                row.get::<_, Option<String>>(5)?,
            ))
        })
        .unwrap()
        .collect::<rusqlite::Result<Vec<_>>>()
        .unwrap();
    assert_eq!(
        rows,
        vec![
            (
                "input_audio".into(),
                "priced".into(),
                Some(60_000_000),
                None,
                Some("rate.input_audio.per_second".into()),
                None,
            ),
            (
                "input_video".into(),
                "priced".into(),
                Some(7_500_000),
                None,
                Some("rate.input_video.per_second".into()),
                None,
            ),
            (
                "standby".into(),
                "unpriced".into(),
                None,
                Some("no_rate".into()),
                Some("rate.standby.per_second".into()),
                Some("absent".into()),
            ),
        ]
    );
}

/// An unknown per-second role is still refused at the catalog boundary.
#[test]
fn unknown_sleep_per_second_role_is_still_refused() {
    assert!(crate::catalog_client::parse_rate_key("rate.sleep.per_second").is_err());
    let facts = BTreeMap::from([(
        "rate.sleep.per_second".into(),
        unit_billing_rate(Some(60), json!({"kind":"none"}), json!({"kind":"none"})),
    )]);
    let lookup = client(FakeCatalog::new(facts)).get("provider", "model", 700);
    assert!(matches!(
        lookup,
        Err(crate::catalog_client::CatalogClientError::UnrecognizedRateFact { ref fact_key, .. })
            if fact_key == "rate.sleep.per_second"
    ));
}

/// A text-to-speech job whose vendor bills input characters but reports no
/// billed count: the provider counts the text it sent and reports that count
/// as `request_derived` (media contract 0.1.6). It prices like any billed
/// quantity, while the vendor's own header, sent as an observed reading,
/// stays stored and unpriced.
#[test]
fn media_request_derived_characters_price_and_observed_credits_do_not() {
    let mut conn = conn();
    let wire = json!({"record_id":"speech","principal":"person-a","job_id":"job-1","provider":"provider","model":"model","charge_basis":"vendor","auth_method":"api_key","started_at_ms":700,"finished_at_ms":800,"status":"done","selectors":{},"measurements":[
        {"role":"input","unit":"character","quantity":"39","measure":"billed","source":"request_derived"},
        {"role":"input","unit":"credit","quantity":"20","measure":"observed","source":"vendor_reply"}
    ]});
    let record = serde_json::from_value(wire).unwrap();
    let (request, facts) = crate::media::map_record(&record).unwrap().unwrap();
    let tx = conn.transaction().unwrap();
    let id = crate::ingest::record_media_event_in_tx(&tx, &request, &facts, 900)
        .unwrap()
        .event_id;
    tx.commit().unwrap();
    // $0.04 per 1,000 characters.
    let mut per_character = rate(40_000_000);
    per_character["per"] = json!(1_000);
    per_character["increment"] = json!({"kind":"none"});
    per_character["minimum_quantity"] = json!({"kind":"none"});
    let catalog = client(FakeCatalog::new(BTreeMap::from([(
        "rate.input.per_character".into(),
        per_character,
    )])));
    reprice_event(&mut conn, &id, &catalog, 1_000, PricingOrigin::PricingPass).unwrap();
    let charges: Vec<(String, Option<i64>)> = conn
        .prepare("SELECT unit,charge_nanos FROM priced_charge ORDER BY unit")
        .unwrap()
        .query_map([], |row| Ok((row.get(0)?, row.get(1)?)))
        .unwrap()
        .collect::<Result<_, _>>()
        .unwrap();
    assert_eq!(charges, vec![("character".into(), Some(1_560_000))]);
    let sources: Vec<(String, String, String)> = conn
        .prepare("SELECT unit,kind,source FROM measurement ORDER BY unit")
        .unwrap()
        .query_map([], |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)))
        .unwrap()
        .collect::<Result<_, _>>()
        .unwrap();
    assert_eq!(
        sources,
        vec![
            ("character".into(), "billed".into(), "request_derived".into()),
            ("credit".into(), "observed".into(), "vendor_reply".into()),
        ]
    );
}

/// The contract bills a request-derived count only on a finished job, so a
/// failed job that claims one is refused as a record, never priced.
#[test]
fn media_request_derived_billing_on_a_failed_job_is_refused() {
    let wire = json!({"record_id":"speech","principal":"person-a","job_id":"job-1","provider":"provider","model":"model","charge_basis":"vendor","auth_method":"api_key","started_at_ms":700,"finished_at_ms":800,"status":"failed","failure":{"code":"engine_crashed","class":"transient","message":"stopped"},"selectors":{},"measurements":[
        {"role":"input","unit":"character","quantity":"39","measure":"billed","source":"request_derived"}
    ]});
    let record = serde_json::from_value(wire).unwrap();
    let error = crate::media::map_record(&record).unwrap_err();
    assert!(error.contains("status"), "{error}");
}

#[test]
fn media_observed_quantities_stay_stored_and_never_priced() {
    let mut conn = conn();
    let id = media_price_record(
        &mut conn,
        "observed",
        json!({}),
        "observed",
        Some("api_key"),
    );
    let catalog = client(FakeCatalog::new(BTreeMap::from([(
        "rate.input_audio.per_second".into(),
        unit_billing_rate(Some(60), json!({"kind":"none"}), json!({"kind":"none"})),
    )])));
    assert!(matches!(
        reprice_event(&mut conn, &id, &catalog, 1_000, PricingOrigin::PricingPass),
        Err(PricingError::Refused(PricingRefusal::NoMeasurementsToPrice))
    ));
    assert_eq!(
        conn.query_row("SELECT count(*) FROM priced_charge", [], |row| row
            .get::<_, i64>(0))
            .unwrap(),
        0
    );
    assert_eq!(
        conn.query_row(
            "SELECT quantity_units FROM measurement WHERE kind='observed'",
            [],
            |row| row.get::<_, i64>(0)
        )
        .unwrap(),
        90
    );
}

#[test]
fn media_stored_selectors_and_speed_mode_choose_only_exact_keyed_rates() {
    for (selectors, expected) in [
        (
            json!({"quality":"high","size":"large","speed_mode":"fast"}),
            Some(6_750_000),
        ),
        (
            json!({"quality":"unknown","size":"large","speed_mode":"fast"}),
            None,
        ),
        (json!({"speed_mode":"default"}), Some(13_500_000)),
    ] {
        let mut conn = conn();
        let id = media_price_record(
            &mut conn,
            "selected",
            selectors.clone(),
            "billed",
            Some("api_key"),
        );
        let exact = unit_billing_rate(Some(60), json!({"kind":"none"}), json!({"kind":"none"}));
        let mut base = exact.clone();
        base["units"] = json!(9_000_000);
        let key = "rate.input_audio.per_second.size.large.quality.high.mode.fast";
        let catalog = client(FakeCatalog::new(BTreeMap::from([
            (key.into(), exact),
            ("rate.input_audio.per_second".into(), base),
        ])));
        reprice_event(&mut conn, &id, &catalog, 1_000, PricingOrigin::PricingPass).unwrap();
        let (charge, entry) = unit_billing_stored(&conn);
        assert_eq!(charge, expected, "{selectors}");
        if expected == Some(6_750_000) {
            assert_eq!(entry["fact_key"], key);
        }
    }
}

#[test]
fn media_charge_basis_uses_only_vendor_auth_method() {
    for (auth, basis) in [
        (Some("api_key"), "metered_api"),
        (Some("oauth"), "subscription_included"),
        (None, "unknown"),
    ] {
        let mut conn = conn();
        media_price_record(&mut conn, "basis", json!({}), "billed", auth);
        assert_eq!(
            conn.query_row("SELECT charge_basis FROM usage_event", [], |row| row
                .get::<_, String>(0))
                .unwrap(),
            basis
        );
    }
}

#[test]
fn media_conflicting_mode_aliases_preserve_facts_and_price_neither_rate() {
    for (mode, speed_mode, conflict) in [
        ("slow", "fast", true),
        ("fast", "default", true),
        ("fast", "fast", false),
        ("default", "default", false),
    ] {
        let mut conn = conn();
        let selectors = json!({"mode":mode,"speed_mode":speed_mode});
        let record = serde_json::from_value(json!({
            "record_id":"mode-aliases", "principal":"person-a", "job_id":"job-1",
            "provider":"provider", "model":"model", "charge_basis":"vendor",
            "auth_method":"api_key", "started_at_ms":700,"finished_at_ms":800,
            "status":"done", "selectors":selectors,
            "measurements":[
                {"role":"input_audio","unit":"second","quantity":"90","measure":"billed","source":"vendor_reply"},
                {"role":"input","unit":"token","quantity":"90","measure":"billed","source":"vendor_reply"}
            ]
        })).unwrap();
        let (request, facts) = crate::media::map_record(&record).unwrap().unwrap();
        let tx = conn.transaction().unwrap();
        let id = crate::ingest::record_media_event_in_tx(&tx, &request, &facts, 900)
            .unwrap()
            .event_id;
        tx.commit().unwrap();
        let mut rates = BTreeMap::new();
        for suffix in ["", ".mode.fast", ".mode.slow"] {
            rates.insert(
                format!("rate.input_audio.per_second{suffix}"),
                unit_billing_rate(Some(60), json!({"kind":"none"}), json!({"kind":"none"})),
            );
            rates.insert(
                format!("rate.input{suffix}"),
                unit_billing_rate(None, json!({"kind":"none"}), json!({"kind":"none"})),
            );
        }
        reprice_event(
            &mut conn,
            &id,
            &client(FakeCatalog::new(rates)),
            1_000,
            PricingOrigin::PricingPass,
        )
        .unwrap();
        let stored: String = conn
            .query_row("SELECT media_facts FROM usage_event", [], |row| row.get(0))
            .unwrap();
        assert_eq!(
            serde_json::from_str::<Value>(&stored).unwrap()["selectors"],
            selectors
        );
        let mut query = conn
            .prepare("SELECT outcome,unpriced_reason,charge_nanos,catalog_entry FROM priced_charge")
            .unwrap();
        let rows = query
            .query_map([], |row| {
                Ok((
                    row.get::<_, String>(0)?,
                    row.get::<_, Option<String>>(1)?,
                    row.get::<_, Option<i64>>(2)?,
                    row.get::<_, Option<String>>(3)?,
                ))
            })
            .unwrap()
            .collect::<Result<Vec<_>, _>>()
            .unwrap();
        assert_eq!(rows.len(), 2);
        if conflict {
            assert!(
                rows.iter().all(|row| row.0 == "unpriced"),
                "conflicting selectors priced a measurement: {rows:?}"
            );
        } else {
            let mut amounts = rows.iter().map(|row| row.2).collect::<Vec<_>>();
            amounts.sort_unstable();
            assert_eq!(amounts, [Some(405), Some(6_750_000)]);
        }
        for (outcome, reason, amount, entry) in rows {
            if conflict {
                assert_eq!(outcome, "unpriced", "{selectors}");
                assert_eq!(reason.as_deref(), Some("no_rate"));
                assert_eq!(amount, None);
                let entry: Value =
                    serde_json::from_str(&entry.expect("conflict is explained")).unwrap();
                assert_eq!(entry["state"], "selector_conflict");
                assert_eq!(entry["selectors"], selectors);
            } else {
                assert_eq!(outcome, "priced", "{selectors}");
                assert_eq!(reason, None);
                assert!(matches!(amount, Some(405 | 6_750_000)));
            }
        }
    }
}
fn media_unit_record(
    conn: &mut Connection,
    id: &str,
    role: &str,
    unit: &str,
    quantity: &str,
    selectors: Value,
) -> String {
    let wire = json!({"record_id":id,"principal":"person-a","job_id":"job-1","provider":"provider","model":"model","charge_basis":"vendor","auth_method":"api_key","started_at_ms":700,"finished_at_ms":800,"status":"done","selectors":selectors,"measurements":[{"role":role,"unit":unit,"quantity":quantity,"measure":"billed","source":"vendor_reply"}]});
    let record = serde_json::from_value(wire).unwrap();
    let (request, facts) = crate::media::map_record(&record).unwrap().unwrap();
    let tx = conn.transaction().unwrap();
    let event_id = crate::ingest::record_media_event_in_tx(&tx, &request, &facts, 900)
        .unwrap()
        .event_id;
    tx.commit().unwrap();
    event_id
}

fn media_unpriced_head(conn: &Connection) -> (String, Value) {
    let (reason, entry): (Option<String>, Option<String>) = conn
        .query_row(
            "SELECT unpriced_reason,catalog_entry FROM priced_charge",
            [],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .unwrap();
    (
        reason.unwrap(),
        serde_json::from_str(&entry.unwrap()).unwrap(),
    )
}
/// A Wan-like video record prices at its exact resolution key, and a record
/// stating an unserved resolution stays unpriced instead of falling back to
/// another resolution or the base rate.
#[test]
fn media_video_per_video_resolution_selects_exact_key_without_fallback() {
    let mut rate_720p =
        unit_billing_rate(Some(1), json!({"kind":"none"}), json!({"kind":"none"}));
    rate_720p["units"] = json!(500_000_000);
    let mut rate_1080p = rate_720p.clone();
    rate_1080p["units"] = json!(1_000_000_000);
    let both = client(FakeCatalog::new(BTreeMap::from([
        (
            "rate.output_video.per_video.resolution.720p".into(),
            rate_720p.clone(),
        ),
        (
            "rate.output_video.per_video.resolution.1080p".into(),
            rate_1080p,
        ),
    ])));
    let mut conn_720p = conn();
    let id_720p = media_unit_record(
        &mut conn_720p,
        "wan-720p",
        "output_video",
        "video",
        "1",
        json!({"resolution":"720p"}),
    );
    reprice_event(&mut conn_720p, &id_720p, &both, 1_000, PricingOrigin::PricingPass).unwrap();
    let (charge, entry) = unit_billing_stored(&conn_720p);
    assert_eq!(charge, Some(500_000_000));
    assert_eq!(
        entry["fact_key"],
        "rate.output_video.per_video.resolution.720p"
    );

    // The same 1080p record against a catalog serving only the 720p price and
    // the base rate is unpriced: neither sibling nor base may stand in.
    let mut base = rate_720p.clone();
    base["units"] = json!(250_000_000);
    let without_1080p = client(FakeCatalog::new(BTreeMap::from([
        ("rate.output_video.per_video".into(), base),
        (
            "rate.output_video.per_video.resolution.720p".into(),
            rate_720p,
        ),
    ])));
    let mut conn_1080p = conn();
    let id_1080p = media_unit_record(
        &mut conn_1080p,
        "wan-1080p",
        "output_video",
        "video",
        "1",
        json!({"resolution":"1080p"}),
    );
    reprice_event(
        &mut conn_1080p,
        &id_1080p,
        &without_1080p,
        1_000,
        PricingOrigin::PricingPass,
    )
    .unwrap();
    let (reason, entry) = media_unpriced_head(&conn_1080p);
    assert_eq!(reason, "no_rate");
    assert_eq!(
        entry["fact_key"],
        "rate.output_video.per_video.resolution.1080p"
    );
    assert_eq!(entry["state"], "absent");
}
/// Megapixels can be fractional. 2.36 megapixels at $0.05 each prices exactly
/// through the decimal path and the single money rounding site.
#[test]
fn media_megapixel_fractional_quantity_prices_exactly() {
    let mut per_megapixel =
        unit_billing_rate(Some(1), json!({"kind":"none"}), json!({"kind":"none"}));
    per_megapixel["units"] = json!(50_000_000);
    let catalog = client(FakeCatalog::new(BTreeMap::from([(
        "rate.output_image.per_megapixel".into(),
        per_megapixel,
    )])));
    let mut conn = conn();
    let id = media_unit_record(
        &mut conn,
        "mp",
        "output_image",
        "megapixel",
        "2.36",
        json!({}),
    );
    reprice_event(&mut conn, &id, &catalog, 1_000, PricingOrigin::PricingPass).unwrap();
    let (charge, entry) = unit_billing_stored(&conn);
    assert_eq!(charge, Some(118_000_000));
    assert_eq!(entry["fact_key"], "rate.output_image.per_megapixel");
    assert_eq!(entry["raw_quantity"], json!({"units":236,"exponent":-2}));
    assert_eq!(
        entry["priced_quantity"],
        json!({"units":236,"exponent":-2})
    );
}

/// An unknown unit is refused at the catalog boundary, never priced.
#[test]
fn unknown_per_frame_unit_is_still_refused() {
    assert!(crate::catalog_client::parse_rate_key("rate.output_video.per_frame").is_err());
    assert!(
        crate::catalog_client::parse_rate_key("rate.output_video.per_frame.resolution.720p")
            .is_err()
    );
    let facts = BTreeMap::from([("rate.output_video.per_frame".into(), rate(1_000))]);
    let lookup = client(FakeCatalog::new(facts)).get("provider", "model", 700);
    assert!(matches!(
        lookup,
        Err(crate::catalog_client::CatalogClientError::UnrecognizedRateFact { .. })
    ));
}
/// A FLUX-like image record prices at its resolution-qualified per-image key.
#[test]
fn media_image_per_image_with_resolution_selector_prices() {
    let mut variant =
        unit_billing_rate(Some(1), json!({"kind":"none"}), json!({"kind":"none"}));
    variant["units"] = json!(60_000_000);
    let mut base = variant.clone();
    base["units"] = json!(30_000_000);
    let catalog = client(FakeCatalog::new(BTreeMap::from([
        ("rate.output_image.per_image".into(), base),
        (
            "rate.output_image.per_image.resolution.1_5k".into(),
            variant,
        ),
    ])));
    let mut conn = conn();
    let id = media_unit_record(
        &mut conn,
        "flux",
        "output_image",
        "image",
        "2",
        json!({"resolution":"1_5k"}),
    );
    reprice_event(&mut conn, &id, &catalog, 1_000, PricingOrigin::PricingPass).unwrap();
    let (charge, entry) = unit_billing_stored(&conn);
    assert_eq!(charge, Some(120_000_000));
    assert_eq!(
        entry["fact_key"],
        "rate.output_image.per_image.resolution.1_5k"
    );
}

/// A Kling-like video record prices its seconds at the audio-qualified key,
/// proving an existing unit works with a new selector name.
#[test]
fn media_video_per_second_with_audio_selector_prices() {
    let mut variant =
        unit_billing_rate(Some(60), json!({"kind":"none"}), json!({"kind":"none"}));
    variant["units"] = json!(9_000_000);
    let mut base = variant.clone();
    base["units"] = json!(4_500_000);
    let catalog = client(FakeCatalog::new(BTreeMap::from([
        ("rate.output_video.per_second".into(), base),
        ("rate.output_video.per_second.audio.on".into(), variant),
    ])));
    let mut conn = conn();
    let id = media_unit_record(
        &mut conn,
        "kling",
        "output_video",
        "second",
        "60",
        json!({"audio":"on"}),
    );
    reprice_event(&mut conn, &id, &catalog, 1_000, PricingOrigin::PricingPass).unwrap();
    let (charge, entry) = unit_billing_stored(&conn);
    assert_eq!(charge, Some(9_000_000));
    assert_eq!(entry["fact_key"], "rate.output_video.per_second.audio.on");
}
/// Fish Audio-like text prices per UTF-8 byte: 500 bytes at $0.02 per 1,000.
#[test]
fn media_text_per_utf8_byte_prices() {
    let mut per_byte =
        unit_billing_rate(Some(1_000), json!({"kind":"none"}), json!({"kind":"none"}));
    per_byte["units"] = json!(20_000_000);
    let catalog = client(FakeCatalog::new(BTreeMap::from([(
        "rate.input.per_utf8_byte".into(),
        per_byte,
    )])));
    let mut conn = conn();
    let id = media_unit_record(
        &mut conn,
        "fish",
        "input",
        "utf8_byte",
        "500",
        json!({}),
    );
    reprice_event(&mut conn, &id, &catalog, 1_000, PricingOrigin::PricingPass).unwrap();
    let (charge, entry) = unit_billing_stored(&conn);
    assert_eq!(charge, Some(10_000_000));
    assert_eq!(entry["fact_key"], "rate.input.per_utf8_byte");
}

/// Inworld-like text prices per UTF-16 code unit: 250 units at $0.01 per 100.
#[test]
fn media_text_per_utf16_unit_prices() {
    let mut per_unit =
        unit_billing_rate(Some(100), json!({"kind":"none"}), json!({"kind":"none"}));
    per_unit["units"] = json!(1_000_000);
    let catalog = client(FakeCatalog::new(BTreeMap::from([(
        "rate.input.per_utf16_unit".into(),
        per_unit,
    )])));
    let mut conn = conn();
    let id = media_unit_record(
        &mut conn,
        "inworld",
        "input",
        "utf16_unit",
        "250",
        json!({}),
    );
    reprice_event(&mut conn, &id, &catalog, 1_000, PricingOrigin::PricingPass).unwrap();
    let (charge, entry) = unit_billing_stored(&conn);
    assert_eq!(charge, Some(2_500_000));
    assert_eq!(entry["fact_key"], "rate.input.per_utf16_unit");
}

/// One unit never prices at another's rate: a character count against only a
/// UTF-8-byte price stays unpriced.
#[test]
fn character_record_never_prices_at_utf8_byte_rate() {
    let mut per_byte =
        unit_billing_rate(Some(1_000), json!({"kind":"none"}), json!({"kind":"none"}));
    per_byte["units"] = json!(20_000_000);
    let catalog = client(FakeCatalog::new(BTreeMap::from([(
        "rate.input.per_utf8_byte".into(),
        per_byte,
    )])));
    let mut conn = conn();
    let id = media_unit_record(&mut conn, "chars", "input", "character", "10", json!({}));
    reprice_event(&mut conn, &id, &catalog, 1_000, PricingOrigin::PricingPass).unwrap();
    let (reason, entry) = media_unpriced_head(&conn);
    assert_eq!(reason, "no_rate");
    assert_eq!(entry["fact_key"], "rate.input.per_character");
    assert_eq!(entry["state"], "absent");
}

/// A GPT-Live call record as Voice and Media writes it: vendor-reported audio
/// and standby seconds, plus the camera seconds the phone measured, which the
/// vendor never reports and so arrive as `caller_reported`.
fn gpt_live_record(id: &str, measurements: Value, incomplete: bool) -> Value {
    let mut wire = json!({"record_id":id,"principal":"person-a","call_id":"call-1","provider":"openai","model":"gpt-live-1.2","charge_basis":"vendor","auth_method":"api_key","started_at_ms":700,"finished_at_ms":800,"status":"ended","selectors":{},"measurements":measurements});
    if incomplete {
        wire["incomplete"] = json!(true);
    }
    wire
}

/// Model Catalog's served GPT-Live rates: $0.05 a minute of audio, $0.02 a
/// minute of camera on top of the audio, and $0.02 a minute of standby.
fn gpt_live_catalog() -> CatalogClient {
    let per_minute = |units| {
        let mut rate =
            unit_billing_rate(Some(60), json!({"kind":"none"}), json!({"kind":"none"}));
        rate["units"] = json!(units);
        rate
    };
    // The fake serves its facts under one model key; serve them as Model
    // Catalog does, under the record's provider and model.
    let catalog = FakeCatalog::new(BTreeMap::new());
    catalog.response.lock().unwrap().models = BTreeMap::from([(
        "openai/gpt-live-1.2".into(),
        BTreeMap::from([
            ("rate.input_audio.per_second".into(), per_minute(50_000_000)),
            ("rate.input_video.per_second".into(), per_minute(20_000_000)),
            ("rate.standby.per_second".into(), per_minute(20_000_000)),
        ]),
    )]);
    client(catalog)
}

fn record_gpt_live(conn: &mut Connection, wire: Value) -> String {
    let record = serde_json::from_value(wire).unwrap();
    let (request, facts) = crate::media::map_record(&record).unwrap().unwrap();
    let tx = conn.transaction().unwrap();
    let outcome = crate::ingest::record_media_event_in_tx(&tx, &request, &facts, 900).unwrap();
    assert_eq!(
        outcome.disposition,
        crate::ingest::RecordDisposition::Recorded
    );
    tx.commit().unwrap();
    outcome.event_id
}

/// `(role, kind, source)` of every stored measurement, by role.
fn stored_sources(conn: &Connection) -> Vec<(String, String, String)> {
    conn.prepare("SELECT role,kind,source FROM measurement ORDER BY role")
        .unwrap()
        .query_map([], |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)))
        .unwrap()
        .collect::<rusqlite::Result<_>>()
        .unwrap()
}

/// `(role, charge_nanos, fact_key)` of every priced charge, by role.
fn priced_by_key(conn: &Connection) -> Vec<(String, Option<i64>, String)> {
    conn.prepare(
        "SELECT role,charge_nanos,json_extract(catalog_entry,'$.fact_key')
         FROM priced_charge ORDER BY role",
    )
    .unwrap()
    .query_map([], |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)))
    .unwrap()
    .collect::<rusqlite::Result<_>>()
    .unwrap()
}

/// Camera seconds measured by the phone (`caller_reported`, added in media
/// contract 0.2.2) are stored with that source unchanged and price from
/// `rate.input_video.per_second`, beside the audio and standby charges from
/// their own keys.
#[test]
fn media_gpt_live_caller_reported_camera_seconds_record_and_price() {
    let mut conn = conn();
    let id = record_gpt_live(
        &mut conn,
        gpt_live_record(
            "gpt-live",
            json!([
                {"role":"input_audio","unit":"second","quantity":"60","measure":"billed","source":"vendor_reply"},
                {"role":"input_video","unit":"second","quantity":"30","measure":"billed","source":"caller_reported"},
                {"role":"standby","unit":"second","quantity":"30","measure":"billed","source":"vendor_reply"}
            ]),
            false,
        ),
    );
    assert_eq!(
        stored_sources(&conn),
        vec![
            ("input_audio".into(), "billed".into(), "vendor_reply".into()),
            ("input_video".into(), "billed".into(), "caller_reported".into()),
            ("standby".into(), "billed".into(), "vendor_reply".into()),
        ]
    );
    reprice_event(
        &mut conn,
        &id,
        &gpt_live_catalog(),
        1_000,
        PricingOrigin::PricingPass,
    )
    .unwrap();
    assert_eq!(
        priced_by_key(&conn),
        vec![
            (
                "input_audio".into(),
                Some(50_000_000),
                "rate.input_audio.per_second".into()
            ),
            (
                "input_video".into(),
                Some(10_000_000),
                "rate.input_video.per_second".into()
            ),
            (
                "standby".into(),
                Some(10_000_000),
                "rate.standby.per_second".into()
            ),
        ]
    );
    let explained = crate::report::explain_charge(
        &conn,
        &crate::report::ChargeExplainRequest { event_id: id },
    )
    .unwrap();
    assert!(!explained.event.incomplete);
    let video = explained
        .measurements
        .iter()
        .find(|explained| explained.measurement.role == "input_video")
        .unwrap();
    assert_eq!(video.measurement.source, "caller_reported");
    assert_eq!(video.charges[0].charge_nanos, Some(10_000_000));
}

/// Without the phone's camera time the call's record has no `input_video`
/// and says `incomplete: true`. It still records, its audio and standby
/// price, and the incomplete mark stays in the stored media facts and the
/// charge explanation.
#[test]
fn media_gpt_live_without_camera_time_records_incomplete_and_prices_audio() {
    let mut conn = conn();
    let id = record_gpt_live(
        &mut conn,
        gpt_live_record(
            "gpt-live-no-video",
            json!([
                {"role":"input_audio","unit":"second","quantity":"60","measure":"billed","source":"vendor_reply"},
                {"role":"standby","unit":"second","quantity":"30","measure":"billed","source":"vendor_reply"}
            ]),
            true,
        ),
    );
    reprice_event(
        &mut conn,
        &id,
        &gpt_live_catalog(),
        1_000,
        PricingOrigin::PricingPass,
    )
    .unwrap();
    assert_eq!(
        priced_by_key(&conn),
        vec![
            (
                "input_audio".into(),
                Some(50_000_000),
                "rate.input_audio.per_second".into()
            ),
            (
                "standby".into(),
                Some(10_000_000),
                "rate.standby.per_second".into()
            ),
        ]
    );
    let facts: String = conn
        .query_row("SELECT media_facts FROM usage_event", [], |row| row.get(0))
        .unwrap();
    assert_eq!(serde_json::from_str::<Value>(&facts).unwrap()["incomplete"], true);
    let explained = crate::report::explain_charge(
        &conn,
        &crate::report::ChargeExplainRequest { event_id: id },
    )
    .unwrap();
    assert!(explained.event.incomplete);
}

/// The contract also allows `caller_reported` as an observed reading. It is
/// stored as observed with its source and is never charged.
#[test]
fn media_observed_caller_reported_seconds_are_stored_and_never_charged() {
    let mut conn = conn();
    let id = record_gpt_live(
        &mut conn,
        gpt_live_record(
            "gpt-live-observed",
            json!([
                {"role":"input_video","unit":"second","quantity":"30","measure":"observed","source":"caller_reported"}
            ]),
            false,
        ),
    );
    assert_eq!(
        stored_sources(&conn),
        vec![(
            "input_video".into(),
            "observed".into(),
            "caller_reported".into()
        )]
    );
    assert!(matches!(
        reprice_event(
            &mut conn,
            &id,
            &gpt_live_catalog(),
            1_000,
            PricingOrigin::PricingPass
        ),
        Err(PricingError::Refused(PricingRefusal::NoMeasurementsToPrice))
    ));
    assert_eq!(
        conn.query_row("SELECT count(*) FROM priced_charge", [], |row| row
            .get::<_, i64>(0))
            .unwrap(),
        0
    );
}
