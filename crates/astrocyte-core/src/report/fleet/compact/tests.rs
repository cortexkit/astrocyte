use std::collections::BTreeMap;

use base64::{engine::general_purpose::STANDARD, Engine as _};
use serde_json::{json, Value};

use super::super::tests::pending_plan_fixture;
use super::dictionary::{unpack_exceptional, Members};
use super::wire::{
    self, get, json as wire_json, put, take, MAX_BODY, MAX_EXPANDED, MAX_PAYLOAD, NUMERIC,
};
use super::*;
use crate::report::{
    allowances::Billing,
    overview::{check_peer, read_billed_parts, Selection, SelectionRequest, Slot},
};

const DAY: i64 = 86_400_000;
const NOW: i64 = 3 * DAY;

fn fixture(split: &str) -> (Selection, OverviewPart) {
    fixture_with_compare(split, chrono_tz::Asia::Kolkata, "day")
}

fn fixture_with_compare(
    split: &str,
    chart_zone: chrono_tz::Tz,
    compare_grain: &str,
) -> (Selection, OverviewPart) {
    let request: SelectionRequest = serde_json::from_value(json!({
        "timezone": chart_zone.name(), "grain": "day", "split": split,
        "current": {"from_ms":0,"to_ms":DAY,"compare_to_ms":DAY},
        "previous": {"from_ms":0,"to_ms":DAY,"compare_to_ms":DAY},
        "compare_grain":compare_grain, "lists":["model","workload","project_id","harness"],
        "where":{"origin":["cortexkit"]}
    }))
    .unwrap();
    let selection = request.validate().unwrap();
    let conn = pending_plan_fixture();
    let part = OverviewPart {
        selection: selection.request().clone(),
        now_ms: NOW,
        reports: read_billed_parts(
            &conn,
            &selection,
            NOW,
            &Billing::in_zone(chrono_tz::Asia::Kolkata),
        )
        .unwrap(),
    };
    (selection, part)
}

fn round_trip(part: &OverviewPart) -> OverviewPart {
    let original = serde_json::to_vec(part).unwrap();
    let encoded = part.encode_compact().unwrap();
    assert!(encoded.len() <= MAX_BODY);
    let decoded = OverviewPart::decode_compact(&encoded).unwrap();
    assert_eq!(serde_json::to_vec(&decoded).unwrap(), original);
    decoded
}

#[test]
fn compact_overview_preserves_current_reader_and_validates_with_original_context() {
    let (selection, mut part) = fixture("plan");
    let report = &part.reports[0].report;
    assert_eq!(part.reports.len(), MAX_SLOTS);
    assert!(!report.not_current.is_empty());
    assert!(!report.records.is_empty());
    assert!(report.rows.iter().any(|row| !row.fetched
        && row
            .weights
            .iter()
            .any(|w| w.numerator == 0 && w.key.record.is_some())));
    let compare = &part.reports[2];
    assert!(matches!(compare.slot, Slot::Compare));
    assert!(!compare.report.rows.is_empty());
    assert!(compare
        .report
        .rows
        .iter()
        .all(|row| row.grouping.is_empty()));
    assert!(part.reports[4]
        .report
        .rows
        .iter()
        .any(|row| row.grouping.get("workload") == Some(&None)));

    let decoded = round_trip(&part);
    check_peer(&selection, NOW, "actual-peer", &decoded).unwrap();
    part.now_ms += 1;
    let changed = round_trip(&part);
    assert_error(
        check_peer(&selection, NOW, "actual-peer", &changed),
        "overview peer echoed a different selection or clock",
    );
    part.now_ms = NOW;
    let (_, alternate) = fixture("project");
    part.selection = alternate.selection;
    let changed = round_trip(&part);
    assert_error(
        check_peer(&selection, NOW, "actual-peer", &changed),
        "overview peer echoed a different selection or clock",
    );
}

#[test]
fn compact_overview_preserves_ungrouped_hourly_compare() {
    let (selection, part) = fixture_with_compare("plan", chrono_tz::UTC, "hour");
    let decoded = round_trip(&part);
    let compare = &decoded.reports[2];
    assert!(matches!(compare.slot, Slot::Compare));
    assert!(!compare.report.rows.is_empty());
    assert!(compare.report.rows.iter().all(|row| {
        row.grouping.is_empty() && row.bucket_end_ms - row.bucket_start_ms == 3_600_000
    }));
    check_peer(&selection, NOW, "actual-peer", &decoded).unwrap();
}

#[test]
fn compact_overview_round_trips_exact_figures_and_original_unicode_paths() {
    let (_, mut part) = fixture("project");
    let common = format!("C:\\work\\{}\\..\\", "界🧭".repeat(1024));
    let a = format!("{common}é");
    let b = format!("{common}ê"); // The first differing byte is not a character boundary.
    let report = &mut part.reports[0].report;
    let mut row = report.rows.first().cloned().unwrap();
    row.grouping = BTreeMap::from([("project".into(), Some(b))]);
    row.currency = Some("EUR".into());
    row.figures.tokens.counts.input = Some(0);
    row.figures.tokens.counts.output = None;
    row.figures.tokens.counts.reasoning = Some(u64::MAX);
    row.figures.tokens.cache_write_5m = Some(0);
    row.figures.total_nanos = i64::MIN;
    row.figures.metered_nanos = i64::MAX;
    row.figures.allowance_credit_nanos = -999;
    row.figures.events_total = 0;
    row.figures.events_priced = u64::MAX;
    row.figures.events_unpriced = 17;
    row.figures.cost_sample_n = 3;
    row.figures.unknown_quantities.insert("requests".into(), 17);
    row.figures
        .units
        .push(super::super::Unit(crate::report::UnitQuantity {
            role: "custom".into(),
            unit: "request".into(),
            quantity: None,
            unknown_quantities: 19,
        }));
    row.figures.list_value.numerator = i128::MAX;
    row.figures.list_value.not_yet_valued_hours = 3;
    row.figures.list_value.base_rate_tier_untested_tokens = i64::MAX;
    row.figures.list_value.unvalued.tokens = i64::MIN;
    row.unpriced_events_by_reason
        .insert("event-reason".into(), 4);
    row.unpriced_measurements_by_reason
        .insert("measurement-reason".into(), 9);
    let mut weight = row.weights.first().cloned().unwrap();
    weight.day_start_ms = -DAY;
    weight.numerator = i128::MAX;
    let mut negative = weight.clone();
    negative.day_start_ms = 0;
    negative.numerator = i128::MIN;
    // Both ordered subtractions are representable even though summing in
    // the forward order from the residual would overflow.
    negative.numerator += 1;
    row.weights = vec![weight, negative, row.weights[0].clone()];
    row.weights[2].numerator = 0;

    let mut second = row.clone();
    second.bucket_start_ms = i64::MIN;
    second.bucket_end_ms = i64::MAX;
    second.currency = Some("USD".into());
    second.grouping.insert("project".into(), Some(a));
    second.figures.list_value.numerator = i128::MIN;
    second.weights.clear();
    report.rows.extend([row, second]);
    round_trip(&part);
}

fn assert_error<T>(result: Result<T, ReportError>, expected: &'static str) {
    match result {
        Err(ReportError::Integrity(reason)) => assert_eq!(reason, expected),
        Err(error) => panic!("expected {expected:?}, got {error:?}"),
        Ok(_) => panic!("expected {expected:?}, accepted bad share"),
    }
}

fn edit_columns(payload: &[u8], edit: impl FnOnce(&mut [Vec<u8>])) -> Vec<u8> {
    let mut data = &payload[1..];
    let mut columns = (0..NUMERIC + 3)
        .map(|_| {
            let n = get(&mut data).unwrap();
            take(&mut data, n).unwrap().to_vec()
        })
        .collect::<Vec<_>>();
    assert!(data.is_empty());
    edit(&mut columns);
    let mut out = Bytes::new(MAX_PAYLOAD, "test payload");
    out.extend(&payload[..1]).unwrap();
    for column in columns {
        put(&mut out, column.len() as u128).unwrap();
        out.extend(&column).unwrap();
    }
    out.into_vec()
}

fn decode_payload(payload: &[u8]) -> Result<OverviewPart, ReportError> {
    OverviewPart::decode_compact(&wire::compress(payload).unwrap())
}

#[test]
fn compact_overview_rejects_bad_column_lengths_masks_and_tails() {
    let (_, part) = fixture("plan");
    let payload = pack(&part).unwrap();
    assert_error(decode_payload(&[2]), "unknown compact Overview version");
    assert_error(
        decode_payload(&[1, 100, 0]),
        "truncated compact Overview column",
    );
    let mut tail = payload.clone();
    tail.push(0);
    assert_error(decode_payload(&tail), "trailing compact Overview bytes");
    assert_error(
        decode_payload(&payload[..payload.len() - 1]),
        "truncated compact Overview column",
    );

    let bad_mask = edit_columns(&payload, |cols| cols[0] = vec![1, 2, 1]);
    assert_error(
        decode_payload(&bad_mask),
        "invalid compact Overview sparse column",
    );
    let long_value = edit_columns(&payload, |cols| {
        cols[0] = [vec![0], vec![0x80; 18], vec![4]].concat();
    });
    assert_error(
        decode_payload(&long_value),
        "invalid compact Overview varint",
    );
    let trailing_column = edit_columns(&payload, |cols| {
        let (numeric, _) = wire::unpack(&payload).unwrap();
        cols[0] = [&[0], numeric[0].as_ref(), &[0]].concat();
    });
    assert_error(
        decode_payload(&trailing_column),
        "trailing compact Overview numeric column data",
    );
}

#[test]
fn compact_overview_rejects_trailing_truncated_or_over_budget_zstd() {
    let (_, part) = fixture("plan");
    let good = STANDARD.decode(part.encode_compact().unwrap()).unwrap();
    for bad in [
        &good[..good.len() - 1],
        &[good.as_slice(), &[0]].concat(),
        &[good.as_slice(), &good].concat(),
    ] {
        assert_error(
            OverviewPart::decode_compact(&STANDARD.encode(bad)),
            "invalid compact Overview zstd frame",
        );
    }
    assert_error(
        OverviewPart::decode_compact("!"),
        "invalid compact Overview base64",
    );
    assert_error(
        OverviewPart::decode_compact(&"A".repeat(MAX_BODY + 4)),
        "compact Overview base64 body exceeds limit",
    );
    // A non-single-segment frame declaring a 16 MiB window, with an empty last block.
    let wide_window = [0x28, 0xb5, 0x2f, 0xfd, 0x00, 0x70, 0x01, 0x00, 0x00];
    assert_error(
        wire::decompress(&STANDARD.encode(wide_window)),
        "invalid compact Overview zstd frame",
    );
    // A single-segment frame declares one decoded byte but has an empty last block.
    let bad_content_size = [0x28, 0xb5, 0x2f, 0xfd, 0x20, 0x01, 0x01, 0x00, 0x00];
    assert_error(
        wire::decompress(&STANDARD.encode(bad_content_size)),
        "invalid compact Overview zstd frame",
    );
    // A small-window frame can still emit more than the total payload limit.
    let mut large = vec![0x28, 0xb5, 0x2f, 0xfd, 0x00, 0x38];
    for _ in 0..MAX_PAYLOAD / (128 * 1024) {
        // A 128 KiB run-length-encoded block.
        large.extend_from_slice(&[0x02, 0x00, 0x10, 0]);
    }
    let exact = [large.as_slice(), &[0x01, 0, 0][..]].concat();
    assert_eq!(
        wire::decompress(&STANDARD.encode(exact)).unwrap().len(),
        MAX_PAYLOAD
    );
    large.extend_from_slice(&[0x0b, 0x00, 0x00, 0]); // One more decoded byte.
    assert_error(
        wire::decompress(&STANDARD.encode(large)),
        "compact Overview payload exceeds limit",
    );
}

#[test]
fn compact_overview_limits_aggregate_sparse_rows_and_weights() {
    let (_, part) = fixture("plan");
    let payload = pack(&part).unwrap();
    let oversized = edit_columns(&payload, |cols| {
        for col in &mut cols[..2] {
            let mut size = Bytes::new(32, "test size");
            put(&mut size, (MAX_EXPANDED / 2) as u128).unwrap();
            *col = size.into_vec();
        }
    });
    assert_error(
        decode_payload(&oversized),
        "compact Overview expanded columns exceed limit",
    );

    let rows = edit_columns(&payload, |cols| {
        let mut meta: Value = wire_json::decode(&cols[NUMERIC]).unwrap();
        meta[3][0][8] = json!(MAX_ROWS / 2 + 1);
        meta[3][1][8] = json!(MAX_ROWS / 2 + 1);
        cols[NUMERIC] = serde_json::to_vec(&meta).unwrap();
    });
    assert_error(decode_payload(&rows), "too many compact Overview rows");

    let weights = edit_columns(&payload, |cols| {
        // A pending plan can have row weights without any day weight in the
        // metadata. Add one there to test the limit shared by day and row weights.
        let mut meta: Value = wire_json::decode(&cols[NUMERIC]).unwrap();
        assert!(!meta[2].as_array().unwrap().is_empty());
        meta[3][0][5] = json!([[0, 0, "0"]]);
        cols[NUMERIC] = serde_json::to_vec(&meta).unwrap();
        let mut count = Bytes::new(32, "test size");
        count.extend(&[0]).unwrap();
        put(&mut count, MAX_WEIGHTS as u128).unwrap();
        cols[25] = count.into_vec();
    });
    assert_error(
        decode_payload(&weights),
        "too many compact Overview weights",
    );

    let slots = edit_columns(&payload, |cols| {
        let mut meta: Value = wire_json::decode(&cols[NUMERIC]).unwrap();
        let slots = meta[3].as_array_mut().unwrap();
        slots.push(slots[0].clone());
        cols[NUMERIC] = serde_json::to_vec(&meta).unwrap();
    });
    assert_error(decode_payload(&slots), "too many compact Overview slots");
}

#[test]
fn compact_overview_checks_numeric_overflow_in_both_directions() {
    let (_, mut part) = fixture("plan");
    let row = &mut part.reports[0].report.rows[0];
    row.figures.list_value.numerator = i128::MIN;
    row.weights[0].numerator = 1;
    assert!(matches!(
        part.encode_compact(),
        Err(ReportError::Arithmetic)
    ));

    // Keep the entire wire shape valid except for adding one to MAX. A row
    // can name several pending plans, each with its own weight.
    let row = &mut part.reports[0].report.rows[0];
    row.figures.list_value.numerator = i128::MAX;
    row.weights.truncate(1);
    row.weights[0].numerator = 0;
    let payload = pack(&part).unwrap();
    let invalid_residual = edit_columns(&payload, |cols| {
        let (numeric, _) = wire::unpack(&payload).unwrap();
        assert_eq!(numeric[28][0], 0);
        let mut out = Writer::new();
        out.exact(28, 1).unwrap();
        cols[28] = [&[0][..], &out.columns()[28], &numeric[28][1..]].concat();
    });
    assert!(matches!(
        decode_payload(&invalid_residual),
        Err(ReportError::Arithmetic)
    ));

    let bad_scale = edit_columns(&payload, |cols| {
        let mut out = Writer::new();
        out.unsigned(1, u128::MAX).unwrap();
        out.unsigned(1, u128::MAX).unwrap();
        out.unsigned(1, 0).unwrap();
        cols[1] = [&[0][..], &out.columns()[1]].concat();
    });
    assert!(matches!(
        decode_payload(&bad_scale),
        Err(ReportError::Arithmetic)
    ));
}

#[test]
fn compact_overview_budgets_every_copy_of_names_maps_and_record_ids() {
    let names = Names::unpack(br#"[[0,"name"]]"#).unwrap();
    let member = json!({"plan":"provider/plan", "plan_account":"acct", "record":{
        "provider":"provider", "ledger":"Account", "identity":"a long record identifier", "effective_from_ms":0
    }});
    let member = serde_json::to_vec(&member).unwrap();
    let members = Members::unpack(&[&b"["[..], &member, b"]"].concat()).unwrap();
    let exceptional = br#"["EUR",{}, {"unknown-kind":7},[],{"some reason":1},{},false,["path"]]"#;
    let mut bytes = Bytes::new(128, "test exceptional");
    put(&mut bytes, exceptional.len() as u128).unwrap();
    bytes.extend(exceptional).unwrap();
    let entries = unpack_exceptional(&bytes.into_vec()).unwrap();
    let mut budget = References::with_limit(member.len() + 6 + exceptional.len());
    assert_eq!(names.copy(1, &mut budget).unwrap().as_deref(), Some("name"));
    let weight = members.weight(0, 0, 0, &mut budget).unwrap();
    assert_eq!(
        weight.key.record.unwrap().identity,
        "a long record identifier"
    );
    assert_eq!(entries.copy(0, &mut budget).unwrap().2["unknown-kind"], 7);

    let over = "compact Overview reference expansion exceeds limit";
    assert_error(names.copy(1, &mut budget), over);
    assert_error(members.weight(0, 0, 0, &mut budget), over);
    assert_error(entries.copy(0, &mut budget), over);
    assert_error(
        Names::unpack("[[0,\"界\"],[1,\"語\"]]".as_bytes()),
        "invalid compact Overview name prefix",
    );

    let dictionary_expansion = serde_json::to_vec(
        &[
            (0, "x".repeat(MAX_NAME_BYTES / 33)),
            (MAX_NAME_BYTES / 33, "a".into()),
        ]
        .into_iter()
        .chain((b'b'..=b'z').map(|b| (MAX_NAME_BYTES / 33, char::from(b).to_string())))
        .chain(('à'..='î').map(|b| (MAX_NAME_BYTES / 33, b.to_string())))
        .collect::<Vec<_>>(),
    )
    .unwrap();
    assert_error(
        Names::unpack(&dictionary_expansion),
        "compact Overview reconstructed names exceed limit",
    );
}
