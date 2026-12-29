use chrono::{DateTime, Utc};
use chrono_tz::{America::New_York, UTC};
use serde_json::json;

use super::*;
use crate::report::allowances::shared::{MonthSpan, Period};
use crate::report::ReportRequest;

const BUDGET: usize = 16 * 1024 * 1024;
const HEADER: usize = 16;

fn month(value: &str) -> Month {
    value.parse().unwrap()
}

fn time(value: &str) -> i64 {
    value.parse::<DateTime<Utc>>().unwrap().timestamp_millis()
}

fn period(credential: impl Into<Arc<str>>, first: &str, last: &str) -> Period {
    Period {
        credential: credential.into(),
        first: month(first),
        last: month(last),
    }
}

#[test]
fn report_calendar_uses_spending_zone_exclusive_end_and_future_windows() {
    let request = ReportRequest {
        grain: "hour".into(),
        timezone: "UTC".into(),
        from_ms: Some(time("2026-02-01T04:30:00Z")),
        to_ms: Some(time("2026-02-01T05:00:00Z")),
        ..ReportRequest::default()
    };
    let now = time("2025-12-01T00:00:00Z");
    let calendar = CalendarRequest::for_report(&request, New_York, now).unwrap();
    assert_eq!(calendar.time_zone(), New_York);
    assert_eq!(
        calendar.spans(),
        [MonthSpan {
            first: Some(month("2026-01")),
            last: month("2026-01")
        }]
    );
    let utc = CalendarRequest::for_report(&request, UTC, now).unwrap();
    assert_eq!(
        utc.spans(),
        [MonthSpan {
            first: Some(month("2026-02")),
            last: month("2026-02")
        }]
    );
}

#[test]
fn shared_credit_includes_the_month_between_repeated_midnights() {
    // At 02:31 UTC St. John's went back to October, one minute into November.
    let start = time("2009-11-01T02:00:00Z");
    let zone = chrono_tz::America::St_Johns;
    let window = |a, b| {
        CalendarRequest::for_spans(zone, [(start + a * 60_000_i64, start + b * 60_000_i64)])
            .unwrap()
    };
    for (a, b, first, last) in [
        (0_i64, 60_i64, "2009-10", "2009-11"),
        (30, 120, "2009-10", "2009-11"),
        (0, 30, "2009-10", "2009-10"),
        (30, 31, "2009-11", "2009-11"),
        (31, 90, "2009-10", "2009-10"),
        (90, 120, "2009-11", "2009-11"),
    ] {
        assert_eq!(
            window(a, b).spans(),
            [MonthSpan {
                first: Some(month(first)),
                last: month(last)
            }],
            "{a}..{b}"
        );
    }
}

#[test]
fn overview_calendar_keeps_gaps_and_merges_months_shared_by_slots() {
    let calendar = CalendarRequest::for_spans(
        UTC,
        [
            (time("2026-04-04T00:00:00Z"), time("2026-05-01T00:00:00Z")),
            (time("2026-01-29T00:00:00Z"), time("2026-02-02T00:00:00Z")),
            (time("2026-02-09T00:00:00Z"), time("2026-03-01T00:00:00Z")),
        ],
    )
    .unwrap();
    assert_eq!(
        calendar.spans(),
        [
            MonthSpan {
                first: Some(month("2026-01")),
                last: month("2026-02")
            },
            MonthSpan {
                first: Some(month("2026-04")),
                last: month("2026-04")
            },
        ]
    );
    let carried = calendar
        .decode_part(json!({"periods":[
            {"credential":"key","first":"2026-01","last":"2026-02"},
            {"credential":"key","first":"2026-04","last":"2026-04"}
        ]}))
        .unwrap();
    let plan = EvidencePlan::new(&calendar, [&carried], [], BUDGET, HEADER).unwrap();
    assert_eq!(plan.requests().len(), 2);
    assert_eq!(plan.requests()[0].last(), month("2026-02"));
    assert_eq!(plan.requests()[1].first(), month("2026-04"));
    assert!(Arc::ptr_eq(
        &plan.requests()[0].credentials()[0],
        &plan.requests()[1].credentials()[0]
    ));
}

#[test]
fn unbounded_calendar_starts_at_a_peer_candidate_and_stops_in_valuation_month() {
    let now = time("2026-04-01T01:00:00Z");
    let request = ReportRequest {
        grain: "day".into(),
        timezone: "UTC".into(),
        ..ReportRequest::default()
    };
    let calendar = CalendarRequest::for_report(&request, New_York, now).unwrap();
    assert_eq!(
        calendar.spans(),
        [MonthSpan {
            first: None,
            last: month("2026-03")
        }]
    );
    let local = CalendarPart {
        periods: vec![period("payer", "2026-02", "2026-03")],
    };
    let peer = CalendarPart {
        periods: vec![period("payer", "2026-01", "2026-02")],
    };
    let plan = EvidencePlan::new(&calendar, [&local, &peer], [], BUDGET, HEADER).unwrap();
    let reversed = EvidencePlan::new(&calendar, [&peer, &local], [], BUDGET, HEADER).unwrap();
    let [request] = plan.requests() else {
        panic!("expected one batch")
    };
    assert_eq!(request.first(), month("2026-01"));
    assert_eq!(request.last(), month("2026-03"));
    assert_eq!(reversed.requests(), plan.requests());
}

fn wire_bytes(request: &EvidenceRequest) -> usize {
    let mut params = serde_json::to_value(request).unwrap();
    params["part"] = json!("allowance_evidence");
    params["origin"] = json!("cortexkit");
    params["v"] = json!(1);
    serde_json::to_vec(&json!({"method":"spend.share.read", "params":params}))
        .unwrap()
        .len()
}

#[test]
fn canonical_evidence_batches_and_exact_total_body_limit() {
    let calendar = CalendarRequest::through(New_York, time("2026-04-23T12:00:00Z")).unwrap();
    let mut part = CalendarPart {
        periods: (0..64)
            .map(|index| period(format!("a-key-{index:02}é\"\\\u{1}"), "2025-01", "2026-03"))
            .collect(),
    };
    part.periods.push(period("tail-1", "2025-01", "2025-04"));
    part.periods.push(period("tail-2", "2025-05", "2026-03"));
    let plan = EvidencePlan::new(&calendar, [&part], [], BUDGET, HEADER).unwrap();
    let expected = [
        ("2025-01", "2026-02", 64),
        ("2025-01", "2025-04", 1),
        ("2025-05", "2026-03", 1),
        ("2026-03", "2026-03", 64),
    ];
    let actual: Vec<_> = plan
        .requests()
        .iter()
        .map(|request| (request.first(), request.last(), request.credentials().len()))
        .collect();
    assert_eq!(
        actual,
        expected.map(|(first, last, keys)| (month(first), month(last), keys))
    );

    // Use a short window here so repeated credential bytes do not dominate
    // the request-total limit being pinned by the exact serialized body sum.
    for period in &mut part.periods[..64] {
        period.last = month("2025-02");
    }
    part.periods[64].last = month("2025-01");
    part.periods[65].first = month("2025-02");
    part.periods[65].last = month("2025-02");
    // Make the second month tail long enough to make total bytes the tightest
    // bound without changing the chunk it lands in.
    part.periods[65].credential = Arc::from("z".repeat(4096));
    for (index, period) in part.periods[..64].iter_mut().enumerate() {
        period.credential = Arc::from(format!("a{index:02}\n"));
    }
    let expected_plan = EvidencePlan::new(&calendar, [&part], [], BUDGET, HEADER).unwrap();
    assert_eq!(expected_plan.requests().len(), 3);
    let limit = expected_plan.requests().iter().map(wire_bytes).sum();
    let exact = EvidencePlan::new(&calendar, [&part], [], limit, HEADER).unwrap();
    assert_eq!(exact.requests(), expected_plan.requests());
    assert!(matches!(
        EvidencePlan::new(&calendar, [&part], [], limit - 1, HEADER),
        Err(Error::TooLarge)
    ));
    part.periods[65].credential = Arc::from("z".repeat(4097));
    assert!(matches!(
        EvidencePlan::new(&calendar, [&part], [], limit, HEADER),
        Err(Error::TooLarge)
    ));
}

#[test]
fn evidence_request_frame_includes_header() {
    let calendar = CalendarRequest::through(UTC, time("2026-01-01T00:00:00Z")).unwrap();
    let part = CalendarPart {
        periods: vec![period("key\n", "2026-01", "2026-01")],
    };
    let plan = EvidencePlan::new(&calendar, [&part], [], BUDGET, HEADER).unwrap();
    let limit = wire_bytes(&plan.requests()[0]) + HEADER;
    assert!(EvidencePlan::check_calendar(&calendar, &part, limit, HEADER).is_ok());
    assert!(matches!(
        EvidencePlan::check_calendar(&calendar, &part, limit - 1, HEADER),
        Err(Error::TooLarge)
    ));
}

#[test]
fn credential_byte_limit_uses_disjoint_interval_lengths_before_batching() {
    let calendar = CalendarRequest::through(UTC, time("2026-01-01T00:00:00Z")).unwrap();
    let part = CalendarPart {
        periods: vec![period("\"".repeat(40 * 1024), "1900-01", "1999-12")],
    };
    // The string text by itself and the 86 copies in the wire batches fit;
    // the escaped credential bytes counted once per candidate month do not.
    assert!(86 * json_string_bytes(&part.periods[0].credential).unwrap() < BUDGET);
    assert!(matches!(
        EvidencePlan::check_calendar(&calendar, &part, BUDGET, HEADER),
        Err(Error::TooLarge)
    ));
    let oversized = CalendarPart {
        periods: vec![period("z".repeat(4 * 1024 * 1024), "1900-01", "1999-12")],
    };
    assert!(matches!(
        EvidencePlan::check_calendar(&calendar, &oversized, BUDGET, HEADER),
        Err(Error::TooLarge)
    ));
}

#[test]
fn union_month_bounds_include_positive_retained_candidates_in_any_order() {
    let calendar = CalendarRequest::through(UTC, time("2026-01-01T00:00:00Z")).unwrap();
    let left = CalendarPart {
        periods: vec![period("payer", "1926-01", "1975-12")],
    };
    let right = CalendarPart {
        periods: vec![period("payer", "1976-01", "2025-12")],
    };
    EvidencePlan::check_calendar(&calendar, &left, BUDGET, HEADER).unwrap();
    EvidencePlan::check_calendar(&calendar, &right, BUDGET, HEADER).unwrap();
    let none = Days::from([(1, 0)]);
    let positive = Days::from([(1, 1)]);
    let mut retained = RetainedUsage {
        credential: "payer",
        month: month("2026-01"),
        days: &none,
    };
    for parts in [[&left, &right], [&right, &left]] {
        let accepted = EvidencePlan::new(&calendar, parts, [retained], BUDGET, HEADER).unwrap();
        assert_eq!(accepted.requests().last().unwrap().last(), month("2025-12"));
        assert!(matches!(
            EvidencePlan::new(
                &calendar,
                parts,
                [RetainedUsage {
                    days: &positive,
                    ..retained
                }],
                BUDGET,
                HEADER
            ),
            Err(Error::TooLarge)
        ));
    }
    retained.month = month("2026-02");
    retained.days = &positive;
    assert!(EvidencePlan::new(&calendar, [&left, &right], [retained], BUDGET, HEADER).is_ok());
    let invalid = CalendarPart {
        periods: vec![period("payer", "1926-01", "2026-01")],
    };
    assert!(matches!(
        EvidencePlan::check_calendar(&calendar, &invalid, BUDGET, HEADER),
        Err(Error::TooLarge)
    ));
}

#[test]
fn raw_interval_limit_is_per_calendar_but_pair_limit_is_for_the_union() {
    let calendar = CalendarRequest::through(UTC, time("2026-01-01T00:00:00Z")).unwrap();
    let periods = |keys: std::ops::Range<usize>, first| CalendarPart {
        periods: keys
            .map(|id| period(format!("key-{id:04}"), first, "2026-01"))
            .collect(),
    };
    let left = periods(0..2049, "2026-01");
    let right = periods(2049..4098, "2026-01");
    EvidencePlan::check_calendar(&calendar, &left, BUDGET, HEADER).unwrap();
    EvidencePlan::check_calendar(&calendar, &right, BUDGET, HEADER).unwrap();
    assert!(EvidencePlan::new(&calendar, [&left, &right], [], BUDGET, HEADER).is_ok());
    let oversized = periods(0..4098, "2026-01");
    assert!(matches!(
        EvidencePlan::check_calendar(&calendar, &oversized, BUDGET, HEADER),
        Err(Error::TooLarge)
    ));

    let left = periods(0..512, "2020-10");
    let right = periods(512..1024, "2020-10");
    let extra = periods(1024..1025, "2026-01");
    assert!(EvidencePlan::new(&calendar, [&left, &right], [], BUDGET, HEADER).is_ok());
    for parts in [[&left, &right, &extra], [&extra, &right, &left]] {
        assert!(matches!(
            EvidencePlan::new(&calendar, parts, [], BUDGET, HEADER),
            Err(Error::TooLarge)
        ));
    }
}
