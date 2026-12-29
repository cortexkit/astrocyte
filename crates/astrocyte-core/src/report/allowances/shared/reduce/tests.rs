use chrono::{DateTime, Utc};
use chrono_tz::UTC;
use serde_json::{json, Value};

use super::*;
use crate::report::allowances::shared::{CalendarRequest, EvidenceRequest};

const BUDGET: usize = 1024 * 1024;

fn month(value: &str) -> Month {
    value.parse().unwrap()
}

fn plan(periods: Value, retained: &[RetainedUsage<'_>]) -> EvidencePlan {
    let now = "2026-03-01T00:00:00Z"
        .parse::<DateTime<Utc>>()
        .unwrap()
        .timestamp_millis();
    let calendar = CalendarRequest::through(UTC, now).unwrap();
    let part = calendar.decode_part(json!({"periods":periods})).unwrap();
    EvidencePlan::new(&calendar, [&part], retained.iter().copied(), BUDGET, 16).unwrap()
}

fn evidence(request: &EvidenceRequest, months: Value) -> Evidence {
    request.decode_part(json!({"months":months})).unwrap()
}

fn fractions(result: &SharedBilling) -> Value {
    serde_json::to_value(result.billing.part()).unwrap()
}

fn active(credential: &str, unit: &str, amount: &str, days: Value) -> Value {
    json!({"credential":credential,"state":"active","amount":amount,"unit":unit,"days":days})
}

#[test]
fn shared_reducer_ignores_unused_and_combines_one_allowance_at_numeric_amount() {
    let plan = plan(
        json!([
            {"credential":"payer","first":"2026-01","last":"2026-02"},
            {"credential":"separate","first":"2026-01","last":"2026-02"}
        ]),
        &[],
    );
    let [request] = plan.requests() else {
        panic!("expected one batch")
    };
    let a = evidence(
        request,
        json!([
            {"month":"2026-01","entries":[
                active("payer", "usd", "1", json!([["2026-01-03","600000000"],["2026-01-05","250000000"]])),
                active("separate", "request", "1", json!([["2026-01-03","2"]]))
            ]},
            {"month":"2026-02","entries":[
                active("payer", "request", "2", json!([["2026-02-01","3"]])),
                {"credential":"separate","state":"unused"}
            ]}
        ]),
    );
    let b = evidence(
        request,
        json!([
            {"month":"2026-01","entries":[
                active("payer", "usd", "1.00", json!([["2026-01-03","600000000"]])),
                {"credential":"separate","state":"unused"}
            ]},
            {"month":"2026-02","entries":[
                {"credential":"payer","state":"unused"},
                {"credential":"separate","state":"unused"}
            ]}
        ]),
    );
    let c = evidence(
        request,
        json!([
            {"month":"2026-01","entries":[
                {"credential":"payer","state":"unused"},
                {"credential":"separate","state":"unused"}
            ]},
            {"month":"2026-02","entries":[
                {"credential":"payer","state":"unused"},
                {"credential":"separate","state":"unused"}
            ]}
        ]),
    );
    let result = plan.reduce(&[vec![a], vec![b], vec![c]], []).unwrap();
    assert!(result.disputes.is_empty());
    assert_eq!(
        fractions(&result),
        json!({"time_zone":"UTC","fractions":{
            "payer":{"2026-01-03":["200000000","1200000000"],"2026-02-01":["1000000000","3000000000"]},
            "separate":{"2026-01-03":["1000000000","2000000000"]}
        }})
    );
    let key = |date: &str| {
        result
            .billing
            .day(date.parse::<DateTime<Utc>>().unwrap().timestamp_millis())
            .unwrap()
            .unwrap()
            .1
            .get_key_value("payer")
            .unwrap()
            .0
    };
    assert!(Arc::ptr_eq(
        key("2026-01-03T00:00:00Z"),
        key("2026-02-01T00:00:00Z")
    ));
    assert!(Arc::ptr_eq(
        key("2026-01-03T00:00:00Z"),
        &request.credentials()[0]
    ));
}

#[test]
fn shared_reducer_disputes_amount_unit_missing_and_removal_without_summing() {
    let plan = plan(
        json!([
            {"credential":"key","first":"2026-01","last":"2026-03"},
            {"credential":"untouched","first":"2026-01","last":"2026-03"}
        ]),
        &[],
    );
    let request = &plan.requests()[0];
    for different in [
        active(
            "key",
            "usd",
            "2",
            json!([["2026-01-01", i128::MAX.to_string()]]),
        ),
        active("key", "request", "1", json!([["2026-01-01", "1"]])),
        json!({"credential":"key","state":"missing"}),
        json!({"credential":"key","state":"removed"}),
    ] {
        let a = evidence(
            request,
            json!([
                {"month":"2026-01","entries":[active("key", "usd", "1", json!([["2026-01-01",i128::MAX.to_string()]])), {"credential":"untouched","state":"missing"}]},
                {"month":"2026-02","entries":[active("key", "usd", "1", json!([])), {"credential":"untouched","state":"missing"}]},
                {"month":"2026-03","entries":[active("key", "usd", "1", json!([["2026-03-02","500000000"]])), {"credential":"untouched","state":"missing"}]}
            ]),
        );
        let b = evidence(
            request,
            json!([
                {"month":"2026-01","entries":[different, {"credential":"untouched","state":"removed"}]},
                {"month":"2026-02","entries":[{"credential":"key","state":"removed"}, {"credential":"untouched","state":"unused"}]},
                {"month":"2026-03","entries":[{"credential":"key","state":"unused"}, {"credential":"untouched","state":"removed"}]}
            ]),
        );
        let mut computers = [vec![a], vec![b]];
        for _ in 0..2 {
            let result = plan.reduce(&computers, []).unwrap();
            assert_eq!(
                result.disputes,
                [
                    (Arc::from("key"), month("2026-01")),
                    (Arc::from("key"), month("2026-02"))
                ]
            );
            assert_eq!(
                fractions(&result),
                json!({"time_zone":"UTC","fractions":{
                    "key":{"2026-03-02":["0","500000000"]}
                }})
            );
            computers.reverse();
        }
    }
}

#[test]
fn shared_reducer_reports_agreed_usage_overflow_in_either_order() {
    let plan = plan(
        json!([{"credential":"payer","first":"2026-01","last":"2026-01"}]),
        &[],
    );
    let request = &plan.requests()[0];
    let first = evidence(
        request,
        json!([{"month":"2026-01","entries":[
            active("payer", "usd", "1", json!([["2026-01-01",i128::MAX.to_string()]]))
        ]}]),
    );
    for second_day in ["2026-01-01", "2026-01-02"] {
        let second = evidence(
            request,
            json!([{"month":"2026-01","entries":[
                active("payer", "usd", "1.00", json!([[second_day,"1"]]))
            ]}]),
        );
        // Check the day total and the month total separately.
        let mut computers = [
            vec![first
                .request()
                .decode_part(serde_json::to_value(first.part()).unwrap())
                .unwrap()],
            vec![second],
        ];
        for _ in 0..2 {
            assert!(matches!(
                plan.reduce(&computers, []),
                Err(Error::Report(ReportError::Arithmetic))
            ));
            computers.reverse();
        }
    }
}

#[test]
fn shared_reducer_retained_usage_disputes_only_with_live_participation() {
    let month = month("2026-03");
    let quantities = Days::from([(1, 1)]);
    let zero = Days::from([(1, 0)]);
    let empty = Days::new();
    let retained = [
        RetainedUsage {
            credential: "live",
            month,
            days: &quantities,
        },
        RetainedUsage {
            credential: "silent-only",
            month,
            days: &quantities,
        },
        RetainedUsage {
            credential: "zero",
            month,
            days: &zero,
        },
        RetainedUsage {
            credential: "empty",
            month,
            days: &empty,
        },
    ];
    let plan = plan(
        json!([
            {"credential":"zero","first":"2026-03","last":"2026-03"},
            {"credential":"empty","first":"2026-03","last":"2026-03"}
        ]),
        &retained,
    );
    let [request] = plan.requests() else {
        panic!("expected one batch")
    };
    assert_eq!(
        request
            .credentials()
            .iter()
            .map(AsRef::<str>::as_ref)
            .collect::<Vec<_>>(),
        ["empty", "live", "silent-only", "zero"]
    );
    let answer = |state: Value| {
        evidence(
            request,
            json!([{"month":"2026-03","entries":[
                active("empty", "usd", "1", json!([["2026-03-01","1"]])),
                state,
                {"credential":"silent-only","state":"unused"},
                active("zero", "usd", "1", json!([["2026-03-01","1"]]))
            ]}]),
        )
    };
    let expected = json!({"time_zone":"UTC","fractions":{
        "zero":{"2026-03-01":["0","1"]},
        "empty":{"2026-03-01":["0","1"]}
    }});
    // Retained usage needs no matching unit: the silent setting is unknown
    // even if the live machine metered a different unit (or had no setting).
    for state in [
        active("live", "request", "1", json!([["2026-03-01", "5"]])),
        json!({"credential":"live","state":"missing"}),
    ] {
        let result = plan.reduce(&[vec![answer(state)]], retained).unwrap();
        assert_eq!(result.disputes, [(Arc::from("live"), month)]);
        assert_eq!(fractions(&result), expected);
    }
    let result = plan.reduce(&[], retained).unwrap();
    assert!(result.disputes.is_empty());
    assert_eq!(fractions(&result), Value::Null);
}

#[test]
fn shared_reducer_rejects_an_incomplete_set() {
    let plan = plan(
        json!([
            {"credential":"key","first":"2026-01","last":"2026-01"},
            {"credential":"key","first":"2026-03","last":"2026-03"}
        ]),
        &[],
    );
    let response = evidence(
        &plan.requests()[0],
        json!([{"month":"2026-01","entries":[
            active("key", "usd", "1", json!([["2026-01-01","1"]]))
        ]}]),
    );
    let march = evidence(
        &plan.requests()[1],
        json!([{"month":"2026-03","entries":[{"credential":"key","state":"unused"}]}]),
    );
    let mut batches = [vec![response, march]];
    assert!(plan.reduce(&batches, []).is_ok());
    batches[0].reverse();
    assert!(matches!(plan.reduce(&batches, []), Err(Error::Invalid(_))));
    batches[0].remove(0);
    assert!(matches!(plan.reduce(&batches, []), Err(Error::Invalid(_))));
}
