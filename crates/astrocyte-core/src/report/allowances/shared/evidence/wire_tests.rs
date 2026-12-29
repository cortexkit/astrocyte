use serde_json::json;

use super::*;

fn request() -> EvidenceRequest {
    EvidenceRequest::decode(
        json!({"time_zone":"UTC","first":"2024-01","last":"2024-02","credentials":["a","b"]}),
        100,
    )
    .unwrap()
}

#[test]
fn shared_evidence_bounds_distinct_keys_and_exact_units() {
    let make = |count| {
        EvidenceRequest::new(
            chrono_tz::UTC,
            "2024-01".parse().unwrap(),
            "2024-01".parse().unwrap(),
            (0..count).map(|i| format!("key-{i}")).collect(),
            usize::MAX,
        )
    };
    assert!(make(64).is_ok());
    assert!(make(65).is_err());
    let req = make(1).unwrap();
    let part = |value| {
        json!({"months":[{"month":"2024-01","entries":[{
            "credential":"key-0","state":"active","amount":"10","unit":"request",
            "days":[["2024-01-31",value]]
        }]}]})
    };
    let exact = part("0.000000001");
    let evidence = req.decode_part(exact.clone()).unwrap();
    assert_eq!(serde_json::to_value(evidence.part()).unwrap(), exact);
    for bad in ["0.0000000001", "1.0000000000", "1e3", "-0.1"] {
        assert!(req.decode_part(part(bad)).is_err(), "{bad}");
    }
}

#[test]
fn shared_evidence_request_checks_shape_and_encoded_byte_budget_before_reading() {
    use super::super::json_string_bytes;

    let reference = "reference\"\\\r\n\t\u{8}\u{c}\0\u{1f}ñ";
    let size = serde_json::to_vec(reference).unwrap().len();
    assert_eq!(json_string_bytes(reference), Some(size));
    let value =
        json!({"time_zone":"UTC","first":"2024-01","last":"2025-02","credentials":[reference]});
    assert!(EvidenceRequest::decode(value.clone(), size * 14).is_ok());
    assert!(matches!(
        EvidenceRequest::decode(value, size * 14 - 1),
        Err(Error::TooLarge)
    ));
    let request = request();
    for (field, invalid_values) in [
        (
            "credentials",
            vec![
                json!([]),
                json!(["a", "a"]),
                json!([""]),
                json!([null]),
                json!(vec!["a"; 65]),
            ],
        ),
        ("first", vec![json!("2024-03"), json!(null), json!("0-01")]),
        ("last", vec![json!("2025-03"), json!("2024-2"), json!(null)]),
        ("time_zone", vec![json!("bad/zone"), json!(null)]),
        ("origin", vec![json!("unmanaged")]),
    ] {
        for invalid in invalid_values {
            let mut value = serde_json::to_value(&request).unwrap();
            value[field] = invalid;
            assert!(
                EvidenceRequest::decode(value.clone(), usize::MAX).is_err(),
                "{value}"
            );
        }
    }
}

#[test]
fn shared_evidence_decoder_requires_exact_expected_months_credentials_and_state_shapes() {
    let request = request();
    let good = json!({"months":[
        {"month":"2024-02","entries":[{"credential":"b","state":"removed"},{"credential":"a","state":"active","amount":"1.0","unit":"usd","days":[]}]},
        {"month":"2024-01","entries":[{"credential":"b","state":"unused"},{"credential":"a","state":"missing"}]}
    ]});
    let evidence = request.decode_part(good.clone()).unwrap();
    assert_eq!(evidence.request(), &request);
    let ordered = serde_json::to_value(evidence.part()).unwrap();
    assert_eq!(ordered["months"][0]["month"], "2024-01");
    assert_eq!(
        ordered["months"][1]["entries"][0],
        good["months"][0]["entries"][1]
    );
    for bad in [
        json!([good["months"]]),
        json!({"months":null}),
        json!({}),
        json!({"months":[good["months"][0]]}),
        json!({"months":[good["months"][0], good["months"][0]]}),
        json!({"months":[["2024-02",good["months"][0]["entries"]],good["months"][1]]}),
        json!({"months":[{"month":"2024-03","entries":good["months"][0]["entries"]},good["months"][1]]}),
    ] {
        assert!(request.decode_part(bad.clone()).is_err(), "{bad}");
    }
    for bad in [
        json!(["b", "removed"]),
        json!(null),
        json!({"credential":"b","state":"unknown"}),
        json!({"credential":"b","state":"removed","days":[]}),
        json!({"credential":"c","state":"unused"}),
        json!({"credential":"a","state":"unused"}),
    ] {
        let mut reply = good.clone();
        reply["months"][0]["entries"][0] = bad;
        assert!(request.decode_part(reply.clone()).is_err(), "{reply}");
    }
    for bad in [
        json!({"credential":"a","state":"active","amount":"1","unit":"usd"}),
        json!({"credential":"a","state":"active","amount":null,"unit":"usd","days":[]}),
        json!({"credential":"a","state":"active","amount":"0","unit":"usd","days":[]}),
        json!({"credential":"a","state":"active","amount":"1","unit":"USD","days":[]}),
    ] {
        let mut reply = good.clone();
        reply["months"][0]["entries"][1] = bad;
        assert!(request.decode_part(reply.clone()).is_err(), "{reply}");
    }
}

#[test]
fn shared_evidence_decoder_checks_actual_dates_positive_quantities_and_month_total() {
    let request = request();
    let reply = |days| {
        json!({"months":[
            {"month":"2024-01","entries":[{"credential":"a","state":"unused"},{"credential":"b","state":"unused"}]},
            {"month":"2024-02","entries":[{"credential":"a","state":"active","amount":"1","unit":"usd","days":days},{"credential":"b","state":"unused"}]}
        ]})
    };
    assert!(request
        .decode_part(reply(json!([["2024-02-29", i128::MAX.to_string()]])))
        .is_ok());
    for days in [
        json!(null),
        json!([["2024-02-1", "1"]]),
        json!([["2024-01-31", "1"]]),
        json!([["2024-02-30", "1"]]),
        json!([["2024-02-01", "1"], ["2024-02-01", "1"]]),
        json!([["2024-02-01"]]),
        json!([["2024-02-01", "1", "1"]]),
        json!([["2024-02-01", 1]]),
        json!([["2024-02-01", "-1"]]),
        json!([["2024-02-01", "0"]]),
        json!([["2024-02-01", u128::MAX.to_string()]]),
    ] {
        assert!(request.decode_part(reply(days.clone())).is_err(), "{days}");
    }
    let overflow = reply(json!([
        ["2024-02-01", i128::MAX.to_string()],
        ["2024-02-02", "1"]
    ]));
    assert!(matches!(
        request.decode_part(overflow),
        Err(Error::Report(ReportError::Arithmetic))
    ));
}
