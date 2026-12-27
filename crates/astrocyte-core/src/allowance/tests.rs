use super::*;

#[test]
fn allowance_late_earlier_day_reallocates_credit() {
    let mut days = Days::from([(5, 6), (7, 8)]);
    let billed = day_fractions(10, &days);
    assert_eq!(billed[&5].apply(60), Ok(0));
    assert_eq!(billed[&7].apply(80), Ok(40));
    // The later delivery was for the earlier day: both fractions change.
    days.insert(5, 12);
    let billed = day_fractions(10, &days);
    assert_eq!(billed[&5].apply(120), Ok(20));
    assert_eq!(billed[&7].apply(80), Ok(80));
}

#[test]
fn allowance_two_computers_bill_the_same_month_but_share_days_chronologically() {
    for (peer_day, monday_nanos) in [(6, 40), (8, 0)] {
        let days = Days::from([(peer_day, 8), (7, 6)]);
        let billed = day_fractions(10, &days);
        let monday = billed[&7].apply(60).unwrap();
        assert_eq!(monday, monday_nanos);
        assert_eq!(monday + billed[&peer_day].apply(80).unwrap(), 40);
    }
}

#[test]
fn allowance_usd_and_mid_month_changes_reprice_every_day() {
    let usd = Setting {
        amount: "0.03".into(),
        unit: "usd".into(),
    };
    let days = Days::from([(1, 16_000_000), (2, 20_000_001)]);
    let fractions = day_fractions(usd.quantity().unwrap(), &days);
    assert_eq!(fractions[&1].apply(days[&1]), Ok(0));
    assert_eq!(fractions[&2].apply(days[&2]), Ok(6_000_001));
    let revised = day_fractions(10_000_000, &days);
    assert_eq!(revised[&1].apply(days[&1]), Ok(6_000_000));
    assert_eq!(revised[&2].apply(days[&2]), Ok(days[&2]));
    assert_eq!(format_quantity(6_000_001), "0.006000001");
}

#[test]
fn allowance_no_usage_keeps_the_whole_list_value() {
    assert_eq!(billed_fraction(2, 0, 0).apply(75), Ok(75));
    assert!(day_fractions(2, &Days::new()).is_empty());
}

#[test]
fn allowance_amount_is_a_positive_exact_decimal_with_canonical_precision() {
    for bad in ["0", "-1", "+1", "1e2", " 1", ".1", "1.", "1.001", "١"] {
        assert!(
            Setting {
                amount: bad.into(),
                unit: "usd".into()
            }
            .quantity()
            .is_none(),
            "{bad}"
        );
    }
    assert!(Setting {
        amount: "1.0".into(),
        unit: "request".into()
    }
    .quantity()
    .is_none());
    assert_eq!(parse_quantity("0.000000001", 9), Some(1));
    assert_eq!(parse_quantity("34256.29", 2), Some(34_256_290_000_000));
}

#[test]
fn allowance_usage_reads_exact_metered_quantities_by_local_day_for_both_credential_fields() {
    use rusqlite::params;

    let conn = crate::test_support::conn();
    let time = |text| {
        chrono::DateTime::parse_from_rfc3339(text)
            .unwrap()
            .timestamp_millis()
    };
    let dec = time("2026-01-01T04:59:59Z");
    let first = time("2026-01-01T05:00:00Z");
    let second = time("2026-01-02T05:00:00Z");
    let zone = chrono_tz::America::New_York;
    let periods = crate::budget_periods::BudgetPeriods::at(second, zone).unwrap();
    for (id, when, selected, resolved, basis) in [
        ("dec", dec, Some("key"), None, "metered_api"),
        ("selected", first, Some("key"), None, "metered_api"),
        ("resolved", second, None, Some("key"), "metered_api"),
        (
            "covered",
            second,
            Some("key"),
            None,
            "subscription_included",
        ),
        ("unknown", second, Some("key"), None, "unknown"),
        ("other", second, Some("other"), None, "metered_api"),
        ("alias", second, Some("key"), Some("other"), "metered_api"),
    ] {
        let event_key: i64 = conn.query_row(
            "INSERT INTO usage_event(event_id,producer,producer_ref,occurred_at_ms,recorded_at_ms,
                auth_selection,resolved_credential,charge_basis)
             VALUES (?1,'fixture',?1,?2,?2,?3,?4,?5) RETURNING event_key",
            params![id, when, selected, resolved, basis], |row| row.get(0),
        ).unwrap();
        conn.execute("INSERT INTO measurement(event_key,role,unit,kind,source,quantity_units,quantity_exponent)
            VALUES (?1,'input','second','billed','fixture',25,-1),
                   (?1,'output','second','billed','fixture',1,0),
                   (?1,'ignored','second','observed','fixture',99,0),
                   (?1,'input','token','billed','fixture',99,0)", [event_key]).unwrap();
    }
    let actual = read_usage(
        &conn,
        periods,
        zone,
        second,
        &BTreeMap::from([("key".into(), "second")]),
    )
    .unwrap();
    assert_eq!(
        actual["key"].days,
        Days::from([(1, 3_500_000_000), (2, 3_500_000_000)])
    );
    assert_eq!(
        actual["key"].recent_price.reserve(UNIT_SCALE, 99),
        (99, 0),
        "unpriced history is not a usable rate"
    );
}

#[test]
fn allowance_usage_finds_each_calls_hold_link_by_key() {
    let conn = crate::test_support::conn();
    let plan: Vec<String> = conn
        .prepare(&format!("EXPLAIN QUERY PLAN {}", usage::usage_sql()))
        .unwrap()
        .query_map(rusqlite::params![0, 1, "{}"], |row| row.get(3))
        .unwrap()
        .collect::<Result<_, _>>()
        .unwrap();
    assert!(
        plan.contains(&"SEARCH l USING INTEGER PRIMARY KEY (rowid=?) LEFT-JOIN".to_owned()),
        "{plan:#?}"
    );
}
