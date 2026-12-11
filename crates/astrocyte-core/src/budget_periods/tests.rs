use super::*;
use chrono::DateTime;
use chrono_tz::{America, Asia, Europe};

fn ms(rfc3339: &str) -> i64 {
    DateTime::parse_from_rfc3339(rfc3339)
        .unwrap()
        .timestamp_millis()
}

fn period(start: &str, reset: &str) -> PeriodBounds {
    PeriodBounds {
        start_ms: ms(start),
        resets_at_ms: ms(reset),
    }
}

#[test]
fn madrid_spring_day_resets_at_the_next_local_midnight() {
    let expected = period("2024-03-30T23:00:00Z", "2024-03-31T22:00:00Z");
    for instant in [expected.start_ms, expected.resets_at_ms - 1] {
        assert_eq!(
            BudgetPeriods::at(instant, Europe::Madrid).map(|p| p.day),
            Some(expected)
        );
    }
    let next = BudgetPeriods::at(expected.resets_at_ms, Europe::Madrid).unwrap();
    assert_eq!(
        next.day,
        period("2024-03-31T22:00:00Z", "2024-04-01T22:00:00Z")
    );
}

#[test]
fn madrid_autumn_day_contains_both_occurrences_of_the_repeated_hour() {
    let expected = period("2024-10-26T22:00:00Z", "2024-10-27T23:00:00Z");
    for instant in ["2024-10-27T00:30:00Z", "2024-10-27T01:30:00Z"] {
        assert_eq!(
            BudgetPeriods::at(ms(instant), Europe::Madrid).map(|p| p.day),
            Some(expected)
        );
    }
}

#[test]
fn month_edges_follow_the_local_first_across_an_offset_and_year_change() {
    for (before, edge, after) in [
        (
            "2024-02-29T23:00:00Z",
            "2024-03-31T22:00:00Z",
            "2024-04-30T22:00:00Z",
        ),
        (
            "2024-11-30T23:00:00Z",
            "2024-12-31T23:00:00Z",
            "2025-01-31T23:00:00Z",
        ),
    ] {
        assert_eq!(
            BudgetPeriods::at(ms(edge) - 1, Europe::Madrid).map(|p| p.month),
            Some(period(before, edge))
        );
        assert_eq!(
            BudgetPeriods::at(ms(edge), Europe::Madrid).map(|p| p.month),
            Some(period(edge, after))
        );
    }
}

#[test]
fn half_hour_zone_does_not_round_period_edges_to_utc_hours() {
    assert_eq!(
        BudgetPeriods::at(ms("2023-12-31T18:30:00Z"), Asia::Kolkata),
        Some(BudgetPeriods {
            day: period("2023-12-31T18:30:00Z", "2024-01-01T18:30:00Z"),
            month: period("2023-12-31T18:30:00Z", "2024-01-31T18:30:00Z"),
        })
    );
}

#[test]
fn call_date_prefers_occurred_time_even_in_tomorrows_period() {
    let recorded = ms("2024-03-31T21:59:59.999Z");
    let occurred = ms("2024-03-31T22:01:00Z");
    assert_eq!(budget_date_ms(None, recorded), recorded);
    assert_eq!(budget_date_ms(Some(occurred), recorded), occurred);
    assert_eq!(
        BudgetPeriods::at(budget_date_ms(None, recorded), Europe::Madrid),
        Some(BudgetPeriods {
            day: period("2024-03-30T23:00:00Z", "2024-03-31T22:00:00Z"),
            month: period("2024-02-29T23:00:00Z", "2024-03-31T22:00:00Z"),
        })
    );
    assert_eq!(
        BudgetPeriods::at(budget_date_ms(Some(occurred), recorded), Europe::Madrid),
        Some(BudgetPeriods {
            day: period("2024-03-31T22:00:00Z", "2024-04-01T22:00:00Z"),
            month: period("2024-03-31T22:00:00Z", "2024-04-30T22:00:00Z"),
        })
    );
}

#[test]
fn only_unavailable_or_unrecognized_system_zones_report_a_utc_fallback() {
    for (name, zone) in [("Europe/Madrid", Europe::Madrid), ("UTC", chrono_tz::UTC)] {
        let timezone = BudgetTimezone::from_system_name(Some(name));
        assert_eq!(timezone.zone(), zone);
        assert_eq!(timezone.health_detail(), None);
    }
    for name in [None, Some("Not/A_Zone")] {
        let timezone = BudgetTimezone::from_system_name(name);
        assert_eq!(timezone.zone(), chrono_tz::UTC);
        assert_eq!(
            timezone.health_detail(),
            Some("The system time zone is unavailable for spend limits; using UTC.")
        );
        assert_eq!(
            BudgetPeriods::at(ms("2024-04-01T22:00:00Z"), timezone.zone()).map(|p| p.day),
            Some(period("2024-04-01T00:00:00Z", "2024-04-02T00:00:00Z"))
        );
    }
}

#[test]
fn a_skipped_midnight_shares_one_boundary_with_the_previous_day() {
    let edge = ms("2024-09-08T04:00:00Z");
    assert_eq!(
        BudgetPeriods::at(edge - 1, America::Santiago).map(|p| p.day),
        Some(period("2024-09-07T04:00:00Z", "2024-09-08T04:00:00Z"))
    );
    assert_eq!(
        BudgetPeriods::at(edge, America::Santiago).map(|p| p.day),
        Some(period("2024-09-08T04:00:00Z", "2024-09-09T03:00:00Z"))
    );
}
