//! Accounts that several people share, with readings by person or merged.
use super::*;

pub(super) const WORKSPACE: &str = "workspace";
pub(super) const PERIOD: &str = "1970-02-01T00:00:00Z";
/// What one `event` of a priced model is worth.
const CALL_NANOS: i64 = MATERIAL * 2_000;

/// One history row: the vault first listed this sign-in at `listed`, on a plan
/// that has been running since the epoch.
pub(super) fn sign_in(conn: &Connection, credential: &str, person: Option<&str>, listed: i64) {
    let tx = conn.unchecked_transaction().unwrap();
    let appended = vault_plan::append_in_tx(
        &tx,
        &VaultPlan {
            credential_id: credential.into(),
            provider: Some(CATALOG_PROVIDER.into()),
            account_id: Some(WORKSPACE.into()),
            person_id: person.map(str::to_owned),
            plan_tier: Some("max".into()),
            plan_key: Some(PLAN.into()),
            source: "detected".into(),
            effective_from_ms: 0,
            observed_at_ms: listed,
        },
    )
    .unwrap();
    assert!(appended);
    tx.commit().unwrap();
}

fn absent(conn: &Connection, credential: &str, since: i64) {
    conn.execute(
        "INSERT INTO vault_credential_absent VALUES(?1,?2)",
        params![credential, since],
    )
    .unwrap();
}

/// Readings at the ten-minute steps `steps`, rising by `slope` from `used`.
pub(super) fn readings(
    conn: &Connection,
    person: Option<&str>,
    steps: std::ops::RangeInclusive<i64>,
    (used, slope): (i64, i64),
    resets_at: &str,
) {
    let table = if person.is_some() {
        "person_window_sample(account_ref,person_id"
    } else {
        "window_sample(account_ref"
    };
    for (rise, step) in (0..).zip(steps) {
        let mut values: Vec<&dyn rusqlite::ToSql> = vec![&WORKSPACE];
        values.extend(person.iter().map(|person| person as &dyn rusqlite::ToSql));
        let (at, used) = ((START + step * STEP) * NANOS_PER_MS, used + rise * slope);
        values.extend::<[&dyn rusqlite::ToSql; 5]>([
            &at,
            &used,
            &resets_at,
            &PROVIDER,
            &CATALOG_PROVIDER,
        ]);
        let marks = vec!["?"; values.len()].join(",");
        conn.execute(
            &format!(
                "INSERT INTO {table},fetched_at_instant,used_percent,resets_at,provider,api_provider,
                     pool_key,window_minutes,model_scope)
                 VALUES({marks},'secondary',10080,'all')"
            ),
            values.as_slice(),
        )
        .unwrap();
    }
}

/// A call in the workspace, paid with this sign-in if one is named.
pub(super) fn paid(conn: &Connection, id: &str, sign_in: Option<&str>, at: i64) {
    call(
        conn,
        id,
        (Some(CATALOG_PROVIDER), Some("other")),
        (Some(WORKSPACE), None, sign_in),
        (at, INCLUDED),
    );
}

fn day_rows(conn: &Connection) -> Vec<Observation> {
    rows(
        &capture_day(conn),
        &prices(Vec::new()),
        &PoolModelIdentities::default(),
    )
}

/// Who is included, with the points and resets counted for each.
fn included(row: &Observation) -> Vec<serde_json::Value> {
    row.accounts_included
        .iter()
        .map(|entry| {
            json!([
                entry["account_ref"],
                entry.get("person_id"),
                entry["delta_percent"],
                entry["reset_boundaries"]
            ])
        })
        .collect()
}

#[test]
fn each_person_is_measured_by_all_of_their_own_sign_ins() {
    let conn = fixture();
    sign_in(&conn, "ann-2", Some("ann"), 0);
    sign_in(&conn, "ann-1", Some("ann"), 0);
    sign_in(&conn, "bob", Some("bob"), 0);
    readings(&conn, Some("ann"), 0..=12, (10, 1), PERIOD);
    readings(&conn, Some("bob"), 0..=12, (50, 2), PERIOD);
    // Nobody signed in as Carol, so nothing says which plan she is on.
    readings(&conn, Some("carol"), 0..=12, (5, 1), PERIOD);
    // No other reading of this provider exists for the daily stage to find.
    use crate::multiplier::provider_day;
    let day = crate::multiplier::utc_day(END).unwrap();
    assert_eq!(
        provider_day::providers(&conn, &day, START, END).unwrap(),
        [PROVIDER]
    );
    assert!(provider_day::known(&conn, PROVIDER).unwrap());

    paid(&conn, "one", Some("ann-1"), START + 1);
    paid(&conn, "two", Some("ann-2"), START + 2);
    paid(&conn, "three", Some("bob"), START + 3);
    // Anybody's: it counts for no person's plan value.
    paid(&conn, "unsigned", None, START + 4);

    let rows = day_rows(&conn);
    assert_eq!(rows.len(), 1);
    assert_eq!(
        included(&rows[0]),
        [
            json!([WORKSPACE, "ann", 12.0, 0]),
            json!([WORKSPACE, "bob", 24.0, 0])
        ]
    );
    assert!(rows[0].accounts_excluded.is_empty());
    assert_eq!(rows[0].api_nanos, 3 * CALL_NANOS);
    assert_eq!(rows[0].fee_api_nanos, Some(3 * CALL_NANOS));

    let day = capture_day(&conn);
    let logins: Vec<_> = day
        .select_calls(
            &plan_pools(&day.readings, &[])[0],
            &PoolModelIdentities::default(),
        )
        .unwrap()
        .calls
        .iter()
        .map(|call| {
            let seat = call.login.seat.as_ref().unwrap();
            (call.login.id.as_str(), seat.person.as_str())
        })
        .collect();
    assert_eq!(logins, [("ann-1", "ann"), ("ann-1", "ann"), ("bob", "bob")]);

    let report = persist_and_report(&conn, &rows);
    let people: Vec<_> = report[0]["accounts_included"]
        .as_array()
        .unwrap()
        .iter()
        .map(|entry| entry["person_id"].as_str().unwrap())
        .collect();
    assert_eq!(people, ["ann", "bob"]);
}

/// A sign-in that Ann used first is Bob's now. Both people's logins are named
/// after it, and stay two logins.
#[test]
fn a_sign_in_that_changed_hands_does_not_join_two_people() {
    let conn = fixture();
    sign_in(&conn, "shared", Some("ann"), 0);
    sign_in(&conn, "shared", Some("bob"), 1);
    sign_in(&conn, "z-ann", Some("ann"), 1);
    readings(&conn, Some("ann"), 0..=12, (10, 1), PERIOD);
    readings(&conn, Some("bob"), 0..=12, (50, 2), PERIOD);
    paid(&conn, "bobs", Some("shared"), START + 1);
    let rows = day_rows(&conn);
    assert_eq!(
        included(&rows[0]),
        [
            json!([WORKSPACE, "ann", 12.0, 0]),
            json!([WORKSPACE, "bob", 24.0, 0])
        ]
    );
    let day = capture_day(&conn);
    let pools = plan_pools(&day.readings, &[]);
    let selection = day
        .select_calls(&pools[0], &PoolModelIdentities::default())
        .unwrap();
    assert_eq!(selection.calls.len(), 1);
    assert_eq!(
        selection.calls[0].login.seat.as_ref().unwrap().person,
        "bob"
    );
}

/// Ann is alone, then Bob joins, then he leaves. The account's counter is hers
/// in the first and the last stretch, but nothing between them is.
#[test]
fn the_stretches_around_a_split_are_measured_apart() {
    let conn = fixture();
    sign_in(&conn, "ann", Some("ann"), 0);
    sign_in(&conn, "bob", Some("bob"), START + 7 * STEP);
    absent(&conn, "bob", START + 19 * STEP);
    readings(&conn, None, 0..=6, (10, 1), PERIOD);
    readings(&conn, Some("ann"), 7..=18, (16, 1), PERIOD);
    readings(&conn, Some("bob"), 7..=18, (50, 2), PERIOD);
    readings(&conn, None, 19..=30, (3, 1), "1970-02-03T00:00:00Z");
    for (id, sign_in, step) in [
        ("alone", "ann", 3),
        ("shared", "ann", 15),
        ("bobs", "bob", 15),
        ("again", "ann", 27),
    ] {
        paid(&conn, id, Some(sign_in), START + step * STEP + 1);
    }

    let day = capture_day(&conn);
    let pools = plan_pools(&day.readings, &[]);
    assert_eq!(pools.len(), 1);
    let steps = |reading: &PoolReading| (reading.fetched_at_ms() - START) / STEP;
    let runs: Vec<_> = pools[0]
        .reading_runs
        .iter()
        .map(|run| {
            (
                run.login.seat.as_ref().map(|seat| seat.person.as_str()),
                steps(&run.readings[0]),
                steps(run.readings.last().unwrap()),
            )
        })
        .collect();
    assert_eq!(
        runs,
        [
            (None, 0, 6),
            (None, 19, 30),
            (Some("ann"), 7, 18),
            (Some("bob"), 7, 18)
        ]
    );
    let callers: Vec<_> = day
        .select_calls(&pools[0], &PoolModelIdentities::default())
        .unwrap()
        .calls
        .iter()
        .map(|call| call.login.seat.as_ref().map(|seat| seat.person.as_str()))
        .collect();
    assert_eq!(callers, [None, Some("ann"), Some("bob"), None]);

    // Each stretch has one whole clean hour. The later period of the last one
    // is no reset that anybody's counter went through.
    let rows = day_rows(&conn);
    assert_eq!(
        included(&rows[0]),
        [
            json!([WORKSPACE, null, 12.0, 0]),
            json!([WORKSPACE, "ann", 6.0, 0]),
            json!([WORKSPACE, "bob", 12.0, 0])
        ]
    );
    assert_eq!(rows[0].api_nanos, 4 * CALL_NANOS);
}

/// The vault states both people all along, but for a while the readings came for
/// the account as a whole. An unchanged value on both sides of that stretch
/// would certify the time between as quiet in a series that has no break.
#[test]
fn a_merged_stretch_interrupts_a_persons_counter() {
    let conn = fixture();
    sign_in(&conn, "ann", Some("ann"), 0);
    sign_in(&conn, "bob", Some("bob"), 0);
    for (person, used) in [("ann", 10), ("bob", 50)] {
        readings(&conn, Some(person), 0..=6, (used, 1), PERIOD);
        readings(&conn, Some(person), 19..=30, (used + 6, 1), PERIOD);
    }
    readings(&conn, None, 7..=18, (30, 1), PERIOD);

    let day = capture_day(&conn);
    let pools = plan_pools(&day.readings, &[]);
    assert_eq!(pools.len(), 1);
    assert_eq!(pools[0].reading_runs.len(), 4);
    // Each person has the first and the last whole hour, and nothing between.
    let rows = day_rows(&conn);
    assert_eq!(
        included(&rows[0]),
        [
            json!([WORKSPACE, "ann", 12.0, 0]),
            json!([WORKSPACE, "bob", 12.0, 0])
        ]
    );
    assert_eq!(rows[0].accounts_excluded[0]["reason"], "merged_workspace");
}

#[test]
fn a_merged_series_of_two_people_is_left_out_and_changes_nobody_else() {
    let other = |conn: &Connection| {
        vault_plan(conn, TWO, Some(PLAN), 0);
        counter(conn, TWO, "secondary", ALL, 2);
        event(conn, "other", "other", Some(TWO), START + 1);
    };
    let expected = {
        let conn = fixture();
        other(&conn);
        day_rows(&conn).remove(0)
    };
    assert!(expected.multiplier.is_some());

    let conn = fixture();
    sign_in(&conn, "ann", Some("ann"), 0);
    sign_in(&conn, "bob", Some("bob"), 0);
    readings(&conn, None, 0..=12, (10, 1), PERIOD);
    paid(&conn, "anns", Some("ann"), START + 1);
    // Alone, the account still has a row that says why nothing is measured.
    let alone = day_rows(&conn);
    assert_eq!(alone.len(), 1);
    assert_eq!(alone[0].eligibility_reasons, ["merged_workspace"]);
    assert_eq!((alone[0].multiplier, alone[0].api_nanos), (None, 0));
    let left_out = json!({"account_ref": WORKSPACE, "reason": "merged_workspace"});
    assert_eq!(alone[0].accounts_excluded, std::slice::from_ref(&left_out));
    let report = persist_and_report(&conn, &alone);
    assert_eq!(report[0]["accounts_excluded"], json!([left_out]));

    other(&conn);
    let mut rows = day_rows(&conn);
    assert_eq!(rows.len(), 1);
    assert_eq!(std::mem::take(&mut rows[0].accounts_excluded), [left_out]);
    assert_eq!(rows[0], expected);
}

/// One person at a time, or sign-ins that name nobody else, leave a series of
/// the whole account as it always was.
#[test]
fn an_account_without_two_people_at_once_is_measured_as_a_whole() {
    let measured = |people: &[(&str, Option<&str>, i64)], left: Option<(&str, i64)>| {
        let conn = fixture();
        for &(credential, person, listed) in people {
            sign_in(&conn, credential, person, listed);
        }
        if let Some((credential, since)) = left {
            absent(&conn, credential, since);
        }
        readings(&conn, None, 0..=12, (10, 1), PERIOD);
        paid(&conn, "first", Some(people[0].0), START + 1);
        paid(&conn, "unsigned", None, START + 2);
        day_rows(&conn).remove(0)
    };
    let expected = measured(&[("a", None, 0), ("b", None, 0)], None);
    assert_eq!(included(&expected), [json!([WORKSPACE, null, 12.0, 0])]);
    assert_eq!(expected.api_nanos, 2 * CALL_NANOS);
    let one = Some("ann");
    for (people, left) in [
        ([("a", one, 0), ("b", one, 0)], None),
        ([("a", one, 0), ("b", None, 0)], None),
        // Ann left before the day, and Bob came.
        (
            [("a", one, 0), ("b", Some("bob"), START)],
            Some(("a", START)),
        ),
        // Bob came after the day, with a plan that had been running for long.
        ([("a", one, 0), ("b", Some("bob"), END + 1)], None),
    ] {
        assert_eq!(measured(&people, left), expected, "{people:?}");
    }
}
