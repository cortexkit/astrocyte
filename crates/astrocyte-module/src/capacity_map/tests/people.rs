//! Replies in which several people share one account.
use super::*;
use astrocyte_core::capacity::apply_snapshot_in_tx;
use serde_json::{json, Value};
use std::collections::BTreeSet;

fn seat(person: Option<&str>, minute: u32, used: f64) -> Value {
    let mut entry = json!({"provider":"codex","apiProvider":"openai","account":"workspace",
        "source":"vault","fetchedAt":format!("2026-12-01T10:{minute:02}:00Z"),
        "usage":{"primary":{"usedPercent":used,"windowMinutes":300,"modelScope":"all",
            "resetsAt":"2026-12-01T12:00:00Z"}}});
    if let Some(person) = person {
        entry["personId"] = json!(person);
    }
    entry
}

/// A reading whose only window is the weekly one, in another pool than `seat`'s.
fn weekly_seat(person: &str, minute: u32, used: f64) -> Value {
    let mut entry = seat(Some(person), minute, used);
    let usage = entry["usage"].as_object_mut().unwrap();
    let window = usage.remove("primary").unwrap();
    usage.insert("secondary".into(), window);
    entry
}

fn failed(person: Option<&str>, class: &str) -> Value {
    let mut entry = seat(person, 0, 0.0);
    entry.as_object_mut().unwrap().remove("usage");
    entry["error"] = json!("failed");
    entry["errorClass"] = json!(class);
    entry
}

fn map(entries: &[Value], complete: bool, known: &AccountPeople) -> CapacitySnapshot {
    let entries: Vec<ProviderUsage> = serde_json::from_value(json!(entries)).unwrap();
    map_known_usage(
        &entries,
        complete.then(|| BTreeSet::from(["codex".to_string()])),
        known,
    )
    .unwrap()
}

fn apply(conn: &rusqlite::Connection, snapshot: &CapacitySnapshot) {
    let tx = conn.unchecked_transaction().unwrap();
    apply_snapshot_in_tx(&tx, snapshot, 7).unwrap();
    tx.commit().unwrap();
}

/// Every column of every row that a reply can write, except the runtime row.
fn rows(conn: &rusqlite::Connection) -> Vec<String> {
    let mut rows = Vec::new();
    for table in [
        "capacity_observation",
        "capacity_window",
        "window_sample",
        "credential_window_sample",
        "person_window_sample",
        "quota_reset_period",
    ] {
        let mut statement = conn.prepare(&format!("SELECT * FROM {table}")).unwrap();
        let columns = statement.column_count();
        let mut found = statement.query([]).unwrap();
        while let Some(row) = found.next().unwrap() {
            let values: Vec<rusqlite::types::Value> =
                (0..columns).map(|i| row.get(i).unwrap()).collect();
            rows.push(format!("{table}: {values:?}"));
        }
    }
    rows
}

fn people_stored(conn: &rusqlite::Connection) -> Vec<(String, f64)> {
    conn.prepare("SELECT person_id,used_percent FROM person_window_sample ORDER BY person_id,fetched_at_instant")
        .unwrap()
        .query_map([], |row| Ok((row.get(0)?, row.get(1)?)))
        .unwrap()
        .collect::<Result<_, _>>()
        .unwrap()
}

fn observation(conn: &rusqlite::Connection) -> (String, Option<String>) {
    conn.query_row(
        "SELECT observation_state,error_class FROM capacity_observation",
        [],
        |row| Ok((row.get(0)?, row.get(1)?)),
    )
    .unwrap()
}

fn count(conn: &rusqlite::Connection, table: &str) -> i64 {
    conn.query_row(&format!("SELECT count(*) FROM {table}"), [], |row| {
        row.get(0)
    })
    .unwrap()
}

#[test]
fn two_people_in_one_complete_reply_are_stored_apart_without_a_warning() {
    let conn = capacity_conn();
    // The account was read as a whole before the second person arrived.
    apply(
        &conn,
        &map(&[seat(None, 0, 5.0)], true, &AccountPeople::new()),
    );
    assert_eq!(count(&conn, "capacity_window"), 1);

    let reply = [seat(Some("ann"), 1, 10.0), seat(Some("bob"), 1, 60.0)];
    let entries: Vec<ProviderUsage> = serde_json::from_value(json!(reply)).unwrap();
    let (snapshot, events) = captured_map(&entries, Some(BTreeSet::from(["codex".to_string()])));
    let snapshot = snapshot.unwrap();
    assert!(events.is_empty(), "{events:?}");
    assert_eq!(snapshot.degraded_entries, 0);
    apply(&conn, &snapshot);
    assert_eq!(
        people_stored(&conn),
        [("ann".to_string(), 10.0), ("bob".to_string(), 60.0)]
    );
    assert_eq!(count(&conn, "window_sample"), 1);
    assert_eq!(count(&conn, "capacity_window"), 0);
    assert_eq!(observation(&conn), ("usable".to_string(), None));
}

#[test]
fn one_named_person_is_stored_byte_for_byte_like_an_unnamed_one() {
    let with = |person: Option<&str>| {
        let conn = capacity_conn();
        for minute in [0, 5] {
            apply(
                &conn,
                &map(
                    &[seat(person, minute, 10.0 + f64::from(minute))],
                    true,
                    &AccountPeople::new(),
                ),
            );
        }
        rows(&conn)
    };
    let named = with(Some("ann"));
    assert_eq!(named.len(), 5);
    assert_eq!(named, with(None));
}

#[test]
fn an_unusable_seat_of_a_shared_account_leaves_the_others_alone() {
    for (bad, degraded) in [
        (
            vec![seat(Some("bob"), 1, 1.0), seat(Some("bob"), 1, 2.0)],
            1,
        ),
        // The same, though the two entries have no pool in common.
        (
            vec![seat(Some("bob"), 1, 1.0), weekly_seat("bob", 1, 2.0)],
            1,
        ),
        (vec![seat(None, 1, 1.0), seat(Some("bob"), 1, 104.0)], 2),
        (vec![failed(Some("bob"), "auth")], 1),
    ] {
        let conn = capacity_conn();
        let mut reply = bad.clone();
        reply.push(seat(Some("ann"), 1, 10.0));
        let snapshot = map(&reply, true, &AccountPeople::new());
        assert_eq!(snapshot.degraded_entries, degraded, "{bad:?}");
        apply(&conn, &snapshot);
        assert_eq!(people_stored(&conn), [("ann".to_string(), 10.0)], "{bad:?}");
        assert_eq!(observation(&conn), ("usable".to_string(), None), "{bad:?}");
        assert_eq!(count(&conn, "window_sample"), 0, "{bad:?}");
    }
    let conn = capacity_conn();
    let reply = [failed(Some("bob"), "auth"), failed(Some("ann"), "timeout")];
    apply(&conn, &map(&reply, true, &AccountPeople::new()));
    assert_eq!(
        observation(&conn),
        ("degraded".to_string(), Some("auth".to_string()))
    );
}

/// One person's two readings are discarded once, with one warning, and a failed
/// entry next to a reading is no second reading.
#[test]
fn two_entries_of_one_person_with_different_pools_are_discarded_with_a_warning() {
    let map_all = |reply: Value| {
        let entries: Vec<ProviderUsage> = serde_json::from_value(reply).unwrap();
        let (snapshot, events) =
            captured_map(&entries, Some(BTreeSet::from(["codex".to_string()])));
        (snapshot.unwrap(), events.len())
    };
    let ann = seat(Some("ann"), 1, 10.0);
    let bobs = [seat(Some("bob"), 1, 1.0), weekly_seat("bob", 1, 2.0)];
    let (snapshot, warnings) = map_all(json!([bobs[0], bobs[1], ann]));
    let people: Vec<_> = snapshot
        .person_windows
        .iter()
        .map(|window| window.person_id.as_str())
        .collect();
    assert_eq!(people, ["ann"]);
    assert_eq!((snapshot.degraded_entries, warnings), (1, 1));

    let (snapshot, warnings) = map_all(json!([failed(Some("bob"), "auth"), bobs[0], ann]));
    assert_eq!(snapshot.person_windows.len(), 2);
    assert_eq!((snapshot.degraded_entries, warnings), (1, 0));
}

/// The cached windows of the whole account were a mix of its people. They go
/// when the account is split into people, also when no person's reading replaces
/// them.
#[test]
fn a_split_without_a_usable_reading_drops_the_accounts_cached_windows() {
    let conn = capacity_conn();
    apply(
        &conn,
        &map(&[seat(None, 1, 10.0)], true, &AccountPeople::new()),
    );
    assert_eq!(count(&conn, "capacity_window"), 1);
    let reply = [failed(Some("bob"), "auth"), failed(Some("ann"), "timeout")];
    apply(&conn, &map(&reply, true, &AccountPeople::new()));
    assert_eq!(count(&conn, "capacity_window"), 0);
    assert_eq!(count(&conn, "window_sample"), 1);
}

/// A reply that doesn't list all of a provider's accounts can lack one of the
/// people. The remaining one's readings are not the whole account's.
#[test]
fn an_incomplete_reply_does_not_turn_one_persons_reading_into_the_accounts() {
    let known = map(
        &[seat(Some("ann"), 0, 1.0), seat(Some("bob"), 0, 1.0)],
        true,
        &AccountPeople::new(),
    )
    .people;
    let ann = [seat(Some("ann"), 1, 10.0)];
    let incomplete = map(&ann, false, &known);
    assert!(incomplete.windows.is_empty());
    assert_eq!(incomplete.person_windows.len(), 1);
    assert_eq!(incomplete.people, known);
    // A reply without the account keeps what is known of it, too.
    assert_eq!(map(&[], false, &known).people, known);

    // A complete reply decides alone: Bob has left.
    let complete = map(&ann, true, &known);
    assert_eq!(complete.windows.len(), 1);
    assert!(complete.person_windows.is_empty());
    // An entry without a person is the merged row, whoever was known.
    let merged = map(&[seat(None, 1, 10.0)], false, &known);
    assert_eq!(merged.windows.len(), 1);
    assert!(merged.people.is_empty());
}
