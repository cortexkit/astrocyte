//! Rebuilding an hour, and the audit that queues one, keep the stored summary
//! equal to its calls.
use super::*;
use serde_json::json;

/// Rebuilds the queued hours with the daily audit held back.
fn rebuild(conn: &mut Connection) {
    conn.execute("UPDATE summary_audit_state SET next_due_ms=?1", [i64::MAX])
        .unwrap();
    catch_up(conn);
}

/// The stored token sums of an hour by role.
fn quantities(conn: &Connection, hour: Hour) -> Vec<(String, i128)> {
    stored(conn, hour)
        .unwrap()
        .quantities
        .into_iter()
        .map(|((_, (_, role, _)), quantity)| (role, quantity.units))
        .collect()
}

#[test]
fn a_token_sum_wider_than_an_sqlite_integer_is_published_exactly() {
    let mut conn = conn();
    for id in ["one", "two"] {
        let request = serde_json::from_value(json!({
            "producer":"opencode","producer_ref":id,"session":"session","occurred_at_ms":1,
            "charge_basis":"metered_api","measurements":[
                {"role":"input","unit":"token","kind":"billed","source":"fixture","quantity_units":i64::MAX,"quantity_exponent":0}
            ]
        }))
        .unwrap();
        ingest::record_event(&mut conn, &request, 1).unwrap();
    }
    rebuild(&mut conn);
    assert_eq!(
        quantities(&conn, Hour { kind: 0, number: 0 }),
        [("input".to_owned(), 2 * i128::from(i64::MAX))]
    );
}

/// An hour holding one priced call, with its summary built.
fn built_hour(conn: &mut Connection) -> Hour {
    let id = record(conn, "first", Some(1), ChargeBasis::MeteredApi, None);
    priced(conn, &id, "USD", 100);
    rebuild(conn);
    Hour { kind: 0, number: 0 }
}

/// Earlier versions kept a row per run, model and hour in `summary_run_cell`.
/// Nothing uses the rows they left, so an outdated or damaged one must not cost
/// a rebuild, and a rebuild must not touch them.
#[test]
fn old_run_cells_queue_no_rebuild_and_stay_as_they_are() {
    let mut conn = conn();
    let hour = built_hour(&mut conn);
    conn.execute_batch(
        r#"INSERT INTO summary_run_cell(kind,hour_number,run_key,provider,model,first_ms,last_ms,
               steps,priced,covered,unpriced,pending,reasons)
           VALUES(0,0,'{"kind":"session","harness":"pi","session":"old"}','"provider"','"model"',
                  1,1,3,'{"USD":5}',0,0,0,'{}'),
                 (0,0,'damaged','damaged','damaged',-1,-1,-1,'damaged',-1,-1,-1,'damaged');"#,
    )
    .unwrap();
    let old_rows = |conn: &Connection| -> Vec<String> {
        conn.prepare(
            "SELECT json_array(kind,hour_number,run_key,provider,model,first_ms,last_ms,
                 steps,priced,covered,unpriced,pending,reasons)
             FROM summary_run_cell ORDER BY run_key",
        )
        .unwrap()
        .query_map([], |row| row.get(0))
        .unwrap()
        .collect::<rusqlite::Result<_>>()
        .unwrap()
    };
    let left = old_rows(&conn);
    assert_eq!(left.len(), 2);

    let before = revision(&conn, hour).unwrap();
    assert_eq!(
        payer_tests::audit(&conn, || ()),
        (BTreeSet::new(), 0),
        "the audit judged the hour by its old run cells"
    );
    assert_eq!(revision(&conn, hour).unwrap(), before);

    let id = record(&mut conn, "second", Some(2), ChargeBasis::MeteredApi, None);
    priced(&mut conn, &id, "USD", 50);
    assert_eq!(dirty(&conn), 1);
    rebuild(&mut conn);
    assert_eq!(stored(&conn, hour).unwrap().events, 2);
    assert_eq!(old_rows(&conn), left, "a rebuild changed old run cells");
}

#[test]
fn the_audit_requeues_an_hour_with_a_damaged_summary_row() {
    let mut conn = conn();
    let hour = built_hour(&mut conn);
    let sound = stored(&conn, hour).unwrap();
    for (table, damage) in [
        ("summary_cell", "payload=json_set(payload,'$.events',7)"),
        ("summary_quantity", "observations=observations+1"),
        ("summary_money", "contributions=contributions+1"),
        ("summary_cost_frequency", "samples=samples+1"),
    ] {
        let rows = conn
            .execute(&format!("UPDATE {table} SET {damage}"), [])
            .unwrap();
        assert_ne!(rows, 0, "{table}");
        assert_ne!(stored(&conn, hour).unwrap(), sound, "{table}");
        assert_eq!(
            payer_tests::audit(&conn, || ()),
            (BTreeSet::from([0]), 1),
            "{table}"
        );
        catch_up(&mut conn);
        assert_eq!(stored(&conn, hour).unwrap(), sound, "{table}");
    }
}

#[test]
fn ledger_regression_legacy_broca_inclusive_output_is_counted_once() {
    let mut conn = Connection::open_in_memory().unwrap();
    crate::store::initialize_connection(&conn).unwrap();
    let (previous, migration) = crate::store::migration_parts(63);
    for step in previous {
        conn.execute_batch(step.statements).unwrap();
    }
    crate::test_support::add_scope_schema_for_historical_summary(&conn);
    crate::test_support::add_pricing_schema_for_historical_report(&conn);
    let event = serde_json::from_value(json!({"producer":"broca","producer_ref":"legacy-output","run_ref":"old-run","provider":"anthropic","model":"model","occurred_at_ms":1,"charge_basis":"unknown","measurements":[
        {"role":"output","unit":"token","kind":"billed","source":"usage.output_tokens","quantity_units":100,"quantity_exponent":0},
        {"role":"reasoning","unit":"token","kind":"billed","source":"usage.reasoning_tokens","quantity_units":30,"quantity_exponent":0}
    ]})).unwrap();
    ingest::record_event(&mut conn, &event, 1).unwrap();
    // An hour without such output, which the migration must leave as it is.
    let other = serde_json::from_value(json!({"producer":"opencode","producer_ref":"other","session":"other","provider":"provider","model":"model","occurred_at_ms":HOUR_MS+1,"charge_basis":"metered_api","measurements":[
        {"role":"input","unit":"token","kind":"billed","source":"fixture","quantity_units":3,"quantity_exponent":0},
        {"role":"output","unit":"token","kind":"billed","source":"fixture","quantity_units":3,"quantity_exponent":0}
    ]})).unwrap();
    let other = ingest::record_event(&mut conn, &other, 1).unwrap().event_id;
    priced(&mut conn, &other, "USD", 17);
    rebuild(&mut conn);
    // Store the output as an earlier version did, with the reasoning still in
    // it. Reports add reasoning to the output, so they would count it twice.
    let inclusive = conn
        .execute(
            "UPDATE summary_quantity SET units='100' WHERE units='70'
                 AND role=(SELECT value_id FROM summary_value WHERE value='output')",
            [],
        )
        .unwrap();
    assert_eq!(inclusive, 1);
    let state = |conn: &Connection| {
        conn.prepare("SELECT s.hour_number,s.revision,s.built_revision,s.format_version,v.revision,a.summary_revision,a.valuation_revision FROM summary_hour s JOIN valuation_hour v USING(kind,hour_number) JOIN attribution_hour a USING(kind,hour_number) ORDER BY s.hour_number").unwrap()
            .query_map([], |row| Ok((row.get::<_,i64>(0)?,row.get::<_,i64>(1)?,row.get::<_,i64>(2)?,row.get::<_,i64>(3)?,row.get::<_,i64>(4)?,row.get::<_,Option<i64>>(5)?,row.get::<_,Option<i64>>(6)?))).unwrap().collect::<rusqlite::Result<Vec<_>>>().unwrap()
    };
    conn.execute("UPDATE valuation_hour SET state='built'", [])
        .unwrap();
    conn.execute(
        "UPDATE attribution_hour SET summary_revision=1,valuation_revision=1",
        [],
    )
    .unwrap();
    let before = state(&conn);
    conn.execute_batch(migration.statements).unwrap();
    let dirty = state(&conn);
    assert_eq!(dirty[1], before[1]);
    assert_eq!(
        dirty[0],
        (
            0,
            before[0].1 + 1,
            before[0].2,
            FORMAT,
            before[0].4 + 1,
            None,
            None
        )
    );
    assert_eq!(
        conn.query_row("SELECT hour_number FROM summary_dirty_hour", [], |row| row
            .get::<_, i64>(
            0
        ))
        .unwrap(),
        0
    );
    for built in [false, true] {
        if built {
            rebuild(&mut conn);
            let rebuilt = state(&conn);
            assert_eq!(rebuilt[1], before[1]);
            assert_eq!(rebuilt[0].1, rebuilt[0].2);
            assert_eq!(
                quantities(&conn, Hour { kind: 0, number: 0 }),
                [("output".to_owned(), 70), ("reasoning".to_owned(), 30)]
            );
        }
        let request = ReportRequest {
            from_ms: Some(0),
            to_ms: Some(HOUR_MS),
            grain: "hour".into(),
            timezone: "UTC".into(),
            ..Default::default()
        };
        let report =
            serde_json::to_value(spend_report(&conn, &request, 2 * HOUR_MS).unwrap()).unwrap();
        assert_eq!(report["totals"][0]["tokens"]["output"], 100);
        assert_eq!(report["totals"][0]["tokens"]["reasoning"], 30);
    }
}
