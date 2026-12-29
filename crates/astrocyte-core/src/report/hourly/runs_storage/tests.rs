use super::*;
use crate::report::hourly::valuation::execution::days::DAYS;
use rusqlite::params;

#[test]
fn runs_paid_extras_lookup_seeks_only_selected_groups() {
    let conn = crate::test_support::conn();
    let sql = format!("EXPLAIN QUERY PLAN {}", aggregate_credit_sql());
    let plan = conn
        .prepare(&sql)
        .unwrap()
        .query_map(["[2,7]"], |row| row.get::<_, String>(3))
        .unwrap()
        .collect::<Result<Vec<_>, _>>()
        .unwrap();
    assert!(
        matches!(plan.as_slice(), [ids, credit] if ids.contains("SCAN i VIRTUAL TABLE")
        && credit.contains("SEARCH x USING PRIMARY KEY (extra=?)")),
        "{plan:?}"
    );
}

#[test]
fn runs_paid_extras_preserve_wide_limbs_and_update_reused_group_only() {
    let mut conn = crate::test_support::conn();
    let keys = [0, 0, 0];
    let mut cell = Cell::default();
    let value = PaidExtrasSum {
        nanos: (4_i128 << 64) - 7,
        estimated_nanos: (2_i128 << 64) - 11,
        calls: 8,
        estimated_calls: 2,
        unpriced_calls: 4,
    };
    cell.recorded.calls = 8;
    cell.recorded.cost.insert("EUR".into(), 16);
    cell.recorded.add_paid_extras(value).unwrap();
    let member = |key: &str| PlanMember {
        plan: "fixture-plan".into(),
        plan_account: Some(key.into()),
        record: Some(crate::report::valuation::PlanRecordId {
            ledger: crate::subscription::PlanLedger::Account,
            provider: "fixture".into(),
            identity: key.into(),
            effective_from_ms: 0,
        }),
    };
    // Both weights share a detail ID with the EUR amount and paid subset.
    // Losing the subset must not delete either weight.
    let weights = vec![(member("a"), 73), (member("b"), 45)];
    cell.weights.clone_from(&weights);
    let publish = |conn: &mut Connection, cell: &Cell| {
        let tx = conn.transaction().unwrap();
        let mut rows = Publication::open(&tx, &DAYS, params![0, 0, 0]).unwrap();
        rows.push_cell(&keys, cell, 0).unwrap();
        rows.finish().unwrap();
        tx.commit().unwrap();
    };
    let group = |conn: &Connection| {
        conn.query_row("SELECT extra FROM valuation_run_day", [], |row| {
            row.get::<_, i64>(0)
        })
        .unwrap()
    };
    let check = |conn: &Connection, expected: Option<PaidExtrasSum>| {
        let sql = format!("SELECT {RECORDED},{VALUED} FROM valuation_run_day c");
        let mut stmt = conn.prepare(&sql).unwrap();
        let mut rows = stmt.query([]).unwrap();
        let row = rows.next().unwrap().unwrap();
        let (actual, _) = read_cell(conn, row, 0, true).unwrap();
        assert_eq!(actual.recorded.cost, cell_money());
        assert_eq!(actual.weights, weights);
        assert_eq!(actual.recorded.paid_extras.as_deref().copied(), expected);
        let (outside, _) = read_cell(conn, row, 0, false).unwrap();
        assert!(outside.weights.is_empty());
        assert_eq!(outside.recorded.cost, cell_money());
        assert_eq!(outside.recorded.paid_extras.as_deref().copied(), expected);
        let mut summed = Figures::default();
        aggregate_credit(conn, &group(conn).to_string(), &mut summed).unwrap();
        assert_eq!(summed.paid_extras.as_deref().copied(), expected);
    };
    publish(&mut conn, &cell);
    let id = group(&conn);
    check(&conn, Some(value));

    let before = conn.total_changes();
    publish(&mut conn, &cell);
    assert_eq!(
        conn.total_changes(),
        before,
        "identical details should not be rewritten"
    );
    let changed = PaidExtrasSum {
        estimated_calls: 3,
        ..value
    };
    cell.recorded.paid_extras = Some(Box::new(changed));
    publish(&mut conn, &cell);
    assert_eq!(group(&conn), id);
    check(&conn, Some(changed));

    cell.recorded.paid_extras = None;
    publish(&mut conn, &cell);
    assert_eq!(group(&conn), id);
    check(&conn, None);
}

fn cell_money() -> std::collections::BTreeMap<String, i128> {
    [("EUR".into(), 16)].into()
}
