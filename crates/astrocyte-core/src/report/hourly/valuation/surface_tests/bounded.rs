use super::*;
use crate::report::valuation::surface::OrdinaryBatch;
use rusqlite::hooks::{AuthAction, AuthContext, Authorization};
use std::sync::{Arc, Mutex};

const NOW: i64 = 10 * DAY_MS;
const SEAM: i64 = 18 * HOUR_MS + HOUR_MS / 2;

fn fixture() -> Connection {
    let mut conn = conn();
    rate(&conn, "A", 1_000_000_000);
    rate(&conn, "B", 1_000_000_000);
    conn.execute(
        "UPDATE source_runtime SET lineage='fixture:1',consumed_ordinal=10,high_water_ordinal=12,
         last_success_ms=5,pending_known=2,pending_unknown=0 WHERE source_key='broca'",
        [],
    )
    .unwrap();
    for (origin, runner, first) in [("cortexkit", Some("thalamus"), 1), ("unmanaged", None, 2)] {
        for (name, at, model, basis, nanos) in [
            ("first", first, "A", "metered_api", 400),
            ("before-seam", SEAM - 1, "A", "metered_api", 200),
            ("after-seam", SEAM, "A", "subscription_included", 7),
            ("metered", 20 * HOUR_MS, "A", "metered_api", 71),
            ("filtered", 20 * HOUR_MS, "B", "metered_api", 300),
        ] {
            let key = event_with_runner(
                &mut conn,
                &format!("{origin}-{name}"),
                at,
                model,
                Some("account"),
                None,
                basis,
                20,
                runner,
            );
            recorded_price(&conn, key, nanos);
        }
        for (name, at) in [("unknown", Some(21 * HOUR_MS)), ("undated", None)] {
            let mut req: ingest::EventRecordRequest = serde_json::from_value(json!({
                "producer":"opencode", "producer_ref":format!("{origin}-{name}"),
                "provider":"provider", "model":"A", "account_ref":"account",
                "occurred_at_ms":at, "charge_basis":"metered_api",
                "measurements":[{"role":"input","unit":"token","kind":"billed","source":"fixture"}]
            }))
            .unwrap();
            req.runner = runner.map(str::to_owned);
            let first = ingest::record_event(&mut conn, &req, 1).unwrap();
            let replay = ingest::record_event(&mut conn, &req, 2).unwrap();
            assert_eq!(first.event_id, replay.event_id);
        }
    }
    ready(&mut conn);
    conn
}

fn filtered(origin: &str) -> ReportRequest {
    let mut req = request(&["project", "model", "charge_basis"], SEAM, SEAM + DAY_MS);
    req.timezone = "Asia/Kolkata".into();
    req.filters = BTreeMap::from([
        ("origin".into(), vec![Some(origin.into())]),
        ("model".into(), vec![Some("A".into())]),
    ]);
    req
}

fn baseline(conn: &Connection, req: &ReportRequest) -> serde_json::Value {
    old_members(serde_json::to_value(recorded_spend_report(conn, req, NOW, true).unwrap()).unwrap())
}

#[test]
fn recorded_fields_match_before_and_after_hours_become_dirty_or_pending() {
    let mut conn = fixture();
    for pending in [false, true] {
        if pending {
            conn.execute_batch(
                "UPDATE summary_hour SET revision=revision+1 WHERE kind=0 AND hour_number=18;
                 UPDATE valuation_hour SET state='not_yet_valued' WHERE kind=0 AND hour_number=20",
            )
            .unwrap();
        }
        let tx = conn.transaction().unwrap();
        for (origin, first_ms) in [("cortexkit", 1), ("unmanaged", 2)] {
            let req = filtered(origin);
            let expected = baseline(&tx, &req);
            let single = report(&tx, &req);
            assert_eq!(old_members(single.clone()), expected, "{origin}, {pending}");
            assert_eq!(single["first_recorded_ms"], first_ms);
            assert_eq!(single["hierarchy_resolution"], "unavailable");
            assert_eq!(single["undated"]["events_report_total"], 3);
            assert_eq!(single["undated"]["events_undated"], 0);
            assert_eq!(single["rate_staleness"]["measurements_total"], 5);
            assert_eq!(single["rate_staleness"]["priced_measurements"], 2);
            assert_eq!(single["rate_staleness"]["oldest_resolved_at_ms"], 1);
            let usd = &single["totals"][1];
            assert_eq!(usd["currency"], "USD");
            assert_eq!(usd["total_nanos"], 64);
            assert_eq!(usd["metered_nanos"], 71);
            assert_eq!(
                usd["list_value"]["not_yet_valued_hours"],
                u64::from(pending)
            );

            let part = fleet::read_part(&tx, &req, NOW).unwrap();
            let merged =
                fleet::merge(&req, NOW, "local", BTreeMap::from([("local".into(), part)])).unwrap();
            let merged = old_members(serde_json::to_value(merged.report).unwrap());
            for key in [
                "rows",
                "totals",
                "first_recorded_ms",
                "rate_staleness",
                "undated",
                "hierarchy_resolution",
            ] {
                assert_eq!(merged[key], expected[key], "{origin}, {pending}: {key}");
            }
        }
        tx.commit().unwrap();
    }
}

fn summary_reads(
    conn: &mut Connection,
    read: impl FnOnce(&Connection),
) -> BTreeMap<(String, String), usize> {
    conn.flush_prepared_statement_cache();
    let reads = Arc::new(Mutex::new(BTreeMap::new()));
    let counts = Arc::clone(&reads);
    conn.authorizer(Some(move |context: AuthContext<'_>| {
        if let AuthAction::Read {
            table_name: table_name @ ("summary_cell" | "summary_quantity"),
            column_name,
        } = context.action
        {
            *counts
                .lock()
                .unwrap()
                .entry((table_name.into(), column_name.into()))
                .or_default() += 1;
        }
        Authorization::Allow
    }))
    .unwrap();
    read(&conn.transaction().unwrap());
    conn.authorizer(None::<fn(AuthContext<'_>) -> Authorization>)
        .unwrap();
    Arc::try_unwrap(reads).unwrap().into_inner().unwrap()
}

#[test]
fn ready_report_only_reads_summary_cells_for_the_first_recorded_date() {
    let mut conn = fixture();
    for (origin, name) in [
        (Origin::CortexKit, "cortexkit"),
        (Origin::Unmanaged, "unmanaged"),
    ] {
        let req = filtered(name);
        let disclosure = summary_reads(&mut conn, |tx| {
            assert!(first_recorded_ms(tx, origin).unwrap().is_some());
        });
        assert!(!disclosure.is_empty());
        let actual = summary_reads(&mut conn, |tx| {
            assert_eq!(report(tx, &req)["undated"]["events_report_total"], 3);
        });
        assert_eq!(actual, disclosure, "{name}");
        let mut selected = req.clone();
        selected
            .filters
            .insert("plan".into(), vec![Some("api".into())]);
        let actual = summary_reads(&mut conn, |tx| {
            assert_eq!(report(tx, &selected)["undated"]["events_report_total"], 2);
        });
        assert_eq!(actual, disclosure, "plan filter, {name}");
    }
}

#[test]
fn incomplete_ready_and_pending_hours_keep_recorded_money() {
    let mut conn = conn();
    for (model, nanos) in [("A", 71), ("B", 83)] {
        rate(&conn, model, 1_000_000_000);
        let key = event(&mut conn, model, 1, model, None, None, "metered_api", 20);
        recorded_price(&conn, key, nanos);
    }
    ready(&mut conn);
    let req = request(&["model"], 0, DAY_MS);
    let built = report(&conn, &req);
    let recorded = baseline(&conn, &req);
    assert_eq!(built["totals"][0]["total_nanos"], 154);
    assert_eq!(built["totals"][0]["list_value"]["nanos"], 80_000);

    assert_eq!(
        conn.execute(
            "DELETE FROM valuation_cell WHERE kind=0 AND hour_number=0 AND cell_key=(
                 SELECT MIN(cell_key) FROM valuation_cell WHERE kind=0 AND hour_number=0)",
            [],
        )
        .unwrap(),
        1,
    );
    assert_eq!(report(&conn, &req), built);

    conn.execute("UPDATE valuation_hour SET state='not_yet_valued'", [])
        .unwrap();
    let pending = report(&conn, &req);
    assert_eq!(pending["totals"][0]["list_value"]["nanos"], 0);
    assert_eq!(
        pending["totals"][0]["list_value"]["not_yet_valued_hours"],
        1
    );
    assert_eq!(
        conn.execute(
            "DELETE FROM summary_cell WHERE cell_id=(
                 SELECT MIN(cell_id) FROM summary_cell WHERE kind=0 AND hour_number=0)",
            [],
        )
        .unwrap(),
        1,
    );
    let repaired_read = report(&conn, &req);
    assert_eq!(old_members(repaired_read.clone()), recorded);
    assert_eq!(repaired_read, pending);
}

#[test]
fn ordinary_batch_accepts_common_normalized_bounds_only() {
    let chart = request(&["project", "charge_basis"], 1, DAY_MS - 1);
    let mut list = request(&["model"], 2, DAY_MS);
    list.grain = "range".into();
    assert!(OrdinaryBatch::new(&[&chart, &list]).is_ok());

    for different in [
        ReportRequest {
            grain: "hour".into(),
            ..list.clone()
        },
        ReportRequest {
            timezone: "Asia/Kolkata".into(),
            ..list.clone()
        },
        ReportRequest {
            to_ms: Some(DAY_MS + 1),
            ..list.clone()
        },
        ReportRequest {
            filters: BTreeMap::from([("origin".into(), vec![Some("unmanaged".into())])]),
            ..list.clone()
        },
        ReportRequest {
            filters: BTreeMap::from([("plan".into(), vec![Some("api".into())])]),
            ..list.clone()
        },
        ReportRequest {
            grouping: vec!["alfonso".into()],
            ..list.clone()
        },
        ReportRequest {
            from_ms: None,
            to_ms: None,
            ..list.clone()
        },
    ] {
        assert!(OrdinaryBatch::new(&[&chart, &different]).is_err());
    }
    let invalid = ReportRequest {
        grouping: vec!["model".into(), "model".into()],
        ..list
    };
    assert!(matches!(OrdinaryBatch::new(&[&chart, &invalid]),
        Err(ReportError::Refused(ReportRefusal::DuplicateGrouping(name))) if name == "model"));
    assert!(OrdinaryBatch::new(&[]).is_err());
}
