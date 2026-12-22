use super::*;

#[test]
fn atom_tick_publishes_without_a_clean_spend_summary() {
    let state = crate::state::test_state();
    crate::ops::dispatch(&state,"spend.event.ingest",serde_json::json!({
        "producer":"broca","producer_ref":"atom-budget","run_ref":"run","charge_basis":"metered_api","occurred_at_ms":1,
        "measurements":[{"role":"input","unit":"token","kind":"billed","source":"fixture","quantity_units":12,"quantity_exponent":0}]
    })).unwrap();
    let counts = || {
        state
            .with_conn(|conn| {
                conn.query_row(
                    "SELECT (SELECT count(*) FROM summary_atom_cell c
                    JOIN execution_local_id k ON k.local_id=c.atom_id WHERE (k.kind,k.name)=('broca','run')),
                (SELECT count(*) FROM summary_atom_dirty_hour),
                (SELECT count(*) FROM summary_dirty_hour)",
                    [],
                    |row| {
                        Ok((
                            row.get::<_, i64>(0)?,
                            row.get::<_, i64>(1)?,
                            row.get::<_, i64>(2)?,
                        ))
                    },
                )
                .map_err(|error| error.to_string())
            })
            .unwrap()
    };
    let stop = AtomicBool::new(false);
    let mut atoms = astrocyte_core::report::AtomMaintenance::default();
    atom_tick(&state, &mut atoms, &stop, Duration::ZERO, None);
    assert_eq!(counts(), (0, 1, 1));
    atom_tick(&state, &mut atoms, &stop, Duration::from_secs(1), None);
    assert_eq!(counts(), (1, 0, 1));
}

#[test]
fn runs_reads_and_notices_stay_current_between_open_hour_rebuilds() {
    use rusqlite::OptionalExtension;
    use serde_json::json;

    const HOUR: i64 = 3_600_000;
    const COMPUTER: &str = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
    let state = crate::state::test_state();
    state.identify_budget_computer(Some(COMPUTER.parse().unwrap()));
    state.acknowledge_module_hello();
    let ingest = |id, time, tokens| {
        crate::ops::dispatch(&state, "spend.event.ingest", json!({
            "producer":"broca","producer_ref":id,"run_ref":"run","charge_basis":"metered_api",
            "occurred_at_ms":time,"measurements":[{"role":"input","unit":"token","kind":"billed",
            "source":"fixture","quantity_units":tokens,"quantity_exponent":0}]
        })).unwrap();
    };
    let open_dirty = || {
        state
            .with_conn(|conn| {
                conn.query_row(
                    "SELECT hour_number FROM summary_atom_dirty_hour ORDER BY hour_number",
                    [],
                    |row| row.get::<_, i64>(0),
                )
                .optional()
                .map_err(|error| error.to_string())
            })
            .unwrap()
    };
    let read = || {
        crate::ops::dispatch_with_clock(
            &state,
            crate::ops::OP_RUNS_DETAIL,
            json!({"v":2,"from_ms":HOUR,"to_ms":2*HOUR,"key":{
                "computer":COMPUTER,"kind":"run","id":{"runner":"broca","run_id":"run"}
            }}),
            || HOUR + 30_000,
        )
        .unwrap()["row"]["range"]
            .clone()
    };
    let stop = AtomicBool::new(false);
    let mut atoms = astrocyte_core::report::AtomMaintenance::default();
    let mut tick = |defer| atom_tick(&state, &mut atoms, &stop, Duration::from_secs(5), defer);

    ingest("first", HOUR + 1, 12);
    tick(None);
    assert_eq!(open_dirty(), None);
    assert_eq!(read()["tokens"]["input"], 12);

    let notices = state.open_runs_watch(true).unwrap();
    ingest("second", HOUR + 2, 20);
    assert!(
        notices.has_changed().unwrap(),
        "a committed call notifies before maintenance"
    );
    ingest("late", HOUR - 1, 100);
    tick(Some(HOUR + 2_000));
    assert_eq!(
        open_dirty(),
        Some(1),
        "closed work is rebuilt while the open hour stays dirty"
    );
    let live = read();
    assert_eq!(live["calls"], 2);
    assert_eq!(live["tokens"]["input"], 32);

    tick(None);
    assert_eq!(open_dirty(), None);
    assert_eq!(read(), live);
}

#[test]
fn valuation_tick_has_its_own_budget_after_summary_maintenance() {
    let state = crate::state::test_state();
    crate::ops::dispatch(&state,"spend.event.ingest",serde_json::json!({
        "producer":"fixture","producer_ref":"valuation-budget","charge_basis":"metered_api","occurred_at_ms":1,
        "measurements":[{"role":"input","unit":"token","kind":"billed","source":"fixture","quantity_units":12,"quantity_exponent":0}]
    })).unwrap();
    let request = serde_json::json!({"grouping":["provider"],"grain":"day","timezone":"UTC","from_ms":0,"to_ms":3_600_000});
    let mut before = crate::ops::dispatch(&state, "spend.report", request.clone()).unwrap();
    let stop = AtomicBool::new(false);
    let mut summaries = astrocyte_core::report::SummaryMaintenance::default();
    summary_tick(&state, &mut summaries, &stop);
    let query = |sql: &str| {
        state
            .with_conn(|conn| {
                conn.query_row(sql, [], |r| r.get::<_, i64>(0))
                    .map_err(|error| error.to_string())
            })
            .unwrap()
    };
    assert!(query("SELECT COUNT(*) FROM summary_cell") > 0);
    let mut valuations = astrocyte_core::report::valuation::ValuationMaintenance::default();
    valuation_tick(&state, &mut valuations, &stop, Duration::ZERO);
    assert_eq!(query("SELECT COUNT(*) FROM valuation_cell"), 0);
    assert_eq!(query("SELECT COUNT(*) FROM summary_dirty_hour"), 0);
    valuation_tick(&state, &mut valuations, &stop, Duration::from_secs(1));
    assert_eq!(
        query("SELECT COUNT(*) FROM valuation_hour WHERE state='built'"),
        1
    );
    assert_eq!(query("SELECT COUNT(*) FROM valuation_cell"), 1);
    let mut after = crate::ops::dispatch(&state, "spend.report", request).unwrap();
    // Served reads have different clock instants, but all report data is stable.
    for response in [&mut before, &mut after] {
        response["rate_staleness"]
            .as_object_mut()
            .unwrap()
            .remove("as_of_ms");
    }
    assert_eq!(after, before);
}
