//! Republishing an hour writes the rows that changed and no others, and still
//! leaves exactly what a build from empty tables would.
use super::*;
use crate::report::hourly::tests::{adjust, compare, correct_basis};

/// Every table a publication fills, children before the rows they belong to.
const DERIVED: [&str; 15] = [
    "summary_quantity",
    "summary_money",
    "summary_cell",
    "summary_cost_frequency",
    "summary_atom_cell",
    "valuation_cell",
    "attribution_cell",
    "attribution_valuation_cell",
    "valuation_run_cell",
    "valuation_run_day",
    "valuation_run_hour_global",
    "runs_extra_money",
    "runs_extra_quantity",
    "runs_extra_weight",
    "runs_extra",
];
/// Tables whose rows may point at a detail group, with their key columns.
const WITH_DETAILS: [(&str, &str); 4] = [
    (
        "summary_atom_cell",
        "c.kind,c.hour_number,c.atom_id,c.provider,c.model",
    ),
    (
        "valuation_run_cell",
        "c.kind,c.hour_number,c.owner_id,c.provider,c.model,c.attribution",
    ),
    ("valuation_run_day", "c.owner_id,c.attribution,c.day"),
    ("valuation_run_hour_global", "c.hour_number,c.owner_id"),
];

#[derive(Clone, Copy)]
struct Usage<'a> {
    id: &'a str,
    at: Option<i64>,
    producer: &'a str,
    owner: &'a str,
    model: &'a str,
    /// A plan account, or none for a metered call.
    plan: Option<&'a str>,
    input: Option<i64>,
    exponent: i32,
}

const METERED: Usage<'_> = Usage {
    id: "",
    at: Some(5),
    producer: "broca",
    owner: "run-0",
    model: "A",
    plan: None,
    input: Some(40),
    exponent: 0,
};

fn record(conn: &mut Connection, usage: Usage<'_>) -> String {
    let broca = usage.producer == "broca";
    let mut request: EventRecordRequest = serde_json::from_value(json!({
        "producer":usage.producer,"producer_ref":usage.id,"occurred_at_ms":usage.at,
        "provider":"provider","model":usage.model,"account_ref":usage.plan,
        "session":(!broca).then_some(usage.owner),"run_ref":broca.then_some(usage.owner),
        "charge_basis":if usage.plan.is_some() {"subscription_included"} else {"metered_api"},
        "measurements":[
            {"role":"input","unit":"token","kind":"billed","source":"fixture",
                "quantity_units":usage.input,"quantity_exponent":usage.input.map(|_|usage.exponent)},
            {"role":"output","unit":"token","kind":"billed","source":"fixture",
                "quantity_units":20,"quantity_exponent":0}
        ]
    }))
    .unwrap();
    request.runner = broca.then(|| "broca".into());
    ingest::record_event(conn, &request, 1).unwrap().event_id
}

/// Records what the pricing pass would: a charge for each measurement of the
/// call, replacing its current one.
fn charge(
    c: &mut Connection,
    id: &str,
    state: &str,
    generation: i64,
    amount: Option<i64>,
    currency: &str,
) {
    let tx = c.transaction().unwrap();
    let currency = if state == "unpriced" {
        None
    } else {
        Some(currency)
    };
    tx.execute(
        "UPDATE usage_event SET pricing_generation=?2,currency=?3 WHERE event_id=?1",
        rusqlite::params![id, generation, currency],
    )
    .unwrap();
    let mut stmt=tx.prepare("SELECT m.role,m.unit,(SELECT h.charge_key FROM priced_charge h WHERE h.event_key=m.event_key AND h.role=m.role AND h.unit=m.unit AND NOT EXISTS(SELECT 1 FROM priced_charge child WHERE child.supersedes=h.charge_key)) FROM measurement m JOIN usage_event e USING(event_key) WHERE e.event_id=?1").unwrap();
    let roles = stmt
        .query_map([id], |r| {
            Ok((
                r.get::<_, String>(0)?,
                r.get::<_, String>(1)?,
                r.get::<_, Option<i64>>(2)?,
            ))
        })
        .unwrap()
        .collect::<Result<Vec<_>, _>>()
        .unwrap();
    drop(stmt);
    for (role, unit, predecessor) in roles {
        let priced = state == "priced";
        tx.execute("INSERT INTO priced_charge(event_key,role,unit,pricing_generation,outcome,charge_basis,basis_covered,currency,charge_nanos,unpriced_reason,rate_units,rate_exponent,floor_state,catalog_source,resolved_at_ms,catalog_entry,origin,recorded_at_ms,supersedes) VALUES((SELECT event_key FROM usage_event WHERE event_id=?1),?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,?12,?17,?13,?14,?15,'pricing_pass',1,?16)",rusqlite::params![id,role,unit,generation,state,if state=="covered"{"subscription_included"}else{"metered_api"},i64::from(state=="covered"),currency,if priced{Some(amount.unwrap_or(17))}else if state=="covered"{Some(0)}else{None},if state=="unpriced"{Some("no_rate")}else{None},if priced{Some(1)}else{None},if priced{Some(9)}else{None},if priced{Some("fixture")}else{None},if priced{Some(1)}else{None},if priced{Some("{}")}else{None},predecessor,if priced{Some("none")}else{None}]).unwrap();
    }
    tx.commit().unwrap();
}

fn regroup(conn: &mut Connection, run: &str, revision: i64) {
    let mut moved = run_fact(run, "project-b", &format!("job-{revision}"));
    moved["fact_id"] = json!(format!("fact-{run}-{revision}"));
    moved["supersedes"] = json!(if revision == 2 {
        format!("fact-{run}")
    } else {
        format!("fact-{run}-{}", revision - 1)
    });
    moved["recorded_at_ms"] = json!(revision);
    let job = job_fact(&format!("job-{revision}"), "project-b");
    publish_facts(conn, Publisher::Prefrontal, vec![moved, job]);
}

/// Four runs and two sessions over two hours and an undated one, including
/// cells whose fractions, second currency or second plan need detail rows.
fn fixture() -> Connection {
    let mut conn = conn();
    conn.execute(
        "UPDATE summary_audit_state SET next_due_ms=9223372036854775807",
        [],
    )
    .unwrap();
    rate(&conn, "A", 1_234_567);
    rate(&conn, "B", 7_654_321);
    for account in ["pool-a", "pool-b"] {
        plan(&conn, PlanLedger::Account, "provider", account, 0, None);
    }
    let mut facts = Vec::new();
    for run in ["run-0", "run-1", "run-2", "run-3"] {
        lifecycle(&mut conn, run, 1, 2);
        let job = format!("job-{run}");
        facts.extend([
            run_fact(run, "project-a", &job),
            job_fact(&job, "project-a"),
        ]);
    }
    publish_facts(&mut conn, Publisher::Prefrontal, facts);
    for (index, owner) in ["run-0", "run-1", "run-2", "run-3", "ses-0", "ses-1"]
        .into_iter()
        .enumerate()
    {
        let offset = i64::try_from(index).unwrap();
        let base = Usage {
            owner,
            producer: if owner.starts_with("run") {
                "broca"
            } else {
                "opencode"
            },
            at: Some(10 + offset),
            ..METERED
        };
        let metered = record(
            &mut conn,
            Usage {
                id: &format!("metered-{owner}"),
                ..base
            },
        );
        charge(&mut conn, &metered, "priced", 1, Some(100 + offset), "USD");
        for account in ["pool-a", "pool-b"] {
            let covered = record(
                &mut conn,
                Usage {
                    id: &format!("{account}-{owner}"),
                    plan: Some(account),
                    ..base
                },
            );
            charge(&mut conn, &covered, "covered", 1, None, "USD");
        }
        if index % 2 == 1 {
            let other = record(
                &mut conn,
                Usage {
                    id: &format!("euro-{owner}"),
                    exponent: -1,
                    input: Some(5),
                    ..base
                },
            );
            charge(&mut conn, &other, "priced", 1, Some(200 + offset), "EUR");
            for (name, at, input) in [
                ("later", Some(HOUR_MS + offset), Some(9)),
                ("unknown", Some(HOUR_MS + offset), None),
                ("undated", None, Some(3)),
            ] {
                record(
                    &mut conn,
                    Usage {
                        id: &format!("{name}-{owner}"),
                        at,
                        input,
                        model: "B",
                        ..base
                    },
                );
            }
        }
    }
    settle(&mut conn);
    publish(&mut conn).unwrap();
    for table in DERIVED {
        assert_ne!(count(&conn, table), 0, "the fixture must fill {table}");
    }
    conn
}

fn count(conn: &Connection, from: &str) -> i64 {
    conn.query_row(&format!("SELECT count(*) FROM {from}"), [], |row| {
        row.get(0)
    })
    .unwrap()
}

/// Catches the execution projection up with recorded calls and facts.
fn settle(conn: &mut Connection) {
    for _ in 0..100 {
        if !execution::has_pending(conn).unwrap() {
            return;
        }
        let tx = conn.transaction().unwrap();
        execution::drain_batch(&tx).unwrap();
        tx.commit().unwrap();
    }
    panic!("the execution projection did not drain");
}

/// Republishes every stale hour through the refresher's three passes. A failed
/// publication drops its transaction, as the refresher does.
fn publish(conn: &mut Connection) -> Result<(), ReportError> {
    const STEPS: usize = 2_000;
    let mut summary = SummaryMaintenance::default();
    for step in 0.. {
        assert!(step < STEPS, "summaries did not drain");
        if summary.read_chunk(conn, 1)? {
            let tx = conn.transaction()?;
            summary.publish(&tx, 1)?;
            tx.commit()?;
        } else if !summary.has_pending() {
            break;
        }
    }
    let mut atoms = AtomMaintenance::default();
    for step in 0.. {
        assert!(step < STEPS, "atoms did not drain");
        if atoms.read_chunk(conn)? {
            let tx = conn.transaction()?;
            atoms.publish(&tx)?;
            tx.commit()?;
        } else if !atoms.has_pending() {
            break;
        }
    }
    prepare(conn);
    let mut values = ValuationMaintenance::default();
    for step in 0.. {
        assert!(step < STEPS, "valuations did not drain");
        if values.read_chunk(conn, i64::MAX)? {
            let tx = conn.transaction()?;
            values.publish(&tx)?;
            tx.commit()?;
        } else if !values.has_pending() {
            break;
        }
    }
    for queue in [
        "summary_dirty_hour",
        "summary_hour WHERE built_revision IS NOT revision",
        "summary_atom_dirty_hour",
        "summary_atom_hour WHERE built_revision IS NOT revision",
        "valuation_hour WHERE state='dirty'",
        "attribution_hour a JOIN valuation_hour v USING(kind,hour_number) JOIN summary_hour s USING(kind,hour_number)
            WHERE a.summary_revision IS NOT s.revision OR a.valuation_revision IS NOT v.revision
               OR a.summary_attribution_revision IS NOT a.revision OR a.valuation_attribution_revision IS NOT a.revision",
        "valuation_run_dirty_hour",
        "valuation_run_hour r JOIN valuation_hour v USING(kind,hour_number) WHERE r.revision<>v.revision",
        "valuation_run_day_dirty",
    ] {
        assert_eq!(count(conn, queue), 0, "still stale: {queue}");
    }
    Ok(())
}

/// Marks every hour for a rebuild, as a write to each of them would.
fn invalidate(conn: &Connection) {
    conn.execute_batch(
        "UPDATE summary_hour SET revision=revision+1;
         INSERT OR IGNORE INTO summary_dirty_hour SELECT kind,hour_number FROM summary_hour;",
    )
    .unwrap();
}

fn columns(conn: &Connection, table: &str) -> Vec<String> {
    conn.prepare(&format!("SELECT name FROM pragma_table_info('{table}')"))
        .unwrap()
        .query_map([], |row| row.get(0))
        .unwrap()
        .collect::<rusqlite::Result<_>>()
        .unwrap()
}

fn lines(conn: &Connection, sql: &str) -> Vec<String> {
    let mut lines: Vec<String> = conn
        .prepare(sql)
        .unwrap()
        .query_map([], |row| row.get(0))
        .unwrap()
        .collect::<rusqlite::Result<_>>()
        .unwrap();
    lines.sort();
    lines
}

/// What the derived tables say, with a row's parent named by the parent's key
/// instead of its local identifier.
fn contents(conn: &Connection) -> BTreeMap<String, Vec<String>> {
    let mut contents = BTreeMap::new();
    for table in &DERIVED[2..11] {
        let columns: Vec<_> = columns(conn, table)
            .into_iter()
            .filter(|column| column != "cell_id" && column != "extra")
            .collect();
        contents.insert(
            (*table).to_owned(),
            lines(
                conn,
                &format!("SELECT json_array({}) FROM {table}", columns.join(",")),
            ),
        );
    }
    let cell = columns(conn, "summary_cell");
    let cell: Vec<_> = cell
        .iter()
        .filter(|column| *column != "cell_id" && *column != "payload")
        .map(|column| format!("c.{column}"))
        .collect();
    for table in &DERIVED[..2] {
        let columns = columns(conn, table);
        contents.insert(
            (*table).to_owned(),
            lines(
                conn,
                &format!(
                    "SELECT json_array({},d.{}) FROM {table} d JOIN summary_cell c USING(cell_id)",
                    cell.join(","),
                    columns[1..].join(",d.")
                ),
            ),
        );
    }
    let mut groups = 0;
    for (table, key) in WITH_DETAILS {
        groups += count(conn, &format!("{table} WHERE extra IS NOT NULL"));
        for detail in &DERIVED[11..14] {
            let columns = columns(conn, detail);
            contents.insert(
                format!("{table}.{detail}"),
                lines(
                    conn,
                    &format!(
                        "SELECT json_array({key},d.{}) FROM {table} c JOIN {detail} d USING(extra)",
                        columns[1..].join(",d.")
                    ),
                ),
            );
        }
    }
    assert_eq!(groups, count(conn, "runs_extra"), "a detail group leaked");
    contents
}

/// The local identifier behind each key, for the tables that have one.
fn identities(conn: &Connection) -> BTreeMap<&'static str, Vec<String>> {
    let mut identities = BTreeMap::new();
    for (table, id, key) in [
        (
            "summary_cell",
            "cell_id",
            "kind,hour_number,provider,model,account,auth_selection,charge_basis,work_class,project,producer,runner,harness,currency,paying_credential",
        ),
        (
            "attribution_cell",
            "rowid",
            "kind,hour_number,currency,attribution,provider,model",
        ),
        (
            "attribution_valuation_cell",
            "rowid",
            "kind,hour_number,currency,attribution,provider,model,plan_key",
        ),
    ] {
        identities.insert(
            table,
            lines(conn, &format!("SELECT json_array({key},{id}) FROM {table}")),
        );
    }
    for (table, key) in WITH_DETAILS {
        identities.insert(
            table,
            lines(
                conn,
                &format!("SELECT json_array({key},extra) FROM {table} c WHERE extra IS NOT NULL"),
            ),
        );
    }
    identities
}

/// Counts row writes by table, including those of triggers and cascades. The
/// second kind of trigger fires when an UPDATE names a column whose value it
/// doesn't change, which would rewrite that column's index entries for nothing.
fn watch(conn: &Connection) {
    conn.execute_batch("CREATE TEMP TABLE writes(name TEXT);")
        .unwrap();
    for table in DERIVED {
        for operation in ["INSERT", "UPDATE", "DELETE"] {
            conn.execute_batch(&format!(
                "CREATE TEMP TRIGGER watch_{table}_{operation} AFTER {operation} ON {table}
                 BEGIN INSERT INTO writes VALUES('{operation} {table}'); END;"
            ))
            .unwrap();
        }
        for column in columns(conn, table) {
            conn.execute_batch(&format!(
                "CREATE TEMP TRIGGER watch_{table}_{column} AFTER UPDATE OF {column} ON {table}
                 WHEN OLD.{column} IS NEW.{column}
                 BEGIN INSERT INTO writes VALUES('needless {table}.{column}'); END;"
            ))
            .unwrap();
        }
    }
}

fn writes(conn: &Connection) -> BTreeMap<String, i64> {
    let writes = conn
        .prepare("SELECT name,count(*) FROM writes GROUP BY name")
        .unwrap()
        .query_map([], |row| Ok((row.get(0)?, row.get(1)?)))
        .unwrap()
        .collect::<rusqlite::Result<_>>()
        .unwrap();
    conn.execute("DELETE FROM writes", []).unwrap();
    writes
}

fn expected(writes: &[(&str, i64)]) -> BTreeMap<String, i64> {
    writes
        .iter()
        .map(|(name, count)| ((*name).to_owned(), *count))
        .collect()
}

/// What the same ledger publishes into empty tables.
fn from_empty(conn: &mut Connection) -> BTreeMap<String, Vec<String>> {
    for table in DERIVED {
        conn.execute(&format!("DELETE FROM {table}"), []).unwrap();
    }
    invalidate(conn);
    publish(conn).unwrap();
    contents(conn)
}

#[test]
fn an_identical_rebuild_writes_no_derived_row() {
    let mut conn = fixture();
    let (before, ids) = (contents(&conn), identities(&conn));
    watch(&conn);
    invalidate(&conn);
    publish(&mut conn).unwrap();
    assert_eq!(writes(&conn), BTreeMap::new());
    assert_eq!(contents(&conn), before);
    assert_eq!(identities(&conn), ids);
}

#[test]
fn one_new_call_writes_only_the_rows_it_changes() {
    let mut conn = fixture();
    let ids = identities(&conn);
    watch(&conn);
    let id = record(
        &mut conn,
        Usage {
            id: "one-more",
            at: Some(500),
            ..METERED
        },
    );
    charge(&mut conn, &id, "priced", 1, Some(7), "USD");
    settle(&mut conn);
    publish(&mut conn).unwrap();
    assert_eq!(
        writes(&conn),
        expected(&[
            ("UPDATE summary_cell", 1),
            ("UPDATE summary_quantity", 2),
            ("UPDATE summary_money", 1),
            // The sample at this new price; the one at the old price stays.
            ("INSERT summary_cost_frequency", 1),
            ("UPDATE summary_atom_cell", 1),
            ("UPDATE valuation_cell", 1),
            ("UPDATE attribution_cell", 1),
            ("UPDATE attribution_valuation_cell", 1),
            ("UPDATE valuation_run_cell", 1),
            // The execution's day and the day of all executions together.
            ("UPDATE valuation_run_day", 2),
            ("UPDATE valuation_run_hour_global", 1),
            // This run has whole tokens only, but the day and the hour of all
            // executions include other runs' fractions.
            ("UPDATE runs_extra_quantity", 2),
        ])
    );
    assert_eq!(identities(&conn), ids);

    // This run's cells keep fractions and euros in detail rows.
    let id = record(
        &mut conn,
        Usage {
            id: "one-more-euro",
            at: Some(600),
            owner: "run-1",
            input: Some(5),
            exponent: -1,
            ..METERED
        },
    );
    charge(&mut conn, &id, "priced", 1, Some(9), "EUR");
    settle(&mut conn);
    publish(&mut conn).unwrap();
    assert_eq!(
        writes(&conn),
        expected(&[
            ("UPDATE summary_cell", 1),
            ("UPDATE summary_quantity", 2),
            ("UPDATE summary_money", 1),
            ("INSERT summary_cost_frequency", 1),
            ("UPDATE summary_atom_cell", 1),
            ("UPDATE valuation_cell", 1),
            ("UPDATE attribution_cell", 1),
            ("UPDATE attribution_valuation_cell", 1),
            ("UPDATE valuation_run_cell", 1),
            ("UPDATE valuation_run_day", 2),
            ("UPDATE valuation_run_hour_global", 1),
            // One detail group each for the two hour cells, two days and the
            // hour's rollup.
            ("UPDATE runs_extra_money", 5),
            ("UPDATE runs_extra_quantity", 5),
        ])
    );
    assert_eq!(identities(&conn), ids);
    let published = contents(&conn);
    assert_eq!(from_empty(&mut conn), published);
}

#[test]
fn a_corrected_call_leaves_no_row_under_its_old_key() {
    let mut conn = fixture();
    let ids = identities(&conn);
    watch(&conn);
    // The session's euro call is alone under its dimensions.
    let id: String = conn
        .query_row(
            "SELECT event_id FROM usage_event WHERE producer_ref='euro-ses-1'",
            [],
            |row| row.get(0),
        )
        .unwrap();
    correct_basis(&mut conn, &id);
    settle(&mut conn);
    publish(&mut conn).unwrap();
    let writes = writes(&conn);
    for (table, rows) in [
        ("summary_cell", 1),
        ("summary_quantity", 2),
        ("summary_money", 1),
        ("valuation_cell", 1),
        ("attribution_valuation_cell", 1),
    ] {
        assert_eq!(writes[&format!("DELETE {table}")], rows, "{writes:?}");
    }
    let after = identities(&conn);
    let kept = ids["summary_cell"]
        .iter()
        .filter(|id| after["summary_cell"].contains(id))
        .count();
    assert_eq!(kept, ids["summary_cell"].len() - 1);
    let published = contents(&conn);
    assert_eq!(from_empty(&mut conn), published);
}

#[test]
fn a_rebuild_repairs_every_column_and_removes_stray_rows() {
    let mut conn = fixture();
    let sound = contents(&conn);
    conn.execute_batch("PRAGMA ignore_check_constraints=ON;")
        .unwrap();
    // The damage may break references, but the rebuild must run with the
    // foreign keys and cascades it relies on.
    let damage = |conn: &Connection, sql: &str| {
        conn.execute_batch(&format!(
            "PRAGMA foreign_keys=OFF; {sql}; PRAGMA foreign_keys=ON;"
        ))
        .unwrap();
    };
    let other: i64 = conn
        .query_row("SELECT max(value_id) FROM summary_value", [], |row| {
            row.get(0)
        })
        .unwrap();
    for table in &DERIVED[..14] {
        let values: Vec<(String, String)> = conn
            .prepare(&format!(
                "SELECT name,type FROM pragma_table_info('{table}') WHERE pk=0 AND name NOT IN ('kind','hour_number','extra')"
            ))
            .unwrap()
            .query_map([], |row| Ok((row.get(0)?, row.get(1)?)))
            .unwrap()
            .collect::<rusqlite::Result<_>>()
            .unwrap();
        // A summary cell's dimensions are its key, not values to repair.
        for (column, kind) in values
            .iter()
            .filter(|(column, _)| *table != "summary_cell" || column == "payload")
        {
            let damaged = match (column.as_str(), kind.as_str()) {
                ("weight_member" | "zero_weight_members", _) => other.to_string(),
                (_, "INTEGER") => format!("coalesce({column},0)+1"),
                _ => "'damaged'".to_owned(),
            };
            damage(&conn, &format!("UPDATE {table} SET {column}={damaged}"));
            assert_ne!(contents(&conn), sound, "{table}.{column}");
            invalidate(&conn);
            publish(&mut conn).unwrap();
            assert!(
                contents(&conn) == sound,
                "{table}.{column} was not repaired"
            );
        }
    }
    for (table, change) in [
        ("summary_cell", ("project", "-1")),
        ("summary_quantity", ("exponent", "-7")),
        ("summary_money", ("currency", "-1")),
        ("summary_cost_frequency", ("nanos", "-1")),
        ("summary_atom_cell", ("model", "-1")),
        ("valuation_cell", ("cell_key", "'stray'")),
        ("attribution_cell", ("model", "-1")),
        ("attribution_valuation_cell", ("plan_key", "'stray'")),
        ("valuation_run_cell", ("model", "-1")),
        ("valuation_run_hour_global", ("hour_number", "23")),
        ("runs_extra_money", ("currency", "'stray'")),
        ("runs_extra_quantity", ("role", "'stray'")),
        ("runs_extra_weight", ("member", "-1")),
    ] {
        let all = columns(&conn, table);
        let copied: Vec<_> = all
            .iter()
            .filter(|column| *column != "cell_id" || table != "summary_cell")
            .map(|column| {
                let source = if column == change.0 {
                    change.1
                } else if column == "extra" && !table.starts_with("runs_extra") {
                    "NULL"
                } else {
                    column
                };
                (column.as_str(), source)
            })
            .collect();
        let (into, from): (Vec<_>, Vec<_>) = copied.into_iter().unzip();
        damage(
            &conn,
            &format!(
                "INSERT INTO {table}({}) SELECT {} FROM {table} LIMIT 1",
                into.join(","),
                from.join(",")
            ),
        );
        assert_ne!(contents(&conn), sound, "{table}");
        invalidate(&conn);
        publish(&mut conn).unwrap();
        assert!(contents(&conn) == sound, "{table} kept a stray row");
    }
}

#[test]
fn a_stopped_publication_leaves_the_old_hour_and_its_queue() {
    // Each publication's transaction: the tables it fills and its queue. The
    // detail tables are first reached by the pass that needs them first.
    let publications: [(&[&str], &str); 5] = [
        (
            &[
                "summary_cell",
                "summary_quantity",
                "summary_money",
                "summary_cost_frequency",
                "attribution_cell",
            ],
            "summary_dirty_hour",
        ),
        (
            &[
                "summary_atom_cell",
                "runs_extra",
                "runs_extra_money",
                "runs_extra_quantity",
            ],
            "summary_atom_dirty_hour",
        ),
        (
            &["valuation_cell", "attribution_valuation_cell"],
            "valuation_hour WHERE state='dirty'",
        ),
        (
            &["valuation_run_cell", "runs_extra_weight"],
            "valuation_run_dirty_hour",
        ),
        (
            &["valuation_run_day", "valuation_run_hour_global"],
            "valuation_run_day_dirty",
        ),
    ];
    let mut conn = fixture();
    for (tables, queue) in publications {
        for table in tables {
            // A new run with fractions, euros and two plans adds a row to
            // every derived table.
            let run = format!("new-{table}");
            for (name, plan) in [
                ("euro", None),
                ("pool-a", Some("pool-a")),
                ("pool-b", Some("pool-b")),
            ] {
                let id = record(
                    &mut conn,
                    Usage {
                        id: &format!("{name}-{run}"),
                        owner: &run,
                        plan,
                        input: Some(5),
                        exponent: -1,
                        ..METERED
                    },
                );
                let state = if plan.is_some() { "covered" } else { "priced" };
                charge(&mut conn, &id, state, 1, Some(1_000), "EUR");
            }
            settle(&mut conn);
            for operation in ["INSERT", "UPDATE", "DELETE"] {
                conn.execute_batch(&format!(
                    "CREATE TEMP TRIGGER stop_{operation} BEFORE {operation} ON {table}
                     BEGIN SELECT RAISE(ABORT,'stopped'); END;"
                ))
                .unwrap();
            }
            let before = contents(&conn);
            let error = publish(&mut conn).expect_err("the publication must stop");
            assert!(
                format!("{error:?}").contains("stopped"),
                "{table}: {error:?}"
            );
            let after = contents(&conn);
            for name in tables.iter().filter(|name| after.contains_key(**name)) {
                assert_eq!(after[*name], before[*name], "stopped at {table}");
            }
            assert_ne!(count(&conn, queue), 0, "{table}: the hour must stay queued");
            for operation in ["INSERT", "UPDATE", "DELETE"] {
                conn.execute_batch(&format!("DROP TRIGGER stop_{operation}"))
                    .unwrap();
            }
            publish(&mut conn).unwrap();
        }
    }
    let published = contents(&conn);
    assert_eq!(from_empty(&mut conn), published);
}

/// The served reports. Plan fees are left out: a day with a stale hour doesn't
/// allocate them yet, so they differ by design before and after a rebuild. The
/// comparison with a build from empty tables covers the weights fees use.
fn replies(conn: &Connection) -> Value {
    fn without_fees(value: &mut Value) {
        match value {
            Value::Object(members) => {
                members.retain(|name, _| !name.starts_with("deduced") && !name.contains("fee"));
                members.values_mut().for_each(without_fees);
            }
            Value::Array(items) => items.iter_mut().for_each(without_fees),
            _ => {}
        }
    }
    let mut replies = Vec::new();
    for (grain, timezone, grouping) in [
        (
            "day",
            "Asia/Kolkata",
            &["plan", "plan_account", "model"][..],
        ),
        ("hour", "UTC", &["project", "charge_basis"]),
        ("day", "UTC", &["alfonso", "project_id"]),
    ] {
        let request = ReportRequest {
            grouping: grouping.iter().map(|name| (*name).into()).collect(),
            grain: grain.into(),
            timezone: timezone.into(),
            from_ms: Some(0),
            to_ms: Some(DAY_MS),
            ..ReportRequest::default()
        };
        replies.push(serde_json::to_value(spend_report(conn, &request, NOW).unwrap()).unwrap());
    }
    let list = runs(conn, 0, DAY_MS, &json!({}), true);
    replies.push(json!({"rows":list["rows"],"totals":list["totals"]}));
    let mut replies = Value::Array(replies);
    without_fees(&mut replies);
    replies
}

/// Where two replies first differ; whole replies are too long to read.
fn difference(left: &Value, right: &Value) -> Option<String> {
    let inside = |name: &str, left: &Value, right: &Value| {
        difference(left, right).map(|rest| format!("{name}.{rest}"))
    };
    match (left, right) {
        (Value::Object(left), Value::Object(right)) if left.keys().eq(right.keys()) => left
            .iter()
            .find_map(|(name, value)| inside(name, value, &right[name])),
        (Value::Array(left), Value::Array(right)) if left.len() == right.len() => left
            .iter()
            .zip(right)
            .enumerate()
            .find_map(|(index, (left, right))| inside(&index.to_string(), left, right)),
        _ => (left != right).then(|| format!(" {left} != {right}")),
    }
}

#[test]
fn every_step_of_a_random_history_publishes_what_the_ledger_says() {
    const UNRATED: i32 = 16;
    const RATED: i32 = 19;
    for seed in [3_u64, 71, 40_009] {
        let mut state = seed;
        let mut next = |limit: usize| {
            state = state.wrapping_mul(6364136223846793005).wrapping_add(1);
            usize::try_from((state >> 32) % u64::try_from(limit).unwrap()).unwrap()
        };
        let mut conn = fixture();
        let mut metered: Vec<(String, i64, bool)> = Vec::new();
        let mut regrouped = 1;
        for step in 0..24 {
            let label = format!("seed {seed} step {step}");
            match (step, next(8)) {
                (6, _) => plan(
                    &conn,
                    PlanLedger::Account,
                    "provider",
                    "pool-c",
                    HOUR_MS / 2,
                    None,
                ),
                (12, _) => rate(&conn, "A", 2_222_222),
                // Without rates its hour isn't valued, so that hour's value
                // cells go and come back when the rates arrive.
                (UNRATED, _) => {
                    record(
                        &mut conn,
                        Usage {
                            id: &label,
                            model: "C",
                            ..METERED
                        },
                    );
                }
                (RATED, _) => rate(&conn, "C", 3_333_333),
                (_, 5) if !metered.is_empty() => {
                    let pick = next(metered.len());
                    let (id, generation, priced) = &mut metered[pick];
                    *generation += 1;
                    // The ledger never takes a price's currency back.
                    *priced |= next(2) == 0;
                    let state = if *priced { "priced" } else { "unpriced" };
                    let nanos = i64::try_from(next(900)).unwrap();
                    charge(&mut conn, id, state, *generation, Some(nanos), "USD");
                }
                (_, 6) if metered.iter().any(|(_, _, priced)| *priced) => {
                    let pick = metered.iter().position(|(_, _, priced)| *priced).unwrap();
                    if next(2) == 0 {
                        let (id, _, _) = metered.swap_remove(pick);
                        correct_basis(&mut conn, &id);
                    } else {
                        adjust(&mut conn, &metered[pick].0, "USD", -3, &label);
                    }
                }
                (_, 7) => {
                    regrouped += 1;
                    regroup(&mut conn, "run-2", regrouped);
                }
                _ => {
                    let owner = ["run-0", "run-1", "run-9", "ses-0", "ses-9"][next(5)];
                    let account = [None, None, Some("pool-a"), Some("pool-c")][next(4)];
                    let undated = next(9) == 0;
                    let at = i64::try_from(next(4)).unwrap() * HOUR_MS / 2
                        + i64::try_from(next(1_000)).unwrap();
                    let id = record(
                        &mut conn,
                        Usage {
                            id: &label,
                            at: (!undated).then_some(at),
                            producer: if owner.starts_with("run") {
                                "broca"
                            } else {
                                "opencode"
                            },
                            owner,
                            model: ["A", "B"][next(2)],
                            plan: account,
                            input: [Some(0), Some(17), Some(230), None][next(4)],
                            exponent: [0, 0, -1][next(3)],
                        },
                    );
                    let nanos = i64::try_from(next(500)).unwrap();
                    let currency = ["USD", "EUR"][next(2)];
                    match (account, next(4)) {
                        (Some(_), 0) => {}
                        (None, 0) => metered.push((id, 0, false)),
                        (Some(_), _) => charge(&mut conn, &id, "covered", 1, None, "USD"),
                        (None, _) => {
                            charge(&mut conn, &id, "priced", 1, Some(nanos), currency);
                            if currency == "USD" {
                                metered.push((id, 1, true));
                            }
                        }
                    }
                }
            }
            settle(&mut conn);
            // With every hour stale, the reports reduce the ledger's own rows.
            invalidate(&conn);
            let scanned = replies(&conn);
            publish(&mut conn).unwrap();
            if (UNRATED..RATED).contains(&step) {
                // A published hour without rates withholds its whole list
                // value, while a scan still values the calls it can.
                assert_ne!(
                    count(&conn, "valuation_hour WHERE state='not_yet_valued'"),
                    0
                );
            } else {
                assert_eq!(difference(&replies(&conn), &scanned), None, "{label}");
            }
            // Hundreds of report shapes, so not after every step.
            if step % 8 == 7 {
                compare(&conn);
            }
            let published = contents(&conn);
            assert_eq!(from_empty(&mut conn), published, "{label}");
        }
    }
}
