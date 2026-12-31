use super::*;
use crate::{
    report::hourly::valuation::{
        execution::{Valuer, DAY_WEIGHT_ROWS},
        fees::{DayMember, Weights},
        PlanMember, PlanRecordId, ValuationMaintenance,
    },
    store::VmCounter,
    subscription::PlanLedger,
    test_support,
};
use std::{hint::black_box, time::Instant};

const DAY: i64 = 86_400_000;
const HOUR: i64 = 3_600_000;
const DAYS: i64 = 30;
const NOW: i64 = DAYS * DAY;
const POPULATION: i64 = 3_000 * DAYS;
const PLAN_COUNT: i64 = 19;
const PAGE: usize = 50;
const REPEATS: usize = 13;

fn query(filters: &Filters) -> Query {
    Query::new(
        &RangeRequest {
            from_ms: NOW - 7 * DAY,
            to_ms: NOW,
            filters,
            include_unmanaged: false,
        },
        StatusSnapshot::default(),
        NOW,
    )
    .unwrap()
}

fn explain(conn: &Connection, sql: &str, params: &[Value]) -> Vec<String> {
    conn.prepare(&format!("EXPLAIN QUERY PLAN {sql}"))
        .unwrap()
        .query_map(rusqlite::params_from_iter(params), |row| row.get(3))
        .unwrap()
        .collect::<rusqlite::Result<_>>()
        .unwrap()
}

#[test]
fn runs_v2_page_of_all_or_one_runner_seeks_wire_order_without_sorting() {
    let conn = test_support::conn();
    let cursor = Cursor {
        sort_start_ms: NOW - DAY,
        key: identity(("broca".into(), "fixture-run".into())).unwrap(),
        revision: 0,
        digest: String::new(),
    };
    for filters in [
        serde_json::json!({}),
        serde_json::json!({"runner":[{"runner":"broca"},{"runner":"thalamus","harness":"pi"}]}),
    ] {
        let (sql, params) = query(&serde_json::from_value(filters).unwrap())
            .page_sql(Some((&cursor).into()), PAGE)
            .unwrap();
        let plan = explain(&conn, &sql, &params);
        assert!(
            plan.iter()
                .any(|line| line.starts_with("SEARCH k USING PRIMARY KEY")
                    && line.contains("sort_start_ms,kind,name")),
            "{plan:?}"
        );
        assert!(
            !plan.iter().any(|line| line.contains("ORDER BY")),
            "{plan:?}"
        );
    }
}

#[test]
fn runs_v2_fee_allocation_reads_a_covering_hour_range() {
    let conn = test_support::conn();
    let plan = explain(&conn, DAY_WEIGHT_ROWS, &[0.into(), 24.into()]);
    assert!(
        plan.iter().any(
            |line| line.contains("USING COVERING INDEX valuation_fee_weights")
                && line.contains("hour_number>? AND hour_number<?")
        ),
        "{plan:?}"
    );
}

#[test]
#[ignore = "measures the Runs read stages against a large synthetic projection"]
fn runs_v2_live_shape_selection_and_allocation() {
    let mut conn = test_support::conn();
    let tx = conn.transaction().unwrap();
    seed_executions(&tx);
    seed_valuation(&tx);
    tx.commit().unwrap();

    compare_selection(&conn);
    compare_allocation(&conn);
}

fn seed_executions(conn: &Connection) {
    // Four consecutive executions share a timestamp. The public text order
    // within each tie differs from the insertion order of the integer IDs.
    conn.execute_batch("CREATE TEMP TABLE fixture_run (
            execution_id INTEGER PRIMARY KEY, sort_start_ms INTEGER NOT NULL,
            kind TEXT NOT NULL, name TEXT NOT NULL
        );
        INSERT INTO summary_value(value_id,value) VALUES
            (1,'runner'),(2,'job'),(3,'runs'),(4,'prefrontal'),(5,'completed'),
            (6,'fixture-owner'),(7,'fixture-workload'),(8,'fixture-project'),(9,'fixture-workspace');")
        .unwrap();
    conn.execute(
        "WITH RECURSIVE seq(i) AS (VALUES(0) UNION ALL SELECT i+1 FROM seq WHERE i+1<?1)
        INSERT INTO fixture_run SELECT i+1,(i/4)*4*?2/?3,
            CASE WHEN i%3=0 THEN 'worker' ELSE 'broca' END,printf('run-%032x',i*1844674407371)
        FROM seq",
        params![POPULATION, NOW, POPULATION],
    )
    .unwrap();
    conn.execute_batch("INSERT INTO execution_local_id SELECT execution_id,kind,name FROM fixture_run;
        INSERT INTO execution_key SELECT execution_id,sort_start_ms,'current',NULL,1 FROM fixture_run;
        INSERT INTO execution(execution_id,sort_start_ms,started_at_ms,start_source,ended_at_ms,terminal,
            last_activity_ms,ended,governing_input,first_call_ms,last_call_ms,alfonso,workload,project_id,workspace)
        SELECT execution_id,sort_start_ms,sort_start_ms,CASE kind WHEN 'worker' THEN 2 ELSE 1 END,
            sort_start_ms+15000,5,sort_start_ms+15000+(execution_id*8371)%300000,1,
            CASE kind WHEN 'worker' THEN 4 ELSE 3 END,sort_start_ms+10,sort_start_ms+14000,6,7,8,9
        FROM fixture_run;").unwrap();
}

fn seed_valuation(tx: &rusqlite::Transaction<'_>) {
    tx.execute_batch(
        "CREATE TEMP TABLE fixture_plan (n INTEGER PRIMARY KEY, account TEXT, record TEXT);",
    )
    .unwrap();
    for i in 0..PLAN_COUNT {
        let account = format!("pool-{:032x}", i * 1_844_674_407_371);
        let record = PlanRecordId {
            ledger: PlanLedger::Account,
            provider: "fixture-provider".into(),
            identity: account.clone(),
            effective_from_ms: 0,
        };
        tx.execute(
            "INSERT INTO fixture_plan VALUES(?1,?2,?3)",
            params![i, account, serde_json::to_string(&record).unwrap()],
        )
        .unwrap();
    }
    tx.execute_batch("INSERT INTO account_subscription(
            account_ref,provider,plan_name,recurring_cost_minor,currency,amount_exponent,period,effective_from_ms)
        SELECT account,'fixture-provider','fixture',2000,'USD',2,'month',0 FROM fixture_plan;")
        .unwrap();
    ValuationMaintenance::prepare(tx).unwrap();
    tx.execute(
        "WITH RECURSIVE hours(i) AS (VALUES(0) UNION ALL SELECT i+1 FROM hours WHERE i+1<?1)
        INSERT INTO summary_hour(kind,hour_number,revision,built_revision,format_version)
        SELECT 0,i,1,1,6 FROM hours",
        [DAYS * 24],
    )
    .unwrap();
    tx.execute_batch("DELETE FROM summary_dirty_hour;
        UPDATE valuation_hour SET state='built',config_generation=(SELECT config_generation FROM valuation_state);")
        .unwrap();
    // Three dimensions per execution produce wide valuation cells like the
    // published Explore cache. One plan covers each of nine out of ten runs.
    tx.execute(
        "WITH models(m) AS (VALUES('model-a'),('model-b'),('model-c')),
        cells AS (
            SELECT r.execution_id,r.sort_start_ms/?1 AS hour,
                   json_array(json_array('fixture-provider',m,p.account,NULL,'subscription_included',NULL,r.name,'broca','broca',NULL),'USD',NULL) AS key,
                   p.account,p.record
            FROM fixture_run r CROSS JOIN models
            LEFT JOIN fixture_plan p ON (r.execution_id-1)%?2=p.n AND r.execution_id%10<>0
        )
        INSERT INTO valuation_cell SELECT 0,hour,
            json_array(json(key),json_object('plan',CASE WHEN record IS NULL THEN 'none' ELSE 'fixture-provider' END,
                                               'plan_account',account,'record',json(record))),
            key,CASE WHEN record IS NULL THEN 'none' ELSE 'fixture-provider' END,account,record,
            json_object('cell',json_object('events',1,'unpriced_measurements',0,'pending_measurements',0),
                        'quantities',json_array(json_array('input','token',10000),json_array('output','token',5000)),
                        'money',json_array(json_array('USD',0))),
            CASE WHEN execution_id%17=0 THEN '0' ELSE CAST(execution_id*14000000 AS TEXT) END,'{}'
        FROM cells",
        params![HOUR, PLAN_COUNT],
    ).unwrap();
}

fn compare_selection(conn: &Connection) {
    let read = |label, query: &Query| {
        let (sql, params) = query.page_sql(None, PAGE).unwrap();
        let plan = explain(conn, &sql, &params);
        for line in plan.iter().filter(|line| {
            line.starts_with("SCAN k")
                || line.starts_with("SEARCH e")
                || line.starts_with("SEARCH k")
                || line.contains("ORDER BY")
        }) {
            println!("Runs selection {label}: {line}");
        }
        let select = || query.select(conn, None, PAGE).unwrap();
        let rows = select();
        let counter = VmCounter::start(conn);
        let _ = select();
        let steps = counter.steps();
        println!("Runs selection {label}: {steps} VM instructions");
        median(label, || (), |()| select());
        rows.into_iter()
            .map(|row| (row.sort_start_ms, row.identity))
            .collect::<Vec<_>>()
    };
    // The old selector had a timestamp-only index and joined the key registry
    // to break timestamp ties by the text kind and name.
    conn.execute_batch("CREATE INDEX execution_start_before ON execution(sort_start_ms DESC)")
        .unwrap();
    let mut before = query(&Filters::default());
    before.by_start = false;
    let sorted = read("before (join and sort)", &before);
    object_size(conn, "execution_start_before");
    conn.execute_batch("DROP INDEX execution_start_before")
        .unwrap();
    let ordered = read("after (ordered walk)", &query(&Filters::default()));
    object_size(conn, "execution_start");
    assert_eq!(ordered.len(), PAGE + 1);
    assert_eq!(sorted, ordered);
}

fn compare_allocation(conn: &Connection) {
    let account: String = conn
        .query_row("SELECT account FROM fixture_plan WHERE n=0", [], |r| {
            r.get(0)
        })
        .unwrap();
    let first_day_weight: i64 = conn
        .query_row(
            "SELECT sum(CAST(list_numerator AS INTEGER))
        FROM valuation_cell WHERE kind=0 AND hour_number BETWEEN 0 AND 23 AND plan_account=?1",
            [&account],
            |r| r.get(0),
        )
        .unwrap();
    let mut weights = Weights::default();
    weights
        .checked_add(
            DayMember {
                day_start_ms: 0,
                member: PlanMember {
                    plan: "fixture-provider".into(),
                    plan_account: Some(account.clone()),
                    record: Some(PlanRecordId {
                        ledger: PlanLedger::Account,
                        provider: "fixture-provider".into(),
                        identity: account,
                        effective_from_ms: 0,
                    }),
                },
            },
            i128::from(first_day_weight),
        )
        .unwrap();
    let read = |label| {
        println!(
            "Runs allocation {label}: {:?}",
            explain(conn, DAY_WEIGHT_ROWS, &[0.into(), 24.into()])
        );
        let fresh = || Valuer::new(conn, NOW).unwrap();
        let allocate = |mut valuer: Valuer<'_>| valuer.allocation(0, NOW).unwrap();
        let result = allocate(fresh());
        assert_eq!(
            result
                .totals(true, |_| true)
                .unwrap()
                .deduced_unspread_nanos,
            Some(0)
        );
        let (first_day, pending) = result.row(&weights).unwrap();
        assert!(pending.is_empty());
        assert_eq!(first_day.fee.round().unwrap(), 645_161_290);
        median(&format!("allocation, {label}"), fresh, allocate);
        format!("{result:?}")
    };
    println!("Runs allocation index after incremental inserts:");
    object_size(conn, "valuation_fee_weights");
    // Both indexes need the same build order for a fair page-fill comparison.
    conn.execute_batch("REINDEX valuation_fee_weights").unwrap();
    println!("Runs allocation index after bulk build:");
    object_size(conn, "valuation_fee_weights");
    let narrow = read("narrow covering index");
    conn.execute_batch("DROP INDEX valuation_fee_weights")
        .unwrap();
    let primary = read("primary-key range");
    conn.execute_batch("CREATE INDEX valuation_fee_weights_old ON valuation_cell
        (kind,hour_number,plan,plan_account,plan_record,list_numerator) WHERE plan_record IS NOT NULL")
        .unwrap();
    object_size(conn, "valuation_fee_weights_old");
    let legacy = read("old covering index");
    assert_eq!(narrow, primary);
    assert_eq!(narrow, legacy);
}

fn object_size(conn: &Connection, name: &str) {
    let (bytes, entries): (i64, i64) = conn
        .query_row(
            "SELECT sum(pgsize),sum(ncell) FROM dbstat WHERE name=?1",
            [name],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .unwrap();
    println!(
        "Runs storage {name}: {bytes} bytes, {entries} entries, {} bytes/entry",
        bytes / entries
    );
}

fn median<T, U>(label: &str, setup: impl Fn() -> T, run: impl Fn(T) -> U) {
    let mut samples = std::array::from_fn::<_, REPEATS, _>(|_| {
        let input = setup();
        let start = Instant::now();
        black_box(run(input));
        start.elapsed()
    });
    samples.sort_unstable();
    println!(
        "Runs {label}: median {:?} of {REPEATS} warm reads",
        samples[REPEATS / 2]
    );
}
