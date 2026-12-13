use std::cell::RefCell;
use std::collections::BTreeMap;
use std::time::{Duration, Instant};

thread_local! {
    static STAGES: RefCell<Option<BTreeMap<String, Duration>>> = const { RefCell::new(None) };
    static PLANS: RefCell<Option<Vec<String>>> = const { RefCell::new(None) };
}

pub(crate) fn with_plans<T>(run: impl FnOnce() -> T) -> (T, Vec<String>) {
    PLANS.with_borrow_mut(|plans| *plans = Some(Vec::new()));
    let result = run();
    (result, PLANS.with_borrow_mut(|plans| plans.take().unwrap()))
}

pub(super) fn explain(
    conn: &rusqlite::Connection,
    sql: &str,
    params: &[rusqlite::types::Value],
) -> rusqlite::Result<()> {
    PLANS.with_borrow_mut(|plans| {
        if let Some(plans) = plans {
            let mut query = conn.prepare(&format!("EXPLAIN QUERY PLAN {sql}"))?;
            let rows = query.query_map(rusqlite::params_from_iter(params), |row| {
                row.get::<_, String>(3)
            })?;
            for row in rows {
                plans.push(row?);
            }
        }
        Ok(())
    })
}

pub(super) fn measure<T>(name: &str, run: impl FnOnce() -> T) -> T {
    let start = STAGES.with_borrow(|stages| stages.is_some().then(Instant::now));
    let result = run();
    if let Some(start) = start {
        STAGES.with_borrow_mut(|stages| {
            *stages.as_mut().unwrap().entry(name.into()).or_default() += start.elapsed();
        });
    }
    result
}

pub(in crate::execution) fn with_stages<T>(run: impl FnOnce() -> T) -> (T, BTreeMap<String, f64>) {
    STAGES.with_borrow_mut(|stages| *stages = Some(BTreeMap::new()));
    let result = run();
    let stages = STAGES.with_borrow_mut(|stages| stages.take().unwrap());
    (
        result,
        stages
            .into_iter()
            .map(|(name, time)| (name, time.as_secs_f64() * 1_000.0))
            .collect(),
    )
}
