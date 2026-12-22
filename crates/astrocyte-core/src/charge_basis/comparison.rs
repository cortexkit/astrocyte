use rusqlite::{params, Connection};
use serde::{Deserialize, Serialize};

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CompareRequest {
    pub from_ms: i64,
    pub to_ms: i64,
}

#[derive(Debug, Serialize)]
pub struct CompareRow {
    pub producer: String,
    pub provider: String,
    pub sign_in_method: String,
    pub producer_basis: String,
    pub decided_basis: String,
    pub source: String,
    pub count: i64,
    pub disagrees: bool,
}

// Separate the two clocks so the time index can seek both the dated range and
// the undated bucket. Group after combining them so matching decisions share
// a count even when their calls used different clocks.
const COMPARE_SQL: &str = "WITH decisions AS (
    SELECT e.producer, e.provider, s.sign_in_method, s.producer_basis, s.decided_basis, s.source
      FROM usage_event e JOIN charge_basis_decision s ON s.event_key=e.event_key
     WHERE e.occurred_at_ms >= ?1 AND e.occurred_at_ms < ?2
    UNION ALL
    SELECT e.producer, e.provider, s.sign_in_method, s.producer_basis, s.decided_basis, s.source
      FROM usage_event e JOIN charge_basis_decision s ON s.event_key=e.event_key
     WHERE e.occurred_at_ms IS NULL AND e.recorded_at_ms >= ?1 AND e.recorded_at_ms < ?2
)
SELECT producer, provider, sign_in_method, producer_basis, decided_basis, source,
       COUNT(*), producer_basis != decided_basis
  FROM decisions
 GROUP BY producer, provider, sign_in_method, producer_basis, decided_basis, source
 ORDER BY producer, provider, sign_in_method, producer_basis, decided_basis, source";

pub fn compare(conn: &Connection, range: &CompareRequest) -> rusqlite::Result<Vec<CompareRow>> {
    let mut statement = conn.prepare_cached(COMPARE_SQL)?;
    let rows = statement.query_map(params![range.from_ms, range.to_ms], |row| {
        Ok(CompareRow {
            producer: row.get(0)?,
            provider: row.get(1)?,
            sign_in_method: row.get(2)?,
            producer_basis: row.get(3)?,
            decided_basis: row.get(4)?,
            source: row.get(5)?,
            count: row.get(6)?,
            disagrees: row.get(7)?,
        })
    })?;
    rows.collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn charge_basis_compare_seeks_dated_range_and_undated_bucket() {
        let conn = crate::test_support::conn();
        let plan = conn
            .prepare(&format!("EXPLAIN QUERY PLAN {COMPARE_SQL}"))
            .unwrap()
            .query_map([100, 200], |row| row.get::<_, String>(3))
            .unwrap()
            .collect::<Result<Vec<_>, _>>()
            .unwrap();
        for seek in [
            "(occurred_at_ms>? AND occurred_at_ms<?)",
            "(occurred_at_ms=?)",
        ] {
            assert!(
                plan.iter().any(|line| line
                    .starts_with("SEARCH e USING INDEX usage_event_summary_time")
                    && line.ends_with(seek)),
                "missing time seek {seek}: {plan:?}"
            );
        }
    }

    #[test]
    fn charge_basis_compare_combines_both_clocks_in_the_same_ordered_groups() {
        let conn = crate::test_support::conn();
        conn.execute_batch("INSERT INTO usage_event(event_key,event_id,producer,producer_ref,charge_basis,occurred_at_ms,recorded_at_ms,provider) VALUES
            (1,'a','zeta','a','metered_api',100,999,'provider'),
            (2,'b','zeta','b','metered_api',NULL,199,'provider'),
            (3,'c','zeta','c','metered_api',200,100,'provider'),
            (4,'d','zeta','d','metered_api',NULL,200,'provider'),
            (5,'e','zeta','e','metered_api',99,150,'provider'),
            (6,'f','zeta','f','metered_api',NULL,99,'provider'),
            (7,'g','alpha','g','metered_api',NULL,100,'provider'),
            (8,'h','alpha','h','metered_api',150,150,'provider');
            INSERT INTO charge_basis_decision
              SELECT event_key,'oauth','metered_api',CASE WHEN event_key=7 THEN 'metered_api' ELSE 'subscription_included' END,'producer'
                FROM usage_event WHERE event_key<>8;").unwrap();
        let rows = compare(
            &conn,
            &CompareRequest {
                from_ms: 100,
                to_ms: 200,
            },
        )
        .unwrap();
        let groups: Vec<_> = rows
            .iter()
            .map(|row| {
                (
                    row.producer.as_str(),
                    row.decided_basis.as_str(),
                    row.count,
                    row.disagrees,
                )
            })
            .collect();
        assert_eq!(
            groups,
            [
                ("alpha", "metered_api", 1, false),
                ("zeta", "subscription_included", 2, true)
            ]
        );
    }
}
