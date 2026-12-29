//! Find the hosts with history for one session without loading its steps.

use std::collections::BTreeSet;

use rusqlite::{params, Connection};

use super::{served_harness, Origin};
use crate::side_calls::side_call_sql;

macro_rules! history_sql {
    ($eligible:expr) => {
        // A span is a shortlist, not proof: it can include side calls and
        // overlap the other origin. A scalar subquery starts at the latest
        // end of each span and stops at the first qualifying event.
        concat!(
            "SELECT s.producer FROM step_span s WHERE s.session=?1 AND s.standalone=?2
              AND (SELECT 1 FROM usage_event e INDEXED BY usage_event_session_time
                    WHERE e.session=?1 AND e.occurred_at_ms BETWEEN s.first_ms AND s.last_ms
                      AND +e.producer=s.producer AND (",
            $eligible,
            ")
                    ORDER BY e.occurred_at_ms DESC LIMIT 1) IS NOT NULL"
        )
    };
}

macro_rules! undated_sql {
    ($eligible:expr) => {
        concat!(
            "SELECT DISTINCT e.producer FROM usage_event e INDEXED BY usage_event_session_time
              WHERE e.session=?1 AND e.occurred_at_ms IS NULL AND (",
            $eligible,
            ")"
        )
    };
}

macro_rules! eligible_sql {
    (cortexkit) => {
        concat!(
            any_step_sql!(cortexkit),
            " OR (+e.producer='broca' AND ",
            whole_attempt_sql!("e.event_key"),
            ")"
        )
    };
    (unmanaged) => {
        file_step_sql!(unmanaged)
    };
}

const CORTEXKIT_DATED: &str = history_sql!(eligible_sql!(cortexkit));
const CORTEXKIT_UNDATED: &str = undated_sql!(eligible_sql!(cortexkit));
const UNMANAGED_DATED: &str = history_sql!(eligible_sql!(unmanaged));
const UNMANAGED_UNDATED: &str = undated_sql!(eligible_sql!(unmanaged));

pub(crate) fn read(
    conn: &Connection,
    session: &str,
    origin: Origin,
) -> rusqlite::Result<Vec<String>> {
    let unmanaged = origin == Origin::Unmanaged;
    let (dated, undated) = if unmanaged {
        (UNMANAGED_DATED, UNMANAGED_UNDATED)
    } else {
        (CORTEXKIT_DATED, CORTEXKIT_UNDATED)
    };
    let mut hosts = BTreeSet::new();
    let mut dated = conn.prepare_cached(dated)?;
    let mut undated = conn.prepare_cached(undated)?;
    let map_host = |row: &rusqlite::Row<'_>| row.get(0).map(served_harness);
    for host in dated.query_map(params![session, unmanaged], map_host)? {
        hosts.insert(host?);
    }
    for host in undated.query_map([session], map_host)? {
        hosts.insert(host?);
    }
    Ok(hosts.into_iter().collect())
}
