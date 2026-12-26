//! Numbers that other programs remember: the cursors of the feeds and the revision
//! of the Runs list. An app asks for what is newer than the last one it has seen.
//!
//! A restored backup or an undone update leaves the ledger older than what the apps
//! have seen. Counting on from there would give out numbers a second time, and an app
//! would miss everything until the count has passed the number it remembers. So each
//! start lifts the numbers to the clock. A number then stands for at most one
//! millisecond since the start that gave it out, and far fewer than a thousand are
//! given out in a second, so the clock of a later start is past all of them.

use rusqlite::{params, Connection};

/// Tables whose `AUTOINCREMENT` cursor other programs keep.
const CURSORS: [&str; 3] = ["step_feed", "cache_step_sequence", "spend_limit_event"];

/// Call this before anything reads one of the numbers. It never lowers one.
pub fn lift_to_clock(conn: &Connection, now_ms: i64) -> rusqlite::Result<()> {
    let tx = conn.unchecked_transaction()?;
    for table in CURSORS {
        let known = tx.execute(
            "UPDATE sqlite_sequence SET seq=MAX(seq,?2) WHERE name=?1",
            params![table, now_ms],
        )?;
        if known == 0 {
            // SQLite adds the row with the table's first insert.
            tx.execute(
                "INSERT INTO sqlite_sequence(name,seq) VALUES (?1,?2)",
                params![table, now_ms],
            )?;
        }
    }
    tx.execute(
        "UPDATE execution_revision SET revision=MAX(revision,?1) WHERE id=1",
        [now_ms],
    )?;
    tx.commit()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{budget_holds, cache_diagnostics, execution, step_feed};

    fn numbers(conn: &Connection) -> [i64; 4] {
        [
            step_feed::through(conn).unwrap(),
            cache_diagnostics::last_event_key(conn).unwrap(),
            budget_holds::store::newest_event_cursor(conn).unwrap(),
            execution::revision(conn).unwrap(),
        ]
    }

    #[test]
    fn a_restored_ledger_gives_no_number_a_second_time() {
        let conn = crate::test_support::conn();
        lift_to_clock(&conn, 1_000).unwrap();
        assert_eq!(numbers(&conn), [1_000; 4]);
        let append = |step: &str| {
            conn.execute(
                "INSERT INTO step_feed(harness,step_ref,source,session,committed_at_ms,row_json)
                 VALUES ('pi',?1,'file','chat',0,'{}')",
                [step],
            )
            .unwrap();
            step_feed::through(&conn).unwrap()
        };
        let backup = append("before the backup");
        let seen = append("after it");
        assert_eq!([backup, seen], [1_001, 1_002]);

        // The backup comes back.
        conn.execute("DELETE FROM step_feed WHERE step_ref='after it'", [])
            .unwrap();
        conn.execute(
            "UPDATE sqlite_sequence SET seq=1001 WHERE name='step_feed'",
            [],
        )
        .unwrap();
        lift_to_clock(&conn, 5_000).unwrap();
        assert!(append("after the start") > seen);

        // A clock that was set back lowers nothing.
        let before = numbers(&conn);
        lift_to_clock(&conn, 10).unwrap();
        assert_eq!(numbers(&conn), before);
    }
}
