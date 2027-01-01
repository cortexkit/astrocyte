//! A replacement computer must have no spending history of its own. The running
//! check is advisory: the stopped program must check again before replacement.

use std::path::Path;

use cortexkit_causes::{Cause, Value as CauseValue};
use rusqlite::Connection;
use serde_json::{json, Value};

use crate::{causes::Problem, config::DEFAULT_MODULE_ID, state::SharedState};

mod exchange;
mod stopped;
mod undone;
pub(crate) use exchange::open_ledger;
pub use stopped::{command, open_read_only};
pub(crate) use undone::{pending_undo, Undone, UNDONE_NAME};

const FIRST_PUBLIC_SCHEMA: u64 = 109;

pub(crate) fn latest_schema() -> u64 {
    u64::from(astrocyte_core::store::MIGRATIONS.last().unwrap().version)
}

#[derive(Debug, Eq, PartialEq)]
pub enum Refusal {
    SpendingHistoryHere,
    UndoSpendingPending,
    HereUnreadable,
    InUse,
    StoreDamaged(String),
}

impl Refusal {
    pub fn code(&self) -> &'static str {
        match self {
            Self::SpendingHistoryHere | Self::UndoSpendingPending => {
                Problem::SpendingHistoryHere.code()
            }
            Self::HereUnreadable | Self::StoreDamaged(_) => "here_unreadable",
            Self::InUse => cortexkit_restore::answer::codes::IN_USE,
        }
    }

    fn from_sqlite(error: &rusqlite::Error, data: Option<&Path>) -> Self {
        if cortexkit_store::sqlite_error_is_damaged(error) {
            Self::damaged(data)
        } else {
            Self::HereUnreadable
        }
    }

    pub(crate) fn damaged(data: Option<&Path>) -> Self {
        let folder = data
            .filter(|path| !path.as_os_str().is_empty())
            .and_then(|path| std::path::absolute(path).ok())
            .and_then(|path| path.into_os_string().into_string().ok());
        folder.map_or(Self::HereUnreadable, Self::StoreDamaged)
    }

    fn cause(&self) -> Option<Cause> {
        let cause = match self {
            Self::SpendingHistoryHere | Self::UndoSpendingPending => {
                Problem::SpendingHistoryHere.cause()
            }
            Self::StoreDamaged(folder) => Problem::StoreDamaged
                .cause()
                .with_value("folder", CauseValue::name(folder)),
            Self::HereUnreadable | Self::InUse => return None,
        };
        Some(cause.with_module(DEFAULT_MODULE_ID))
    }
}

fn check_pending(data: &Path) -> Result<(), Refusal> {
    match pending_undo(data) {
        Ok(false) => Ok(()),
        Ok(true) => Err(Refusal::UndoSpendingPending),
        Err(_) => Err(Refusal::HereUnreadable),
    }
}

/// Check the destination inside a single read snapshot. Even a free, undated or
/// unpriced call is a record. A new installation may already have local settings,
/// catalog facts, quota readings and other computers' totals; none is a local bill.
fn check_destination(conn: &Connection, data: Option<&Path>) -> Result<(), Refusal> {
    let inspect = || -> rusqlite::Result<bool> {
        let version: u32 = conn.query_row(
            "SELECT max(version) FROM cortexkit_schema_version WHERE namespace='astrocyte'",
            [],
            |r| r.get(0),
        )?;
        let version = u64::from(version);
        // The first public version wrote 109. Do not treat unknown layouts as
        // empty, even if they have some of the same tables.
        if !(FIRST_PUBLIC_SCHEMA..=latest_schema()).contains(&version) {
            return Err(rusqlite::Error::InvalidQuery);
        }
        let recorded: bool = conn.query_row(
            "SELECT EXISTS(SELECT 1 FROM usage_event)
                 OR EXISTS(SELECT 1 FROM adjustment)
                 OR EXISTS(SELECT 1 FROM statement)
                 OR EXISTS(SELECT 1 FROM statement_import)
                 OR EXISTS(SELECT 1 FROM account_subscription)
                 OR EXISTS(SELECT 1 FROM credential_subscription)
                 OR EXISTS(SELECT 1 FROM budget_hold)
                 OR EXISTS(SELECT 1 FROM budget_card)
                 OR EXISTS(SELECT 1 FROM spend_limit_event)
                 OR EXISTS(SELECT 1 FROM thalamus_payer_record)
                 OR EXISTS(SELECT 1 FROM set_aside_record
                            WHERE source_key <> 'run_event' AND source_key NOT GLOB 'attribution/*')",
            [],
            |r| r.get(0),
        )?;
        if recorded || version == FIRST_PUBLIC_SCHEMA {
            return Ok(recorded);
        }
        // An unreadable Voice and Media bill can be waiting for another read
        // even though it has no usage_event row yet.
        conn.query_row("SELECT EXISTS(SELECT 1 FROM media_entry_held)", [], |r| {
            r.get(0)
        })
    };
    match inspect() {
        Ok(false) => Ok(()),
        Ok(true) => Err(Refusal::SpendingHistoryHere),
        Err(error) => Err(Refusal::from_sqlite(&error, data)),
    }
}

pub(crate) fn here(state: &SharedState) -> Value {
    let result = state.with_restore_read(|db| {
        let data = db.path().and_then(|path| Path::new(path).parent());
        data.map_or(Ok(()), check_pending)
            .and_then(|()| check_destination(db, data))
    });
    let result = result.and_then(|()| {
        // The verdict takes effect before its mirror reaches SQLite. Don't call
        // into the store under the budget lock or trigger a write to check it.
        state.with_budget_ledger(|ledger, _, _| {
            if ledger.holds.is_empty() && ledger.cards().is_empty() && ledger.events().is_empty() {
                Ok(())
            } else {
                Err(Refusal::SpendingHistoryHere)
            }
        })
    });
    match result {
        Ok(()) => json!({"here_now": []}),
        Err(reason) => refused(reason),
    }
}

/// The `restore.here` reply of a Tracker whose ledger doesn't open.
pub fn unreadable_here(store: &Path) -> Value {
    refused(Refusal::damaged(store.parent()))
}

fn refused(reason: Refusal) -> Value {
    let mut reply = json!({"here_now": [], "refused": {"code":reason.code(), "values":{}}});
    if let Some(cause) = reason.cause() {
        reply["causes"] = json!([cause]);
    }
    reply
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{ops, state::leased_test_state};
    use astrocyte_core::budget_holds::{HoldOwner, Increment};

    fn check(state: &SharedState) -> Value {
        ops::dispatch(state, ops::OP_RESTORE_HERE, json!({})).unwrap()
    }

    #[test]
    fn restore_here_reports_a_damaged_page_in_the_running_store() {
        use std::{
            fs::OpenOptions,
            io::{Seek, SeekFrom, Write},
        };

        let directory = tempfile::tempdir().unwrap();
        drop(leased_test_state(&directory));
        let path = directory.path().join("ledger.db");
        let db = Connection::open(&path).unwrap();
        db.execute_batch("PRAGMA wal_checkpoint(TRUNCATE)").unwrap();
        let root: i64 = db
            .query_row(
                "SELECT rootpage FROM sqlite_schema WHERE name='media_entry_held'",
                [],
                |row| row.get(0),
            )
            .unwrap();
        let page_size: i64 = db
            .pragma_query_value(None, "page_size", |row| row.get(0))
            .unwrap();
        assert!(root > 1);
        drop(db);
        // Leave the header and schema readable. The restore query must read
        // the page of this table before it finds the invalid b-tree page type.
        let mut file = OpenOptions::new().write(true).open(&path).unwrap();
        file.seek(SeekFrom::Start(
            u64::try_from((root - 1) * page_size).unwrap(),
        ))
        .unwrap();
        file.write_all(&[0]).unwrap();
        drop(file);
        let state = leased_test_state(&directory);
        let before = std::fs::read(&path).unwrap();

        let reply = check(&state);
        let folder = Path::new(
            reply["causes"][0]["values"]["folder"]
                .as_str()
                .unwrap_or_else(|| panic!("damaged page must name its folder: {reply}")),
        );
        assert!(folder.is_absolute());
        assert_eq!(
            folder.canonicalize().unwrap(),
            directory.path().canonicalize().unwrap()
        );
        assert_eq!(
            reply,
            json!({
                "here_now": [], "refused": {"code": "here_unreadable", "values": {}},
                "causes": [{"code": "store_damaged", "group": "disk", "module": "astrocyte",
                            "values": {"folder": folder}}]
            })
        );
        assert!(std::fs::read(&path).unwrap() == before);
    }

    #[test]
    fn restore_here_refuses_unknown_layouts_without_a_damage_cause() {
        let latest = i64::try_from(latest_schema()).unwrap();
        let first = i64::try_from(FIRST_PUBLIC_SCHEMA).unwrap();
        for version in [first - 1, latest + 1] {
            let directory = tempfile::tempdir().unwrap();
            let state = leased_test_state(&directory);
            state.with_conn(|db| {
                if version > latest {
                    db.execute("UPDATE cortexkit_schema_version SET version=?1 WHERE namespace='astrocyte' AND version=?2", [version, latest]).unwrap();
                } else {
                    db.execute("DELETE FROM cortexkit_schema_version WHERE namespace='astrocyte' AND version > ?1", [version]).unwrap();
                }
                Ok(())
            }).unwrap();
            assert_eq!(
                check(&state),
                json!({
                    "here_now": [], "refused": {"code": "here_unreadable", "values": {}}
                }),
                "layout {version}"
            );
        }
    }

    #[test]
    fn restore_here_refuses_even_one_unpriced_call_and_rechecks_after_restart() {
        let directory = tempfile::tempdir().unwrap();
        let state = leased_test_state(&directory);
        assert_eq!(check(&state), json!({"here_now":[]}));
        for invalid in [Value::Null, json!([]), json!({"replace":true})] {
            assert_eq!(
                ops::dispatch(&state, ops::OP_RESTORE_HERE, invalid)
                    .unwrap_err()
                    .0,
                "malformed"
            );
        }
        let reply = ops::dispatch(
            &state,
            ops::OP_EVENT_INGEST,
            json!({
                "producer":"example", "producer_ref":"only-call", "charge_basis":"unknown",
                "measurements":[{"role":"input","unit":"token","kind":"billed","source":"usage",
                    "quantity_units":4,"quantity_exponent":0}]
            }),
        )
        .unwrap();
        assert_eq!(reply["disposition"], "recorded");
        let blocked = json!({
            "here_now":[], "refused":{"code":"spending_history_here","values":{}},
            "causes":[{"code":"spending_history_here", "group":"input", "module":"astrocyte"}]
        });
        assert_eq!(check(&state), blocked);
        drop(state);
        let state = leased_test_state(&directory);
        assert_eq!(check(&state), blocked);
        state
            .with_conn(|db| {
                assert_eq!(
                    db.query_row("SELECT count(*) FROM usage_event", [], |r| r
                        .get::<_, i64>(0))
                        .unwrap(),
                    1
                );
                Ok(())
            })
            .unwrap();
    }

    #[test]
    fn restore_here_sees_an_unflushed_reservation() {
        let directory = tempfile::tempdir().unwrap();
        let state = leased_test_state(&directory);
        state.with_budget_ledger(|ledger, _, _| {
            ledger
                .holds
                .place(
                    "h".into(),
                    HoldOwner {
                        agent_id: None,
                        project_id: None,
                        credential_id: None,
                    },
                    Increment {
                        request_id: "r".into(),
                        estimated_nanos: 10,
                        credential_id: None,
                        granted_at_ms: 20,
                    },
                )
                .unwrap();
            assert!(ledger.stage_hold("r", 20));
        });
        assert_eq!(check(&state)["refused"]["code"], "spending_history_here");
        state
            .with_conn(|db| {
                assert_eq!(check_destination(db, None), Ok(()));
                Ok(())
            })
            .unwrap();
    }

    #[test]
    fn restore_here_separates_usage_from_lifecycle_and_owner_notices() {
        let directory = tempfile::tempdir().unwrap();
        let state = leased_test_state(&directory);
        let add_notice =
            "INSERT INTO set_aside_record(source_key,locator,reason,first_seen_ms,last_seen_ms)
                          VALUES(?1,'row','unknown',1,1)";
        state
            .with_conn(|db| {
                let tx = db.unchecked_transaction().unwrap();
                for key in ["run_event", "attribution/prefrontal-core", "broca"] {
                    tx.execute(add_notice, [key]).unwrap();
                    let expected = if key == "broca" {
                        Err(Refusal::SpendingHistoryHere)
                    } else {
                        Ok(())
                    };
                    assert_eq!(check_destination(&tx, None), expected, "{key}");
                }
                Ok(())
            })
            .unwrap();
    }

    #[test]
    fn restore_here_checks_stored_evidence_and_never_treats_an_unreadable_store_as_empty() {
        let hold = "INSERT INTO budget_hold(request_id,hold_id,placed_at_ms,last_granted_at_ms)
                    VALUES('r','h',1,1)";
        for (sql, expected) in [
            (
                "INSERT INTO statement VALUES ('s','provider','a',0,1,'USD',2)",
                Refusal::SpendingHistoryHere,
            ),
            (
                "INSERT INTO media_entry_held VALUES ('00000000000000000001',0)",
                Refusal::SpendingHistoryHere,
            ),
            (hold, Refusal::SpendingHistoryHere),
            ("DROP TABLE media_entry_held", Refusal::HereUnreadable),
            (
                "DROP TABLE cortexkit_schema_version",
                Refusal::HereUnreadable,
            ),
        ] {
            let directory = tempfile::tempdir().unwrap();
            let state = leased_test_state(&directory);
            state
                .with_conn(|db| {
                    let tx = db.unchecked_transaction().unwrap();
                    assert_eq!(check_destination(&tx, None), Ok(()));
                    tx.execute_batch(sql).unwrap();
                    let before = tx.total_changes();
                    assert_eq!(check_destination(&tx, None), Err(expected), "{sql}");
                    assert_eq!(tx.total_changes(), before);
                    Ok(())
                })
                .unwrap();
        }
    }
}
