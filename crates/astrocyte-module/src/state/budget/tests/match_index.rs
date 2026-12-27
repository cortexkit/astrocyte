use super::super::match_index::MatchState::{self, Matched, Unknown, Unrecorded};
use super::*;
use astrocyte_core::budget_holds::{HoldOwner, Increment, MatchedSpend};
use astrocyte_core::subscription;
use std::sync::atomic::Ordering;

const DAY_MS: i64 = 86_400_000;

fn evidence(state: &SharedState, id: &str) -> (MatchState, bool, Option<MatchedSpend>) {
    let published = state.0.budget.published.read().unwrap();
    (
        published.matched.state(id),
        published.matched.known_link(id),
        published.matched.get(id).copied(),
    )
}

fn without_daily_check(state: &SharedState) {
    state
        .0
        .budget
        .check_every_pass
        .store(false, Ordering::Relaxed);
}

fn fault_mark_read(state: &SharedState) {
    state
        .0
        .budget
        .fail_next_mark_read
        .store(true, Ordering::Relaxed);
}

fn sql_write(state: &SharedState, op: impl FnOnce(&Transaction<'_>) -> rusqlite::Result<()>) {
    state
        .ordered_write(|tx| {
            op(tx)
                .map(|()| ((), false))
                .map_err(|error| error.to_string())
        })
        .unwrap();
}

fn link(tx: &Transaction<'_>, event: &str, request: &str, at: i64) -> rusqlite::Result<()> {
    let key = tx.query_row(
        "SELECT event_key FROM usage_event WHERE event_id=?1",
        [event],
        |row| row.get(0),
    )?;
    store::save_link(tx, key, request, &HoldOwner::default(), at)
}

struct Correction {
    plan: subscription::SubscriptionRepricePlan,
    resolved: subscription::ResolvedSubscriptionReprice,
}

impl Correction {
    fn off_metered(state: &SharedState, event: &str) -> Self {
        let request = astrocyte_core::ingest::BasisCorrectRequest {
            event_id: event.to_owned(),
            corrected_basis: astrocyte_core::fact::ChargeBasis::SubscriptionIncluded,
            reason: "settled billing evidence".into(),
        };
        let plan = state
            .with_conn(|conn| {
                subscription::read_basis_correction(conn, &request)
                    .map_err(|error| format!("{error:?}"))
            })
            .unwrap();
        let resolved = subscription::resolve_reprice_without_catalog(&plan).unwrap();
        Self { plan, resolved }
    }

    fn commit(&self, tx: &Transaction<'_>) {
        astrocyte_core::ingest::correct_basis_in_tx(tx, &self.plan, &self.resolved, NOW).unwrap();
    }
}

fn correct_basis(state: &SharedState, event: &str, basis: &str) {
    dispatch(
        state,
        OP_BASIS_CORRECT,
        json!({
            "event_id":event, "corrected_basis":basis, "reason":"settled billing evidence"
        }),
    )
    .unwrap();
}

fn expired_placement(state: &SharedState) {
    state.with_budget_ledger(|ledger, _, _| {
        let hold = ledger
            .holds
            .place(
                "hold".into(),
                HoldOwner::default(),
                Increment {
                    request_id: "placement".into(),
                    estimated_nanos: 1,
                    credential_id: None,
                    granted_at_ms: NOW - DAY_MS,
                },
            )
            .unwrap();
        assert!(!hold.is_open(NOW));
    });
}

#[test]
fn budget_match_index_seeds_orphans_and_media_before_even_a_failed_first_pass() {
    let directory = tempfile::tempdir().unwrap();
    let state = leased_test_state(&directory);
    let metered = ingest(&state, "old", NOW - 90 * DAY_MS, "metered_api");
    let other = ingest(&state, "other", NOW, "subscription_included");
    let media = ingest(&state, "media", NOW - 90 * DAY_MS, "metered_api");
    sql_write(&state, |tx| {
        link(tx, &metered, "orphan", NOW - 90 * DAY_MS)?;
        link(tx, &other, "outside", NOW)?;
        link(tx, &media, "media", NOW - 90 * DAY_MS)?;
        tx.execute(
            "UPDATE budget_event_link SET media_kind='image' WHERE request_id='media'",
            [],
        )?;
        Ok(())
    });
    drop(state);

    let state = leased_test_state(&directory);
    assert_eq!(evidence(&state, "orphan"), (Matched, true, None));
    assert_eq!(evidence(&state, "media"), (Matched, true, None));
    assert_eq!(evidence(&state, "outside"), (Unknown, true, None));
    assert_eq!(evidence(&state, "new"), (Unknown, false, None));
    state.reconcile_budget_at(i64::MAX, zone("UTC"));
    assert!(state
        .0
        .budget
        .detail()
        .unwrap()
        .contains("reconciliation failed"));
    assert_eq!(evidence(&state, "orphan"), (Matched, true, None));
    assert_eq!(evidence(&state, "new"), (Unknown, false, None));

    state.reconcile_budget_inner(NOW, Some(zone("UTC")), PRUNE);
    assert!(state.flush_budget_mirror().unwrap());
    assert_eq!(evidence(&state, "orphan").0, Unrecorded);
    assert_eq!(evidence(&state, "media").0, Matched);
    assert_eq!(evidence(&state, "outside"), (Unrecorded, true, None));
    assert_eq!(evidence(&state, "new"), (Unrecorded, false, None));
}

#[test]
fn budget_match_index_plan_link_does_not_wake_the_spending_pass() {
    let state = test_state();
    let event = ingest(&state, "on-plan", NOW, "subscription_included");
    state.reconcile_budget_at(NOW, zone("UTC"));
    sql_write(&state, |tx| link(tx, &event, "placement", NOW));
    assert_eq!(evidence(&state, "placement"), (Unrecorded, true, None));
    assert!(!state.0.budget.signal.lock().unwrap().pending);
    correct_basis(&state, &event, "metered_api");
    assert_eq!(evidence(&state, "placement").0, Matched);
    assert!(state.0.budget.signal.lock().unwrap().pending);
}

#[test]
fn budget_match_index_another_bill_and_rollback_keep_the_committed_match() {
    use super::verdict::strict::{ask_at_limit, quote, routing};

    let directory = tempfile::tempdir().unwrap();
    let state = leased_test_state(&directory);
    without_daily_check(&state);
    let first = ingest(&state, "first", NOW, "metered_api");
    let second = ingest(&state, "second", NOW, "metered_api");
    let earlier = NOW - 31 * 60_000;
    ask_at_limit(&state, earlier);
    let original = routing(&state, &quote(100), earlier);
    assert!(original["hold_id"].is_string());
    assert!(state.flush_budget_mirror().unwrap());
    sql_write(&state, |tx| link(tx, &first, "placement", NOW));
    state.reconcile_budget_at(NOW, zone("UTC"));
    let replay = || {
        assert_eq!(routing(&state, &quote(100), NOW), original);
        assert_eq!(
            routing(&state, &quote(101), NOW),
            json!({"decision":"placement_mismatch"})
        );
    };
    let outcome = EventRecordOutcome {
        event_id: second,
        disposition: RecordDisposition::Recorded,
        transitions_written: 0,
        quarantine_evidence_written: 0,
        waiting_for_target: false,
    };
    let result: Result<(), String> = state.ordered_write(|tx| {
        state
            .link_budget_event(tx, &outcome, Some("placement"), NOW)
            .unwrap();
        assert_eq!(evidence(&state, "placement").0, Matched);
        replay();
        state.reconcile_budget_at(NOW, zone("UTC"));
        assert_eq!(evidence(&state, "placement").0, Matched);
        replay();
        Err("cancel write".into())
    });
    assert_eq!(result, Err("cancel write".into()));
    assert_eq!(evidence(&state, "placement").0, Matched);
    replay();
    assert!(!state.flush_budget_mirror().unwrap());
    state.reload_budget().unwrap();
    replay();
    correct_basis(&state, &first, "subscription_included");
    assert_eq!(evidence(&state, "placement").0, Unrecorded);
}

#[test]
fn budget_match_index_announces_each_removal_until_the_writer_settles() {
    use super::verdict::strict::{ask_at_limit, quote, routing};

    for pruning in [false, true] {
        let state = test_state();
        let earlier = NOW - 31 * 60_000;
        ask_at_limit(&state, earlier);
        let original = routing(&state, &quote(100), earlier);
        assert!(original["hold_id"].is_string());
        assert!(state.flush_budget_mirror().unwrap());
        let snapshot = state.with_budget_ledger(|ledger, _, _| {
            ledger.holds.by_request("placement").unwrap().clone()
        });
        let first = ingest(&state, "first", NOW, "metered_api");
        let second = ingest(&state, "second", NOW, "metered_api");
        let transient = ingest(&state, "transient", NOW, "metered_api");
        sql_write(&state, |tx| {
            link(tx, &first, "placement", NOW - 2)?;
            link(tx, &second, "placement", NOW - 1)
        });
        state.reconcile_budget_at(NOW, zone("UTC"));

        let first_correction = (!pruning).then(|| Correction::off_metered(&state, &first));
        let second_correction = (!pruning).then(|| Correction::off_metered(&state, &second));
        let remove = |tx: &Transaction<'_>, correction: Option<&Correction>, cutoff| {
            if let Some(correction) = correction {
                correction.commit(tx);
                Ok(())
            } else {
                store::prune(tx, &[], cutoff).map(|_| ())
            }
        };
        let observe = |expected, after_commit: bool| {
            let observer = state.clone();
            let original = original.clone();
            let snapshot = snapshot.clone();
            state.0.budget.mark_settlement_pause.lock().unwrap()[usize::from(after_commit)] =
                Some(Box::new(move || {
                    assert_eq!(evidence(&observer, "placement").0, expected);
                    let covered = routing(&observer, &quote(100), NOW);
                    if expected == Matched {
                        assert_eq!(covered, original);
                    } else {
                        assert_eq!(covered["decision"], "refuse");
                        assert_eq!(covered["limit"]["scope"], "overall");
                        assert!(covered.get("hold_id").is_none());
                    }
                    assert_eq!(
                        routing(&observer, &quote(101), NOW),
                        json!({"decision":"placement_mismatch"})
                    );
                    observer.with_budget_ledger(|ledger, _, _| {
                        assert_eq!(ledger.holds.by_request("placement"), Some(&snapshot));
                        assert!(ledger.cards().is_empty());
                        assert!(ledger.events().is_empty());
                    });
                }));
        };
        observe(Matched, false);
        observe(Matched, true);
        sql_write(&state, |tx| {
            // A link inserted and removed within this write never supplied
            // committed match evidence, so it must not count as a removal.
            link(tx, &transient, "placement", NOW)?;
            tx.execute("DELETE FROM budget_event_link WHERE event_id=(SELECT event_key FROM usage_event WHERE event_id=?1)", [&transient])?;
            remove(tx, first_correction.as_ref(), NOW - 1)
        });
        assert_eq!(evidence(&state, "placement").0, Matched);

        observe(Unknown, false);
        // A deferred foreign-key failure occurs at commit, after announcements.
        let rollback = state.ordered_write(|tx| -> Result<_, String> {
            let op = || -> rusqlite::Result<()> {
                remove(tx, second_correction.as_ref(), NOW)?;
                tx.execute_batch("PRAGMA defer_foreign_keys=ON; INSERT INTO budget_event_stamp(event_id) VALUES (-1);")
            };
            op().map(|()| ((), false)).map_err(|error| error.to_string())
        });
        assert!(rollback.unwrap_err().contains("FOREIGN KEY"));
        assert_eq!(evidence(&state, "placement").0, Matched);
        assert_eq!(routing(&state, &quote(100), NOW), original);

        observe(Unknown, false);
        observe(Unknown, true);
        sql_write(&state, |tx| remove(tx, second_correction.as_ref(), NOW));
        let (matched, linked, _) = evidence(&state, "placement");
        assert_eq!((matched, linked), (Unrecorded, !pruning));
        state.with_budget_ledger(|ledger, _, _| {
            assert!(ledger.holds.by_request("placement").is_some())
        });
        if !pruning {
            correct_basis(&state, &second, "metered_api");
            assert_eq!(evidence(&state, "placement").0, Matched);
            assert_eq!(routing(&state, &quote(100), NOW), original);
            correct_basis(&state, &second, "subscription_included");
        }
        let replaced = routing(&state, &quote(101), NOW);
        assert!(replaced["hold_id"].is_string());
        assert_ne!(replaced["hold_id"], original["hold_id"]);
    }
}

#[test]
fn budget_match_index_announces_at_hold_read_and_retains_unread_link_evidence() {
    let directory = tempfile::tempdir().unwrap();
    let state = leased_test_state(&directory);
    without_daily_check(&state);
    let event_id = ingest(&state, "early", NOW, "metered_api");
    let outcome = EventRecordOutcome {
        event_id,
        disposition: RecordDisposition::Recorded,
        transitions_written: 0,
        quarantine_evidence_written: 0,
        waiting_for_target: false,
    };
    state.reconcile_budget_at(NOW, zone("UTC"));
    expired_placement(&state);
    assert_eq!(evidence(&state, "placement"), (Unrecorded, false, None));
    fault_mark_read(&state);
    let observer = state.clone();
    state.0.budget.mark_settlement_pause.lock().unwrap()[1] = Some(Box::new(move || {
        // Even a read that sees the committed SQL cannot settle a still-announced write.
        observer.reconcile_budget_at(NOW, zone("UTC"));
        assert_eq!(evidence(&observer, "placement").0, Unknown);
    }));
    sql_write(&state, |tx| {
        state.link_budget_event(tx, &outcome, Some("placement"), NOW)?;
        state
            .with_budget_ledger(|ledger, _, _| assert!(ledger.holds.remove("placement").is_some()));
        // This is before the transaction has collected any deltas.
        assert_eq!(evidence(&state, "placement"), (Unknown, true, None));
        Ok(())
    });
    let (state_before_repair, known, _) = evidence(&state, "placement");
    assert_eq!((state_before_repair, known), (Unknown, true));

    {
        use rusqlite::hooks::{AuthAction, AuthContext, Authorization};
        let StateStore::Leased { budget_reader, .. } = &state.0.store else {
            unreachable!()
        };
        let denied = std::cell::Cell::new(false);
        budget_reader
            .lock()
            .unwrap()
            .authorizer(Some(move |context: AuthContext<'_>| {
                if matches!(
                    context.action,
                    AuthAction::Read {
                        table_name: "budget_event_link",
                        ..
                    }
                ) && !denied.replace(true)
                {
                    return Authorization::Deny;
                }
                Authorization::Allow
            }))
            .unwrap();
    }
    state.reconcile_budget_at(NOW, zone("UTC"));
    assert!(state
        .0
        .budget
        .detail()
        .unwrap()
        .contains("reconciliation failed"));
    assert_eq!(evidence(&state, "placement").0, Unknown);
    assert_eq!(evidence(&state, "unrelated").0, Unknown);
    state.reconcile_budget_at(NOW, zone("UTC"));
    assert_eq!(evidence(&state, "placement").0, Matched);
    assert_eq!(evidence(&state, "unrelated").0, Unrecorded);
}

#[test]
fn budget_match_index_marks_are_unreadable_if_leftovers_cannot_be_discarded() {
    check_failed_discard(false);
    check_failed_discard(true);
}

fn check_failed_discard(allow_final_cleanup: bool) {
    let state = test_state();
    without_daily_check(&state);
    let a = ingest(&state, "a", NOW, "metered_api");
    let b = ingest(&state, "b", NOW, "metered_api");
    fault_mark_read(&state);
    sql_write(&state, |tx| link(tx, &a, "a", NOW));
    state.reconcile_budget_at(NOW, zone("UTC"));
    assert_eq!(evidence(&state, "a").0, Matched);
    state
        .with_conn(|conn| {
            conn.execute_batch(
                "CREATE TEMP TRIGGER reject_leftovers BEFORE DELETE ON budget_link_marks
                           BEGIN SELECT RAISE(FAIL,'keep the old marks'); END;",
            )
            .map_err(|error| error.to_string())
        })
        .unwrap();
    sql_write(&state, |tx| {
        // A successful final cleanup must not let the previous transaction's
        // marks count a second time.
        if allow_final_cleanup {
            tx.execute_batch("DROP TRIGGER temp.reject_leftovers")?;
        }
        link(tx, &b, "b", NOW)
    });
    assert_eq!(evidence(&state, "a").0, Unknown);
    assert_eq!(evidence(&state, "b").0, Unknown);
    state.reconcile_budget_at(NOW, zone("UTC"));
    assert_eq!(evidence(&state, "a").0, Matched);
    assert_eq!(evidence(&state, "b").0, Matched);
}

#[test]
fn budget_match_index_inconsistent_counts_require_a_repair() {
    let state = test_state();
    without_daily_check(&state);
    let a = ingest(&state, "a", NOW, "metered_api");
    let b = ingest(&state, "b", NOW, "metered_api");
    sql_write(&state, |tx| {
        link(tx, &a, "a", NOW)?;
        link(tx, &b, "b", NOW)
    });
    state.reconcile_budget_at(NOW, zone("UTC"));
    let mut counts = state
        .with_conn(|conn| {
            super::super::match_index::read_counts(conn).map_err(|error| error.to_string())
        })
        .unwrap();
    // Simulate missing evidence for a committed link without changing the ledger.
    counts.remove("a").unwrap();
    state
        .0
        .budget
        .published
        .write()
        .unwrap()
        .matched
        .replace_counts(counts);
    assert_eq!(evidence(&state, "b").0, Matched);
    correct_basis(&state, &a, "subscription_included");
    assert_eq!(evidence(&state, "a").0, Unknown);
    assert_eq!(evidence(&state, "b").0, Unknown);
    state.reconcile_budget_at(NOW, zone("UTC"));
    assert_eq!(evidence(&state, "a"), (Unrecorded, true, None));
    assert_eq!(evidence(&state, "b").0, Matched);
}

#[test]
fn budget_match_index_does_not_add_a_commit_already_visible_to_the_reader() {
    let directory = tempfile::tempdir().unwrap();
    let state = leased_test_state(&directory);
    without_daily_check(&state);
    let event = ingest(&state, "call", NOW, "metered_api");
    state.reconcile_budget_at(NOW, zone("UTC"));
    let observer = state.clone();
    state.0.budget.mark_settlement_pause.lock().unwrap()[1] = Some(Box::new(move || {
        observer.reconcile_budget_inner(NOW, Some(zone("UTC")), PRUNE);
        assert_eq!(evidence(&observer, "request").0, Unknown);
    }));
    sql_write(&state, |tx| link(tx, &event, "request", NOW));
    assert_eq!(evidence(&state, "request").0, Matched);
    correct_basis(&state, &event, "subscription_included");
    assert_eq!(evidence(&state, "request").0, Unrecorded);
}

#[test]
fn budget_match_index_keeps_commits_when_a_timezone_edit_discards_the_pass() {
    let directory = tempfile::tempdir().unwrap();
    let state = leased_test_state(&directory);
    without_daily_check(&state);
    let event = ingest(&state, "call", NOW, "metered_api");
    state.reconcile_budget_at(NOW, zone("UTC"));
    assert_eq!(evidence(&state, "new").0, Unrecorded);
    let writer = state.clone();
    state.pause_next_read_for_test(move |conn| {
        conn.query_row("SELECT count(*) FROM budget_event_link", [], |row| {
            row.get::<_, i64>(0)
        })
        .unwrap();
        sql_write(&writer, |tx| link(tx, &event, "request", NOW));
        crate::managed_settings::apply(
            &writer,
            json!({"spend_limits":{"time_zone":"Europe/Madrid"}}),
        )
        .unwrap();
    });
    state.reconcile_budget_inner(NOW, None, PRUNE);
    assert_eq!(evidence(&state, "request").0, Matched);
    assert_eq!(evidence(&state, "new").0, Unknown);
    state.reconcile_budget_inner(NOW, None, Upkeep::default());
    assert_eq!(evidence(&state, "request").0, Matched);
    assert_eq!(evidence(&state, "new").0, Unrecorded);
}

#[test]
fn budget_match_index_savepoint_does_not_publish_rolled_back_links_or_basis() {
    let state = test_state();
    let a = ingest(&state, "a", NOW, "metered_api");
    let b = ingest(&state, "b", NOW, "metered_api");
    let c = ingest(&state, "c", NOW, "metered_api");
    sql_write(&state, |tx| link(tx, &a, "keep", NOW));
    state.reconcile_budget_at(NOW, zone("UTC"));
    let correction = Correction::off_metered(&state, &a);
    sql_write(&state, |tx| {
        tx.execute_batch("SAVEPOINT delivery")?;
        correction.commit(tx);
        link(tx, &b, "rollback", NOW)?;
        tx.execute_batch("ROLLBACK TO delivery; RELEASE delivery")?;
        link(tx, &c, "commit", NOW)
    });
    assert_eq!(evidence(&state, "keep").0, Matched);
    assert_eq!(evidence(&state, "rollback"), (Unrecorded, false, None));
    assert_eq!(evidence(&state, "commit"), (Matched, true, None));
}

#[test]
fn budget_match_index_unread_write_rebuilds_hours_before_publishing() {
    for january_price in [7, 11] {
        let state = test_state();
        without_daily_check(&state);
        let december_at = NOW - 2 * DAY_MS;
        let dec = ingest(&state, "dec", december_at, "metered_api");
        let jan = ingest(&state, "jan", NOW, "metered_api");
        price_amount(&state, &dec, 7);
        price_amount(&state, &jan, january_price);
        sql_write(&state, |tx| link(tx, &dec, "placement", NOW - 1));
        state.reconcile_budget_at(NOW, zone("UTC"));
        assert_eq!(
            evidence(&state, "placement").2.unwrap().newest_priced_ms,
            Some(december_at)
        );
        let totals = state.budget_totals().unwrap();
        state.save_budget_hours(NOW, true).unwrap();

        fault_mark_read(&state);
        sql_write(&state, |tx| {
            store::prune(tx, &[], NOW)?;
            link(tx, &jan, "placement", NOW)
        });
        assert_eq!(evidence(&state, "placement").0, Unknown);
        assert_eq!(evidence(&state, "unrelated").0, Unknown);
        state.save_budget_hours(NOW, true).unwrap();
        state
            .with_conn(|conn| {
                let saved = conn
                    .query_row("SELECT count(*) FROM budget_hour_saved", [], |row| {
                        row.get::<_, i64>(0)
                    })
                    .unwrap();
                assert_eq!(saved, 0, "shutdown must not resave the two stale hours");
                Ok(())
            })
            .unwrap();

        state.reconcile_budget_at(NOW, zone("UTC"));
        assert_eq!(state.0.budget.checks.load(Ordering::Relaxed), 0);
        let (matched, _, amount) = evidence(&state, "placement");
        assert_eq!(matched, Matched);
        let amount = amount.unwrap();
        assert_eq!(amount.priced_nanos, i128::from(january_price));
        assert_eq!(
            amount.newest_priced_ms,
            Some(NOW),
            "equal prices must still move the match to January"
        );
        assert_eq!(*state.budget_totals().unwrap(), *totals);
        assert_eq!(evidence(&state, "unrelated").0, Unrecorded);
    }
}

#[test]
fn budget_match_index_repair_never_reapplies_the_previous_writes_marks() {
    for insert in [false, true] {
        let state = test_state();
        without_daily_check(&state);
        let a = ingest(&state, "a", NOW, "metered_api");
        let b = ingest(&state, "b", NOW, "metered_api");
        if !insert {
            sql_write(&state, |tx| link(tx, &a, "old", NOW));
        }
        state.reconcile_budget_at(NOW, zone("UTC"));
        let removal = (!insert).then(|| Correction::off_metered(&state, &a));
        fault_mark_read(&state);
        sql_write(&state, |tx| {
            if let Some(removal) = &removal {
                removal.commit(tx);
                Ok(())
            } else {
                link(tx, &a, "old", NOW)
            }
        });
        assert_eq!(evidence(&state, "old").0, Unknown);
        state.reconcile_budget_at(i64::MAX, zone("UTC"));
        assert_eq!(evidence(&state, "unrelated").0, Unknown);
        state.reconcile_budget_at(NOW, zone("UTC"));
        let expected = if insert { Matched } else { Unrecorded };
        assert_eq!(evidence(&state, "old").0, expected);

        sql_write(&state, |tx| link(tx, &b, "new", NOW));
        assert_eq!(evidence(&state, "old").0, expected);
        assert_eq!(evidence(&state, "new").0, Matched);
        let old_basis = if insert {
            "subscription_included"
        } else {
            "metered_api"
        };
        correct_basis(&state, &a, old_basis);
        assert_eq!(
            evidence(&state, "old").0,
            if insert { Unrecorded } else { Matched }
        );
    }
}

#[test]
fn budget_match_index_discards_repair_snapshot_overlapping_a_link_commit() {
    for snapshot_open in [false, true] {
        let directory = tempfile::tempdir().unwrap();
        let state = leased_test_state(&directory);
        without_daily_check(&state);
        let a = ingest(&state, "a", NOW, "metered_api");
        let b = ingest(&state, "b", NOW, "metered_api");
        state.reconcile_budget_at(NOW, zone("UTC"));
        fault_mark_read(&state);
        sql_write(&state, |tx| link(tx, &a, "request", NOW));
        let writer = state.clone();
        let write_b = b.clone();
        state.pause_next_read_for_test(move |conn| {
            if snapshot_open {
                conn.query_row("SELECT count(*) FROM budget_event_link", [], |row| {
                    row.get::<_, i64>(0)
                })
                .unwrap();
            }
            sql_write(&writer, |tx| link(tx, &write_b, "request", NOW));
            // Observe the retry requested by the pass, not the writer's earlier wake.
            writer.0.budget.signal.lock().unwrap().pending = false;
        });
        state.reconcile_budget_at(NOW, zone("UTC"));
        assert_eq!(evidence(&state, "request").0, Unknown);
        assert!(state.0.budget.signal.lock().unwrap().pending);
        state.reconcile_budget_at(NOW, zone("UTC"));
        assert_eq!(evidence(&state, "request").0, Matched);
        correct_basis(&state, &a, "subscription_included");
        assert_eq!(evidence(&state, "request").0, Matched);
        correct_basis(&state, &b, "subscription_included");
        assert_eq!(evidence(&state, "request").0, Unrecorded);
    }
}
