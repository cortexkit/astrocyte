use astrocyte_core::budget_holds::{store, HoldOwner, Increment};
use store::{BudgetCard, LimitEvent, LimitKey};

use super::*;

mod placement;

const RUN: &str = "fixture-run";
const HOLD: &str = "fixture-hold";
const IDLE_MS: i64 = 30 * 60_000;

fn owner() -> HoldOwner {
    HoldOwner {
        agent_id: Some("fixture-agent".into()),
        project_id: Some("fixture-project".into()),
        credential_id: Some("fixture-payer".into()),
    }
}

fn grant(request: &str, at: i64) -> Increment {
    Increment {
        request_id: request.into(),
        estimated_nanos: PRICE,
        credential_id: owner().credential_id,
        granted_at_ms: at,
    }
}

fn place(state: &SharedState, at: i64) {
    state.with_budget_ledger(|ledger, _, _| {
        ledger
            .holds
            .place(HOLD.into(), owner(), grant(RUN, at))
            .unwrap();
        assert!(ledger.stage_hold(RUN, at));
    });
}

fn pushed(state: &SharedState, reference: &str, request: &str) -> String {
    dispatch(state, OP_EVENT_INGEST, json!({
        "producer":"fixture", "producer_ref":reference, "budget_request_id":request,
        "run_ref":"unrelated-run", "owner":{"agent_id":"pushed-agent"},
        "provider":"anthropic", "model":"claude", "occurred_at_ms":NOW, "charge_basis":"metered_api",
        "measurements":[{"role":"input","unit":"token","kind":"billed","source":"fixture","quantity_units":1_000_000,"quantity_exponent":0}]
    })).unwrap()["event_id"].as_str().unwrap().to_owned()
}

fn link(state: &SharedState, id: &str) -> Option<(String, HoldOwner)> {
    use rusqlite::OptionalExtension;
    state
        .with_conn(|conn| {
            conn.query_row(
                "SELECT l.request_id,l.agent_id,l.project_id,l.credential_id
         FROM budget_event_link l JOIN usage_event e ON e.event_key=l.event_id WHERE e.event_id=?1",
                [id],
                |r| {
                    Ok((
                        r.get(0)?,
                        HoldOwner {
                            agent_id: r.get(1)?,
                            project_id: r.get(2)?,
                            credential_id: r.get(3)?,
                        },
                    ))
                },
            )
            .optional()
            .map_err(|error| error.to_string())
        })
        .unwrap()
}

fn counts(state: &SharedState, scope: &Scope, at: i64) -> (i128, i128, i128) {
    state.reconcile_budget_at(at, zone("UTC"));
    let totals = state.budget_totals().unwrap();
    let priced = totals
        .scopes
        .get(scope)
        .copied()
        .unwrap_or_default()
        .day_nanos;
    let reserved = totals
        .reservations
        .get(scope)
        .copied()
        .unwrap_or_default()
        .day;
    (priced, reserved.held_nanos, reserved.estimated_nanos)
}

#[test]
fn budget_matching_orphan_link_survives_and_is_adopted_after_restart() {
    let directory = tempfile::tempdir().unwrap();
    let state = leased_test_state(&directory);
    place(&state, NOW);
    let event = pushed(&state, "first", RUN);
    price(&state, &event);
    assert_eq!(link(&state, &event), Some((RUN.into(), owner())));
    let priced = i128::from(PRICE);
    let before = counts(&state, &Scope::Overall, NOW);
    assert_eq!(before, (priced, 0, 0));
    drop(state); // A committed event and price, but no mirror flush.

    let state = leased_test_state(&directory);
    crate::hydrate_startup(&state);
    state.with_budget_ledger(|ledger, _, matched| {
        assert!(ledger.holds.by_request(RUN).is_none());
        // The orphan is available to an admission before placing the hold again.
        assert_eq!(matched.get(RUN).unwrap().priced_nanos, priced);
    });
    for scope in [
        Scope::Overall,
        Scope::Alfonso("fixture-agent".into()),
        Scope::Project("fixture-project".into()),
        Scope::SignIn("fixture-payer".into()),
    ] {
        assert_eq!(counts(&state, &scope, NOW), before);
    }
    assert_eq!(
        counts(&state, &Scope::Alfonso("pushed-agent".into()), NOW),
        (0, 0, 0)
    );
    place(&state, NOW + 1);
    assert_eq!(counts(&state, &Scope::Overall, NOW + 1), before);
}

fn with_catalog(state: &SharedState, action: impl FnOnce()) {
    use astrocyte_core::catalog_client::CatalogClient;
    let peer = crate::test_support::catalog::CatalogPeer::start(NOW - 1, 9, NOW);
    let connection = crate::fusiform_client::FusiformClient::for_test(peer.path.clone()).unwrap();
    state
        .install_catalog(Some(CatalogClient::connect(Arc::new(connection)).unwrap()))
        .unwrap();
    action();
    state.install_catalog(None).unwrap();
    let _ = peer.finish();
}

#[test]
fn budget_matching_pricing_commit_survives_crash_before_next_mirror_flush() {
    let directory = tempfile::tempdir().unwrap();
    let state = leased_test_state(&directory);
    // For a step after the call, so that some of it stays reserved.
    place(&state, NOW + 1);
    assert!(state.flush_budget_mirror().unwrap());
    let id = pushed(&state, "priced-before-crash", RUN);
    with_catalog(&state, || {
        let reply = dispatch(&state, OP_EVENT_REPRICE, json!({"event_id":id})).unwrap();
        assert_eq!(reply["measurements_repriced"], 1);
    });
    let before = counts(&state, &Scope::Overall, NOW);
    assert_eq!(before, (3_000, i128::from(PRICE) - 3_000, 0));
    drop(state); // The hold had been flushed, but there was no flush after the pricing commit.
    let state = leased_test_state(&directory);
    assert_eq!(counts(&state, &Scope::Overall, NOW), before);
}

#[test]
fn budget_matching_schema_one_payer_prices_without_consuming_the_routed_hold() {
    use crate::refresher::{harness_drain::HarnessSource, price_unpriced_events};
    use std::sync::atomic::AtomicBool;

    let (_home, source, payer, state) = crate::test_support::thalamus_payer::fixture();
    place(&state, NOW);
    payer.execute("INSERT INTO payer_record(attempt_id,harness,session,request_kind,recorded_at_ms,
        provider,model,charge_basis,auth_selection,usage_json) VALUES (?1,'pi','session-a','keep_warm',?2,
        'anthropic','claude','metered_api','login-a',?3)", params![RUN, NOW, r#"{"usage":{"input_tokens":1000000}}"#]).unwrap();
    let stop = AtomicBool::new(false);
    source.drain_for_health(&state, NOW, &stop).unwrap();
    with_catalog(&state, || {
        assert_eq!(price_unpriced_events(&state, NOW, &stop).unwrap(), 1)
    });
    let id = state
        .with_conn(|conn| {
            conn.query_row(
                "SELECT event_id FROM usage_event WHERE producer_ref=?1",
                [RUN],
                |row| row.get::<_, String>(0),
            )
            .map_err(|error| error.to_string())
        })
        .unwrap();
    assert_eq!(link(&state, &id), None);
    assert_eq!(
        counts(&state, &Scope::Overall, NOW),
        (3_000, i128::from(PRICE), 0)
    );
    assert_eq!(
        counts(&state, &Scope::Overall, NOW + IDLE_MS),
        (3_000, 0, 0)
    );
}

#[test]
fn budget_matching_steps_settle_and_a_late_extension_reopens_the_same_hold() {
    let directory = tempfile::tempdir().unwrap();
    let state = leased_test_state(&directory);
    place(&state, NOW);
    let price_per_step = i128::from(PRICE);
    assert_eq!(counts(&state, &Scope::Overall, NOW), (0, price_per_step, 0));
    let first = pushed(&state, "step-one", RUN);
    price(&state, &first);
    assert_eq!(counts(&state, &Scope::Overall, NOW), (price_per_step, 0, 0));
    let late = NOW + IDLE_MS + 1;
    state.with_budget_ledger(|ledger, _, _| {
        let mut increment = grant("extension", late);
        increment.credential_id = Some("second-payer".into());
        assert!(!ledger.holds.by_request(RUN).unwrap().is_open(late));
        let reopened = ledger.holds.extend(HOLD, increment).unwrap();
        assert!(reopened.is_open(late));
        assert_eq!(reopened.request_id(), RUN);
        assert!(ledger.stage_hold(RUN, late));
    });
    assert_eq!(
        counts(&state, &Scope::Overall, late),
        (price_per_step, price_per_step, 0)
    );
    let second = pushed(&state, "step-two", RUN);
    assert_eq!(
        link(&state, &second),
        Some((
            RUN.into(),
            HoldOwner {
                credential_id: Some("second-payer".into()),
                ..owner()
            }
        ))
    );
    price(&state, &second);
    assert_eq!(
        counts(&state, &Scope::Overall, late),
        (2 * price_per_step, 0, 0)
    );
    state.with_budget_ledger(|ledger, _, _| {
        let mut increment = grant("another-extension", late + 1);
        increment.credential_id = None;
        assert!(ledger.holds.by_request(RUN).unwrap().is_open(late + 1));
        ledger.holds.extend(HOLD, increment).unwrap();
        assert!(ledger.stage_hold(RUN, late + 1));
    });
    assert_eq!(
        counts(&state, &Scope::Overall, late + 1),
        (2 * price_per_step, price_per_step, 0)
    );
    let third = pushed(&state, "step-three", RUN);
    assert_eq!(link(&state, &third), link(&state, &second));
    price(&state, &third);
    assert_eq!(
        counts(&state, &Scope::Overall, late + 1),
        (3 * price_per_step, 0, 0)
    );
    assert_eq!(
        counts(&state, &Scope::Overall, late + 1 + IDLE_MS),
        (3 * price_per_step, 0, 0)
    );
    assert!(state.flush_budget_mirror().unwrap());
    drop(state);
    let state = leased_test_state(&directory);
    state.with_budget_ledger(|ledger, _, _| {
        assert_eq!(ledger.holds.by_request(RUN).unwrap().owner(), &owner());
    });
    let late_after_close = pushed(&state, "step-after-close", RUN);
    assert_eq!(link(&state, &late_after_close), link(&state, &second));
    let extension_key = pushed(&state, "not-the-run", "extension");
    assert_eq!(link(&state, &extension_key), None);
}

#[test]
fn budget_matching_rollback_removes_event_stamp_and_link() {
    let state = test_state();
    place(&state, NOW);
    state.with_conn(|conn| conn.execute_batch(
        "CREATE TRIGGER reject_test_link BEFORE INSERT ON budget_event_link BEGIN SELECT RAISE(ABORT,'link rejected'); END;"
    ).map_err(|error| error.to_string())).unwrap();
    assert!(dispatch(
        &state,
        OP_EVENT_INGEST,
        json!({
            "producer":"fixture", "producer_ref":"rollback", "budget_request_id":RUN,
            "charge_basis":"metered_api", "measurements":[]
        })
    )
    .is_err());
    let rows = state.with_conn(|conn| conn.query_row(
        "SELECT (SELECT count(*) FROM usage_event), (SELECT count(*) FROM budget_event_stamp),
         (SELECT count(*) FROM budget_event_link)", [], |row| Ok((row.get::<_,i64>(0)?, row.get::<_,i64>(1)?, row.get::<_,i64>(2)?))
    ).map_err(|error| error.to_string())).unwrap();
    assert_eq!(rows, (0, 0, 0));
}

#[test]
fn budget_matching_redelivery_never_creates_backfilled_links() {
    let state = test_state();
    let id = pushed(&state, "already-recorded", RUN);
    place(&state, NOW);
    assert_eq!(pushed(&state, "already-recorded", RUN), id);
    assert_eq!(link(&state, &id), None);
}

#[test]
fn budget_matching_link_snapshots_placement_terms_only_from_the_hold() {
    use astrocyte_core::budget_holds::{MediaDetails, RequestTerms};

    let terms = RequestTerms {
        media: Some(MediaDetails {
            kind: "speech".into(),
            usage: "alfonso".into(),
            provider: "fixture-provider".into(),
            model: "fixture-model".into(),
            output: "a greeting".into(),
        }),
        est_cost_nanos: Some(PRICE.try_into().unwrap()),
        max_cost_nanos: None,
        workspace_id: Some("workspace-at-placement".into()),
        est_covers: None,
        stack_media: false,
        ..RequestTerms::default()
    };
    for (given, expected) in [
        (None, (None, None)),
        (
            Some(terms),
            (Some("speech".into()), Some("workspace-at-placement".into())),
        ),
    ] {
        let state = test_state();
        place(&state, NOW);
        if let Some(terms) = given {
            state.with_budget_ledger(|ledger, _, _| ledger.holds.set_terms(RUN, terms));
        }
        let id = pushed(&state, "placement", RUN);
        assert_eq!(link(&state, &id), Some((RUN.into(), owner())));
        let placed: (Option<String>, Option<String>) = state
            .with_conn(|conn| {
                conn.query_row(
                    "SELECT l.media_kind,l.workspace_id FROM budget_event_link l
             JOIN usage_event e ON e.event_key=l.event_id WHERE e.event_id=?1",
                    [&id],
                    |row| Ok((row.get(0)?, row.get(1)?)),
                )
                .map_err(|error| error.to_string())
            })
            .unwrap();
        assert_eq!(placed, expected);
        assert_eq!(pushed(&state, "placement", RUN), id);
    }
}

#[test]
fn budget_matching_startup_reloads_holds_before_first_totals() {
    let directory = tempfile::tempdir().unwrap();
    let state = leased_test_state(&directory);
    let now = now_ms();
    place(&state, now);
    let hold =
        state.with_budget_ledger(|ledger, _, _| ledger.holds.by_request(RUN).unwrap().clone());
    state
        .ordered_write(|tx| {
            store::save_hold(tx, &hold).map_err(|error| error.to_string())?;
            Ok(((), false))
        })
        .unwrap();
    drop(state);

    let state = leased_test_state(&directory);
    crate::hydrate_startup(&state);
    let totals = state.budget_totals().unwrap();
    assert_eq!(
        totals
            .reservations
            .get(&Scope::Overall)
            .map(|total| total.month.held_nanos),
        Some(i128::from(PRICE))
    );
}

fn card(at: i64) -> BudgetCard {
    BudgetCard {
        card_id: "fixture-card".into(),
        request_id: "fixture-increment".into(),
        hold_request_id: RUN.into(),
        hold_id: None,
        limit: LimitKey {
            scope: "overall".into(),
            scope_id: "overall".into(),
            period_kind: "day".into(),
            period_start_ms: NOW,
            limit_nanos: PRICE,
        },
        estimated_nanos: PRICE,
        counted_nanos: 0,
        held_nanos: None,
        agent_id: owner().agent_id,
        project_id: owner().project_id,
        credential_id: owner().credential_id,
        created_at_ms: at,
        sent_state: "unsent".into(),
        state: "pending".into(),
        answered_at_ms: None,
        require_presence: false,
        explain_no_answer: false,
        elicitation_id: None,
        card_expires_at_ms: None,
        further_limits: Vec::new(),
        media_context: None,
        filing_request: None,
        proof: Default::default(),
    }
}

fn limit_event(card: &BudgetCard) -> LimitEvent {
    LimitEvent {
        at_ms: card.created_at_ms,
        limit: card.limit.clone(),
        spent_nanos: card.counted_nanos,
        resets_at_ms: card.limit.period_start_ms + 86_400_000,
        decision: "pending".into(),
        card_id: Some(card.card_id.clone()),
        request_id: card.request_id.clone(),
        spender_module: "fixture-module".into(),
        agent_id: card.agent_id.clone(),
        project_id: card.project_id.clone(),
    }
}

#[test]
fn budget_mirror_failed_flush_keeps_oldest_ack_and_retries_before_newer_work() {
    let directory = tempfile::tempdir().unwrap();
    let state = leased_test_state(&directory);
    place(&state, NOW);
    let pending = card(NOW + 1);
    let event = limit_event(&pending);
    state.with_budget_ledger(|ledger, _, _| {
        ledger.stage_card(pending.clone(), NOW + 1);
        assert!(ledger.stage_event(event.clone(), NOW + 1));
        assert!(!ledger.stage_event(event.clone(), NOW + 2));
    });
    assert_eq!(state.budget_mirror_lag_ms(NOW + 10), 10);
    assert_eq!(state.budget_events_cursor(), 0);
    state.with_conn(|conn| conn.execute_batch(
        "CREATE TRIGGER reject_test_event BEFORE INSERT ON spend_limit_event BEGIN SELECT RAISE(ABORT,'event rejected'); END;"
    ).map_err(|error| error.to_string())).unwrap();
    assert!(state
        .flush_budget_mirror()
        .unwrap_err()
        .contains("event rejected"));
    state
        .with_conn(|conn| {
            assert!(store::load_holds(conn).unwrap().by_request(RUN).is_none());
            assert!(store::load_cards(conn).unwrap().is_empty());
            assert!(store::load_events(conn).unwrap().is_empty());
            conn.execute_batch("DROP TRIGGER reject_test_event")
                .map_err(|error| error.to_string())
        })
        .unwrap();

    let mut answered = pending.clone();
    answered.state = "approved".into();
    answered.sent_state = "sent".into();
    answered.answered_at_ms = Some(NOW + 20);
    state.with_budget_ledger(|ledger, _, _| {
        ledger
            .holds
            .extend(HOLD, grant("extension", NOW + 20))
            .unwrap();
        assert!(ledger.stage_hold(RUN, NOW + 20));
        ledger.stage_card(answered.clone(), NOW + 20);
    });
    assert_eq!(state.budget_mirror_lag_ms(NOW + 30), 30);
    assert_eq!(state.budget_events_cursor(), 0);
    assert!(state.flush_budget_mirror().unwrap());
    assert_eq!(state.budget_mirror_lag_ms(NOW + 30), 10);
    let cursor = state.budget_events_cursor();
    assert!(cursor > 0);
    state
        .with_conn(|conn| {
            assert_eq!(store::load_cards(conn).unwrap(), [pending]);
            assert_eq!(store::load_events(conn).unwrap(), [(cursor, event.clone())]);
            Ok(())
        })
        .unwrap();

    // Applying an already committed event again leaves both the row and its cursor alone.
    state
        .ordered_write(|tx| {
            store::append_event(tx, &event).map_err(|error| error.to_string())?;
            assert_eq!(store::load_events(tx).unwrap(), [(cursor, event.clone())]);
            assert_eq!(store::newest_event_cursor(tx).unwrap(), cursor);
            Ok(((), false))
        })
        .unwrap();
    assert!(state.flush_budget_mirror().unwrap());
    assert_eq!(state.budget_mirror_lag_ms(NOW + 30), 0);
    assert_eq!(state.budget_events_cursor(), cursor);
    drop(state);

    let state = leased_test_state(&directory);
    state.with_budget_ledger(|ledger, _, _| {
        assert_eq!(ledger.cards().get(&answered.card_id), Some(&answered));
        assert_eq!(ledger.events().get(&event.limit), Some(&event));
        assert_eq!(
            ledger.holds.by_increment("extension").unwrap().hold_id(),
            HOLD
        );
    });
    assert_eq!(state.budget_events_cursor(), cursor);
    assert_eq!(state.budget_mirror_lag_ms(NOW + 30), 0);
}

#[test]
fn budget_mirror_worker_flushes_without_usage_work() {
    let state = test_state();
    let now = now_ms();
    place(&state, now);
    assert_eq!(state.budget_mirror_lag_ms(now + 10), 10);
    let _worker = BudgetWorker::start(&state, Duration::from_secs(3_600)).unwrap();
    wait_until("idle budget worker flushing the staged hold", || {
        state.budget_mirror_lag_ms(now + 10) == 0
    });
    state
        .with_conn(|conn| {
            assert_eq!(
                store::load_holds(conn)
                    .unwrap()
                    .by_request(RUN)
                    .unwrap()
                    .hold_id(),
                HOLD
            );
            Ok(())
        })
        .unwrap();
}

#[test]
fn budget_mirror_startup_prune_removes_expired_holds_and_events_across_reload() {
    let directory = tempfile::tempdir().unwrap();
    let state = leased_test_state(&directory);
    let now = now_ms();
    place(&state, now - 100 * 24 * 60 * 60_000);
    let old_card = card(now - 91 * 24 * 60 * 60_000);
    let old_event = limit_event(&old_card);
    let mut current_event = old_event.clone();
    current_event.at_ms = now;
    current_event.limit.period_start_ms = now;
    current_event.card_id = None;
    current_event.decision = "refuse".into();
    state.with_budget_ledger(|ledger, _, _| {
        ledger.stage_card(old_card.clone(), now);
        assert!(ledger.stage_event(old_event.clone(), now));
        assert!(ledger.stage_event(current_event.clone(), now));
    });
    assert!(state.flush_budget_mirror().unwrap());
    let cursor = state.budget_events_cursor();
    drop(state);

    let state = leased_test_state(&directory);
    crate::hydrate_startup(&state);
    state.with_budget_ledger(|ledger, _, _| assert!(ledger.holds.by_request(RUN).is_some()));
    let worker = BudgetWorker::start(&state, Duration::from_secs(3_600)).unwrap();
    wait_until(
        "startup budget retention deleting the expired grant",
        || {
            state
                .with_conn(|conn| Ok(store::load_holds(conn).unwrap().by_request(RUN).is_none()))
                .unwrap()
        },
    );
    state.with_budget_ledger(|ledger, _, _| {
        assert!(ledger.holds.by_request(RUN).is_none());
        assert!(!ledger.cards().contains_key(&old_card.card_id));
        assert!(!ledger.events().contains_key(&old_event.limit));
    });
    drop(worker);
    drop(state);

    let state = leased_test_state(&directory);
    assert_eq!(state.budget_events_cursor(), cursor);
    state.with_budget_ledger(|ledger, _, _| {
        assert!(ledger.holds.by_increment(RUN).is_none());
        assert!(ledger.cards().is_empty());
        assert_eq!(
            ledger.events().values().collect::<Vec<_>>(),
            [&current_event]
        );
    });
    place(&state, now);
    assert_eq!(
        counts(&state, &Scope::Overall, now),
        (0, i128::from(PRICE), 0)
    );
}
