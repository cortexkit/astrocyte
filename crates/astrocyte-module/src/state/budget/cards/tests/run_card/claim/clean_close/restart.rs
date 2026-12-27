use super::*;

fn exec(state: &SharedState, sql: &str) {
    state
        .with_conn(|conn| conn.execute_batch(sql).map_err(|error| error.to_string()))
        .unwrap();
}

#[tokio::test]
async fn budget_clean_close_a_missing_or_invalid_proof_is_not_a_clean_boot() {
    for damage in [
        "DELETE FROM budget_clean_close",
        "PRAGMA ignore_check_constraints=ON; UPDATE budget_clean_close SET clean=9;",
    ] {
        let directory = tempfile::TempDir::new().unwrap();
        let state = start(&directory);
        configure(&state);
        let now = now_ms();
        let ask = run_step("big-once", 11 * ONE_DOLLAR);
        let reply = approve_again(&state, &ask, now);
        let id = approve(&state, &reply, ALLOW, None).await;
        let answered = saved(&state, &id);
        assert!(run_question(&answered).is_some_and(|question| !question.reusable));
        state.close_budget_ledger(true).unwrap();
        assert_eq!(marker(&state), 1);
        exec(&state, damage);
        drop(state);

        let state = start(&directory);
        assert_eq!(marker(&state), 0);
        assert_eq!(
            saved(&state, &id),
            BudgetCard {
                state: "abandoned".into(),
                ..answered
            }
        );
        assert_ne!(pending_id(&approve_again(&state, &ask, now + 3)), id);
        assert!(holds(&state, "big-once").is_none());
    }
}

#[tokio::test]
async fn budget_clean_close_interrupted_admissions_cannot_recover_the_saved_permission() {
    for lost in [
        "first claim",
        "later reuse",
        "too large",
        "limit changed and restored",
    ] {
        let directory = tempfile::TempDir::new().unwrap();
        let state = start(&directory);
        configure(&state);
        let now = now_ms();
        let ask = step("initial", 6 * ONE_DOLLAR, None);
        let id = approve(&state, &approve_again(&state, &ask, now), ALLOW_RUN, None).await;
        // The unclaimed answer is committed; its first-use batch may not be.
        assert!(state.flush_budget_mirror().unwrap());
        let granted = approve_again(&state, &ask, now + 3);
        let h = granted["hold_id"].as_str().unwrap();
        let mut next = step("lost-increment", 1, Some(h));
        next["card"] = json!("never");
        if lost != "first claim" {
            assert!(state.flush_budget_mirror().unwrap());
        }
        match lost {
            "later reuse" => assert_eq!(approve_again(&state, &next, now + 4)["hold_id"], h),
            "too large" => {
                let mut excess = step("excess", 4 * ONE_DOLLAR + 1, Some(h));
                excess["card"] = json!("never");
                assert_eq!(
                    approve_again(&state, &excess, now + 4)["decision"],
                    "refuse"
                );
                assert_eq!(saved(&state, &id).state, "abandoned");
            }
            "limit changed and restored" => {
                crate::managed_settings::apply(
                    &state,
                    json!({"spend_limits":{"time_zone":"UTC",
                    "overall":{"month_usd":4},"at_limit":"card"}}),
                )
                .unwrap();
                assert_eq!(saved(&state, &id).state, "abandoned");
                configure(&state);
            }
            _ => {}
        }
        drop(state);

        let state = start(&directory);
        assert_eq!(saved(&state, &id).state, "abandoned", "{lost}");
        assert!(holds(&state, "lost-increment").is_none(), "{lost}");
        if lost == "first claim" {
            assert!(holds(&state, "initial").is_none());
            assert_ne!(pending_id(&approve_again(&state, &ask, now + 5)), id);
        } else {
            assert_eq!(holds(&state, "initial").unwrap().hold_id(), h);
            assert_eq!(
                approve_again(&state, &next, now + 5)["decision"],
                "refuse",
                "{lost}"
            );
        }
    }
}

#[tokio::test]
async fn budget_clean_close_restores_live_questions_but_not_ended_expired_or_restored_authority() {
    let directory = tempfile::TempDir::new().unwrap();
    let state = start(&directory);
    configure(&state);
    let now = now_ms();
    let grant_ask = step("grant", 6 * ONE_DOLLAR, None);
    let grant = approve(
        &state,
        &approve_again(&state, &grant_ask, now),
        ALLOW_RUN,
        None,
    )
    .await;
    let granted = approve_again(&state, &grant_ask, now + 3);
    let peer = Fake::default();
    let mut fixtures = Vec::new();
    for name in [
        "pending",
        "unclaimed",
        "marked-pending",
        "marked-unclaimed",
        "ended",
        "old-period",
    ] {
        let mut ask = run_step(name, 1);
        if name.starts_with("marked-") {
            ask["est_covers"] = json!("run");
        }
        let reply = approve_again(&state, &ask, now + 4);
        fixtures.push((name, pending_id(&reply).to_owned(), ask));
    }
    flush_and_file(&state, &peer, now + 5).await;
    for (name, id, _) in &fixtures {
        if name.ends_with("unclaimed") {
            peer.answer(
                id,
                "answered",
                Some(if *name == "unclaimed" {
                    ALLOW_RUN
                } else {
                    ALLOW
                }),
                true,
            );
        }
    }
    tick(&state, &peer, now + 6).await;
    state.close_budget_ledger(true).unwrap();
    assert_eq!(marker(&state), 1);
    // The approval arrives as the process stops. The card task cannot save
    // it after close, but the next boot can recover it using the saved ID.
    let (_, pending, _) = &fixtures[0];
    peer.answer(pending, "answered", Some(ALLOW_RUN), true);
    let sent = saved(&state, pending);
    state.apply_peer_update(
        &sent,
        PeerUpdate::outcome("approved"),
        now + 7,
        &|| now + 7,
        false,
    );
    assert_eq!(saved(&state, pending), sent);
    tick(&state, &peer, now + 7).await;
    assert_eq!(saved(&state, pending).state, "pending");

    // Leave the proof in place while arranging three independently stale
    // records. Boot must compare the card to committed ends and the calendar,
    // and the restore branch's saved abandonment must take precedence.
    state
        .with_conn(|conn| {
            let sql = |statement: &str, values: &[&dyn rusqlite::ToSql]| {
                conn.execute(statement, values)
                    .map_err(|error| error.to_string())
            };
            sql(
                "INSERT INTO run_end_learned(run_id, at_ms, terminal, warm_checked)
             VALUES ('ended',?1,'interrupted',1)",
                &[&now],
            )?;
            sql(
                "UPDATE budget_card SET period_start_ms=0 WHERE card_id=?1",
                &[&fixtures[5].1],
            )?;
            sql(
                "UPDATE budget_card SET state='abandoned' WHERE card_id=?1",
                &[&grant],
            )?;
            Ok(())
        })
        .unwrap();
    drop(state);

    let state = start(&directory);
    assert_eq!(saved(&state, &grant).state, "abandoned");
    assert!(saved(&state, &grant).first_use().is_some());
    let mut after_restore = step("after-restore", 1, granted["hold_id"].as_str());
    after_restore["card"] = json!("never");
    assert_eq!(
        approve_again(&state, &after_restore, now + 7)["decision"],
        "refuse"
    );
    for (name, id, ask) in &fixtures {
        match *name {
            "ended" | "old-period" => assert_eq!(saved(&state, id).state, "abandoned", "{name}"),
            "pending" | "marked-pending" => {
                assert_eq!(pending_id(&approve_again(&state, ask, now + 7)), id)
            }
            _ => {
                assert_eq!(saved(&state, id).state, "approved", "{name}");
                assert_eq!(
                    approve_again(&state, ask, now + 7)["decision"],
                    "allow",
                    "{name}"
                );
                assert!(holds(&state, name).is_some());
            }
        }
    }
    tick(&state, &peer, now + 8).await;
    assert_eq!(saved(&state, pending).state, "approved");
}
