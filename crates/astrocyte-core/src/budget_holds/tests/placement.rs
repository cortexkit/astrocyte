use super::*;

fn run(id: &str) -> RunIdentity {
    RunIdentity {
        runner: RunSpender::Broca,
        run_id: id.into(),
    }
}

fn terms(binding: SavedField<RunBinding>) -> RequestTerms {
    RequestTerms {
        est_cost_nanos: Some(7),
        run_binding: binding,
        ..RequestTerms::default()
    }
}

fn binding(run: &RunIdentity, ordinal: u64) -> SavedField<RunBinding> {
    SavedField::Valid(RunBinding {
        run: run.clone(),
        newest_priced_ms: None,
        limit: durable::LimitKey {
            scope: "overall".into(),
            scope_id: "overall".into(),
            period_kind: "day".into(),
            period_start_ms: NOW,
            limit_nanos: 10,
        },
        counted_nanos: 0,
        resets_at_ms: NOW + DAY,
        ordinal,
    })
}

fn save(conn: &Connection, index: &HoldIndex) {
    let tx = conn.unchecked_transaction().unwrap();
    durable::save_hold(&tx, index.by_request("placement").unwrap()).unwrap();
    tx.commit().unwrap();
}

#[test]
fn budget_run_reservation_adds_only_the_part_missing_from_the_ordinary_reserve() {
    let run = run("run");
    for (whole_run, bill, unresolved, ordinary, extra) in [
        // The partial price leaves 2 of the 6 estimated for the step reserved.
        (false, 14, Some(NOW + 1), 2, 4),
        // A whole-run reserve can already cover part or all of the step.
        (true, 8, None, 2, 4),
        (true, 4, None, 6, 0),
    ] {
        let conn = crate::test_support::conn();
        let mut index = HoldIndex::default();
        let increment = |id: &str, estimate, at| Increment {
            request_id: id.into(),
            estimated_nanos: estimate,
            credential_id: Some("a".into()),
            granted_at_ms: at,
        };
        index
            .place("hold".into(), owner(), increment("placement", 10, NOW))
            .unwrap();
        index.set_terms(
            "placement",
            RequestTerms {
                est_cost_nanos: Some(10),
                est_covers: whole_run.then(|| "run".into()),
                ..RequestTerms::default()
            },
        );
        index.extend("hold", increment("step", 6, NOW + 1)).unwrap();
        let mut step = binding(&run, 3);
        step.as_mut().unwrap().newest_priced_ms = Some(NOW + 2);
        index.set_terms("step", terms(step));
        save(&conn, &index);
        let index = reload(&conn);
        let hold = index.by_request("placement").unwrap();
        assert_eq!(hold.last_run_ordinal(), 3);
        let matched = MatchedSpend {
            priced_nanos: bill,
            earliest_unresolved_ms: unresolved,
            newest_priced_ms: Some(NOW + 1),
        };
        assert_eq!(hold.reservation(matched), Ok(ordinary));
        assert_eq!(hold.run_reservation_extra(matched, 0, 2), Ok(extra));
        assert_eq!(hold.run_reservation_extra(matched, 0, 3), Ok(0));
        // A price in the grant's own millisecond cannot settle it, even
        // without an earlier price on this placement.
        let mut no_prior_price = index.clone();
        no_prior_price.set_terms("step", terms(binding(&run, 3)));
        let fresh = no_prior_price.by_request("placement").unwrap();
        assert_eq!(fresh.run_reservation_extra(matched, 0, 2), Ok(extra));
        assert_eq!(
            hold.run_reservation_extra(
                MatchedSpend {
                    newest_priced_ms: Some(NOW + 2),
                    ..matched
                },
                0,
                2
            ),
            Ok(extra)
        );
        assert_eq!(
            hold.run_reservation_extra(
                MatchedSpend {
                    newest_priced_ms: Some(NOW + 3),
                    ..matched
                },
                0,
                2
            ),
            Ok(0)
        );
    }
}

#[test]
fn budget_placement_predecessor_summary_survives_replacement_and_same_incarnation_save() {
    let conn = crate::test_support::conn();
    let mut index = HoldIndex::default();
    let first_run = run("run-1");
    let second_run = run("run-2");
    index
        .place("hold".into(), owner(), grant("placement", 7, "a", NOW))
        .unwrap();
    index
        .extend("hold", grant("step", 1, "a", NOW + 1))
        .unwrap();
    index.set_terms("step", terms(binding(&first_run, 1)));
    let later = NOW + 1 + IDLE_MS;
    let expired = index.take_lapsed("placement", later, false).unwrap();
    index
        .place("hold".into(), owner(), grant("placement", 3, "a", later))
        .unwrap();
    index.settle_lapsed(expired).unwrap();
    save(&conn, &index);
    let mut index = reload(&conn);
    let replacement = index.by_request("placement").unwrap();
    assert!(index.by_increment("step").is_none());
    assert_eq!(
        replacement.predecessor_summary(),
        &PredecessorSummary::One(first_run.clone())
    );
    assert!(!replacement.excludes_run(&first_run));
    assert!(replacement.excludes_run(&second_run));
    assert!(replacement.placement_terms().is_none());

    index
        .extend("hold", grant("step2", 1, "a", later + 1))
        .unwrap();
    index.set_terms("step2", terms(binding(&second_run, 1)));
    let still_same = index.by_request("placement").unwrap().incarnation();
    assert!(index
        .by_request("placement")
        .unwrap()
        .excludes_run(&first_run));
    index
        .holds
        .get_mut("placement")
        .unwrap()
        .predecessor_summary = PredecessorSummary::LostSuccessor;
    save(&conn, &index);
    let mut index = reload(&conn);
    let lost = index.by_request("placement").unwrap();
    assert_eq!(lost.incarnation(), still_same);
    assert_eq!(
        lost.predecessor_summary(),
        &PredecessorSummary::LostSuccessor
    );
    assert!(lost.excludes_run(&second_run));
    let later = later + 1 + IDLE_MS;
    let expired = index.take_lapsed("placement", later, false).unwrap();
    index
        .place("hold".into(), owner(), grant("placement", 2, "a", later))
        .unwrap();
    index.settle_lapsed(expired).unwrap();
    save(&conn, &index);
    assert_eq!(
        reload(&conn)
            .by_request("placement")
            .unwrap()
            .predecessor_summary(),
        &PredecessorSummary::Shared
    );
}

#[test]
fn budget_placement_bad_new_terms_never_become_legacy_evidence() {
    let conn = crate::test_support::conn();
    let mut index = HoldIndex::default();
    index
        .place("hold".into(), owner(), grant("placement", 7, "a", NOW))
        .unwrap();
    save(&conn, &index);
    conn.execute(
        "UPDATE budget_increment SET request_terms=?1",
        [r#"{"max_cost_nanos":9,"est_cost_nanos":7,"placement":{"kind":"unknown","spender_module":"striatum","strict":true},"run_binding":null}"#],
    ).unwrap();
    let mut index = reload(&conn);
    let check = |index: &HoldIndex| {
        let hold = index.by_request("placement").unwrap();
        let terms = hold.placement_terms().unwrap();
        assert_eq!(terms.est_cost_nanos, Some(7));
        assert_eq!(terms.max_cost_nanos, Some(9));
        assert!(terms.placement.is_damaged());
        assert!(terms.run_binding.is_damaged());
        assert!(hold.excludes_run(&run("another-run")));
    };
    check(&index);
    index.name_sign_in("placement", "changed-key", 7, None);
    save(&conn, &index);
    check(&reload(&conn));

    conn.execute(
        "UPDATE budget_increment SET request_terms=?1",
        [r#"{"est_cost_nanos":"broken"}"#],
    )
    .unwrap();
    assert!(durable::load_holds(&conn).is_err());
}
