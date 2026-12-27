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
