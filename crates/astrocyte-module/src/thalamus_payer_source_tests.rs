use std::cell::Cell;

use astrocyte_core::ingest::{record_event_in_tx, DeliveryPath};
use rusqlite::{params_from_iter, Connection};

use super::*;

thread_local! {
    pub(super) static LOOKUP_VM_STEPS: Cell<i32> = const { Cell::new(0) };
}

fn transcript_request(producer: &str, producer_ref: &str) -> EventRecordRequest {
    serde_json::from_value(serde_json::json!({
        "producer": producer,
        "producer_ref": producer_ref,
        "charge_basis": "unknown",
    }))
    .unwrap()
}

fn insert_main(store: &Connection, harness: &str, attempt: &str, step: &str) {
    store
        .execute(
            "INSERT OR IGNORE INTO payer_session VALUES (?1,'session-a','owner-a',1000)",
            [harness],
        )
        .unwrap();
    store.execute("INSERT INTO payer_record(attempt_id,harness,session,request_kind,step_ref,recorded_at_ms,provider,model,auth_selection) VALUES (?1,?2,'session-a','main',?3,1000,'anthropic','model-a','login')", params![attempt,harness,step]).unwrap();
}

#[test]
fn thalamus_payer_late_main_lookup_does_not_walk_unrelated_producer_events() {
    const UNRELATED: usize = 4_096;
    let (_home, source, store, state) = super::tests::fixture();
    state
        .ordered_write(|tx| {
            for index in 0..UNRELATED {
                record_event_in_tx(
                    tx,
                    &transcript_request("opencode", &format!("unrelated-{index}")),
                    1000,
                    DeliveryPath::Read,
                )
                .unwrap();
            }
            Ok(((), true))
        })
        .unwrap();
    insert_main(&store, "opencode", "absent-attempt", "absent-call");
    LOOKUP_VM_STEPS.with(|steps| steps.set(0));
    source
        .drain_for_health(&state, 2000, &AtomicBool::new(false))
        .unwrap();

    state
        .with_conn(|conn| {
            assert_eq!(
                conn.query_row("SELECT COUNT(*) FROM usage_event", [], |row| {
                    row.get::<_, i64>(0)
                })
                .unwrap(),
                i64::try_from(UNRELATED).unwrap()
            );
            assert_eq!(
                conn.query_row(
                    "SELECT COUNT(*) FROM thalamus_payer_record WHERE attempt_id='absent-attempt'",
                    [],
                    |row| row.get::<_, i64>(0),
                )
                .unwrap(),
                1
            );
            assert_eq!(
                conn.query_row(
                    "SELECT COUNT(*) FROM thalamus_payer_coverage WHERE kind='late'",
                    [],
                    |row| row.get::<_, i64>(0),
                )
                .unwrap(),
                0
            );

            let mut explain = conn
                .prepare(&format!("EXPLAIN QUERY PLAN {LATE_MAIN_LOOKUP_SQL}"))
                .unwrap();
            let bindings = vec![""; explain.parameter_count()];
            let plan = explain
                .query_map(params_from_iter(bindings), |row| row.get::<_, String>(3))
                .unwrap()
                .collect::<Result<Vec<_>, _>>()
                .unwrap();
            let steps = LOOKUP_VM_STEPS.with(Cell::get);
            println!(
                "late-main absent lookup: unrelated={UNRELATED}, vm_steps={steps}, plan={plan:?}"
            );
            assert!(steps > 0, "the drain must execute the late-main lookup");
            assert!(
                steps <= 64,
                "late-main lookup visited unrelated producer events: vm_steps={steps}"
            );
            assert_eq!(
                plan.iter()
                    .filter(|detail| detail.contains("SEARCH usage_event"))
                    .count(),
                1,
                "{plan:?}"
            );
            assert!(
                plan.iter().any(|detail| detail.contains("(event_id=?)")),
                "{plan:?}"
            );
            Ok(())
        })
        .unwrap();
}

#[test]
fn thalamus_payer_late_main_counts_existing_transcript_calls_for_each_harness() {
    for harness in ["claude-code", "opencode", "pi"] {
        let (_home, source, store, state) = super::tests::fixture();
        state
            .ordered_write(|tx| {
                record_event_in_tx(
                    tx,
                    &transcript_request(harness, "recorded-call"),
                    1000,
                    DeliveryPath::Read,
                )
                .unwrap();
                Ok(((), true))
            })
            .unwrap();
        insert_main(&store, harness, "late-attempt", "recorded-call");
        insert_main(&store, harness, "absent-attempt", "absent-call");
        for at in [2000, 3000] {
            source
                .drain_for_health(&state, at, &AtomicBool::new(false))
                .unwrap();
        }
        state
            .with_conn(|conn| {
                let late = conn
                    .prepare("SELECT identity FROM thalamus_payer_coverage WHERE kind='late'")
                    .unwrap()
                    .query_map([], |row| row.get::<_, String>(0))
                    .unwrap()
                    .collect::<Result<Vec<_>, _>>()
                    .unwrap();
                assert_eq!(late, ["late-attempt"], "{harness}");
                assert_eq!(
                    conn.query_row(
                        "SELECT COUNT(*) FROM usage_event WHERE producer=?1 AND producer_lineage IS NULL AND producer_ref='recorded-call'",
                        [harness],
                        |row| row.get::<_, i64>(0),
                    )
                    .unwrap(),
                    1,
                    "{harness}"
                );
                assert_eq!(
                    conn.query_row("SELECT COUNT(*) FROM thalamus_payer_record", [], |row| row.get::<_, i64>(0)).unwrap(),
                    2,
                    "{harness}"
                );
                Ok(())
            })
            .unwrap();
    }
}

#[test]
fn thalamus_payer_harness_and_request_kind_recording_matrix() {
    let (_home, source, store, state) = super::tests::fixture();
    let kinds = [
        "keep_warm",
        "prime",
        "resend_first_attempt",
        "failed_before_row",
        "title",
        "compaction_hook",
        "generate",
        "fork_answer",
        "main",
    ];
    let mut expected = Vec::new();
    for harness in ["claude-code", "opencode", "pi", "antigravity"] {
        for kind in kinds {
            let attempt = format!("{harness}:{kind}");
            if kind == "main" && harness != "antigravity" {
                insert_main(&store, harness, &attempt, "transcript-step");
                continue;
            }
            store.execute(
                "INSERT INTO payer_record(attempt_id,harness,session,request_kind,recorded_at_ms,
                 provider,model,charge_basis,auth_selection,usage_json)
                 VALUES (?1,?2,'session-a',?3,1000,'anthropic','model-a','metered_api','login',?4)",
                params![attempt, harness, kind, r#"{"usage":{"input_tokens":17,"output_tokens":11}}"#],
            ).unwrap();
            let id = event_id("thalamus-harness", Some("session-a"), &attempt).unwrap();
            expected.push((
                attempt,
                id,
                "thalamus-harness".to_owned(),
                harness.to_owned(),
                "session-a".to_owned(),
                "session-a".to_owned(),
                "thalamus".to_owned(),
            ));
        }
    }
    for (harness, kind) in [
        ("opencode2", "keep_warm"),
        ("broca", "main"),
        ("pi", "not_a_kind"),
    ] {
        store.execute(
            "INSERT INTO payer_record(attempt_id,harness,session,request_kind,recorded_at_ms,
             provider,model,auth_selection) VALUES (?1,?2,'session-a',?3,1000,'anthropic','model-a','login')",
            params![format!("{harness}:{kind}"), harness, kind],
        ).unwrap();
    }
    expected.sort();
    for now in [2_000, 3_000] {
        source
            .drain_for_health(&state, now, &AtomicBool::new(false))
            .unwrap();
        state.with_conn(|conn| {
            let recorded = conn.prepare(
                "SELECT producer_ref,event_id,producer,harness,producer_lineage,session,runner
                 FROM usage_event ORDER BY producer_ref",
            ).unwrap().query_map([], |row| Ok((
                row.get::<_, String>(0)?, row.get::<_, String>(1)?, row.get::<_, String>(2)?,
                row.get::<_, String>(3)?, row.get::<_, String>(4)?, row.get::<_, String>(5)?,
                row.get::<_, String>(6)?,
            ))).unwrap().collect::<rusqlite::Result<Vec<_>>>().unwrap();
            assert_eq!(recorded, expected);
            let reasons = conn.prepare(
                "SELECT reason FROM set_aside_record WHERE source_key='thalamus-payer' ORDER BY reason",
            ).unwrap().query_map([], |row| row.get::<_, String>(0))
                .unwrap().collect::<rusqlite::Result<Vec<_>>>().unwrap();
            assert_eq!(reasons, ["unknown payer harness", "unknown payer harness", r#"unknown request_kind "not_a_kind""#]);
            Ok(())
        }).unwrap();
    }
}

/// Payer rows of recorded calls make no call of their own, so a source that is
/// read well records none. Unread rows are compared with the rows read.
#[test]
fn unread_payer_rows_degrade_health_only_when_they_outnumber_the_rows_read() {
    for (readable, degraded) in [(3, true), (12, false)] {
        let (_home, source, store, state) = super::tests::fixture();
        for index in 0..12 {
            insert_main(&store, "pi", &format!("bad-{index}"), &format!("b-{index}"));
        }
        store
            .execute("UPDATE payer_record SET usage_json='{\"renamed\":1}'", [])
            .unwrap();
        for index in 0..readable {
            insert_main(
                &store,
                "pi",
                &format!("good-{index}"),
                &format!("g-{index}"),
            );
        }
        source
            .drain_for_health(&state, 2000, &AtomicBool::new(false))
            .unwrap();
        harness_drain::assert_set_aside(&state, SOURCE_KEY, 12);
        assert_eq!(
            state.set_aside_watch().degraded_reason(2000).as_deref(),
            degraded.then_some(
                "Third-Party Harnesses: 12 of 15 new records in the last hour could not be read, \
                 so who paid for some calls is unknown and some spending may be missing. Updating \
                 CortexKit usually fixes this."
            )
        );

        // Nothing can be wrong any more with a store that is gone.
        drop(store);
        std::fs::remove_file(&source.path).unwrap();
        source
            .drain_for_health(&state, 3000, &AtomicBool::new(false))
            .unwrap();
        assert_eq!(state.set_aside_watch().counted(SOURCE_KEY), (0, 0));
    }
}
