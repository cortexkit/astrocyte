use super::*;
use crate::fleet_runs::{Read, RosterComputer, RunsPart, Walk};

const LOCAL: &str = "a-box";
const REMOTE: &str = "z-box";

fn part(conn: &Connection, request: &read::ListRequest, read: Read<'_>) -> RunsPart {
    let tx = conn.unchecked_transaction().unwrap();
    read::runs_part(
        &tx,
        request,
        Some(read.computer),
        StatusSnapshot::default(),
        250,
        read,
        &crate::report::allowances::Billing::default(),
    )
    .unwrap()
}

fn wire_part(part: &RunsPart) -> RunsPart {
    serde_json::from_slice(&serde_json::to_vec(part).unwrap()).unwrap()
}

#[test]
fn fleet_runs_walks_real_stores_across_equal_keys_and_retired_rows() {
    for limit in [1, 2] {
        let local = test_support::conn();
        let remote = test_support::conn();
        for (id, at) in [("tail", 60), ("same", 120), ("lower", 80), ("lead", 150)] {
            record(&local, id, id, "session", Kind::Started, at);
        }
        record(&remote, "same", "same", "session", Kind::Started, 120);
        let initial_remote_revision = revision(&remote).unwrap();
        let mut request: read::ListRequest = serde_json::from_value(json!({
            "v": 2, "from_ms": 0, "to_ms": 250, "limit": limit,
            "where": if limit == 2 { json!({"runner":[{"runner":"broca"}]}) } else { json!({}) },
        }))
        .unwrap();
        let expected = [
            (LOCAL, 150, "lead"),
            (LOCAL, 120, "same"),
            (REMOTE, 120, "same"),
            (LOCAL, 80, "lower"),
            (LOCAL, 60, "tail"),
        ];
        let mut seen = Vec::new();
        let mut regrouped = false;
        let mut read_figures_only = false;
        for _ in 0..expected.len() {
            let walk = Walk::plan(
                &request,
                LOCAL,
                [RosterComputer {
                    computer: REMOTE.into(),
                    name: None,
                    unavailable: None,
                }],
            )
            .unwrap();
            let [local_read, remote_read]: [Read<'_>; 2] =
                walk.reads().collect::<Vec<_>>().try_into().unwrap();
            let local_part = part(&local, &request, local_read);
            let remote_part = part(&remote, &request, remote_read);
            if remote_read.figures_only {
                assert!(regrouped);
                assert!(remote_part.rows.is_empty());
                assert!(remote_part.next.is_none());
                assert_eq!(remote_part.totals.executions, 1);
                assert_eq!(remote_read.first_revision, Some(initial_remote_revision));
                assert_eq!(remote_part.revision, initial_remote_revision + 1);
                read_figures_only = true;
            }
            let page = walk
                .merge(
                    wire_part(&local_part),
                    [(REMOTE.into(), Ok(wire_part(&remote_part)))].into(),
                )
                .unwrap();
            assert!(page.computers.iter().all(|computer| computer.included));
            assert_eq!(page.totals.executions, 5);
            if regrouped {
                assert_eq!(page.retired.len(), 1);
                let retired = &page.retired[0];
                assert_eq!(retired.key.computer, REMOTE);
                assert_eq!(retired.key.identity.storage_parts(), ("broca", "same"));
                let replacement = retired.replaced_by.as_ref().unwrap();
                assert_eq!(replacement.computer, REMOTE);
                assert_eq!(replacement.identity.storage_parts(), ("worker", "job"));
            } else {
                assert!(page.retired.is_empty());
            }
            for row in page.rows {
                let (kind, id) = row.key.identity.storage_parts();
                assert_eq!(kind, "broca");
                if row.key.computer == REMOTE {
                    // This replacement sorts before the emitted run, so it only
                    // affects the current figures and retired keys on later pages.
                    let mut job = job_fact("own", "job", None);
                    job["started_at_ms"] = json!(120);
                    facts(
                        &remote,
                        vec![job, run_fact("join", "same", Some("job"), None)],
                    );
                    regrouped = true;
                }
                seen.push((row.key.computer, row.sort_start_ms, id.to_owned()));
            }
            request.after = page.next;
            if request.after.is_none() {
                break;
            }
        }
        assert!(request.after.is_none());
        assert!(read_figures_only);
        assert_eq!(
            seen.iter()
                .map(|(computer, time, id)| (computer.as_str(), *time, id.as_str()))
                .collect::<Vec<_>>(),
            expected
        );
    }
}

#[test]
fn fleet_runs_preserves_unrounded_list_value_from_real_valuation() {
    let conn = test_support::conn();
    let history = serde_json::from_value(json!({
        "source":"synthetic", "provider_id":"fixture-provider", "model_id":"fixture-model",
        "fact_prefix":"rate.", "eras":[], "served_by_key":{
            "rate.input":[{"from_ms":0,"until_ms":null,"state":"value","value":{
                "state":"priced","units":500_001,"exponent":9,"currency":"USD","unit_provenance":{"kind":"stated"}
            }}]
        }
    })).unwrap();
    let fetched =
        crate::rate_era::fetched(history, "fixture-provider", "fixture-model", None).unwrap();
    crate::rate_era::publish(&conn, &fetched, 1).unwrap();
    record(&conn, "start", "run", "session", Kind::Started, 5);
    for (name, at, units, run) in [
        ("before", 10, 1, Some("run")),
        ("inside", 30, 2, Some("run")),
        ("ungrouped", 40, 3, None),
    ] {
        call(
            &conn,
            "broca",
            "broca",
            name,
            json!({
                "run_ref":run,"measurements":[{"role":"input","unit":"token","kind":"billed",
                    "source":"fixture","quantity_units":units,"quantity_exponent":0}]
            }),
            at,
        );
    }
    let request = serde_json::from_value(json!({"v":2,"from_ms":20,"to_ms":250})).unwrap();
    let share = part(
        &conn,
        &request,
        Read {
            computer: LOCAL,
            position: None,
            first_revision: None,
            figures_only: false,
            limit: 1,
        },
    );
    let share = serde_json::to_value(share).unwrap();
    let row = &share["rows"][0];
    for usage in [row, &row["models"][0]] {
        assert_eq!(usage["range"]["list_value"]["numerator"], "1000002");
        assert_eq!(usage["whole"]["list_value"]["numerator"], "1500003");
        for figures in [&usage["range"], &usage["whole"]] {
            assert!(figures.get("fee_share").is_none());
            assert!(figures.get("deduced").is_none());
            assert!(figures["list_value"].get("nanos").is_none());
        }
    }
    let totals = &share["totals"];
    assert_eq!(
        totals["earlier_calls"][0]["list_value"]["numerator"],
        "1500003"
    );
    assert!(totals["earlier_calls"][0].get("deduced").is_none());
    assert!(totals.get("unspread_fees").is_none());
    assert!(totals.get("deduced").is_none());
}
