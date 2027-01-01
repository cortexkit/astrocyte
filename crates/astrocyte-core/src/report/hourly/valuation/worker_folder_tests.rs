use super::*;
use crate::report::{SpendRow, WorkerFoldersMode};
use crate::worker_folders::UNKNOWN;
use sha2::{Digest, Sha256};

const REPO: &str = "/example/project";
const NOW: i64 = 4 * DAY_MS;

fn checkout(parent: &str, name: &str) -> String {
    let hash = format!("{:x}", Sha256::digest(parent.as_bytes()));
    format!("/workers/{}/bg_{name}", &hash[..16])
}

fn covered(conn: &mut Connection, id: &str, at: i64, root: &str) {
    let event = serde_json::from_value(json!({
        "producer":"broca", "producer_ref":id, "provider":"provider", "model":"a",
        "account_ref":"account", "project_root":root, "occurred_at_ms":at,
        "charge_basis":"subscription_included",
        "measurements":[{"role":"input", "unit":"token", "kind":"billed",
            "source":"fixture", "quantity_units":1, "quantity_exponent":0}]
    }))
    .unwrap();
    let saved = ingest::record_event(conn, &event, NOW).unwrap();
    let key = conn
        .query_row(
            "SELECT event_key FROM usage_event WHERE event_id=?1",
            [saved.event_id],
            |r| r.get(0),
        )
        .unwrap();
    price(conn, key, "subscription_included", 1);
}

fn fixture() -> (Connection, String, String, String) {
    let mut conn = conn();
    let a = checkout(REPO, "a");
    let b = checkout(REPO, "b");
    let other = checkout("/missing", "c");
    let midnight = 18 * HOUR_MS + HOUR_MS / 2;
    allowance(&conn, "key", "1", "request");
    plan(&conn, PlanLedger::Account, "provider", "account", 0, None);
    rate(&conn, "a", 1_000_000_000);
    for (id, at, root, payer) in [
        ("repository", 2 * HOUR_MS, Some(REPO), None),
        ("a-day-one", midnight - 1, Some(a.as_str()), Some("key")),
        ("b-day-one", midnight - 2, Some(b.as_str()), Some("key")),
        ("a-day-two", midnight, Some(a.as_str()), None),
        ("unknown", midnight + 1, Some(other.as_str()), None),
        ("no-folder", midnight + 2, None, None),
        ("outside", midnight + 3, Some(a.as_str()), None),
    ] {
        paid_call_in_folder(&mut conn, id, Some(at), payer, 1, root);
    }
    covered(&mut conn, "covered-a", midnight + 7, &a);
    covered(&mut conn, "covered-b", midnight + 9, &b);
    covered(
        &mut conn,
        "covered-ordinary",
        midnight + 10,
        "/example/ordinary",
    );
    (conn, a, b, other)
}

fn report(conn: &Connection, query: &ReportRequest) -> SpendReport {
    crate::report::spend_report_in_zone(conn, query, NOW, Tz::UTC).unwrap()
}

fn query(grain: &str, zone: &str, bounded: bool) -> ReportRequest {
    ReportRequest {
        grain: grain.into(),
        grouping: vec!["project".into()],
        timezone: zone.into(),
        from_ms: bounded.then_some(HOUR_MS),
        to_ms: bounded.then_some(3 * DAY_MS),
        ..ReportRequest::default()
    }
}

#[derive(Debug, Default, PartialEq, Eq)]
struct Figures {
    paid: i64,
    metered: i64,
    calls: u64,
    list: i64,
    deduced: i64,
    unpriced: u64,
    checkouts: BTreeSet<String>,
}

impl Figures {
    fn add(&mut self, row: &SpendRow) {
        self.paid += row.total_nanos;
        self.metered += row.metered_nanos;
        self.calls += row.events_total;
        self.list += row.valuation.list_value.nanos;
        self.deduced += row.valuation.deduced.as_ref().map_or(0, |d| d.nanos);
        self.unpriced += row.events_unpriced;
    }
}

fn oracle(conn: &Connection, mut query: ReportRequest, a: &str, b: &str, other: &str) {
    let legacy = report(conn, &query);
    query.worker_folders = Some(WorkerFoldersMode::InRepository);
    let actual = report(conn, &query);
    assert_eq!(json!(actual.totals), json!(legacy.totals));
    assert_eq!(json!(actual.undated), json!(legacy.undated));
    assert_eq!(json!(actual.rate_staleness), json!(legacy.rate_staleness));
    type Key = (i64, i64, Option<String>, Option<String>);
    let mut expected = BTreeMap::<Key, Figures>::new();
    for row in &legacy.rows {
        let project = row.grouping["project"].as_deref();
        let folded = match project {
            Some(p) if p == a || p == b => Some(REPO),
            Some(p) if p == other => Some(UNKNOWN),
            p => p,
        };
        let figures = expected
            .entry((
                row.bucket_start_ms,
                row.bucket_end_ms,
                row.currency.clone(),
                folded.map(str::to_owned),
            ))
            .or_default();
        figures.add(row);
        if project != folded {
            figures.checkouts.insert(project.unwrap().into());
        }
    }
    assert_eq!(
        actual.rows.len(),
        expected.len(),
        "{} {} {:?}",
        query.grain,
        query.timezone,
        query.filters
    );
    for row in &actual.rows {
        let key = (
            row.bucket_start_ms,
            row.bucket_end_ms,
            row.currency.clone(),
            row.grouping["project"].clone(),
        );
        let mut want = expected.remove(&key).expect("unexpected project or period");
        assert_eq!(
            row.worker_checkouts,
            u64::try_from(want.checkouts.len()).unwrap(),
            "{key:?}"
        );
        want.checkouts.clear();
        let mut got = Figures::default();
        got.add(row);
        assert_eq!(got, want, "{key:?}");
    }
}

#[test]
fn worker_folders_fold_live_stored_and_midnight_slices_without_changing_money() {
    let (mut conn, a, b, unknown) = fixture();
    for clean in [false, true] {
        if clean {
            summaries(&mut conn);
            drain(&mut conn);
        }
        for (grain, zone) in [
            ("hour", "UTC"),
            ("day", "Asia/Kolkata"),
            ("week", "Asia/Kolkata"),
            ("month", "Asia/Kolkata"),
            ("range", "Asia/Kolkata"),
        ] {
            for origin in ["cortexkit", "unmanaged"] {
                let mut query = query(grain, zone, true);
                query
                    .filters
                    .insert("origin".into(), vec![Some(origin.into())]);
                oracle(&conn, query.clone(), &a, &b, &unknown);
                query.filters.insert("model".into(), vec![Some("a".into())]);
                oracle(&conn, query, &a, &b, &unknown);
            }
        }
    }
    // Two three-nano calls billed at half price round to two nanos each.
    let result = report(&conn, &query("range", "UTC", true));
    assert_eq!(
        result
            .totals
            .iter()
            .find(|t| t.currency.as_deref() == Some("USD"))
            .unwrap()
            .allowance_credit
            .as_ref()
            .unwrap()
            .nanos,
        2
    );
    assert!(result.rows.iter().any(|r| r
        .valuation
        .deduced
        .as_ref()
        .is_some_and(|d| d.nanos > r.total_nanos)));
}

#[test]
fn worker_folders_pressed_rows_and_exact_checkout_filters_match_in_base_and_hourly_reads() {
    let (mut conn, a, b, _) = fixture();
    for clean in [false, true] {
        if clean {
            summaries(&mut conn);
            drain(&mut conn);
            paid_call_in_folder(
                &mut conn,
                "late-worker",
                Some(3 * DAY_MS + 1),
                None,
                2,
                Some(&a),
            );
        }
        for bounded in [false, true] {
            let mut query = query("range", "Asia/Kolkata", bounded);
            query.worker_folders = Some(WorkerFoldersMode::InRepository);
            let all = report(&conn, &query);
            for expected in &all.rows {
                let project = expected.grouping["project"].clone();
                query
                    .filters
                    .insert("project".into(), vec![project.clone()]);
                let reply = report(&conn, &query);
                assert!(reply
                    .rows
                    .iter()
                    .all(|row| row.grouping["project"] == project));
                let row = reply
                    .rows
                    .iter()
                    .find(|row| row.currency == expected.currency)
                    .unwrap();
                assert_eq!(row.total_nanos, expected.total_nanos);
                assert_eq!(row.valuation.deduced, expected.valuation.deduced);
                assert_eq!(row.events_total, expected.events_total);
                assert_eq!(row.worker_checkouts, expected.worker_checkouts);
            }
            let mut amounts = Vec::new();
            for child in [&a, &b] {
                query
                    .filters
                    .insert("project".into(), vec![Some(child.clone())]);
                let child_report = report(&conn, &query);
                assert!(child_report
                    .rows
                    .iter()
                    .all(|r| r.worker_checkouts == 1
                        && r.grouping["project"].as_deref() == Some(REPO)));
                amounts.push(
                    child_report
                        .rows
                        .iter()
                        .map(|r| r.events_total)
                        .sum::<u64>(),
                );
            }
            assert_eq!(
                amounts,
                [if clean { 4 } else { 3 }, 2],
                "each checkout selects only its own calls"
            );
            query.grouping.clear();
            query
                .filters
                .insert("project".into(), vec![Some(REPO.into())]);
            let filtered = report(&conn, &query);
            assert!(filtered.rows.iter().all(|r| r.worker_checkouts == 0));
            assert!(
                filtered.rows.iter().map(|r| r.events_total).sum::<u64>()
                    > amounts.iter().sum::<u64>()
            );
        }
    }
}

#[test]
fn worker_folders_dictionary_is_read_only_for_an_active_project_request() {
    let (conn, _, _, _) = fixture();
    let mut query = query("day", "UTC", true);
    let capture = |query: &ReportRequest| {
        let (reply, sql, _) =
            super::super::super::perf_tests::captured(&conn, || report(&conn, query));
        let read_dictionary = sql
            .iter()
            .any(|q| q.contains("SELECT value FROM summary_value WHERE value IS NOT NULL"));
        (serde_json::to_vec(&reply).unwrap(), read_dictionary)
    };
    assert!(!capture(&query).1);
    query.worker_folders = Some(WorkerFoldersMode::InRepository);
    assert!(capture(&query).1);
    query.grouping = vec!["provider".into()];
    let (with_mode, read_dictionary) = capture(&query);
    assert!(!read_dictionary);
    query.worker_folders = None;
    assert_eq!(capture(&query), (with_mode, false));
}

#[test]
fn worker_folders_find_an_unsummarized_repository_outside_the_selected_population() {
    let mut conn = conn();
    let a = checkout(REPO, "before-repo-was-known");
    paid_call_in_folder(&mut conn, "worker", Some(2 * HOUR_MS), None, 1, Some(&a));
    summaries(&mut conn);
    drain(&mut conn);
    // The only ordinary call is outside the report's time window and origin.
    paid_call_in_folder(&mut conn, "outside", Some(3 * DAY_MS), None, 1, Some(REPO));
    let mut query = query("day", "UTC", true);
    query.to_ms = Some(DAY_MS);
    query.worker_folders = Some(WorkerFoldersMode::InRepository);
    query
        .filters
        .insert("project".into(), vec![Some(REPO.into())]);
    let found = report(&conn, &query);
    assert_eq!(found.rows.len(), 1);
    assert_eq!(found.rows[0].grouping["project"].as_deref(), Some(REPO));
    assert_eq!(found.rows[0].worker_checkouts, 1);
    assert_eq!(found.rows[0].total_nanos, 3);
}

#[test]
fn worker_folders_find_a_repository_that_only_an_undated_call_names() {
    let mut conn = conn();
    let a = checkout(REPO, "a");
    paid_call_in_folder(&mut conn, "worker", Some(HOUR_MS), None, 1, Some(&a));
    paid_call_in_folder(&mut conn, "undated", None, None, 1, Some(REPO));
    let mut query = query("day", "UTC", true);
    query.worker_folders = Some(WorkerFoldersMode::InRepository);
    let found = report(&conn, &query);
    assert_eq!(found.rows.len(), 1);
    assert_eq!(found.rows[0].grouping["project"].as_deref(), Some(REPO));
}

/// A call that the sign-in paid from bought credit, which a share carries apart
/// from its rows.
fn paid_extra(conn: &mut Connection, id: &str, at: i64, nanos: i64, root: &str) {
    let mut event: ingest::EventRecordRequest = serde_json::from_value(json!({
        "producer":"broca", "producer_ref":id, "provider":"provider", "model":"a",
        "project_root":root, "occurred_at_ms":at, "charge_basis":"metered_api",
        "measurements":[{"role":"input", "unit":"token", "kind":"billed",
            "source":"fixture", "quantity_units":1, "quantity_exponent":0}]
    }))
    .unwrap();
    event.plan_credit = Some(crate::plan_credit::PlanCredit {
        paid_credits: true,
        provider_paid_credits: Some(true),
    });
    let saved = ingest::record_event(conn, &event, NOW).unwrap().event_id;
    conn.execute(
        "UPDATE usage_event SET currency='USD',pricing_generation=1 WHERE event_id=?1",
        [&saved],
    )
    .unwrap();
    conn.execute(
        r#"INSERT INTO priced_charge(event_key,role,unit,pricing_generation,outcome,charge_basis,
            basis_covered,currency,charge_nanos,rate_units,rate_exponent,floor_state,catalog_source,
            resolved_at_ms,catalog_entry,origin,recorded_at_ms)
         SELECT event_key,'input','token',1,'priced','metered_api',0,'USD',?2,1,9,'unknown','fixture',
            occurred_at_ms,'{"credit_billing":{"price_is_estimated":false}}','pricing_pass',recorded_at_ms
         FROM usage_event WHERE event_id=?1"#,
        params![saved, nanos],
    )
    .unwrap();
}

/// What another computer needs besides the row's figures: the weights that the
/// plan fees are divided by, and the credit that was bought.
#[test]
fn worker_folders_keep_the_fee_weights_and_paid_extras_of_a_share() {
    type Row = (i128, BTreeMap<String, i128>, [i64; 2]);
    let (mut conn, a, b, other) = fixture();
    for (id, at, nanos, root) in [
        ("extra-a", 2 * HOUR_MS, 11, &a),
        ("extra-b", 2 * HOUR_MS + 1, 17, &b),
        ("extra-other", 2 * HOUR_MS + 2, 29, &other),
    ] {
        paid_extra(&mut conn, id, at, nanos, root);
    }
    let billing = crate::report::allowances::Billing::in_zone(Tz::UTC);
    let number = |value: &serde_json::Value| value.as_str().unwrap().parse::<i128>().unwrap();
    for clean in [false, true] {
        if clean {
            summaries(&mut conn);
            drain(&mut conn);
        }
        for grain in ["day", "range"] {
            let mut query = query(grain, "UTC", true);
            let mut sums = |mode, fold: bool| {
                query.worker_folders = mode;
                let part = crate::report::fleet::read_billed_part(&conn, &query, NOW, &billing);
                let part = json!(part.unwrap());
                let mut merged = 0;
                let mut sums = BTreeMap::<(i64, Option<String>, Option<String>), Row>::new();
                for (index, row) in part["rows"].as_array().unwrap().iter().enumerate() {
                    let project = row["project"].as_str().map(|path| match path {
                        path if fold && (path == a || path == b) => REPO,
                        path if fold && path == other => UNKNOWN,
                        path => path,
                    });
                    let key = (
                        row["bucket_start_ms"].as_i64().unwrap(),
                        row["currency"].as_str().map(str::to_owned),
                        project.map(str::to_owned),
                    );
                    merged += usize::from(sums.contains_key(&key));
                    let sum = sums.entry(key).or_default();
                    sum.0 += number(&row["list_value"]["numerator"]);
                    for weight in row["weights"].as_array().unwrap() {
                        let member = format!("{} {}", weight["day_start_ms"], weight["key"]);
                        *sum.1.entry(member).or_default() += number(&weight["numerator"]);
                    }
                    for extra in part["paid_extras"]["rows"].as_array().unwrap() {
                        if extra[0] == index {
                            sum.2[0] += extra[1]["nanos"].as_i64().unwrap();
                            sum.2[1] += extra[1]["calls"].as_i64().unwrap();
                        }
                    }
                }
                (sums, merged)
            };
            let (want, merged) = sums(None, true);
            assert!(merged > 0);
            let (got, left) = sums(Some(WorkerFoldersMode::InRepository), false);
            assert_eq!(left, 0, "a folder has two rows");
            assert_eq!(got, want, "{grain} {clean}");
            assert!(got.values().any(|row| row.1.values().any(|n| *n > 0)));
            let extras = |project: &str| {
                let rows = got
                    .iter()
                    .filter(|(key, _)| key.2.as_deref() == Some(project));
                rows.fold([0; 2], |sum, (_, row)| {
                    [sum[0] + row.2[0], sum[1] + row.2[1]]
                })
            };
            assert_eq!([extras(REPO), extras(UNKNOWN)], [[28, 2], [29, 1]]);
        }
    }
}

#[test]
#[ignore = "synthetic month size and elapsed-time measurement"]
fn worker_folders_measure_synthetic_month() {
    use std::time::Instant;
    let mut conn = conn();
    let repos: Vec<_> = (0..40)
        .map(|i| format!("/example/repos/repository-{i:02}"))
        .collect();
    let paths: Vec<_> = (0..17_000)
        .map(|i| checkout(&repos[i % repos.len()], &format!("worker-{i:05}")))
        .collect();
    for (i, path) in paths.iter().enumerate() {
        let day = i64::try_from(i % 31).unwrap();
        paid_call_in_folder(
            &mut conn,
            &format!("checkout-{i}"),
            Some(day * DAY_MS + 1),
            None,
            1,
            Some(path),
        );
        if i < 2_000 {
            let day = (day + 1) % 31;
            paid_call_in_folder(
                &mut conn,
                &format!("repeat-{i}"),
                Some(day * DAY_MS + 1),
                None,
                1,
                Some(path),
            );
        }
    }
    for i in 0..1_000 {
        paid_call_in_folder(
            &mut conn,
            &format!("ordinary-{i}"),
            Some((i % 31) * DAY_MS + 1),
            None,
            1,
            Some(&format!("/example/ordinary/folder-{i:04}")),
        );
    }
    rate(&conn, "a", 1_000_000_000);
    summaries(&mut conn);
    drain(&mut conn);
    for repo in repos {
        hourly::intern_summary_value(&conn, &repo).unwrap();
    }
    let known: i64 = conn
        .query_row("SELECT COUNT(value) FROM summary_value", [], |r| r.get(0))
        .unwrap();
    for i in known..49_000 {
        hourly::intern_summary_value(&conn, &format!("other-known-value-{i}")).unwrap();
    }
    let mut query = query("range", "UTC", true);
    query.from_ms = Some(0);
    query.to_ms = Some(31 * DAY_MS);
    let now = 32 * DAY_MS;
    let billing = crate::report::allowances::Billing::in_zone(Tz::UTC);
    for enabled in [false, true] {
        query.worker_folders = enabled.then_some(WorkerFoldersMode::InRepository);
        let started = Instant::now();
        let local = crate::report::spend_report_in_zone(&conn, &query, now, Tz::UTC).unwrap();
        let local_ms = started.elapsed().as_millis();
        let started = Instant::now();
        let share = crate::report::fleet::read_billed_part(&conn, &query, now, &billing).unwrap();
        let share_ms = started.elapsed().as_millis();
        let local_bytes = serde_json::to_vec(&json!({"result":local})).unwrap().len();
        let share_bytes = serde_json::to_vec(&json!({"result":share})).unwrap().len();
        println!("worker_folders={enabled} rows={} local {local_ms} ms {local_bytes} bytes share {share_ms} ms {share_bytes} bytes",
            local.rows.len());
        assert_eq!(local.rows.len(), if enabled { 1_040 } else { 18_000 });
        assert_eq!(local.totals[0].events_total, 20_000);
    }
    for i in 49_000..50_000 {
        hourly::intern_summary_value(&conn, &format!("other-known-value-{i}")).unwrap();
    }
    let started = Instant::now();
    let folders = crate::report::worker_folders::load(&conn).unwrap();
    println!(
        "50,000 known values: {} ms including SQLite read, hashing and indexing",
        started.elapsed().as_millis()
    );
    assert!(matches!(
        folders.classify(&paths[0]),
        crate::worker_folders::Folder::Checkout("/example/repos/repository-00")
    ));
}
