use super::*;

pub(super) const PROVIDER: &str = "provider";

/// Bits from the middle of the generator's state. Its lowest bits repeat too
/// quickly to choose several properties of one call independently.
fn below(random: &mut Random, limit: i64) -> i64 {
    i64::try_from(random.next() >> 33).unwrap() % limit
}

fn choose<T: Copy>(random: &mut Random, values: &[T]) -> T {
    let index = below(random, i64::try_from(values.len()).unwrap());
    values[usize::try_from(index).unwrap()]
}

pub(super) struct Call<'a> {
    pub(super) provider: Option<&'a str>,
    pub(super) model: &'a str,
    pub(super) account: Option<&'a str>,
    pub(super) auth_selection: Option<&'a str>,
    pub(super) resolved_credential: Option<&'a str>,
    pub(super) at: Option<i64>,
    pub(super) basis: ChargeBasis,
    pub(super) quantity: Option<(i64, i32)>,
}

impl Default for Call<'_> {
    fn default() -> Self {
        Self {
            provider: Some(PROVIDER),
            model: "model",
            account: None,
            auth_selection: None,
            resolved_credential: None,
            at: None,
            basis: ChargeBasis::SubscriptionIncluded,
            quantity: Some((12, 0)),
        }
    }
}

pub(super) fn add_call(conn: &mut Connection, id: &str, call: &Call<'_>) -> String {
    let mut request: ingest::EventRecordRequest = serde_json::from_value(serde_json::json!({
        "producer":"fixture","producer_ref":id,"provider":call.provider,"model":call.model,
        "account_ref":call.account,"auth_selection":call.auth_selection,
        "occurred_at_ms":call.at,"charge_basis":call.basis.as_str(),
        "measurements":[
            {"role":"input","unit":"token","kind":"billed","source":"fixture",
             "quantity_units":call.quantity.map(|(units, _)| units),
             "quantity_exponent":call.quantity.map(|(_, exponent)| exponent)},
            {"role":"output","unit":"token","kind":"billed","source":"fixture",
             "quantity_units":3,"quantity_exponent":0}
        ]
    }))
    .unwrap();
    request.resolved_credential = call.resolved_credential.map(str::to_owned);
    ingest::record_event(conn, &request, 1).unwrap().event_id
}

/// Plans of one key, one after another, with starts and ends at any
/// millisecond. The last one may still be open.
fn add_random_plans(
    conn: &Connection,
    random: &mut Random,
    ledger: PlanLedger,
    key: &str,
    operators: &[Option<&str>],
    base: i64,
) {
    let mut start = base + below(random, 8 * HOUR_MS);
    for index in 0..below(random, 4) {
        let end = if below(random, 3) == 0 {
            None
        } else {
            let length = choose(random, &[2 * HOUR_MS, 24 * HOUR_MS, 45 * 24 * HOUR_MS]);
            Some(start + 1 + below(random, length))
        };
        let (table, column) = (ledger.table(), ledger.key_column());
        conn.execute(
            &format!(
                "INSERT INTO {table}({column},provider,plan_name,recurring_cost_minor,currency,
                     amount_exponent,period,effective_from_ms,effective_to_ms,operator)
                 VALUES(?1,?2,'plan',?3,'USD',2,?4,?5,?6,?7)"
            ),
            params![
                key,
                PROVIDER,
                100 * (index + 1),
                choose(random, &["month", "month", "year"]),
                start,
                end,
                choose(random, operators)
            ],
        )
        .unwrap();
        let Some(end) = end else { return };
        start = end + choose(random, &[0, 0, HOUR_MS / 3, 5 * 24 * HOUR_MS]);
    }
}

pub(super) fn link_login(conn: &Connection, credential: &str, account: &str, person: Option<&str>) {
    conn.execute(
        "INSERT INTO vault_plan_history(credential_id,provider,account_id,person_id,source,
             effective_from_ms,observed_at_ms)
         VALUES(?1,?2,?3,?4,'vault',0,0)",
        params![credential, PROVIDER, account, person],
    )
    .unwrap();
}

pub(super) fn split_logins(conn: &Connection) -> SplitLogins {
    let accounts = load_subscriptions(conn, PlanLedger::Account).unwrap();
    let credentials = load_subscriptions(conn, PlanLedger::Credential).unwrap();
    let plans = SubscriptionMatches::new(conn, &accounts, &credentials).unwrap();
    subscription_frame(conn, &plans)
        .unwrap()
        .map(|(_, split)| split)
        .unwrap_or_default()
}

/// The summary report itself. `subscription_report` would hide a refusal or an
/// error of the summary path behind the full ledger read.
pub(super) fn assert_matches_ledger(conn: &Connection, context: &str) -> Option<u64> {
    SUBSCRIPTION_LEDGER_EVENTS.set(0);
    let served = subscription(conn, &SubscriptionReportRequest {}).unwrap()?;
    let read = SUBSCRIPTION_LEDGER_EVENTS.get();
    let ledger = subscription_report_base(conn, &SubscriptionReportRequest {}, None).unwrap();
    assert_eq!(
        serde_json::to_string_pretty(&served).unwrap(),
        serde_json::to_string_pretty(&ledger).unwrap(),
        "{context}"
    );
    Some(read)
}

/// Fails if the report reads an account's calls because the payer is unknown,
/// although all of them name one.
fn assert_no_read_for_a_missing_payer(conn: &Connection) {
    let accounts = load_subscriptions(conn, PlanLedger::Account).unwrap();
    let credentials = load_subscriptions(conn, PlanLedger::Credential).unwrap();
    let plans = SubscriptionMatches::new(conn, &accounts, &credentials).unwrap();
    for (hour, logins) in split_logins(conn) {
        for login in logins {
            let (Some(provider), Some(account), None) = login else {
                continue;
            };
            let unnamed: bool = conn
                .query_row(
                    &format!(
                        "SELECT EXISTS(SELECT 1 FROM usage_event WHERE provider=?1 AND account_ref=?2
                             AND charge_basis='subscription_included' AND resolved_credential IS NULL
                             AND auth_selection IS NULL AND {})",
                        hour.filter()
                    ),
                    [&provider, &account],
                    |row| row.get(0),
                )
                .unwrap();
            let span = interval(hour).unwrap();
            assert!(
                unnamed || !plans.summary_needs_payer(&provider, &account, span),
                "{hour:?} {provider} {account}"
            );
        }
    }
}

#[test]
fn split_logins_match_the_full_ledger_over_random_plans_and_calls() {
    const SEEDS: u64 = 8;
    let mut hours_with_both = 0;
    let mut undated_with_split = 0;
    let mut reports_with_dirty_hours = 0;
    let mut merged_payers = 0;
    let mut reads_without_payers = 0;
    let mut queued_hours = 0;
    for seed in 1..=SEEDS {
        let mut conn = conn();
        let mut random = Random(seed.wrapping_mul(0x9e37_79b9_7f4a_7c15));
        let random = &mut random;
        // Periods that start on the 31st end on different days each month.
        let anchor = Utc.with_ymd_and_hms(2026, 1, 31, 0, 0, 0).single().unwrap();
        let base = anchor.timestamp_millis();
        for account in ["account", "other-account", "person"] {
            let operators = [None, None, Some("import")];
            add_random_plans(
                &conn,
                random,
                PlanLedger::Account,
                account,
                &operators,
                base,
            );
        }
        for credential in ["payer-a", "payer-b", "payer-c", "api-key"] {
            let operators = [Some("vault"), Some("vault"), None];
            add_random_plans(
                &conn,
                random,
                PlanLedger::Credential,
                credential,
                &operators,
                base,
            );
        }
        // Two logins of one account, and one whose person ID is an alias.
        link_login(&conn, "payer-a", "account", None);
        link_login(&conn, "payer-b", "account", None);
        link_login(&conn, "payer-c", "person:seat", Some("person"));
        // People whose calls move from their own ID to a combined one halfway,
        // with hand plans on either and vault plans that were closed at once.
        let moved_at = add_subscription_period(anchor, SubscriptionPeriod::Month, 2)
            .unwrap()
            .timestamp_millis();
        let movers = [
            ("ann", "ann:org", "login-ann"),
            ("bob", "bob:org", "login-bob"),
        ];
        for (person, account, payer) in movers {
            for key in [person, account] {
                add_random_plans(&conn, random, PlanLedger::Account, key, &[None], base);
            }
            link_login(&conn, payer, person, None);
            link_login(&conn, payer, account, Some(person));
            conn.execute(
                "INSERT INTO credential_subscription(credential_ref,provider,plan_name,
                     recurring_cost_minor,currency,amount_exponent,period,effective_from_ms,
                     effective_to_ms,operator)
                 VALUES(?1,?2,'plan',100,'USD',2,'month',?3,?3+1,'vault')",
                params![payer, PROVIDER, moved_at + below(random, 9 * HOUR_MS)],
            )
            .unwrap();
        }
        for index in 0..500 {
            let month = u32::try_from(below(random, 4)).unwrap();
            let day = add_subscription_period(anchor, SubscriptionPeriod::Month, month)
                .unwrap()
                .timestamp_millis();
            let mut call = Call {
                provider: choose(
                    random,
                    &[Some(PROVIDER), Some(PROVIDER), Some("other-provider"), None],
                ),
                model: choose(random, &["model", "other-model"]),
                account: choose(
                    random,
                    &[
                        None,
                        Some(""),
                        Some("account"),
                        Some("account"),
                        Some("other-account"),
                        Some("person"),
                        Some("person:seat"),
                    ],
                ),
                auth_selection: choose(random, &[None, Some(""), Some("api-key"), Some("payer-b")]),
                resolved_credential: choose(
                    random,
                    &[
                        None,
                        Some(""),
                        Some("payer-a"),
                        Some("payer-b"),
                        Some("payer-c"),
                        Some("uncovered"),
                    ],
                ),
                at: (below(random, 25) != 0).then(|| day + below(random, 9 * HOUR_MS)),
                basis: choose(
                    random,
                    &[
                        ChargeBasis::SubscriptionIncluded,
                        ChargeBasis::SubscriptionIncluded,
                        ChargeBasis::SubscriptionIncluded,
                        ChargeBasis::MeteredApi,
                    ],
                ),
                quantity: choose(
                    random,
                    &[Some((12, 0)), Some((123, -1)), Some((7, -2)), None],
                ),
            };
            if below(random, 3) == 0 {
                let (person, account, payer) = choose(random, &movers);
                let moved = call.at.is_some_and(|at| at >= moved_at);
                call.provider = Some(PROVIDER);
                call.account = Some(if moved { account } else { person });
                call.resolved_credential = Some(payer);
            }
            let id = add_call(&mut conn, &format!("{seed}-{index}"), &call);
            // A call no pricing pass has examined is incomplete.
            if below(random, 10) != 0 {
                reprice(&mut conn, &id);
            }
        }
        catch_up(&mut conn);

        let read = assert_matches_ledger(&conn, &format!("seed {seed}, all hours clean")).unwrap();
        let split = split_logins(&conn);
        let mut in_split_hours = 0;
        for hour in split.keys() {
            in_split_hours += conn
                .query_row(
                    &format!(
                        "SELECT COUNT(*) FROM usage_event
                         WHERE charge_basis='subscription_included' AND {}",
                        hour.filter()
                    ),
                    [],
                    |row| read_sql_integer::<u64>(row, 0),
                )
                .unwrap();
        }
        assert!(read <= in_split_hours);
        hours_with_both += u64::from(0 < read && read < in_split_hours);
        undated_with_split += u64::from(
            !split.is_empty()
                && conn
                    .query_row(
                        "SELECT EXISTS(SELECT 1 FROM usage_event WHERE occurred_at_ms IS NULL)",
                        [],
                        |row| row.get(0),
                    )
                    .unwrap(),
        );

        // Every other hour as it was built before account cells named their
        // payer: the same cells, merged over the payers.
        let stored_hours = |conn: &Connection| -> Vec<(Hour, Data)> {
            let hours = conn
                .prepare("SELECT kind,hour_number FROM summary_hour ORDER BY 1,2")
                .unwrap()
                .query_map([], |row| {
                    Ok(Hour {
                        kind: row.get(0)?,
                        number: row.get(1)?,
                    })
                })
                .unwrap()
                .collect::<rusqlite::Result<Vec<_>>>()
                .unwrap();
            hours
                .into_iter()
                .map(|hour| (hour, stored(conn, hour).unwrap()))
                .collect()
        };
        let named = stored_hours(&conn);
        payer_tests::build_without_account_payers(&conn, "hour_number%2=0");
        for ((hour, named), (_, built)) in named.into_iter().zip(stored_hours(&conn)) {
            if hour.number % 2 == 0 {
                merged_payers += named.cells.len() - built.cells.len();
                assert_eq!(built, named.without_account_payers().unwrap(), "{hour:?}");
            } else {
                assert_eq!(built, named, "{hour:?}");
            }
        }
        let mixed = assert_matches_ledger(&conn, &format!("seed {seed}, half without payers"));
        reads_without_payers += u64::from(mixed.unwrap() > read);

        // One audit pass finds every hour whose calls a payer would have spared.
        let (queued, mismatches) = payer_tests::audit(&conn, || ());
        assert_eq!(mismatches, 0);
        assert!(queued.iter().all(|hour| hour % 2 == 0));
        queued_hours += queued.len();
        catch_up(&mut conn);
        let audited = assert_matches_ledger(&conn, &format!("seed {seed}, audited")).unwrap();
        assert!(audited <= mixed.unwrap());
        assert_no_read_for_a_missing_payer(&conn);
        let again = payer_tests::audit(&conn, || ());
        assert_eq!(again, (BTreeSet::new(), 0));

        // An hour that is both dirty and split must be read once, as a whole.
        conn.execute(
            "INSERT OR IGNORE INTO summary_dirty_hour
             SELECT kind,hour_number FROM summary_hour WHERE hour_number%3=0",
            [],
        )
        .unwrap();
        reports_with_dirty_hours += u64::from(
            assert_matches_ledger(&conn, &format!("seed {seed}, a third of the hours dirty"))
                .is_some(),
        );
    }
    // Without these the comparison could pass by never splitting an hour.
    assert_eq!(hours_with_both, SEEDS);
    assert_eq!(undated_with_split, SEEDS);
    assert!(reports_with_dirty_hours > 0);
    assert!(merged_payers > 0);
    assert_eq!(reads_without_payers, SEEDS);
    assert!(queued_hours > 0);
}

#[test]
fn a_boundary_hour_reads_only_the_calls_of_the_login_it_splits() {
    let mut conn = conn();
    let boundary = 5 * HOUR_MS + HOUR_MS / 2;
    declare(&mut conn, boundary);
    conn.execute(
        "INSERT INTO account_subscription(account_ref,provider,plan_name,recurring_cost_minor,
             currency,amount_exponent,period,effective_from_ms)
         VALUES('other-account',?1,'plan',100,'USD',2,'month',0)",
        [PROVIDER],
    )
    .unwrap();
    let at = |minute: i64| Some(5 * HOUR_MS + minute * 60_000);
    let split = |at, model, quantity| Call {
        model,
        account: Some("account"),
        at,
        quantity,
        ..Call::default()
    };
    let mut calls = vec![
        split(at(10), "model", Some((12, 0))),
        split(at(50), "model", Some((12, 0))),
        // In a cell of its own, with no complete call to split. It belongs to
        // the split login all the same and must be counted once.
        split(at(20), "other-model", None),
        // A login of the split account, but billed per call.
        Call {
            basis: ChargeBasis::MeteredApi,
            ..split(at(40), "model", Some((12, 0)))
        },
        // The split login in another hour.
        split(Some(8 * HOUR_MS), "model", Some((12, 0))),
    ];
    // Enough calls elsewhere that a report which read the whole boundary hour
    // would still use the summary, and be caught by the count below.
    for second in 0..30 {
        calls.push(Call {
            account: Some("other-account"),
            at: Some(8 * HOUR_MS + second * 1_000),
            ..Call::default()
        });
    }
    for minute in 0..20 {
        calls.push(Call {
            account: Some("other-account"),
            at: at(minute),
            ..Call::default()
        });
        calls.push(Call {
            resolved_credential: Some("account"),
            at: at(minute),
            ..Call::default()
        });
        calls.push(Call {
            provider: Some("other-provider"),
            account: Some("account"),
            at: at(minute),
            ..Call::default()
        });
    }
    for (index, call) in calls.iter().enumerate() {
        let id = add_call(&mut conn, &format!("call-{index}"), call);
        reprice(&mut conn, &id);
    }
    catch_up(&mut conn);

    assert_eq!(assert_matches_ledger(&conn, "one split login"), Some(3));
    assert_eq!(
        split_logins(&conn),
        SplitLogins::from([(
            Hour { kind: 0, number: 5 },
            BTreeSet::from([(Some(PROVIDER.into()), Some("account".into()), None)])
        )])
    );
    let report = subscription_report(&conn, &SubscriptionReportRequest {}).unwrap();
    assert_eq!(report.coverage.events_total, 94);
    let covered = |account: &str| {
        let row = report.rows.iter().find(|row| row.account_ref == account);
        row.unwrap().covered_events
    };
    assert_eq!(covered("account"), 2);
    assert_eq!(covered("other-account"), 50);
}

/// A quantity that no covered call stated is missing in the report, not zero.
#[test]
fn plans_report_leaves_out_a_role_whose_quantity_is_unknown() {
    let mut conn = conn();
    conn.execute(
        "INSERT INTO account_subscription(account_ref,provider,plan_name,recurring_cost_minor,
             currency,amount_exponent,period,effective_from_ms)
         VALUES('account',?1,'plan',1999,'USD',2,'month',0)",
        [PROVIDER],
    )
    .unwrap();
    let call = Call {
        account: Some("account"),
        at: Some(HOUR_MS),
        quantity: None,
        ..Call::default()
    };
    let id = add_call(&mut conn, "unknown-input", &call);
    reprice(&mut conn, &id);
    catch_up(&mut conn);
    let tx = conn.unchecked_transaction().unwrap();
    let served = subscription(&tx, &SubscriptionReportRequest {})
        .unwrap()
        .unwrap();
    assert_eq!(served.rows[0].covered_events, 1);
    let served = serde_json::to_value(served).unwrap();
    let ledger = subscription_report_base(&tx, &SubscriptionReportRequest {}, None).unwrap();
    assert_eq!(served, serde_json::to_value(ledger).unwrap());
    let row = served["rows"][0].to_string();
    assert!(row.contains("output") && !row.contains("input"), "{row}");
}

#[test]
fn plans_report_statement_count_does_not_grow_with_attributed_cells() {
    let read = |hours| {
        let mut conn = conn();
        conn.execute(
            "INSERT INTO account_subscription(account_ref,provider,plan_name,recurring_cost_minor,
                 currency,amount_exponent,period,effective_from_ms)
             VALUES('account',?1,'plan',1999,'USD',2,'month',0)",
            [PROVIDER],
        )
        .unwrap();
        link_login(&conn, "credential", "account", None);
        for hour in 1..=hours {
            for model in ["one", "two"] {
                let id = add_call(
                    &mut conn,
                    &format!("{hour}-{model}"),
                    &Call {
                        model,
                        account: Some("account"),
                        resolved_credential: Some("credential"),
                        at: Some(hour * HOUR_MS),
                        quantity: Some((12 + hour, -1)),
                        ..Call::default()
                    },
                );
                reprice(&mut conn, &id);
            }
        }
        catch_up(&mut conn);
        let tx = conn.unchecked_transaction().unwrap();
        let (served, statements, _) = valuation::capture_report_sql(&tx, || {
            subscription(&tx, &SubscriptionReportRequest {})
                .unwrap()
                .unwrap()
        });
        assert_eq!(
            served.rows[0].covered_events,
            u64::try_from(hours * 2).unwrap()
        );
        let legacy = subscription_report_base(&tx, &SubscriptionReportRequest {}, None).unwrap();
        assert_eq!(
            serde_json::to_value(served).unwrap(),
            serde_json::to_value(legacy).unwrap()
        );
        let mut kinds = BTreeMap::new();
        for sql in &statements {
            let kind = sql.split_once("FROM ").map_or(sql.as_str(), |(_, from)| {
                from.split_whitespace().next().unwrap_or(from)
            });
            *kinds.entry(kind).or_insert(0_u32) += 1;
        }
        eprintln!("{hours} hours, {} statements: {kinds:?}", statements.len());
        (
            statements.len(),
            statements
                .iter()
                .filter(|sql| sql.contains("FROM summary_quantity"))
                .count(),
        )
    };
    let small = read(2);
    let large = read(96);
    assert_eq!(
        large, small,
        "(total statements, covered quantity statements)"
    );
}

/// The statement runs once for each boundary hour. Starting from anything wider
/// than the hour would read a login's or the ledger's whole history each time.
#[test]
fn split_login_calls_seek_their_hour_in_the_time_index() {
    let conn = conn();
    for logins in [1, 2, 40] {
        let sql = split_login_events_sql(logins);
        let plan: Vec<String> = conn
            .prepare(&format!("EXPLAIN QUERY PLAN {sql}"))
            .unwrap()
            .query_map(
                rusqlite::params_from_iter(vec![rusqlite::types::Null; 2 + 3 * logins]),
                |row| row.get(3),
            )
            .unwrap()
            .collect::<rusqlite::Result<_>>()
            .unwrap();
        assert!(
            plan.iter().any(|line| line
                == "SEARCH e USING INDEX usage_event_summary_time (occurred_at_ms>? AND occurred_at_ms<?)"),
            "{plan:#?}"
        );
        assert!(
            !["SCAN e", "SCAN m", "SCAN head"]
                .iter()
                .any(|scan| plan.iter().any(|line| line.starts_with(scan))),
            "{plan:#?}"
        );
    }
}
