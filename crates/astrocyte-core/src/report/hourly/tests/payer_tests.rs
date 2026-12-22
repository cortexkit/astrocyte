//! Summary cells name the login that paid for an account's plan-covered calls,
//! and hours built before they did stay correct.
use super::split_login_tests::{
    add_call, assert_matches_ledger, link_login, split_logins, Call, PROVIDER,
};
use super::*;

/// Rebuilds the hours `hours` selects into the cells they had before account
/// cells named their payer.
///
/// It must not use the reducer's own merge, which these cells are compared with.
/// Instead one login pays for every account call while the hours are reduced, so
/// no cell can be split by its payer, and the payer is then taken out.
pub(in crate::report::hourly) fn build_without_account_payers(conn: &Connection, hours: &str) {
    let (guard, audit_due): (String, i64) = conn
        .query_row(
            "SELECT sql,(SELECT next_due_ms FROM summary_audit_state)
             FROM sqlite_schema WHERE name='usage_event_update_guard'",
            [],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .unwrap();
    conn.execute_batch(&format!(
        "UPDATE summary_audit_state SET next_due_ms=9223372036854775807;
         DROP TRIGGER usage_event_update_guard;
         CREATE TEMP TABLE real_payer AS
             SELECT event_key,resolved_credential FROM usage_event;
         UPDATE usage_event SET resolved_credential='only payer'
             WHERE account_ref IS NOT NULL AND charge_basis='subscription_included';
         INSERT OR IGNORE INTO summary_dirty_hour
             SELECT kind,hour_number FROM summary_hour WHERE {hours};"
    ))
    .unwrap();
    catch_up_with_shared_connection(conn);
    conn.execute_batch(&format!(
        "UPDATE summary_cell SET paying_credential=0 WHERE account<>0 AND {hours}
             AND charge_basis=(SELECT value_id FROM summary_value WHERE value='subscription_included');
         UPDATE usage_event SET resolved_credential=
             (SELECT resolved_credential FROM temp.real_payer p WHERE p.event_key=usage_event.event_key);
         DROP TABLE temp.real_payer;
         UPDATE summary_audit_state SET next_due_ms={audit_due};
         {guard};"
    ))
    .unwrap();
}

fn vault_plan(conn: &Connection, (provider, credential): (&str, &str), from: i64, to: Option<i64>) {
    credential_plan(conn, provider, credential, (from, to), Some("vault"));
}

fn credential_plan(
    conn: &Connection,
    provider: &str,
    credential: &str,
    (from, to): (i64, Option<i64>),
    operator: Option<&str>,
) {
    conn.execute(
        "INSERT INTO credential_subscription(credential_ref,provider,plan_name,recurring_cost_minor,
             currency,amount_exponent,period,effective_from_ms,effective_to_ms,operator)
         VALUES(?1,?2,'plan',100,'USD',2,'month',?3,?4,?5)",
        params![credential, provider, from, to, operator],
    )
    .unwrap();
}

/// Records and prices calls under generated ids.
struct Calls(usize);
impl Calls {
    fn add(&mut self, conn: &mut Connection, call: &Call<'_>) {
        self.0 += 1;
        let id = add_call(conn, &format!("call-{}", self.0), call);
        reprice(conn, &id);
    }
}

fn paid<'a>(account: &'a str, payer: &'a str, at: i64) -> Call<'a> {
    Call {
        account: Some(account),
        resolved_credential: Some(payer),
        at: Some(at),
        ..Call::default()
    }
}

fn hours(conn: &Connection, sql: &str) -> BTreeSet<i64> {
    conn.prepare(sql)
        .unwrap()
        .query_map([], |row| row.get(0))
        .unwrap()
        .collect::<rusqlite::Result<_>>()
        .unwrap()
}

const DIRTY: &str = "SELECT hour_number FROM summary_dirty_hour";
/// Hours holding an account's plan-covered cell that names its payer.
const NAMED: &str = "SELECT DISTINCT hour_number FROM summary_cell
    WHERE account<>0 AND paying_credential<>0
      AND charge_basis=(SELECT value_id FROM summary_value WHERE value='subscription_included')";

/// The state of everything built from the same calls as the summary.
fn other_builds(conn: &Connection) -> Vec<String> {
    [
        "SELECT json_array(kind,hour_number,revision,built_revision,format_version,events_total) FROM summary_hour",
        "SELECT json_array(kind,hour_number,revision,state) FROM valuation_hour",
        "SELECT json_array(kind,hour_number,revision,summary_revision,valuation_revision) FROM attribution_hour",
        "SELECT json_array(kind,hour_number,revision,built_revision) FROM summary_atom_hour",
    ]
    .into_iter()
    .flat_map(|sql| {
        conn.prepare(sql)
            .unwrap()
            .query_map([], |row| row.get(0))
            .unwrap()
            .collect::<rusqlite::Result<Vec<String>>>()
            .unwrap()
    })
    .collect()
}

#[test]
fn overlapping_logins_read_only_their_boundary_hours_from_the_ledger() {
    let mut conn = conn();
    let end = 30 * HOUR_MS + HOUR_MS / 2;
    vault_plan(&conn, (PROVIDER, "payer-a"), 0, None);
    vault_plan(&conn, (PROVIDER, "payer-b"), HOUR_MS, Some(end));
    link_login(&conn, "payer-a", "account-a", None);
    // This login's calls carry an account ID its history doesn't state, as when
    // a provider changes the form of its account IDs.
    link_login(&conn, "payer-b", "former-account-b", None);
    let mut calls = Calls(0);
    for hour in 0..48 {
        calls.add(&mut conn, &paid("account-a", "payer-a", hour * HOUR_MS));
        calls.add(&mut conn, &paid("account-b", "payer-b", hour * HOUR_MS + 1));
    }
    calls.add(&mut conn, &paid("account-b", "payer-b", end));
    catch_up(&mut conn);

    assert_eq!(assert_matches_ledger(&conn, "named payers"), Some(2));
    let login = |account: &str, payer: &str| {
        (
            Some(PROVIDER.into()),
            Some(account.into()),
            Some(payer.into()),
        )
    };
    assert_eq!(
        split_logins(&conn),
        SplitLogins::from([(
            Hour {
                kind: 0,
                number: 30
            },
            BTreeSet::from([login("account-b", "payer-b")])
        )])
    );

    // Without payers, every call of the 30 hours in which both plans are in
    // force has to be read.
    build_without_account_payers(&conn, "1");
    assert_eq!(assert_matches_ledger(&conn, "unnamed payers"), Some(61));
}

#[test]
fn two_payers_of_one_account_get_a_cell_and_a_plan_each() {
    let mut conn = conn();
    let end = 7 * HOUR_MS + HOUR_MS / 2;
    vault_plan(&conn, (PROVIDER, "payer-a"), 0, None);
    vault_plan(&conn, (PROVIDER, "payer-b"), 0, Some(end));
    link_login(&conn, "payer-a", "shared", None);
    let mut calls = Calls(0);
    for hour in [5, 7, 9] {
        for minute in [1, 2, 3] {
            let at = hour * HOUR_MS + minute * 60_000;
            calls.add(&mut conn, &paid("shared", "payer-a", at));
        }
        for minute in [4, 50] {
            let at = hour * HOUR_MS + minute * 60_000;
            calls.add(&mut conn, &paid("shared", "payer-b", at));
        }
    }
    catch_up(&mut conn);

    let cells = |conn: &Connection, hour: i64| -> Vec<(Option<String>, i64)> {
        conn.prepare(
            "SELECT v.value,json_extract(c.payload,'$.events') FROM summary_cell c
             JOIN summary_value v ON v.value_id=c.paying_credential
             WHERE c.hour_number=?1 ORDER BY v.value",
        )
        .unwrap()
        .query_map([hour], |row| Ok((row.get(0)?, row.get(1)?)))
        .unwrap()
        .collect::<rusqlite::Result<_>>()
        .unwrap()
    };
    let (a, b) = (Some("payer-a".to_owned()), Some("payer-b".to_owned()));
    assert_eq!(cells(&conn, 5), [(a.clone(), 3), (b.clone(), 2)]);
    // Only the calls of the login whose plan ends in hour 7 are read there.
    assert_eq!(assert_matches_ledger(&conn, "two payers"), Some(2));
    let report = subscription_report(&conn, &SubscriptionReportRequest {}).unwrap();
    assert_eq!(report.rows.len(), 1);
    assert_eq!(report.rows[0].account_ref, "shared");
    // Nine calls the first login paid for, and three of the second one's from
    // after its own plan ended, which fall to the plan of the account's owner.
    assert_eq!(report.rows[0].covered_events, 12);
    assert_eq!(report.credential_rows.len(), 1);
    assert_eq!(report.credential_rows[0].credential_ref, "payer-b");
    assert_eq!(report.credential_rows[0].covered_events, 3);

    // A call that names no payer could still belong to several plans, so its
    // whole account is read, and each of the account's calls is counted once.
    calls.add(
        &mut conn,
        &Call {
            resolved_credential: None,
            ..paid("shared", "", 5 * HOUR_MS + 6 * 60_000)
        },
    );
    catch_up(&mut conn);
    assert_eq!(cells(&conn, 5), [(None, 1), (a, 3), (b, 2)]);
    assert_eq!(assert_matches_ledger(&conn, "an unnamed payer"), Some(8));
}

/// The hours a store must have rebuilt, each provider being its own case.
fn upgrade_fixture() -> (Connection, BTreeSet<i64>) {
    let mut conn = conn();
    conn.execute("UPDATE summary_audit_state SET next_due_ms=?1", [i64::MAX])
        .unwrap();
    let mut calls = Calls(0);
    let mut account_calls = |conn: &mut Connection, provider, payers: &[&str], range| {
        for payer in payers {
            // The vault states every login's account, so an account's calls need
            // no payer while its own login is the only one with a plan.
            conn.execute(
                "INSERT INTO vault_plan_history(credential_id,provider,account_id,source,
                     effective_from_ms,observed_at_ms)
                 VALUES(?1,?2,?1||'-account','vault',0,0)",
                [payer, &provider],
            )
            .unwrap();
        }
        for hour in range {
            for payer in payers {
                let account = format!("{payer}-account");
                let call = Call {
                    provider: Some(provider),
                    ..paid(&account, payer, hour * HOUR_MS + 1)
                };
                calls.add(conn, &call);
            }
        }
    };
    let h = |hour: i64| hour * HOUR_MS;

    // Two logins whose plans overlap from hour 102 until hour 104 starts.
    vault_plan(&conn, ("two", "two-a"), h(100), Some(h(104)));
    vault_plan(&conn, ("two", "two-b"), h(102) + HOUR_MS / 2, Some(h(106)));
    account_calls(&mut conn, "two", &["two-a", "two-b"], 99..108);
    // The second plan covers the last millisecond of hour 150 and the first of
    // hour 151.
    vault_plan(&conn, ("edge", "edge-a"), h(149), Some(h(153)));
    vault_plan(&conn, ("edge", "edge-b"), h(151) - 1, Some(h(151) + 1));
    account_calls(&mut conn, "edge", &["edge-a"], 149..153);
    // One login of the vault's and one with a plan declared by hand.
    vault_plan(&conn, ("hand", "hand-a"), h(110), Some(h(113)));
    credential_plan(&conn, "hand", "hand-b", (h(110), Some(h(113))), None);
    account_calls(&mut conn, "hand", &["hand-a", "hand-b"], 110..113);
    // One login that changes its plan inside an hour.
    let change = h(120) + HOUR_MS / 2;
    vault_plan(&conn, ("same", "same-a"), h(119), Some(change));
    vault_plan(&conn, ("same", "same-a"), change, Some(h(122)));
    account_calls(&mut conn, "same", &["same-a"], 119..122);
    // Logins of two providers.
    vault_plan(&conn, ("east", "east-a"), h(140), Some(h(142)));
    vault_plan(&conn, ("west", "west-a"), h(140), Some(h(142)));
    account_calls(&mut conn, "east", &["east-a"], 140..142);
    account_calls(&mut conn, "west", &["west-a"], 140..142);
    // Overlapping plans, but no cell of an account's plan-covered calls.
    for credential in ["bare-a", "bare-b"] {
        vault_plan(&conn, ("bare", credential), h(130), Some(h(132)));
        for (hour, basis, account) in [
            (130, ChargeBasis::SubscriptionIncluded, None),
            (131, ChargeBasis::MeteredApi, Some("account")),
        ] {
            let call = Call {
                provider: Some("bare"),
                basis,
                account,
                ..paid("", credential, h(hour) + 1)
            };
            calls.add(&mut conn, &call);
        }
    }
    calls.add(
        &mut conn,
        &Call {
            provider: Some("two"),
            at: None,
            ..paid("account", "two-a", 0)
        },
    );
    // Plan-covered calls elsewhere, so that the marked hours stay few.
    for second in 0..60 {
        calls.add(&mut conn, &paid("account", "payer", h(200) + second));
    }
    build_without_account_payers(&conn, "1");
    (conn, BTreeSet::from([102, 103, 150, 151]))
}

#[test]
fn the_upgrade_rebuilds_only_hours_where_several_vault_logins_may_have_paid() {
    let (conn, marked) = upgrade_fixture();
    assert_eq!(hours(&conn, NAMED), BTreeSet::new());
    let before = assert_matches_ledger(&conn, "before the upgrade").unwrap();

    let builds = other_builds(&conn);
    let (_, migration) = crate::store::migration_parts(107);
    conn.execute_batch(migration.statements).unwrap();
    assert_eq!(hours(&conn, DIRTY), marked);
    // The calls are the same, so nothing else built from them becomes stale.
    assert_eq!(other_builds(&conn), builds);
    assert!(assert_matches_ledger(&conn, "marked").is_some());

    let mut maintenance = SummaryMaintenance::default();
    for remaining in (0..marked.len()).rev() {
        let outcome = step_with_shared_connection(&conn, &mut maintenance);
        assert!(outcome.published);
        assert_eq!(hours(&conn, DIRTY).len(), remaining);
        assert!(assert_matches_ledger(&conn, "while rebuilding").is_some());
    }
    assert_eq!(hours(&conn, NAMED), marked);
    assert_eq!(other_builds(&conn), builds);
    let after = assert_matches_ledger(&conn, "after the rebuild").unwrap();
    // Three calls in hours 102 and 103, two in 150 and 151, and one in hour 120,
    // where the login's plan changes. Only that boundary still needs the ledger.
    assert_eq!((before, after), (6, 1));

    // Hours that name their payers are never marked again.
    conn.execute_batch(migration.statements).unwrap();
    assert_eq!(hours(&conn, DIRTY), BTreeSet::new());
}

/// Runs one whole audit pass and returns the mismatches it found.
fn audit(conn: &Connection) -> u64 {
    // Building the hours may have left a pass half done.
    conn.execute(
        "UPDATE summary_audit_state SET next_due_ms=0,after_kind=NULL,after_hour=NULL,
             hours=0,mismatches=0",
        [],
    )
    .unwrap();
    let mut maintenance = SummaryMaintenance::default();
    for _ in 0..100 {
        let outcome = step_with_shared_connection(conn, &mut maintenance);
        if outcome.audit_completed {
            assert_eq!(outcome.hours, 6);
            return outcome.mismatches;
        }
    }
    panic!("the audit did not finish");
}

#[test]
fn the_audit_accepts_hours_without_payers_and_repairs_damaged_ones() {
    let mut conn = conn();
    vault_plan(&conn, (PROVIDER, "payer-a"), 0, None);
    vault_plan(&conn, (PROVIDER, "payer-b"), 0, None);
    let mut calls = Calls(0);
    for hour in 0..6 {
        calls.add(&mut conn, &paid("shared", "payer-a", hour * HOUR_MS));
        // Each payer has calls of its own model, so a cell can be given the
        // wrong payer without colliding with the other payer's cell.
        let other = Call {
            model: "other-model",
            ..paid("shared", "payer-b", hour * HOUR_MS + 1)
        };
        calls.add(&mut conn, &other);
        let both = Call {
            model: "other-model",
            quantity: Some((7, -1)),
            ..paid("shared", "payer-a", hour * HOUR_MS + 2)
        };
        if hour < 4 {
            calls.add(&mut conn, &both);
        }
    }
    catch_up(&mut conn);
    build_without_account_payers(&conn, "hour_number%2=0");
    let named = BTreeSet::from([1, 3, 5]);
    assert_eq!(hours(&conn, NAMED), named);

    assert_eq!(audit(&conn), 0);
    assert_eq!(hours(&conn, DIRTY), BTreeSet::new());
    assert_eq!(
        hours(&conn, NAMED),
        named,
        "the audit rebuilt a correct hour"
    );

    // Hour 2 names no payer and miscounts. Hour 5 names the wrong one.
    let damaged = conn
        .execute(
            "UPDATE summary_cell SET payload=json_set(payload,'$.covered_measurements',9)
             WHERE hour_number=2 AND model=(SELECT value_id FROM summary_value WHERE value='other-model')",
            [],
        )
        .unwrap();
    assert_eq!(damaged, 1);
    let damaged = conn
        .execute(
            "UPDATE summary_cell SET paying_credential=(SELECT value_id FROM summary_value WHERE value='payer-a')
             WHERE hour_number=5 AND paying_credential=(SELECT value_id FROM summary_value WHERE value='payer-b')",
            [],
        )
        .unwrap();
    assert_eq!(damaged, 1);
    assert_eq!(audit(&conn), 2);
    catch_up(&mut conn);
    // Hour 2 was rebuilt, so it names its payers now.
    assert_eq!(hours(&conn, NAMED), BTreeSet::from([1, 2, 3, 5]));
    assert!(assert_matches_ledger(&conn, "repaired").is_some());
    assert_eq!(audit(&conn), 0);
}
