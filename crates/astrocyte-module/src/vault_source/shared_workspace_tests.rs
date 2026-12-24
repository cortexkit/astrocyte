//! Plans, fees and coverage of a ChatGPT workspace that several people use.
//! Every test lists sign-ins the way the vault does and prices recorded calls
//! through the refresher's own passes.
use super::*;

const WORKSPACE: &str = "workspace";
const DAY: i64 = DAY_MS;

/// A sign-in: its id, the person the vault states for it, and its tier.
type SignIn<'a> = (&'a str, Option<&'a str>, &'a str);

fn listing(sign_ins: &[SignIn<'_>], since: i64, now: i64) -> Snapshot {
    let credentials: Vec<Value> = sign_ins
        .iter()
        .map(|(id, person, tier)| {
            let mut row = json!({
                "id":id, "categories":["llm-provider"], "type":"oauth", "serves":[],
                "provider_ids":["openai"], "state":"active", "record_version":1,
                "operations":["list"], "account_id":WORKSPACE, "plan_tier":tier,
                "plan_tier_source":"detected", "plan_tier_observed_at_ms":since,
                "plan_tier_since_ms":since
            });
            if let Some(person) = person {
                row["person_id"] = json!(person);
            }
            row
        })
        .collect();
    decode_listing(
        json!({"result":{
            "credentials":credentials, "grants":1, "view":"opaque",
            "grant_tuples":[{"selector_kind":"category","selector":"llm-provider","operation":"list"}]
        }}),
        now,
    )
}

/// A call of the workspace, paid with `sign_in` when it names one.
fn call(state: &SharedState, at: i64, sign_in: Option<&str>) -> String {
    ops::dispatch(state, ops::OP_EVENT_INGEST, json!({
        "producer":"broca", "producer_lineage":"lineage", "producer_ref":format!("call-{at}"),
        "provider":"openai", "account_ref":WORKSPACE, "auth_selection":sign_in, "occurred_at_ms":at,
        "charge_basis":"subscription_included", "measurements":[{"role":"input","unit":"token",
            "kind":"raw","source":"usage","quantity_units":10,"quantity_exponent":0}]
    }))
    .unwrap()["event_id"]
        .as_str()
        .unwrap()
        .into()
}

struct Vault {
    state: SharedState,
    stage: Stage,
}

impl Vault {
    fn new() -> Self {
        Self {
            state: test_state(),
            stage: stage(),
        }
    }

    fn apply(&mut self, snapshots: Vec<Snapshot>, now: i64) {
        let prices = Prices(vec![("team", 3_000), ("pro", 20_000)]);
        self.stage.apply(&self.state, snapshots, Some(&prices), now);
        refresher::run_pricing_pass(&self.state, now, &AtomicBool::new(false)).unwrap();
    }

    fn list(&mut self, sign_ins: &[SignIn<'_>], now: i64) {
        self.apply(vec![listing(sign_ins, 0, now)], now);
    }

    /// Every fee interval: sign-in, plan, start and end.
    fn fees(&self) -> Vec<(String, String, i64, Option<i64>)> {
        credential_plans(&self.state)
            .into_iter()
            .map(|(sign_in, plan, from, until, ..)| (sign_in, plan, from, until))
            .collect()
    }

    fn absent(&self) -> Vec<(String, i64)> {
        self.state
            .with_conn(|conn| {
                conn.prepare(
                    "SELECT credential_id,since_ms FROM vault_credential_absent ORDER BY 1",
                )
                .and_then(|mut stmt| {
                    stmt.query_map([], |row| Ok((row.get(0)?, row.get(1)?)))?
                        .collect()
                })
                .map_err(|error| error.to_string())
            })
            .unwrap()
    }
}

fn fee(sign_in: &str, tier: &str, from: i64) -> (String, String, i64, Option<i64>) {
    (sign_in.into(), format!("openai/{tier}"), from, None)
}

fn covered() -> (String, Option<String>) {
    ("covered".into(), None)
}

#[test]
fn the_second_seats_fee_starts_at_its_own_first_call() {
    let mut vault = Vault::new();
    call(&vault.state, 100, Some("ann-a"));
    // Before the vault names people the workspace has one plan, whichever
    // sign-in it opened on.
    vault.list(&[("ann-a", None, "team")], DAY);
    assert_eq!(vault.fees(), [fee("ann-a", "team", 100)]);

    call(&vault.state, DAY + 500, Some("bob"));
    let bobs = call(&vault.state, DAY + 600, Some("bob"));
    // The two tiers in one workspace are two plans, not a disagreement.
    vault.list(
        &[("ann-a", Some("ann"), "team"), ("bob", Some("bob"), "pro")],
        2 * DAY,
    );
    let both = [fee("ann-a", "team", 100), fee("bob", "pro", DAY + 500)];
    assert_eq!(vault.fees(), both);
    assert_eq!(report(&vault.state)["vault_record_differences"], json!([]));
    assert_eq!(head(&vault.state, &bobs), covered());

    // Neither a repeated listing nor a daily pass changes them.
    for now in [3 * DAY, 5 * DAY] {
        vault.list(
            &[("ann-a", Some("ann"), "team"), ("bob", Some("bob"), "pro")],
            now,
        );
        assert_eq!(vault.fees(), both);
    }
    // One person's change of tier is a change of that person's plan only.
    vault.apply(
        vec![listing(
            &[("ann-a", Some("ann"), "pro"), ("bob", Some("bob"), "pro")],
            6 * DAY,
            7 * DAY,
        )],
        7 * DAY,
    );
    let mut changed = fee("ann-a", "team", 100);
    changed.3 = Some(6 * DAY);
    assert_eq!(
        vault.fees(),
        [
            changed,
            fee("ann-a", "pro", 6 * DAY),
            fee("bob", "pro", DAY + 500)
        ]
    );
}

#[test]
fn one_person_signed_in_twice_pays_once() {
    let mut vault = Vault::new();
    call(&vault.state, 100, Some("ann-a"));
    call(&vault.state, 200, Some("ann-b"));
    call(&vault.state, 300, Some("bob"));
    let sign_ins = [
        ("ann-b", Some("ann"), "team"),
        ("ann-a", Some("ann"), "team"),
        ("bob", Some("bob"), "team"),
    ];
    vault.list(&sign_ins, DAY);
    // The later sign-in wins the plan record and owns the plan, which starts
    // at the first call of either.
    assert_eq!(
        vault.fees(),
        [fee("ann-b", "team", 100), fee("bob", "team", 300)]
    );

    // Alone in the workspace, the same two sign-ins are one plan as before.
    let mut alone = Vault::new();
    call(&alone.state, 100, Some("ann-a"));
    call(&alone.state, 200, Some("ann-b"));
    alone.list(&sign_ins[..2], DAY);
    assert_eq!(alone.fees(), [fee("ann-b", "team", 100)]);
}

#[test]
fn a_call_that_names_only_the_workspace_is_covered_by_the_older_plan() {
    let mut vault = Vault::new();
    call(&vault.state, 100, Some("zoe"));
    call(&vault.state, 300, Some("bob"));
    let early = call(&vault.state, 200, None);
    let late = call(&vault.state, 400, None);
    vault.list(
        &[("zoe", Some("zoe"), "team"), ("bob", Some("bob"), "team")],
        DAY,
    );
    assert_eq!(
        vault.fees(),
        [fee("bob", "team", 300), fee("zoe", "team", 100)]
    );
    for event in [&early, &late] {
        assert_eq!(head(&vault.state, event), covered());
    }
    // The report's own matching, over calls and over hourly summaries, agrees
    // on which plan: both calls count for the one that started first.
    let subscription = report(&vault.state);
    let rows = subscription["rows"].as_array().unwrap();
    let covered_events: Vec<_> = rows
        .iter()
        .map(|row| {
            (
                row["period_start_ms"].clone(),
                row["covered_events"].clone(),
            )
        })
        .collect();
    assert_eq!(rows.len(), 2, "{rows:?}");
    assert!(
        covered_events.contains(&(json!(100), json!(3)))
            && covered_events.contains(&(json!(300), json!(1))),
        "{covered_events:?}"
    );
    super::claude_org_replay::refresh_report_valuation(&vault.state);
    let spend = ops::dispatch_with_clock(
        &vault.state,
        ops::OP_REPORT,
        json!({"grouping":["plan_account"],"grain":"day","timezone":"UTC","from_ms":0,"to_ms":DAY}),
        || 2 * DAY,
    )
    .unwrap();
    assert_eq!(spend["rows"].as_array().unwrap().len(), 1);
    assert_eq!(spend["rows"][0]["plan_account"], WORKSPACE);
    assert_eq!(spend["rows"][0]["events_total"], 4);

    // Two owners that aren't known to be different people stay ambiguous.
    let unknown = Vault::new();
    let event = call(&unknown.state, 400, None);
    unknown
        .state
        .ordered_write(|tx| {
            tx.execute_batch(
                "INSERT INTO vault_plan_history(credential_id,provider,account_id,plan_tier,plan_key,source,effective_from_ms,observed_at_ms,person_id) VALUES
                   ('one','openai','workspace','team','openai/team','detected',0,0,'ann'),
                   ('two','openai','workspace','team','openai/team','detected',0,0,NULL);
                 INSERT INTO credential_subscription(credential_ref,provider,plan_name,recurring_cost_minor,currency,amount_exponent,period,effective_from_ms,operator,account_alias_at_open) VALUES
                   ('one','openai','openai/team',3000,'USD',2,'month',0,'vault','workspace'),
                   ('two','openai','openai/team',3000,'USD',2,'month',1,'vault','workspace');",
            )
            .map_err(|error| error.to_string())?;
            Ok(((), true))
        })
        .unwrap();
    refresher::run_pricing_pass(&unknown.state, DAY, &AtomicBool::new(false)).unwrap();
    assert_eq!(head(&unknown.state, &event).0, "unpriced");
}

#[test]
fn a_workspace_that_passes_from_one_person_to_another_keeps_one_fee() {
    let mut vault = Vault::new();
    call(&vault.state, 100, Some("ann-a"));
    vault.list(&[("ann-a", Some("ann"), "team")], DAY);
    assert_eq!(vault.fees(), [fee("ann-a", "team", 100)]);
    vault.list(&[], 2 * DAY);
    assert_eq!(vault.absent(), [("ann-a".to_string(), 2 * DAY)]);

    let bobs = call(&vault.state, 2 * DAY + 5, Some("bob"));
    for now in [3 * DAY, 4 * DAY] {
        vault.list(&[("bob", Some("bob"), "team")], now);
        assert_eq!(vault.fees(), [fee("ann-a", "team", 100)]);
        // The absence began with the first listing without the sign-in.
        assert_eq!(vault.absent(), [("ann-a".to_string(), 2 * DAY)]);
    }
    assert_eq!(head(&vault.state, &bobs), covered());

    // Once both are signed in at the same time there are two seats.
    vault.list(
        &[("ann-a", Some("ann"), "team"), ("bob", Some("bob"), "team")],
        5 * DAY,
    );
    assert_eq!(vault.absent(), []);
    let both = [fee("ann-a", "team", 100), fee("bob", "team", 2 * DAY + 5)];
    assert_eq!(vault.fees(), both);

    // Ann leaves for good, and Bob signs in once more. Her running plan is as
    // it was, and his second sign-in opens no third one.
    call(&vault.state, 6 * DAY + 5, Some("bob-again"));
    vault.apply(
        vec![listing(
            &[
                ("bob", Some("bob"), "team"),
                ("bob-again", Some("bob"), "team"),
            ],
            0,
            7 * DAY,
        )],
        7 * DAY,
    );
    assert_eq!(vault.fees(), both);
}

#[test]
fn a_failed_listing_makes_nobody_absent() {
    let mut vault = Vault::new();
    call(&vault.state, 100, Some("ann-a"));
    call(&vault.state, 200, Some("bob"));
    let both = [("ann-a", Some("ann"), "team"), ("bob", Some("bob"), "team")];
    vault.list(&both, DAY);
    let fees = vault.fees();
    assert_eq!(fees.len(), 2);
    let mut undecodable = json!({"result":{"credentials":[{"id":"ann-a"}],"grants":1,"view":"opaque",
        "grant_tuples":[{"selector_kind":"category","selector":"llm-provider","operation":"list"}]}});
    undecodable["result"]["credentials"][0]["type"] = json!(5);
    for failed in [
        Err("vault_timeout".to_string()),
        decode_listing(undecodable, 2 * DAY),
    ] {
        assert!(failed.is_err());
        vault.apply(vec![failed], 2 * DAY);
        assert_eq!(vault.absent(), []);
    }
    vault.list(&both, 3 * DAY);
    assert_eq!(vault.absent(), []);
    assert_eq!(vault.fees(), fees);
}

/// A plan that the person records for the workspace replaces the plans of all
/// its seats, as it replaces the one plan of a workspace without people.
#[test]
fn a_hand_recorded_plan_ends_every_seats_fee() {
    let mut vault = Vault::new();
    call(&vault.state, 100, Some("ann-a"));
    call(&vault.state, 3 * DAY, Some("bob"));
    let both = [("ann-a", Some("ann"), "team"), ("bob", Some("bob"), "team")];
    vault.list(&both, 4 * DAY);
    ops::dispatch(&vault.state, ops::OP_SUBSCRIPTION_SET, json!({
        "provider":"openai","account_ref":WORKSPACE,"plan_name":"seats","recurring_cost_minor":6000,
        "currency":"USD","amount_exponent":2,"period":"month","effective_from":2 * DAY
    }))
    .unwrap();
    let mut ann = fee("ann-a", "team", 100);
    ann.3 = Some(2 * DAY);
    // Bob's plan starts while the recorded one runs, so it has no fee of its
    // own and nothing to end.
    let expected = [ann, fee("bob", "team", 3 * DAY)];
    assert_eq!(vault.fees(), expected);
    vault.list(&both, 6 * DAY);
    assert_eq!(vault.fees(), expected);
}
