use super::*;
use crate::{ops, refresher, state::test_state};
use astrocyte_core::catalog_client::CatalogCallError;
use fusiform_protocol::{PlanAmount, PlanPriceWire, PlanPricesResponse};
use subc_protocol::{Flags, Frame, FrameType};
use subc_transport::{connection_file, read_frame, write_frame};

#[path = "vault_source/allowance_tests.rs"]
mod allowance_tests;
#[path = "vault_source/charge_basis_tests.rs"]
mod charge_basis_tests;
#[path = "vault_source/chatgpt_workspace_replay.rs"]
mod chatgpt_workspace_replay;
#[path = "vault_source/claude_org_replay.rs"]
mod claude_org_replay;
#[path = "vault_source/shared_workspace_tests.rs"]
mod shared_workspace_tests;

fn stage() -> Stage {
    let (ticks, _) = mpsc::unbounded_channel();
    Stage {
        reader: Reader {
            ticks,
            asked_epoch: AtomicU64::default(),
            snapshots: Arc::default(),
            entered_polling: Arc::default(),
            thread: None,
        },
        available: false,
        last_failure: None,
        last_reconcile_ms: None,
        last_mismatch_ms: None,
        diagnostics: vault_plan::Diagnostics::default(),
        calls_seen: 0,
        price_available: false,
        invalid_plan_tier_since: Vec::new(),
        warned_invalid_allowances: BTreeSet::new(),
        vault_tiers: BTreeMap::new(),
    }
}

fn listing(providers: &[&str], tier: Option<&str>, effective: Option<i64>) -> Value {
    json!({"result":{
        "credentials":[{"id":"oauth:login","categories":["llm-provider"],"type":"oauth",
            "serves":[],"provider_ids":providers,"state":"active","record_version":1,"operations":["list"],
            "account_id":"acct","plan_tier":tier,"plan_tier_source":"detected",
            "plan_tier_observed_at_ms":effective}],
        "grants":1,"grant_tuples":[{"selector_kind":"category","selector":"llm-provider","operation":"list"}],"view":"opaque"
    }})
}

fn snapshot(tier: &str, effective: i64) -> Snapshot {
    decode_listing(
        listing(&["openai"], Some(tier), Some(effective)),
        effective + 1,
    )
}

fn since_vector_listing() -> Value {
    let mut reply = listing(&["openai"], Some("pro_500"), None);
    let mut credentials: Vec<Value> = [
        include_str!("../tests/vectors/vault-plan-since/antigravity.json"),
        include_str!("../tests/vectors/vault-plan-since/chatgpt.json"),
    ]
    .into_iter()
    .map(|raw| serde_json::from_str(raw).unwrap())
    .collect();
    for (row, account) in credentials.iter_mut().zip(["google-acct", "acct"]) {
        row["account_id"] = json!(account);
        row["serves"] = json!([]);
        row["operations"] = json!(["list"]);
    }
    reply["result"]["credentials"] = json!(credentials);
    reply
}

#[test]
fn vault_since_vector_records_subscription_start_not_observation() {
    let state = test_state();
    let mut stage = stage();
    let plans = decode_listing(since_vector_listing(), 1_794_500_000_000).unwrap();
    stage.apply(&state, vec![Ok(plans)], None, 1_794_500_000_000);
    let recorded: Vec<(String, i64)> = state.with_conn(|conn| {
        conn.prepare("SELECT credential_id,effective_from_ms FROM vault_plan_history ORDER BY credential_id")
            .and_then(|mut stmt| stmt.query_map([], |row| Ok((row.get(0)?, row.get(1)?)))?.collect())
            .map_err(|error| error.to_string())
    }).unwrap();
    assert_eq!(
        recorded,
        vec![
            ("antigravity:google:example".into(), 1_789_084_800_000),
            ("chatgpt:openai:gmail".into(), 1_794_096_000_000),
        ]
    );
}

fn history_starts(state: &SharedState) -> Vec<i64> {
    state
        .with_conn(|conn| {
            conn.prepare("SELECT effective_from_ms FROM vault_plan_history ORDER BY history_id")
                .and_then(|mut stmt| stmt.query_map([], |row| row.get(0))?.collect())
                .map_err(|error| error.to_string())
        })
        .unwrap()
}

#[test]
fn vault_since_date_only_changes_append_once_and_leave_same_key_ledger_untouched() {
    let state = test_state();
    ingest(&state, 100);
    let prices = Prices(vec![("pro_200", 20_000)]);
    let mut stage = stage();
    let mut reply = listing(&["openai"], Some("pro_200"), Some(200));
    stage.apply(
        &state,
        vec![decode_listing(reply.clone(), 300)],
        Some(&prices),
        300,
    );
    let ledger = rows(&state);
    assert_eq!(
        ledger,
        vec![(
            "openai/pro_200".into(),
            100,
            None,
            20_000,
            Some("vault".into())
        )]
    );
    for (since, now) in [(50, 301), (50, 302), (25, 303), (25, 304)] {
        reply["result"]["credentials"][0]["plan_tier_since_ms"] = json!(since);
        stage.apply(
            &state,
            vec![decode_listing(reply.clone(), now)],
            Some(&prices),
            now,
        );
        assert_eq!(
            rows(&state),
            ledger,
            "date-only changes never rewrite ledger plans"
        );
    }
    assert_eq!(history_starts(&state), vec![200, 50, 25]);
}

/// Another account signs in under the same id, and the person states since when
/// it has its plan. That is before the running plan's first call.
#[test]
fn vault_plan_with_an_older_start_replaces_the_running_one_from_when_it_was_seen() {
    let state = test_state();
    ingest(&state, 100);
    let prices = Prices(vec![("pro_200", 20_000), ("plus", 2_000)]);
    let mut stage = stage();
    let mut apply = |reply: Value, now| {
        stage.apply(&state, vec![decode_listing(reply, now)], Some(&prices), now);
    };
    apply(listing(&["openai"], Some("pro_200"), Some(200)), 300);
    let mut other = listing(&["openai"], Some("plus"), Some(400));
    other["result"]["credentials"][0]["account_id"] = json!("company");
    other["result"]["credentials"][0]["plan_tier_since_ms"] = json!(50);
    apply(other.clone(), 500);
    let expected: Vec<LedgerRow> = vec![
        (
            "openai/pro_200".into(),
            100,
            Some(500),
            20_000,
            Some("vault".into()),
        ),
        ("openai/plus".into(), 500, None, 2_000, Some("vault".into())),
    ];
    assert_eq!(rows(&state), expected);
    apply(other, 600);
    assert_eq!(rows(&state), expected);
    assert!(report(&state).get("reconciliation_refusals").is_none());
}

/// The running plan can end before the new one can start: the catalog doesn't
/// answer, or the vault knows the account before its tier. No day is lost.
#[test]
fn vault_plan_with_an_older_start_goes_on_where_the_old_one_ended() {
    for tier_comes_later in [false, true] {
        let state = test_state();
        ingest(&state, 100);
        let prices = Prices(vec![("pro_200", 20_000), ("plus", 2_000)]);
        let mut stage = stage();
        stage.apply(&state, vec![snapshot("pro_200", 200)], Some(&prices), 300);
        let company = |tier: Option<&str>, now| {
            let mut reply = listing(&["openai"], tier, tier.map(|_| now));
            let row = &mut reply["result"]["credentials"][0];
            row["account_id"] = json!("company");
            if tier.is_some() {
                row["plan_tier_since_ms"] = json!(50);
            }
            vec![decode_listing(reply, now)]
        };
        let later = 500 + NO_PRICES_RETRY_MS;
        if tier_comes_later {
            stage.apply(&state, company(None, 500), Some(&prices), 500);
            stage.apply(&state, company(Some("plus"), later), Some(&prices), later);
        } else {
            stage.apply(&state, company(Some("plus"), 500), None, 500);
            stage.apply(&state, vec![], Some(&prices), later);
        }
        let expected: Vec<LedgerRow> = vec![
            (
                "openai/pro_200".into(),
                100,
                Some(500),
                20_000,
                Some("vault".into()),
            ),
            ("openai/plus".into(), 500, None, 2_000, Some("vault".into())),
        ];
        assert_eq!(rows(&state), expected, "{tier_comes_later}");
    }
}

/// A person signs in again under another name, with another tier. The first
/// sign-in had the fee until then, so the second one starts there.
#[test]
fn vault_plan_of_a_second_sign_in_starts_where_the_first_ones_ended() {
    let state = test_state();
    ingest(&state, 100);
    let prices = Prices(vec![("pro_200", 20_000), ("plus", 2_000)]);
    let mut stage = stage();
    stage.apply(&state, vec![snapshot("pro_200", 200)], Some(&prices), 300);
    let mut both = listing(&["openai"], Some("pro_200"), Some(200));
    let mut second = listing(&["openai"], Some("plus"), Some(400));
    second["result"]["credentials"][0]["id"] = json!("oauth:second");
    let second = second["result"]["credentials"][0].take();
    let credentials = &mut both["result"]["credentials"];
    credentials.as_array_mut().unwrap().push(second);
    stage.apply(&state, vec![decode_listing(both, 500)], None, 500);
    stage.apply(&state, vec![], Some(&prices), 500 + NO_PRICES_RETRY_MS);
    let expected: Vec<LedgerRow> = vec![
        (
            "openai/pro_200".into(),
            100,
            Some(400),
            20_000,
            Some("vault".into()),
        ),
        ("openai/plus".into(), 400, None, 2_000, Some("vault".into())),
    ];
    assert_eq!(rows(&state), expected);
}

/// A plan recorded by hand took over for some months. When it ends, the vault's
/// plan goes on.
#[test]
fn vault_plan_goes_on_after_a_hand_recorded_one_ended() {
    let state = test_state();
    ingest(&state, 100);
    let prices = Prices(vec![("pro_200", 20_000)]);
    let mut stage = stage();
    stage.apply(&state, vec![snapshot("pro_200", 200)], Some(&prices), 300);
    ops::dispatch(&state,ops::OP_SUBSCRIPTION_SET,json!({"provider":"openai","account_ref":"acct","plan_name":"hand",
        "recurring_cost_minor":123,"currency":"USD","amount_exponent":2,"period":"month","effective_from":400})).unwrap();
    ops::dispatch(
        &state,
        ops::OP_SUBSCRIPTION_CLOSE,
        json!({"provider":"openai","account_ref":"acct","effective_to":600}),
    )
    .unwrap();
    stage.apply(&state, vec![], Some(&prices), 700 + DAY_MS);
    let expected: Vec<LedgerRow> = vec![
        (
            "openai/pro_200".into(),
            100,
            Some(400),
            20_000,
            Some("vault".into()),
        ),
        ("hand".into(), 400, Some(600), 123, None),
        (
            "openai/pro_200".into(),
            600,
            None,
            20_000,
            Some("vault".into()),
        ),
    ];
    assert_eq!(rows(&state), expected);
}

#[test]
fn vault_since_invalid_values_fall_back_and_are_reported_without_hiding_plans() {
    let state = test_state();
    let mut stage = stage();
    for (invalid, reason) in [
        (json!(201), "after_observed_at"),
        (json!(-1), "not_non_negative_integer"),
        (json!("50"), "not_non_negative_integer"),
        (json!(50.5), "not_non_negative_integer"),
        (Value::Null, "not_non_negative_integer"),
    ] {
        let mut reply = listing(&["openai"], Some("pro_200"), Some(200));
        reply["result"]["credentials"][0]["plan_tier_since_ms"] = invalid;
        stage.apply(&state, vec![decode_listing(reply, 300)], None, 300);
        assert_eq!(history_starts(&state), vec![200]);
        let value = report(&state);
        assert_eq!(value["vault_read_status"]["status"], "available");
        assert_eq!(
            value["invalid_plan_tier_since"],
            json!([
                {"credential_id":"oauth:login", "reason":reason}
            ])
        );
        assert_eq!(value["unpriced_plans"][0]["plan_key"], "openai/pro_200");
    }
    stage.apply(&state, vec![snapshot("pro_200", 200)], None, 301);
    assert!(
        report(&state).get("invalid_plan_tier_since").is_none(),
        "empty diagnostics are omitted"
    );
}

/// The vault client also decodes members of a row that this module either
/// ignores or reads leniently itself. An unexpected value in one of them must
/// not cost the whole listing, because every login's plan and charge basis
/// comes from it.
#[test]
fn vault_unexpected_values_in_members_we_do_not_need_keep_the_listing() {
    for (member, unexpected) in [
        ("provider", json!(5)),
        ("fusiform_provider_id", json!(5)),
        ("hosts", json!("api.example.invalid")),
        ("resource", json!([])),
        ("scopes", json!("read write")),
        ("incarnation", json!(7)),
        ("plan_tier_observed_at_ms", json!("200")),
        ("token_ends_at_ms", Value::Null),
        ("org_id", json!("")),
        ("person_id", json!("")),
        ("charge_basis", json!(5)),
        ("charge_basis_source", json!(5)),
        ("condition", json!("needs_login")),
        ("github_app", json!({"slug": "example"})),
        ("member_of_a_later_vault", json!({"nested": [1]})),
    ] {
        let mut reply = listing(&["openai"], Some("pro_200"), Some(200));
        let row = &mut reply["result"]["credentials"][0];
        row["charge_basis"] = json!("subscription_included");
        row["charge_basis_source"] = json!("plan");
        row[member] = unexpected;
        let listing = decode_listing(reply, 300)
            .unwrap_or_else(|code| panic!("{member} cost the listing: {code}"));
        assert_eq!(listing.plans.len(), 1, "{member}");
        assert_eq!(
            listing.plans[0].plan_key.as_deref(),
            Some("openai/pro_200"),
            "{member}"
        );
        assert_eq!(
            listing.charge_bases.contains_key("oauth:login"),
            member != "charge_basis",
            "{member}"
        );
    }
}

#[test]
fn vault_since_accepts_zero_equal_observed_and_missing_observed() {
    for (since, observed) in [(0, Some(200)), (200, Some(200)), (50, None)] {
        let mut reply = listing(&["openai"], Some("pro_200"), observed);
        reply["result"]["credentials"][0]["plan_tier_since_ms"] = json!(since);
        let listing = decode_listing(reply, 300).unwrap();
        assert_eq!(listing.plans[0].effective_from_ms, since);
        assert!(listing.invalid_plan_tier_since.is_empty());
    }
}

#[test]
fn vault_observed_timestamp_changes_do_not_append_without_since_date() {
    let state = test_state();
    let mut stage = stage();
    stage.apply(&state, vec![snapshot("pro_200", 100)], None, 101);
    stage.apply(&state, vec![snapshot("pro_200", 200)], None, 201);
    assert_eq!(history_starts(&state), vec![100]);
    let mut invalid = listing(&["openai"], Some("pro_200"), Some(300));
    invalid["result"]["credentials"][0]["plan_tier_since_ms"] = json!(-1);
    stage.apply(&state, vec![decode_listing(invalid, 301)], None, 301);
    assert_eq!(history_starts(&state), vec![100]);
    assert_eq!(
        report(&state)["invalid_plan_tier_since"][0]["reason"],
        "not_non_negative_integer"
    );
}

#[test]
fn vault_since_missing_timestamps_keep_first_observation_until_key_changes() {
    let state = test_state();
    let mut stage = stage();
    for (tier, now) in [
        ("pro_200", 100),
        ("pro_200", 200),
        ("plus", 300),
        ("plus", 400),
    ] {
        stage.apply(
            &state,
            vec![decode_listing(listing(&["openai"], Some(tier), None), now)],
            None,
            now,
        );
    }
    assert_eq!(history_starts(&state), vec![100, 300]);
    let mut invalid = listing(&["openai"], Some("plus"), None);
    invalid["result"]["credentials"][0]["plan_tier_since_ms"] = json!(-1);
    stage.apply(&state, vec![decode_listing(invalid, 500)], None, 500);
    assert_eq!(history_starts(&state), vec![100, 300]);
    assert_eq!(
        report(&state)["invalid_plan_tier_since"][0]["reason"],
        "not_non_negative_integer"
    );
}

/// With no start date, a changed tier or account under an unchanged plan key
/// appends a row starting at that listing, and a change only to who stated
/// the tier appends a row that keeps the recorded start. A repeated listing
/// appends nothing. The record lists no provider, and a plan key needs exactly
/// one provider, so its key stays empty throughout.
#[test]
fn regression_vault_fact_change_under_same_key_appends_at_listing_time() {
    let state = test_state();
    let mut stage = stage();
    let mut apply = |reply: Value, now: i64| {
        stage.apply(&state, vec![decode_listing(reply, now)], None, now);
    };
    let mut operator = listing(&[], Some("ultra"), None);
    operator["result"]["credentials"][0]["plan_tier_source"] = json!("operator");
    apply(operator.clone(), 100);
    apply(operator, 150);
    apply(listing(&[], Some("max_20x"), None), 200);
    apply(listing(&[], Some("max_20x"), None), 220);
    let mut restated = listing(&[], Some("max_20x"), None);
    restated["result"]["credentials"][0]["plan_tier_source"] = json!("operator");
    apply(restated.clone(), 250);
    apply(restated, 260);
    let mut moved = listing(&[], Some("max_20x"), None);
    moved["result"]["credentials"][0]["account_id"] = json!("acct-2");
    apply(moved.clone(), 300);
    apply(moved, 350);
    assert_eq!(history_starts(&state), vec![100, 200, 200, 300]);
    let newest = state
        .with_conn(|conn| {
            vault_plan::latest(conn, "oauth:login").map_err(|error| error.to_string())
        })
        .unwrap()
        .unwrap();
    assert_eq!(newest.plan_tier.as_deref(), Some("max_20x"));
    assert_eq!(newest.source, "detected");
    assert_eq!(newest.account_id.as_deref(), Some("acct-2"));
    assert_eq!(newest.effective_from_ms, 300);
    assert_eq!(newest.plan_key, None);
}

struct Prices(Vec<(&'static str, i64)>);
impl PlanPriceSource for Prices {
    fn plan_prices(&self, _: PlanPricesRequest) -> Result<PlanPricesResponse, CatalogCallError> {
        Ok(PlanPricesResponse {
            trust_id: None,
            prices: self
                .0
                .iter()
                .map(|(tier, minor)| PlanPriceWire {
                    provider_id: "openai".into(),
                    provider_name: None,
                    tier: (*tier).into(),
                    name: None,
                    price: Some(PlanAmount {
                        minor_units: *minor,
                        exponent: 2,
                        currency: "USD".into(),
                        period: "month".into(),
                    }),
                    quota_value: None,
                    service_tiers: None,
                    concurrency: None,
                    charge_basis: None,
                    refusal_reason: None,
                    boundary_at_ms: 0,
                    established_by: "fusiform".into(),
                    established_at_ms: 0,
                    review_by_ms: i64::MAX,
                    source_ref: "sourced".into(),
                })
                .collect(),
            resolved_at_ms: 0,
            tier_vocabulary: "vendor".into(),
            unit_policy: "list".into(),
            quota_pools: Vec::new(),
            service_tier_models: Vec::new(),
            charge_basis: Vec::new(),
            plan_charge_basis: Vec::new(),
            credit_billing: Vec::new(),
        })
    }
}

fn ingest(state: &SharedState, at: i64) -> String {
    ops::dispatch(state,ops::OP_EVENT_INGEST,json!({
        "producer":"broca","producer_lineage":"lineage","producer_ref":format!("event-{at}"),
        "provider":"openai","account_ref":"acct","auth_selection":"oauth:login","occurred_at_ms":at,
        "charge_basis":"subscription_included","measurements":[{"role":"input","unit":"token","kind":"raw",
            "source":"usage","quantity_units":10,"quantity_exponent":0}]
    })).unwrap()["event_id"].as_str().unwrap().into()
}

/// A call with one token. An empty name is left out.
fn ingest_other(state: &SharedState, provider: &str, sign_in: &str, account: &str, at: i64) {
    let mut call = json!({
        "producer":"broca","producer_lineage":"lineage","producer_ref":format!("other-{at}"),
        "provider":provider,"occurred_at_ms":at,"charge_basis":"subscription_included",
        "measurements":[{"role":"input","unit":"token","kind":"raw","source":"usage",
            "quantity_units":1,"quantity_exponent":0}]
    });
    for (member, name) in [("auth_selection", sign_in), ("account_ref", account)] {
        if !name.is_empty() {
            call[member] = json!(name);
        }
    }
    ops::dispatch(state, ops::OP_EVENT_INGEST, call).unwrap();
}

type LedgerRow = (String, i64, Option<i64>, i64, Option<String>);

fn rows(state: &SharedState) -> Vec<LedgerRow> {
    state.with_conn(|conn| conn.prepare("SELECT plan_name,effective_from_ms,effective_to_ms,recurring_cost_minor,operator FROM account_subscription
        UNION ALL SELECT plan_name,effective_from_ms,effective_to_ms,recurring_cost_minor,operator FROM credential_subscription
        WHERE account_alias_at_open IS NOT NULL ORDER BY effective_from_ms")
        .and_then(|mut stmt| stmt.query_map([], |row| Ok((row.get(0)?,row.get(1)?,row.get(2)?,row.get(3)?,row.get(4)?)))?.collect()).map_err(|e|e.to_string())).unwrap()
}

fn report(state: &SharedState) -> Value {
    ops::dispatch(state, ops::OP_SUBSCRIPTION_REPORT, json!({})).unwrap()
}

struct CountingPrices {
    calls: std::sync::atomic::AtomicUsize,
    priced: AtomicBool,
}

impl PlanPriceSource for CountingPrices {
    fn plan_prices(
        &self,
        request: PlanPricesRequest,
    ) -> Result<PlanPricesResponse, CatalogCallError> {
        self.calls.fetch_add(1, Ordering::Relaxed);
        Prices(if self.priced.load(Ordering::Relaxed) {
            vec![("pro_200", 20_000)]
        } else {
            vec![]
        })
        .plan_prices(request)
    }
}

#[test]
fn vault_idle_full_ticks_do_not_call_prices_or_open_store_transactions() {
    let state = test_state();
    ingest(&state, 10);
    let source = CountingPrices {
        calls: 0.into(),
        priced: AtomicBool::new(true),
    };
    let mut stage = stage();
    stage.apply(&state, vec![snapshot("pro_200", 100)], Some(&source), 101);
    assert_eq!(source.calls.load(Ordering::Relaxed), 1);
    let before = crate::state::transaction_attempts_for_test();
    let expected = report(&state);
    stage.tick(&state, Some(&source), 30_101);
    assert_eq!(
        crate::state::transaction_attempts_for_test(),
        before,
        "an idle tick must not start a writer transaction"
    );
    assert_eq!(source.calls.load(Ordering::Relaxed), 1);
    assert_eq!(report(&state), expected);

    stage.apply(
        &state,
        vec![snapshot("pro_200", 100)],
        Some(&source),
        60_101,
    );
    assert_eq!(
        source.calls.load(Ordering::Relaxed),
        1,
        "unchanged snapshots do not reconcile"
    );
    assert_eq!(crate::state::transaction_attempts_for_test(), before);

    stage.tick(&state, Some(&source), 101 + 86_400_000);
    assert_eq!(
        source.calls.load(Ordering::Relaxed),
        2,
        "priced accounts have a daily backstop"
    );
    assert_eq!(
        crate::state::transaction_attempts_for_test(),
        before,
        "diagnostics alone do not start a writer transaction"
    );
    let mut restarted = self::stage();
    restarted.apply(
        &state,
        vec![snapshot("pro_200", 100)],
        Some(&source),
        101 + 86_400_001,
    );
    assert_eq!(
        source.calls.load(Ordering::Relaxed),
        3,
        "startup reconciles even when persisted history is unchanged"
    );
    assert_eq!(crate::state::transaction_attempts_for_test(), before);
}

#[test]
fn vault_plans_are_compared_again_after_the_clock_was_set_back() {
    let state = test_state();
    ingest(&state, 10);
    let source = CountingPrices {
        calls: 0.into(),
        priced: AtomicBool::new(true),
    };
    let mut stage = stage();
    let ran_ahead = 10 * 86_400_000;
    stage.apply(
        &state,
        vec![snapshot("pro_200", 100)],
        Some(&source),
        ran_ahead,
    );
    assert_eq!(source.calls.load(Ordering::Relaxed), 1);
    stage.tick(&state, Some(&source), 30_101);
    assert_eq!(source.calls.load(Ordering::Relaxed), 2);
    assert_eq!(stage.last_mismatch_ms, Some(30_101));
    stage.tick(&state, Some(&source), 60_101);
    assert_eq!(source.calls.load(Ordering::Relaxed), 2);
}

#[test]
fn vault_unpriced_retry_waits_an_hour_then_applies_new_price() {
    let state = test_state();
    ingest(&state, 10);
    let source = CountingPrices {
        calls: 0.into(),
        priced: AtomicBool::new(false),
    };
    let mut stage = stage();
    stage.apply(&state, vec![snapshot("pro_200", 100)], Some(&source), 101);
    assert!(rows(&state).is_empty());
    assert_eq!(
        report(&state)["unpriced_plans"][0]["plan_key"],
        "openai/pro_200"
    );
    let before = crate::state::transaction_attempts_for_test();
    source.priced.store(true, Ordering::Relaxed);
    for now in [30_101, 101 + 3_600_000 - 1] {
        stage.tick(&state, Some(&source), now);
        assert_eq!(
            source.calls.load(Ordering::Relaxed),
            1,
            "unpriced plans retry at most hourly"
        );
        assert!(rows(&state).is_empty());
        assert_eq!(crate::state::transaction_attempts_for_test(), before);
    }
    stage.tick(&state, Some(&source), 101 + 3_600_000);
    assert_eq!(source.calls.load(Ordering::Relaxed), 2);
    assert_eq!(rows(&state)[0].0, "openai/pro_200");
    assert_eq!(rows(&state)[0].1, 10);
    assert_eq!(report(&state)["unpriced_plans"], json!([]));
    stage.tick(&state, Some(&source), 101 + 2 * 3_600_000);
    assert_eq!(
        source.calls.load(Ordering::Relaxed),
        2,
        "a priced key returns to the daily backstop"
    );
}

/// Somebody signs in and makes the first call a moment later. The plan must not
/// wait for the next daily look.
#[test]
fn vault_plan_opens_with_its_first_call_after_the_sign_in() {
    let state = test_state();
    let source = CountingPrices {
        calls: 0.into(),
        priced: AtomicBool::new(true),
    };
    let mut stage = stage();
    stage.apply(&state, vec![snapshot("pro_200", 100)], Some(&source), 101);
    ingest_other(&state, "anthropic", "oauth:login", "acct", 150);
    ingest_other(&state, "openai", "oauth:other", "other", 160);
    for now in [30_101, 60_101] {
        stage.tick(&state, Some(&source), now);
        assert!(rows(&state).is_empty(), "no call has named the plan yet");
        assert_eq!(source.calls.load(Ordering::Relaxed), 1);
    }

    let id = ingest(&state, 200);
    refresher::run_pricing_pass(&state, 500, &AtomicBool::new(false)).unwrap();
    assert_eq!(head(&state, &id).0, "unpriced");
    stage.tick(&state, Some(&source), 90_101);
    assert_eq!(
        rows(&state),
        vec![(
            "openai/pro_200".into(),
            200,
            None,
            20_000,
            Some("vault".into())
        )]
    );
    refresher::run_pricing_pass(&state, 500, &AtomicBool::new(false)).unwrap();
    assert_eq!(head(&state, &id).0, "covered");

    ingest(&state, 300);
    stage.tick(&state, Some(&source), 120_101);
    assert_eq!(
        source.calls.load(Ordering::Relaxed),
        2,
        "an open plan waits for nothing"
    );
}

/// A call without a time can't start a fee. It is looked at once, not on every tick,
/// and so are the millions before it.
#[test]
fn vault_plan_that_waits_looks_at_each_call_once() {
    let state = test_state();
    let source = CountingPrices {
        calls: 0.into(),
        priced: AtomicBool::new(true),
    };
    let undated = |reference: &str| {
        let call = json!({"producer":"broca","producer_lineage":"lineage","producer_ref":reference,
            "provider":"openai","auth_selection":"oauth:login","charge_basis":"subscription_included",
            "measurements":[]});
        ops::dispatch(&state, ops::OP_EVENT_INGEST, call).unwrap();
    };
    let mut stage = stage();
    undated("before");
    stage.apply(&state, vec![snapshot("pro_200", 100)], Some(&source), 101);
    stage.tick(&state, Some(&source), 30_101);
    assert_eq!(source.calls.load(Ordering::Relaxed), 1);
    undated("after");
    for now in [60_101, 90_101, 120_101] {
        stage.tick(&state, Some(&source), now);
        assert_eq!(source.calls.load(Ordering::Relaxed), 2);
    }
    assert!(rows(&state).is_empty());
}

/// A call names either the sign-in or the account of the plan, and it can name an
/// account that the sign-in had before. Pi records the provider under a name of
/// its own.
#[test]
fn vault_plan_opens_for_a_call_that_names_only_one_of_its_names() {
    for (provider, sign_in, account) in [
        ("openai", "oauth:login", "elsewhere"),
        ("openai", "", "acct"),
        ("openai", "", "earlier"),
        ("openai-codex", "oauth:login", "acct"),
        ("openai-codex", "", "earlier"),
    ] {
        let state = test_state();
        let prices = Prices(vec![("pro_200", 20_000)]);
        let mut stage = stage();
        let mut earlier = listing(&["openai"], Some("pro_200"), Some(50));
        earlier["result"]["credentials"][0]["account_id"] = json!("earlier");
        let earlier = decode_listing(earlier, 51);
        stage.apply(&state, vec![earlier], Some(&prices), 51);
        stage.apply(&state, vec![snapshot("pro_200", 100)], Some(&prices), 101);
        ingest_other(&state, provider, sign_in, account, 200);
        stage.tick(&state, Some(&prices), 30_101);
        assert_eq!(
            rows(&state).len(),
            1,
            "{provider:?} {sign_in:?} {account:?}"
        );
        assert_eq!(rows(&state)[0].1, 200);
    }
}

/// The catalog can be a moment later than the vault at a start.
#[test]
fn vault_asks_again_soon_for_prices_when_the_catalog_did_not_answer() {
    let state = test_state();
    ingest(&state, 10);
    let mut stage = stage();
    stage.apply(&state, vec![snapshot("pro_200", 100)], None, 101);
    assert_eq!(report(&state)["plan_price_status"], "unavailable");
    let prices = Prices(vec![("pro_200", 20_000)]);
    stage.tick(&state, Some(&prices), 30_101);
    assert!(rows(&state).is_empty(), "at most once a minute");
    stage.tick(&state, Some(&prices), 60_101);
    assert_eq!(rows(&state).len(), 1);
    assert_eq!(report(&state)["plan_price_status"], "available");
}

/// The listing that brought the change is gone when the write fails, so the next
/// tick has to do the work without one.
#[test]
fn vault_plan_change_is_made_up_for_after_a_failed_write() {
    let state = test_state();
    ingest(&state, 10);
    let prices = Prices(vec![("pro_200", 20_000), ("plus", 2_000)]);
    let mut stage = stage();
    stage.apply(&state, vec![snapshot("pro_200", 100)], Some(&prices), 101);
    let sql = |sql: &str| {
        state
            .with_conn(|conn| conn.execute_batch(sql).map_err(|error| error.to_string()))
            .unwrap();
    };
    sql(
        "CREATE TRIGGER no_plan BEFORE INSERT ON credential_subscription
         BEGIN SELECT RAISE(FAIL,'no room'); END;",
    );
    stage.apply(&state, vec![snapshot("plus", 200)], Some(&prices), 201);
    assert_eq!(rows(&state).len(), 1);
    assert_eq!(report(&state)["vault_read_status"]["status"], "unavailable");

    sql("DROP TRIGGER no_plan;");
    stage.tick(&state, Some(&prices), 30_201);
    assert_eq!(rows(&state)[1].0, "openai/plus");
    assert_eq!(rows(&state)[1].1, 200);
    assert_eq!(report(&state)["vault_read_status"]["status"], "available");
}

#[test]
fn vault_priced_plan_starts_at_first_call_and_waiting_calls_become_covered() {
    let state = test_state();
    let id = ingest(&state, 10);
    refresher::run_pricing_pass(&state, 500, &AtomicBool::new(false)).unwrap();
    let mut stage = stage();
    stage.apply(
        &state,
        vec![snapshot("pro_200", 100)],
        Some(&Prices(vec![("pro_200", 20_000)])),
        101,
    );
    assert_eq!(
        rows(&state),
        vec![(
            "openai/pro_200".into(),
            10,
            None,
            20_000,
            Some("vault".into())
        )]
    );
    refresher::run_pricing_pass(&state, 500, &AtomicBool::new(false)).unwrap();
    let (outcome,money): (String,Option<i64>) = state.with_conn(|conn| conn.query_row(
        "SELECT outcome,charge_nanos FROM priced_charge h WHERE event_key=(SELECT rowid FROM usage_event WHERE event_id=?1) AND NOT EXISTS(SELECT 1 FROM priced_charge n WHERE n.supersedes=h.charge_key)",
        [&id],|row|Ok((row.get(0)?,row.get(1)?))).map_err(|e|e.to_string())).unwrap();
    assert_eq!((outcome, money), ("covered".into(), Some(0)));
}

#[test]
fn vault_tier_change_closes_and_opens_at_effective_time() {
    let state = test_state();
    ingest(&state, 10);
    let prices = Prices(vec![("pro_200", 20_000), ("plus", 2_000)]);
    let mut stage = stage();
    stage.apply(&state, vec![snapshot("pro_200", 100)], Some(&prices), 101);
    stage.apply(&state, vec![snapshot("plus", 200)], Some(&prices), 201);
    assert_eq!(
        rows(&state),
        vec![
            (
                "openai/pro_200".into(),
                10,
                Some(200),
                20_000,
                Some("vault".into())
            ),
            ("openai/plus".into(), 200, None, 2_000, Some("vault".into())),
        ]
    );
}

#[test]
fn vault_hand_plan_is_untouched_and_difference_is_reported() {
    let state = test_state();
    ingest(&state, 10);
    ops::dispatch(&state,ops::OP_SUBSCRIPTION_SET,json!({"provider":"openai","account_ref":"acct","plan_name":"hand",
        "recurring_cost_minor":123,"currency":"USD","amount_exponent":2,"period":"month","effective_from":5})).unwrap();
    let before = rows(&state);
    stage().apply(
        &state,
        vec![snapshot("pro_200", 100)],
        Some(&Prices(vec![("pro_200", 20_000)])),
        101,
    );
    assert_eq!(rows(&state), before);
    assert_eq!(
        report(&state)["hand_vault_differences"],
        json!([{"provider":"openai","account_id":"acct","ledger_plan":"hand","vault_plan":"openai/pro_200"}])
    );
}

#[test]
fn vault_unpriced_raw_tier_is_reported_and_later_price_records_plan() {
    let state = test_state();
    ingest(&state, 10);
    let mut stage = stage();
    stage.apply(
        &state,
        vec![snapshot("Odd-Tier", 100)],
        Some(&Prices(vec![])),
        101,
    );
    assert!(rows(&state).is_empty());
    assert_eq!(
        report(&state)["unpriced_plans"],
        json!([{"plan_key":"openai/Odd-Tier","provider":"openai","plan_tier":"Odd-Tier","accounts":["acct"]}])
    );
    stage.apply(
        &state,
        vec![],
        Some(&Prices(vec![("Odd-Tier", 25_000)])),
        101 + UNPRICED_RETRY_MS,
    );
    assert_eq!(rows(&state)[0].0, "openai/Odd-Tier");
    assert_eq!(rows(&state)[0].1, 10);
    assert_eq!(report(&state)["unpriced_plans"], json!([]));
}

#[test]
fn vault_multiple_providers_or_absent_tier_are_unknown_and_optional_time_falls_back() {
    let state = test_state();
    ingest(&state, 10);
    let mut stage = stage();
    for (providers, tier) in [
        (vec!["openai", "anthropic"], Some("pro_200")),
        (vec!["openai"], None),
    ] {
        let plans = decode_listing(listing(&providers, tier, None), 123).unwrap();
        assert_eq!(plans.plans[0].plan_key, None);
        assert_eq!(plans.plans[0].effective_from_ms, 123);
        stage.apply(
            &state,
            vec![Ok(plans)],
            Some(&Prices(vec![("pro_200", 20_000)])),
            124,
        );
        assert!(rows(&state).is_empty());
    }
    let plans = decode_listing(listing(&["openai"], Some("pro_200"), Some(7)), 123).unwrap();
    assert_eq!(plans.plans[0].effective_from_ms, 7);
}

#[test]
fn vault_absence_and_grant_refusal_preserve_recorded_data_and_report_status() {
    let state = test_state();
    ingest(&state, 10);
    let mut stage = stage();
    for code in ["unknown_module", "unauthorized"] {
        stage.apply(
            &state,
            vec![Err(code.into())],
            Some(&Prices(vec![("pro_200", 20_000)])),
            101,
        );
        assert!(rows(&state).is_empty());
        assert_eq!(
            report(&state)["vault_read_status"],
            json!({"status":"unavailable","reason":code})
        );
        assert_eq!(
            state
                .with_conn(|conn| conn
                    .query_row("SELECT count(*) FROM vault_plan_history", [], |r| r
                        .get::<_, i64>(0))
                    .map_err(|e| e.to_string()))
                .unwrap(),
            0
        );
    }
    let mut missing_grant = listing(&["openai"], Some("pro_200"), None);
    missing_grant["result"]["grant_tuples"] = json!([]);
    assert_eq!(
        decode_listing(missing_grant, 123).unwrap_err(),
        "list_grant_missing"
    );
}

struct Peer {
    _directory: tempfile::TempDir,
    access: Access,
    value: Arc<Mutex<Value>>,
    requests: Arc<Mutex<Vec<Value>>>,
    watchers: Arc<Mutex<Vec<mpsc::UnboundedSender<Value>>>>,
    _server: crate::test_support::Background<()>,
}

impl Peer {
    fn start(unsupported: bool) -> Self {
        let directory = tempfile::tempdir().unwrap();
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        listener.set_nonblocking(true).unwrap();
        let path = directory.path().join("connection.json");
        let info = connection_file::ConnectionInfo {
            schema: connection_file::SCHEMA_VERSION,
            wire_version: None,
            endpoints: vec![connection_file::Endpoint {
                host: "127.0.0.1".into(),
                port: listener.local_addr().unwrap().port(),
            }],
            key: vec![17; subc_transport::KEY_LEN],
            daemon_id: [9; 16],
            pid: std::process::id(),
            // SDK route admission requires a version with cancellation support.
            daemon_ver: "0.39.0".into(),
        };
        connection_file::write_atomic(&path, &info).unwrap();
        let value = Arc::new(Mutex::new(listing(&["openai"], Some("pro_200"), Some(100))));
        let requests = Arc::new(Mutex::new(Vec::new()));
        let watchers = Arc::new(Mutex::new(Vec::<mpsc::UnboundedSender<Value>>::new()));
        let (v, r, w) = (value.clone(), requests.clone(), watchers.clone());
        let (release, mut released) = tokio::sync::oneshot::channel();
        let thread = std::thread::spawn(move || {
            tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap().block_on(async {
                let listener = tokio::net::TcpListener::from_std(listener).unwrap();
                loop { tokio::select! {
                    _ = &mut released => break,
                    accepted = listener.accept() => {
                        let (mut stream,_) = accepted.unwrap();
                        let (v,r,w,info) = (v.clone(),r.clone(),w.clone(),info.clone());
                        tokio::spawn(async move {
                            if subc_transport::auth::authenticate_server(&mut stream,&info.key,&info.daemon_id,&info.daemon_ver,BUDGET).await.is_err() { return; }
                            while let Ok(Some(frame)) = read_frame(&mut stream).await {
                                if frame.header.ty != FrameType::Request { continue; }
                                let request: Value = serde_json::from_slice(&frame.body).unwrap();
                                r.lock().unwrap().push(request.clone());
                                let (kind,answer) = if request["op"] == "server.describe" {
                                    (FrameType::Error,json!({"code":"unknown_op","message":"fixture has no description"}))
                                } else if request["op"] == "route.open" {
                                    assert!(request.get("consumer_identity").is_none());
                                    (FrameType::Response,json!({"op":"route.open","route_channel":7,"route_epoch":1}))
                                } else if request["method"] == "credential.list_scoped" {
                                    assert_eq!(request["params"],json!({}));
                                    (FrameType::Response,v.lock().unwrap().clone())
                                } else {
                                    assert_eq!(request["method"],"auth.watch_scoped", "unexpected fixture request: {request}");
                                    if unsupported { (FrameType::Error,json!({"code":"unknown_method","message":"old vault"})) }
                                    else {
                                        let (sender,mut notices) = mpsc::unbounded_channel();
                                        w.lock().unwrap().push(sender);
                                        let mut seq = 1;
                                        let mut next = json!({"kind":"changed","epoch":"fixture-epoch","seq":seq,"view":"view-1","keys":"keys-1"});
                                        loop {
                                            let notice = Frame::build(FrameType::StreamData,Flags::new(false,Priority::Passive,false),7,1,frame.header.corr,serde_json::to_vec(&next).unwrap()).unwrap();
                                            if write_frame(&mut stream,&notice).await.is_err() { return; }
                                            let Some(_) = notices.recv().await else { return; };
                                            seq += 1;
                                            next = json!({"kind":"changed","epoch":"fixture-epoch","seq":seq,"view":format!("view-{seq}"),"keys":format!("keys-{seq}")});
                                        }
                                    }
                                };
                                let response = Frame::build(kind,frame.header.flags,frame.header.channel,frame.header.epoch,frame.header.corr,serde_json::to_vec(&answer).unwrap()).unwrap();
                                if write_frame(&mut stream,&response).await.is_err() { return; }
                            }
                        });
                    }
                } }
            });
        });
        Self {
            _directory: directory,
            access: Access {
                path,
                module_id: "astrocyte".into(),
            },
            value,
            requests,
            watchers,
            _server: crate::test_support::Background::new("vault fixture", thread, move || {
                let _ = release.send(());
            }),
        }
    }

    fn count(&self, method: &str) -> usize {
        self.requests
            .lock()
            .unwrap()
            .iter()
            .filter(|request| request["method"] == method)
            .count()
    }
}

#[test]
fn vault_watch_notice_is_applied_on_next_full_tick_without_restart() {
    let peer = Peer::start(false);
    let state = test_state();
    ingest(&state, 10);
    state.install_quota_bus_access(peer.access.path.clone(), peer.access.module_id.clone());
    state.acknowledge_module_hello();
    let mut stage = Stage::new(Arc::new(AtomicBool::new(false)));
    let prices = Prices(vec![("pro_200", 20_000), ("plus", 2_000)]);
    stage.tick(&state, Some(&prices), 101);
    // The first tick can already apply the initial list, when it arrives
    // before the tick takes the reader's results.
    crate::test_support::wait_until("initial vault list", || {
        !stage.reader.snapshots.lock().unwrap().is_empty() || !rows(&state).is_empty()
    });
    stage.tick(&state, Some(&prices), 101);
    assert_eq!(rows(&state)[0].0, "openai/pro_200");
    crate::test_support::wait_until("vault watch", || !peer.watchers.lock().unwrap().is_empty());
    *peer.value.lock().unwrap() = listing(&["openai"], Some("plus"), Some(200));
    for watcher in peer.watchers.lock().unwrap().iter() {
        watcher.send(Value::Null).unwrap();
    }
    crate::test_support::wait_until("changed vault list", || {
        stage
            .reader
            .snapshots
            .lock()
            .unwrap()
            .iter()
            .any(|snapshot| {
                snapshot.as_ref().is_ok_and(|plans| {
                    plans
                        .plans
                        .iter()
                        .any(|plan| plan.plan_key.as_deref() == Some("openai/plus"))
                })
            })
    });
    assert_eq!(rows(&state).len(), 1, "reader never records ledger rows");
    stage.tick(&state, Some(&prices), 201);
    assert_eq!(rows(&state)[0].2, Some(200));
    assert_eq!(rows(&state)[1].0, "openai/plus");
    assert_eq!(peer.count("credential.get_scoped"), 0);
    stage.join();
}

#[test]
fn regression_vault_failed_watch_reread_retries_on_full_tick() {
    let peer = Peer::start(false);
    let state = test_state();
    state.install_quota_bus_access(peer.access.path.clone(), peer.access.module_id.clone());
    state.acknowledge_module_hello();
    let reader = Reader::start(Arc::new(AtomicBool::new(false)));
    // A tick sends to the reader before it takes the results, so the first
    // list can come back in this tick's own batch. Count it rather than drop it.
    let first_batch = reader.tick(&state).len();
    crate::test_support::wait_until("initial vault list and watch notice", || {
        first_batch + reader.snapshots.lock().unwrap().len() >= 2
    });
    let mut invalid = listing(&["openai"], Some("plus"), Some(200));
    invalid["result"]["grant_tuples"] = json!([]);
    *peer.value.lock().unwrap() = invalid;
    peer.watchers.lock().unwrap()[0].send(Value::Null).unwrap();
    crate::test_support::wait_until("one failed reread", || {
        reader.snapshots.lock().unwrap().iter().any(Result::is_err)
    });
    *peer.value.lock().unwrap() = listing(&["openai"], Some("plus"), Some(200));
    // A tick sends to the reader before it takes the results, so this first
    // tick can return the failed reread and its successful retry together.
    // After a success the reader lists again only daily, so this batch must be
    // checked rather than dropped. Later ticks retry a list that failed; no
    // watch notice is sent from here on.
    let mut snapshots = reader.tick(&state);
    assert!(snapshots.iter().any(Result::is_err));
    let mut failures = Vec::new();
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(60);
    loop {
        let mut listed = false;
        for result in snapshots {
            match result {
                Ok(listing) => {
                    listed |= listing
                        .plans
                        .iter()
                        .any(|plan| plan.plan_key.as_deref() == Some("openai/plus"));
                }
                Err(error) => failures.push(error),
            }
        }
        if listed {
            break;
        }
        // Name what the retries returned, so a slow Windows run can be read.
        assert!(
            std::time::Instant::now() < deadline,
            "no successful list within 60s; {} failed lists, last: {:?}; requests seen: {}",
            failures.len(),
            failures.last(),
            peer.requests.lock().unwrap().len(),
        );
        std::thread::sleep(std::time::Duration::from_millis(50));
        snapshots = reader.tick(&state);
    }
    assert_eq!(peer.count("auth.watch_scoped"), 1);
    reader.join();
}

#[test]
fn vault_closed_watch_reopens_and_lists_once_before_the_next_full_tick() {
    let peer = Peer::start(false);
    let state = test_state();
    state.install_quota_bus_access(peer.access.path.clone(), peer.access.module_id.clone());
    state.acknowledge_module_hello();
    let reader = Reader::start(Arc::new(AtomicBool::new(false)));
    // The only tick in this test: everything after it happens between ticks.
    let mut snapshots = reader.tick(&state);
    let mut wait_for = |what, done: &dyn Fn(&[Snapshot]) -> bool| {
        crate::test_support::wait_until(what, || {
            snapshots.extend(std::mem::take(&mut *reader.snapshots.lock().unwrap()));
            done(&snapshots)
        });
    };
    // One list from the tick, one from the notice that opens the watch.
    wait_for("initial lists", &|snapshots| snapshots.len() == 2);

    // Dropping the sender makes the peer close the watch's connection.
    peer.watchers.lock().unwrap().remove(0);
    wait_for("lists after the watch reopened", &|snapshots| {
        snapshots.len() == 4
    });
    assert_eq!(peer.count("auth.watch_scoped"), 2);

    peer.watchers.lock().unwrap().remove(0);
    wait_for("second close reported", &|snapshots| snapshots.len() == 5);
    assert_eq!(
        peer.count("auth.watch_scoped"),
        2,
        "reopened again before a tick"
    );
    assert!(snapshots[..4].iter().all(Result::is_ok));
    assert!(snapshots[4].is_err());
    reader.join();
}

/// A changed trust period is the only prompt: the watch sends no notice and no
/// full tick follows the first.
#[test]
fn vault_lists_again_and_applies_it_right_after_a_catalog_trust_refresh() {
    struct NoCatalog;
    impl astrocyte_core::catalog_client::CatalogConnection for NoCatalog {
        fn catalog_status(
            &self,
            _: fusiform_protocol::StatusRequest,
        ) -> Result<fusiform_protocol::StatusResponse, CatalogCallError> {
            unreachable!("the trust file is present")
        }
        fn catalog_get(
            &self,
            _: fusiform_protocol::CatalogGetRequest,
        ) -> Result<fusiform_protocol::CatalogGetResponse, CatalogCallError> {
            unreachable!("only trust is checked")
        }
    }
    let peer = Peer::start(false);
    peer.value.lock().unwrap()["result"]["credentials"][0]["charge_basis"] = json!("metered_api");
    peer.value.lock().unwrap()["result"]["credentials"][0]["charge_basis_source"] = json!("method");
    let state = test_state();
    let directory = tempfile::tempdir().unwrap();
    let trust_file = fusiform_protocol::catalog_trust_path(directory.path());
    std::fs::create_dir_all(trust_file.parent().unwrap()).unwrap();
    let verified =
        include_bytes!("../test-vectors/fusiform-catalog-trust-v1/verified-file.json").as_slice();
    let recovered =
        include_bytes!("../test-vectors/fusiform-catalog-trust-v1/recovered-file.json").as_slice();
    std::fs::write(&trust_file, verified).unwrap();
    state
        .configure_catalog_trust(directory.path(), Arc::new(NoCatalog))
        .unwrap();
    state.install_quota_bus_access(peer.access.path.clone(), peer.access.module_id.clone());
    state.acknowledge_module_hello();
    let mut stage = Stage::new(Arc::new(AtomicBool::new(false)));
    stage.tick(&state, None, 101);
    // One list from the tick, one from the notice that opens the watch.
    crate::test_support::wait_until("initial lists applied", || {
        let snapshots = stage.reader.take();
        stage.apply(&state, snapshots, None, 101);
        state.catalog_trust().vault_listed() && peer.count("credential.list_scoped") == 2
    });
    let usable = || state.vault_answer("oauth:login").unwrap().usable();
    assert!(usable().is_some());

    std::fs::write(&trust_file, recovered).unwrap();
    state.catalog_trust().expire_check_for_test();
    assert_eq!(state.check_catalog_trust(), None);
    assert!(usable().is_none());
    crate::test_support::wait_until("answers listed again", || {
        stage.between_ticks(&state, None, 102);
        usable().is_some()
    });
    assert_eq!(peer.count("credential.list_scoped"), 3);
    assert!(!state.vault_answers_retired());
    assert!(state.with_conn(load_vault_answers).unwrap()["oauth:login"]
        .usable()
        .is_some());
    stage.join();
}

#[test]
fn vault_unknown_watch_method_polls_only_on_full_ticks() {
    let peer = Peer::start(true);
    let state = test_state();
    state.install_quota_bus_access(peer.access.path.clone(), peer.access.module_id.clone());
    state.acknowledge_module_hello();
    let reader = Reader::start(Arc::new(AtomicBool::new(false)));
    let wait_for_list = |mut snapshots: Vec<Snapshot>, what| {
        crate::test_support::wait_until(what, || {
            snapshots.extend(std::mem::take(&mut *reader.snapshots.lock().unwrap()));
            !snapshots.is_empty()
        });
        assert_eq!(snapshots.len(), 1, "{what} returned extra snapshots");
        if let Err(code) = &snapshots[0] {
            panic!("{what} returned {code}");
        }
    };
    // The reader can publish the list before tick finishes draining snapshots.
    wait_for_list(reader.tick(&state), "initial list completed");
    // A request seen by the peer does not mean the reader has handled its refusal.
    crate::test_support::wait_until("reader switched to full-tick polling", || {
        reader.entered_polling.load(Ordering::Acquire)
    });
    assert_eq!(peer.count("credential.list_scoped"), 1);
    wait_for_list(reader.tick(&state), "full-tick poll");
    assert_eq!(peer.count("credential.list_scoped"), 2);
    assert_eq!(peer.count("auth.watch_scoped"), 1);
    assert_eq!(peer.count("credential.get_scoped"), 0);
    reader.join();
}

#[test]
fn vault_shared_account_uses_latest_record_without_tick_order_churn() {
    let state = test_state();
    ingest(&state, 10);
    let prices = Prices(vec![("pro_200", 20_000), ("plus", 2_000)]);
    let mut older = snapshot("pro_200", 100).unwrap().plans.remove(0);
    older.credential_id = "old-login".into();
    let current = snapshot("plus", 200).unwrap().plans.remove(0);
    let mut stage = stage();
    stage.apply(
        &state,
        vec![Ok(Listing {
            trust_epoch: 0,
            ids: BTreeSet::new(),
            plans: vec![older.clone(), current.clone()],
            charge_bases: BTreeMap::new(),
            month: "1970-01".into(),
            listed_at_ms: 201,
            invalid_allowances: Vec::new(),
            invalid_plan_tier_since: Vec::new(),
            start_date_unspecified: Vec::new(),
        })],
        Some(&prices),
        201,
    );
    let expected = rows(&state);
    for plans in [vec![current.clone(), older.clone()], vec![older, current]] {
        stage.apply(
            &state,
            vec![Ok(Listing {
                trust_epoch: 0,
                ids: BTreeSet::new(),
                plans,
                charge_bases: BTreeMap::new(),
                month: "1970-01".into(),
                listed_at_ms: 202,
                invalid_allowances: Vec::new(),
                invalid_plan_tier_since: Vec::new(),
                start_date_unspecified: Vec::new(),
            })],
            Some(&prices),
            202,
        );
        assert_eq!(rows(&state), expected);
    }
    assert_eq!(expected[0].0, "openai/plus");
    assert_eq!(
        report(&state)["vault_record_differences"][0]["winning_plan"],
        "openai/plus"
    );
    assert_eq!(
        state
            .with_conn(|conn| conn
                .query_row("SELECT count(*) FROM vault_plan_history", [], |row| row
                    .get::<_, i64>(0))
                .map_err(|error| error.to_string()))
            .unwrap(),
        2
    );
}

/// Every start reads the vault once before the daemon has verified this
/// process, is refused, and reads again at once. By the next tick both answers
/// are there, and nothing is wrong any more.
#[test]
fn vault_failure_that_a_later_listing_made_good_is_no_warning() {
    let state = test_state();
    let refused = || Err("list_grant_missing".to_string());
    let (listener, problems) = crate::test_support::listen_to_problems();
    let mut stage = stage();
    let prices = Prices(vec![("pro_200", 20_000)]);
    let made_good = vec![refused(), snapshot("pro_200", 100)];
    stage.apply(&state, made_good, Some(&prices), 101);
    assert_eq!(*problems.lock().unwrap(), Vec::<String>::new());
    assert_eq!(report(&state)["vault_read_status"]["status"], "available");

    let failed_since = vec![snapshot("pro_200", 100), refused()];
    stage.apply(&state, failed_since, Some(&prices), 102);
    drop(listener);
    assert_eq!(problems.lock().unwrap().len(), 1);
    assert_eq!(
        report(&state)["vault_read_status"],
        json!({"status":"unavailable","reason":"list_grant_missing"})
    );
}

#[test]
fn vault_chatgpt_mismatch_report_joins_the_exact_credential() {
    let state = test_state();
    ingest(&state, 10);
    for (id, credential, account) in [
        ("wrong", "oauth:login", "other-account"),
        ("unrelated", "other-login", "unrelated-account"),
    ] {
        ops::dispatch(&state,ops::OP_EVENT_INGEST,json!({"producer":"broca","producer_lineage":"lineage","producer_ref":id,
            "provider":"openai","account_ref":account,"auth_selection":credential,"occurred_at_ms":20,
            "charge_basis":"subscription_included","measurements":[]})).unwrap();
    }
    // The check reads the hourly summaries.
    refresher::rebuild_summaries_for_test(&state);
    stage().apply(
        &state,
        vec![snapshot("pro_200", 100)],
        Some(&Prices(vec![("pro_200", 20_000)])),
        101,
    );
    assert_eq!(
        report(&state)["chatgpt_account_mismatches"],
        json!([{"credential_id":"oauth:login","account_id":"acct","account_refs":["other-account"]}])
    );
}

#[test]
fn vault_missing_catalog_keeps_raw_unpriced_key_and_available_vault_status() {
    let state = test_state();
    ingest(&state, 10);
    stage().apply(&state, vec![snapshot("pro_200", 100)], None, 101);
    assert!(rows(&state).is_empty());
    assert_eq!(
        report(&state)["unpriced_plans"][0]["plan_key"],
        "openai/pro_200"
    );
    assert_eq!(report(&state)["vault_read_status"]["status"], "available");
    assert_eq!(report(&state)["plan_price_status"], "unavailable");
}

#[test]
fn vault_annual_non_usd_and_zero_sourced_prices_use_existing_ledger_rules() {
    struct SourcedAmount {
        minor: i64,
        exponent: i32,
        currency: &'static str,
        period: &'static str,
    }
    impl PlanPriceSource for SourcedAmount {
        fn plan_prices(
            &self,
            request: PlanPricesRequest,
        ) -> Result<PlanPricesResponse, CatalogCallError> {
            let mut response = Prices(vec![("pro_200", self.minor)]).plan_prices(request)?;
            response.prices[0].price = Some(PlanAmount {
                minor_units: self.minor,
                exponent: self.exponent,
                currency: self.currency.into(),
                period: self.period.into(),
            });
            Ok(response)
        }
    }
    for (amount, minor, exponent) in [
        (
            SourcedAmount {
                minor: 12_345,
                exponent: 2,
                currency: "EUR",
                period: "year",
            },
            12_345,
            2,
        ),
        (
            SourcedAmount {
                minor: 0,
                exponent: 2,
                currency: "USD",
                period: "month",
            },
            0,
            0,
        ),
        (
            SourcedAmount {
                minor: 2,
                exponent: -2,
                currency: "JPY",
                period: "month",
            },
            200,
            0,
        ),
        (
            SourcedAmount {
                minor: 12_300,
                exponent: 11,
                currency: "USD",
                period: "month",
            },
            123,
            9,
        ),
    ] {
        let state = test_state();
        ingest(&state, 10);
        stage().apply(&state, vec![snapshot("pro_200", 100)], Some(&amount), 101);
        let stored: (i64,u32,String,String) = state.with_conn(|conn|conn.query_row(
            "SELECT recurring_cost_minor,amount_exponent,currency,period FROM credential_subscription",[],
            |row|Ok((row.get(0)?,row.get(1)?,row.get(2)?,row.get(3)?))).map_err(|error|error.to_string())).unwrap();
        assert_eq!(
            stored,
            (
                minor,
                exponent,
                amount.currency.into(),
                amount.period.into()
            )
        );
        assert_eq!(report(&state)["unpriced_plans"], json!([]));
    }
}

/// A listing of key-only credentials (no account id) on `openai`, each with an
/// operator-set tier observed at `observed` and no start date.
fn key_only_listing(credentials: &[(&str, &str)], observed: i64) -> Value {
    let rows: Vec<Value> = credentials
        .iter()
        .map(|(id, tier)| {
            json!({"id":id,"categories":["llm-provider"],"type":"oauth","serves":[],
                "provider_ids":["openai"],"state":"active","record_version":1,"operations":["list"],
                "account_id":null,"plan_tier":tier,"plan_tier_source":"operator",
                "plan_tier_observed_at_ms":observed})
        })
        .collect();
    json!({"result":{"credentials":rows,"grants":1,
        "grant_tuples":[{"selector_kind":"category","selector":"llm-provider","operation":"list"}],
        "view":"opaque"}})
}

fn exact_listing(credentials: &[(&str, &str)], observed: i64) -> Value {
    let mut reply = key_only_listing(credentials, observed);
    let grants: Vec<Value> = credentials
        .iter()
        .map(|(id, _)| json!({"selector_kind":"exact","selector":id,"operation":"list"}))
        .collect();
    reply["result"]["grants"] = json!(grants.len());
    reply["result"]["grant_tuples"] = json!(grants);
    reply
}

/// Records an account-less subscription call with the stated credential facts,
/// the way the BROCA store reader does: `resolved_credential` is not part of the
/// pushed ingest operation's schema.
fn ingest_key(
    state: &SharedState,
    reference: &str,
    at: i64,
    auth_selection: Option<&str>,
    resolved_credential: Option<&str>,
) -> String {
    let mut request: astrocyte_core::ingest::EventRecordRequest = serde_json::from_value(json!({
        "producer":"broca","producer_lineage":"lineage","producer_ref":reference,
        "provider":"openai","auth_selection":auth_selection,
        "occurred_at_ms":at,"charge_basis":"subscription_included","measurements":[{"role":"input",
            "unit":"token","kind":"raw","source":"usage","quantity_units":10,"quantity_exponent":0}]
    }))
    .unwrap();
    request.resolved_credential = resolved_credential.map(str::to_string);
    state
        .ordered_tail_write(|tx| {
            let outcome = astrocyte_core::ingest::record_event_in_tx(
                tx,
                &request,
                at,
                astrocyte_core::ingest::DeliveryPath::Pushed,
            )
            .map_err(|error| format!("{error:?}"))?;
            Ok((outcome.event_id, true))
        })
        .unwrap()
}

type CredentialRow = (String, String, i64, Option<i64>, i64, Option<String>);

fn credential_plans(state: &SharedState) -> Vec<CredentialRow> {
    state.with_conn(|conn| conn.prepare("SELECT credential_ref,plan_name,effective_from_ms,effective_to_ms,recurring_cost_minor,operator FROM credential_subscription ORDER BY credential_ref,effective_from_ms")
        .and_then(|mut stmt| stmt.query_map([], |row| Ok((row.get(0)?,row.get(1)?,row.get(2)?,row.get(3)?,row.get(4)?,row.get(5)?)))?.collect()).map_err(|e|e.to_string())).unwrap()
}

#[test]
fn vault_exact_list_grants_record_both_plans() {
    let state = test_state();
    ingest_key(&state, "first", 10, Some("apikey:one"), None);
    ingest_key(&state, "second", 20, Some("apikey:two"), None);
    let mut stage = stage();
    stage.apply(
        &state,
        vec![decode_listing(
            exact_listing(&[("apikey:one", "go"), ("apikey:two", "pro")], 100),
            101,
        )],
        Some(&Prices(vec![("go", 1_000), ("pro", 3_000)])),
        101,
    );
    assert_eq!(
        credential_plans(&state),
        vec![
            (
                "apikey:one".into(),
                "openai/go".into(),
                10,
                None,
                1_000,
                Some("vault".into()),
            ),
            (
                "apikey:two".into(),
                "openai/pro".into(),
                20,
                None,
                3_000,
                Some("vault".into()),
            ),
        ]
    );
}

#[test]
fn vault_exact_grant_requires_list_operation() {
    let state = test_state();
    ingest_key(&state, "call", 10, Some("apikey:one"), None);
    let mut stage = stage();
    let prices = Prices(vec![("go", 1_000)]);
    let list_reply = exact_listing(&[("apikey:one", "go")], 100);
    let mut read_reply = list_reply.clone();
    read_reply["result"]["grant_tuples"][0]["operation"] = json!("read");
    stage.apply(
        &state,
        vec![decode_listing(read_reply, 101)],
        Some(&prices),
        101,
    );
    assert_eq!(
        state.vault_report()["vault_read_status"],
        json!({"status":"unavailable","reason":"list_grant_missing"})
    );
    assert!(credential_plans(&state).is_empty());

    stage.apply(
        &state,
        vec![decode_listing(list_reply, 102)],
        Some(&prices),
        102,
    );
    assert_eq!(
        credential_plans(&state).len(),
        1,
        "the list grant allows the plan"
    );
}

#[test]
fn vault_exact_list_does_not_close_omitted_credential_plan() {
    let state = test_state();
    ingest_key(&state, "first", 10, Some("apikey:one"), None);
    ingest_key(&state, "second", 20, Some("apikey:two"), None);
    let mut stage = stage();
    let prices = Prices(vec![("go", 1_000), ("pro", 3_000)]);
    stage.apply(
        &state,
        vec![decode_listing(
            key_only_listing(&[("apikey:one", "go"), ("apikey:two", "go")], 100),
            101,
        )],
        Some(&prices),
        101,
    );
    let before = credential_plans(&state);
    assert_eq!(before.len(), 2);
    assert_eq!(before[0].3, None);

    stage.apply(
        &state,
        vec![decode_listing(
            exact_listing(&[("apikey:two", "pro")], 200),
            201,
        )],
        Some(&prices),
        201,
    );
    let mut closed = before[1].clone();
    closed.3 = Some(200);
    assert_eq!(
        credential_plans(&state),
        vec![
            before[0].clone(),
            closed,
            (
                "apikey:two".into(),
                "openai/pro".into(),
                200,
                None,
                3_000,
                Some("vault".into()),
            ),
        ]
    );
}

/// The outcome and unpriced reason of the event's current charge head.
fn head(state: &SharedState, event_id: &str) -> (String, Option<String>) {
    state.with_conn(|conn| conn.query_row(
        "SELECT outcome,unpriced_reason FROM priced_charge h WHERE event_key=(SELECT event_key FROM usage_event WHERE event_id=?1) AND NOT EXISTS(SELECT 1 FROM priced_charge n WHERE n.supersedes=h.charge_key)",
        [event_id],|row|Ok((row.get(0)?,row.get(1)?))).map_err(|e|e.to_string())).unwrap()
}

type ChargeRow = (
    i64,
    String,
    String,
    Option<String>,
    Option<i64>,
    Option<i64>,
);

/// Every charge row, in insertion order: key, event, outcome, reason, money, superseded key.
fn charge_rows(state: &SharedState) -> Vec<ChargeRow> {
    state.with_conn(|conn| conn.prepare("SELECT p.charge_key,e.event_id,p.outcome,p.unpriced_reason,p.charge_nanos,p.supersedes FROM priced_charge p JOIN usage_event e ON e.event_key=p.event_key ORDER BY p.charge_key")
        .and_then(|mut stmt| stmt.query_map([], |row| Ok((row.get(0)?,row.get(1)?,row.get(2)?,row.get(3)?,row.get(4)?,row.get(5)?)))?.collect()).map_err(|e|e.to_string())).unwrap()
}

#[test]
fn vault_key_only_plan_covers_past_calls_by_paying_credential() {
    let state = test_state();
    let direct = ingest_key(&state, "direct", 10, Some("apikey:ollama"), None);
    let resolved = ingest_key(
        &state,
        "resolved",
        20,
        Some("apikey:routing"),
        Some("apikey:ollama"),
    );
    let differs = ingest_key(
        &state,
        "differs",
        30,
        Some("apikey:ollama"),
        Some("apikey:other"),
    );
    let anonymous = ingest_key(&state, "anonymous", 40, None, None);
    refresher::run_pricing_pass(&state, 500, &AtomicBool::new(false)).unwrap();
    let uncovered = (
        "unpriced".to_string(),
        Some("no_subscription_in_force".to_string()),
    );
    for id in [&direct, &resolved, &differs, &anonymous] {
        assert_eq!(head(&state, id), uncovered, "{id} before the plan");
    }
    let before = charge_rows(&state);

    let mut stage = stage();
    stage.apply(
        &state,
        vec![decode_listing(
            key_only_listing(&[("apikey:ollama", "go")], 100),
            101,
        )],
        Some(&Prices(vec![("go", 1_000)])),
        101,
    );
    refresher::run_pricing_pass(&state, 500, &AtomicBool::new(false)).unwrap();

    let covered = ("covered".to_string(), None);
    assert_eq!(
        head(&state, &direct),
        covered,
        "auth_selection names the plan"
    );
    assert_eq!(
        head(&state, &resolved),
        covered,
        "resolved_credential names the plan"
    );
    assert_eq!(
        head(&state, &differs),
        uncovered,
        "resolved_credential wins over auth_selection"
    );
    assert_eq!(
        head(&state, &anonymous),
        uncovered,
        "no credential, no plan"
    );
    // The plan starts at the credential's first call and stays out of the
    // account ledger.
    assert_eq!(
        credential_plans(&state),
        vec![(
            "apikey:ollama".into(),
            "openai/go".into(),
            10,
            None,
            1_000,
            Some("vault".into())
        )]
    );
    assert!(rows(&state).is_empty());
    // The backfill appended one new head per covered call; every earlier row
    // is unchanged, and the new heads charge nothing.
    let after = charge_rows(&state);
    assert_eq!(&after[..before.len()], &before[..]);
    let appended = &after[before.len()..];
    assert_eq!(appended.len(), 2, "{appended:?}");
    for row in appended {
        assert!(row.1 == direct || row.1 == resolved, "{row:?}");
        assert_eq!(row.2, "covered");
        assert_eq!(row.4, Some(0));
        let superseded = before.iter().find(|old| Some(old.0) == row.5).unwrap();
        assert_eq!(superseded.1, row.1);
    }
    let money = |rows: &[ChargeRow]| rows.iter().filter_map(|row| row.4).sum::<i64>();
    assert_eq!(money(&after), money(&before));

    let report = report(&state);
    assert_eq!(report["rows"], json!([]));
    assert_eq!(report["credential_rows"].as_array().unwrap().len(), 1);
    let row = &report["credential_rows"][0];
    assert_eq!(row["provider"], "openai");
    assert_eq!(row["credential_ref"], "apikey:ollama");
    assert_eq!(row["covered_events"], 2);
    assert_eq!(report["coverage"]["events_covered_by_credential"], 2);
    assert_eq!(report["coverage"]["events_unpriced"], 2);
    assert_eq!(report["coverage"]["events_without_account"], 4);
}

#[test]
fn vault_key_only_tier_change_closes_and_opens_at_effective_time() {
    let state = test_state();
    ingest_key(&state, "call", 10, Some("apikey:ollama"), None);
    let prices = Prices(vec![("go", 1_000), ("pro", 3_000)]);
    let mut stage = stage();
    for (tier, observed) in [("go", 100), ("pro", 200)] {
        stage.apply(
            &state,
            vec![decode_listing(
                key_only_listing(&[("apikey:ollama", tier)], observed),
                observed + 1,
            )],
            Some(&prices),
            observed + 1,
        );
    }
    assert_eq!(
        credential_plans(&state),
        vec![
            (
                "apikey:ollama".into(),
                "openai/go".into(),
                10,
                Some(200),
                1_000,
                Some("vault".into())
            ),
            (
                "apikey:ollama".into(),
                "openai/pro".into(),
                200,
                None,
                3_000,
                Some("vault".into())
            ),
        ]
    );
}

#[test]
fn vault_regression_same_key_price_change_appends_a_fee_interval() {
    struct DatedPrices;
    impl PlanPriceSource for DatedPrices {
        fn plan_prices(
            &self,
            request: PlanPricesRequest,
        ) -> Result<PlanPricesResponse, CatalogCallError> {
            let mut response = Prices(vec![("go", 1_000), ("go", 2_000)]).plan_prices(request)?;
            response.prices[1].boundary_at_ms = 200;
            Ok(response)
        }
    }
    let state = test_state();
    ingest_key(&state, "first-call", 10, Some("apikey:kimi"), None);
    let mut stage = stage();
    stage.apply(
        &state,
        vec![decode_listing(
            key_only_listing(&[("apikey:kimi", "go")], 100),
            101,
        )],
        Some(&DatedPrices),
        101,
    );
    assert_eq!(
        credential_plans(&state),
        vec![(
            "apikey:kimi".into(),
            "openai/go".into(),
            10,
            None,
            1_000,
            Some("vault".into())
        )]
    );
    for now in [DAY_MS + 101, 2 * DAY_MS + 101] {
        stage.apply(&state, vec![], Some(&DatedPrices), now);
        assert_eq!(
            credential_plans(&state),
            vec![
                (
                    "apikey:kimi".into(),
                    "openai/go".into(),
                    10,
                    Some(200),
                    1_000,
                    Some("vault".into())
                ),
                (
                    "apikey:kimi".into(),
                    "openai/go".into(),
                    200,
                    None,
                    2_000,
                    Some("vault".into())
                )
            ]
        );
    }
}

#[test]
fn vault_regression_first_seed_confirmation_reconciles_before_daily_tick() {
    let state = test_state();
    state
        .ordered_tail_write(|tx| {
            vault_plan::append_in_tx(
                tx,
                &VaultPlan {
                    credential_id: "apikey:kimi".into(),
                    provider: Some("openai".into()),
                    account_id: None,
                    person_id: None,
                    plan_tier: Some("go".into()),
                    plan_key: Some("openai/go".into()),
                    source: "config".into(),
                    effective_from_ms: 0,
                    observed_at_ms: 1,
                },
            )
            .map_err(|err| err.to_string())
            .map(|changed| ((), changed))
        })
        .unwrap();
    let event = ingest_key(&state, "first-call", 10, Some("apikey:kimi"), None);
    let stop = AtomicBool::new(false);
    let prices = Prices(vec![("go", 1_000)]);
    let mut stage = stage();
    stage.apply(
        &state,
        vec![decode_listing(key_only_listing(&[], 100), 101)],
        Some(&prices),
        101,
    );
    assert!(credential_plans(&state).is_empty());
    refresher::run_pricing_pass(&state, 500, &stop).unwrap();
    assert_eq!(
        head(&state, &event),
        ("unpriced".into(), Some("no_subscription_in_force".into()))
    );

    stage.apply(
        &state,
        vec![decode_listing(
            key_only_listing(&[("apikey:kimi", "go")], 200),
            201,
        )],
        Some(&prices),
        201,
    );
    refresher::run_pricing_pass(&state, 500, &stop).unwrap();
    assert_eq!(head(&state, &event), ("covered".into(), None));
    assert_eq!(
        credential_plans(&state),
        vec![(
            "apikey:kimi".into(),
            "openai/go".into(),
            10,
            None,
            1_000,
            Some("vault".into())
        )]
    );
    let history = state
        .with_conn(|conn| vault_plan::latest(conn, "apikey:kimi").map_err(|err| err.to_string()))
        .unwrap()
        .unwrap();
    assert_eq!(
        history.source, "config",
        "confirmation does not append history"
    );
}

#[test]
fn vault_config_seed_counts_only_when_the_vault_states_the_same_tier() {
    let state = test_state();
    state
        .with_conn(|conn| {
            let tx = conn.unchecked_transaction().map_err(|e| e.to_string())?;
            for credential in ["apikey:kimi", "apikey:opencode"] {
                vault_plan::append_in_tx(
                    &tx,
                    &VaultPlan {
                        credential_id: credential.into(),
                        provider: Some("openai".into()),
                        account_id: None,
                        person_id: None,
                        plan_tier: Some("go".into()),
                        plan_key: Some("openai/go".into()),
                        source: "config".into(),
                        effective_from_ms: 0,
                        observed_at_ms: 1,
                    },
                )
                .map_err(|e| e.to_string())?;
            }
            tx.commit().map_err(|e| e.to_string())
        })
        .unwrap();
    let kimi = ingest_key(
        &state,
        "kimi",
        10,
        Some("apikey:kimi-code-plan-global"),
        Some("apikey:kimi"),
    );
    let opencode = ingest_key(&state, "opencode", 15, Some("apikey:opencode"), None);
    refresher::run_pricing_pass(&state, 500, &AtomicBool::new(false)).unwrap();

    // The vault states kimi's seeded tier with no start date; it does not
    // list opencode, so nothing confirms that seed.
    let mut stage = stage();
    stage.apply(
        &state,
        vec![decode_listing(
            key_only_listing(&[("apikey:kimi", "go")], 100),
            101,
        )],
        Some(&Prices(vec![("go", 1_000)])),
        101,
    );
    let history: Vec<String> = state
        .with_conn(|conn| {
            conn.prepare("SELECT source FROM vault_plan_history ORDER BY history_id")
                .and_then(|mut stmt| stmt.query_map([], |row| row.get(0))?.collect())
                .map_err(|e| e.to_string())
        })
        .unwrap();
    assert_eq!(
        history,
        vec!["config", "config"],
        "an unchanged tier with no start date appends no history row"
    );
    assert_eq!(
        credential_plans(&state),
        vec![(
            "apikey:kimi".into(),
            "openai/go".into(),
            10,
            None,
            1_000,
            Some("vault".into())
        )]
    );
    refresher::run_pricing_pass(&state, 500, &AtomicBool::new(false)).unwrap();
    assert_eq!(head(&state, &kimi), ("covered".into(), None));
    assert_eq!(
        head(&state, &opencode),
        ("unpriced".into(), Some("no_subscription_in_force".into()))
    );
}
