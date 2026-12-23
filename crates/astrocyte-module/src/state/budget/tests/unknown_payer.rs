//! `unknown_payer` in `spend.limits.status`, from recorded calls to the reply.

use std::fmt::Write as _;

use astrocyte_core::catalog_client::{CatalogCallError, CatalogConnection};
use astrocyte_core::charge_basis::{VaultAnswer, VaultBasis};
use astrocyte_core::fact::ChargeBasis;
use astrocyte_core::multiplier::PlanPriceSource;
use fusiform_protocol::{
    CatalogGetRequest, CatalogGetResponse, HistoryRequest, HistoryResponse, PlanPricesRequest,
    PlanPricesResponse, StatusRequest, StatusResponse,
};
use rusqlite::hooks::{AuthAction, Authorization};
use serde_json::Value;
use sha2::{Digest, Sha256};

use super::*;
use crate::ops::{dispatch_with_clock, OP_LIMITS_STATUS};
use crate::refresher::rebuild_summaries_for_test;

const NANO: &str = "apikey:nano-gpt";
const WORK: &str = "apikey:my-provider:work";

struct Facts(PlanPricesResponse);

impl PlanPriceSource for Facts {
    fn plan_prices(&self, _: PlanPricesRequest) -> Result<PlanPricesResponse, CatalogCallError> {
        Ok(self.0.clone())
    }
}

/// Load catalog facts that say how API keys at `providers` are paid, and how
/// `plans` (provider and tier) are.
fn load_facts(state: &SharedState, providers: &[&str], plans: &[(&str, &str)]) {
    let mut reply: Value = serde_json::from_str(include_str!(
        "../../../../../astrocyte-core/test-vectors/fusiform-charge-basis-v2/synthetic-at-transition.json"
    ))
    .unwrap();
    let source = json!({"quote":"Synthetic rule.", "ref":"https://example.invalid/rule"});
    reply["charge_basis"] = providers
        .iter()
        .map(|provider| {
            json!({"auth_method":"apikey", "basis":"metered_api", "established_at_ms":1,
                "provider_id":provider, "source":source})
        })
        .collect();
    reply["plan_charge_basis"] = plans
        .iter()
        .map(|(provider, tier)| {
            json!({"tier":tier, "basis":"metered_api", "established_at_ms":1,
                "provider_id":provider, "source":source})
        })
        .collect();
    let version = state
        .charge_basis_cache()
        .snapshot()
        .map_or(1, |(version, _)| version + 1);
    state
        .refresh_charge_basis(&Facts(serde_json::from_value(reply).unwrap()), version)
        .unwrap();
}

fn answers(ids: &[&str]) -> BTreeMap<String, VaultAnswer> {
    ids.iter()
        .map(|id| {
            let decision = VaultBasis {
                basis: ChargeBasis::MeteredApi,
                source: None,
            };
            let answer = VaultAnswer {
                decision,
                allowance: None,
                retired: false,
            };
            ((*id).to_owned(), answer)
        })
        .collect()
}

/// A Tracker that has read the vault and the catalog, neither of which knows
/// how any key is paid.
fn tracker(zone_name: &str, now: i64) -> SharedState {
    let state = test_state();
    state.0.desired.write().unwrap().config.spend_limits =
        serde_json::from_value(json!({"time_zone": zone_name})).unwrap();
    state.reconcile_budget_at(now, zone(zone_name));
    state.apply_vault_listing(BTreeMap::new());
    load_facts(&state, &[], &[]);
    state
}

fn call(state: &SharedState, key: &str, provider: &str, at: i64) {
    static NEXT: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);
    let reference = NEXT.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    dispatch(
        state,
        OP_EVENT_INGEST,
        json!({"producer":"fixture", "producer_ref":format!("unknown-payer-{reference}"),
            "provider":provider, "model":"fixture", "auth_selection":key,
            "occurred_at_ms":at, "charge_basis":"unknown",
            "measurements":[{"role":"input", "unit":"token", "kind":"billed", "source":"fixture",
                "quantity_units":1_000, "quantity_exponent":0}]}),
    )
    .unwrap();
}

/// Build the hourly summaries and run a count that is due.
fn count(state: &SharedState, now: i64) {
    rebuild_summaries_for_test(state);
    state.count_unknown_payers_when_due(now, &mut Instant::now());
}

fn status(state: &SharedState, now: i64) -> Value {
    dispatch_with_clock(state, OP_LIMITS_STATUS, json!({}), || now).unwrap()
}

fn listed(state: &SharedState, now: i64) -> Option<Value> {
    status(state, now).get("unknown_payer").cloned()
}

fn row(key: &str, calls: i64) -> Value {
    json!({"credential_id":key, "calls_this_month":calls})
}

#[test]
fn unknown_payer_leaves_in_the_next_reply_after_the_vault_or_the_catalog_answers() {
    let state = tracker("UTC", NOW);
    call(&state, NANO, "nano-gpt", NOW - 2);
    call(&state, NANO, "nano-gpt", NOW - 1);
    call(&state, WORK, "my-provider", NOW - 1);
    assert_eq!(listed(&state, NOW), None, "nothing was counted yet");
    count(&state, NOW);
    let both = Some(json!([row(NANO, 2), row(WORK, 1)]));
    let first = status(&state, NOW);
    assert_eq!(first.get("unknown_payer").cloned(), both);

    // None of the steps below counts again.
    state.apply_vault_listing(answers(&[NANO]));
    let second = status(&state, NOW);
    assert_eq!(second["unknown_payer"], json!([row(WORK, 1)]));
    assert!(second["status_revision"].as_u64() > first["status_revision"].as_u64());

    load_facts(&state, &["my-provider"], &[]);
    assert_eq!(listed(&state, NOW), None);

    // An answer from before the catalog's trust changed doesn't decide a call,
    // so intake would wait instead of recording an unknown payer.
    load_facts(&state, &[], &[]);
    let mut old = answers(&[NANO]);
    old.values_mut().for_each(|answer| answer.retired = true);
    state.apply_vault_listing(old);
    assert_eq!(listed(&state, NOW), Some(json!([row(WORK, 1)])));

    state.apply_vault_listing(BTreeMap::new());
    assert_eq!(listed(&state, NOW), both);
}

/// The vault can name a key's plan without saying how the plan is paid. Then
/// intake asks the catalog about the plan.
#[test]
fn unknown_payer_leaves_in_the_next_reply_after_a_vault_listing_names_a_known_plan() {
    let state = tracker("UTC", NOW);
    call(&state, WORK, "my-provider", NOW - 1);
    count(&state, NOW);
    load_facts(&state, &[], &[("my-provider", "team")]);
    assert_eq!(listed(&state, NOW), Some(json!([row(WORK, 1)])));

    let never = Arc::new(std::sync::atomic::AtomicBool::new(false));
    crate::vault_source::Stage::new(never).apply_reply_for_test(
        &state,
        json!({"result":{"grants":1, "view":"opaque", "grant_tuples":[
                {"selector_kind":"category", "selector":"llm-provider", "operation":"list"}],
            "credentials":[{"id":WORK, "categories":["llm-provider"], "type":"apikey",
                "serves":[], "provider_ids":["my-provider"], "state":"active",
                "record_version":1, "operations":["list"], "plan_tier":"team",
                "plan_tier_since_ms":1}]}}),
        state.catalog_trust().epoch(),
    );
    assert_eq!(listed(&state, NOW), None);
}

/// The catalog judges a call by the provider it named, not by the one in the
/// key's id.
#[test]
fn unknown_payer_is_decided_for_each_provider_the_calls_named() {
    let state = tracker("UTC", NOW);
    let route = "apikey:pool-route";
    call(&state, route, "pool-route", NOW - 1);
    call(&state, route, "my-provider", NOW - 1);
    call(&state, route, "my-provider", NOW - 2);
    call(&state, "gateway:my-gateway", "my-provider", NOW - 1);
    count(&state, NOW);
    let gateway = row("gateway:my-gateway", 1);
    assert_eq!(listed(&state, NOW), Some(json!([row(route, 3), gateway])));
    load_facts(&state, &["my-provider"], &[]);
    assert_eq!(listed(&state, NOW), Some(json!([row(route, 1), gateway])));
    count(&state, NOW);
    assert_eq!(listed(&state, NOW), Some(json!([row(route, 1), gateway])));
    load_facts(&state, &["pool-route"], &[]);
    count(&state, NOW);
    assert_eq!(listed(&state, NOW), Some(json!([row(route, 2), gateway])));
}

#[test]
fn unknown_payer_never_lists_a_sign_in_or_another_id_form() {
    let state = tracker("UTC", NOW);
    for key in [
        "oauth:nano-gpt:login",
        "chatgpt:nano-gpt",
        "antigravity:nano-gpt:login",
        "cred-1",
        "apikey",
        "apikey:",
    ] {
        call(&state, key, "nano-gpt", NOW - 1);
    }
    count(&state, NOW);
    assert_eq!(listed(&state, NOW), None);
    let recorded: i64 = state
        .with_conn(|conn| {
            conn.query_row(
                "SELECT count(*) FROM usage_event WHERE charge_basis='unknown'",
                [],
                |row| row.get(0),
            )
            .map_err(|error| error.to_string())
        })
        .unwrap();
    assert_eq!(recorded, 6);
}

#[test]
fn unknown_payer_counts_only_the_local_month() {
    let new_york = |date: &str| {
        chrono::DateTime::parse_from_rfc3339(date)
            .unwrap()
            .timestamp_millis()
    };
    let february = new_york("2026-02-01T00:00:00-05:00");
    let march = new_york("2026-03-01T00:00:00-05:00");
    let now = new_york("2026-02-10T12:00:00-05:00");
    let state = tracker("America/New_York", now);
    call(&state, NANO, "nano-gpt", february - 1);
    // In UTC this is already February.
    call(&state, NANO, "nano-gpt", february - 5 * 3_600_000);
    call(&state, NANO, "nano-gpt", february);
    call(&state, NANO, "nano-gpt", now);
    // In UTC this is already March.
    call(&state, NANO, "nano-gpt", march - 1);
    call(&state, NANO, "nano-gpt", march);
    count(&state, now);
    assert_eq!(listed(&state, now), Some(json!([row(NANO, 3)])));
    assert_eq!(listed(&state, march - 1), Some(json!([row(NANO, 3)])));

    // The old count says nothing about the new month.
    assert_eq!(listed(&state, march), None);
    count(&state, march);
    assert_eq!(listed(&state, march), Some(json!([row(NANO, 1)])));
}

/// Never answers, so only the trust file says whether the catalog is trusted.
struct SilentCatalog;

impl CatalogConnection for SilentCatalog {
    fn catalog_status(&self, _: StatusRequest) -> Result<StatusResponse, CatalogCallError> {
        unreachable!("the trust file answers")
    }

    fn catalog_get(&self, _: CatalogGetRequest) -> Result<CatalogGetResponse, CatalogCallError> {
        unreachable!("the test reads no rates")
    }

    fn catalog_history(
        &self,
        _: HistoryRequest,
        _: Duration,
    ) -> Result<HistoryResponse, CatalogCallError> {
        unreachable!("the test reads no history")
    }
}

/// Which columns of the hourly summaries were read since the last look.
struct SummaryReads(Arc<Mutex<BTreeSet<String>>>);

impl SummaryReads {
    fn watch(state: &SharedState) -> Self {
        let columns = Arc::new(Mutex::new(BTreeSet::new()));
        let seen = Arc::clone(&columns);
        let StateStore::Direct(connection) = &state.0.store else {
            panic!("the test state has one connection");
        };
        connection
            .lock()
            .unwrap()
            .authorizer(Some(move |context: rusqlite::hooks::AuthContext<'_>| {
                if let AuthAction::Read {
                    table_name: "summary_cell",
                    column_name,
                } = context.action
                {
                    seen.lock().unwrap().insert(column_name.to_owned());
                }
                Authorization::Allow
            }))
            .unwrap();
        Self(columns)
    }

    fn take(&self) -> BTreeSet<String> {
        std::mem::take(&mut *self.0.lock().unwrap())
    }
}

#[test]
fn unknown_payer_reads_the_calls_only_for_an_open_key() {
    let state = tracker("UTC", NOW);
    call(&state, NANO, "nano-gpt", NOW - 1);
    rebuild_summaries_for_test(&state);
    let count = || {
        let mut due = Instant::now();
        state.count_unknown_payers_when_due(NOW, &mut due);
        due
    };
    let reads = SummaryReads::watch(&state);

    state.apply_vault_listing(answers(&[NANO]));
    count();
    let columns = reads.take();
    assert!(columns.contains("auth_selection"), "{columns:?}");
    assert!(!columns.contains("payload"), "no key was open: {columns:?}");

    state.apply_vault_listing(BTreeMap::new());
    let before = Instant::now();
    let mut due = count();
    assert!(reads.take().contains("payload"));
    assert!(due >= before + Duration::from_secs(5 * 60));

    // Neither a reply nor a pass before the next count is due reads anything.
    assert!(listed(&state, NOW).is_some());
    state.count_unknown_payers_when_due(NOW, &mut due);
    assert_eq!(reads.take(), BTreeSet::new());
}

/// Without the vault's answers, trust in the catalog, or catalog facts, nobody
/// can say whether a payer is unknown. A count from before doesn't change that.
#[test]
fn unknown_payer_is_absent_and_reads_nothing_while_payers_cannot_be_known() {
    let open_key = || {
        let state = tracker("UTC", NOW);
        call(&state, NANO, "nano-gpt", NOW - 1);
        count(&state, NOW);
        assert_eq!(listed(&state, NOW), Some(json!([row(NANO, 1)])));
        state
    };
    let assert_silent = |state: &SharedState, reason: &str| {
        assert_eq!(listed(state, NOW), None, "{reason}");
        let reads = SummaryReads::watch(state);
        let start = Instant::now();
        let mut due = start;
        state.count_unknown_payers_when_due(NOW, &mut due);
        assert_eq!(reads.take(), BTreeSet::new(), "{reason}");
        assert_eq!(due, start, "{reason}: the count stays due");
    };

    let state = open_key();
    state
        .0
        .vault_listed
        .store(false, std::sync::atomic::Ordering::Release);
    assert_silent(&state, "the vault was not read and no answer was saved");
    // One saved answer shows that the vault was read before the start.
    state.replace_vault_answers(answers(&[WORK]));
    assert_eq!(listed(&state, NOW), Some(json!([row(NANO, 1)])));

    let state = open_key();
    let directory = tempfile::tempdir().unwrap();
    let trust = fusiform_protocol::catalog_trust_path(directory.path());
    std::fs::create_dir_all(trust.parent().unwrap()).unwrap();
    let withdrawn = concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/test-vectors/fusiform-catalog-trust-v1/withdrawn-file.json"
    );
    std::fs::write(trust, std::fs::read(withdrawn).unwrap()).unwrap();
    state
        .configure_catalog_trust(directory.path(), Arc::new(SilentCatalog))
        .unwrap();
    assert!(state.charge_basis_cache().snapshot().is_some());
    assert_silent(&state, "the catalog's trust is withdrawn");

    let state = open_key();
    state.charge_basis_cache().clear();
    assert!(state.charge_basis_deferral().is_none());
    assert_silent(&state, "no catalog facts are loaded");
}

#[test]
fn unknown_payer_lists_twenty_keys_by_calls_then_id() {
    let state = tracker("UTC", NOW);
    let key = |number: usize| format!("apikey:provider-{number:02}");
    // Recorded in descending order, so neither the order of recording nor the
    // order of the summary dictionary can pass for the order of the ids.
    for number in (0..23).rev() {
        call(&state, &key(number), "my-provider", NOW - 1);
    }
    for number in [22, 22, 7, 21] {
        call(&state, &key(number), "my-provider", NOW - 1);
    }
    count(&state, NOW);
    let mut expected = vec![row(&key(22), 3), row(&key(7), 2), row(&key(21), 2)];
    expected.extend(
        (0..18)
            .filter(|number| *number != 7)
            .map(|number| row(&key(number), 1)),
    );
    assert_eq!(expected.len(), 20);
    assert_eq!(listed(&state, NOW), Some(json!(expected)));
}

#[test]
fn unknown_payer_is_counted_by_the_budget_worker() {
    let state = test_state();
    state.0.desired.write().unwrap().config.spend_limits =
        serde_json::from_value(json!({"time_zone": "UTC"})).unwrap();
    call(&state, NANO, "nano-gpt", now_ms());
    rebuild_summaries_for_test(&state);
    let _worker = BudgetWorker::start(&state, Duration::from_secs(3_600)).unwrap();
    // The vault and the catalog usually answer after the worker starts.
    state.apply_vault_listing(BTreeMap::new());
    load_facts(&state, &[], &[]);
    wait_until("the budget worker counting the key's call", || {
        listed(&state, now_ms()) == Some(json!([row(NANO, 1)]))
    });
}

#[test]
fn budget_unknown_payer_v1_served_vectors() {
    let sample = |keys: &[(&str, &str, usize)]| {
        let state = tracker("UTC", NOW);
        for (key, provider, calls) in keys {
            for _ in 0..*calls {
                call(&state, key, provider, NOW - 1);
            }
        }
        // A covered sign-in keeps the member absent when no key is unknown.
        call(&state, "oauth:my-provider:login", "my-provider", NOW - 1);
        count(&state, NOW);
        state.reset_budget_watch_clock_for_test();
        json!({
            "request": {"method": OP_LIMITS_STATUS, "params": {}},
            "reply": {"result": status(&state, NOW)},
        })
    };
    let nano = (NANO, "nano-gpt", 12);
    let work = (WORK, "my-provider", 3);
    let samples = [
        ("none.json", sample(&[]), None),
        (
            "one-key.json",
            sample(&[nano]),
            Some(json!([row(NANO, 12)])),
        ),
        (
            "two-keys.json",
            sample(&[work, nano]),
            Some(json!([row(NANO, 12), row(WORK, 3)])),
        ),
    ];

    let directory = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("test-vectors/budget-unknown-payer-v1");
    let export = std::env::var_os("ASTROCYTE_WRITE_BUDGET_UNKNOWN_PAYER_VECTORS");
    let check_or_export = |name: &str, bytes: &[u8]| {
        if export.is_some() {
            std::fs::write(directory.join(name), bytes).unwrap();
        } else {
            assert_eq!(
                std::fs::read(directory.join(name)).unwrap(),
                bytes,
                "{name}"
            );
        }
    };
    let readme = std::fs::read(directory.join("README.md")).unwrap();
    let mut hashes = format!("{:x}  README.md\n", Sha256::digest(readme));
    for (name, sample, expected) in samples {
        assert_eq!(
            sample["reply"]["result"].get("unknown_payer").cloned(),
            expected,
            "{name}"
        );
        let bytes = format!("{}\n", serde_json::to_string_pretty(&sample).unwrap());
        writeln!(hashes, "{:x}  {name}", Sha256::digest(&bytes)).unwrap();
        check_or_export(name, bytes.as_bytes());
    }
    check_or_export("SHA256SUMS", hashes.as_bytes());
}
