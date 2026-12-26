//! The Model Catalog's trust, from its file and replies to recorded money.

use std::sync::Mutex;

use astrocyte_core::{
    catalog_client::CatalogCallError,
    charge_basis::{VaultBasis, VaultBasisSource},
    fact::ChargeBasis,
};
use fusiform_protocol::{
    catalog_trust_path, CatalogGetRequest, CatalogGetResponse, HistoryRequest, HistoryResponse,
    PlanPricesRequest, PlanPricesResponse, StatusRequest, StatusResponse,
};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use subc_protocol::ErrorBody;

use super::*;
use crate::{
    catalog_trust::{TrustedCatalog, Waiting},
    event_wakes::Source,
    ops,
    state::leased_test_state,
};

static NEVER_STOP: AtomicBool = AtomicBool::new(false);
/// After the vendored plan-price reply's charge-basis rules begin.
const CALL_AT: i64 = 1_797_500_000_000;
const METERED: &str = "apikey:anthropic:work";
const COVERED: &str = "apikey:alibaba-token-plan:work";
const UNLISTED: &str = "apikey:nobody:work";

macro_rules! vectors {
    ($folder:literal: $($name:literal),+ $(,)?) => {
        [$(($name, include_bytes!(concat!("../../test-vectors/", $folder, "/", $name)).as_slice())),+]
    };
}

const TRUST_SUMS: &str = include_str!("../../test-vectors/fusiform-catalog-trust-v1/SHA256SUMS");
const PLAN_SUMS: &str = include_str!("../../test-vectors/fusiform-plan-prices-trust-v1/SHA256SUMS");
const TRUST: [(&str, &[u8]); 16] = vectors!("fusiform-catalog-trust-v1":
    "catalog-get.json", "first-release-pending-file.json", "first-release-pending-status.json",
    "proof-pending-status.json", "recovered-file.json", "recovered-status.json",
    "restored-file-after.json", "restored-file-before.json", "restored-status.json",
    "upgraded-file.json", "upgraded-status.json", "verified-file.json", "verified-status.json",
    "withdrawn-catalog-get.json", "withdrawn-file.json", "withdrawn-status.json");
const PLANS: [(&str, &[u8]); 3] = vectors!("fusiform-plan-prices-trust-v1":
    "recovered.json", "verified.json", "withdrawn.json");

fn bytes(name: &str) -> &'static [u8] {
    TRUST.iter().find(|(known, _)| *known == name).unwrap().1
}

fn trust_json(name: &str) -> Value {
    serde_json::from_slice(bytes(name)).unwrap()
}

fn plan_prices(name: &str) -> &'static [u8] {
    PLANS.iter().find(|(known, _)| *known == name).unwrap().1
}

fn id_in(name: &str) -> String {
    trust_json(name)["id"].as_str().unwrap().to_owned()
}

fn refusal(body: &[u8]) -> CatalogCallError {
    let body: ErrorBody = serde_json::from_slice(body).unwrap();
    CatalogCallError {
        code: body.code,
        message: body.message,
    }
}

type Interruption = Box<dyn FnOnce() + Send>;

/// A Model Catalog whose trust, prices and reachability the test sets.
struct Peer {
    /// The status reply, or `None` when the catalog does not answer.
    status: Mutex<Option<Value>>,
    /// The trust id on every data reply; an older catalog sends none.
    trust_id: Mutex<Option<String>>,
    withdrawn: AtomicBool,
    dollars_per_million: std::sync::atomic::AtomicI64,
    calls: Mutex<Vec<&'static str>>,
    /// Runs once, while the next `catalog.get` is being answered.
    during_get: Mutex<Option<Interruption>>,
}

impl Peer {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            status: Mutex::new(Some(Self::status_reply(Value::Null))),
            trust_id: Mutex::default(),
            withdrawn: AtomicBool::new(false),
            dollars_per_million: 3.into(),
            calls: Mutex::default(),
            during_get: Mutex::default(),
        })
    }

    fn status_reply(trust: Value) -> Value {
        let mut reply = json!({"source":"models.dev", "catalog_version":7, "rates_version":7,
            "model_count":1, "era_count":1, "recent_polls":[], "history_begins_at_ms":1});
        if !trust.is_null() {
            reply["trust"] = trust;
        }
        reply
    }

    /// Answer status with the trust a vendored status sample carries.
    fn answer_status(&self, sample: &str) {
        let trust = trust_json(sample)["trust"].clone();
        let first_release_pending = trust["state"] == "first_release_pending";
        let mut reply = Self::status_reply(trust);
        if first_release_pending {
            // Without a release there is no history either.
            reply
                .as_object_mut()
                .unwrap()
                .remove("history_begins_at_ms");
        }
        *self.status.lock().unwrap() = Some(reply);
    }

    fn answer_status_as_older_catalog(&self) {
        *self.status.lock().unwrap() = Some(Self::status_reply(Value::Null));
    }

    fn data(&self, tool: &'static str, mut reply: Value) -> Result<Value, CatalogCallError> {
        self.calls.lock().unwrap().push(tool);
        if self.withdrawn.load(Ordering::SeqCst) {
            return Err(refusal(bytes("withdrawn-catalog-get.json")));
        }
        if let Some(id) = &*self.trust_id.lock().unwrap() {
            reply["trust_id"] = json!(id);
        } else {
            reply.as_object_mut().unwrap().remove("trust_id");
        }
        Ok(reply)
    }

    fn rate(&self) -> Value {
        json!({"state":"priced", "currency":"USD", "exponent":9,
            "units":self.dollars_per_million.load(Ordering::SeqCst) * 1_000_000_000,
            "unit_provenance":{"kind":"stated"}})
    }

    fn take_calls(&self) -> Vec<&'static str> {
        std::mem::take(&mut *self.calls.lock().unwrap())
    }
}

impl CatalogConnection for Peer {
    fn catalog_status(&self, _: StatusRequest) -> Result<StatusResponse, CatalogCallError> {
        self.calls.lock().unwrap().push("catalog.status");
        match &*self.status.lock().unwrap() {
            Some(reply) => Ok(serde_json::from_value(reply.clone()).unwrap()),
            None => Err(CatalogCallError {
                code: "unavailable".into(),
                message: "no route".into(),
            }),
        }
    }

    fn catalog_get(
        &self,
        request: CatalogGetRequest,
    ) -> Result<CatalogGetResponse, CatalogCallError> {
        let during = self.during_get.lock().unwrap().take();
        if let Some(during) = during {
            during();
        }
        let model = format!(
            "{}/{}",
            request.provider_id.unwrap(),
            request.model_id.unwrap()
        );
        let reply = self.data(
            "catalog.get",
            json!({"source":"models.dev", "resolved_at_ms":request.at_ms.unwrap_or(CALL_AT),
                "catalog_version":7, "models":{model:{"rate.input":self.rate()}}}),
        )?;
        Ok(serde_json::from_value(reply).unwrap())
    }

    fn catalog_history(
        &self,
        request: HistoryRequest,
        _: Duration,
    ) -> Result<HistoryResponse, CatalogCallError> {
        let reply = self.data(
            "catalog.history",
            json!({"source":"models.dev", "provider_id":request.provider_id,
                "model_id":request.model_id, "fact_prefix":"rate.", "eras":[],
                "served_by_key":{"rate.input":[
                    {"from_ms":1, "until_ms":null, "state":"value", "value":self.rate()}]}}),
        )?;
        Ok(serde_json::from_value(reply).unwrap())
    }
}

impl PlanPriceSource for Peer {
    fn plan_prices(&self, _: PlanPricesRequest) -> Result<PlanPricesResponse, CatalogCallError> {
        let reply = serde_json::from_slice(plan_prices("verified.json")).unwrap();
        Ok(serde_json::from_value(self.data("plan.prices", reply)?).unwrap())
    }
}

/// One Tracker process over a store and a data folder that outlive it.
struct Tracker {
    state: SharedState,
    pending: Option<PendingCatalog>,
    stage: MultiplierStage,
    pricing: PricingWalk,
}

impl Tracker {
    fn start(directory: &tempfile::TempDir, peer: &Arc<Peer>) -> Self {
        let state = leased_test_state(directory);
        state
            .configure_catalog_trust(directory.path(), peer.clone())
            .unwrap();
        let catalog = Arc::new(TrustedCatalog::new(&state, peer.clone()));
        Self {
            state,
            pending: Some(PendingCatalog {
                connection: catalog.clone(),
            }),
            stage: MultiplierStage::new(Some(catalog)),
            pricing: PricingWalk::new(PricingBudget::PER_TICK),
        }
    }

    /// One full tick of the production loop, a second or more after the last.
    fn tick(&mut self) {
        self.state.catalog_trust().expire_check_for_test();
        self.state.check_catalog_trust();
        run_tick(
            &self.state,
            &[],
            &FileSources::default(),
            None,
            &mut self.pending,
            &mut self.stage,
            &mut self.pricing,
            &mut QueueReconciler::new(QUEUE_RECONCILE_CHUNK, QUEUE_RECONCILE_TICK_BUDGET),
            &NEVER_STOP,
        );
        self.stage
            .tick_days(&self.state, false, current_time_ms(), &NEVER_STOP);
    }

    /// Push a call of one million input tokens. The producer always states a
    /// basis that no expected decision below shares by accident. A reference
    /// starting with "nameless" sends no provider.
    fn call(&self, reference: &str, credential: &str) {
        let provider = credential.split(':').nth(1).unwrap();
        ops::dispatch(
            &self.state,
            ops::OP_EVENT_INGEST,
            json!({"producer":"fixture", "producer_ref":reference,
                "provider":(!reference.starts_with("nameless")).then_some(provider),
                "model":"claude", "auth_selection":credential, "occurred_at_ms":CALL_AT,
                "charge_basis":if credential == COVERED {"metered_api"} else {"subscription_included"},
                "measurements":[{"role":"input", "unit":"token", "kind":"billed",
                    "source":"usage", "quantity_units":1_000_000, "quantity_exponent":0}]}),
        )
        .unwrap();
    }

    /// The call's basis, its recorded decision source, and its charge rows as
    /// (outcome, nanodollars, origin).
    fn recorded(&self, reference: &str) -> (String, String, Vec<Charge>) {
        self.state
            .with_conn(|conn| {
                let (basis, source) = conn
                    .query_row(
                        "SELECT e.charge_basis,d.source FROM usage_event e
                         JOIN charge_basis_decision d USING(event_key) WHERE e.producer_ref=?1",
                        [reference],
                        |row| Ok((row.get(0)?, row.get(1)?)),
                    )
                    .unwrap();
                let charges = conn
                    .prepare(
                        "SELECT c.outcome,c.charge_nanos,c.origin FROM priced_charge c
                         JOIN usage_event e USING(event_key) WHERE e.producer_ref=?1
                         ORDER BY c.charge_key",
                    )
                    .unwrap()
                    .query_map([reference], |row| {
                        Ok((row.get(0)?, row.get(1)?, row.get(2)?))
                    })
                    .unwrap()
                    .collect::<rusqlite::Result<_>>()
                    .unwrap();
                Ok((basis, source, charges))
            })
            .unwrap()
    }

    fn assert_recorded(
        &self,
        reference: &str,
        basis: &str,
        source: &str,
        charges: &[(&str, Option<i64>, &str)],
    ) {
        let charges = charges
            .iter()
            .map(|(outcome, nanos, origin)| ((*outcome).to_owned(), *nanos, (*origin).to_owned()))
            .collect::<Vec<_>>();
        assert_eq!(
            self.recorded(reference),
            (basis.to_owned(), source.to_owned(), charges),
            "{reference}"
        );
    }

    fn count(&self, sql: &str) -> i64 {
        self.state
            .with_conn(|conn| {
                conn.query_row(sql, [], |row| row.get(0))
                    .map_err(|error| error.to_string())
            })
            .unwrap()
    }

    fn coverage(&self) -> Value {
        ops::dispatch(&self.state, ops::OP_LEDGER_COVERAGE, json!({})).unwrap()
    }

    fn waiting(&self) -> Option<Waiting> {
        self.state.catalog_trust().waiting()
    }
}

type Charge = (String, Option<i64>, String);

fn write_trust(directory: &tempfile::TempDir, contents: &[u8]) {
    let path = catalog_trust_path(directory.path());
    std::fs::create_dir_all(path.parent().unwrap()).unwrap();
    std::fs::write(path, contents).unwrap();
}

fn delete_trust(directory: &tempfile::TempDir) {
    std::fs::remove_file(catalog_trust_path(directory.path())).unwrap();
}

/// A catalog and Tracker that have read everything under `verified-file.json`.
fn verified() -> (tempfile::TempDir, Arc<Peer>, Tracker) {
    let directory = tempfile::tempdir().unwrap();
    let peer = Peer::new();
    write_trust(&directory, bytes("verified-file.json"));
    peer.answer_status("verified-status.json");
    *peer.trust_id.lock().unwrap() = Some(id_in("verified-file.json"));
    let mut tracker = Tracker::start(&directory, &peer);
    tracker.tick();
    (directory, peer, tracker)
}

fn withdraw(directory: &tempfile::TempDir, peer: &Peer) {
    write_trust(directory, bytes("withdrawn-file.json"));
    peer.answer_status("withdrawn-status.json");
    peer.withdrawn.store(true, Ordering::SeqCst);
}

fn recover(directory: &tempfile::TempDir, peer: &Peer) {
    write_trust(directory, bytes("recovered-file.json"));
    peer.answer_status("recovered-status.json");
    *peer.trust_id.lock().unwrap() = Some(id_in("recovered-file.json"));
    peer.withdrawn.store(false, Ordering::SeqCst);
}

#[test]
fn catalog_trust_vectors_match_their_checksums() {
    for (sums, files) in [
        (TRUST_SUMS, TRUST.as_slice()),
        (PLAN_SUMS, PLANS.as_slice()),
    ] {
        let listed: Vec<_> = sums
            .lines()
            .map(|line| line.split_once("  ").unwrap())
            .map(|(sum, name)| (name, sum.to_owned()))
            .collect();
        let actual: Vec<_> = files
            .iter()
            .map(|(name, bytes)| (*name, format!("{:x}", Sha256::digest(bytes))))
            .collect();
        assert_eq!(actual, listed);
    }
}

/// Every trust file and status sample, judged by a store whose copies have no
/// id and by one whose copies were read under `verified-file.json`.
#[test]
fn catalog_trust_samples_reach_the_gate_from_the_file_and_from_status() {
    // (sample, waiting, copies without an id kept, verified copies kept)
    let samples = [
        ("verified", None, false, true),
        ("withdrawn", Some(Waiting::Withdrawn), true, true),
        (
            "first-release-pending",
            Some(Waiting::FirstReleasePending),
            false,
            false,
        ),
        ("recovered", None, false, false),
        ("restored-before", None, false, true),
        ("restored-after", None, false, false),
        ("restored", None, false, false),
        ("upgraded", None, true, false),
        ("proof-pending", None, false, false),
    ];
    let mut replayed = 0;
    for (sample, waiting, idless_kept, verified_kept) in samples {
        let (file, status) = match sample {
            "restored-before" => ("restored-file-before.json".into(), String::new()),
            "restored-after" => ("restored-file-after.json".into(), String::new()),
            "restored" | "proof-pending" => (String::new(), format!("{sample}-status.json")),
            _ => (
                format!("{sample}-file.json"),
                format!("{sample}-status.json"),
            ),
        };
        for source in [&file, &status].into_iter().filter(|name| !name.is_empty()) {
            replayed += 1;
            for (held, kept) in [
                (None, idless_kept),
                (Some(id_in("verified-file.json")), verified_kept),
            ] {
                let directory = tempfile::tempdir().unwrap();
                let peer = Peer::new();
                let state = leased_test_state(&directory);
                state
                    .ordered_write(|tx| {
                        let trust = astrocyte_core::catalog_trust::HeldTrust {
                            id: held.clone(),
                            last_state: None,
                        };
                        astrocyte_core::catalog_trust::save_in_tx(tx, &trust).unwrap();
                        Ok(((), false))
                    })
                    .unwrap();
                let trust = if *source == file {
                    write_trust(&directory, bytes(source));
                    trust_json(source)
                } else {
                    // The vendored status decodes whole, not only its trust.
                    let status: StatusResponse = serde_json::from_slice(bytes(source)).unwrap();
                    assert!(status.trust.is_some());
                    *peer.status.lock().unwrap() = Some(trust_json(source));
                    trust_json(source)["trust"].clone()
                };
                state
                    .configure_catalog_trust(directory.path(), peer.clone())
                    .unwrap();
                assert_eq!(state.check_catalog_trust(), waiting, "{source}, {held:?}");
                assert_eq!(
                    state.catalog_trust().epoch() == 0,
                    kept,
                    "{source}, {held:?}: whether the copies were kept"
                );
                let stored = state
                    .with_conn(|conn| {
                        astrocyte_core::catalog_trust::load(conn).map_err(|e| e.to_string())
                    })
                    .unwrap();
                // A withdrawal names a period that nothing can be read under.
                let expected_id = match waiting {
                    Some(Waiting::Withdrawn) => held.clone(),
                    _ => trust["id"].as_str().map(str::to_owned),
                };
                assert_eq!(stored.id, expected_id, "{source}, {held:?}");
                assert_eq!(
                    serde_json::to_value(stored.last_state).unwrap(),
                    trust["state"],
                    "{source}, {held:?}"
                );
            }
        }
    }
    assert_eq!(
        replayed, 14,
        "all but the two data replies are trust samples"
    );
}

/// The data samples, through the client every catalog read goes through.
#[test]
fn catalog_trust_data_samples_are_accepted_only_in_their_own_period() {
    struct Samples(Value, &'static [u8]);
    impl CatalogConnection for Samples {
        fn catalog_status(&self, _: StatusRequest) -> Result<StatusResponse, CatalogCallError> {
            Ok(serde_json::from_value(self.0.clone()).unwrap())
        }
        fn catalog_get(
            &self,
            _: CatalogGetRequest,
        ) -> Result<CatalogGetResponse, CatalogCallError> {
            serde_json::from_slice(self.1).map_err(|_| refusal(self.1))
        }
    }
    impl PlanPriceSource for Samples {
        fn plan_prices(
            &self,
            _: PlanPricesRequest,
        ) -> Result<PlanPricesResponse, CatalogCallError> {
            serde_json::from_slice(self.1).map_err(|_| refusal(self.1))
        }
    }
    let get = bytes("catalog-get.json");
    let refused = bytes("withdrawn-catalog-get.json");
    for (file, is_get, sample, expected, waiting) in [
        ("verified-file.json", true, get, Ok(()), None),
        (
            "recovered-file.json",
            true,
            get,
            Err("catalog_trust_unreadable"),
            Some(Waiting::Unreadable),
        ),
        (
            "verified-file.json",
            true,
            refused,
            Err("catalog_withdrawn"),
            Some(Waiting::Withdrawn),
        ),
        (
            "verified-file.json",
            false,
            plan_prices("verified.json"),
            Ok(()),
            None,
        ),
        (
            "recovered-file.json",
            false,
            plan_prices("recovered.json"),
            Ok(()),
            None,
        ),
        (
            "verified-file.json",
            false,
            plan_prices("recovered.json"),
            Err("catalog_trust_unreadable"),
            Some(Waiting::Unreadable),
        ),
        (
            "recovered-file.json",
            false,
            plan_prices("withdrawn.json"),
            Err("catalog_withdrawn"),
            Some(Waiting::Withdrawn),
        ),
    ] {
        let directory = tempfile::tempdir().unwrap();
        write_trust(&directory, bytes(file));
        let state = leased_test_state(&directory);
        let samples = Arc::new(Samples(Peer::status_reply(Value::Null), sample));
        state
            .configure_catalog_trust(directory.path(), samples.clone())
            .unwrap();
        let catalog = TrustedCatalog::new(&state, samples);
        let reply = if is_get {
            catalog
                .catalog_get(CatalogGetRequest {
                    paged: false,
                    page_token: None,
                    source: None,
                    at_ms: None,
                    fact_prefixes: None,
                    include_retired: false,
                    model_id: None,
                    provider_id: None,
                    auth_method: None,
                })
                .map(|_| ())
        } else {
            catalog
                .plan_prices(PlanPricesRequest {
                    provider_id: None,
                    at_ms: None,
                })
                .map(|_| ())
        };
        assert_eq!(
            reply.map_err(|error| error.code),
            expected.map_err(str::to_owned),
            "{file}"
        );
        assert_eq!(state.catalog_trust().waiting(), waiting, "{file}");
    }
}

#[test]
fn catalog_withdrawn_defers_new_calls_and_a_return_decides_corrects_and_prices_them() {
    let (directory, peer, mut tracker) = verified();
    tracker.call("before", METERED);
    tracker.tick();
    let priced = [("priced", Some(3_000_000_000), "pricing_pass")];
    tracker.assert_recorded("before", "metered_api", "catalog:pair", &priced);

    withdraw(&directory, &peer);
    let status = tracker.state.public_projection().health(1).status;
    tracker.tick();
    peer.take_calls();
    // The vault's own plan answer comes from the catalog; an override doesn't.
    tracker.state.replace_vault_charge_bases(
        [
            ("apikey:anthropic:plan", VaultBasisSource::Plan),
            ("apikey:anthropic:mine", VaultBasisSource::Override),
        ]
        .map(|(id, source)| {
            let basis = ChargeBasis::MeteredApi;
            (
                id.to_owned(),
                VaultBasis {
                    basis,
                    source: Some(source),
                },
            )
        })
        .into(),
    );
    tracker.call("metered", METERED);
    tracker.call("covered", COVERED);
    tracker.call("unlisted", UNLISTED);
    tracker.call("vault-plan", "apikey:anthropic:plan");
    tracker.call("override", "apikey:anthropic:mine");
    // Nothing judges a plugin's own selection, so nothing is postponed for it.
    tracker.call("plugin", "cred-1:anthropic");
    let rates_before = tracker.count("SELECT COUNT(*) FROM rate_era");
    for _ in 0..3 {
        tracker.tick();
    }
    for reference in ["metered", "covered", "unlisted", "vault-plan"] {
        tracker.assert_recorded(reference, "unknown", "catalog_withdrawn", &[]);
    }
    tracker.assert_recorded("override", "metered_api", "vault:override", &[]);
    tracker.assert_recorded("plugin", "subscription_included", "producer", &[]);
    tracker.assert_recorded("before", "metered_api", "catalog:pair", &priced);
    assert_eq!(
        tracker.count("SELECT COUNT(*) FROM pricing_pending"),
        2,
        "the calls with a basis stay queued"
    );
    assert_eq!(tracker.count("SELECT COUNT(*) FROM rate_era"), rates_before);
    assert!(
        peer.take_calls()
            .iter()
            .all(|call| *call == "catalog.status"),
        "no catalog data is requested while withdrawn"
    );
    let health = tracker.state.public_projection().health(1);
    assert_eq!(health.status, status, "recording still works");
    assert_eq!(
        health.multiplier_plan_refusal.as_deref(),
        Some("catalog_withdrawn")
    );
    let since = trust_json("withdrawn-file.json")["since_ms"].clone();
    let waiting = json!({"reason":"catalog_withdrawn", "since_ms":since});
    assert_eq!(health.catalog_trust, Some(waiting.clone()));
    assert_eq!(
        tracker.coverage()["catalog_trust"],
        json!({"deferred_basis_calls":4, "waiting":waiting})
    );

    recover(&directory, &peer);
    tracker.tick();
    let corrected = [("priced", Some(3_000_000_000), "basis_correction")];
    // The source stays as evidence that the decision was made late.
    tracker.assert_recorded("metered", "metered_api", "catalog_withdrawn", &corrected);
    tracker.assert_recorded("vault-plan", "metered_api", "catalog_withdrawn", &corrected);
    tracker.assert_recorded(
        "covered",
        "subscription_included",
        "catalog_withdrawn",
        &[("unpriced", None, "basis_correction")],
    );
    tracker.assert_recorded("unlisted", "unknown", "catalog_withdrawn", &[]);
    tracker.assert_recorded("override", "metered_api", "vault:override", &priced);
    tracker.assert_recorded("before", "metered_api", "catalog:pair", &priced);
    assert_eq!(
        tracker.count("SELECT COUNT(*) FROM charge_basis_deferred"),
        0
    );
    assert!(tracker.coverage().get("catalog_trust").is_none());
    let health = tracker.state.public_projection().health(1);
    assert_eq!(
        (health.catalog_trust, health.multiplier_plan_refusal),
        (None, None)
    );
    // Settled calls are not decided or charged again.
    let charges = tracker.count("SELECT COUNT(*) FROM priced_charge");
    tracker.tick();
    assert_eq!(tracker.count("SELECT COUNT(*) FROM priced_charge"), charges);
}

/// Until the dropped facts are read back, an empty cache must not let the
/// producer's basis stand, and a call an operator corrected is left alone.
#[test]
fn catalog_withdrawn_calls_wait_for_the_facts_and_respect_an_operator() {
    let (directory, peer, mut tracker) = verified();
    withdraw(&directory, &peer);
    tracker.tick();
    tracker.call("operator", METERED);
    let event_id: String = tracker
        .state
        .with_conn(|conn| {
            conn.query_row(
                "SELECT event_id FROM usage_event WHERE producer_ref='operator'",
                [],
                |row| row.get(0),
            )
            .map_err(|error| error.to_string())
        })
        .unwrap();
    ops::dispatch(
        &tracker.state,
        ops::OP_BASIS_CORRECT,
        json!({"event_id":event_id, "corrected_basis":"subscription_included", "reason":"mine"}),
    )
    .unwrap();

    recover(&directory, &peer);
    tracker.state.catalog_trust().expire_check_for_test();
    assert_eq!(tracker.state.check_catalog_trust(), None);
    tracker.call("too-early", METERED);
    tracker.assert_recorded("too-early", "unknown", "catalog_trust_changed", &[]);
    tracker.tick();
    tracker.assert_recorded(
        "too-early",
        "metered_api",
        "catalog_trust_changed",
        &[("priced", Some(3_000_000_000), "basis_correction")],
    );
    tracker.assert_recorded(
        "operator",
        "subscription_included",
        "catalog_withdrawn",
        &[("unpriced", None, "basis_correction")],
    );
    assert_eq!(
        tracker.count("SELECT COUNT(*) FROM charge_basis_deferred"),
        0
    );
    tracker.call("after", METERED);
    tracker.assert_recorded("after", "metered_api", "catalog:pair", &[]);
}

/// The pass reads a page of waiting calls and decides them one after another.
/// An operator who corrects a call of that page in the meantime has the last
/// word: the call only leaves the queue.
#[test]
fn a_correction_during_the_deferred_pass_is_not_overwritten() {
    let (directory, peer, mut tracker) = verified();
    withdraw(&directory, &peer);
    tracker.tick();
    tracker.call("first", METERED);
    tracker.call("operator", METERED);
    recover(&directory, &peer);
    {
        // Reads the facts of the new trust period without deciding a call.
        let _hold = hold_pricing_pass_for_test(&tracker.state);
        tracker.tick();
    }
    assert!(tracker.state.charge_basis_cache().snapshot().is_some());
    let deferred = "SELECT COUNT(*) FROM charge_basis_deferred";
    assert_eq!(tracker.count(deferred), 2);

    let event_id: String = tracker
        .state
        .with_conn(|conn| {
            conn.query_row(
                "SELECT event_id FROM usage_event WHERE producer_ref='operator'",
                [],
                |row| row.get(0),
            )
            .map_err(|error| error.to_string())
        })
        .unwrap();
    let state = tracker.state.clone();
    // Pricing the first call asks the catalog, after the page was read.
    *peer.during_get.lock().unwrap() = Some(Box::new(move || {
        ops::dispatch(
            &state,
            ops::OP_BASIS_CORRECT,
            json!({"event_id":event_id, "corrected_basis":"subscription_included", "reason":"mine"}),
        )
        .unwrap();
    }));
    let decided = deferred_basis::decide_deferred(
        &tracker.state,
        current_time_ms(),
        &NEVER_STOP,
        &mut deferred_basis::DeferredWalk::default(),
        Duration::from_secs(600),
    );
    assert!(peer.during_get.lock().unwrap().is_none());
    assert_eq!(decided, Ok(2));
    tracker.assert_recorded(
        "first",
        "metered_api",
        "catalog_withdrawn",
        &[("priced", Some(3_000_000_000), "basis_correction")],
    );
    tracker.assert_recorded(
        "operator",
        "subscription_included",
        "catalog_withdrawn",
        &[("unpriced", None, "basis_correction")],
    );
    assert_eq!(tracker.count(deferred), 0);
}

/// The new period serves the same rates version, which alone must not keep the
/// old copies.
#[test]
fn catalog_trust_refresh_drops_and_rereads_every_copy() {
    let (directory, peer, mut tracker) = verified();
    tracker.call("known", METERED);
    tracker.tick();
    let era = |tracker: &Tracker| {
        tracker.count("SELECT segment->>'$.value.units' FROM rate_era WHERE provider='anthropic'")
    };
    assert_eq!(era(&tracker), 3_000_000_000);
    assert_eq!(tracker.count("SELECT COUNT(*) FROM charge_basis_cache"), 1);
    peer.take_calls();

    peer.dollars_per_million.store(5, Ordering::SeqCst);
    recover(&directory, &peer);
    tracker.state.catalog_trust().expire_check_for_test();
    assert_eq!(tracker.state.check_catalog_trust(), None);
    assert_eq!(tracker.count("SELECT COUNT(*) FROM rate_era"), 0);
    assert_eq!(tracker.count("SELECT COUNT(*) FROM charge_basis_cache"), 0);
    assert!(tracker.state.charge_basis_cache().snapshot().is_none());

    tracker.tick();
    assert_eq!(era(&tracker), 5_000_000_000);
    assert_eq!(tracker.count("SELECT COUNT(*) FROM charge_basis_cache"), 1);
    assert!(tracker.state.charge_basis_cache().snapshot().is_some());
    let calls = peer.take_calls();
    assert!(calls.contains(&"catalog.history") && calls.contains(&"plan.prices"));
    tracker.assert_recorded(
        "known",
        "metered_api",
        "catalog:pair",
        &[("priced", Some(3_000_000_000), "pricing_pass")],
    );
}

#[test]
fn catalog_withdrawn_stops_the_discovery_between_ticks_until_the_catalog_returns() {
    let (directory, peer, mut tracker) = verified();
    tracker
        .state
        .ordered_write(|tx| {
            tx.execute(
                "WITH RECURSIVE calls(i) AS (VALUES(1) UNION ALL SELECT i+1 FROM calls WHERE i<=4000)
                 INSERT INTO usage_event(event_id,producer,producer_ref,recorded_at_ms,provider,model,charge_basis)
                 SELECT 'call-'||i,'opencode','call-'||i,0,'anthropic',
                        CASE WHEN i>4000 THEN 'late' ELSE 'claude' END,'unknown' FROM calls",
                [],
            )
            .map_err(|error| error.to_string())?;
            Ok(((), true))
        })
        .unwrap();
    let full_tick = |tracker: &mut Tracker| {
        tracker
            .stage
            .tick_days(&tracker.state, false, current_time_ms(), &NEVER_STOP);
    };
    let through = "SELECT after_event_key FROM rate_cache_state WHERE id=1";
    full_tick(&mut tracker);
    assert!(tracker.stage.rates_behind());
    let before = tracker.count(through);

    withdraw(&directory, &peer);
    tracker.state.catalog_trust().expire_check_for_test();
    assert_eq!(
        tracker.state.check_catalog_trust(),
        Some(Waiting::Withdrawn)
    );
    peer.take_calls();
    tracker.stage.fill_rates(&tracker.state);
    assert_eq!(tracker.count(through), before);
    assert!(!tracker.stage.rates_behind());
    assert!(peer.take_calls().is_empty());

    recover(&directory, &peer);
    tracker.state.catalog_trust().expire_check_for_test();
    assert_eq!(tracker.state.check_catalog_trust(), None);
    full_tick(&mut tracker);
    assert!(tracker.stage.rates_behind());
    tracker.stage.fill_rates(&tracker.state);
    assert_eq!(
        tracker.count(
            "SELECT COUNT(*) FROM rate_model WHERE model='late' AND catalog_version IS NOT NULL"
        ),
        1
    );
}

#[test]
fn catalog_trust_missing_file_with_an_older_catalog_behaves_as_before() {
    let directory = tempfile::tempdir().unwrap();
    let peer = Peer::new();
    let mut tracker = Tracker::start(&directory, &peer);
    tracker.tick();
    tracker.call("call", METERED);
    peer.take_calls();
    // Once the older catalog has answered, its absence delays no decision.
    *peer.status.lock().unwrap() = None;
    tracker.tick();
    tracker.assert_recorded(
        "call",
        "metered_api",
        "catalog:pair",
        &[("priced", Some(3_000_000_000), "pricing_pass")],
    );
    assert_eq!(tracker.waiting(), None);
    assert!(tracker.coverage().get("catalog_trust").is_none());
    let held = tracker
        .state
        .with_conn(|conn| astrocyte_core::catalog_trust::load(conn).map_err(|e| e.to_string()))
        .unwrap();
    assert_eq!(held, astrocyte_core::catalog_trust::HeldTrust::default());

    // The upgraded catalog vouches for the copies that have no id.
    write_trust(&directory, bytes("upgraded-file.json"));
    peer.answer_status("upgraded-status.json");
    *peer.trust_id.lock().unwrap() = Some(id_in("upgraded-file.json"));
    tracker.tick();
    assert_eq!(tracker.state.catalog_trust().epoch(), 0);
    tracker.call("upgraded", METERED);
    tracker.tick();
    tracker.assert_recorded(
        "upgraded",
        "metered_api",
        "catalog:pair",
        &[("priced", Some(3_000_000_000), "pricing_pass")],
    );
}

#[test]
fn catalog_trust_missing_file_without_a_status_reply_waits_without_claiming_a_withdrawal() {
    let directory = tempfile::tempdir().unwrap();
    let peer = Peer::new();
    let mut tracker = Tracker::start(&directory, &peer);
    tracker.tick();
    drop(tracker);

    *peer.status.lock().unwrap() = None;
    let mut tracker = Tracker::start(&directory, &peer);
    // A missing file is no warning until the Model Catalog has been asked.
    let gate = tracker.state.catalog_trust();
    assert_eq!(gate.waiting(), Some(Waiting::Unreadable));
    assert_eq!(gate.logged(), None);
    tracker.call("call", METERED);
    tracker.tick();
    assert_eq!(
        tracker.state.catalog_trust().logged(),
        Some(Waiting::Unreadable)
    );
    tracker.assert_recorded("call", "unknown", "catalog_trust_unreadable", &[]);
    let coverage = tracker.coverage();
    assert_eq!(
        coverage["catalog_trust"],
        json!({"deferred_basis_calls":1, "waiting":{"reason":"catalog_trust_unreadable"}})
    );
    assert_eq!(
        tracker
            .state
            .public_projection()
            .health(1)
            .multiplier_plan_refusal
            .as_deref(),
        Some("catalog_trust_unreadable")
    );

    peer.answer_status_as_older_catalog();
    tracker.tick();
    tracker.assert_recorded(
        "call",
        "metered_api",
        "catalog_trust_unreadable",
        &[("priced", Some(3_000_000_000), "basis_correction")],
    );
}

/// An unreadable file is not a missing one, so status cannot stand in for it.
#[test]
fn catalog_trust_undecodable_file_waits_without_asking_status() {
    let (directory, peer, mut tracker) = verified();
    write_trust(&directory, b"{\"format\":\"cortexkit-catalog-trust/v2\"}");
    peer.take_calls();
    tracker.tick();
    assert_eq!(tracker.waiting(), Some(Waiting::Unreadable));
    assert!(peer.take_calls().is_empty());
}

#[test]
fn catalog_withdrawn_survives_a_deleted_file_and_a_restart_until_verified() {
    let (directory, peer, mut tracker) = verified();
    withdraw(&directory, &peer);
    tracker.tick();
    delete_trust(&directory);
    // An older build of the catalog answers, and would serve data.
    peer.answer_status_as_older_catalog();
    peer.withdrawn.store(false, Ordering::SeqCst);
    *peer.trust_id.lock().unwrap() = None;
    tracker.call("running", METERED);
    tracker.tick();
    tracker.assert_recorded("running", "unknown", "catalog_withdrawn", &[]);
    drop(tracker);

    let mut tracker = Tracker::start(&directory, &peer);
    tracker.call("restarted", METERED);
    tracker.tick();
    // The first release of another store says nothing about this one.
    peer.answer_status("first-release-pending-status.json");
    tracker.tick();
    peer.answer_status_as_older_catalog();
    tracker.tick();
    for reference in ["running", "restarted"] {
        tracker.assert_recorded(reference, "unknown", "catalog_withdrawn", &[]);
    }
    assert_eq!(tracker.waiting(), Some(Waiting::Withdrawn));

    peer.answer_status("recovered-status.json");
    *peer.trust_id.lock().unwrap() = Some(id_in("recovered-file.json"));
    tracker.tick();
    for reference in ["running", "restarted"] {
        tracker.assert_recorded(
            reference,
            "metered_api",
            "catalog_withdrawn",
            &[("priced", Some(3_000_000_000), "basis_correction")],
        );
    }
}

/// The refusal is the only sign of the withdrawal, and the process stops
/// before its next look at the trust.
#[test]
fn catalog_withdrawn_refusal_is_saved_at_once_and_survives_a_restart() {
    let directory = tempfile::tempdir().unwrap();
    let peer = Peer::new();
    let mut tracker = Tracker::start(&directory, &peer);
    tracker.tick();
    tracker.call("queued", METERED);
    tracker.call("queued-too", METERED);
    peer.take_calls();
    peer.withdrawn.store(true, Ordering::SeqCst);
    assert!(run_pricing_walk(&tracker.state, 1, &NEVER_STOP, &mut tracker.pricing).is_err());
    assert_eq!(
        peer.take_calls(),
        ["catalog.get"],
        "one refusal ends the walk"
    );
    assert_eq!(tracker.waiting(), Some(Waiting::Withdrawn));
    drop(tracker);

    peer.withdrawn.store(false, Ordering::SeqCst);
    let mut tracker = Tracker::start(&directory, &peer);
    assert_eq!(tracker.waiting(), Some(Waiting::Withdrawn));
    tracker.tick();
    tracker.call("new", METERED);
    tracker.tick();
    assert_eq!(tracker.waiting(), Some(Waiting::Withdrawn));
    tracker.assert_recorded("queued", "metered_api", "catalog:pair", &[]);
    tracker.assert_recorded("queued-too", "metered_api", "catalog:pair", &[]);
    tracker.assert_recorded("new", "unknown", "catalog_withdrawn", &[]);
    assert!(peer
        .take_calls()
        .iter()
        .all(|call| *call == "catalog.status"));
}

/// A status reply asked for another reason, such as the rates version, can be
/// the first sign too.
#[test]
fn catalog_withdrawn_status_is_saved_at_once() {
    let directory = tempfile::tempdir().unwrap();
    let peer = Peer::new();
    let mut tracker = Tracker::start(&directory, &peer);
    tracker.tick();
    peer.answer_status("withdrawn-status.json");
    tracker
        .state
        .catalog_client()
        .unwrap()
        .rates_version()
        .unwrap();
    drop(tracker);
    peer.answer_status_as_older_catalog();
    let mut tracker = Tracker::start(&directory, &peer);
    tracker.tick();
    assert_eq!(tracker.waiting(), Some(Waiting::Withdrawn));
}

#[test]
fn catalog_first_release_pending_drops_and_waits_without_claiming_a_withdrawal() {
    let (directory, peer, mut tracker) = verified();
    tracker.call("queued", METERED);
    write_trust(&directory, bytes("first-release-pending-file.json"));
    peer.answer_status("first-release-pending-status.json");
    for _ in 0..3 {
        tracker.tick();
    }
    assert_eq!(tracker.state.catalog_trust().epoch(), 2, "dropped once");
    assert_eq!(tracker.count("SELECT COUNT(*) FROM charge_basis_cache"), 0);
    tracker.assert_recorded("queued", "metered_api", "catalog:pair", &[]);
    assert_eq!(
        tracker.coverage()["catalog_trust"],
        json!({"deferred_basis_calls":0,
            "waiting":{"reason":"catalog_first_release_pending"}})
    );
    recover(&directory, &peer);
    tracker.tick();
    tracker.assert_recorded(
        "queued",
        "metered_api",
        "catalog:pair",
        &[("priced", Some(3_000_000_000), "pricing_pass")],
    );
}

/// Nothing can say how a sign-in is paid before the first release is there, except
/// a person's own setting in the vault. The calls of that time are decided later.
#[test]
fn calls_before_the_first_catalog_release_get_their_payer_and_price_after_it() {
    let directory = tempfile::tempdir().unwrap();
    let peer = Peer::new();
    write_trust(&directory, bytes("first-release-pending-file.json"));
    peer.answer_status("first-release-pending-status.json");
    let mut tracker = Tracker::start(&directory, &peer);
    tracker.tick();
    assert_eq!(tracker.waiting(), Some(Waiting::FirstReleasePending));
    let own = VaultBasis {
        basis: ChargeBasis::MeteredApi,
        source: Some(VaultBasisSource::Override),
    };
    let own_setting = [("apikey:anthropic:mine".to_owned(), own)];
    tracker.state.replace_vault_charge_bases(own_setting.into());
    tracker.call("metered", METERED);
    tracker.call("covered", COVERED);
    tracker.call("mine", "apikey:anthropic:mine");
    tracker.tick();
    for reference in ["metered", "covered"] {
        tracker.assert_recorded(reference, "unknown", "catalog_trust_changed", &[]);
    }
    tracker.assert_recorded("mine", "metered_api", "vault:override", &[]);
    assert_eq!(
        tracker.coverage()["catalog_trust"]["deferred_basis_calls"],
        2
    );

    recover(&directory, &peer);
    for _ in 0..3 {
        tracker.tick();
    }
    let (basis, _, charges) = tracker.recorded("metered");
    assert_eq!(basis, "metered_api");
    assert_eq!(charges.last().unwrap().1, Some(3_000_000_000));
    assert_eq!(tracker.recorded("covered").0, "subscription_included");
    assert_eq!(
        tracker.recorded("mine").2.last().unwrap().1,
        Some(3_000_000_000)
    );
    assert!(tracker.coverage().get("catalog_trust").is_none());
}

/// On a new computer both modules start together, and the Model Catalog needs
/// a while to load its first release. Nothing is wrong then, so nothing in the
/// log may say so.
#[test]
fn a_new_installation_waits_for_the_first_catalog_release_without_a_warning() {
    let directory = tempfile::tempdir().unwrap();
    let peer = Peer::new();
    write_trust(&directory, bytes("first-release-pending-file.json"));
    peer.answer_status("first-release-pending-status.json");
    let (listener, problems) = crate::test_support::listen_to_problems();
    let mut tracker = Tracker::start(&directory, &peer);
    for _ in 0..3 {
        tracker.tick();
        assert!(tracker.pending.is_some());
    }
    recover(&directory, &peer);
    tracker.tick();
    drop(listener);
    assert!(tracker.pending.is_none());
    assert_eq!(*problems.lock().unwrap(), Vec::<String>::new());
}

/// The bus wake reads the file between ticks, but no sooner than a second
/// after the last read, and the wake is not lost meanwhile.
#[test]
fn catalog_trust_wake_rereads_the_file_at_most_once_a_second() {
    let (directory, peer, mut tracker) = verified();
    let gate = Arc::clone(tracker.state.catalog_trust());
    gate.expire_check_for_test();
    tracker.state.check_catalog_trust();
    withdraw(&directory, &peer);
    let mut wake = tracker.state.event_wakes().wake(Source::CatalogTrust);
    if !gate.may_check() {
        catalog_trust_wake_tick(&tracker.state);
    }
    gate.expire_check_for_test();
    catalog_trust_wake_tick(&tracker.state);
    assert_eq!(wake.try_recv(), Ok(true));
    assert_eq!(tracker.waiting(), Some(Waiting::Withdrawn));

    // A usable catalog is read back by the next pass between ticks.
    recover(&directory, &peer);
    let _wake = tracker.state.event_wakes().wake(Source::CatalogTrust);
    gate.expire_check_for_test();
    catalog_trust_wake_tick(&tracker.state);
    catalog_wake_tick(
        &tracker.state,
        &mut tracker.pending,
        &mut tracker.stage,
        &NEVER_STOP,
        false,
    );
    assert!(tracker.state.charge_basis_cache().snapshot().is_some());
}

#[tokio::test]
async fn catalog_trust_real_nats_wakes_the_trust_read_and_keeps_catalog_changed() {
    use crate::quota_events::tests::NatsServer;
    use async_nats::jetstream;
    use cortexkit_bus_naming::{event_consumer_specs, AccountNames};
    use cortexkit_bus_nats::{ConnectConfig, NatsConnection};

    let Some(server) = NatsServer::start() else {
        return;
    };
    let names = AccountNames::derive("catalog_wakes").unwrap();
    let connection = tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            if let Ok(connection) = NatsConnection::connect(
                &server.url,
                async_nats::ConnectOptions::new(),
                ConnectConfig::new("catalog_wakes").unwrap(),
            )
            .await
            {
                break connection;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("connect to fixture NATS");
    let js = jetstream::new(connection.client());
    let stream = js
        .create_stream(jetstream::stream::Config {
            name: names.streams().event.clone(),
            subjects: vec![names.event_binding()],
            storage: jetstream::stream::StorageType::Memory,
            ..Default::default()
        })
        .await
        .unwrap();
    let spec = event_consumer_specs(&names)
        .unwrap()
        .into_iter()
        .find(|spec| spec.consumer.durable == "m_astrocyte_catalog")
        .unwrap();
    let mut consumer = stream
        .create_consumer(jetstream::consumer::pull::Config {
            durable_name: Some(spec.consumer.durable),
            filter_subjects: spec.consumer.filter_subjects,
            ack_policy: jetstream::consumer::AckPolicy::Explicit,
            ack_wait: spec.ack_wait,
            ..Default::default()
        })
        .await
        .unwrap();

    let (directory, peer, mut tracker) = verified();
    let state = tracker.state.clone();
    let watches = crate::event_wakes::follow(&state, &connection, &names);
    tokio::pin!(watches);
    let exercise = async {
        assert!(state.charge_basis_cache().snapshot().is_some());
        for (sequence, event) in [(1, "catalog_changed"), (2, "catalog_trust")] {
            if event == "catalog_trust" {
                // Change only the file. The still-verified peer must not hide a
                // local withdrawal, and no catalog_changed event can wake this read.
                write_trust(&directory, bytes("withdrawn-file.json"));
                assert_eq!(state.catalog_trust().waiting(), None);
            }
            peer.take_calls();
            js.publish(
                names.event_subject("fusiform", event, 1).unwrap(),
                Default::default(),
            )
            .await
            .unwrap()
            .await
            .unwrap();
            tokio::time::timeout(Duration::from_secs(10), async {
                while consumer.info().await.unwrap().ack_floor.consumer_sequence < sequence {
                    // Run only the event drains between full refresh ticks.
                    catalog_trust_wake_tick(&state);
                    catalog_wake_tick(
                        &state,
                        &mut tracker.pending,
                        &mut tracker.stage,
                        &NEVER_STOP,
                        false,
                    );
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
            })
            .await
            .unwrap_or_else(|_| panic!("the catalog durable did not acknowledge {event}"));
            if event == "catalog_changed" {
                assert!(peer.take_calls().contains(&"catalog.status"));
            }
        }
        assert_eq!(
            state.catalog_trust().waiting(),
            Some(Waiting::Withdrawn),
            "a trust wake must read the file before acknowledgement"
        );
        tracker.call("after-withdrawal-wake", METERED);
        tracker.assert_recorded("after-withdrawal-wake", "unknown", "catalog_withdrawn", &[]);
    };
    tokio::select! {
        () = &mut watches => panic!("wake followers ended"),
        () = exercise => {},
    }
}

#[test]
fn catalog_trust_restart_before_the_facts_are_read_back_still_defers() {
    let (directory, peer, mut tracker) = verified();
    withdraw(&directory, &peer);
    tracker.tick();
    recover(&directory, &peer);
    tracker.state.catalog_trust().expire_check_for_test();
    assert_eq!(tracker.state.check_catalog_trust(), None);
    assert_eq!(tracker.count("SELECT COUNT(*) FROM charge_basis_cache"), 0);
    drop(tracker);

    let mut tracker = Tracker::start(&directory, &peer);
    assert_eq!(tracker.waiting(), None);
    tracker.call("restarted", METERED);
    tracker.assert_recorded("restarted", "unknown", "catalog_trust_changed", &[]);
    tracker.tick();
    tracker.assert_recorded(
        "restarted",
        "metered_api",
        "catalog_trust_changed",
        &[("priced", Some(3_000_000_000), "basis_correction")],
    );
    drop(tracker);

    // Without a held id, an empty cache is an ordinary cold start.
    let directory = tempfile::tempdir().unwrap();
    let tracker = Tracker::start(&directory, &Peer::new());
    assert_eq!(tracker.state.check_catalog_trust(), None);
    tracker.call("cold", METERED);
    tracker.assert_recorded("cold", "subscription_included", "producer", &[]);
}

const OVERRIDDEN: &str = "apikey:anthropic:mine";
const ALLOWED: &str = "apikey:anthropic:free";
/// Not in the vault's id form, so only a vault answer can judge it.
const VAULT_ONLY: &str = "login-7:anthropic";

fn vault_reply(answers: &[(&str, &str, &str)]) -> Value {
    let credentials: Vec<_> = answers
        .iter()
        .map(|(id, basis, source)| {
            let provider = id.split(':').nth(1).unwrap();
            let mut row = json!({"id":id, "categories":["llm-provider"], "type":"apikey",
                "serves":[], "provider_ids":[provider], "state":"active", "record_version":1,
                "operations":["list"], "charge_basis":basis, "charge_basis_source":source});
            if *id == ALLOWED {
                row["charge_allowance"] = json!({"amount":"10", "unit":"request"});
            }
            row
        })
        .collect();
    json!({"result":{"credentials":credentials, "grants":1, "view":"opaque", "grant_tuples":[
        {"selector_kind":"category", "selector":"llm-provider", "operation":"list"}]}})
}

/// The vault derives a `method` or `plan` answer from the catalog, so an answer
/// from before the withdrawal must not decide a call after it.
#[test]
fn catalog_trust_refresh_retires_vault_answers_but_keeps_overrides_and_allowances() {
    let (directory, peer, mut tracker) = verified();
    let mut vault = crate::vault_source::Stage::new(Arc::new(AtomicBool::new(false)));
    // The catalog says that both API keys at anthropic are metered.
    let wrong = vault_reply(&[
        (METERED, "subscription_included", "method"),
        (OVERRIDDEN, "subscription_included", "override"),
        (ALLOWED, "metered_api", "plan"),
        (UNLISTED, "subscription_included", "method"),
        (VAULT_ONLY, "subscription_included", "method"),
    ]);
    let epoch = tracker.state.catalog_trust().epoch();
    vault.apply_reply_for_test(&tracker.state, wrong.clone(), epoch);
    tracker.call("before", METERED);
    tracker.assert_recorded("before", "subscription_included", "vault:method", &[]);
    let allowance = |tracker: &Tracker| {
        tracker.state.reconcile_budget();
        let reply = ops::dispatch(
            &tracker.state,
            ops::OP_ALLOWANCE_LEFT,
            json!({"credentials":[ALLOWED]}),
        )
        .unwrap();
        let key = &reply["keys"][0];
        (key["status"].clone(), key["allowance"].clone())
    };
    let in_force = (json!("active"), json!({"amount":"10", "unit":"request"}));
    assert_eq!(allowance(&tracker), in_force);

    withdraw(&directory, &peer);
    tracker.tick();
    recover(&directory, &peer);
    tracker.tick();
    // This listing was requested before the recovery, so it proves nothing.
    vault.apply_reply_for_test(&tracker.state, wrong, epoch);
    for restarted in ["", "-restarted"] {
        let name = |call: &str| format!("{call}{restarted}");
        for (call, credential) in [
            ("judged", METERED),
            ("overridden", OVERRIDDEN),
            ("unlisted", UNLISTED),
            ("vault-only", VAULT_ONLY),
            ("nameless", METERED),
        ] {
            tracker.call(&name(call), credential);
        }
        let covered = "subscription_included";
        tracker.assert_recorded(&name("judged"), "metered_api", "catalog:pair", &[]);
        tracker.assert_recorded(&name("overridden"), covered, "vault:override", &[]);
        // Nothing but the vault knows these. The producer must not stand in.
        for call in ["unlisted", "vault-only", "nameless"] {
            tracker.assert_recorded(&name(call), "unknown", "catalog_trust_changed", &[]);
        }
        assert_eq!(allowance(&tracker), in_force);
        tracker.tick();
        for call in ["unlisted", "vault-only", "nameless"] {
            tracker.assert_recorded(&name(call), "unknown", "catalog_trust_changed", &[]);
        }
        if restarted.is_empty() {
            drop(tracker);
            tracker = Tracker::start(&directory, &peer);
        }
    }

    let listed = vault_reply(&[
        (METERED, "metered_api", "method"),
        (ALLOWED, "metered_api", "plan"),
        (UNLISTED, "metered_api", "method"),
        (VAULT_ONLY, "metered_api", "method"),
    ]);
    let epoch = tracker.state.catalog_trust().epoch();
    vault.apply_reply_for_test(&tracker.state, listed, epoch);
    tracker.call("after", METERED);
    tracker.assert_recorded("after", "metered_api", "vault:method", &[]);
    tracker.tick();
    for call in [
        "unlisted",
        "vault-only",
        "unlisted-restarted",
        "vault-only-restarted",
    ] {
        tracker.assert_recorded(
            call,
            "metered_api",
            "catalog_trust_changed",
            &[("priced", Some(3_000_000_000), "basis_correction")],
        );
    }
    // The vault judged the sign-in, but no rate applies without a provider.
    for call in ["nameless", "nameless-restarted"] {
        tracker.assert_recorded(
            call,
            "metered_api",
            "catalog_trust_changed",
            &[("unpriced", None, "basis_correction")],
        );
    }
    assert_eq!(
        tracker.count("SELECT COUNT(*) FROM charge_basis_deferred"),
        0
    );
}
