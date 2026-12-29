use super::*;

use astrocyte_core::{
    catalog_client::{CatalogCallError, CatalogClient, CatalogConnection},
    charge_basis::{DecisionInputs, VaultBasis, VaultBasisSource},
    fact::ChargeBasis,
    ingest::{record_event_with_facts_in_tx, DeliveryPath, EventRecordRequest},
    store::{migrate_store, storage_descriptor_at_store},
};
use rusqlite::{config::DbConfig, Connection};
use serde_json::json;

const AT: i64 = 1_798_400_000_000;
static STOP: AtomicBool = AtomicBool::new(false);

fn import(
    state: &SharedState,
    data: &Path,
    stop: &AtomicBool,
    size: i64,
    after_batch: impl FnMut(),
) -> Result<bool, String> {
    let imported = import_calls(state, data, stop, size, after_batch)?;
    if let Some(imported) = imported {
        imported.finish(state);
        return Ok(true);
    }
    Ok(false)
}

struct Fixture {
    _root: tempfile::TempDir,
    data: std::path::PathBuf,
    taken: std::path::PathBuf,
}

impl Fixture {
    fn new() -> Self {
        let root = tempfile::tempdir().unwrap();
        let data = root.path().join("data");
        let taken = root.path().join("taken-back");
        fs::create_dir(&data).unwrap();
        fs::create_dir(&taken).unwrap();
        let fixture = Self {
            _root: root,
            data,
            taken,
        };
        fixture.marker();
        fixture
    }

    fn marker(&self) {
        fs::write(
            self.data.join(UNDONE_NAME),
            serde_json::to_vec(&Undone::new(self.taken.canonicalize().unwrap())).unwrap(),
        )
        .unwrap();
    }

    fn source(&self) -> SharedState {
        open(&self.taken)
    }

    fn dest(&self) -> SharedState {
        open(&self.data)
    }
}

fn open(folder: &Path) -> SharedState {
    let path = folder.join("store.db");
    let descriptor = storage_descriptor_at_store(path.to_str().unwrap());
    let store = cortexkit_store::open_sqlite(&descriptor).unwrap();
    migrate_store(&store).unwrap();
    SharedState::from_store(store).unwrap()
}

fn request(producer: &str, reference: &str) -> EventRecordRequest {
    serde_json::from_value(json!({
        "producer":producer, "producer_ref":reference,
        "occurred_at_ms": AT, "provider":"anthropic", "model":"claude", "account_ref":"account",
        "auth_selection":"sign-in", "charge_basis":"metered_api", "budget_request_id":"admission",
        "owner":{"agent_id":"agent","project_id":"project"},
        "measurements":[{"role":"input","unit":"token","kind":"billed","source":"producer",
                         "quantity_units":100,"quantity_exponent":0}]
    }))
    .unwrap()
}

fn record(state: &SharedState, request: &EventRecordRequest) -> String {
    state
        .ordered_write(|tx| {
            let outcome =
                astrocyte_core::ingest::record_event_in_tx(tx, request, AT, DeliveryPath::Read)
                    .map_err(|error| format!("{error:?}"))?;
            Ok((outcome.event_id, true))
        })
        .unwrap()
}

fn execute(state: &SharedState, sql: &str) {
    state
        .ordered_write(|tx| {
            tx.execute_batch(sql).map_err(super::sql)?;
            Ok(((), true))
        })
        .unwrap();
}

fn number(state: &SharedState, query: &str) -> i64 {
    state
        .with_conn(|db| {
            db.query_row(query, [], |row| row.get(0))
                .map_err(super::sql)
        })
        .unwrap()
}

fn boundary(source: &SharedState) {
    execute(source, "INSERT INTO restore_takeover VALUES (1,(SELECT coalesce(max(event_key),0) FROM usage_event),1)");
}

struct Catalog(&'static str);

impl CatalogConnection for Catalog {
    fn catalog_status(
        &self,
        _: fusiform_protocol::StatusRequest,
    ) -> Result<fusiform_protocol::StatusResponse, CatalogCallError> {
        Ok(
            serde_json::from_value(json!({"source":"test","catalog_version":0,"model_count":1,
                                      "era_count":1,"recent_polls":[]}))
            .unwrap(),
        )
    }

    fn catalog_get(
        &self,
        request: fusiform_protocol::CatalogGetRequest,
    ) -> Result<fusiform_protocol::CatalogGetResponse, CatalogCallError> {
        if request.at_ms == Some(0) {
            return Err(CatalogCallError {
                code: "no_coverage".into(),
                message: "no record at 0: fusiform's history begins at 1.".into(),
            });
        }
        Ok(serde_json::from_value(json!({
            "source":"test", "catalog_version":0, "resolved_at_ms":request.at_ms,
            "models":{"anthropic/claude":{"rate.input":{"state":"priced","units":3_000_000_000_i64,
                 "exponent":9,"currency":self.0,"unit_provenance":{"kind":"stated"}}}},
            "withheld":[],"uncertain":[],"overridden":[]
        }))
        .unwrap())
    }
}

fn install_catalog(state: &SharedState, currency: &'static str) {
    use std::sync::Arc;
    state
        .install_catalog(Some(
            CatalogClient::connect(Arc::new(Catalog(currency))).unwrap(),
        ))
        .unwrap();
}

fn price(state: &SharedState, currency: &'static str) {
    install_catalog(state, currency);
    crate::refresher::price_unpriced_events(state, AT, &STOP).unwrap();
}

struct RefusingCatalog(&'static str);

impl CatalogConnection for RefusingCatalog {
    fn catalog_status(
        &self,
        request: fusiform_protocol::StatusRequest,
    ) -> Result<fusiform_protocol::StatusResponse, CatalogCallError> {
        Catalog("USD").catalog_status(request)
    }

    fn catalog_get(
        &self,
        request: fusiform_protocol::CatalogGetRequest,
    ) -> Result<fusiform_protocol::CatalogGetResponse, CatalogCallError> {
        if request.at_ms == Some(0) {
            // Discovery is available; the first real pricing read fails.
            return Catalog("USD").catalog_get(request);
        }
        Err(CatalogCallError {
            code: self.0.into(),
            message: "The catalog cannot serve this price.".into(),
        })
    }
}

impl astrocyte_core::multiplier::PlanPriceSource for RefusingCatalog {
    fn plan_prices(
        &self,
        _: fusiform_protocol::PlanPricesRequest,
    ) -> Result<fusiform_protocol::PlanPricesResponse, CatalogCallError> {
        panic!("a carried metered call does not request plan prices");
    }
}

#[test]
fn restore_undo_import_resumes_after_every_batch_and_sets_aside_changed_payload() {
    for cut in 1..=3 {
        let fixture = Fixture::new();
        let source = fixture.source();
        boundary(&source);
        let calls: Vec<_> = (0..5)
            .map(|i| request("magic-context", &format!("call-{i}")))
            .collect();
        for call in &calls {
            record(&source, call);
        }
        drop(source);
        let dest = fixture.dest();
        let stop = AtomicBool::new(false);
        let mut batches = 0;
        assert!(!import(&dest, &fixture.data, &stop, 2, || {
            batches += 1;
            if batches == cut {
                stop.store(true, Ordering::Relaxed);
            }
        })
        .unwrap());
        assert!(fixture.data.join(UNDONE_NAME).is_file());
        assert_eq!(
            number(&dest, "SELECT count(*) FROM usage_event"),
            (cut * 2).min(5)
        );
        drop(dest);
        let dest = fixture.dest();
        assert!(import(&dest, &fixture.data, &STOP, 2, || {}).unwrap());
        assert!(!fixture.data.join(UNDONE_NAME).exists());
        assert_eq!(number(&dest, "SELECT count(*) FROM measurement"), 5);
        let sql = "SELECT count(*) FROM rejected_delivery";
        assert_eq!(number(&dest, sql), 0);
        fixture.marker();
        assert!(import(&dest, &fixture.data, &STOP, 2, || {}).unwrap());
        for call in &calls {
            record(&dest, call);
        }
        // A replay cannot add a second call or measurements. The push path's
        // separate redelivery audit is not part of this spending check.
        assert_eq!(number(&dest, "SELECT count(*) FROM usage_event"), 5);
        assert_eq!(number(&dest, sql), 0);
        let mut changed = calls[0].clone();
        changed.measurements[0].quantity_units = Some(999);
        record(&dest, &changed);
        record(&dest, &changed);
        assert_eq!(number(&dest, sql), 1);
        assert_eq!(
            number(&dest, "SELECT sum(quantity_units) FROM measurement"),
            500
        );
    }
}

#[test]
fn restore_undo_import_reads_calls_that_exist_only_in_the_taken_back_wal() {
    let fixture = Fixture::new();
    drop(fixture.source());
    let path = fixture.taken.join("store.db");
    let before = fs::read(&path).unwrap();
    let mut writer = Connection::open(&path).unwrap();
    writer
        .set_db_config(DbConfig::SQLITE_DBCONFIG_NO_CKPT_ON_CLOSE, true)
        .unwrap();
    writer.execute_batch("PRAGMA journal_mode=WAL; PRAGMA wal_autocheckpoint=0; INSERT INTO restore_takeover VALUES(1,0,1)").unwrap();
    astrocyte_core::ingest::record_event(&mut writer, &request("plexus", "only-in-wal"), AT)
        .unwrap();
    drop(writer);
    assert_eq!(fs::read(&path).unwrap(), before);
    let wal = fixture.taken.join("store.db-wal");
    let wal_before = fs::read(&wal).unwrap();
    let dest = fixture.dest();
    assert!(import(&dest, &fixture.data, &STOP, BATCH_SIZE, || {}).unwrap());
    assert_eq!(
        number(
            &dest,
            "SELECT count(*) FROM usage_event WHERE producer_ref='only-in-wal'"
        ),
        1
    );
    assert_eq!(fs::read(&path).unwrap(), before);
    assert_eq!(fs::read(&wal).unwrap(), wal_before);
}

#[test]
fn restore_undo_import_counts_only_non_replayable_calls_and_preserves_intake_evidence() {
    let fixture = Fixture::new();
    let source = fixture.source();
    record(&source, &request("magic-context", "backup"));
    boundary(&source);
    let mut magic = request("magic-context", "memory");
    magic.step_detail.finish = Some("stop".into());
    magic.step_detail.context_limit = Some(8_000);
    magic.step_detail.message_id = Some("message".into());
    magic.step_detail.estimated_measurements = vec![("input".into(), "token".into())];
    // Both raw modes aren't stored; the served standard mode leaves no override.
    magic.step_detail.requested_mode = Some("priority".into());
    magic.step_detail.served_mode = Some("standard".into());
    let mut transcript = request("pi", "transcript");
    transcript.runner = Some("thalamus".into());
    transcript.step_detail.requested_mode = Some("priority".into());
    let curated = [
        request("plexus", "search"),
        request("unknown", "new"),
        transcript,
    ];
    for call in &curated {
        record(&source, call);
    }
    source
        .ordered_write(|tx| {
            record_event_with_facts_in_tx(
                tx,
                &magic,
                AT,
                DeliveryPath::Pushed,
                None,
                Some(DecisionInputs {
                    method: "apikey",
                    facts: None,
                    deferral: None,
                    vault: Some(VaultBasis {
                        basis: ChargeBasis::MeteredApi,
                        source: Some(VaultBasisSource::Override),
                    }),
                }),
            )
            .map_err(|error| format!("{error:?}"))?;
            Ok(((), true))
        })
        .unwrap();
    let reoffered = [
        request("broca", "runner"),
        request("colliculus", "media"),
        request("pi", "own-file"),
    ];
    for call in &reoffered {
        record(&source, call);
    }
    price(&source, "USD");
    let charge = "SELECT charge_nanos FROM priced_charge JOIN usage_event USING(event_key) WHERE producer_ref='memory'";
    let amount = number(&source, charge);
    assert!(amount > 0);
    drop(source);

    let dest = fixture.dest();
    run(&dest, &STOP).unwrap().finish(&dest);
    assert_eq!(number(&dest, "SELECT count(*) FROM usage_event"), 4);
    assert_eq!(number(&dest, "SELECT count(*) FROM priced_charge"), 0);
    assert_eq!(number(&dest, "SELECT count(*) FROM usage_event WHERE producer_ref IN ('backup','runner','media','own-file')"), 0);
    assert_eq!(number(&dest, "SELECT quantity_units FROM measurement JOIN usage_event USING(event_key) WHERE producer_ref='memory'"), 100);
    assert_eq!(number(&dest, "SELECT count(*) FROM budget_event_stamp WHERE agent_id='agent' AND project_id='project' AND budget_request_id='admission'"), 4);
    assert_eq!(number(&dest, "SELECT count(*) FROM charge_basis_decision WHERE sign_in_method='apikey' AND decided_basis='metered_api'"), 1);
    assert_eq!(number(&dest, "SELECT count(*) FROM measurement_estimate JOIN step_detail USING(event_key) JOIN step_message USING(event_key) WHERE finish='stop' AND context_limit=8000 AND message_id='message'"), 1);
    assert_eq!(number(&dest, "SELECT count(*) FROM event_requested_mode JOIN usage_event USING(event_key) WHERE producer_ref='memory'"), 0);
    assert_eq!(number(&dest, "SELECT count(*) FROM event_requested_mode JOIN usage_event USING(event_key) WHERE producer_ref='transcript'"), 1);
    for call in reoffered.iter().chain(&curated).chain([&magic]) {
        record(&dest, call);
    }
    assert_eq!(number(&dest, "SELECT count(*) FROM rejected_delivery"), 0);
    assert_eq!(number(&dest, "SELECT count(*) FROM usage_event"), 7);
    price(&dest, "USD");
    assert_eq!(number(&dest, charge), amount);
}

#[test]
fn restore_undo_import_keeps_the_rowless_payer_when_the_same_attempt_gets_a_new_sequence() {
    use crate::{
        refresher::{harness_drain::HarnessSource, thalamus_payer_source::ThalamusPayerSource},
        test_support::thalamus_payer,
    };
    let fixture = Fixture::new();
    let source = fixture.source();
    boundary(&source);
    let home = tempfile::tempdir().unwrap();
    let payer = thalamus_payer::open_store(home.path());
    let reader = ThalamusPayerSource::from_data_home(home.path().to_path_buf());
    payer
        .execute_batch(
            r#"ALTER TABLE payer_record ADD COLUMN paid_credits INTEGER;
         ALTER TABLE payer_record ADD COLUMN provider_paid_credits INTEGER;
          ALTER TABLE payer_record ADD COLUMN sign_in_provider TEXT;
          ALTER TABLE payer_record ADD COLUMN sign_in_method TEXT;
         INSERT INTO payer_record(seq,attempt_id,harness,session,request_kind,recorded_at_ms,
           provider,model,charge_basis,auth_selection,account_ref,usage_json,
            paid_credits,provider_paid_credits,sign_in_provider,sign_in_method)
          VALUES(3,'attempt','pi','session','keep_warm',1000,'anthropic','claude','subscription_included',
                   'older-login','first-account','{"usage":{"input_tokens":17}}',1,1,'anthropic','oauth')"#,
        )
        .unwrap();
    reader.drain_for_health(&source, AT, &STOP).unwrap();
    assert_eq!(number(&source, "SELECT count(*) FROM usage_event"), 1);
    drop(source);
    let dest = fixture.dest();
    run(&dest, &STOP).unwrap().finish(&dest);
    assert_eq!(number(&dest, "SELECT count(*) FROM usage_event WHERE auth_selection='older-login' AND account_ref='first-account' AND charge_basis='metered_api'"), 1);
    assert_eq!(
        number(
            &dest,
            "SELECT count(*) FROM plan_credit WHERE paid_credits=1 AND provider_paid_credits=1"
        ),
        1
    );
    payer
        .execute_batch(
            "UPDATE payer_record SET seq=4,session='other-session',auth_selection='new-key',
                 sign_in_provider=NULL,sign_in_method=NULL;",
        )
        .unwrap();
    let reader = ThalamusPayerSource::from_data_home(home.path().to_path_buf());
    reader.drain_for_health(&dest, AT, &STOP).unwrap();
    assert_eq!(number(&dest, "SELECT count(*) FROM usage_event"), 1);
    assert_eq!(
        number(
            &dest,
            "SELECT count(*) FROM thalamus_payer_record WHERE seq=3 AND attempt_id='attempt'
             AND paid_credits=1 AND provider_paid_credits=1
             AND sign_in_provider='anthropic' AND sign_in_method='oauth'"
        ),
        1
    );
    assert_eq!(
        number(&dest, "SELECT through_seq FROM thalamus_payer_cursor"),
        4
    );
}

#[test]
fn restore_undo_import_keeps_the_payer_run_link_and_call_identity_once() {
    use crate::refresher::{
        harness_drain::HarnessSource,
        thalamus_payer_source::{run_link_tests::seed_frozen_end_examples, ThalamusPayerSource},
    };

    let fixture = Fixture::new();
    let source = fixture.source();
    boundary(&source);
    let home = tempfile::tempdir().unwrap();
    let (_payer, _) = seed_frozen_end_examples(home.path());
    let reader = ThalamusPayerSource::from_data_home(home.path().to_path_buf());
    reader.drain_for_health(&source, AT, &STOP).unwrap();

    let links = |state: &SharedState| {
        state.with_conn(|db| {
            let mut query = db.prepare(
                "SELECT l.attempt_id,l.turn_id,l.run_id,e.event_id,e.producer_ref
                 FROM thalamus_payer_run_link l JOIN thalamus_payer_call_identity i USING(attempt_id)
                 JOIN usage_event e USING(event_id) ORDER BY l.attempt_id,e.event_id",
            ).map_err(sql)?;
            let rows = query.query_map([], |row| {
                Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?, row.get::<_, Option<String>>(2)?,
                    row.get::<_, String>(3)?, row.get::<_, String>(4)?))
            }).map_err(sql)?;
            rows.collect::<rusqlite::Result<Vec<_>>>().map_err(sql)
        }).unwrap()
    };
    let expected = links(&source);
    assert_eq!(expected.len(), 1);
    assert_eq!(expected[0].0, "sample-worker-first-send");
    assert_eq!(expected[0].2.as_deref(), Some("run_sample_worker"));
    drop(source);

    let dest = fixture.dest();
    for pass in 0..2 {
        if pass != 0 {
            fixture.marker();
        }
        assert!(import(&dest, &fixture.data, &STOP, 1, || {}).unwrap());
        assert_eq!(links(&dest), expected);
        assert_eq!(
            number(&dest, "SELECT count(*) FROM thalamus_payer_run_link"),
            1
        );
        assert_eq!(
            number(&dest, "SELECT count(*) FROM thalamus_payer_call_identity"),
            1
        );
    }
}

fn limits(state: &SharedState) {
    crate::managed_settings::apply(
        state,
        json!({"spend_limits":{
            "overall":{"day_usd":5}, "at_limit":"refuse"
        }}),
    )
    .unwrap();
}

fn verdict(state: &SharedState, wait: bool, estimate: u64) -> serde_json::Value {
    let format = crate::ops::VerdictFormat {
        spending_unsettled: wait,
        ..Default::default()
    };
    crate::ops::op_verdict(
        state,
        &json!({"request_id":"new-model-call","kind":"model","est_cost_nanos":estimate}),
        "broca",
        format,
        || AT,
    )
    .unwrap()
}

#[test]
fn restore_undo_import_holds_limits_until_the_carried_calls_are_counted() {
    use crate::refresher::{run_pricing_walk, PricingBudget, PricingWalk};
    let fixture = Fixture::new();
    let source = fixture.source();
    boundary(&source);
    let mut call = request("magic-context", "costly");
    call.measurements[0].quantity_units = Some(1_000_000);
    for i in 0..3 {
        call.producer_ref = format!("costly-{i}");
        record(&source, &call);
    }
    let mut not_metered = request("plexus", "included");
    not_metered.charge_basis = ChargeBasis::SubscriptionIncluded;
    record(&source, &not_metered);
    drop(source);
    let dest = fixture.dest();
    crate::managed_settings::apply(
        &dest,
        json!({"spend_limits":{
            "overall":{"day_usd":10}, "at_limit":"refuse"
        }}),
    )
    .unwrap();
    dest.reconcile_budget_in_utc_for_test(AT);
    assert_eq!(verdict(&dest, true, 3_000_000_000)["decision"], "wait");
    assert_eq!(verdict(&dest, false, 3_000_000_000)["decision"], "refuse");
    let imported = run(&dest, &STOP).unwrap();
    assert_eq!(imported.pending.len(), 3);
    assert_eq!(verdict(&dest, true, 3_000_000_000)["decision"], "wait");
    install_catalog(&dest, "USD");
    let mut pricing = PricingWalk::new(PricingBudget {
        tick_events: 2,
        ..PricingBudget::WHOLE_QUEUE
    });
    pricing.begin_undo(&dest, Some(imported));
    run_pricing_walk(&dest, AT, &STOP, &mut pricing).unwrap();
    assert_eq!(
        number(
            &dest,
            "SELECT count(*) FROM priced_charge WHERE outcome='priced'"
        ),
        2
    );
    dest.reconcile_budget_in_utc_for_test(AT);
    assert!(fixture.data.join(UNDONE_NAME).is_file());
    assert_eq!(verdict(&dest, true, 3_000_000_000)["decision"], "wait");
    run_pricing_walk(&dest, AT, &STOP, &mut pricing).unwrap();
    assert!(!fixture.data.join(UNDONE_NAME).exists());
    dest.reconcile_budget_in_utc_for_test(AT);
    let refused = verdict(&dest, true, 3_000_000_000);
    assert_eq!(refused["decision"], "refuse");
    assert_eq!(refused["limit"]["spent_nanos"], 9_000_000_000_i64);
}

#[test]
fn restore_undo_import_releases_limits_when_pricing_loses_the_catalog() {
    use std::sync::Arc;

    use crate::{
        catalog_trust::{TrustedCatalog, Waiting},
        refresher::{run_pricing_walk, PricingBudget, PricingWalk},
    };

    for (code, waiting) in [
        ("unavailable", None),
        (
            fusiform_protocol::CODE_CATALOG_WITHDRAWN,
            Some(Waiting::Withdrawn),
        ),
    ] {
        let fixture = Fixture::new();
        let source = fixture.source();
        boundary(&source);
        record(&source, &request("plexus", "one"));
        record(&source, &request("plexus", "two"));
        drop(source);

        let dest = fixture.dest();
        limits(&dest);
        let catalog = TrustedCatalog::new(&dest, Arc::new(RefusingCatalog(code)));
        dest.install_catalog(Some(CatalogClient::connect(Arc::new(catalog)).unwrap()))
            .unwrap();
        assert_eq!(dest.catalog_trust().waiting(), None);

        let imported = run(&dest, &STOP).unwrap();
        assert_eq!(imported.pending.len(), 2);
        // A single attempt cannot empty the set of carried calls. Admission can
        // reopen after this slice only because the catalog cannot be used.
        let mut pricing = PricingWalk::new(PricingBudget {
            tick_events: 1,
            ..PricingBudget::WHOLE_QUEUE
        });
        pricing.begin_undo(&dest, Some(imported));
        dest.reconcile_budget_in_utc_for_test(AT);
        assert_eq!(verdict(&dest, true, 1)["decision"], "wait", "{code}");
        assert!(
            run_pricing_walk(&dest, AT, &STOP, &mut pricing).is_err(),
            "{code}"
        );
        assert_eq!(dest.catalog_trust().waiting(), waiting, "{code}");
        dest.reconcile_budget_in_utc_for_test(AT);
        assert_eq!(verdict(&dest, true, 1)["decision"], "allow", "{code}");
        assert!(!fixture.data.join(UNDONE_NAME).exists(), "{code}");
        assert_eq!(
            number(
                &dest,
                "SELECT count(*) FROM usage_event WHERE pricing_generation=0 AND currency IS NULL"
            ),
            2
        );
        assert_eq!(number(&dest, "SELECT count(*) FROM priced_charge"), 0);
        assert_eq!(number(&dest, "SELECT count(*) FROM pricing_pending"), 2);
    }
}

#[test]
fn restore_undo_import_failure_keeps_the_marker_and_releases_budget_readiness() {
    for problem in ["missing", "damaged", "unreadable", "older", "newer"] {
        let fixture = Fixture::new();
        let path = fixture.taken.join("store.db");
        match problem {
            "missing" => (),
            "damaged" => fs::write(&path, b"not sqlite at all").unwrap(),
            "unreadable" => fs::create_dir(&path).unwrap(),
            "older" | "newer" => {
                let source = fixture.source();
                execute(&source, &format!("UPDATE cortexkit_schema_version SET version={} WHERE namespace='astrocyte' AND version={}",
                    latest_schema() + if problem == "older" { 2 } else { 1 }, latest_schema()));
                if problem == "older" {
                    execute(
                        &source,
                        &format!(
                            "DELETE FROM cortexkit_schema_version WHERE version={}",
                            latest_schema() + 2
                        ),
                    );
                }
            }
            _ => unreachable!(),
        }
        let dest = fixture.dest();
        limits(&dest);
        assert!(run(&dest, &STOP).is_none(), "{problem}");
        assert!(fixture.data.join(UNDONE_NAME).is_file());
        let health = dest.public_projection().health(AT);
        assert!(
            health
                .degraded_reason
                .unwrap()
                .contains("Spending from before the undo could not be counted:"),
            "{problem}"
        );
        dest.reconcile_budget_in_utc_for_test(AT);
        assert_eq!(verdict(&dest, true, 1)["decision"], "allow", "{problem}");
    }
}

#[test]
fn restore_undo_import_without_a_takeover_row_does_not_count_backup_calls() {
    let fixture = Fixture::new();
    let source = fixture.source();
    record(&source, &request("plexus", "backup-call"));
    drop(source);
    let dest = fixture.dest();
    let imported = run(&dest, &STOP).unwrap();
    assert!(imported.pending.is_empty());
    imported.finish(&dest);
    assert!(!fixture.data.join(UNDONE_NAME).exists());
    assert_eq!(number(&dest, "SELECT count(*) FROM usage_event"), 0);
}

#[test]
fn restore_undo_import_replays_producer_settlement_and_corrections_without_copying_a_price() {
    let fixture = Fixture::new();
    let source = fixture.source();
    let mut prior = request("plexus", "prior-backup");
    prior.measurements[0].quantity_units = None;
    prior.measurements[0].quantity_exponent = None;
    record(&source, &prior);
    boundary(&source);
    let mut call = request("plexus", "followup");
    call.prior_event_ref = Some(prior.producer_ref);
    let event_id = record(&source, &call);
    price(&source, "USD");
    for (id, amount) in [("one", 3), ("two", -1)] {
        source
            .ordered_write(|tx| {
                record_adjustment_in_tx(
                    tx,
                    &AdjustmentRecordRequest {
                        event_id: event_id.clone(),
                        currency: "USD".into(),
                        amount_nanos: amount,
                        reason: AdjustmentReason::VendorRestatement,
                        occurred_at_ms: AT,
                        note: None,
                    },
                    &AdjustmentWriteContext::correction_ingest(id.into()),
                    AT,
                )
                .unwrap();
                Ok(((), true))
            })
            .unwrap();
    }
    let normal = number(&source, "SELECT charge_nanos FROM priced_charge JOIN usage_event USING(event_key) WHERE producer_ref='followup'");
    assert!(normal > 0);
    drop(source);
    for currency in ["USD", "EUR"] {
        let dest = fixture.dest();
        assert!(import(&dest, &fixture.data, &STOP, 1, || {}).unwrap());
        assert_eq!(
            number(
                &dest,
                "SELECT count(*) FROM usage_event WHERE pricing_generation=0 AND currency='USD'"
            ),
            1
        );
        assert_eq!(number(&dest, "SELECT count(*) FROM priced_charge"), 0);
        assert_eq!(number(&dest, "SELECT count(*) FROM pricing_pending"), 1);
        dest.with_conn(|db| {
            use astrocyte_core::{budget_periods::BudgetPeriods, budget_totals, report};
            let periods = BudgetPeriods::at(AT, "UTC".parse().unwrap()).unwrap();
            let totals = budget_totals::read_priced(db, periods).unwrap();
            assert!(totals.scopes.values().all(|total| total.day_nanos == 0));
            let request = report::ReportRequest {
                grain: "day".into(),
                timezone: "UTC".into(),
                from_ms: Some(AT - 1),
                to_ms: Some(AT + 1),
                ..Default::default()
            };
            let report = report::spend_report(db, &request, AT + 1).unwrap();
            assert_eq!(
                report.rows.iter().map(|row| row.events_priced).sum::<u64>(),
                0
            );
            Ok(())
        })
        .unwrap();
        assert_eq!(number(&dest, "SELECT count(*) FROM chargeability_transition WHERE to_state='billed' AND resolved_by='later_record'"), 1);
        assert_eq!(
            number(
                &dest,
                "SELECT amount_nanos FROM adjustment ORDER BY rowid LIMIT 1"
            ),
            3
        );
        assert_eq!(number(&dest, "SELECT sum(amount_nanos) FROM adjustment"), 2);
        price(&dest, currency);
        if currency == "USD" {
            assert_eq!(
                number(&dest, "SELECT charge_nanos FROM priced_charge"),
                normal
            );
        } else {
            assert_eq!(number(&dest, "SELECT count(*) FROM priced_charge WHERE outcome='unpriced' AND unpriced_reason='no_rate'
                AND json_extract(catalog_entry,'$.reason')='catalog_currency_mismatch'
                AND json_extract(catalog_entry,'$.recorded_currency')='USD'"), 1);
        }
        assert_eq!(number(&dest, "SELECT count(*) FROM pricing_pending"), 0);
        drop(dest);
        fs::remove_file(fixture.data.join("store.db")).unwrap();
        fixture.marker();
    }
}

#[test]
fn restore_undo_import_sets_aside_a_conflicting_correction_and_keeps_the_call() {
    let fixture = Fixture::new();
    let source = fixture.source();
    boundary(&source);
    let correction = |state: &SharedState, event_id: String| {
        price(state, "USD");
        state
            .ordered_write(|tx| {
                record_adjustment_in_tx(
                    tx,
                    &AdjustmentRecordRequest {
                        event_id,
                        currency: "USD".into(),
                        amount_nanos: 1,
                        occurred_at_ms: AT,
                        reason: AdjustmentReason::VendorRestatement,
                        note: None,
                    },
                    &AdjustmentWriteContext::correction_ingest("same-id".into()),
                    AT,
                )
                .unwrap();
                Ok(((), true))
            })
            .unwrap();
    };
    correction(&source, record(&source, &request("plexus", "carry")));
    drop(source);
    let dest = fixture.dest();
    correction(&dest, record(&dest, &request("plexus", "already-here")));
    assert!(import(&dest, &fixture.data, &STOP, 1, || {}).unwrap());
    assert_eq!(
        number(
            &dest,
            "SELECT count(*) FROM usage_event WHERE producer_ref='carry'"
        ),
        1
    );
    assert_eq!(number(&dest, "SELECT count(*) FROM adjustment"), 1);
    assert_eq!(number(&dest, "SELECT count(*) FROM set_aside_record WHERE source_key='restore_undo' AND reason LIKE '%CorrectionIdReused%'"), 1);
    fixture.marker();
    assert!(import(&dest, &fixture.data, &STOP, 1, || {}).unwrap());
    assert_eq!(number(&dest, "SELECT count(*) FROM set_aside_record"), 1);
}

#[test]
#[ignore = "manual import throughput measurement"]
fn restore_undo_import_benchmark_10000_calls() {
    let fixture = Fixture::new();
    let source = fixture.source();
    boundary(&source);
    for batch in 0..100 {
        source
            .ordered_write(|tx| {
                for index in 0..100 {
                    let reference = format!("call-{}", batch * 100 + index);
                    let call = request("magic-context", &reference);
                    astrocyte_core::ingest::record_event_in_tx(tx, &call, AT, DeliveryPath::Pushed)
                        .unwrap();
                }
                Ok(((), true))
            })
            .unwrap();
    }
    drop(source);
    let dest = fixture.dest();
    let start = std::time::Instant::now();
    assert!(import(&dest, &fixture.data, &STOP, BATCH_SIZE, || {}).unwrap());
    eprintln!(
        "Undo import: 10000 calls in {:.3}s",
        start.elapsed().as_secs_f64()
    );
    assert_eq!(number(&dest, "SELECT count(*) FROM usage_event"), 10_000);
}
