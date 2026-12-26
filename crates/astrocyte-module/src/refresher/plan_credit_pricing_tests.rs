//! When the pricing pass and the operator's operations may price a call paid
//! with plan credit: only by credit billing rules that were read from the Model
//! Catalog in the present period of trust.

use astrocyte_core::{multiplier::PlanPriceSource, plan_credit::PlanCredit};
use fusiform_protocol::{catalog_trust_path, PlanPricesRequest, PlanPricesResponse};
use serde_json::{json, Value};

use super::*;
use crate::ops::{dispatch, OP_BASIS_CORRECT, OP_CHARGE_EXPLAIN, OP_EVENT_REPRICE};
use crate::state::{leased_test_state, WeakState};

const CHARGE_NANOS: i64 = 3_000;

struct Timeline(PlanPricesResponse);

impl PlanPriceSource for Timeline {
    fn plan_prices(&self, _: PlanPricesRequest) -> Result<PlanPricesResponse, CatalogCallError> {
        Ok(self.0.clone())
    }
}

/// Reads a catalog reply with these credit billing rules as the refresher does.
pub(super) fn read_credit_timeline(
    state: &SharedState,
    rates_version: i64,
    rules: Value,
) -> Result<(), String> {
    let mut reply: Value = serde_json::from_str(include_str!(
        "../../../astrocyte-core/test-vectors/fusiform-charge-basis-v2/synthetic-at-transition.json"
    ))
    .unwrap();
    reply["credit_billing"] = rules;
    let reply = serde_json::from_value(reply).unwrap();
    state.refresh_charge_basis(&Timeline(reply), rates_version)
}

fn rule(from_call: i64) -> Value {
    json!({
        "provider_id": "anthropic", "auth_method": "oauth", "basis": "list_price",
        "established_at_ms": FIRST_MS + from_call,
        "source": {"ref": "fixture", "quote": "Synthetic rule."},
    })
}

fn paid(state: &SharedState, call: i64) -> String {
    record_credit_call(state, call, "metered_api", PlanCredit::new(true, None))
}

fn run(rig: &mut Rig) -> Result<PricingPass, String> {
    rig.peer.tried.lock().unwrap().clear();
    run_pricing_walk(&rig.state, 1, &NEVER_STOP, &mut rig.walk)
}

fn tried(rig: &Rig) -> Vec<i64> {
    rig.peer.tried.lock().unwrap().clone()
}

fn charges_of(state: &SharedState, event_id: &str) -> Vec<Value> {
    let explained = dispatch(state, OP_CHARGE_EXPLAIN, json!({"event_id": event_id})).unwrap();
    explained["measurements"][0]["charges"]
        .as_array()
        .unwrap()
        .clone()
}

fn correct(state: &SharedState, event_id: &str, basis: &str) -> Result<Value, (String, String)> {
    let params = json!({"event_id": event_id, "corrected_basis": basis, "reason": "checked"});
    dispatch(state, OP_BASIS_CORRECT, params)
}

fn assert_waits(result: Result<Value, (String, String)>) {
    let (code, message) = result.unwrap_err();
    assert_eq!(code, "internal");
    assert!(message.contains("have not been read yet"), "{message}");
}

/// The charge and the rule it names, for a charge priced by `rule(from_call)`.
fn assert_priced_by(charge: &Value, from_call: i64) {
    assert_eq!(charge["outcome"], "priced", "{charge}");
    assert_eq!(charge["charge_nanos"], CHARGE_NANOS);
    assert_eq!(charge["catalog_entry"]["fact_key"], "rate.input");
    assert_eq!(
        charge["catalog_entry"]["credit_billing"],
        json!({
            "provider_id": "anthropic", "auth_method": "oauth",
            "established_at_ms": FIRST_MS + from_call, "price_is_estimated": false,
        })
    );
}

/// Facts saved by a version that did not read credit rules count as unread.
#[test]
fn plan_credit_waits_for_the_first_timeline_without_holding_up_other_calls() {
    for saved_by_older_version in [false, true] {
        let directory = tempfile::tempdir().unwrap();
        if saved_by_older_version {
            let state = leased_test_state(&directory);
            read_credit_timeline(&state, 1, json!([])).unwrap();
            state
                .ordered_write(|tx| {
                    tx.execute(
                        "UPDATE charge_basis_cache
                         SET facts_json=json_remove(facts_json,'$.credit_billing')",
                        [],
                    )
                    .map_err(|error| error.to_string())?;
                    Ok(((), false))
                })
                .unwrap();
        }
        let mut rig = Rig::with_saved_facts(leased_test_state(&directory), 1, 8);
        let facts = rig.state.charge_basis_cache().snapshot();
        assert_eq!(facts.is_some(), saved_by_older_version);

        let first = paid(&rig.state, 1);
        record_credit_call(&rig.state, 2, "metered_api", None);
        let third = paid(&rig.state, 3);
        for looked_up in [vec![2], vec![]] {
            let error = run(&mut rig).unwrap_err();
            assert_eq!(
                error.matches("have not been read yet").count(),
                2,
                "{error}"
            );
            assert_eq!(tried(&rig), looked_up);
            // Each waiting call had its turn, and nothing asks for another
            // pass before the next tick.
            assert!(!rig.walk.has_more());
            assert_eq!(rig.queued(), [1, 3]);
            assert_eq!(
                rig.charges(),
                BTreeMap::from([(1, (0, 0)), (2, (1, 1)), (3, (0, 0))])
            );
        }

        // A person's request is not answered from unread rules either.
        assert_waits(dispatch(
            &rig.state,
            OP_EVENT_REPRICE,
            json!({"event_id": first}),
        ));
        correct(&rig.state, &third, "subscription_included").unwrap();
        let included = charges_of(&rig.state, &third);
        assert_waits(correct(&rig.state, &third, "metered_api"));
        assert_eq!(charges_of(&rig.state, &third), included);
        assert_eq!(rig.queued(), [1]);
        assert!(tried(&rig).is_empty());

        read_credit_timeline(&rig.state, 1, json!([rule(1)])).unwrap();
        run(&mut rig).unwrap();
        assert_eq!(tried(&rig), [1]);
        assert!(rig.queued().is_empty());
        let charges = charges_of(&rig.state, &first);
        assert_eq!(charges.len(), 1);
        assert_priced_by(&charges[0], 1);
        correct(&rig.state, &third, "metered_api").unwrap();
        let charges = charges_of(&rig.state, &third);
        assert_eq!(charges.len(), 2);
        assert_priced_by(&charges[1], 1);
    }
}

/// Saved rules decide after a restart during which the Model Catalog's rules
/// cannot be read again, and a reply that contradicts itself does not replace
/// them.
#[test]
fn plan_credit_is_priced_by_saved_rules_after_a_bad_reply_and_a_restart() {
    let directory = tempfile::tempdir().unwrap();
    let state = leased_test_state(&directory);
    read_credit_timeline(&state, 1, json!([rule(2)])).unwrap();
    let overlapping = json!([rule(2), rule(3)]);
    assert!(read_credit_timeline(&state, 2, overlapping).is_err());
    drop(state);

    let mut rig = Rig::with_saved_facts(leased_test_state(&directory), 8, 8);
    let early = paid(&rig.state, 1);
    let started = paid(&rig.state, 2);
    run(&mut rig).unwrap();
    assert_eq!(tried(&rig), [2]);
    assert_priced_by(&charges_of(&rig.state, &started)[0], 2);
    let refused = charges_of(&rig.state, &early);
    assert_eq!(refused[0]["unpriced_reason"], "no_rate");
    assert_eq!(
        refused[0]["catalog_entry"]["reason"],
        "missing_credit_billing"
    );

    // The catalog later learns that the rule started earlier.
    read_credit_timeline(&rig.state, 3, json!([rule(1)])).unwrap();
    dispatch(&rig.state, OP_EVENT_REPRICE, json!({"event_id": early})).unwrap();
    let after_reprice = charges_of(&rig.state, &early);
    assert_eq!(after_reprice.len(), 2);
    assert_priced_by(&after_reprice[1], 1);
    // Correcting the basis there and back finds the same rule and rate again.
    correct(&rig.state, &early, "subscription_included").unwrap();
    correct(&rig.state, &early, "metered_api").unwrap();
    let corrected = charges_of(&rig.state, &early);
    assert_eq!(corrected.len(), 4);
    assert_ne!(corrected[2]["outcome"], "priced");
    assert_eq!(
        corrected[3]["catalog_entry"],
        after_reprice[1]["catalog_entry"]
    );
    assert_priced_by(&corrected[3], 1);
    for (old, now) in refused.iter().chain(&after_reprice[1..]).zip(&corrected) {
        let mut old = old.clone();
        old["current"] = json!(false);
        assert_eq!(*now, old);
    }
}

/// Saved rules stop counting when the catalog's trust is withdrawn, although no
/// price has to be read to find that a call has no rule.
#[test]
fn plan_credit_is_not_decided_by_the_rules_of_a_withdrawn_catalog() {
    let directory = tempfile::tempdir().unwrap();
    let mut rig = Rig::with_saved_facts(leased_test_state(&directory), 8, 8);
    let path = catalog_trust_path(directory.path());
    std::fs::create_dir_all(path.parent().unwrap()).unwrap();
    let publish = |id: &str, trust: &str, since_ms: i64| {
        let file = json!({
            "format": "cortexkit-catalog-trust/v1", "state": trust, "id": id,
            "since_ms": since_ms, "key_list_seq": 1, "reason": "fixture",
        });
        std::fs::write(&path, file.to_string()).unwrap();
        rig.state.catalog_trust().expire_check_for_test();
    };
    let (old, new) = (
        "00000000000000000000000000000001",
        "00000000000000000000000000000002",
    );
    publish(old, "verified", 0);
    rig.state
        .configure_catalog_trust(directory.path(), rig.peer.clone())
        .unwrap();
    read_credit_timeline(&rig.state, 1, json!([])).unwrap();
    let event_id = paid(&rig.state, 1);

    publish(old, "withdrawn", 1);
    assert_waits(dispatch(
        &rig.state,
        OP_EVENT_REPRICE,
        json!({"event_id": event_id}),
    ));
    // Trusted again, but the rules of the earlier period are gone.
    publish(new, "verified", 2);
    assert_waits(dispatch(
        &rig.state,
        OP_EVENT_REPRICE,
        json!({"event_id": event_id}),
    ));
    run(&mut rig).unwrap_err();
    assert_eq!(rig.charges(), BTreeMap::from([(1, (0, 0))]));
    assert!(tried(&rig).is_empty());

    read_credit_timeline(&rig.state, 1, json!([rule(1)])).unwrap();
    run(&mut rig).unwrap();
    assert_priced_by(&charges_of(&rig.state, &event_id)[0], 1);
}

/// A catalog whose credit rules are read again while it answers for a price.
struct RulesChange {
    peer: Arc<Peer>,
    state: WeakState,
    changes: AtomicUsize,
}

impl CatalogConnection for RulesChange {
    fn catalog_status(
        &self,
        request: fusiform_protocol::StatusRequest,
    ) -> Result<fusiform_protocol::StatusResponse, CatalogCallError> {
        self.peer.catalog_status(request)
    }

    fn catalog_get(
        &self,
        request: CatalogGetRequest,
    ) -> Result<CatalogGetResponse, CatalogCallError> {
        let state = self.state.upgrade().unwrap();
        if request.at_ms > Some(FIRST_MS) && self.changes.fetch_add(1, Ordering::SeqCst) == 0 {
            // The writer is free, because no lock is held during a lookup.
            read_credit_timeline(&state, 2, json!([rule(2)])).unwrap();
        }
        self.peer.catalog_get(request)
    }
}

#[test]
fn plan_credit_is_not_priced_by_a_rule_that_was_replaced_during_the_lookup() {
    let mut rig = Rig::new(8, 8);
    let catalog = Arc::new(RulesChange {
        peer: rig.peer.clone(),
        state: rig.state.downgrade(),
        changes: AtomicUsize::new(0),
    });
    read_credit_timeline(&rig.state, 3, json!([rule(1)])).unwrap();
    rig.state
        .install_catalog(Some(CatalogClient::connect(catalog).unwrap()))
        .unwrap();
    let event_id = paid(&rig.state, 1);
    run(&mut rig).unwrap_err();
    assert_eq!(rig.queued(), [1]);
    assert_eq!(rig.charges(), BTreeMap::from([(1, (0, 0))]));

    run(&mut rig).unwrap();
    let charges = charges_of(&rig.state, &event_id);
    assert_eq!(charges.len(), 1);
    assert_eq!(
        charges[0]["catalog_entry"]["reason"],
        "missing_credit_billing"
    );
}
