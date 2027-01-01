use std::path::Path;
use std::sync::atomic::AtomicBool;

use astrocyte_core::catalog_client::CatalogClient;
use subc_protocol::FrameType;

use super::*;
use crate::ops::{
    budget_verdict_for_module_with_clock, OP_CHARGE_EXPLAIN, OP_LIMITS_STATUS, OP_REPORT,
    OP_SUBSCRIPTION_SET,
};
use crate::refresher::{
    broca_source::{tests as model_runner, BROCA_SOURCE_KEY},
    drain_once, run_pricing_pass,
};
use crate::test_support::catalog::CatalogPeer;

mod questions;

const RUN: &str = "fixture-extras-run";
// The catalog quotes $3 per million input tokens, and each attempt uses one million.
const CHARGE: i64 = 3_000_000_000;
const ESTIMATE: i64 = 4_000_000_000;
const DAY_MS: i64 = 86_400_000;

fn input_rate() -> Value {
    json!({
        "state":"priced", "units":3_000_000_000_i64, "exponent":9,
        "currency":"USD", "unit_provenance":{"kind":"stated"}
    })
}

#[derive(Clone, Copy)]
struct SignInKind {
    provider: &'static str,
    method: &'static str,
    model: &'static str,
}

impl SignInKind {
    fn credential(self, account: &str) -> String {
        format!("{}:{}:{account}", self.method, self.provider)
    }

    fn catalog(self, state: &SharedState) -> CatalogPeer {
        let basis = json!({
            "provider_id":self.provider, "auth_method":self.method, "basis":"subscription_included",
            "established_at_ms":NOW - 1, "source":{"ref":"fixture","quote":"Synthetic rule."}
        });
        let mut rule = basis.clone();
        rule["basis"] = json!("list_price");
        if self.method == "chatgpt" {
            rule["billed_as"] = json!({"rate.cache_write":"rate.input"});
            rule["above_context"] = json!("base");
            rule["unstated"] = json!(["above_context"]);
        }
        let peer = CatalogPeer::start_replay(Box::new(move |body| {
            if body["name"] == "plan.prices" {
                return Some((
                    FrameType::Response,
                    json!({
                        "prices":[], "resolved_at_ms":NOW, "tier_vocabulary":"vendor",
                        "unit_policy":"fixture prices", "charge_basis":[basis], "credit_billing":[rule]
                    }),
                ));
            }
            if body["name"] != "catalog.get" {
                return None;
            }
            let key = format!("{}/{}", self.provider, self.model);
            Some((
                FrameType::Response,
                json!({
                    "source":"synthetic", "resolved_at_ms":NOW, "catalog_version":987,
                    "models":{(key):{"rate.input":input_rate()}},
                    "withheld":[], "uncertain":[], "overridden":[]
                }),
            ))
        }));
        let client =
            Arc::new(crate::fusiform_client::FusiformClient::for_test(peer.path.clone()).unwrap());
        state
            .install_catalog(Some(CatalogClient::connect(client.clone()).unwrap()))
            .unwrap();
        state.refresh_charge_basis(client.as_ref(), 987).unwrap();
        peer
    }

    fn attempt(
        self,
        step: i64,
        account: &str,
        routed_paid: bool,
        provider_paid: Option<bool>,
    ) -> Value {
        let mut fact = json!({
            "kind":"model_attempt", "fact_id":format!("attempt-{step}"), "run_id":RUN,
            "admission_id":format!("step-{step}"), "step_id":step, "attempt":1,
            "session":{"harness":"runner","session":"fixture-session"}, "outcome":"complete",
            "provider":self.provider, "model":self.model, "account_ref":account,
            "usage_by_model":[{"provider":self.provider,"model":self.model,
                "segment_fact_id":format!("segment-{step}"), "usage":{"input_tokens":1_000_000}}],
            "reasoning_included_in_output":true, "content_received":true, "response_bytes":64,
            "auth_selection":self.credential(account), "resolved_credential_id":self.credential(account),
            "charge_basis":"subscription_included", "sent_at_ms":NOW + 10 * step,
            "recorded_at_ms":NOW + 10 * step + 1
        });
        if routed_paid {
            fact["paid_credits"] = json!(true);
        }
        if let Some(paid) = provider_paid {
            fact["provider_paid_credits"] = json!(paid);
        }
        fact
    }
}

fn append(path: &Path, sequence: i64, fact: &Value) {
    model_runner::add_segment(
        path,
        sequence,
        fact["fact_id"].as_str().unwrap(),
        &fact.to_string(),
    );
}

fn read_charge(state: &SharedState, step: i64) -> Value {
    let event_id = state
        .with_conn(|conn| {
            conn.query_row(
                "SELECT event_id FROM usage_event WHERE producer_ref=?1",
                [format!("model_attempt:attempt-{step}:0")],
                |row| row.get::<_, String>(0),
            )
            .map_err(|error| error.to_string())
        })
        .unwrap();
    dispatch(state, OP_CHARGE_EXPLAIN, json!({"event_id":event_id})).unwrap()
}

fn budget_status(state: &SharedState, now: i64) -> Value {
    state.reconcile_budget_in_utc_for_test(now);
    dispatch_with_clock(state, OP_LIMITS_STATUS, json!({}), || now).unwrap()
}

fn assert_spend(row: &Value, priced: i64, held: i64) {
    for period in ["day", "month"] {
        let spend = &row[period];
        assert_eq!(spend["priced_nanos"], priced, "{spend}");
        assert_eq!(spend["held_nanos"], held, "{spend}");
        assert_eq!(spend["estimated_nanos"], 0, "{spend}");
    }
}

fn admit(state: &SharedState, step: i64, credential: &str, estimate: i64) -> Value {
    budget_verdict_for_module_with_clock(
        state,
        &json!({
            "request_id":format!("step-{step}"), "kind":"model", "est_cost_nanos":estimate,
            "credential_id":credential, "card":"never"
        }),
        "broca",
        || NOW + 10 * step - 1,
    )
    .unwrap()
}

/// Separate the five steps in time. A count of three would still pass if we
/// dropped a call the provider says the plan covered and kept one that routing
/// expects to cost extra.
fn assert_plan_inputs(state: &SharedState, kind: SignInKind) {
    use astrocyte_core::multiplier::fleet::{read_multiplier_hours, MultiplierHoursRequest};

    let request = MultiplierHoursRequest {
        provider: if kind.provider == "openai" {
            "codex"
        } else {
            "claude"
        }
        .into(),
        interval_start_ms: NOW,
        interval_end_ms: NOW + 60,
        snapshot_at_ms: NOW + 60,
        cuts_ms: vec![NOW + 15, NOW + 25, NOW + 35, NOW + 45],
    };
    state
        .with_conn(|db| {
            let tx = db.unchecked_transaction().unwrap();
            let reply = read_multiplier_hours(&tx, &request, NOW + 60).unwrap();
            let mut kept = Vec::new();
            for slice in reply.slices {
                for input in [&slice.usage, &slice.fee] {
                    assert_eq!(
                        input
                            .by_producer
                            .values()
                            .map(|line| line.events)
                            .sum::<u64>(),
                        1
                    );
                }
                kept.push((slice.start_ms - NOW, slice.account.unwrap()));
            }
            kept.sort();
            assert_eq!(
                kept,
                [
                    (0, "fixture-first".into()),
                    (25, "fixture-first".into()),
                    (35, "fixture-second".into())
                ]
            );
            Ok(())
        })
        .unwrap();
}

fn assert_split(status: &Value, first: &str, second: &str) {
    for period in ["day", "month"] {
        // The first sign-in used credit according to routing. The second
        // sign-in has a direct confirmation. Both paid the same amount.
        for (row, calls, estimated) in [
            (&status["overall"], 2, 1),
            (&status["sign_in"][first], 1, 1),
            (&status["sign_in"][second], 1, 0),
        ] {
            assert_eq!(
                row[period]["paid_extras"],
                json!({
                    "calls":calls, "estimated_calls":estimated, "unpriced_calls":0,
                    "nanos":calls * CHARGE, "estimated_nanos":estimated * CHARGE
                })
            );
        }
    }
}

fn assert_plan_allocation(state: &SharedState, kind: SignInKind) {
    use astrocyte_core::rate_era::{fetched, publish};
    use astrocyte_core::report::{valuation::ValuationMaintenance, SummaryMaintenance};

    let history = serde_json::from_value(json!({
        "source":"synthetic", "provider_id":kind.provider, "model_id":kind.model,
        "fact_prefix":"rate.", "eras":[], "served_by_key":{
            "rate.input":[{"from_ms":0,"until_ms":null,"state":"value","value":input_rate()}]
        }
    }))
    .unwrap();
    let rate = fetched(history, kind.provider, kind.model, None).unwrap();
    let day = NOW.div_euclid(DAY_MS) * DAY_MS;
    let closed = day + DAY_MS;
    state
        .ordered_write(|tx| {
            publish(tx, &rate, NOW).unwrap();
            let mut summaries = SummaryMaintenance::default();
            for pass in 0..16 {
                if summaries.read_chunk(tx, closed).unwrap() {
                    summaries.publish(tx, closed).unwrap();
                } else if !summaries.has_pending() {
                    break;
                }
                assert!(pass < 15, "summaries did not drain");
            }
            ValuationMaintenance::prepare(tx).unwrap();
            let mut valuations = ValuationMaintenance::default();
            for pass in 0..16 {
                if valuations.read_chunk(tx, closed).unwrap() {
                    valuations.publish(tx).unwrap();
                } else if !valuations.has_pending() {
                    break;
                }
                assert!(pass < 15, "valuation did not drain");
            }
            Ok(((), true))
        })
        .unwrap();

    let report = dispatch_with_clock(
        state,
        OP_REPORT,
        json!({
            "grouping":["charge_basis","plan"], "grain":"day", "timezone":"UTC",
            "from_ms":day,"to_ms":closed
        }),
        || closed,
    )
    .unwrap();
    let rows = report["rows"].as_array().unwrap();
    assert_eq!(rows.len(), 2, "{report}");
    let row = |basis: &str| {
        rows.iter()
            .find(|row| row["charge_basis"] == basis)
            .unwrap()
    };
    let covered = row("subscription_included");
    assert_eq!(
        covered["list_value"]["nanos"], 9_000_000_000_i64,
        "{covered}"
    );
    // Both $31 monthly plans allocate $1 for this full day in January.
    assert_eq!(covered["deduced"]["nanos"], 2_000_000_000_i64, "{covered}");
    assert!(covered.get("paid_extras").is_none());
    let paid = row("metered_api");
    assert_eq!(paid["plan"], "api", "{paid}");
    assert_eq!(paid["total_nanos"], 6_000_000_000_i64, "{paid}");
    assert_eq!(paid["deduced"]["nanos"], 6_000_000_000_i64, "{paid}");
    assert_eq!(
        paid["paid_extras"],
        json!({
            "calls":2, "estimated_calls":1, "unpriced_calls":0,
            "nanos":2 * CHARGE, "estimated_nanos":CHARGE
        })
    );
}

fn counted_extras(kind: SignInKind, cap_before_paid: bool) {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("run-index.db");
    model_runner::create_store(&path, "fixture-extras", 1);
    let state = leased_test_state(&directory);
    let peer = kind.catalog(&state);
    let source = model_runner::source(&path);
    let first = kind.credential("fixture-first");
    let second = kind.credential("fixture-second");
    let cap = |state: &SharedState| {
        limits(
            state,
            json!({
                "overall":{"day_usd":10}, "sign_in":{(&first):{"day_usd":5}, (&second):{"day_usd":5}},
                "time_zone":"UTC", "at_limit":"card"
            }),
        );
        state.publish_card_capabilities(Some(cards::tests::capabilities_with_presence(true)));
    };
    for account in ["fixture-first", "fixture-second"] {
        dispatch(
            &state,
            OP_SUBSCRIPTION_SET,
            json!({
                "account_ref":account, "provider":kind.provider, "plan_name":"fixture-plan",
                "recurring_cost_minor":3100, "currency":"USD", "amount_exponent":2,
                "period":"month", "effective_from":NOW - DAY_MS
            }),
        )
        .unwrap();
    }

    let record = |step, account, routed_paid, provider_paid, amount| {
        append(
            &path,
            step,
            &kind.attempt(step, account, routed_paid, provider_paid),
        );
        let now = NOW + 10 * step + 1;
        let drained = drain_once(&state, &source, BROCA_SOURCE_KEY, 100, now).unwrap();
        assert_eq!(drained.events_recorded, 1, "step {step}: {drained:?}");
        assert_eq!(drained.quarantined_redeliveries, 0);
        run_pricing_pass(&state, now, &AtomicBool::new(false)).unwrap();
        let explained = read_charge(&state, step);
        let charge = &explained["measurements"][0]["charges"][0];
        let outcome = if amount == 0 { "covered" } else { "priced" };
        assert_eq!(charge["outcome"], outcome, "step {step}: {explained}");
        assert_eq!(charge["charge_nanos"], amount, "step {step}: {explained}");
        if amount > 0 {
            let credit = &charge["catalog_entry"]["credit_billing"];
            assert_eq!(credit["auth_method"], kind.method, "{charge}");
            assert_eq!(credit["provider_id"], kind.provider, "{charge}");
        }
        budget_status(&state, now)
    };

    let status = record(1, "fixture-first", false, None, 0);
    assert_spend(&status["overall"], 0, 0);
    if cap_before_paid {
        cap(&state);
        budget_status(&state, NOW + 18);
    }
    let admitted = admit(&state, 2, &first, ESTIMATE);
    if cap_before_paid {
        hold(&admitted);
        let status = budget_status(&state, NOW + 19);
        assert_spend(&status["overall"], 0, ESTIMATE);
        assert_spend(&status["sign_in"][&first], 0, ESTIMATE);
        assert_spend(&status["sign_in"][&second], 0, 0);
    } else {
        assert_eq!(admitted, json!({"decision":"allow"}));
    }
    let status = record(2, "fixture-first", true, None, CHARGE);
    assert_spend(&status["overall"], CHARGE, 0);
    assert_spend(&status["sign_in"][&first], CHARGE, 0);
    if !cap_before_paid {
        cap(&state);
    }

    let status = record(3, "fixture-first", true, Some(false), 0);
    assert_spend(&status["overall"], CHARGE, 0);
    assert_spend(&status["sign_in"][&first], CHARGE, 0);
    assert_spend(&status["sign_in"][&second], 0, 0);
    let status = record(4, "fixture-second", false, None, 0);
    assert_spend(&status["overall"], CHARGE, 0);
    assert_spend(&status["sign_in"][&second], 0, 0);
    hold(&admit(&state, 5, &second, ESTIMATE));
    let status = record(5, "fixture-second", false, Some(true), CHARGE);
    assert_split(&status, &first, &second);
    assert_spend(&status["overall"], 6_000_000_000, 0);
    assert_spend(&status["sign_in"][&first], CHARGE, 0);
    assert_spend(&status["sign_in"][&second], CHARGE, 0);

    if cap_before_paid {
        assert_plan_allocation(&state, kind);
        assert_plan_inputs(&state, kind);
    }

    let before = [read_charge(&state, 2), read_charge(&state, 5)];
    state.flush_budget_mirror().unwrap();
    drop(state);
    let _ = peer.finish();

    // A changed export epoch makes the reader see the same five facts again.
    rusqlite::Connection::open(&path)
        .unwrap()
        .execute("UPDATE export_meta SET source_epoch=2", [])
        .unwrap();
    let state = leased_test_state(&directory);
    crate::hydrate_startup(&state);
    cap(&state);
    let drained = drain_once(&state, &source, BROCA_SOURCE_KEY, 100, NOW + 55).unwrap();
    assert_eq!(drained.events_recorded, 5, "{drained:?}");
    assert_eq!(drained.quarantined_redeliveries, 0);
    run_pricing_pass(&state, NOW + 55, &AtomicBool::new(false)).unwrap();
    assert_eq!([read_charge(&state, 2), read_charge(&state, 5)], before);
    if cap_before_paid {
        assert_plan_inputs(&state, kind);
    }
    let status = budget_status(&state, NOW + 55);
    assert_split(&status, &first, &second);
    assert_spend(&status["overall"], 6_000_000_000, 0);
    assert_spend(&status["sign_in"][&first], CHARGE, 0);
    assert_spend(&status["sign_in"][&second], CHARGE, 0);

    let refused = admit(&state, 6, &first, CHARGE);
    assert_eq!(refused["decision"], "refuse", "{refused}");
    assert_eq!(refused["limit"]["scope"], "sign_in", "{refused}");
    assert!(refused.get("hold_id").is_none());
    assert!(refused.get("card_id").is_none());
    state.with_budget_ledger(|ledger, _, _| {
        assert!(ledger.holds.by_increment("step-6").is_none());
        assert!(ledger.cards().is_empty());
    });
}

#[test]
fn chatgpt_extras_count_with_cap_before_and_after_first_charge() {
    for cap_before_paid in [true, false] {
        counted_extras(
            SignInKind {
                provider: "openai",
                method: "chatgpt",
                model: "gpt-fixture",
            },
            cap_before_paid,
        );
    }
}

#[test]
fn anthropic_extras_count_with_cap_before_and_after_first_charge() {
    for cap_before_paid in [true, false] {
        counted_extras(
            SignInKind {
                provider: "anthropic",
                method: "oauth",
                model: "claude-fixture",
            },
            cap_before_paid,
        );
    }
}
