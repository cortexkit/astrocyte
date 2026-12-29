use serde_json::json;

use super::{attach, PlanCredit, StatedSignIn};
use crate::charge_basis::{paying_credential, vault_sign_in_method};
use crate::ingest::EventRecordRequest;

fn evidence_for(
    provider: Option<&str>,
    credential: Option<&str>,
    marks: Option<PlanCredit>,
) -> Option<PlanCredit> {
    super::evidence_for(provider, credential, StatedSignIn::default(), marks)
}

fn evidence_for_event(event: &EventRecordRequest, marks: Option<PlanCredit>) -> Option<PlanCredit> {
    evidence_for(event.provider.as_deref(), paying_credential(event), marks)
}

#[test]
fn plan_credit_stated_sign_in_overrides_the_name_per_member() {
    let mark = PlanCredit::new(true, None);
    for (sample, provider, name, sign_in, accepted) in [
        // A continuation is evaluated using its own statement, like any other attempt.
        (
            "both_known",
            "anthropic",
            "old-login",
            (Some("anthropic"), Some("oauth")),
            true,
        ),
        (
            "absent_when_unknown_and_on_older_records",
            "openai",
            "chatgpt:openai",
            (None, None),
            true,
        ),
        (
            "method_unknown",
            "anthropic",
            "oauth:other:seat",
            (Some("anthropic"), None),
            true,
        ),
        (
            "continuation_held_to_the_same_provider",
            "openai",
            "old-login",
            (Some("openai"), Some("chatgpt")),
            true,
        ),
        (
            "continuation_without_evidence",
            "anthropic",
            "old-login",
            (None, None),
            false,
        ),
        (
            "wrong stated provider",
            "openai",
            "chatgpt:openai",
            (Some("anthropic"), None),
            false,
        ),
        (
            "wrong stated method",
            "openai",
            "chatgpt:openai",
            (None, Some("apikey")),
            false,
        ),
        (
            "unknown stated method",
            "openai",
            "chatgpt:openai",
            (None, Some("future")),
            false,
        ),
        (
            "method alone",
            "openai",
            "apikey:openai:seat",
            (None, Some("chatgpt")),
            true,
        ),
        (
            "both empty",
            "openai",
            "chatgpt:openai",
            (Some(""), Some("")),
            true,
        ),
        (
            "partial evidence cannot read a malformed name",
            "openai",
            "chatgpt:openai:",
            (Some("openai"), None),
            false,
        ),
        (
            "stated provider alias",
            "anthropic",
            "old-login",
            (Some("anthropic-platform"), Some("oauth")),
            true,
        ),
        (
            "provider alias in name",
            "openai",
            "chatgpt:openai-platform:seat",
            (None, None),
            true,
        ),
        (
            "unrelated billed provider",
            "google",
            "old-login",
            (Some("openai"), Some("chatgpt")),
            false,
        ),
    ] {
        let stated = StatedSignIn {
            provider: sign_in.0,
            method: sign_in.1,
        };
        assert_eq!(
            super::evidence_for(Some(provider), Some(name), stated, mark),
            if accepted { mark } else { None },
            "{sample}"
        );
    }
}

fn request(
    provider: Option<&str>,
    resolved_credential: Option<&str>,
    auth_selection: Option<&str>,
) -> EventRecordRequest {
    let mut event: EventRecordRequest = serde_json::from_value(json!({
        "producer": "broca",
        "producer_ref": "fact-1",
        "charge_basis": "subscription_included",
        "measurements": [{
            "role": "input", "unit": "token", "kind": "billed", "source": "usage.input",
            "quantity_units": 10, "quantity_exponent": 0
        }]
    }))
    .unwrap();
    assert_eq!(
        event.plan_credit, None,
        "serde skip defaults plan_credit to None"
    );
    event.provider = provider.map(str::to_owned);
    event.resolved_credential = resolved_credential.map(str::to_owned);
    event.auth_selection = auth_selection.map(str::to_owned);
    event
}

const MARKS: [PlanCredit; 4] = [
    PlanCredit {
        paid_credits: true,
        provider_paid_credits: None,
    },
    PlanCredit {
        paid_credits: true,
        provider_paid_credits: Some(true),
    },
    PlanCredit {
        paid_credits: true,
        provider_paid_credits: Some(false),
    },
    PlanCredit {
        paid_credits: false,
        provider_paid_credits: Some(true),
    },
];

#[test]
fn none_is_the_only_representation_of_both_flags_absent() {
    assert_eq!(PlanCredit::new(false, None), None);

    for (paid_credits, provider_paid_credits) in [
        (true, None),
        (false, Some(false)),
        (true, Some(false)),
        (false, Some(true)),
        (true, Some(true)),
    ] {
        let built = PlanCredit::new(paid_credits, provider_paid_credits);
        assert_eq!(
            built,
            Some(PlanCredit {
                paid_credits,
                provider_paid_credits
            })
        );
    }

    // Even an explicitly constructed empty mark passed as `Some` normalizes to
    // `None` on an otherwise eligible call, never landing on an event as `Some`.
    let empty = PlanCredit {
        paid_credits: false,
        provider_paid_credits: None,
    };
    assert_eq!(
        evidence_for(Some("openai"), Some("chatgpt:openai"), Some(empty)),
        None
    );
}

#[test]
fn paid_attempt_follows_provider_answer_else_routing_mark() {
    for (paid_credits, provider_paid_credits, expected_paid) in [
        (true, None, true),
        (false, None, false),
        (false, Some(true), true),
        (true, Some(true), true),
        (true, Some(false), false),
        (false, Some(false), false),
    ] {
        let mark = PlanCredit {
            paid_credits,
            provider_paid_credits,
        };
        assert_eq!(mark.is_paid(), expected_paid, "{mark:?}");
    }
}

#[test]
fn shared_check_keeps_evidence_only_for_the_two_sign_in_pairs() {
    for (provider, credential, expected_method) in [
        ("openai", "chatgpt:openai", "chatgpt"),
        ("openai", "chatgpt:openai:example", "chatgpt"),
        ("openai", "chatgpt:openai:seat-a", "chatgpt"),
        ("anthropic", "oauth:anthropic", "oauth"),
        ("anthropic", "oauth:anthropic:example", "oauth"),
        ("anthropic", "oauth:anthropic:login", "oauth"),
    ] {
        assert_eq!(vault_sign_in_method(credential), Some(expected_method));
        for mark in MARKS {
            assert_eq!(
                evidence_for(Some(provider), Some(credential), Some(mark)),
                Some(mark),
                "pair ({provider}, {credential}) must keep {mark:?}"
            );
        }

        let event = request(Some(provider), Some(credential), Some("cred-1"));
        for mark in MARKS {
            assert_eq!(
                evidence_for_event(&event, Some(mark)),
                Some(mark),
                "paying_credential must prefer resolved_credential over auth_selection"
            );
        }
        assert_eq!(event.plan_credit, None, "check does not mutate the request");
    }
}

#[test]
fn shared_check_drops_well_formed_marks_for_every_other_pair() {
    for (provider, credential) in [
        // API keys and gateways on the right vendor are still not plan sign-ins.
        (Some("openai"), Some("apikey:openai:example")),
        (Some("anthropic"), Some("apikey:anthropic:key-1")),
        (Some("openai"), Some("gateway:openai:team")),
        (Some("anthropic"), Some("gateway:anthropic-gw-acme")),
        // Vault sign-in methods that do not belong to this vendor's pair.
        (Some("openai"), Some("oauth:openai:token")),
        (Some("anthropic"), Some("chatgpt:anthropic")),
        // The credential's vendor and the normalized billed provider disagree.
        (Some("openai"), Some("oauth:anthropic:login")),
        (Some("anthropic"), Some("chatgpt:openai:example")),
        (Some("openai"), Some("chatgpt:wrong-provider:seat")),
        (Some("anthropic"), Some("oauth:wrong-provider:seat")),
        // Unrelated providers, including gateways and unnormalized aliases.
        (Some("google"), Some("oauth:anthropic:login")),
        (Some("openrouter"), Some("chatgpt:openai:example")),
        (Some("openai-codex"), Some("chatgpt:openai:example")),
        (Some("openai-platform"), Some("chatgpt:openai:example")),
        (Some("OpenAI"), Some("chatgpt:openai")),
        (Some("openai"), Some("CHATGPT:openai")),
        // Plugin selections name no vault sign-in; never infer behind them.
        (Some("openai"), Some("cred-1")),
        (Some("anthropic"), Some("cred-1")),
        (Some("openai"), Some(r#"["local","chatgpt:openai"]"#)),
        (Some("anthropic"), Some(r#"["local","oauth:anthropic"]"#)),
        (Some("openai"), Some(r#"["chatgpt:openai"]"#)),
        // Malformed credential spellings.
        (Some("openai"), Some("chatgpt:openai:")),
        (Some("openai"), Some("chatgpt:openai:seat:extra")),
        (Some("anthropic"), Some("oauth:anthropic:")),
        (Some("anthropic"), Some("oauth:anthropic:a:b")),
        (Some("openai"), Some("chatgpt")),
        (Some("openai"), Some("chatgpt:")),
        (Some("openai"), Some("")),
        // Missing side of the pair.
        (Some("openai"), None),
        (None, Some("chatgpt:openai")),
        (None, Some("oauth:anthropic")),
    ] {
        for mark in MARKS {
            assert_eq!(
                evidence_for(provider, credential, Some(mark)),
                None,
                "pair ({provider:?}, {credential:?}) must drop {mark:?}"
            );
        }
        assert_eq!(evidence_for(provider, credential, None), None);
    }
}

#[test]
fn event_check_uses_paying_credential_precedence_and_never_infers() {
    let mark = PlanCredit::new(true, Some(false));

    // `resolved_credential` wins when present; no fallback to `auth_selection`.
    let api_key_resolved = request(
        Some("openai"),
        Some("apikey:openai:key"),
        Some("chatgpt:openai:auth"),
    );
    assert_eq!(evidence_for_event(&api_key_resolved, mark), None);

    // Without `resolved_credential`, `paying_credential` falls back to `auth_selection`.
    let auth_fallback = request(Some("openai"), None, Some("chatgpt:openai:auth"));
    assert_eq!(evidence_for_event(&auth_fallback, mark), mark);

    // Plugin selection with no resolved credential: nothing is inferred from
    // account, model, provider or any other request field.
    let mut plugin = request(Some("openai"), None, Some("cred-1"));
    plugin.account_ref = Some("chatgpt:openai:example".into());
    plugin.model = Some("chatgpt:openai".into());
    let snapshot = plugin.clone();
    for mark in MARKS {
        assert_eq!(evidence_for_event(&plugin, Some(mark)), None);
    }
    assert_eq!(
        plugin, snapshot,
        "eligibility check must not mutate the request"
    );
}

#[test]
fn each_share_is_checked_on_its_own_provider_not_the_envelope() {
    // The envelope says `google`; share 0 is OpenAI, share 1 is Anthropic and
    // share 2 is an API-key OpenAI share. Checking each share on its own
    // provider keeps evidence only on share 0, whatever the envelope says.
    let credential = Some("chatgpt:openai:example");
    let mark = PlanCredit::new(true, None);
    let envelope_provider = Some("google");
    assert_eq!(
        evidence_for(envelope_provider, credential, mark),
        None,
        "envelope provider itself is not eligible for this mark"
    );

    let share_providers = [Some("openai"), Some("anthropic"), Some("openai")];
    let decided: Vec<Option<PlanCredit>> = share_providers
        .iter()
        .enumerate()
        .map(|(index, provider)| {
            let paying = if index == 2 {
                Some("apikey:openai:example")
            } else {
                credential
            };
            evidence_for(*provider, paying, mark)
        })
        .collect();
    assert_eq!(decided, vec![mark, None, None]);
}

#[test]
fn event_record_request_serde_skips_plan_credit_and_refuses_credit_fields() {
    let base = json!({
        "producer": "broca",
        "producer_ref": "fact-1",
        "charge_basis": "metered_api",
    });
    let event: EventRecordRequest = serde_json::from_value(base.clone()).unwrap();
    assert_eq!(event.plan_credit, None);

    let mut populated = event.clone();
    populated.plan_credit = PlanCredit::new(true, Some(true));
    populated.raw_plan_credit = PlanCredit::new(true, None);
    let serialized = serde_json::to_value(&populated).unwrap();
    assert_eq!(serialized, serde_json::to_value(&event).unwrap());
    assert!(serialized.get("plan_credit").is_none());

    for extra in [
        json!({"plan_credit": {"paid_credits": true}}),
        json!({"plan_credit": null}),
        json!({"raw_plan_credit": {"paid_credits": true}}),
        json!({"paid_credits": true}),
        json!({"paid_credits": false}),
        json!({"provider_paid_credits": true}),
        json!({"provider_paid_credits": false}),
        json!({"provider_paid_credits": null}),
    ] {
        let mut attempted = base.as_object().unwrap().clone();
        for (key, value) in extra.as_object().unwrap() {
            attempted.insert(key.clone(), value.clone());
        }
        let refused =
            serde_json::from_value::<EventRecordRequest>(serde_json::Value::Object(attempted));
        assert!(refused.is_err(), "credit field {extra} must be refused");
    }
}

mod ledger {
    use super::*;
    use crate::broca::{self, Attempt, AttemptCall, AttemptDetail};
    use crate::charge_basis::{
        self, ChargeBasisFacts, DecisionInputs, Deferral, DeferralCause, VaultBasis,
        VaultBasisSource,
    };
    use crate::fact::ChargeBasis;
    use crate::ingest::{self, DeliveryPath, EventOwner, EventRecordOutcome, RecordDisposition};
    use rusqlite::{params, Connection, OptionalExtension};
    use std::collections::BTreeSet;

    fn event(
        reference: &str,
        provider: &str,
        credential: &str,
        producer_basis: &str,
    ) -> EventRecordRequest {
        serde_json::from_value(json!({
            "producer": "broca",
            "producer_ref": reference,
            "provider": provider,
            "model": "model-credit",
            "auth_selection": credential,
            "charge_basis": producer_basis,
            "occurred_at_ms": 1_000_000,
            "measurements": [
                {"role": "input", "unit": "token", "kind": "billed", "source": "usage.input",
                 "quantity_units": 10, "quantity_exponent": 0},
                {"role": "output", "unit": "token", "kind": "billed", "source": "usage.output",
                 "quantity_units": 4, "quantity_exponent": 0}
            ]
        }))
        .unwrap()
    }

    fn record(
        conn: &Connection,
        request: &EventRecordRequest,
        at: i64,
        delivery: DeliveryPath,
        inputs: Option<DecisionInputs<'_>>,
    ) -> EventRecordOutcome {
        let tx = conn.unchecked_transaction().unwrap();
        let outcome =
            ingest::record_event_with_facts_in_tx(&tx, request, at, delivery, None, inputs)
                .unwrap();
        tx.commit().unwrap();
        outcome
    }

    fn count_where(conn: &Connection, sql: &str, event_id: &str) -> i64 {
        conn.query_row(sql, [event_id], |row| row.get(0)).unwrap()
    }

    fn evidence_of(conn: &Connection, event_id: &str) -> Option<PlanCredit> {
        conn.query_row(
            "SELECT p.paid_credits,p.provider_paid_credits FROM plan_credit p
             JOIN usage_event e USING(event_key) WHERE e.event_id=?1",
            [event_id],
            |row| {
                Ok(PlanCredit::new(
                    row.get::<_, bool>(0)?,
                    row.get::<_, Option<bool>>(1)?,
                ))
            },
        )
        .optional()
        .unwrap()
        .flatten()
    }

    fn decision_of(conn: &Connection, event_id: &str) -> Option<(String, String, String, String)> {
        conn.query_row(
            "SELECT d.sign_in_method,d.producer_basis,d.decided_basis,d.source
             FROM charge_basis_decision d JOIN usage_event e USING(event_key)
             WHERE e.event_id=?1",
            [event_id],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?)),
        )
        .optional()
        .unwrap()
    }

    fn event_basis(conn: &Connection, event_id: &str) -> String {
        conn.query_row(
            "SELECT charge_basis FROM usage_event WHERE event_id=?1",
            [event_id],
            |row| row.get(0),
        )
        .unwrap()
    }

    fn catalog_facts(pair_basis: &str, plan_basis: &str) -> ChargeBasisFacts {
        let mut reply: serde_json::Value = serde_json::from_str(include_str!(
            "../../test-vectors/fusiform-charge-basis-v2/synthetic-at-transition.json"
        ))
        .unwrap();
        reply["charge_basis"] = json!([
            {"auth_method":"chatgpt","basis":pair_basis,"established_at_ms":1,"provider_id":"openai",
             "source":{"quote":"synthetic","ref":"https://example.invalid/rule"}},
            {"auth_method":"oauth","basis":pair_basis,"established_at_ms":1,"provider_id":"anthropic",
             "source":{"quote":"synthetic","ref":"https://example.invalid/rule"}}
        ]);
        reply["plan_charge_basis"] = json!([
            {"tier":"plus","basis":plan_basis,"established_at_ms":1,"provider_id":"openai",
             "source":{"quote":"synthetic","ref":"https://example.invalid/rule"}},
            {"tier":"pro","basis":plan_basis,"established_at_ms":1,"provider_id":"anthropic",
             "source":{"quote":"synthetic","ref":"https://example.invalid/rule"}}
        ]);
        ChargeBasisFacts::from_catalog(serde_json::from_value(reply).unwrap()).unwrap()
    }

    fn rows_of(conn: &Connection, table: &str) -> Vec<Vec<rusqlite::types::Value>> {
        let probe = conn.prepare(&format!("SELECT * FROM {table}")).unwrap();
        let width = probe.column_count();
        drop(probe);
        let order = (1..=width)
            .map(|i| i.to_string())
            .collect::<Vec<_>>()
            .join(",");
        let mut statement = conn
            .prepare(&format!("SELECT * FROM {table} ORDER BY {order}"))
            .unwrap();
        statement
            .query_map([], |row| {
                (0..width)
                    .map(|i| row.get::<_, rusqlite::types::Value>(i))
                    .collect()
            })
            .unwrap()
            .collect::<rusqlite::Result<Vec<_>>>()
            .unwrap()
    }

    #[test]
    fn plan_credit_decision_matrix_holds_without_inputs_against_vault_catalog_and_deferral() {
        let facts_metered = catalog_facts("metered_api", "metered_api");
        let facts_included = catalog_facts("subscription_included", "subscription_included");
        let cases = [
            // (routing, provider answer, expected basis, is_paid)
            (true, None, "metered_api", true),
            (true, Some(false), "subscription_included", false),
            (false, Some(true), "metered_api", true),
            (false, Some(false), "subscription_included", false),
            (true, Some(true), "metered_api", true),
        ];
        let mut counter = 0;
        for (paid_credits, provider_paid, expected_basis, expected_paid) in cases {
            let mark = PlanCredit::new(paid_credits, provider_paid).unwrap();
            assert_eq!(mark.is_paid(), expected_paid);
            let producer_bases = if expected_basis == "metered_api" {
                ["subscription_included", "unknown"]
            } else {
                ["metered_api", "unknown"]
            };
            for (provider, credential, method) in [
                ("openai", "chatgpt:openai", "chatgpt"),
                ("openai", "chatgpt:openai:work", "chatgpt"),
                ("anthropic", "oauth:anthropic", "oauth"),
                ("anthropic", "oauth:anthropic:seat", "oauth"),
            ] {
                for producer_basis in producer_bases {
                    let opposite = if expected_basis == "metered_api" {
                        ChargeBasis::SubscriptionIncluded
                    } else {
                        ChargeBasis::MeteredApi
                    };
                    let scenarios: Vec<(&str, Option<DecisionInputs<'_>>)> = vec![
                        ("no-inputs", None),
                        (
                            "catalog-pair-and-plan",
                            Some(DecisionInputs {
                                method,
                                vault: None,
                                facts: Some(if expected_basis == "metered_api" {
                                    &facts_included
                                } else {
                                    &facts_metered
                                }),
                                deferral: None,
                            }),
                        ),
                        (
                            "withdrawn",
                            Some(DecisionInputs {
                                method,
                                vault: None,
                                facts: None,
                                deferral: Some(Deferral {
                                    cause: DeferralCause::Withdrawn,
                                    catalog_judges: true,
                                }),
                            }),
                        ),
                        (
                            "unreadable",
                            Some(DecisionInputs {
                                method,
                                vault: Some(VaultBasis {
                                    basis: opposite,
                                    source: Some(VaultBasisSource::Plan),
                                }),
                                facts: None,
                                deferral: Some(Deferral {
                                    cause: DeferralCause::Unreadable,
                                    catalog_judges: true,
                                }),
                            }),
                        ),
                        (
                            "trust-changed",
                            Some(DecisionInputs {
                                method,
                                vault: None,
                                facts: Some(&facts_included),
                                deferral: Some(Deferral {
                                    cause: DeferralCause::TrustChanged,
                                    catalog_judges: true,
                                }),
                            }),
                        ),
                        (
                            "vault-override-opposite",
                            Some(DecisionInputs {
                                // Even a wrong method label in inputs must not
                                // replace the credential's sign-in method.
                                method: "apikey",
                                vault: Some(VaultBasis {
                                    basis: opposite,
                                    source: Some(VaultBasisSource::Override),
                                }),
                                facts: None,
                                deferral: None,
                            }),
                        ),
                        (
                            "override-under-deferral",
                            Some(DecisionInputs {
                                method,
                                vault: Some(VaultBasis {
                                    basis: opposite,
                                    source: Some(VaultBasisSource::Override),
                                }),
                                facts: None,
                                deferral: Some(Deferral {
                                    cause: DeferralCause::Withdrawn,
                                    catalog_judges: true,
                                }),
                            }),
                        ),
                    ];
                    for (label, inputs) in scenarios {
                        counter += 1;
                        let conn = crate::test_support::conn();
                        // A person's vault override in vault_plan_history too.
                        conn.execute(
                            "INSERT INTO vault_plan_history(credential_id,provider,account_id,plan_tier,plan_key,source,effective_from_ms,observed_at_ms)
                             VALUES(?1,?2,'acct','plus',?3,'detected',1,1)",
                            params![credential, provider, format!("{provider}/plus")],
                        )
                        .unwrap();
                        let mut req = event(
                            &format!("matrix-{counter}"),
                            provider,
                            credential,
                            producer_basis,
                        );
                        req.plan_credit = Some(mark);
                        // Missing owner and budget never disqualify a mark.
                        assert!(req.owner.is_none() && req.budget_request_id.is_none());
                        req.work_class = None;
                        let outcome = record(&conn, &req, 1_000_100, DeliveryPath::Read, inputs);
                        assert_eq!(outcome.disposition, RecordDisposition::Recorded, "{label}");
                        assert_eq!(
                            event_basis(&conn, &outcome.event_id),
                            expected_basis,
                            "{label} {mark:?} {provider}/{credential} producer={producer_basis}"
                        );
                        assert_eq!(
                            evidence_of(&conn, &outcome.event_id),
                            Some(mark),
                            "{label} evidence row"
                        );
                        assert_eq!(
                            decision_of(&conn, &outcome.event_id),
                            Some((
                                method.to_string(),
                                producer_basis.to_string(),
                                expected_basis.to_string(),
                                "producer".to_string(),
                            )),
                            "{label} charge_basis_decision row"
                        );
                        assert_eq!(
                            count_where(
                                &conn,
                                "SELECT count(*) FROM charge_basis_deferred d
                                 JOIN usage_event e USING(event_key) WHERE e.event_id=?1",
                                &outcome.event_id,
                            ),
                            0,
                            "{label} never deferred"
                        );
                        assert_eq!(charge_basis::deferred_count(&conn).unwrap(), 0);
                        assert!(charge_basis::deferred_calls(&conn, 0, 10)
                            .unwrap()
                            .is_empty());
                        // The plan row stored exactly 0/1/NULL integers.
                        let raw: (i64, Option<i64>) = conn
                            .query_row(
                                "SELECT paid_credits,provider_paid_credits FROM plan_credit p
                                 JOIN usage_event e USING(event_key) WHERE e.event_id=?1",
                                [&outcome.event_id],
                                |row| Ok((row.get(0)?, row.get(1)?)),
                            )
                            .unwrap();
                        let expected_paid_int = if paid_credits { 1 } else { 0 };
                        assert_eq!(
                            raw,
                            (
                                expected_paid_int,
                                provider_paid.map(|b| if b { 1 } else { 0 })
                            )
                        );
                    }
                }
            }
        }
    }

    #[test]
    fn plan_credit_both_absent_leaves_existing_decision_unchanged() {
        let facts = catalog_facts("metered_api", "metered_api");
        for explicit_empty in [false, true] {
            for producer_basis in ["subscription_included", "metered_api", "unknown"] {
                let conn = crate::test_support::conn();
                let mut plain = event(
                    "unmarked-control",
                    "openai",
                    "chatgpt:openai:work",
                    producer_basis,
                );
                let plain_out = record(
                    &conn,
                    &plain,
                    1_000_100,
                    DeliveryPath::Read,
                    Some(DecisionInputs {
                        method: "chatgpt",
                        vault: None,
                        facts: Some(&facts),
                        deferral: None,
                    }),
                );
                let plain_basis = event_basis(&conn, &plain_out.event_id);
                let plain_decision = decision_of(&conn, &plain_out.event_id);

                plain.producer_ref = "candidate".into();
                if explicit_empty {
                    plain.plan_credit = Some(PlanCredit {
                        paid_credits: false,
                        provider_paid_credits: None,
                    });
                }
                let candidate_out = record(
                    &conn,
                    &plain,
                    1_000_100,
                    DeliveryPath::Read,
                    Some(DecisionInputs {
                        method: "chatgpt",
                        vault: None,
                        facts: Some(&facts),
                        deferral: None,
                    }),
                );
                assert_eq!(
                    event_basis(&conn, &candidate_out.event_id),
                    plain_basis,
                    "existing decision unchanged"
                );
                assert_eq!(decision_of(&conn, &candidate_out.event_id), plain_decision);
                assert_eq!(evidence_of(&conn, &candidate_out.event_id), None);
            }
            // With no DecisionInputs an unmarked call keeps the producer basis and writes no decision row.
            let conn = crate::test_support::conn();
            let mut req = event(
                "unmarked-no-inputs",
                "anthropic",
                "oauth:anthropic:work",
                "subscription_included",
            );
            req.plan_credit = PlanCredit::new(false, None);
            let outcome = record(&conn, &req, 1_000_100, DeliveryPath::Read, None);
            assert_eq!(
                event_basis(&conn, &outcome.event_id),
                "subscription_included"
            );
            assert_eq!(decision_of(&conn, &outcome.event_id), None);
            assert_eq!(evidence_of(&conn, &outcome.event_id), None);
            assert_eq!(
                conn.query_row("SELECT count(*) FROM plan_credit", [], |r| r
                    .get::<_, i64>(0))
                    .unwrap(),
                0
            );
        }
    }

    #[test]
    fn plan_credit_other_pairs_and_plugin_selections_are_dropped_like_unmarked() {
        let cases = [
            ("openai", "apikey:openai:key-1"),
            ("anthropic", "apikey:anthropic:key-1"),
            ("openai", "gateway:openai:team"),
            ("anthropic", "gateway:anthropic-gw"),
            ("openai", "oauth:openai:token"),
            ("anthropic", "chatgpt:anthropic:x"),
            ("openai-codex", "chatgpt:openai:work"),
            ("google", "chatgpt:openai:work"),
            // Sign-in plugin selections name no vault sign-in.
            ("openai", "cred-1"),
            ("anthropic", "cred-1"),
            ("openai", r#"["local","hash","uuid",1]"#),
            ("anthropic", r#"["local","oauth:anthropic","id"]"#),
        ];
        let marks = [
            PlanCredit::new(true, None).unwrap(),
            PlanCredit::new(false, Some(false)).unwrap(),
            PlanCredit::new(false, Some(true)).unwrap(),
        ];
        let mut index = 0;
        for (provider, credential) in cases {
            for mark in marks {
                for producer_basis in ["subscription_included", "metered_api"] {
                    index += 1;
                    let conn = crate::test_support::conn();
                    let mut control = event(
                        &format!("control-{index}"),
                        provider,
                        credential,
                        producer_basis,
                    );
                    let method = credential.split(':').next().unwrap_or(credential);
                    let control_inputs = DecisionInputs {
                        method,
                        vault: None,
                        facts: None,
                        deferral: None,
                    };
                    let control_out = record(
                        &conn,
                        &control,
                        1_000_100,
                        DeliveryPath::Read,
                        Some(control_inputs),
                    );

                    control.producer_ref = format!("marked-{index}");
                    attach(&mut control, StatedSignIn::default(), Some(mark));
                    // Even with the same DecisionInputs (and a method label
                    // from the pair), a mark for an ineligible pair is dropped.
                    let inputs = DecisionInputs {
                        method,
                        vault: None,
                        facts: None,
                        deferral: None,
                    };
                    let out = record(&conn, &control, 1_000_100, DeliveryPath::Read, Some(inputs));
                    assert_eq!(out.disposition, RecordDisposition::Recorded);
                    assert_eq!(
                        event_basis(&conn, &out.event_id),
                        event_basis(&conn, &control_out.event_id),
                        "dropped mark must not change basis for ({provider}, {credential})"
                    );
                    assert_eq!(
                        decision_of(&conn, &out.event_id),
                        decision_of(&conn, &control_out.event_id)
                    );
                    assert_eq!(evidence_of(&conn, &out.event_id), None);
                    assert_eq!(
                        conn.query_row("SELECT count(*) FROM plan_credit", [], |r| r
                            .get::<_, i64>(0))
                            .unwrap(),
                        0
                    );
                    // Compared like an unmarked control on exact redelivery even
                    // when the reader keeps attaching the ineligible mark.
                    let again = record(
                        &conn,
                        &control,
                        1_000_200,
                        DeliveryPath::Read,
                        Some(DecisionInputs {
                            method: "ignored",
                            vault: Some(VaultBasis {
                                basis: ChargeBasis::MeteredApi,
                                source: Some(VaultBasisSource::Override),
                            }),
                            facts: None,
                            deferral: None,
                        }),
                    );
                    assert_eq!(again.disposition, RecordDisposition::ExactRedelivery);
                    assert_eq!(
                        conn.query_row("SELECT count(*) FROM rejected_delivery", [], |r| r
                            .get::<_, i64>(0))
                            .unwrap(),
                        0
                    );
                }
            }
        }
    }

    #[test]
    fn plan_credit_plugin_subscription_hint_keeps_included_decision_and_coverage() {
        // A plugin selection `cred-1` with a subscription hint and a vault plan
        // in force stays subscription_included and follows ordinary coverage.
        let conn = crate::test_support::conn();
        let mut req = event("plugin-call", "openai", "cred-1", "subscription_included");
        attach(
            &mut req,
            StatedSignIn::default(),
            PlanCredit::new(true, None),
        );
        let vault_override = VaultBasis {
            basis: ChargeBasis::SubscriptionIncluded,
            source: Some(VaultBasisSource::Plan),
        };
        let out = record(
            &conn,
            &req,
            1_000_100,
            DeliveryPath::Read,
            Some(DecisionInputs {
                method: "cred-1",
                vault: Some(vault_override),
                facts: None,
                deferral: None,
            }),
        );
        assert_eq!(event_basis(&conn, &out.event_id), "subscription_included");
        assert_eq!(
            decision_of(&conn, &out.event_id),
            Some((
                "cred-1".into(),
                "subscription_included".into(),
                "subscription_included".into(),
                "vault:plan".into()
            ))
        );
        assert_eq!(evidence_of(&conn, &out.event_id), None);
    }

    #[test]
    fn plan_credit_commits_atomically_with_event_and_source_position_and_event_facts_unchanged() {
        let mut conn = crate::test_support::conn();
        conn.execute_batch(
            "CREATE TABLE test_cursor_pos(source TEXT PRIMARY KEY, position INTEGER NOT NULL);",
        )
        .unwrap();

        // Commit: event + plan_credit + decision + source position all persist.
        {
            let tx = conn.transaction().unwrap();
            let mut req = event("atomic-ok", "anthropic", "oauth:anthropic:work", "unknown");
            req.producer_lineage = Some("lineage-c".into());
            req.plan_credit = PlanCredit::new(true, Some(true));
            let expected_id = req;
            let outcome = ingest::record_event_with_facts_in_tx(
                &tx,
                &expected_id,
                50,
                DeliveryPath::Read,
                None,
                None,
            )
            .unwrap();
            assert_eq!(outcome.disposition, RecordDisposition::Recorded);
            tx.execute(
                "INSERT INTO test_cursor_pos(source,position) VALUES('src',41)",
                [],
            )
            .unwrap();
            tx.commit().unwrap();
            assert_eq!(
                outcome.event_id,
                crate::fact::event_id("broca", Some("lineage-c"), "atomic-ok").unwrap()
            );
            assert_eq!(
                evidence_of(&conn, &outcome.event_id),
                PlanCredit::new(true, Some(true))
            );
            assert_eq!(event_basis(&conn, &outcome.event_id), "metered_api");
            // Usage totals and identity unchanged by the mark.
            let totals: (i64, i64, String, String, String, i64) = conn
                .query_row(
                    "SELECT
                        (SELECT quantity_units FROM measurement m JOIN usage_event e USING(event_key) WHERE e.event_id=?1 AND role='input'),
                        (SELECT quantity_units FROM measurement m JOIN usage_event e USING(event_key) WHERE e.event_id=?1 AND role='output'),
                        e.producer,e.producer_lineage,e.producer_ref,
                        (SELECT count(*) FROM measurement m JOIN usage_event e USING(event_key) WHERE e.event_id=?1)
                     FROM usage_event e WHERE e.event_id=?1",
                    [&outcome.event_id],
                    |row| {
                        Ok((
                            row.get(0)?,
                            row.get(1)?,
                            row.get(2)?,
                            row.get(3)?,
                            row.get(4)?,
                            row.get(5)?,
                        ))
                    },
                )
                .unwrap();
            assert_eq!(
                totals,
                (
                    10,
                    4,
                    "broca".into(),
                    "lineage-c".into(),
                    "atomic-ok".into(),
                    2
                )
            );
        }

        // Rollback: an abort inside the evidence insert rolls back the already
        // inserted usage_event, its measurements, decision and cursor position.
        {
            let tx = conn.transaction().unwrap();
            tx.execute_batch(
                "CREATE TRIGGER test_fail_plan_credit BEFORE INSERT ON plan_credit
                 BEGIN SELECT RAISE(ABORT, 'forced evidence failure'); END;",
            )
            .unwrap();
            let mut req = event(
                "atomic-fail",
                "openai",
                "chatgpt:openai:work",
                "metered_api",
            );
            req.producer_lineage = Some("lineage-c".into());
            req.plan_credit = PlanCredit::new(false, Some(true));
            let error = ingest::record_event_with_facts_in_tx(
                &tx,
                &req,
                60,
                DeliveryPath::Read,
                None,
                None,
            )
            .unwrap_err();
            assert!(matches!(error, ingest::IngestError::Store(_)));
            tx.execute(
                "INSERT INTO test_cursor_pos(source,position) VALUES('src',99)
                 ON CONFLICT(source) DO UPDATE SET position=99",
                [],
            )
            .unwrap();
            tx.rollback().unwrap();
            assert_eq!(
                conn.query_row(
                    "SELECT count(*) FROM usage_event WHERE producer_ref='atomic-fail'",
                    [],
                    |r| r.get::<_, i64>(0)
                )
                .unwrap(),
                0,
                "event insert rolled back with failed evidence"
            );
            assert_eq!(
                conn.query_row(
                    "SELECT position FROM test_cursor_pos WHERE source='src'",
                    [],
                    |r| r.get::<_, i64>(0)
                )
                .unwrap(),
                41,
                "source position rolled back with failed event"
            );
            assert_eq!(
                conn.query_row("SELECT count(*) FROM plan_credit", [], |r| r
                    .get::<_, i64>(0))
                    .unwrap(),
                1
            );
        }
    }

    #[test]
    fn plan_credit_damaged_evidence_cannot_turn_into_an_unmarked_repeat() {
        for damage in [
            "DROP TABLE plan_credit",
            "PRAGMA ignore_check_constraints=ON; INSERT INTO plan_credit SELECT event_key,2,NULL FROM usage_event",
            "PRAGMA ignore_check_constraints=ON; INSERT INTO plan_credit SELECT event_key,0,NULL FROM usage_event",
            "PRAGMA ignore_check_constraints=ON; INSERT INTO plan_credit SELECT event_key,1,2 FROM usage_event",
        ] {
            let conn = crate::test_support::conn();
            let original = event("durable", "openai", "chatgpt:openai", "subscription_included");
            let first = record(&conn,&original,100,DeliveryPath::Read,None);
            assert_eq!(first.disposition, RecordDisposition::Recorded);
            conn.execute_batch(damage).unwrap();
            let tx = conn.unchecked_transaction().unwrap();
            let before = tx.total_changes();
            let result = ingest::record_event_in_tx(&tx,&original,101,DeliveryPath::Read);
            assert!(matches!(result,Err(ingest::IngestError::Store(_))),"{damage}: {result:?}");
            assert_eq!(tx.total_changes(), before);
        }
    }

    #[test]
    fn plan_credit_first_delivery_performs_no_per_event_evidence_lookup() {
        use std::cell::RefCell;
        use std::ffi::CStr;
        use std::os::raw::{c_char, c_int, c_uint, c_void};

        unsafe extern "C" fn on_statement(
            mask: c_uint,
            ctx: *mut c_void,
            _stmt: *mut c_void,
            text: *mut c_void,
        ) -> c_int {
            if mask == rusqlite::ffi::SQLITE_TRACE_STMT && !text.is_null() {
                // The connection calls synchronously while `log` is live. The
                // guard unregisters the callback even if the operation panics.
                let list = &*ctx.cast::<RefCell<Vec<String>>>();
                let sql = CStr::from_ptr(text.cast::<c_char>())
                    .to_string_lossy()
                    .into_owned();
                list.borrow_mut().push(sql);
            }
            0
        }

        fn traced<T>(conn: &Connection, run: impl FnOnce() -> T) -> (T, Vec<String>) {
            struct Guard(*mut rusqlite::ffi::sqlite3);
            impl Drop for Guard {
                fn drop(&mut self) {
                    unsafe {
                        rusqlite::ffi::sqlite3_trace_v2(self.0, 0, None, std::ptr::null_mut());
                    }
                }
            }
            let log = RefCell::new(Vec::new());
            let handle = unsafe { conn.handle() };
            let status = unsafe {
                rusqlite::ffi::sqlite3_trace_v2(
                    handle,
                    rusqlite::ffi::SQLITE_TRACE_STMT,
                    Some(on_statement),
                    (&log as *const RefCell<Vec<String>>)
                        .cast_mut()
                        .cast::<c_void>(),
                )
            };
            assert_eq!(status, rusqlite::ffi::SQLITE_OK);
            let guard = Guard(handle);
            let out = run();
            drop(guard); // Unregister trace before reading `log`.
            (out, log.into_inner())
        }

        let conn = crate::test_support::conn();
        // Warm up nothing on these identities: both below are genuine first deliveries.
        let unmarked = event(
            "lookup-unmarked",
            "openai",
            "chatgpt:openai:work",
            "metered_api",
        );
        let (out_unmarked, sql_unmarked) = traced(&conn, || {
            record(&conn, &unmarked, 100, DeliveryPath::Read, None)
        });
        assert_eq!(out_unmarked.disposition, RecordDisposition::Recorded);
        let read_query = "select paid_credits,provider_paid_credits from plan_credit";
        assert!(
            sql_unmarked
                .iter()
                .all(|sql| !sql.to_lowercase().contains("plan_credit"))
                && sql_unmarked
                    .iter()
                    .all(|sql| !sql.to_lowercase().contains(read_query)),
            "unmarked first delivery touched plan_credit at all: {sql_unmarked:?}"
        );

        let mut marked = event(
            "lookup-marked",
            "openai",
            "chatgpt:openai:work",
            "metered_api",
        );
        marked.plan_credit = PlanCredit::new(true, Some(true));
        let (out_marked, sql_marked) = traced(&conn, || {
            record(&conn, &marked, 101, DeliveryPath::Read, None)
        });
        assert_eq!(out_marked.disposition, RecordDisposition::Recorded);
        let lower_marked: Vec<String> = sql_marked.iter().map(|s| s.to_lowercase()).collect();
        assert!(
            lower_marked.iter().all(|sql| !sql.contains(read_query)),
            "marked first delivery performed a per-event lookup on plan_credit: {sql_marked:#?}"
        );
        assert_eq!(
            lower_marked
                .iter()
                .filter(|sql| sql.contains("insert into plan_credit"))
                .count(),
            1,
            "evidence inserted once in the same transaction: {sql_marked:#?}"
        );

        // Positive control for the detector: a redelivery DOES read plan_credit.
        let (_repeat, sql_repeat) = traced(&conn, || {
            record(&conn, &marked, 102, DeliveryPath::Read, None)
        });
        assert!(
            sql_repeat
                .iter()
                .any(|sql| sql.to_lowercase().contains(read_query)),
            "trace detector must observe plan_credit reads when they happen: {sql_repeat:#?}"
        );
    }

    fn price_with_catalog(
        conn: &Connection,
        event_id: &str,
        catalog: &crate::catalog_client::CatalogClient,
        at: i64,
    ) {
        let tx = conn.unchecked_transaction().unwrap();
        let plan = crate::pricing::read_reprice_in_tx(&tx, event_id).unwrap();
        tx.commit().unwrap();
        let resolved = crate::pricing::resolve_reprice(&plan, catalog).unwrap();
        let tx = conn.unchecked_transaction().unwrap();
        crate::pricing::commit_reprice_in_tx(
            &tx,
            &plan,
            &resolved,
            at,
            crate::pricing::PricingOrigin::PricingPass,
        )
        .unwrap();
        tx.commit().unwrap();
    }

    fn rate_catalog() -> crate::catalog_client::CatalogClient {
        crate::test_support::TimelineCatalog::client(&[(
            "openai/model-credit",
            json!({
                "rate.input": [crate::test_support::priced_era(0, None, 2_000_000_000)],
                "rate.output": [crate::test_support::priced_era(0, None, 4_000_000_000)]
            }),
        )])
    }

    fn reject_delivery_payloads(conn: &Connection) -> Vec<serde_json::Value> {
        conn.prepare("SELECT incoming_payload FROM rejected_delivery ORDER BY rowid")
            .unwrap()
            .query_map([], |row| {
                let text: String = row.get(0)?;
                Ok(serde_json::from_str(&text).unwrap())
            })
            .unwrap()
            .collect::<rusqlite::Result<Vec<_>>>()
            .unwrap()
    }

    #[test]
    fn plan_credit_ordinary_redelivery_conflicts_keep_first_evidence_and_quarantine_flags() {
        let catalog = rate_catalog();
        let routing_true = PlanCredit::new(true, None).unwrap();
        let provider_true = PlanCredit::new(false, Some(true)).unwrap();

        // 1. A recorded call without credit evidence keeps its first bill.
        let mut conn = crate::test_support::conn();
        let base = event(
            "redel-1",
            "openai",
            "chatgpt:openai:work",
            "subscription_included",
        );
        let first = record(&conn, &base, 1_000, DeliveryPath::Read, None);
        assert_eq!(event_basis(&conn, &first.event_id), "subscription_included");
        assert_eq!(evidence_of(&conn, &first.event_id), None);
        price_with_catalog(&conn, &first.event_id, &catalog, 1_100);
        let charges_before = rows_of(&conn, "priced_charge");
        assert!(!charges_before.is_empty());
        let event_before = rows_of(&conn, "usage_event");
        let decisions_before = rows_of(&conn, "charge_basis_decision");

        let mut incoming = base.clone();
        incoming.plan_credit = Some(routing_true);
        let stamps_before = rows_of(&conn, "budget_event_stamp");
        let links_before = rows_of(&conn, "budget_event_link");
        for at in [2_000, 3_000] {
            let out = record(&conn, &incoming, at, DeliveryPath::Read, None);
            assert_eq!(out.disposition, RecordDisposition::ExactRedelivery);
            assert_eq!(out.event_id, first.event_id);
        }
        assert_eq!(rows_of(&conn, "usage_event"), event_before);
        assert_eq!(rows_of(&conn, "priced_charge"), charges_before);
        assert_eq!(rows_of(&conn, "charge_basis_decision"), decisions_before);
        assert_eq!(evidence_of(&conn, &first.event_id), None);
        assert_eq!(rows_of(&conn, "budget_event_stamp"), stamps_before);
        assert_eq!(rows_of(&conn, "budget_event_link"), links_before);
        assert!(rows_of(&conn, "quarantine_evidence").is_empty());

        incoming.plan_credit = Some(provider_true);
        let out = record(&conn, &incoming, 4_000, DeliveryPath::Read, None);
        assert_eq!(out.disposition, RecordDisposition::ExactRedelivery);
        assert!(reject_delivery_payloads(&conn).is_empty());

        // Redelivery carrying the decided basis instead of the verbatim producer
        // basis is still a producer-basis contradiction, not required to match.
        let mut wrong_basis = base.clone();
        wrong_basis.charge_basis = ChargeBasis::MeteredApi;
        wrong_basis.plan_credit = Some(routing_true);
        assert_eq!(
            ingest::record_event(&mut conn, &wrong_basis, 5_000)
                .unwrap()
                .disposition,
            RecordDisposition::QuarantinedRedelivery
        );

        // 2. Two different true sources: both paid, both metered_api, different flags.
        let conn2 = crate::test_support::conn();
        let mut stored_marked = event(
            "redel-2",
            "openai",
            "chatgpt:openai:work",
            "subscription_included",
        );
        stored_marked.plan_credit = Some(routing_true);
        let out2 = record(&conn2, &stored_marked, 1_000, DeliveryPath::Read, None);
        assert_eq!(event_basis(&conn2, &out2.event_id), "metered_api");
        price_with_catalog(&conn2, &out2.event_id, &catalog, 1_050);
        let charges2 = rows_of(&conn2, "priced_charge");
        let plan_rows2 = rows_of(&conn2, "plan_credit");

        for incoming_mark in [
            None,
            Some(provider_true),
            PlanCredit::new(true, Some(true)),
            PlanCredit::new(true, Some(false)),
        ] {
            let mut replay = stored_marked.clone();
            replay.plan_credit = incoming_mark;
            let out = record(&conn2, &replay, 2_000, DeliveryPath::Read, None);
            assert_eq!(
                out.disposition,
                RecordDisposition::QuarantinedRedelivery,
                "stored {routing_true:?} vs incoming {incoming_mark:?}"
            );
        }
        assert_eq!(rows_of(&conn2, "plan_credit"), plan_rows2);
        assert_eq!(rows_of(&conn2, "priced_charge"), charges2);
        assert_eq!(event_basis(&conn2, &out2.event_id), "metered_api");
        assert!(rows_of(&conn2, "charge_basis_deferred").is_empty());
        assert_eq!(reject_delivery_payloads(&conn2).len(), 4);
        let last_payloads = reject_delivery_payloads(&conn2);
        assert!(last_payloads[0].get("plan_credit").is_none());
        assert_eq!(
            last_payloads[1]["plan_credit"],
            json!({"provider_paid_credits": true})
        );
        assert_eq!(
            last_payloads[2]["plan_credit"],
            json!({"paid_credits": true, "provider_paid_credits": true})
        );
        assert_eq!(
            last_payloads[3]["plan_credit"],
            json!({"paid_credits": true, "provider_paid_credits": false})
        );

        // Exact repeat with matching credit flags is ExactRedelivery and keeps writes.
        let exact = record(&conn2, &stored_marked, 3_000, DeliveryPath::Pushed, None);
        assert_eq!(exact.disposition, RecordDisposition::ExactRedelivery);
        assert_eq!(rows_of(&conn2, "plan_credit"), plan_rows2);
        assert_eq!(rows_of(&conn2, "rejected_delivery").len(), 4);

        // 3. Stored stamped with a budget link: conflicting redelivery with another
        // budget request adds neither a stamp nor a link nor a second link row.
        let conn3 = crate::test_support::conn();
        let mut stamped = event(
            "redel-3",
            "anthropic",
            "oauth:anthropic:work",
            "metered_api",
        );
        stamped.budget_request_id = Some("req-orig".into());
        stamped.owner = Some(EventOwner {
            agent_id: Some("agent-orig".into()),
            project_id: None,
        });
        stamped.plan_credit = PlanCredit::new(false, Some(false));
        let out3 = record(&conn3, &stamped, 1_000, DeliveryPath::Read, None);
        conn3
            .execute(
                "INSERT INTO budget_event_link(event_id,request_id,agent_id,credential_id,linked_at_ms)
                 VALUES((SELECT event_key FROM usage_event WHERE event_id=?1),'req-orig','agent-orig','oauth:anthropic:work',1000)",
                [&out3.event_id],
            )
            .unwrap();
        let stamp3 = rows_of(&conn3, "budget_event_stamp");
        let link3 = rows_of(&conn3, "budget_event_link");
        assert_eq!(stamp3.len(), 1);
        assert_eq!(link3.len(), 1);
        let mut other_budget = stamped.clone();
        other_budget.budget_request_id = Some("req-other".into());
        other_budget.plan_credit = PlanCredit::new(true, None);
        let conflict = record(&conn3, &other_budget, 2_000, DeliveryPath::Pushed, None);
        assert_eq!(
            conflict.disposition,
            RecordDisposition::QuarantinedRedelivery
        );
        assert_eq!(rows_of(&conn3, "budget_event_stamp"), stamp3);
        assert_eq!(rows_of(&conn3, "budget_event_link"), link3);
        assert_eq!(rows_of(&conn3, "usage_event").len(), 1);
        assert_eq!(
            reject_delivery_payloads(&conn3)[0]["plan_credit"],
            json!({"paid_credits": true})
        );
    }

    fn attempt_call(
        reference: &str,
        provider: &str,
        credential: &str,
        mark: Option<PlanCredit>,
    ) -> AttemptCall {
        let mut ev = event(reference, provider, credential, "subscription_included");
        attach(&mut ev, StatedSignIn::default(), mark);
        AttemptCall {
            event: ev,
            estimated_measurements: BTreeSet::new(),
            served_service_tier: None,
            mode: None,
            segment_fact_id: None,
        }
    }

    fn multi_share_attempt(calls: Vec<AttemptCall>) -> Attempt {
        Attempt {
            fact_id: "broca-credit-attempt-1".into(),
            detail: AttemptDetail {
                attempt_id: Some("req-attempt-credit-1".into()),
                step_id: 7,
                attempt: 0,
                outcome: "complete".into(),
                http_status: Some(200),
                content_received: true,
                response_bytes: 120,
                recorded_at_ms: 1_000_000,
                requested_service_tier: "standard".into(),
                served_speed: None,
                served_account_ref: None,
            },
            calls,
        }
    }

    #[test]
    fn plan_credit_broca_compare_recorded_attempt_quarantines_credit_conflict_before_ingest() {
        let routing_openai = PlanCredit::new(true, None).unwrap();
        let provider_anthropic = PlanCredit::new(false, Some(false)).unwrap();
        let api_key_mark = PlanCredit::new(false, Some(true)).unwrap();

        let mut conn = crate::test_support::conn();
        let attempt = multi_share_attempt(vec![
            attempt_call(
                "share-openai",
                "openai",
                "chatgpt:openai:work",
                Some(routing_openai),
            ),
            attempt_call(
                "share-anthropic",
                "anthropic",
                "oauth:anthropic:work",
                Some(provider_anthropic),
            ),
            // Non-matching share (API key): recorded unmarked, never discarded,
            // and does not affect its eligible siblings.
            attempt_call(
                "share-key",
                "openai",
                "apikey:openai:key-9",
                Some(api_key_mark),
            ),
        ]);
        // Envelope-level provider in the attempt detail need not match; each
        // share's own provider decides eligibility.
        {
            let tx = conn.transaction().unwrap();
            let outcome = broca::record_attempt_in_tx(&tx, &attempt, 1_000_100).unwrap();
            assert_eq!(outcome.disposition, RecordDisposition::Recorded);
            assert!(outcome.skipped_shares.is_empty());
            tx.commit().unwrap();
        }
        assert_eq!(
            conn.query_row("SELECT count(*) FROM usage_event", [], |r| r
                .get::<_, i64>(0))
                .unwrap(),
            3,
            "ineligible sibling share is still recorded as an event"
        );
        assert_eq!(
            conn.query_row("SELECT count(*) FROM plan_credit", [], |r| r
                .get::<_, i64>(0))
                .unwrap(),
            2,
            "only the two eligible shares store credit evidence"
        );
        let by_ref: Vec<(String, String)> = conn
            .prepare(
                "SELECT e.producer_ref,e.charge_basis FROM usage_event e ORDER BY e.producer_ref",
            )
            .unwrap()
            .query_map([], |row| Ok((row.get(0)?, row.get(1)?)))
            .unwrap()
            .collect::<rusqlite::Result<Vec<_>>>()
            .unwrap();
        assert_eq!(
            by_ref,
            [
                (
                    "share-anthropic".to_string(),
                    "subscription_included".to_string()
                ),
                ("share-key".to_string(), "subscription_included".to_string()),
                ("share-openai".to_string(), "metered_api".to_string()),
            ]
        );
        assert_eq!(
            event_basis(&conn, &key_id(&conn, "share-key")),
            "subscription_included"
        );
        // Without DecisionInputs an unmarked share keeps the ordinary no-inputs
        // behavior: producer basis stands and no decision row is written.
        assert_eq!(decision_of(&conn, &key_id(&conn, "share-key")), None);
    }

    fn key_id(conn: &Connection, reference: &str) -> String {
        conn.query_row(
            "SELECT event_id FROM usage_event WHERE producer_ref=?1",
            [reference],
            |row| row.get(0),
        )
        .unwrap()
    }

    #[test]
    fn plan_credit_broca_credit_conflicts_and_exact_repeats() {
        let routing_openai = PlanCredit::new(true, None).unwrap();
        let provider_anthropic = PlanCredit::new(false, Some(false)).unwrap();
        let mut conn = crate::test_support::conn();
        let base = multi_share_attempt(vec![
            attempt_call(
                "sh-0",
                "openai",
                "chatgpt:openai:work",
                Some(routing_openai),
            ),
            attempt_call(
                "sh-1",
                "anthropic",
                "oauth:anthropic:work",
                Some(provider_anthropic),
            ),
        ]);
        {
            let tx = conn.transaction().unwrap();
            broca::record_attempt_in_tx(&tx, &base, 1_000_100).unwrap();
            tx.commit().unwrap();
        }
        // Key-share check: an unmarked share with no DecisionInputs records its
        // producer basis and writes no charge_basis_decision row.
        assert_eq!(
            conn.query_row(
                "SELECT count(*) FROM charge_basis_decision d JOIN usage_event e USING(event_key)
                 WHERE e.producer_ref='sh-1'",
                [],
                |r| r.get::<_, i64>(0)
            )
            .unwrap(),
            1
        );

        // Exact repeat, also through record_attempt_with_in_tx with a callback.
        {
            let tx = conn.transaction().unwrap();
            assert!(broca::restates_recorded_attempt(&tx, &base).unwrap());
            let out = broca::record_attempt_in_tx(&tx, &base, 1_000_200).unwrap();
            assert_eq!(out.disposition, RecordDisposition::ExactRedelivery);
            tx.commit().unwrap();
        }

        let tables = [
            "usage_event",
            "plan_credit",
            "charge_basis_decision",
            "priced_charge",
            "budget_event_link",
            "broca_attempt_detail",
        ];
        let before: Vec<_> = tables.iter().map(|t| rows_of(&conn, t)).collect();
        let rejected_before = rows_of(&conn, "rejected_delivery").len();

        // Redeliveries changing only credit evidence, caught by compare_recorded_attempt
        // (the record_call closure must NEVER be called on redelivery).
        let mut variants = Vec::new();
        // (a) presence -> absence on share 1
        let mut a = base.clone();
        a.calls[1].event.plan_credit = None;
        variants.push(a);
        // (b) routing true -> provider true on share 0 (two different true sources)
        let mut b = base.clone();
        b.calls[0].event.plan_credit = PlanCredit::new(false, Some(true));
        variants.push(b);
        // (c) provider false -> provider true on share 1
        let mut c = base.clone();
        c.calls[1].event.plan_credit = PlanCredit::new(false, Some(true));
        variants.push(c);

        for (index, variant) in variants.iter().enumerate() {
            let tx = conn.transaction().unwrap();
            assert!(
                !broca::restates_recorded_attempt(&tx, variant).unwrap(),
                "variant {index} must not restate recorded credit evidence"
            );
            let out = broca::record_attempt_with_in_tx(
                &tx,
                variant,
                1_000_300 + i64::try_from(index).unwrap(),
                |_| panic!("compare_recorded_attempt must return before ordinary ingest"),
            )
            .unwrap();
            assert_eq!(out.disposition, RecordDisposition::QuarantinedRedelivery);
            // Delivering the same contradiction twice stores one row per payload.
            let again = broca::record_attempt_with_in_tx(
                &tx,
                variant,
                1_000_400 + i64::try_from(index).unwrap(),
                |_| panic!("compare_recorded_attempt must return before ordinary ingest"),
            )
            .unwrap();
            assert_eq!(again.disposition, RecordDisposition::QuarantinedRedelivery);
            tx.commit().unwrap();
        }

        for (i, table) in tables.iter().enumerate() {
            assert_eq!(
                rows_of(&conn, table),
                before[i],
                "{table} must be unchanged by credit redelivery conflicts"
            );
        }
        let rejected = rows_of(&conn, "rejected_delivery");
        assert_eq!(
            rejected.len(),
            rejected_before + 3,
            "one quarantine row per distinct payload"
        );

        // Quarantine payloads carry the incoming flags on the changed share.
        let payloads = reject_delivery_payloads(&conn);
        let p0 = &payloads[0]["shares"];
        assert_eq!(p0[0]["event"]["plan_credit"], json!({"paid_credits": true}));
        assert!(p0[1]["event"].get("plan_credit").is_none());
        let p1 = &payloads[1]["shares"];
        assert_eq!(
            p1[0]["event"]["plan_credit"],
            json!({"provider_paid_credits": true})
        );
        let p2 = &payloads[2]["shares"];
        assert_eq!(
            p2[1]["event"]["plan_credit"],
            json!({"provider_paid_credits": true})
        );
    }

    const BILLED_SEGMENT: &str = "billed-credit-segment";

    fn record_billed_segment(conn: &Connection, credit: Option<PlanCredit>) -> String {
        let mut segment = event(
            BILLED_SEGMENT,
            "openai",
            "chatgpt:openai:work",
            "subscription_included",
        );
        segment.plan_credit = credit;
        let outcome = record(conn, &segment, 1_000_000, DeliveryPath::Read, None);
        assert_eq!(outcome.disposition, RecordDisposition::Recorded);
        outcome.event_id
    }

    fn deliver_attempt(conn: &mut Connection, attempt: &Attempt, at: i64) -> RecordDisposition {
        let tx = conn.transaction().unwrap();
        let outcome = broca::record_attempt_in_tx(&tx, attempt, at).unwrap();
        tx.commit().unwrap();
        outcome.disposition
    }

    fn assert_segment_rejections(
        conn: &Connection,
        segment_id: &str,
        expected: &[serde_json::Value],
    ) {
        assert_eq!(reject_delivery_payloads(conn), expected);
        let count = count_where(
            conn,
            "SELECT count(*) FROM rejected_delivery r JOIN usage_event e
               ON e.event_key=r.stored_event_key WHERE e.event_id=?1",
            segment_id,
        );
        assert_eq!(count, i64::try_from(expected.len()).unwrap());
    }

    #[test]
    fn plan_credit_broca_skipped_shares_full_attempt_keeps_claim_and_deduplicates() {
        let mut conn = crate::test_support::conn();
        let included_mark = PlanCredit::new(false, Some(false));
        let segment_id = record_billed_segment(&conn, included_mark);
        let mut ledger_before = snapshot_tables(&conn);
        ledger_before.retain(|(table, _)| table != "rejected_delivery");

        let routing_mark = PlanCredit::new(true, None);
        let mut first = attempt_call("skipped-0", "openai", "chatgpt:openai:work", routing_mark);
        let mut second = attempt_call("skipped-1", "openai", "apikey:openai:work", routing_mark);
        first.segment_fact_id = Some(BILLED_SEGMENT.into());
        second.segment_fact_id = Some(BILLED_SEGMENT.into());
        let mut attempt = multi_share_attempt(vec![first, second]);

        assert_eq!(
            deliver_attempt(&mut conn, &attempt, 1_000_100),
            RecordDisposition::Recorded
        );
        let claim = rows_of(&conn, "broca_empty_attempt");
        assert_eq!(claim.len(), 1);
        assert!(broca::fact_is_recorded(&conn, &attempt.fact_id).unwrap());
        assert!(rows_of(&conn, "broca_attempt_detail").is_empty());
        let expected = [
            json!({"fact_id": attempt.fact_id, "share_index": 0, "segment_fact_id": BILLED_SEGMENT,
                   "plan_credit": {"paid_credits": true}}),
            json!({"fact_id": attempt.fact_id, "share_index": 1, "segment_fact_id": BILLED_SEGMENT,
                   "plan_credit": {"paid_credits": true}}),
        ];
        assert_segment_rejections(&conn, &segment_id, &expected);

        assert_eq!(
            deliver_attempt(&mut conn, &attempt, 1_000_200),
            RecordDisposition::ExactRedelivery
        );
        attempt.calls[0].event.model = Some("different-model".into());
        attempt.calls[0].event.measurements[0].quantity_units = Some(999);
        attempt.calls[1].mode = Some("different-mode".into());
        assert_eq!(
            deliver_attempt(&mut conn, &attempt, 1_000_300),
            RecordDisposition::ExactRedelivery
        );
        assert_segment_rejections(&conn, &segment_id, &expected);

        attempt.calls[0].event.plan_credit = included_mark;
        attempt.calls[1].event.auth_selection = Some("chatgpt:openai:work".into());
        attempt.calls[1].event.raw_plan_credit = None;
        attempt.calls[1].event.plan_credit = included_mark;
        assert_eq!(
            deliver_attempt(&mut conn, &attempt, 1_000_400),
            RecordDisposition::ExactRedelivery
        );
        assert_segment_rejections(&conn, &segment_id, &expected);

        attempt.calls[1].event.plan_credit = PlanCredit::new(false, Some(true));
        assert_eq!(
            deliver_attempt(&mut conn, &attempt, 1_000_500),
            RecordDisposition::ExactRedelivery
        );
        let mut expected = expected.to_vec();
        expected.push(json!({"fact_id": attempt.fact_id, "share_index": 1,
                             "segment_fact_id": BILLED_SEGMENT,
                             "plan_credit": {"provider_paid_credits": true}}));
        assert_segment_rejections(&conn, &segment_id, &expected);

        // The provider still says included, but this time routing chose paid credit.
        // Preserve the difference even though the amount payable is unchanged.
        attempt.calls[0].event.plan_credit = PlanCredit::new(true, Some(false));
        attempt.calls[1].event.plan_credit = included_mark;
        assert_eq!(
            deliver_attempt(&mut conn, &attempt, 1_000_600),
            RecordDisposition::ExactRedelivery
        );
        expected.push(json!({"fact_id": attempt.fact_id, "share_index": 0,
                             "segment_fact_id": BILLED_SEGMENT,
                             "plan_credit": {"paid_credits": true, "provider_paid_credits": false}}));
        assert_segment_rejections(&conn, &segment_id, &expected);
        assert_eq!(rows_of(&conn, "broca_empty_attempt"), claim);
        assert!(rows_of(&conn, "broca_empty_attempt_conflict").is_empty());
        assert_snapshot_unchanged(&conn, &ledger_before);
    }

    #[test]
    fn plan_credit_broca_skipped_shares_partial_attempt_checks_already_recorded_attempts() {
        let mut conn = crate::test_support::conn();
        let segment_id = record_billed_segment(&conn, None);
        let mut skipped = attempt_call(
            "skipped-0",
            "openai",
            "chatgpt:openai:work",
            PlanCredit::new(true, Some(false)),
        );
        skipped.segment_fact_id = Some(BILLED_SEGMENT.into());
        let sibling_mark = PlanCredit::new(false, Some(true));
        let sibling = attempt_call("sibling", "anthropic", "oauth:anthropic:work", sibling_mark);
        let mut attempt = multi_share_attempt(vec![skipped, sibling]);

        let tx = conn.transaction().unwrap();
        let outcome = broca::record_attempt_in_tx(&tx, &attempt, 1_000_100).unwrap();
        assert_eq!(outcome.disposition, RecordDisposition::Recorded);
        assert_eq!(outcome.skipped_shares, [(0, BILLED_SEGMENT)]);
        tx.commit().unwrap();
        assert_eq!(rows_of(&conn, "usage_event").len(), 2);
        assert_eq!(evidence_of(&conn, &segment_id), None);
        assert_eq!(evidence_of(&conn, &key_id(&conn, "sibling")), sibling_mark);
        assert!(rows_of(&conn, "broca_empty_attempt").is_empty());
        let details = rows_of(&conn, "broca_attempt_detail");
        assert_eq!(details.len(), 1);
        let mut ledger_before = snapshot_tables(&conn);
        ledger_before.retain(|(table, _)| table != "rejected_delivery");

        assert_segment_rejections(&conn, &segment_id, &[]);

        attempt.calls[0].event.plan_credit = PlanCredit::new(true, Some(true));
        attempt.calls[0].event.model = Some("different-model".into());
        let tx = conn.transaction().unwrap();
        assert!(broca::restates_recorded_attempt(&tx, &attempt).unwrap());
        assert_segment_rejections(&tx, &segment_id, &[]);
        tx.commit().unwrap();
        assert_eq!(
            deliver_attempt(&mut conn, &attempt, 1_000_200),
            RecordDisposition::ExactRedelivery
        );
        assert_segment_rejections(&conn, &segment_id, &[]);
        assert_eq!(rows_of(&conn, "broca_attempt_detail"), details);
        assert_snapshot_unchanged(&conn, &ledger_before);
    }

    #[test]
    fn plan_credit_exact_repeat_after_plan_change_and_restart_keeps_everything() {
        use std::path::{Path, PathBuf};
        use std::time::{SystemTime, UNIX_EPOCH};

        struct TempDirGuard(PathBuf);
        impl Drop for TempDirGuard {
            fn drop(&mut self) {
                let _ = std::fs::remove_dir_all(&self.0);
            }
        }

        fn open_full(path: &Path) -> Connection {
            let conn = Connection::open(path).unwrap();
            crate::store::initialize_connection(&conn).unwrap();
            conn
        }

        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let dir = std::env::temp_dir().join(format!(
            "astrocyte-plan-credit-repeat-{}-{nanos}",
            std::process::id()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        let _cleanup = TempDirGuard(dir.clone());
        let path = dir.join("store.db");

        let routing_true = PlanCredit::new(true, None).unwrap();
        let mut req = event(
            "repeat-call",
            "openai",
            "chatgpt:openai:work",
            "subscription_included",
        );
        req.session = Some("sess-repeat".into());
        req.run_ref = Some("run-repeat".into());
        req.budget_request_id = Some("req-repeat".into());
        req.owner = Some(EventOwner {
            agent_id: Some("agent-repeat".into()),
            project_id: None,
        });
        req.plan_credit = Some(routing_true);

        let before: Vec<(String, Vec<Vec<rusqlite::types::Value>>)>;
        {
            let conn = open_full(&path);
            for migration in crate::store::MIGRATIONS {
                conn.execute_batch(migration.statements).unwrap();
            }
            conn.execute(
                "INSERT INTO vault_plan_history(credential_id,provider,account_id,plan_tier,plan_key,source,effective_from_ms,observed_at_ms)
                 VALUES('chatgpt:openai:work','openai','acct-1','plus','openai/plus','detected',1,1)",
                [],
            )
            .unwrap();
            let first = record(&conn, &req, 2_000, DeliveryPath::Read, None);
            assert_eq!(first.disposition, RecordDisposition::Recorded);
            assert_eq!(event_basis(&conn, &first.event_id), "metered_api");
            conn.execute(
                "INSERT INTO budget_event_link(event_id,request_id,agent_id,credential_id,linked_at_ms)
                 VALUES((SELECT event_key FROM usage_event WHERE event_id=?1),'req-repeat','agent-repeat','chatgpt:openai:work',2000)",
                [&first.event_id],
            )
            .unwrap();
            price_with_catalog(&conn, &first.event_id, &rate_catalog(), 2_100);
            assert_eq!(rows_of(&conn, "redelivery_log").len(), 0);
            before = snapshot_tables(&conn);
            conn.close().unwrap();
        }

        // Restart on the same database file, then change plan and catalog facts.
        let conn = open_full(&path);
        conn.execute(
            "INSERT INTO vault_plan_history(credential_id,provider,account_id,plan_tier,plan_key,source,effective_from_ms,observed_at_ms)
             VALUES('chatgpt:openai:work','openai','acct-1','pro','openai/pro','detected',10,10)",
            [],
        )
        .unwrap();
        conn.execute(
            "INSERT INTO account_subscription(account_ref,provider,plan_name,recurring_cost_minor,currency,amount_exponent,period,effective_from_ms,operator)
             VALUES('acct-plan','openai','plus',2000,'USD',2,'month',1,NULL)",
            [],
        )
        .unwrap();

        // Exact repeat with hostile inputs (opposite override, opposite catalog, withdrawal).
        let facts = catalog_facts("subscription_included", "subscription_included");
        let hostile = Some(DecisionInputs {
            method: "chatgpt",
            vault: Some(VaultBasis {
                basis: ChargeBasis::SubscriptionIncluded,
                source: Some(VaultBasisSource::Override),
            }),
            facts: Some(&facts),
            deferral: Some(Deferral {
                cause: DeferralCause::Withdrawn,
                catalog_judges: true,
            }),
        });
        let repeat = record(&conn, &req, 3_000, DeliveryPath::Read, hostile);
        assert_eq!(repeat.disposition, RecordDisposition::ExactRedelivery);
        assert_eq!(repeat.event_id, before_event_id(&conn), "same event ID");
        assert_eq!(rows_of(&conn, "redelivery_log").len(), 0);
        assert!(rows_of(&conn, "step_detail").is_empty());
        assert_snapshot_unchanged(&conn, &before);

        // Pushed exact repeat still writes redelivery_log and nothing else from our set.
        let pushed = record(&conn, &req, 3_100, DeliveryPath::Pushed, None);
        assert_eq!(pushed.disposition, RecordDisposition::ExactRedelivery);
        assert_eq!(rows_of(&conn, "redelivery_log").len(), 1);
        assert!(rows_of(&conn, "step_detail").is_empty());
        assert_snapshot_unchanged(&conn, &before);

        // Late step detail on exact repeat keeps its existing writes.
        let mut late_step = req.clone();
        late_step.step_detail.finish = Some("end_turn".into());
        late_step.step_detail.context_limit = Some(200_000);
        let late = record(&conn, &late_step, 3_200, DeliveryPath::Read, None);
        assert_eq!(late.disposition, RecordDisposition::ExactRedelivery);
        assert_eq!(rows_of(&conn, "step_detail").len(), 1);
        assert_eq!(rows_of(&conn, "step_detail_late").len(), 1);
        assert_eq!(rows_of(&conn, "redelivery_log").len(), 1);
        assert_snapshot_unchanged(&conn, &before);

        // Source cursor advances in the same transaction as an exact repeat.
        conn.execute("CREATE TABLE cursor_tx(position INTEGER NOT NULL)", [])
            .unwrap();
        conn.execute("INSERT INTO cursor_tx(position) VALUES(1)", [])
            .unwrap();
        let tx = conn.unchecked_transaction().unwrap();
        let in_tx =
            ingest::record_event_with_facts_in_tx(&tx, &req, 3_300, DeliveryPath::Read, None, None)
                .unwrap();
        assert_eq!(in_tx.disposition, RecordDisposition::ExactRedelivery);
        tx.execute("UPDATE cursor_tx SET position=77", []).unwrap();
        tx.commit().unwrap();
        assert_eq!(
            conn.query_row("SELECT position FROM cursor_tx", [], |r| r.get::<_, i64>(0))
                .unwrap(),
            77
        );
        assert_snapshot_unchanged(&conn, &before);

        // Late media detail on an exact repeat of a marked event.
        let mut media_req = event(
            "media-repeat",
            "openai",
            "chatgpt:openai:work",
            "subscription_included",
        );
        media_req.plan_credit = PlanCredit::new(false, Some(true));
        let media_old = crate::media::MediaEvidence {
            facts: crate::media::MediaFacts {
                selectors: Default::default(),
                failure: None,
                incomplete: false,
                job: Some(true),
            },
            caller: None,
        };
        let media_new = crate::media::MediaEvidence {
            facts: crate::media::MediaFacts {
                incomplete: true,
                ..media_old.facts.clone()
            },
            caller: None,
        };
        let first_media = {
            let tx = conn.unchecked_transaction().unwrap();
            let out = ingest::record_event_with_facts_in_tx(
                &tx,
                &media_req,
                4_000,
                DeliveryPath::Read,
                Some(&media_old),
                None,
            )
            .unwrap();
            tx.commit().unwrap();
            out
        };
        assert_eq!(
            evidence_of(&conn, &first_media.event_id),
            PlanCredit::new(false, Some(true))
        );
        assert_eq!(event_basis(&conn, &first_media.event_id), "metered_api");
        let media_evidence_before = rows_of(&conn, "plan_credit");
        let media_decisions_before = rows_of(&conn, "charge_basis_decision");
        let media_charges_before = rows_of(&conn, "priced_charge");
        let replay_media = {
            let tx = conn.unchecked_transaction().unwrap();
            let out = ingest::record_event_with_facts_in_tx(
                &tx,
                &media_req,
                4_100,
                DeliveryPath::Read,
                Some(&media_new),
                None,
            )
            .unwrap();
            tx.commit().unwrap();
            out
        };
        assert_eq!(replay_media.disposition, RecordDisposition::ExactRedelivery);
        assert_eq!(
            conn.query_row("SELECT count(*) FROM media_job_incomplete", [], |r| r
                .get::<_, i64>(0))
                .unwrap(),
            1,
            "late media incomplete flag still recorded on exact repeat"
        );
        assert_eq!(rows_of(&conn, "plan_credit"), media_evidence_before);
        assert_eq!(
            rows_of(&conn, "charge_basis_decision"),
            media_decisions_before
        );
        assert_eq!(rows_of(&conn, "priced_charge"), media_charges_before);
        assert!(rows_of(&conn, "rejected_delivery").is_empty());
        assert!(rows_of(&conn, "charge_basis_deferred").is_empty());
        drop(conn);
    }

    fn before_event_id(conn: &Connection) -> String {
        key_id(conn, "repeat-call")
    }

    fn snapshot_tables(conn: &Connection) -> Vec<(String, Vec<Vec<rusqlite::types::Value>>)> {
        [
            "usage_event",
            "measurement",
            "plan_credit",
            "charge_basis_decision",
            "charge_basis_deferred",
            "priced_charge",
            "budget_event_stamp",
            "budget_event_link",
            "rejected_delivery",
            "quarantine_evidence",
            "pricing_pending",
        ]
        .into_iter()
        .map(|t| (t.to_string(), rows_of(conn, t)))
        .collect()
    }

    fn assert_snapshot_unchanged(
        conn: &Connection,
        before: &[(String, Vec<Vec<rusqlite::types::Value>>)],
    ) {
        for (table, rows) in before {
            assert_eq!(
                &rows_of(conn, table),
                rows,
                "{table} changed on exact repeat"
            );
        }
    }

    #[test]
    fn plan_credit_never_shared_across_users_keys_plan_switches_runs_or_workers() {
        let conn = crate::test_support::conn();
        let routing = PlanCredit::new(true, None).unwrap();
        let provider_paid = PlanCredit::new(false, Some(true)).unwrap();
        let provider_included = PlanCredit::new(false, Some(false)).unwrap();

        struct Case {
            reference: &'static str,
            credential: &'static str,
            owner_agent: Option<&'static str>,
            run: &'static str,
            session: &'static str,
            attempt_ordinal: Option<u32>,
            producer_basis: &'static str,
            mark: Option<PlanCredit>,
            expected_basis: &'static str,
        }
        let cases = [
            // Two users on the same paying credential.
            Case {
                reference: "user-a-marked",
                credential: "chatgpt:openai:shared",
                owner_agent: Some("user-a"),
                run: "run-u",
                session: "sess-shared",
                attempt_ordinal: Some(0),
                producer_basis: "subscription_included",
                mark: Some(routing),
                expected_basis: "metered_api",
            },
            Case {
                reference: "user-b-unmarked",
                credential: "chatgpt:openai:shared",
                owner_agent: Some("user-b"),
                run: "run-u",
                session: "sess-shared",
                attempt_ordinal: Some(1),
                producer_basis: "subscription_included",
                mark: None,
                expected_basis: "subscription_included",
            },
            // One key going plan -> paid -> plan in the same session.
            Case {
                reference: "key-plan-1",
                credential: "oauth:anthropic:one",
                owner_agent: None,
                run: "run-k",
                session: "sess-k",
                attempt_ordinal: Some(0),
                producer_basis: "subscription_included",
                mark: None,
                expected_basis: "subscription_included",
            },
            Case {
                reference: "key-paid",
                credential: "oauth:anthropic:one",
                owner_agent: None,
                run: "run-k",
                session: "sess-k",
                attempt_ordinal: Some(1),
                producer_basis: "subscription_included",
                mark: Some(provider_paid),
                expected_basis: "metered_api",
            },
            Case {
                reference: "key-plan-2",
                credential: "oauth:anthropic:one",
                owner_agent: None,
                run: "run-k",
                session: "sess-k",
                attempt_ordinal: Some(2),
                producer_basis: "subscription_included",
                mark: None,
                expected_basis: "subscription_included",
            },
            // Different keys inside the same run, with provider-false mark stored too.
            Case {
                reference: "same-run-key-one",
                credential: "chatgpt:openai:key-one",
                owner_agent: None,
                run: "run-shared-keys",
                session: "sess-keys",
                attempt_ordinal: Some(0),
                producer_basis: "subscription_included",
                mark: Some(routing),
                expected_basis: "metered_api",
            },
            Case {
                reference: "same-run-key-two",
                credential: "chatgpt:openai:key-two",
                owner_agent: None,
                run: "run-shared-keys",
                session: "sess-keys",
                attempt_ordinal: Some(0),
                producer_basis: "subscription_included",
                mark: None,
                expected_basis: "subscription_included",
            },
            Case {
                reference: "same-run-key-three",
                credential: "oauth:anthropic:key-three",
                owner_agent: None,
                run: "run-shared-keys",
                session: "sess-keys",
                attempt_ordinal: Some(0),
                producer_basis: "metered_api",
                mark: Some(provider_included),
                expected_basis: "subscription_included",
            },
            // Worker with its own attempt identity in the parent's run/session.
            Case {
                reference: "worker-own-attempt",
                credential: "chatgpt:openai:shared",
                owner_agent: Some("worker-a"),
                run: "run-u",
                session: "sess-shared",
                attempt_ordinal: Some(0),
                producer_basis: "subscription_included",
                mark: None,
                expected_basis: "subscription_included",
            },
        ];

        let mut expected_evidence = Vec::new();
        for case in &cases {
            let mut req = event(
                case.reference,
                "openai",
                case.credential,
                case.producer_basis,
            );
            if case.credential.starts_with("oauth:anthropic") {
                req.provider = Some("anthropic".into());
            }
            req.session = Some(case.session.into());
            req.run_ref = Some(case.run.into());
            req.attempt_ordinal = case.attempt_ordinal;
            req.owner = case.owner_agent.map(|agent| EventOwner {
                agent_id: Some(agent.to_string()),
                project_id: None,
            });
            req.plan_credit = case.mark;
            let out = record(&conn, &req, 5_000, DeliveryPath::Read, None);
            assert_eq!(
                event_basis(&conn, &out.event_id),
                case.expected_basis,
                "{}",
                case.reference
            );
            if let Some(mark) = case.mark {
                expected_evidence.push((
                    case.reference.to_string(),
                    i64::from(mark.paid_credits),
                    mark.provider_paid_credits.map(i64::from),
                ));
            } else {
                assert_eq!(
                    evidence_of(&conn, &out.event_id),
                    None,
                    "{}",
                    case.reference
                );
            }
        }

        // Replay every case (including all unmarked ones) after all marks exist:
        // unmarked ones must never pick up a neighbour's mark.
        for case in &cases {
            let mut req = event(
                case.reference,
                "openai",
                case.credential,
                case.producer_basis,
            );
            if case.credential.starts_with("oauth:anthropic") {
                req.provider = Some("anthropic".into());
            }
            req.session = Some(case.session.into());
            req.run_ref = Some(case.run.into());
            req.attempt_ordinal = case.attempt_ordinal;
            req.owner = case.owner_agent.map(|agent| EventOwner {
                agent_id: Some(agent.to_string()),
                project_id: None,
            });
            req.plan_credit = case.mark;
            let out = record(&conn, &req, 6_000, DeliveryPath::Read, None);
            assert_eq!(out.disposition, RecordDisposition::ExactRedelivery);
            assert_eq!(evidence_of(&conn, &out.event_id), case.mark);
        }

        expected_evidence.sort_by(|a, b| a.0.cmp(&b.0));
        let actual: Vec<(String, i64, Option<i64>)> = conn
            .prepare(
                "SELECT e.producer_ref,p.paid_credits,p.provider_paid_credits
                 FROM plan_credit p JOIN usage_event e USING(event_key)
                 ORDER BY e.producer_ref",
            )
            .unwrap()
            .query_map([], |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)))
            .unwrap()
            .collect::<rusqlite::Result<Vec<_>>>()
            .unwrap();
        assert_eq!(actual, expected_evidence);
    }

    #[test]
    fn plan_credit_operator_correction_keeps_evidence_and_repeats_stay_exact() {
        let mut conn = crate::test_support::conn();
        let catalog = rate_catalog();
        let mark = PlanCredit::new(true, None).unwrap();
        let mut req = event(
            "correct-marked",
            "openai",
            "chatgpt:openai:work",
            "subscription_included",
        );
        req.plan_credit = Some(mark);
        let first = record(&conn, &req, 1_000, DeliveryPath::Read, None);
        assert_eq!(event_basis(&conn, &first.event_id), "metered_api");
        let evidence_before = rows_of(&conn, "plan_credit");
        let decision_before = rows_of(&conn, "charge_basis_decision");

        for target in [
            ChargeBasis::SubscriptionIncluded,
            ChargeBasis::MeteredApi,
            ChargeBasis::SubscriptionIncluded,
        ] {
            let request = ingest::BasisCorrectRequest {
                event_id: first.event_id.clone(),
                corrected_basis: target,
                reason: "operator review".into(),
            };
            let plan = crate::subscription::read_basis_correction(&conn, &request).unwrap();
            let resolved = crate::subscription::resolve_reprice(&plan, &catalog).unwrap();
            let tx = conn.transaction().unwrap();
            ingest::correct_basis_in_tx(&tx, &plan, &resolved, 1_100).unwrap();
            tx.commit().unwrap();

            assert_eq!(event_basis(&conn, &first.event_id), target.as_str());
            // Evidence row and original intake decision row both survive untouched.
            assert_eq!(rows_of(&conn, "plan_credit"), evidence_before);
            assert_eq!(rows_of(&conn, "charge_basis_decision"), decision_before);
            assert!(rows_of(&conn, "charge_basis_deferred").is_empty());

            // Exact replay of the original producer payload and credit flags still
            // matches against producer_basis and never reverts the correction.
            let rejected_before_replay = rows_of(&conn, "rejected_delivery").len();
            let replay = record(&conn, &req, 1_200, DeliveryPath::Read, None);
            assert_eq!(replay.disposition, RecordDisposition::ExactRedelivery);
            assert_eq!(event_basis(&conn, &first.event_id), target.as_str());
            assert_eq!(rows_of(&conn, "plan_credit"), evidence_before);
            assert_eq!(
                rows_of(&conn, "rejected_delivery").len(),
                rejected_before_replay,
                "exact replay after correction adds no rejection"
            );

            // Contradictory credit evidence is still quarantined after correction.
            let mut conflict = req.clone();
            conflict.plan_credit = PlanCredit::new(false, Some(true));
            let out = record(&conn, &conflict, 1_300, DeliveryPath::Read, None);
            assert_eq!(out.disposition, RecordDisposition::QuarantinedRedelivery);
            assert_eq!(event_basis(&conn, &first.event_id), target.as_str());
            assert_eq!(rows_of(&conn, "plan_credit"), evidence_before);
        }
    }
}
