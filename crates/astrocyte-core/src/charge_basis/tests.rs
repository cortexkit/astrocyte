use super::*;

const TRANSITION: i64 = 1_797_206_401_000;
const ESTABLISHED: i64 = 1_797_206_400_000;
const PAIR: (&str, &str) = ("openai", "oauth");
const PLAN: (&str, &str) = ("openai", "plus");

fn timeline_reply() -> PlanPricesResponse {
    serde_json::from_slice(include_bytes!(
        "../../test-vectors/fusiform-charge-basis-v2/synthetic-at-transition.json"
    ))
    .unwrap()
}

#[test]
fn charge_basis_plan_decision_uses_the_superseded_window() {
    let facts = ChargeBasisFacts::from_catalog(timeline_reply()).unwrap();
    assert_eq!(
        decide(Some(PLAN), PAIR, Some(ESTABLISHED + 500), Some(&facts)),
        Decision {
            basis: ChargeBasis::MeteredApi,
            source: DecisionSource::Plan {
                provider: PLAN.0,
                tier: PLAN.1,
            },
        },
    );
}

#[test]
fn charge_basis_plan_facts_are_not_backdated_before_establishment() {
    let facts = ChargeBasisFacts::from_catalog(timeline_reply()).unwrap();
    assert_eq!(facts.plan_at(PLAN.0, PLAN.1, ESTABLISHED - 1), None);
    assert_eq!(
        facts.plan_at(PLAN.0, PLAN.1, ESTABLISHED),
        Some(ChargeBasis::MeteredApi)
    );
}

#[test]
fn charge_basis_plan_timeline_rejects_empty_and_overlapping_windows() {
    for until in [Some(ESTABLISHED), Some(TRANSITION + 1), None] {
        let mut reply = timeline_reply();
        reply.plan_charge_basis[1].until_ms = until;
        assert_eq!(
            ChargeBasisFacts::from_catalog(reply).err(),
            Some("invalid charge-basis plan timeline")
        );
    }
}

#[test]
fn charge_basis_plan_timeline_sorts_and_preserves_unknown_basis() {
    let mut reply = timeline_reply();
    reply.plan_charge_basis[2].basis.0 = "future_plan_basis".into();
    reply.plan_charge_basis.reverse();
    let facts = ChargeBasisFacts::from_catalog(reply).unwrap();
    assert_eq!(
        facts.plan_at(PLAN.0, PLAN.1, TRANSITION - 1),
        Some(ChargeBasis::MeteredApi)
    );
    assert_eq!(
        facts.plan_at(PLAN.0, PLAN.1, TRANSITION),
        Some(ChargeBasis::Unknown)
    );
}

fn credit_entry(method: &str, start: i64, end: Option<i64>) -> CreditBillingWire {
    CreditBillingWire {
        provider_id: "synthetic-billing".into(),
        auth_method: ChargeAuthMethod(method.into()),
        basis: CreditBillingWire::LIST_PRICE.into(),
        billed_as: BTreeMap::from([("rate.cache_write".into(), "rate.input".into())]),
        above_context: Some(CreditBillingWire::BASE.into()),
        unstated: vec![CreditBillingWire::ABOVE_CONTEXT.into()],
        established_at_ms: start,
        until_ms: end,
        review_by_ms: Some(50),
        source: fusiform_protocol::ChargeBasisSource {
            source_ref: "fixture".into(),
            quote: "List rates apply".into(),
            note: Some("Synthetic evidence".into()),
        },
    }
}

fn restore_with_credit(entries: &[CreditBillingWire]) -> Result<ChargeBasisFacts, String> {
    let facts = ChargeBasisFacts::from_catalog(timeline_reply()).unwrap();
    let mut stored = serde_json::to_value(facts).unwrap();
    stored["credit_billing"] = serde_json::to_value(entries).unwrap();
    let conn = crate::test_support::conn();
    conn.execute(
        "INSERT INTO charge_basis_cache(id,rates_version,read_at_ms,facts_json) VALUES(1,1,0,?1)",
        [stored.to_string()],
    )
    .unwrap();
    ChargeBasisFacts::load_cached(&conn).map(|row| row.unwrap().1)
}

#[test]
fn charge_basis_credit_timeline_sorts_and_matches_the_exact_dated_pair() {
    let early = credit_entry("oauth", 10, Some(20));
    let later = credit_entry("oauth", 25, Some(30));
    let other_method = credit_entry("future-sign-in", 15, Some(22));
    let other_provider = CreditBillingWire {
        provider_id: "another-provider".into(),
        ..early.clone()
    };
    let mut reply = timeline_reply();
    reply.credit_billing = vec![
        later.clone(),
        other_provider.clone(),
        other_method.clone(),
        early.clone(),
    ];
    let restored = restore_with_credit(&reply.credit_billing).unwrap();
    let fresh = ChargeBasisFacts::from_catalog(reply).unwrap();
    for facts in [fresh, restored] {
        assert_eq!(
            facts.credit_billing.as_deref().unwrap(),
            [
                other_provider.clone(),
                other_method.clone(),
                early.clone(),
                later.clone(),
            ]
        );
        for (provider, method, at_ms, expected) in [
            ("synthetic-billing", "oauth", 9, None),
            ("synthetic-billing", "oauth", 10, Some(&early)),
            ("synthetic-billing", "oauth", 19, Some(&early)),
            ("synthetic-billing", "oauth", 20, None),
            ("synthetic-billing", "oauth", 25, Some(&later)),
            ("synthetic-billing", "oauth", 30, None),
            ("synthetic-billing", "future-sign-in", 14, None),
            (
                "synthetic-billing",
                "future-sign-in",
                15,
                Some(&other_method),
            ),
            ("synthetic-billing", "future-sign-in", 22, None),
            ("another-provider", "oauth", 10, Some(&other_provider)),
            ("another-provider", "future-sign-in", 15, None),
        ] {
            assert_eq!(facts.credit_at(provider, method, at_ms), expected);
        }
    }
}

#[test]
fn charge_basis_credit_timeline_keeps_unrecognized_rules() {
    let known = credit_entry("oauth", 10, Some(20));
    let later = credit_entry("oauth", 20, None);
    for unknown in [
        CreditBillingWire {
            basis: "other_basis".into(),
            ..later.clone()
        },
        CreditBillingWire {
            above_context: Some("other_context_rule".into()),
            ..later.clone()
        },
    ] {
        let mut reply = timeline_reply();
        reply.credit_billing = vec![known.clone(), unknown];
        let restored = restore_with_credit(&reply.credit_billing).unwrap();
        let fresh = ChargeBasisFacts::from_catalog(reply.clone()).unwrap();
        for facts in [fresh, restored] {
            assert_eq!(
                facts.credit_billing.as_deref(),
                Some(reply.credit_billing.as_slice())
            );
            assert_eq!(
                facts.credit_at("synthetic-billing", "oauth", 19),
                Some(&known)
            );
            assert_eq!(facts.credit_at("synthetic-billing", "oauth", 20), None);
        }
    }
}

#[test]
fn charge_basis_credit_timeline_rejects_invalid_fresh_and_stored_entries() {
    let later = credit_entry("oauth", 20, None);
    for entries in [
        vec![credit_entry("oauth", 10, Some(10))],
        vec![credit_entry("oauth", 10, Some(9))],
        vec![later.clone(), later.clone()],
        vec![later.clone(), credit_entry("oauth", 10, Some(21))],
        vec![later, credit_entry("oauth", 10, None)],
    ] {
        assert_eq!(
            restore_with_credit(&entries).err().as_deref(),
            Some("invalid stored credit billing timeline")
        );
        let mut reply = timeline_reply();
        reply.credit_billing = entries;
        assert_eq!(
            ChargeBasisFacts::from_catalog(reply).err(),
            Some("invalid credit billing timeline")
        );
    }
}

#[test]
fn charge_basis_credit_timeline_shares_the_combined_fact_limit() {
    let mut reply = timeline_reply();
    let remaining = MAX_CATALOG_FACTS - reply.charge_basis.len() - reply.plan_charge_basis.len();
    let end = i64::try_from(remaining).unwrap();
    reply.credit_billing = (0..end)
        .map(|start| credit_entry("oauth", start, Some(start + 1)))
        .collect();
    assert!(restore_with_credit(&reply.credit_billing).is_ok());
    assert!(ChargeBasisFacts::from_catalog(reply.clone()).is_ok());

    reply.credit_billing.push(credit_entry("oauth", end, None));
    assert_eq!(
        restore_with_credit(&reply.credit_billing).err().as_deref(),
        Some("too many stored charge-basis facts")
    );
    assert_eq!(
        ChargeBasisFacts::from_catalog(reply).err(),
        Some("too many charge-basis facts")
    );
}

fn fixture() -> ChargeBasisFacts {
    let mut reply = timeline_reply();
    // Put the pair and plan on the same provider and make their current
    // values disagree. Use the same dated pair entries as the wire sample.
    for pair in &mut reply.charge_basis {
        pair.provider_id = PAIR.0.into();
    }
    reply.charge_basis[0].basis.0 = "subscription_included".into();
    reply.charge_basis[1].basis.0 = "metered_api".into();
    ChargeBasisFacts::from_catalog(reply).unwrap()
}

#[test]
fn charge_basis_plan_precedes_pair_fact() {
    let facts = fixture();
    assert_eq!(
        decide(Some(PLAN), PAIR, Some(TRANSITION), Some(&facts)),
        Decision {
            basis: ChargeBasis::SubscriptionIncluded,
            source: DecisionSource::Plan {
                provider: "openai",
                tier: "plus"
            }
        },
    );
}

#[test]
fn charge_basis_pair_uses_superseded_value_inside_its_window() {
    let facts = fixture();
    assert_eq!(
        decide(None, PAIR, Some(TRANSITION - 1), Some(&facts)),
        Decision {
            basis: ChargeBasis::SubscriptionIncluded,
            source: DecisionSource::Pair
        },
    );
    assert_eq!(
        decide(
            Some(("openai", "no-tier")),
            PAIR,
            Some(TRANSITION),
            Some(&facts)
        ),
        Decision {
            basis: ChargeBasis::MeteredApi,
            source: DecisionSource::Pair
        },
    );
}

#[test]
fn charge_basis_no_catalog_or_instant_returns_unestablished_unknown() {
    let expected = Decision {
        basis: ChargeBasis::Unknown,
        source: DecisionSource::None,
    };
    assert_eq!(decide(Some(PLAN), PAIR, Some(TRANSITION), None), expected);
    assert_eq!(decide(Some(PLAN), PAIR, None, Some(&fixture())), expected);
    assert_eq!(
        decide(
            None,
            ("missing", "oauth"),
            Some(TRANSITION),
            Some(&fixture())
        ),
        expected
    );
}

#[test]
fn charge_basis_prefers_the_resolved_credential_for_sign_in_method() {
    let mut event = serde_json::from_value(serde_json::json!({
        "producer":"broca", "producer_ref":"call", "charge_basis":"unknown",
        "auth_selection":"gateway:anthropic:route",
    }))
    .unwrap();
    fn method(event: &crate::ingest::EventRecordRequest) -> Option<&str> {
        paying_credential(event).and_then(credential_sign_in_method)
    }
    assert_eq!(method(&event), Some("gateway"));
    event.resolved_credential = Some("oauth:anthropic:login".into());
    assert_eq!(method(&event), Some("oauth"));
}

#[test]
fn charge_basis_vault_sign_in_method_reads_only_vault_credential_ids() {
    for (credential, method) in [
        ("oauth:anthropic:one", Some("oauth")),
        ("apikey:anthropic-gw-acme", Some("apikey")),
        ("gateway:fixture:route", Some("gateway")),
        ("chatgpt:openai", Some("chatgpt")),
        ("antigravity:google:login", Some("antigravity")),
        // A sign-in plugin's own selections name no sign-in method.
        ("cred-1", None),
        (r#"["local","hash","uuid",1]"#, None),
        ("oauth", None),
        ("oauth:", None),
        ("local:anthropic:one", None),
        ("", None),
    ] {
        assert_eq!(vault_sign_in_method(credential), method, "{credential}");
    }
}

#[test]
fn charge_basis_reads_the_paying_logins_vault_plan_not_a_hand_plan() {
    let facts = fixture();
    let mut conn = crate::test_support::conn();
    let tx = conn.transaction().unwrap();
    // Live hand plans carry the operator's own name (`max-20x`), and they take
    // precedence over vault plans for fees. Each login below has one, so the
    // decision must come from the vault plan history instead. The newest
    // vault row that has started wins, and a row not yet started is ignored.
    tx.execute_batch(&format!(
        "INSERT INTO account_subscription(account_ref,provider,plan_name,recurring_cost_minor,currency,amount_exponent,period,effective_from_ms,operator)
             VALUES ('paying-account','openai','plus by hand',2000,'USD',2,'month',1,NULL);
         INSERT INTO credential_subscription(credential_ref,provider,plan_name,recurring_cost_minor,currency,amount_exponent,period,effective_from_ms,operator)
             VALUES ('oauth:openai:paying-login','openai','plus by hand',2000,'USD',2,'month',1,NULL);
         INSERT INTO vault_plan_history(credential_id,provider,account_id,plan_tier,plan_key,source,effective_from_ms,observed_at_ms)
             VALUES ('oauth:openai:account-login','openai','paying-account','unlisted','openai/unlisted','detected',1,1),
                    ('oauth:openai:account-login','openai','paying-account','plus','openai/plus','detected',2,2),
                    ('oauth:openai:paying-login','openai',NULL,'plus','openai/plus','operator',1,1),
                    ('oauth:openai:paying-login','openai',NULL,'unlisted','openai/unlisted','detected',{later},{later});",
        later = TRANSITION + 1,
    ))
    .unwrap();
    for (reference, payer, account_ref) in [
        (
            "account-call",
            "oauth:openai:account-login",
            Some("paying-account"),
        ),
        ("credential-call", "oauth:openai:paying-login", None),
    ] {
        let event = serde_json::from_value(serde_json::json!({
            "producer":"fixture", "producer_ref":reference, "provider":"openai",
            "auth_selection":payer, "charge_basis":"metered_api", "occurred_at_ms":TRANSITION,
            "account_ref":account_ref,
        }))
        .unwrap();
        crate::ingest::record_event_with_facts_in_tx(
            &tx,
            &event,
            TRANSITION,
            crate::ingest::DeliveryPath::Read,
            None,
            Some(DecisionInputs {
                method: "oauth",
                vault: None,
                facts: Some(&facts),
                deferral: None,
            }),
        )
        .unwrap();
    }
    tx.commit().unwrap();
    let rows: Vec<(String, String, String)> = conn
        .prepare(
            "SELECT producer_basis,decided_basis,source FROM charge_basis_decision
             ORDER BY event_key",
        )
        .unwrap()
        .query_map([], |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)))
        .unwrap()
        .collect::<Result<_, _>>()
        .unwrap();
    let decided = (
        "metered_api".to_string(),
        "subscription_included".to_string(),
        "catalog:plan:openai/plus".to_string(),
    );
    assert_eq!(rows, [decided.clone(), decided]);
}

#[test]
fn plan_credit_decision_helper_reads_credential_method_and_bypasses_inputs() {
    use crate::plan_credit::PlanCredit;
    let conn = crate::test_support::conn();
    let tx = conn.unchecked_transaction().unwrap();
    for (provider, credential, method) in [
        ("openai", "chatgpt:openai:seat", "chatgpt"),
        ("anthropic", "oauth:anthropic:seat", "oauth"),
    ] {
        let mut event: crate::ingest::EventRecordRequest =
            serde_json::from_value(serde_json::json!({
                "producer": "broca", "producer_ref": "helper-call", "provider": provider,
                "auth_selection": "gateway:ignored",
                "charge_basis": "subscription_included", "occurred_at_ms": TRANSITION,
            }))
            .unwrap();
        event.resolved_credential = Some(credential.to_string());
        for (paid, provider_paid, expected) in [
            (true, None, ChargeBasis::MeteredApi),
            (true, Some(false), ChargeBasis::SubscriptionIncluded),
            (false, Some(true), ChargeBasis::MeteredApi),
            (false, Some(false), ChargeBasis::SubscriptionIncluded),
        ] {
            let mark = PlanCredit::new(paid, provider_paid).unwrap();
            event.plan_credit = Some(mark);
            let decision = plan_credit_decision(&event, mark).unwrap();
            assert_eq!(decision.basis, expected);
            assert_eq!(decision.method, method);
            assert_eq!(decision.source, "producer");
            assert_eq!(decision.deferral, None);

            // Whereas decide_event with DecisionInputs keeps its existing
            // deferral / vault behavior for unmarked calls.
            event.plan_credit = None;
            let via_inputs = decide_event(
                &tx,
                &event,
                DecisionInputs {
                    method,
                    vault: Some(VaultBasis {
                        basis: ChargeBasis::Unknown,
                        source: None,
                    }),
                    facts: None,
                    deferral: Some(Deferral {
                        cause: DeferralCause::Withdrawn,
                        catalog_judges: true,
                    }),
                },
            )
            .unwrap()
            .unwrap();
            assert!(via_inputs.deferral.is_some());
            assert_eq!(via_inputs.method, method);
        }
    }
}
