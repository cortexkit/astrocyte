use serde_json::json;

use super::{evidence_for, evidence_for_event, PlanCredit};
use crate::charge_basis::vault_sign_in_method;
use crate::ingest::EventRecordRequest;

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
    let serialized = serde_json::to_value(&populated).unwrap();
    assert_eq!(serialized, serde_json::to_value(&event).unwrap());
    assert!(serialized.get("plan_credit").is_none());

    for extra in [
        json!({"plan_credit": {"paid_credits": true}}),
        json!({"plan_credit": null}),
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
