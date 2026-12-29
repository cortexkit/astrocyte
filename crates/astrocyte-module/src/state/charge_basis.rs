use std::{
    collections::{BTreeMap, BTreeSet},
    sync::Arc,
};

use astrocyte_core::{
    broca::CallKind,
    charge_basis::{
        credential_sign_in_method, decide_next_call, paying_credential, vault_sign_in_method,
        ChargeBasisFacts, DecisionInputs, Deferral, DeferralCause, KeyUse, VaultAnswer, VaultBasis,
    },
    fact::ChargeBasis,
    ingest::{
        record_event_with_facts_in_tx, DeliveryPath, EventRecordOutcome, EventRecordRequest,
        IngestError,
    },
    media::MediaEvidence,
    usage_origin::{classify, Origin},
};
use rusqlite::Transaction;

use super::SharedState;

pub(crate) enum CallDelivery<'a> {
    Push,
    Transcript,
    ModelRunner(CallKind),
    Media {
        evidence: &'a MediaEvidence,
        sign_in_method: Option<&'a str>,
    },
}

#[derive(Debug)]
pub(crate) enum CallRecordError {
    Record(IngestError),
    Link(rusqlite::Error),
}

impl From<CallRecordError> for IngestError {
    fn from(error: CallRecordError) -> Self {
        match error {
            CallRecordError::Record(error) => error,
            CallRecordError::Link(error) => error.into(),
        }
    }
}

/// The sign-in method a call's charge-basis decision records, and whether the
/// Model Catalog's rules may judge the call by it.
struct SignInMethod<'a> {
    name: &'a str,
    catalog_judges: bool,
}

impl<'a> SignInMethod<'a> {
    /// Only a vault credential id names a sign-in method the catalog can
    /// judge. For any other paying value, such as a sign-in plugin's own
    /// selection, the producer's basis stands unless the vault answers for
    /// that exact value.
    fn of(credential: &'a str) -> Option<Self> {
        credential_sign_in_method(credential).map(|name| Self {
            name,
            catalog_judges: vault_sign_in_method(credential).is_some(),
        })
    }
}

/// What decides the charge basis of one call, read from memory.
struct Judgement<'a> {
    method: &'a str,
    vault: Option<VaultBasis>,
    facts: Option<Arc<ChargeBasisFacts>>,
    deferral: Option<Deferral>,
}

impl Judgement<'_> {
    fn inputs(&self) -> DecisionInputs<'_> {
        DecisionInputs {
            method: self.method,
            vault: self.vault,
            facts: self.facts.as_deref(),
            deferral: self.deferral,
        }
    }
}

impl SharedState {
    /// Take a vault listing read since this start: the ids of all its
    /// credentials, and its answers for those whose payer it knows.
    pub(crate) fn apply_vault_listing(
        &self,
        ids: BTreeSet<String>,
        answers: BTreeMap<String, VaultAnswer>,
    ) {
        self.set_vault_credentials(Some(ids), answers);
    }

    /// Take answers that don't come with a listing, such as the saved ones.
    pub(crate) fn replace_vault_answers(&self, answers: BTreeMap<String, VaultAnswer>) {
        self.set_vault_credentials(None, answers);
    }

    fn set_vault_credentials(
        &self,
        listed: Option<BTreeSet<String>>,
        answers: BTreeMap<String, VaultAnswer>,
    ) {
        let mut vault = self.0.vault.write().unwrap();
        if listed.is_some() {
            vault.listed = listed;
        }
        if vault.answers != answers {
            vault.answers = answers;
            self.0.budget.wake();
        }
    }

    #[cfg(test)]
    pub(crate) fn replace_vault_charge_bases(
        &self,
        answers: BTreeMap<String, astrocyte_core::charge_basis::VaultBasis>,
    ) {
        self.replace_vault_answers(
            answers
                .into_iter()
                .map(|(id, decision)| {
                    (
                        id,
                        VaultAnswer {
                            decision,
                            allowance: None,
                            retired: false,
                        },
                    )
                })
                .collect(),
        );
    }

    /// Record the call and link its hold in the caller's transaction.
    pub(crate) fn record_call_in_tx(
        &self,
        tx: &Transaction<'_>,
        event: &EventRecordRequest,
        at: i64,
        delivery: CallDelivery<'_>,
    ) -> Result<EventRecordOutcome, CallRecordError> {
        let credential = paying_credential(event);
        let credential_method = || credential.and_then(SignInMethod::of);
        let (path, media, method) = match delivery {
            CallDelivery::Push => (DeliveryPath::Pushed, None, credential_method()),
            CallDelivery::Transcript | CallDelivery::ModelRunner(_) => {
                (DeliveryPath::Read, None, credential_method())
            }
            CallDelivery::Media {
                evidence,
                sign_in_method,
            } => (
                DeliveryPath::Read,
                Some(evidence),
                sign_in_method.map(|name| SignInMethod {
                    name,
                    catalog_judges: true,
                }),
            ),
        };
        // Keep the producer's evidence, but do not infer a payer or basis for an
        // unmanaged call from the vault or the catalog.
        let judgement = if classify(&event.producer, event.runner.as_deref()) == Origin::Unmanaged {
            None
        } else {
            let answer = credential.and_then(|id| self.vault_answer(id));
            self.judge(credential, answer, event.provider.as_deref(), method)
        };
        let inputs = judgement.as_ref().map(Judgement::inputs);
        let outcome = record_event_with_facts_in_tx(tx, event, at, path, media, inputs)
            .map_err(CallRecordError::Record)?;

        // Model Runner steps can settle the run's hold if they name no request.
        // A System One call runs beside the step and must not settle that hold.
        let run_hold_request = match delivery {
            CallDelivery::ModelRunner(CallKind::ModelAttempt | CallKind::Segment) => {
                event.run_ref.as_deref()
            }
            CallDelivery::ModelRunner(CallKind::SystemOne)
            | CallDelivery::Push
            | CallDelivery::Transcript
            | CallDelivery::Media { .. } => None,
        };
        let request_id = event.budget_request_id.as_deref().or(run_hold_request);
        self.link_budget_event(tx, &outcome, request_id, at)
            .map_err(CallRecordError::Link)?;
        Ok(outcome)
    }

    /// Whether the vault holds `key`, and intake would decide right now that the
    /// basis of another call through it is unknown. It would not if it
    /// postponed the decision.
    ///
    /// Only for a key in the vault can a person say how it is paid. An id that
    /// isn't there can also be the name of a key pool, whose calls are paid by
    /// the pool's own keys.
    ///
    /// `plan_key` is the plan that the vault's history last named for the key.
    pub(super) fn held_key_has_unknown_payer(
        &self,
        key: &KeyUse,
        plan_key: Option<&str>,
        now: i64,
    ) -> bool {
        let answer = {
            let vault = self.0.vault.read().unwrap();
            let held = |ids: &BTreeSet<String>| ids.contains(&key.credential);
            if !vault.listed.as_ref().is_some_and(held) {
                return false;
            }
            vault.answers.get(&key.credential).cloned()
        };
        let method = SignInMethod::of(&key.credential);
        let provider = key.provider.as_deref();
        self.judge(Some(&key.credential), answer, provider, method)
            .and_then(|judgement| decide_next_call(key, plan_key, now, judgement.inputs()))
            == Some(ChargeBasis::Unknown)
    }

    /// Whether enough has been read to say that nobody knows how a key is paid:
    /// a vault listing, and facts from a Model Catalog that is trusted.
    pub(super) fn can_tell_unknown_payers(&self) -> bool {
        let vault_listed = self.0.vault.read().unwrap().listed.is_some();
        vault_listed
            && self.charge_basis_deferral().is_none()
            && self.charge_basis_cache().snapshot().is_some()
    }

    /// Gather what decides a call's basis. `None` means that nothing but its
    /// producer says how it is paid.
    fn judge<'a>(
        &self,
        credential: Option<&'a str>,
        answer: Option<VaultAnswer>,
        provider: Option<&str>,
        method: Option<SignInMethod<'a>>,
    ) -> Option<Judgement<'a>> {
        // A vault answer decides on its own, so it needs only a method to record.
        let method = method.or_else(|| {
            answer
                .as_ref()
                .and_then(|_| credential_sign_in_method(credential?))
                .map(|name| SignInMethod {
                    name,
                    catalog_judges: false,
                })
        })?;
        let vault = answer.as_ref().and_then(VaultAnswer::usable);
        let unusable = self.charge_basis_deferral();
        // A retired answer is replaced by the vault's next listing. Until then
        // the catalog's rules may decide the call, but not the producer. A call
        // that neither the vault nor the catalog would judge has no decision to
        // postpone.
        // The catalog has rules only for named providers. The vault answers
        // for a credential, whatever the call names.
        let catalog_judges = method.catalog_judges && provider.is_some_and(|id| !id.is_empty());
        let cause = match unusable {
            // The vault answered in this trust period, before the catalog.
            Some(DeferralCause::TrustChanged) if vault.is_some() => None,
            Some(cause) => (catalog_judges || answer.is_some()).then_some(cause),
            None => (answer.is_some() && vault.is_none()).then_some(DeferralCause::TrustChanged),
        };
        let deferral = cause.map(|cause| Deferral {
            cause,
            catalog_judges,
        });
        // Without catalog facts, the decision keeps the producer's basis.
        let facts =
            (method.catalog_judges && vault.is_none() && unusable.is_none() && provider.is_some())
                .then(|| self.charge_basis_cache().snapshot())
                .flatten()
                .map(|(_, facts)| facts);
        Some(Judgement {
            method: method.name,
            vault,
            facts,
            deferral,
        })
    }

    /// The vault's last answer for a credential.
    pub(crate) fn vault_answer(&self, credential: &str) -> Option<VaultAnswer> {
        self.0
            .vault
            .read()
            .unwrap()
            .answers
            .get(credential)
            .cloned()
    }

    /// Stop the answers derived from the Model Catalog from deciding calls. The
    /// stored copies are retired separately.
    pub(crate) fn retire_vault_answers(&self) {
        for answer in self.0.vault.write().unwrap().answers.values_mut() {
            answer.retire();
        }
    }

    #[cfg(test)]
    pub(crate) fn vault_answers_retired(&self) -> bool {
        let vault = self.0.vault.read().unwrap();
        vault.answers.values().any(|answer| answer.retired)
    }
}

#[cfg(test)]
mod tests {
    use super::CallDelivery;
    use astrocyte_core::catalog_client::CatalogCallError;
    use astrocyte_core::charge_basis::{VaultBasis, VaultBasisSource};
    use astrocyte_core::fact::ChargeBasis;
    use astrocyte_core::multiplier::PlanPriceSource;
    use fusiform_protocol::{PlanPricesRequest, PlanPricesResponse};
    use serde_json::json;

    use crate::state::test_state;

    struct Facts;

    impl PlanPriceSource for Facts {
        fn plan_prices(
            &self,
            _: PlanPricesRequest,
        ) -> Result<PlanPricesResponse, CatalogCallError> {
            let mut reply: serde_json::Value = serde_json::from_str(include_str!(
                "../../../astrocyte-core/test-vectors/fusiform-charge-basis-v2/synthetic-at-transition.json"
            ))
            .unwrap();
            reply["charge_basis"] = json!([{"auth_method":"oauth",
                "basis":"subscription_included", "established_at_ms":1,
                "provider_id":"anthropic",
                "source":{"quote":"Synthetic rule.", "ref":"https://example.invalid/rule"}}]);
            Ok(serde_json::from_value(reply).unwrap())
        }
    }

    /// With catalog facts loaded, the catalog decides only for a vault
    /// credential id. A sign-in plugin's own value keeps the producer's basis,
    /// and a vault answer for any exact id still wins.
    #[test]
    fn charge_basis_catalog_judges_only_vault_credential_ids() {
        let state = test_state();
        state.refresh_charge_basis(&Facts, 1).unwrap();
        state.replace_vault_charge_bases(
            [(
                "cred-vault".into(),
                VaultBasis {
                    basis: ChargeBasis::MeteredApi,
                    source: Some(VaultBasisSource::Override),
                },
            )]
            .into(),
        );
        let cases = [
            ("vault-id", "oauth:anthropic:login", "metered_api"),
            ("plugin-id", "cred-1", "subscription_included"),
            (
                "pi-plugin-id",
                r#"["local","hash","uuid",1]"#,
                "subscription_included",
            ),
            ("bare-method", "oauth", "subscription_included"),
            ("vault-answer", "cred-vault", "subscription_included"),
        ];
        state
            .ordered_write(|tx| {
                for (reference, credential, basis) in cases {
                    let event = serde_json::from_value(json!({
                        "producer":"fixture", "producer_ref":reference, "provider":"anthropic",
                        "auth_selection":credential, "charge_basis":basis, "occurred_at_ms":1_000,
                    }))
                    .unwrap();
                    state
                        .record_call_in_tx(tx, &event, 1_000, CallDelivery::Transcript)
                        .map_err(|error| format!("{error:?}"))?;
                }
                Ok(((), true))
            })
            .unwrap();
        let decisions = state
            .with_conn(|conn| {
                let mut statement = conn
                    .prepare(
                        "SELECT e.producer_ref,e.charge_basis,d.sign_in_method,d.source
                         FROM usage_event e JOIN charge_basis_decision d USING(event_key)
                         ORDER BY e.event_key",
                    )
                    .unwrap();
                let rows = statement
                    .query_map([], |row| {
                        Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?))
                    })
                    .unwrap()
                    .collect::<rusqlite::Result<Vec<(String, String, String, String)>>>()
                    .unwrap();
                Ok(rows)
            })
            .unwrap();
        let expected = [
            ("vault-id", "subscription_included", "oauth", "catalog:pair"),
            ("plugin-id", "subscription_included", "cred-1", "producer"),
            (
                "pi-plugin-id",
                "subscription_included",
                r#"["local","hash","uuid",1]"#,
                "producer",
            ),
            ("bare-method", "subscription_included", "oauth", "producer"),
            (
                "vault-answer",
                "metered_api",
                "cred-vault",
                "vault:override",
            ),
        ]
        .map(|(reference, basis, method, source)| {
            (
                reference.to_owned(),
                basis.to_owned(),
                method.to_owned(),
                source.to_owned(),
            )
        });
        assert_eq!(decisions, expected);
    }

    #[test]
    fn charge_basis_unmanaged_reads_never_take_a_warm_catalog_or_vault_basis() {
        let state = test_state();
        state.refresh_charge_basis(&Facts, 1).unwrap();
        state.replace_vault_charge_bases(
            [(
                "apikey:anthropic:fixture".into(),
                VaultBasis {
                    basis: ChargeBasis::MeteredApi,
                    source: Some(VaultBasisSource::Override),
                },
            )]
            .into(),
        );
        state.ordered_write(|tx| {
            for (id, runner, selection) in [
                ("file-reader", None, None),
                ("outside-listed", None, Some("oauth:anthropic:login")),
                ("outside-vault", None, Some("apikey:anthropic:fixture")),
                ("managed-listed", Some("thalamus"), Some("oauth:anthropic:login")),
                ("managed-vault", Some("thalamus"), Some("apikey:anthropic:fixture")),
            ] {
                let mut event: astrocyte_core::ingest::EventRecordRequest = serde_json::from_value(json!({
                    "producer":"pi", "producer_ref":id, "provider":"anthropic",
                    "auth_selection":selection, "occurred_at_ms":1000, "charge_basis":"unknown",
                })).unwrap();
                event.runner = runner.map(str::to_owned);
                state.record_call_in_tx(tx, &event, 1000, CallDelivery::Transcript)
                    .map_err(|error| format!("{error:?}"))?;
            }
            Ok(((), true))
        }).unwrap();
        state
            .with_conn(|conn| {
                let mut stmt = conn
                    .prepare(
                        "SELECT e.charge_basis, d.sign_in_method FROM usage_event e
                 LEFT JOIN charge_basis_decision d USING(event_key) ORDER BY e.event_key",
                    )
                    .unwrap();
                let stored: Vec<(String, Option<String>)> = stmt
                    .query_map([], |r| Ok((r.get(0)?, r.get(1)?)))
                    .unwrap()
                    .collect::<rusqlite::Result<_>>()
                    .unwrap();
                assert_eq!(
                    stored,
                    [
                        ("unknown".into(), None),
                        ("unknown".into(), None),
                        ("unknown".into(), None),
                        ("subscription_included".into(), Some("oauth".into())),
                        ("metered_api".into(), Some("apikey".into())),
                    ]
                );
                Ok(())
            })
            .unwrap();
    }
}
