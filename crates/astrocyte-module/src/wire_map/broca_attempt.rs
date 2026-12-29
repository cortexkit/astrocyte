use astrocyte_core::broca::{Attempt, AttemptCall, AttemptDetail};
use astrocyte_core::catalog_client::stated_mode_condition;

use super::*;

pub(crate) const MODEL_ATTEMPT_KIND: &str = "model_attempt";

#[derive(Deserialize)]
pub(crate) struct WireModelAttempt {
    pub fact_id: String,
    run_id: String,
    admission_id: Option<String>,
    agent_id: Option<String>,
    agent_run_id: Option<String>,
    flow_id: Option<String>,
    session: WireBindIdentity,
    step_id: u64,
    attempt: u64,
    attempt_id: Option<String>,
    reply_mid: Option<String>,
    outcome: String,
    http_status: Option<u16>,
    provider: String,
    model: String,
    usage_by_model: Option<Vec<WireAttemptShare>>,
    #[serde(default)]
    estimated: Vec<UsageCounter>,
    reasoning_included_in_output: bool,
    /// The level the request went out with. Model Runner before 0.4.279 always
    /// wrote `requested_service_tier`. Since then it writes
    /// `service_tier_applied`, and nothing for a standard request.
    requested_service_tier: Option<String>,
    service_tier_applied: Option<String>,
    /// The level of the reply in the catalog's words. A share's
    /// `served_service_tier` keeps the provider's own: OpenAI answers a fast
    /// request with `priority`.
    service_tier_served: Option<String>,
    served_speed: Option<String>,
    content_received: bool,
    response_bytes: u64,
    auth_selection: Option<String>,
    resolved_credential_id: Option<String>,
    account_ref: Option<String>,
    served_account_ref: Option<String>,
    #[serde(default)]
    charge_basis: ChargeBasis,
    #[serde(default, deserialize_with = "present_credit_value")]
    paid_credits: Option<Value>,
    #[serde(default, deserialize_with = "present_credit_value")]
    provider_paid_credits: Option<Value>,
    sign_in: Option<Value>,
    charge_basis_mapping_version: Option<u32>,
    charge_basis_overrides: Option<String>,
    sent_at_ms: Option<u64>,
    recorded_at_ms: u64,
}

impl WireModelAttempt {
    pub(crate) fn take_scope_stamp(&mut self) -> ScopeStamp {
        ScopeStamp {
            agent_id: self.agent_id.take(),
            agent_run_id: self.agent_run_id.take(),
            flow_id: self.flow_id.take(),
        }
    }
}

#[derive(Deserialize)]
struct WireAttemptShare {
    provider: String,
    model: String,
    usage: WireUsage,
    served_service_tier: Option<String>,
    segment_fact_id: String,
    #[serde(
        default,
        rename = "paid_credits",
        deserialize_with = "reject_share_credit"
    )]
    _paid_credits: (),
    #[serde(
        default,
        rename = "provider_paid_credits",
        deserialize_with = "reject_share_credit"
    )]
    _provider_paid_credits: (),
}

fn reject_share_credit<'de, D: Deserializer<'de>>(_: D) -> Result<(), D::Error> {
    Err(serde::de::Error::custom(
        "credit marks belong on the attempt, not a usage_by_model share",
    ))
}

#[derive(Clone, Copy, Debug, Deserialize)]
enum UsageCounter {
    #[serde(rename = "input_tokens")]
    Input,
    #[serde(rename = "cached_input_tokens")]
    CachedInput,
    #[serde(rename = "cache_write_tokens")]
    CacheWrite,
    #[serde(rename = "cache_write_5m_tokens")]
    CacheWrite5m,
    #[serde(rename = "cache_write_1h_tokens")]
    CacheWrite1h,
    #[serde(rename = "output_tokens")]
    Output,
    #[serde(rename = "reasoning_tokens")]
    Reasoning,
}

impl UsageCounter {
    fn is_present(self, usage: &WireUsage) -> bool {
        match self {
            Self::Input => usage.input_tokens,
            Self::CachedInput => usage.cached_input_tokens,
            Self::CacheWrite => usage.cache_write_tokens,
            Self::CacheWrite5m => usage.cache_write_5m_tokens,
            Self::CacheWrite1h => usage.cache_write_1h_tokens,
            Self::Output => usage.output_tokens,
            Self::Reasoning => usage.reasoning_tokens,
        }
        .is_some()
    }

    fn marks(self, measurement: &MeasurementInput, reasoning_included_in_output: bool) -> bool {
        match self {
            Self::Input => measurement.role == "input",
            Self::CachedInput => measurement.role == "cache_read",
            Self::CacheWrite => measurement.role == "cache_write",
            Self::CacheWrite5m => {
                measurement.role == "cache_write"
                    && matches!(measurement.unit.as_str(), "token_cache_5m" | "token")
            }
            Self::CacheWrite1h => {
                measurement.role == "cache_write"
                    && matches!(measurement.unit.as_str(), "token_cache_1h" | "token")
            }
            Self::Output => measurement.role == "output",
            Self::Reasoning => {
                measurement.role == "reasoning"
                    || (reasoning_included_in_output && measurement.role == "output")
            }
        }
    }
}

fn stored_integer(value: u64, name: &str) -> Result<i64, String> {
    i64::try_from(value).map_err(|_| format!("{name} exceeds stored integer range"))
}

pub(crate) fn map_attempt(wire: WireModelAttempt) -> Result<Attempt, String> {
    let credit = decode_plan_credit(
        wire.paid_credits.as_ref(),
        wire.provider_paid_credits.as_ref(),
    )
    .map_err(|error| format!("attempt of fact {}: {error}", wire.fact_id))?;
    // The list covers the whole attempt, but only shares with the counter
    // can carry its mark. Reject the fact if the producer marked no reading.
    let shares = wire.usage_by_model.as_deref().unwrap_or_default();
    for counter in &wire.estimated {
        if !shares.iter().any(|share| counter.is_present(&share.usage)) {
            return Err(format!(
                "estimated {counter:?} has no counter in usage_by_model"
            ));
        }
    }
    let occurred_at = match wire.sent_at_ms {
        Some(sent_at) => Some(stored_integer(sent_at, "sent_at_ms")?),
        // A reconstructed attempt can have neither a send time nor a dated
        // run end. Its zero recording time is not a call on 1 January 1970.
        None if wire.attempt_id.is_none() && wire.recorded_at_ms == 0 => None,
        None => Some(stored_integer(wire.recorded_at_ms, "recorded_at_ms")?),
    };
    let sent_service_tier = wire
        .service_tier_applied
        .clone()
        .or_else(|| wire.requested_service_tier.clone())
        .unwrap_or_else(|| "standard".into());
    // With several shares it can't be told which of them the level belongs to.
    let reported_level = wire.service_tier_served.clone().filter(|_| {
        wire.usage_by_model
            .as_ref()
            .is_some_and(|shares| shares.len() == 1)
    });
    let call = |index: usize, share: Option<&WireAttemptShare>| {
        let (provider, model) = share.map_or((&wire.provider, &wire.model), |share| {
            (&share.provider, &share.model)
        });
        let measurements = if let Some(share) = share {
            usage_measurements(&share.usage, wire.reasoning_included_in_output)?
        } else {
            Vec::new()
        };
        let estimated_measurements = measurements
            .iter()
            .filter(|measurement| {
                share.is_some_and(|share| {
                    wire.estimated.iter().any(|counter| {
                        counter.is_present(&share.usage)
                            && counter.marks(measurement, wire.reasoning_included_in_output)
                    })
                })
            })
            .map(|measurement| (measurement.role.clone(), measurement.unit.clone()))
            .collect();
        let served_service_tier = share.and_then(|share| share.served_service_tier.clone());
        let mode = wire.served_speed.clone().or_else(|| {
            let tier = reported_level
                .as_deref()
                .or(served_service_tier.as_deref())
                .unwrap_or(&sent_service_tier);
            stated_mode_condition(Some(tier)).map(str::to_owned)
        });
        let mut call = AttemptCall {
            estimated_measurements,
            event: EventRecordRequest {
                producer: BROCA_PRODUCER.into(),
                producer_lineage: None,
                // The same model can occur more than once in one provider request.
                producer_ref: format!("model_attempt:{}:{index}", wire.fact_id),
                prior_event_ref: None,
                harness: Some(wire.session.harness.clone()),
                project_root: wire.session.project_root.clone(),
                session: Some(wire.session.session.clone()),
                run_ref: Some(wire.run_id.clone()),
                flow_ref: None,
                runner: Some(BROCA_PRODUCER.into()),
                work_class: None,
                occurred_at_ms: occurred_at,
                emitted_at_ms: None,
                terminal_status: None,
                attempt_ordinal: None,
                vendor_request_id: None,
                provider: Some(provider.clone()),
                model: Some(model.clone()),
                account_ref: wire.account_ref.clone(),
                auth_selection: wire.auth_selection.clone(),
                resolved_credential: wire.resolved_credential_id.clone(),
                budget_request_id: wire.admission_id.clone(),
                owner: None,
                charge_basis: wire.charge_basis,
                charge_basis_mapping_version: wire.charge_basis_mapping_version,
                charge_basis_overrides: wire.charge_basis_overrides.clone(),
                plan_credit: None,
                raw_plan_credit: None,
                measurements,
                step_detail: astrocyte_core::ingest::StepDetail {
                    message_id: wire.reply_mid.clone(),
                    ..Default::default()
                },
            },
            served_service_tier,
            mode,
            segment_fact_id: share.map(|share| share.segment_fact_id.clone()),
        };
        plan_credit::attach(
            &mut call.event,
            attempt_sign_in(wire.sign_in.as_ref()),
            credit,
        );
        Ok(call)
    };
    let calls = match &wire.usage_by_model {
        None => vec![call(0, None)?],
        Some(shares) if shares.is_empty() => return Err("empty usage_by_model".into()),
        Some(shares) => shares
            .iter()
            .enumerate()
            .map(|(index, share)| call(index, Some(share)))
            .collect::<Result<Vec<_>, String>>()?,
    };
    Ok(Attempt {
        fact_id: wire.fact_id,
        detail: AttemptDetail {
            attempt_id: wire.attempt_id,
            step_id: stored_integer(wire.step_id, "step_id")?,
            attempt: stored_integer(wire.attempt, "attempt")?,
            outcome: wire.outcome,
            http_status: wire.http_status,
            content_received: wire.content_received,
            response_bytes: stored_integer(wire.response_bytes, "response_bytes")?,
            recorded_at_ms: stored_integer(wire.recorded_at_ms, "recorded_at_ms")?,
            requested_service_tier: sent_service_tier.clone(),
            served_speed: wire.served_speed,
            served_account_ref: wire.served_account_ref,
        },
        calls,
    })
}
