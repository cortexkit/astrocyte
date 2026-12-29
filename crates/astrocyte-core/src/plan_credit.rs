//! Credit evidence for one physical attempt that may have spent purchased plan
//! credit or extra usage instead of an included subscription allowance.
//!
//! Readers attach [`PlanCredit`] to an [`EventRecordRequest`] only when the
//! shared check here accepts the call's normalized provider and paying
//! credential. A mark for one share of a request does not imply that the
//! other shares used the same payment method.

use fusiform_protocol::ChargeAuthMethod;

use crate::ingest::EventRecordRequest;
use crate::{charge_basis, opencode_provider};

/// The credit marks observed for one physical attempt.
///
/// `paid_credits` is true when routing chose paid credit or extra usage; false
/// means routing sent no such mark. `provider_paid_credits` is the provider's
/// explicit answer for this physical attempt, when it gave one. Both flags
/// absent are never represented by `Some(PlanCredit)` on an event:
/// [`PlanCredit::new`] returns `None` for them.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PlanCredit {
    pub paid_credits: bool,
    pub provider_paid_credits: Option<bool>,
}

impl PlanCredit {
    /// Builds evidence from the two flags, or `None` when both flags are absent.
    pub fn new(paid_credits: bool, provider_paid_credits: Option<bool>) -> Option<Self> {
        if !paid_credits && provider_paid_credits.is_none() {
            None
        } else {
            Some(Self {
                paid_credits,
                provider_paid_credits,
            })
        }
    }

    /// Whether this attempt is paid. An explicit provider answer wins in both
    /// directions; only when it is absent does the routing mark decide.
    pub fn is_paid(&self) -> bool {
        self.provider_paid_credits.unwrap_or(self.paid_credits)
    }

    pub(crate) fn nonempty(self) -> Option<Self> {
        Self::new(self.paid_credits, self.provider_paid_credits)
    }

    /// The observed flags, with absent flags omitted.
    pub(crate) fn flags_payload(&self) -> serde_json::Value {
        let mut flags = serde_json::Map::new();
        if self.paid_credits {
            flags.insert("paid_credits".into(), serde_json::json!(true));
        }
        if let Some(provider_paid) = self.provider_paid_credits {
            flags.insert(
                "provider_paid_credits".into(),
                serde_json::json!(provider_paid),
            );
        }
        serde_json::Value::Object(flags)
    }

    /// Reads the flags of an optional evidence row joined to a stored event.
    pub(crate) fn read_joined(
        row: &rusqlite::Row<'_>,
        paid: usize,
    ) -> rusqlite::Result<Option<Self>> {
        let flag = |index| match row.get::<_, Option<i64>>(index)? {
            None => Ok(None),
            Some(0) => Ok(Some(false)),
            Some(1) => Ok(Some(true)),
            Some(other) => Err(rusqlite::Error::IntegralValueOutOfRange(index, other)),
        };
        match (flag(paid)?, flag(paid + 1)?) {
            (None, None) => Ok(None),
            (Some(mark), answer) if mark || answer.is_some() => Ok(Self::new(mark, answer)),
            _ => Err(rusqlite::Error::InvalidQuery),
        }
    }
}

/// The sign-in facts a runner stated for the paying credential.
#[derive(Clone, Copy, Default)]
pub struct StatedSignIn<'a> {
    pub provider: Option<&'a str>,
    pub method: Option<&'a str>,
}

/// Qualifies the raw marks once for an individual billed share, not the attempt
/// envelope. The runner states facts only for the payer. Each stated member
/// takes precedence over the payer's name. `provider` must already have the
/// reader's existing normalization.
pub fn evidence_for(
    provider: Option<&str>,
    paying_credential: Option<&str>,
    stated: StatedSignIn<'_>,
    evidence: Option<PlanCredit>,
) -> Option<PlanCredit> {
    let evidence = evidence?.nonempty()?;
    let (provider, eligible_method) = credit_sign_in(provider)?;
    let payer = paying_credential?;
    let named = name_sign_in(payer);
    let sign_in_provider = stated
        .provider
        .filter(|value| !value.is_empty())
        .or_else(|| named.map(|(provider, _)| provider))?;
    let method = stated
        .method
        .filter(|value| !value.is_empty())
        .or_else(|| named.map(|(_, method)| method))?;
    (opencode_provider::vendor_name(sign_in_provider) == provider && method == eligible_method)
        .then_some(evidence)
}

/// Keep the accepted evidence for intake and the raw marks for redelivery.
pub fn attach(
    event: &mut EventRecordRequest,
    stated: StatedSignIn<'_>,
    evidence: Option<PlanCredit>,
) {
    event.plan_credit = evidence_for(
        event.provider.as_deref(),
        charge_basis::paying_credential(event),
        stated,
        evidence,
    );
    event.raw_plan_credit = evidence.filter(|_| event.plan_credit.is_none());
}

/// The provider and method as the Model Catalog names them. Stored credit
/// evidence has already been qualified, so the provider fixes its method.
pub(crate) fn credit_sign_in(provider: Option<&str>) -> Option<(&str, &'static str)> {
    let provider = provider?;
    let method = match provider {
        "openai" => ChargeAuthMethod::CHATGPT,
        "anthropic" => ChargeAuthMethod::OAUTH,
        _ => return None,
    };
    Some((provider, method))
}

/// Parse the vault sign-in form `<method>:<provider>` or
/// `<method>:<provider>:<label>` with a non-empty label and no extra segments.
fn name_sign_in(credential: &str) -> Option<(&str, &str)> {
    let mut parts = credential.split(':');
    let method = parts.next()?;
    let provider = parts.next()?;
    if method.is_empty() || provider.is_empty() {
        return None;
    }
    match parts.next() {
        None => Some((provider, method)),
        Some(label) if !label.is_empty() && parts.next().is_none() => Some((provider, method)),
        Some(_) => None,
    }
}

#[cfg(test)]
mod tests;
