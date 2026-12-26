//! Credit evidence for one physical attempt that may have spent purchased plan
//! credit or extra usage instead of an included subscription allowance.
//!
//! Readers attach [`PlanCredit`] to an [`EventRecordRequest`] only when the
//! shared check here accepts the call's normalized provider and paying
//! credential. A mark for one share of a request does not imply that the
//! other shares used the same payment method.

use fusiform_protocol::ChargeAuthMethod;

use crate::charge_basis;
use crate::ingest::EventRecordRequest;

/// Matches a recorded attempt whose evidence says that it is paid, as
/// [`PlanCredit::is_paid`] decides. `event` is a row of `usage_event`.
pub(crate) const PAID_EVENT_SQL: &str = "EXISTS (SELECT 1 FROM plan_credit credit
    WHERE credit.event_key=event.event_key
      AND COALESCE(credit.provider_paid_credits,credit.paid_credits)=1)";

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

/// Returns `evidence` only for a call whose normalized billed-share `provider`
/// and `paying_credential` are an eligible pair, and `None` otherwise (or when
/// `evidence` carries both flags absent).
///
/// `provider` must already have the reader's existing normalization, and for a
/// multi-share attempt must be the individual share's provider, not the attempt
/// envelope's. `paying_credential` is the resolved paying credential, i.e.
/// `resolved_credential` falling back to `auth_selection` as
/// [`charge_basis::paying_credential`] does. A sign-in plugin's own selection
/// (such as `cred-1` or Pi's `["local",…]` array) names no provider sign-in, so
/// it is never eligible and the vault credential behind it is never inferred.
pub fn evidence_for(
    provider: Option<&str>,
    paying_credential: Option<&str>,
    evidence: Option<PlanCredit>,
) -> Option<PlanCredit> {
    let evidence =
        evidence.and_then(|mark| PlanCredit::new(mark.paid_credits, mark.provider_paid_credits))?;
    is_eligible_pair(provider, paying_credential).then_some(evidence)
}

/// Applies [`evidence_for`] to a request's provider and resolved paying
/// credential ([`charge_basis::paying_credential`]). No other field of the
/// request is consulted, and the request is not modified.
pub fn evidence_for_event(
    event: &EventRecordRequest,
    evidence: Option<PlanCredit>,
) -> Option<PlanCredit> {
    evidence_for(
        event.provider.as_deref(),
        charge_basis::paying_credential(event),
        evidence,
    )
}

pub(crate) fn is_eligible_pair(provider: Option<&str>, credential: Option<&str>) -> bool {
    eligible_sign_in(provider, credential).is_some()
}

/// The provider and sign-in method of an eligible pair, as the Model Catalog's
/// credit billing rules name them. Any other pair has none: a rule for another
/// provider or sign-in says nothing about it.
pub(crate) fn eligible_sign_in<'a>(
    provider: Option<&'a str>,
    credential: Option<&str>,
) -> Option<(&'a str, &'static str)> {
    let provider = provider?;
    let method = match provider {
        "openai" => ChargeAuthMethod::CHATGPT,
        "anthropic" => ChargeAuthMethod::OAUTH,
        _ => return None,
    };
    is_sign_in_credential(credential?, method, provider).then_some((provider, method))
}

/// Whether `credential` has the vault sign-in form `<method>:<provider>` or
/// `<method>:<provider>:<label>` with a non-empty label and no extra segments.
fn is_sign_in_credential(credential: &str, method: &str, provider: &str) -> bool {
    let mut parts = credential.split(':');
    if parts.next() != Some(method) || parts.next() != Some(provider) {
        return false;
    }
    match parts.next() {
        None => true,
        Some(label) => !label.is_empty() && parts.next().is_none(),
    }
}

#[cfg(test)]
mod tests;
