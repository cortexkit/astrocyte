//! BROCA spend-segment facts mapped to producer-neutral events and
//! measurements. The facts are read from BROCA's store (see `broca_source`)
//! in the shape BROCA's retired `usage.export` operation served them.

use astrocyte_core::broca::ScopeStamp;
use astrocyte_core::fact::ChargeBasis;
use astrocyte_core::ingest::{EventRecordRequest, MeasurementInput};
use astrocyte_core::plan_credit::{self, PlanCredit, StatedSignIn};
use serde::{Deserialize, Deserializer};
use serde_json::Value;

#[derive(Debug, Clone, Deserialize)]
pub struct WireSpendSegmentFact {
    /// The row's `export_seq` column. The stored segment JSON does not carry
    /// it; the store reader adds it at the top level, where `usage.export` put
    /// it. It stays a required field so a segment decodes only in the shape
    /// the pull decoded, but nothing after decoding reads it: the cursor comes
    /// from the column itself.
    #[expect(
        dead_code,
        reason = "required for decoding; the cursor is taken from the store column"
    )]
    pub export_seq: u64,
    pub fact_id: String,
    #[serde(default)]
    pub usage_in_attempts: bool,
    #[serde(default)]
    pub warm: bool,
    pub run_id: String,
    /// The request ID that placed the call's spending hold. Model Runner writes it
    /// only when it isn't the run ID.
    pub admission_id: Option<String>,
    pub agent_id: Option<String>,
    pub agent_run_id: Option<String>,
    pub flow_id: Option<String>,
    pub session: WireBindIdentity,
    pub provider: String,
    pub model: String,
    pub account_ref: Option<String>,
    /// The credential selection frozen at admission, possibly a routing name
    /// rather than the vault credential that paid. Stored verbatim.
    #[serde(default)]
    pub auth_selection: Option<String>,
    /// The vault credential that paid. An absent value remains absent even
    /// when the admission credential is present.
    #[serde(default)]
    pub resolved_credential_id: Option<String>,
    /// BROCA's own pay-per-use or plan-covered answer, kept as provenance.
    /// Absent means BROCA didn't say and decodes as unknown; the Tracker
    /// decides the recorded basis from the vault or the catalog.
    #[serde(default)]
    pub charge_basis: ChargeBasis,
    #[serde(default, deserialize_with = "present_credit_value")]
    paid_credits: Option<Value>,
    #[serde(default, deserialize_with = "present_credit_value")]
    provider_paid_credits: Option<Value>,
    sign_in: Option<Value>,
    pub usage: WireUsage,
    pub occurred_at_ms: Option<u64>,
    pub terminal_reason: Option<String>,
    /// The producer's classification of the run, carried verbatim. BROCA
    /// freezes it at admission and OMITS the key when the run was not
    /// classified, so the three wire states map to three stored states:
    /// absent -> NULL, a non-empty string -> that exact string, and "" -> "".
    /// An empty string is a producer defaulting instead of omitting; it is still
    /// what was billed, so it is stored as sent rather than refused or turned
    /// into NULL. No trimming, case folding or vocabulary mapping happens here:
    /// other producers store their own agent names in the same column, and
    /// reconciling vocabularies is a read-side decision.
    ///
    /// A JSON `null` decodes to NULL, the same as an absent key. BROCA never
    /// sends one, and null carries no string to store, so recording anything
    /// other than "not classified" would be inventing a value.
    #[serde(default)]
    pub work_class: Option<String>,
    /// The version of BROCA's SHIPPED charge-basis table that decided
    /// `charge_basis`, carried verbatim. BROCA stamps it on every fact; it is
    /// still decoded as optional so a fact missing it is stored with NULL
    /// instead of failing the whole export page and stalling ingest.
    #[serde(default)]
    pub charge_basis_mapping_version: Option<u32>,
    /// Which local override rows BROCA applied on top of the shipped table,
    /// carried verbatim. Three wire states map to three stored states:
    /// absent (a fact written before BROCA emitted the field) -> NULL,
    /// "none" (the shipped table applied unchanged) -> "none", and a hex
    /// digest of the override rows -> that digest.
    ///
    /// This MUST stay `Option<String>`. Decoding into a plain `String` with a
    /// "none" default would claim the shipped table decided a fact the producer
    /// said nothing about, erasing the absent state. The digest's shape is not
    /// validated: refusing a malformed one would refuse the whole page, so we
    /// store what the producer sent, as for the other provenance fields.
    #[serde(default)]
    pub charge_basis_overrides: Option<String>,
    /// The version of BROCA's usage interpretation that normalized `usage`.
    /// BROCA stamped it only on facts whose provider needed the separate-
    /// reasoning fix (only xAI, at version 2) and only until October 2026, so
    /// absence alone does not mean "old". It is an input to
    /// [`map_fact`] and is not stored: see [`reasoning_is_inside_output`].
    #[serde(default)]
    pub usage_policy_version: Option<u32>,
}

impl WireSpendSegmentFact {
    pub(crate) fn take_scope_stamp(&mut self) -> ScopeStamp {
        ScopeStamp {
            agent_id: self.agent_id.take(),
            agent_run_id: self.agent_run_id.take(),
            flow_id: self.flow_id.take(),
        }
    }
}

#[derive(Debug, Clone, Deserialize)]
pub struct WireBindIdentity {
    /// Absent for a session with no project (for example one opened without a
    /// scope folder); the call is then recorded with no project, never a
    /// placeholder.
    #[serde(default)]
    pub project_root: Option<String>,
    pub harness: String,
    pub session: String,
}

use astrocyte_core::broca::TokenUsage as WireUsage;

pub use astrocyte_core::ingest::DERIVED_OUTPUT_SOURCE;

/// Whether BROCA's `output_tokens` already contains `reasoning_tokens` for
/// this fact.
///
/// BROCA's canonical form makes reasoning a subset of output, but its first
/// xAI facts reported output without it. Subtracting reasoning from one of
/// those would undercount. BROCA stamped the corrected facts with version 2,
/// until it dropped the stamp in October 2026, so a fact without one is
/// judged by its time.
fn reasoning_is_inside_output(wire: &WireSpendSegmentFact) -> bool {
    matches!(wire.usage_policy_version, Some(version) if version >= 2)
        || astrocyte_core::pricing::broca_output_includes_reasoning(
            Some(&wire.provider),
            wire.occurred_at_ms.and_then(|at| i64::try_from(at).ok()),
        )
}

/// The output measurement in disjoint form, so output and reasoning can be
/// summed without counting reasoning twice.
///
/// - Output absent: no measurement, as for every other absent count.
/// - Reasoning absent: the full output, under its original source. BROCA
///   says an absent reasoning count is "a FLOOR on reasoning spend across a
///   mixed fleet, never a measurement of it" (Bedrock Converse reports none,
///   older Anthropic responses omit it). With no reasoning measurement stored
///   nothing is counted twice, and output is what the call was billed at the
///   output rate; marking it underivable would leave every such call
///   unpriceable.
/// - Pre-fix xAI: output already excludes reasoning, so it is stored as sent.
/// - Otherwise: `output - reasoning`. A negative difference contradicts the
///   subset rule, so the measurement is kept with NO quantity and a
///   `:conflicted` source: the call still lands and counts, and pricing
///   refuses the role instead of pricing a clamped guess.
fn output_measurement(
    usage: &WireUsage,
    reasoning_included_in_output: bool,
) -> Result<Option<MeasurementInput>, String> {
    let Some(output) = usage.output_tokens else {
        return Ok(None);
    };
    let (source, quantity) = match usage.reasoning_tokens {
        Some(reasoning) if reasoning_included_in_output => match output.checked_sub(reasoning) {
            Some(visible) => (DERIVED_OUTPUT_SOURCE.to_string(), Some(visible)),
            None => (format!("{DERIVED_OUTPUT_SOURCE}:conflicted"), None),
        },
        _ => ("usage.output_tokens".to_string(), Some(output)),
    };
    let quantity_units = quantity
        .map(|units| {
            i64::try_from(units)
                .map_err(|_| "output_tokens exceeds stored integer range".to_string())
        })
        .transpose()?;
    Ok(Some(MeasurementInput {
        role: "output".into(),
        unit: "token".into(),
        kind: "billed".into(),
        source,
        quantity_exponent: quantity_units.map(|_| 0),
        quantity_units,
    }))
}

/// Every reported count as a measurement, in the order given.
fn reported_token_measurements<'a>(
    counts: impl IntoIterator<Item = (&'a str, &'a str, Option<u64>)>,
) -> Result<Vec<MeasurementInput>, String> {
    counts
        .into_iter()
        // An absent field OMITS the measurement rather than recording one with a
        // null quantity. The measurement set is the set of things measured, so a
        // concept the provider does not have is not a reading of unknown size — it
        // is not a reading. A variable count is already legal and already occurs
        // (recorded anthropic events that split cache writes into 5m and 1h
        // tiers carry six), and this
        // is what lets an openai event be fully priced: three or four measurements
        // that all price, instead of five where one can never price and drags the
        // event's verdict to unpriced by the weakest-part rule.
        //
        // A null quantity stays meaningful for producers that report a measurement
        // whose size they do not know; the pricing path already refuses it as
        // `missing_quantity` per measurement rather than pricing it as zero.
        .filter_map(|(role, field, quantity)| quantity.map(|units| (role, field, units)))
        .map(|(role, field, quantity)| token_measurement(role, field, quantity))
        .collect()
}

/// The cache-write measurements for a fact.
///
/// - No lifetime split: the total, as before.
/// - Both parts present and summing to the total: one measurement per
///   lifetime (units `token_cache_5m` and `token_cache_1h`, as the Claude Code
///   reader records them) in place of the total, so each prices at its own
///   rate.
/// - Any other split (one part missing, or parts that don't sum to the
///   total): the total is kept with no quantity under a `:conflicted` source,
///   like a contradictory output count. The call still counts, and pricing
///   refuses the role instead of pricing a guessed lifetime.
fn cache_write_measurements(usage: &WireUsage) -> Result<Vec<MeasurementInput>, String> {
    let (five, hour) = (usage.cache_write_5m_tokens, usage.cache_write_1h_tokens);
    if five.is_none() && hour.is_none() {
        return reported_token_measurements([(
            "cache_write",
            "cache_write_tokens",
            usage.cache_write_tokens,
        )]);
    }
    let split = five.zip(hour).filter(|(five, hour)| {
        five.checked_add(*hour)
            .is_some_and(|sum| Some(sum) == usage.cache_write_tokens)
    });
    let Some((five, hour)) = split else {
        return Ok(vec![MeasurementInput {
            role: "cache_write".into(),
            unit: "token".into(),
            kind: "billed".into(),
            source: "usage.cache_write_tokens:conflicted".into(),
            quantity_units: None,
            quantity_exponent: None,
        }]);
    };
    [
        ("token_cache_5m", "cache_write_5m_tokens", five),
        ("token_cache_1h", "cache_write_1h_tokens", hour),
    ]
    .into_iter()
    .map(|(unit, field, quantity)| {
        let mut measurement = token_measurement("cache_write", field, quantity)?;
        measurement.unit = unit.into();
        Ok(measurement)
    })
    .collect()
}

fn usage_measurements(
    usage: &WireUsage,
    reasoning_included_in_output: bool,
) -> Result<Vec<MeasurementInput>, String> {
    let output = output_measurement(usage, reasoning_included_in_output)?;
    let mut measurements = reported_token_measurements([
        ("input", "input_tokens", usage.input_tokens),
        (
            "cache_read",
            "cached_input_tokens",
            usage.cached_input_tokens,
        ),
    ])?;
    measurements.extend(cache_write_measurements(usage)?);
    measurements.extend(reported_token_measurements([(
        "reasoning",
        "reasoning_tokens",
        usage.reasoning_tokens,
    )])?);
    // Output goes back in its original position, before reasoning, so the
    // measurement order is unchanged from the verbatim mapping.
    let reasoning_at = measurements.len() - usize::from(usage.reasoning_tokens.is_some());
    if let Some(output) = output {
        measurements.insert(reasoning_at, output);
    }
    Ok(measurements)
}

// Only a missing member gets None. Preserve a present null so billed facts
// can reject it without making a usage_in_attempts summary fail to decode.
fn present_credit_value<'de, D: Deserializer<'de>>(value: D) -> Result<Option<Value>, D::Error> {
    Value::deserialize(value).map(Some)
}

fn decode_plan_credit(
    paid: Option<&Value>,
    provider: Option<&Value>,
) -> Result<Option<PlanCredit>, &'static str> {
    let paid = match paid {
        None => false,
        Some(Value::Bool(true)) => true,
        Some(_) => return Err("paid_credits must be true when present"),
    };
    let provider = match provider {
        None => None,
        Some(Value::Bool(value)) => Some(*value),
        Some(_) => return Err("provider_paid_credits must be a boolean when present"),
    };
    Ok(PlanCredit::new(paid, provider))
}

fn attempt_sign_in(value: Option<&Value>) -> StatedSignIn<'_> {
    // Unknown or malformed sign-in facts do not invalidate the credit marks.
    let field = |key| {
        value
            .and_then(|value| value.get(key))
            .and_then(Value::as_str)
    };
    StatedSignIn {
        provider: field("provider"),
        method: field("auth_method"),
    }
}

pub fn map_fact(wire: WireSpendSegmentFact) -> Result<EventRecordRequest, String> {
    let credit = decode_plan_credit(
        wire.paid_credits.as_ref(),
        wire.provider_paid_credits.as_ref(),
    )
    .map_err(|error| format!("segment of fact {}: {error}", wire.fact_id))?;
    let measurements = usage_measurements(&wire.usage, reasoning_is_inside_output(&wire))?;
    let mut event = EventRecordRequest {
        producer: BROCA_PRODUCER.into(),
        // BROCA's content-hash references survive restarts. Adding an instance
        // lineage would turn a re-export of the same charge into a new event.
        producer_lineage: None,
        producer_ref: wire.fact_id,
        prior_event_ref: None,
        harness: Some(wire.session.harness),
        project_root: wire.session.project_root,
        session: Some(wire.session.session),
        run_ref: Some(wire.run_id),
        flow_ref: None,
        runner: Some("broca".into()),
        work_class: wire.work_class,
        occurred_at_ms: wire.occurred_at_ms.map(stored_occurred_at).transpose()?,
        emitted_at_ms: None,
        terminal_status: wire.terminal_reason,
        attempt_ordinal: None,
        vendor_request_id: None,
        provider: Some(wire.provider),
        model: Some(wire.model),
        account_ref: wire.account_ref,
        auth_selection: wire.auth_selection,
        resolved_credential: wire.resolved_credential_id,
        plan_credit: None,
        raw_plan_credit: None,
        budget_request_id: wire.admission_id,
        owner: None,
        charge_basis: wire.charge_basis,
        charge_basis_mapping_version: wire.charge_basis_mapping_version,
        charge_basis_overrides: wire.charge_basis_overrides,
        measurements,
        step_detail: Default::default(),
    };
    plan_credit::attach(&mut event, attempt_sign_in(wire.sign_in.as_ref()), credit);
    Ok(event)
}

mod broca_attempt;
pub(crate) use broca_attempt::{map_attempt, WireModelAttempt, MODEL_ATTEMPT_KIND};

pub(crate) fn map_marked_segment(
    wire: WireSpendSegmentFact,
) -> Result<astrocyte_core::broca::MarkedSegment, String> {
    let measurements = usage_measurements(&wire.usage, reasoning_is_inside_output(&wire))?;
    let ended_at = wire.occurred_at_ms.map(stored_occurred_at).transpose()?;
    Ok(astrocyte_core::broca::MarkedSegment {
        end: ended_at.filter(|_| !wire.warm).zip(wire.terminal_reason),
        fact_id: wire.fact_id,
        run_id: wire.run_id,
        measurements,
    })
}

/// The producer name every BROCA fact is recorded under, whatever its kind.
const BROCA_PRODUCER: &str = "broca";

/// One reported token count as a billed measurement, sourced from the wire
/// field it came from. Shared by both kinds of BROCA fact so the same field
/// is stored the same way whichever kind carried it.
fn token_measurement(role: &str, field: &str, quantity: u64) -> Result<MeasurementInput, String> {
    Ok(MeasurementInput {
        role: role.into(),
        unit: "token".into(),
        kind: "billed".into(),
        source: format!("usage.{field}"),
        quantity_units: Some(
            i64::try_from(quantity).map_err(|_| format!("{field} exceeds stored integer range"))?,
        ),
        quantity_exponent: Some(0),
    })
}

fn stored_occurred_at(ms: u64) -> Result<i64, String> {
    i64::try_from(ms).map_err(|_| "occurred_at_ms exceeds stored integer range".to_string())
}

/// The `kind` a BROCA batch fact carries in its segment. A session fact
/// carries no `kind` at all.
pub(crate) const SYSTEM_ONE_KIND: &str = "system_one";

/// A usage fact from one of BROCA's batch decision or extraction models.
/// These answer a batch of items with no session of their own, so the fact
/// names its batch and item instead, and the run OR the flow the call was
/// made in. Shared members carry the same names and nesting as on a session
/// fact. The segment carries no cost or rate members.
///
/// Members not named here are ignored, as on a session fact, so a member
/// BROCA adds later does not set the whole fact aside.
#[derive(Debug, Clone, Deserialize)]
pub struct WireSystemOneFact {
    pub fact_id: String,
    /// The batch and the item's position in it. Required so a segment
    /// decodes only in the agreed shape; neither is stored, because the
    /// event's identity is `fact_id` alone.
    #[expect(
        dead_code,
        reason = "required for decoding; the event's identity is fact_id"
    )]
    pub batch_id: String,
    #[expect(
        dead_code,
        reason = "required for decoding; the event's identity is fact_id"
    )]
    pub item_index: u64,
    /// Exactly one of these two is present; [`map_system_one_fact`] refuses
    /// a fact with both or neither.
    #[serde(default)]
    pub run_id: Option<String>,
    #[serde(default)]
    pub flow_id: Option<String>,
    /// As on a session fact.
    pub admission_id: Option<String>,
    pub agent_id: Option<String>,
    pub provider: String,
    pub model: String,
    #[serde(default)]
    pub account_ref: Option<String>,
    #[serde(default)]
    pub auth_selection: Option<String>,
    /// As on a session fact: absent decodes as unknown.
    #[serde(default)]
    pub charge_basis: ChargeBasis,
    pub occurred_at_ms: u64,
    /// Carried verbatim as on a session fact: absent or null is stored as
    /// NULL, and a string is stored unchanged.
    #[serde(default)]
    pub work_class: Option<String>,
    /// Charge-basis provenance, carried verbatim with the same three wire
    /// states as on a session fact (see [`WireSpendSegmentFact`]). BROCA
    /// stamps both on its batch facts too; dropping them would store a batch
    /// call's charge basis with no record of which table decided it.
    #[serde(default)]
    pub charge_basis_mapping_version: Option<u32>,
    #[serde(default)]
    pub charge_basis_overrides: Option<String>,
    pub usage: WireSystemOneUsage,
}

/// A batch fact's token counts. Each is absent when the provider did not
/// report it, never zero, and an absent count produces no measurement.
///
/// Unknown keys are refused, unlike the fact's top level. BROCA's batch
/// models report input and output only; a count added later under another
/// name would otherwise decode as if it were never sent, and its tokens would
/// vanish from the ledger without a trace. Refusing sets the row aside as
/// evidence instead, where the coverage report shows it.
#[derive(Debug, Clone, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct WireSystemOneUsage {
    pub input_tokens: Option<u64>,
    pub output_tokens: Option<u64>,
}

/// Maps a BROCA batch fact to an event. Identity is the same as for a session
/// fact (producer `broca`, no lineage, `fact_id` as the reference), so a
/// re-read of the fact is an exact redelivery. The fact has no session,
/// harness or project, and those stay NULL rather than being invented.
pub fn map_system_one_fact(wire: WireSystemOneFact) -> Result<EventRecordRequest, String> {
    let (run_ref, flow_ref) = match (wire.run_id, wire.flow_id) {
        (Some(run_id), None) => (Some(run_id), None),
        (None, Some(flow_id)) => (None, Some(flow_id)),
        (Some(_), Some(_)) => {
            return Err(format!(
                "system_one fact {} carries both run_id and flow_id",
                wire.fact_id
            ))
        }
        (None, None) => {
            return Err(format!(
                "system_one fact {} carries neither run_id nor flow_id",
                wire.fact_id
            ))
        }
    };
    let measurements = reported_token_measurements([
        ("input", "input_tokens", wire.usage.input_tokens),
        ("output", "output_tokens", wire.usage.output_tokens),
    ])?;
    Ok(EventRecordRequest {
        producer: BROCA_PRODUCER.into(),
        producer_lineage: None,
        producer_ref: wire.fact_id,
        prior_event_ref: None,
        harness: None,
        project_root: None,
        session: None,
        run_ref,
        flow_ref,
        runner: Some("broca".into()),
        work_class: wire.work_class,
        occurred_at_ms: Some(stored_occurred_at(wire.occurred_at_ms)?),
        emitted_at_ms: None,
        terminal_status: None,
        attempt_ordinal: None,
        vendor_request_id: None,
        provider: Some(wire.provider),
        model: Some(wire.model),
        account_ref: wire.account_ref,
        auth_selection: wire.auth_selection,
        resolved_credential: None,
        plan_credit: None,
        raw_plan_credit: None,
        budget_request_id: wire.admission_id,
        owner: None,
        charge_basis: wire.charge_basis,
        charge_basis_mapping_version: wire.charge_basis_mapping_version,
        charge_basis_overrides: wire.charge_basis_overrides,
        measurements,
        step_detail: Default::default(),
    })
}

#[cfg(any(test, feature = "test-support"))]
pub(crate) fn wire_fixture() -> serde_json::Value {
    serde_json::json!({
        "export_seq": 7, "fact_id": "broca-content-hash", "run_id": "run-1",
        "session": {"harness":"test", "project_root":"/project", "session":"session-1"},
        "provider":"anthropic", "model":"claude", "charge_basis":"metered_api",
        "auth_selection":"apikey:openai:astro",
        "usage":{"input_tokens":100,"cached_input_tokens":50,"cache_write_tokens":0,"output_tokens":20,"reasoning_tokens":5},
        "occurred_at_ms": 1000
    })
}

/// A BROCA batch fact in the agreed shape, made in a run, with input only.
#[cfg(test)]
pub(crate) fn system_one_fixture() -> serde_json::Value {
    serde_json::json!({
        "kind": "system_one", "fact_id": "system-one-hash", "batch_id": "batch-1",
        "item_index": 0, "run_id": "run-1", "provider": "typesafe",
        "model": "jev-1.13.0", "account_ref": "primary",
        "auth_selection": "apikey:typesafe", "charge_basis": "metered_api",
        "occurred_at_ms": 1_792_772_000_000_u64, "usage": {"input_tokens": 100}
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::state::test_state;

    /// Both arms, because only the pair distinguishes a semantic change from a
    /// type change: an absent field must OMIT its measurement, and a reported
    /// zero must still produce one. A mechanical rewrite that mapped absence to
    /// `Some(0)` would compile, pass the fixture test above, and change nothing.
    #[test]
    fn a_session_without_a_project_is_recorded_with_none() {
        let mut fact = wire_fixture();
        fact["session"]
            .as_object_mut()
            .unwrap()
            .remove("project_root");
        let request = map_fact(serde_json::from_value(fact).unwrap()).unwrap();
        assert_eq!(request.project_root, None);
        assert_eq!(request.session.as_deref(), Some("session-1"));
        let request = map_fact(serde_json::from_value(wire_fixture()).unwrap()).unwrap();
        assert_eq!(request.project_root.as_deref(), Some("/project"));
    }

    #[test]
    fn an_absent_count_omits_its_measurement_while_a_reported_zero_keeps_one() {
        let mut absent = wire_fixture();
        // An openai-shaped payload: no cache-write concept, so no such key.
        // reasoning is present AND zero, which is a real reading of none.
        absent["usage"] = serde_json::json!({
            "input_tokens": 100,
            "cached_input_tokens": 50,
            "output_tokens": 20,
            "reasoning_tokens": 0
        });
        let request = map_fact(serde_json::from_value(absent).unwrap()).unwrap();
        let roles: Vec<_> = request
            .measurements
            .iter()
            .map(|measurement| (measurement.role.clone(), measurement.quantity_units))
            .collect();
        assert_eq!(
            roles,
            vec![
                ("input".to_string(), Some(100)),
                ("cache_read".to_string(), Some(50)),
                ("output".to_string(), Some(20)),
                ("reasoning".to_string(), Some(0)),
            ],
            "cache_write must be absent entirely, and a reported zero must survive"
        );
    }

    /// Four counts are stored as sent; output is stored without reasoning
    /// (20 - 5), because BROCA's output includes it.
    #[test]
    fn maps_verbatim_reference_and_five_disjoint_token_readings_including_zero() {
        let request = map_fact(serde_json::from_value(wire_fixture()).unwrap()).unwrap();
        assert_eq!(request.producer_ref, "broca-content-hash");
        assert_eq!(request.producer_lineage, None);
        let state = test_state();
        state
            .ordered_write(|tx| {
                astrocyte_core::ingest::record_event_in_tx(
                    tx,
                    &request,
                    2000,
                    astrocyte_core::ingest::DeliveryPath::Pushed,
                )
                .unwrap();
                Ok(((), true))
            })
            .unwrap();
        let readings = state.with_conn(|conn| {
            let mut stmt = conn.prepare("SELECT role,unit,quantity_units,quantity_exponent FROM measurement ORDER BY role").map_err(|e| e.to_string())?;
            let rows = stmt.query_map([], |r| Ok((r.get::<_,String>(0)?,r.get::<_,String>(1)?,r.get::<_,i64>(2)?,r.get::<_,i32>(3)?))).map_err(|e|e.to_string())?;
            rows.collect::<Result<Vec<_>,_>>().map_err(|e| e.to_string())
        }).unwrap();
        assert_eq!(
            readings,
            vec![
                ("cache_read".into(), "token".into(), 50, 0),
                ("cache_write".into(), "token".into(), 0, 0),
                ("input".into(), "token".into(), 100, 0),
                ("output".into(), "token".into(), 15, 0),
                ("reasoning".into(), "token".into(), 5, 0),
            ]
        );
    }

    /// The cache-write measurements a fact with this usage produces, as
    /// (unit, source, quantity).
    fn cache_writes(usage: serde_json::Value) -> Vec<(String, String, Option<i64>)> {
        let mut wire = wire_fixture();
        wire["usage"] = usage;
        map_fact(serde_json::from_value(wire).unwrap())
            .unwrap()
            .measurements
            .into_iter()
            .filter(|measurement| measurement.role == "cache_write")
            .map(|measurement| {
                (
                    measurement.unit,
                    measurement.source,
                    measurement.quantity_units,
                )
            })
            .collect()
    }

    /// A reported lifetime split replaces the total with one measurement per
    /// lifetime, so a 1-hour write prices at the 1-hour rate. A split that
    /// can't be the total's parts keeps the total with no quantity, and a
    /// total alone is recorded as before.
    #[test]
    fn a_cache_write_lifetime_split_is_recorded_per_lifetime() {
        assert_eq!(
            cache_writes(serde_json::json!({
                "cache_write_tokens": 30, "cache_write_5m_tokens": 10, "cache_write_1h_tokens": 20
            })),
            [
                (
                    "token_cache_5m".into(),
                    "usage.cache_write_5m_tokens".into(),
                    Some(10)
                ),
                (
                    "token_cache_1h".into(),
                    "usage.cache_write_1h_tokens".into(),
                    Some(20)
                ),
            ]
        );
        let conflicted = vec![(
            "token".to_string(),
            "usage.cache_write_tokens:conflicted".to_string(),
            None,
        )];
        for usage in [
            serde_json::json!({"cache_write_tokens": 31, "cache_write_5m_tokens": 10, "cache_write_1h_tokens": 20}),
            serde_json::json!({"cache_write_tokens": 30, "cache_write_1h_tokens": 30}),
            serde_json::json!({"cache_write_5m_tokens": 10, "cache_write_1h_tokens": 20}),
        ] {
            assert_eq!(cache_writes(usage.clone()), conflicted, "{usage}");
        }
        assert_eq!(
            cache_writes(serde_json::json!({"cache_write_tokens": 30})),
            [("token".into(), "usage.cache_write_tokens".into(), Some(30))]
        );
    }

    fn fact(
        provider: &str,
        policy: Option<u32>,
        output: u64,
        reasoning: Option<u64>,
    ) -> WireSpendSegmentFact {
        let mut wire = wire_fixture();
        wire["provider"] = provider.into();
        if let Some(policy) = policy {
            wire["usage_policy_version"] = policy.into();
        }
        wire["usage"]["output_tokens"] = output.into();
        match reasoning {
            Some(reasoning) => wire["usage"]["reasoning_tokens"] = reasoning.into(),
            None => {
                wire["usage"]
                    .as_object_mut()
                    .unwrap()
                    .remove("reasoning_tokens");
            }
        }
        serde_json::from_value(wire).unwrap()
    }

    /// What this mapping produced before output and reasoning were split:
    /// every count verbatim under `usage.<field>`. Stored facts carry this
    /// shape, and measurements are never rewritten.
    fn pre_split_request(wire: WireSpendSegmentFact) -> EventRecordRequest {
        let usage = wire.usage.clone();
        let mut request = map_fact(wire).unwrap();
        request.measurements.retain(|m| m.role != "output");
        if let Some(output) = usage.output_tokens {
            request.measurements.push(MeasurementInput {
                role: "output".into(),
                unit: "token".into(),
                kind: "billed".into(),
                source: "usage.output_tokens".into(),
                quantity_units: Some(i64::try_from(output).unwrap()),
                quantity_exponent: Some(0),
            });
        }
        request
    }

    fn record(
        state: &crate::state::SharedState,
        request: &EventRecordRequest,
    ) -> astrocyte_core::ingest::RecordDisposition {
        state
            .ordered_write(|tx| {
                let outcome = astrocyte_core::ingest::record_event_in_tx(
                    tx,
                    request,
                    2000,
                    astrocyte_core::ingest::DeliveryPath::Pushed,
                )
                .unwrap();
                Ok((outcome.disposition, true))
            })
            .unwrap()
    }

    /// (role, source, quantity) read back from the store.
    fn stored(state: &crate::state::SharedState) -> Vec<(String, String, Option<i64>)> {
        state
            .with_conn(|conn| {
                let mut stmt = conn
                    .prepare("SELECT role,source,quantity_units FROM measurement ORDER BY role")
                    .map_err(|e| e.to_string())?;
                let rows = stmt
                    .query_map([], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)))
                    .map_err(|e| e.to_string())?;
                rows.collect::<Result<Vec<_>, _>>()
                    .map_err(|e| e.to_string())
            })
            .unwrap()
    }

    fn stored_output_and_reasoning(
        wire: WireSpendSegmentFact,
    ) -> Vec<(String, String, Option<i64>)> {
        let state = test_state();
        record(&state, &map_fact(wire).unwrap());
        stored(&state)
            .into_iter()
            .filter(|(role, _, _)| role == "output" || role == "reasoning")
            .collect()
    }

    fn row(role: &str, source: &str, quantity: Option<i64>) -> (String, String, Option<i64>) {
        (role.into(), source.into(), quantity)
    }

    #[test]
    fn output_is_stored_without_the_reasoning_it_contains() {
        assert_eq!(
            stored_output_and_reasoning(fact("google", None, 100, Some(30))),
            vec![
                row("output", "usage.output_tokens-reasoning_tokens", Some(70)),
                row("reasoning", "usage.reasoning_tokens", Some(30)),
            ]
        );
    }

    /// The first xAI facts report output WITHOUT reasoning, so they are stored
    /// as sent; a stamped xAI fact follows the subset rule like every other
    /// provider. Both cases are asserted so the exception cannot silently
    /// widen to every xAI fact.
    #[test]
    fn pre_fix_xai_output_is_stored_as_sent_and_stamped_xai_is_split() {
        assert_eq!(
            stored_output_and_reasoning(fact("xai", None, 100, Some(30))),
            vec![
                row("output", "usage.output_tokens", Some(100)),
                row("reasoning", "usage.reasoning_tokens", Some(30)),
            ]
        );
        // A lopsided pre-fix fact is ordinary for the sibling convention,
        // not a conflict.
        assert_eq!(
            stored_output_and_reasoning(fact("xai", None, 20, Some(50)))[0],
            row("output", "usage.output_tokens", Some(20))
        );
        assert_eq!(
            stored_output_and_reasoning(fact("xai", Some(2), 100, Some(30)))[0],
            row("output", "usage.output_tokens-reasoning_tokens", Some(70))
        );
    }

    /// BROCA dropped the stamp in October 2026. Without one, the time decides.
    #[test]
    fn an_unstamped_xai_fact_is_split_when_it_occurred_after_the_change() {
        const FIRST_CORRECTED_MS: u64 = 1_786_637_876_050;
        for (occurred_at_ms, source, output) in [
            (Some(FIRST_CORRECTED_MS - 1), "usage.output_tokens", 100),
            (
                Some(FIRST_CORRECTED_MS),
                "usage.output_tokens-reasoning_tokens",
                70,
            ),
            (None, "usage.output_tokens", 100),
        ] {
            let mut wire = fact("xai", None, 100, Some(30));
            wire.occurred_at_ms = occurred_at_ms;
            // The total of a run whose calls are recorded one by one follows
            // the same rule, or the two would seem to differ.
            let total = map_marked_segment(wire.clone()).unwrap().measurements;
            assert_eq!(map_fact(wire.clone()).unwrap().measurements, total);
            assert_eq!(
                stored_output_and_reasoning(wire)[0],
                row("output", source, Some(output)),
                "{occurred_at_ms:?}"
            );
        }
    }

    /// An unreported reasoning count is a floor, not a measurement, so output
    /// is the full billed output and no reasoning row exists to double it.
    #[test]
    fn absent_reasoning_keeps_the_full_output() {
        assert_eq!(
            stored_output_and_reasoning(fact("anthropic", None, 100, None)),
            vec![row("output", "usage.output_tokens", Some(100))]
        );
    }

    struct OneRateCatalog;

    impl astrocyte_core::catalog_client::CatalogConnection for OneRateCatalog {
        fn catalog_status(
            &self,
            _: fusiform_protocol::StatusRequest,
        ) -> Result<
            fusiform_protocol::StatusResponse,
            astrocyte_core::catalog_client::CatalogCallError,
        > {
            Ok(
                serde_json::from_value(serde_json::json!({"source": "fake", "catalog_version": 0,
                "model_count": 0, "era_count": 0, "recent_polls": []}))
                .unwrap(),
            )
        }

        fn catalog_get(
            &self,
            request: fusiform_protocol::CatalogGetRequest,
        ) -> Result<
            fusiform_protocol::CatalogGetResponse,
            astrocyte_core::catalog_client::CatalogCallError,
        > {
            if request.at_ms == Some(0) {
                return Err(astrocyte_core::catalog_client::CatalogCallError {
                    code: "no_coverage".into(),
                    message: "no record at 0: fusiform's history begins at 1".into(),
                });
            }
            let rate = serde_json::json!({"state":"priced","units":3_000,"exponent":9,"currency":"USD","unit_provenance":{"kind":"stated"}});
            Ok(serde_json::from_value(serde_json::json!({
                "source": "test-catalog",
                "resolved_at_ms": request.at_ms,
                "catalog_version": 1,
                "models": {"anthropic/claude": {
                    "rate.input": rate, "rate.cache_read": rate,
                    "rate.cache_write": rate, "rate.output": rate,
                    "rate.reasoning": rate
                }},
                "withheld": [], "uncertain": [], "overridden": []
            }))
            .unwrap())
        }
    }

    /// The same pricing path a BROCA session fact takes, against a catalog
    /// that knows only the batch model: the provider's own rate for input,
    /// and a provider-stated zero for output.
    struct SystemOneCatalog;

    impl astrocyte_core::catalog_client::CatalogConnection for SystemOneCatalog {
        fn catalog_status(
            &self,
            request: fusiform_protocol::StatusRequest,
        ) -> Result<
            fusiform_protocol::StatusResponse,
            astrocyte_core::catalog_client::CatalogCallError,
        > {
            OneRateCatalog.catalog_status(request)
        }

        fn catalog_get(
            &self,
            request: fusiform_protocol::CatalogGetRequest,
        ) -> Result<
            fusiform_protocol::CatalogGetResponse,
            astrocyte_core::catalog_client::CatalogCallError,
        > {
            if request.at_ms == Some(0) {
                return OneRateCatalog.catalog_get(request);
            }
            let key = format!(
                "{}/{}",
                request.provider_id.as_deref().unwrap_or_default(),
                request.model_id.as_deref().unwrap_or_default()
            );
            // $3 per million input tokens (3e9 nanodollars per million), so
            // the fixture's 100 input tokens cost 300,000 nanodollars.
            let models = if key == "typesafe/jev-1.13.0" {
                serde_json::json!({ key: {
                    "rate.input": {"state":"priced","units":3_000_000_000_u64,"exponent":9,
                        "currency":"USD","unit_provenance":{"kind":"stated"}},
                    "rate.output": {"state":"stated_zero"}
                }})
            } else {
                serde_json::json!({})
            };
            Ok(serde_json::from_value(serde_json::json!({
                "source": "test-catalog",
                "resolved_at_ms": request.at_ms,
                "catalog_version": 1,
                "models": models,
                "withheld": [], "uncertain": [], "overridden": []
            }))
            .unwrap())
        }
    }

    /// A batch fact's input prices through the normal pricing pass. The
    /// provider charges for input and states output as zero, so the output it
    /// reports is charged zero.
    #[test]
    fn a_system_one_fact_prices_input_and_charges_a_stated_zero_output_zero() {
        use astrocyte_core::pricing;
        let mut wire = system_one_fixture();
        wire["usage"]["output_tokens"] = 20.into();
        let request = map_system_one_fact(serde_json::from_value(wire).unwrap()).unwrap();
        let state = test_state();
        assert_eq!(
            record(&state, &request),
            astrocyte_core::ingest::RecordDisposition::Recorded
        );
        let event_id = astrocyte_core::fact::event_id(
            &request.producer,
            request.producer_lineage.as_deref(),
            &request.producer_ref,
        )
        .unwrap();
        let catalog = astrocyte_core::catalog_client::CatalogClient::connect(std::sync::Arc::new(
            SystemOneCatalog,
        ))
        .unwrap();
        state
            .ordered_write(|tx| {
                let plan = pricing::read_reprice_in_tx(tx, &event_id).unwrap();
                let resolved = pricing::resolve_reprice(&plan, &catalog).unwrap();
                pricing::commit_reprice_in_tx(
                    tx,
                    &plan,
                    &resolved,
                    3000,
                    pricing::PricingOrigin::PricingPass,
                )
                .unwrap();
                Ok(((), true))
            })
            .unwrap();
        type Charge = (String, String, Option<String>, Option<String>, Option<i64>);
        let charges: Vec<Charge> = state
            .with_conn(|conn| {
                let mut stmt = conn
                    .prepare(
                        "SELECT role,outcome,unpriced_reason,currency,charge_nanos
                         FROM priced_charge ORDER BY role",
                    )
                    .map_err(|e| e.to_string())?;
                let rows = stmt
                    .query_map([], |r| {
                        Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?, r.get(4)?))
                    })
                    .map_err(|e| e.to_string())?;
                rows.collect::<Result<Vec<_>, _>>()
                    .map_err(|e| e.to_string())
            })
            .unwrap();
        assert_eq!(
            charges,
            vec![
                (
                    "input".into(),
                    "priced".into(),
                    None,
                    Some("USD".into()),
                    Some(300_000)
                ),
                (
                    "output".into(),
                    "priced".into(),
                    None,
                    Some("USD".into()),
                    Some(0)
                ),
            ]
        );
    }

    /// Reasoning above output contradicts BROCA's subset rule. The event still
    /// lands with output stored without a quantity, and pricing refuses that
    /// role while pricing reasoning.
    #[test]
    fn reasoning_above_output_is_conflicted_lands_and_is_never_priced() {
        use astrocyte_core::pricing;
        let request = map_fact(fact("anthropic", None, 10, Some(30))).unwrap();
        let state = test_state();
        assert_eq!(
            record(&state, &request),
            astrocyte_core::ingest::RecordDisposition::Recorded
        );
        assert_eq!(
            stored(&state)
                .into_iter()
                .filter(|(role, _, _)| role == "output")
                .collect::<Vec<_>>(),
            vec![row(
                "output",
                "usage.output_tokens-reasoning_tokens:conflicted",
                None
            )]
        );
        let event_id = astrocyte_core::fact::event_id(
            &request.producer,
            request.producer_lineage.as_deref(),
            &request.producer_ref,
        )
        .unwrap();
        let catalog = astrocyte_core::catalog_client::CatalogClient::connect(std::sync::Arc::new(
            OneRateCatalog,
        ))
        .unwrap();
        state
            .ordered_write(|tx| {
                let plan = pricing::read_reprice_in_tx(tx, &event_id).unwrap();
                let resolved = pricing::resolve_reprice(&plan, &catalog).unwrap();
                pricing::commit_reprice_in_tx(
                    tx,
                    &plan,
                    &resolved,
                    3000,
                    pricing::PricingOrigin::PricingPass,
                )
                .unwrap();
                Ok(((), true))
            })
            .unwrap();
        let charges: Vec<(String, String, Option<String>)> = state
            .with_conn(|conn| {
                let mut stmt = conn
                    .prepare(
                        "SELECT role,outcome,unpriced_reason FROM priced_charge
                         WHERE role IN ('output','reasoning') ORDER BY role",
                    )
                    .map_err(|e| e.to_string())?;
                let rows = stmt
                    .query_map([], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)))
                    .map_err(|e| e.to_string())?;
                rows.collect::<Result<Vec<_>, _>>()
                    .map_err(|e| e.to_string())
            })
            .unwrap();
        assert_eq!(
            charges,
            vec![
                (
                    "output".into(),
                    "unpriced".into(),
                    Some("missing_quantity".into())
                ),
                ("reasoning".into(), "priced".into(), None),
            ]
        );
    }

    /// BROCA re-sends its whole export after an export-identity change. A
    /// fact stored before output and reasoning were split must come back as
    /// an exact redelivery in every shape, not as a quarantined contradiction,
    /// and its stored rows stay as first written.
    #[test]
    fn a_resend_of_a_pre_split_fact_is_an_exact_redelivery_in_every_shape() {
        let shapes = [
            ("subtracted", fact("google", None, 100, Some(30))),
            ("reasoning zero", fact("openai", None, 100, Some(0))),
            ("pre-fix xai", fact("xai", None, 100, Some(30))),
            ("reasoning absent", fact("anthropic", None, 100, None)),
            ("conflicted", fact("xai", Some(2), 10, Some(30))),
        ];
        for (shape, wire) in shapes {
            let state = test_state();
            record(&state, &pre_split_request(wire.clone()));
            let before = stored(&state);
            assert_eq!(
                record(&state, &map_fact(wire).unwrap()),
                astrocyte_core::ingest::RecordDisposition::ExactRedelivery,
                "{shape}"
            );
            assert_eq!(stored(&state), before, "{shape}");
            let rejected: i64 = state
                .with_conn(|conn| {
                    conn.query_row("SELECT COUNT(*) FROM rejected_delivery", [], |r| r.get(0))
                        .map_err(|e| e.to_string())
                })
                .unwrap();
            assert_eq!(rejected, 0, "{shape}");
        }
    }

    /// The equivalence is exact: a re-send whose output genuinely differs
    /// from the stored one is still a contradiction.
    #[test]
    fn a_resend_with_a_different_output_still_quarantines() {
        let state = test_state();
        record(
            &state,
            &pre_split_request(fact("google", None, 100, Some(30))),
        );
        assert_eq!(
            record(
                &state,
                &map_fact(fact("google", None, 120, Some(30))).unwrap()
            ),
            astrocyte_core::ingest::RecordDisposition::QuarantinedRedelivery
        );
    }

    #[test]
    fn auth_selection_survives_wire_to_store_round_trip() {
        let request = map_fact(serde_json::from_value(wire_fixture()).unwrap()).unwrap();
        assert_eq!(
            request.auth_selection.as_deref(),
            Some("apikey:openai:astro")
        );
        let state = test_state();
        state
            .ordered_write(|tx| {
                astrocyte_core::ingest::record_event_in_tx(
                    tx,
                    &request,
                    2000,
                    astrocyte_core::ingest::DeliveryPath::Pushed,
                )
                .unwrap();
                Ok(((), true))
            })
            .unwrap();
        // Read the value back FROM THE STORE, not from the request.
        let event_id = astrocyte_core::fact::event_id(
            &request.producer,
            request.producer_lineage.as_deref(),
            &request.producer_ref,
        )
        .unwrap();
        let stored: Option<String> = state
            .with_conn(|conn| {
                conn.query_row(
                    "SELECT auth_selection FROM usage_event WHERE event_id=?1",
                    [&event_id],
                    |row| row.get(0),
                )
                .map_err(|e| e.to_string())
            })
            .unwrap();
        assert_eq!(stored.as_deref(), Some("apikey:openai:astro"));
    }

    /// Records the mapped fact and reads `work_class` back FROM THE STORE, so a
    /// value lost anywhere between the wire and the column shows up here.
    fn stored_work_class(fixture: serde_json::Value) -> Option<String> {
        let request = map_fact(serde_json::from_value(fixture).unwrap()).unwrap();
        let state = test_state();
        state
            .ordered_write(|tx| {
                astrocyte_core::ingest::record_event_in_tx(
                    tx,
                    &request,
                    2000,
                    astrocyte_core::ingest::DeliveryPath::Pushed,
                )
                .unwrap();
                Ok(((), true))
            })
            .unwrap();
        let event_id = astrocyte_core::fact::event_id(
            &request.producer,
            request.producer_lineage.as_deref(),
            &request.producer_ref,
        )
        .unwrap();
        state
            .with_conn(|conn| {
                conn.query_row(
                    "SELECT work_class FROM usage_event WHERE event_id=?1",
                    [&event_id],
                    |row| row.get(0),
                )
                .map_err(|e| e.to_string())
            })
            .unwrap()
    }

    #[test]
    fn work_class_present_is_stored_verbatim() {
        let mut fixture = wire_fixture();
        fixture["work_class"] = serde_json::json!("sidekick.explore");
        assert_eq!(
            stored_work_class(fixture).as_deref(),
            Some("sidekick.explore")
        );
    }

    #[test]
    fn work_class_absent_is_stored_as_null() {
        let fixture = wire_fixture();
        assert!(fixture.get("work_class").is_none());
        assert_eq!(stored_work_class(fixture), None);
    }

    #[test]
    fn work_class_empty_string_is_stored_as_empty_not_null() {
        let mut fixture = wire_fixture();
        fixture["work_class"] = serde_json::json!("");
        assert_eq!(stored_work_class(fixture).as_deref(), Some(""));
    }

    #[test]
    fn work_class_json_null_is_stored_as_null() {
        let mut fixture = wire_fixture();
        fixture["work_class"] = serde_json::Value::Null;
        assert_eq!(stored_work_class(fixture), None);
    }

    /// Records the mapped fact and reads both charge-basis provenance columns
    /// back FROM THE STORE.
    fn stored_charge_basis_provenance(fixture: serde_json::Value) -> (Option<i64>, Option<String>) {
        let request = map_fact(serde_json::from_value(fixture).unwrap()).unwrap();
        let state = test_state();
        state
            .ordered_write(|tx| {
                astrocyte_core::ingest::record_event_in_tx(
                    tx,
                    &request,
                    2000,
                    astrocyte_core::ingest::DeliveryPath::Pushed,
                )
                .unwrap();
                Ok(((), true))
            })
            .unwrap();
        let event_id = astrocyte_core::fact::event_id(
            &request.producer,
            request.producer_lineage.as_deref(),
            &request.producer_ref,
        )
        .unwrap();
        state
            .with_conn(|conn| {
                conn.query_row(
                    "SELECT charge_basis_mapping_version,charge_basis_overrides
                     FROM usage_event WHERE event_id=?1",
                    [&event_id],
                    |row| Ok((row.get(0)?, row.get(1)?)),
                )
                .map_err(|e| e.to_string())
            })
            .unwrap()
    }

    /// A fact written before BROCA emitted the overrides field has NO key at
    /// all (BROCA skips serializing it), and that must be stored as NULL, not
    /// as "none": only the producer can say no override applied.
    #[test]
    fn charge_basis_overrides_absent_key_is_stored_as_null() {
        let mut fixture = wire_fixture();
        fixture["charge_basis_mapping_version"] = serde_json::json!(3);
        assert!(fixture.get("charge_basis_overrides").is_none());
        assert_eq!(stored_charge_basis_provenance(fixture), (Some(3), None));
    }

    #[test]
    fn charge_basis_overrides_none_is_stored_as_none() {
        let mut fixture = wire_fixture();
        fixture["charge_basis_mapping_version"] = serde_json::json!(4);
        fixture["charge_basis_overrides"] = serde_json::json!("none");
        assert_eq!(
            stored_charge_basis_provenance(fixture),
            (Some(4), Some("none".to_string()))
        );
    }

    #[test]
    fn charge_basis_overrides_digest_is_stored_verbatim() {
        let digest = "0123456789abcdef".repeat(4);
        let mut fixture = wire_fixture();
        fixture["charge_basis_mapping_version"] = serde_json::json!(4);
        fixture["charge_basis_overrides"] = serde_json::json!(digest);
        assert_eq!(
            stored_charge_basis_provenance(fixture),
            (Some(4), Some(digest))
        );
    }

    /// A fact without a mapping version is stored with NULL rather than
    /// failing to decode, which would refuse the whole export page.
    #[test]
    fn charge_basis_mapping_version_absent_key_is_stored_as_null() {
        let fixture = wire_fixture();
        assert!(fixture.get("charge_basis_mapping_version").is_none());
        assert_eq!(stored_charge_basis_provenance(fixture), (None, None));
    }

    #[test]
    fn resolved_credential_is_optional_and_never_copied_from_auth_selection() {
        let absent = map_fact(serde_json::from_value(wire_fixture()).unwrap()).unwrap();
        assert!(absent.auth_selection.is_some());
        assert_eq!(absent.resolved_credential, None);
        for value in [
            serde_json::Value::Null,
            serde_json::json!(""),
            serde_json::json!("paying-key"),
        ] {
            let mut fixture = wire_fixture();
            fixture["resolved_credential_id"] = value.clone();
            let request = map_fact(serde_json::from_value(fixture).unwrap()).unwrap();
            assert_eq!(request.resolved_credential.as_deref(), value.as_str());
        }
    }

    #[test]
    fn auth_selection_absent_decodes_to_none() {
        let mut fixture = wire_fixture();
        fixture.as_object_mut().unwrap().remove("auth_selection");
        let request = map_fact(serde_json::from_value(fixture).unwrap()).unwrap();
        assert_eq!(request.auth_selection, None);
    }

    /// BROCA added `account_decision` (an open string naming how the account was
    /// chosen) as a top-level key beside `auth_selection`, which stays a plain
    /// string. Astrocyte doesn't store it yet, so a fact carrying it must decode
    /// to exactly the event the same fact decodes to without it. A shape change
    /// that made `auth_selection` an object, or a decoder that refused unknown
    /// keys, would fail here instead of failing every new BROCA fact in production.
    #[test]
    fn account_decision_beside_auth_selection_changes_nothing_decoded() {
        let plain = wire_fixture();
        let mut decided = plain.clone();
        decided
            .as_object_mut()
            .unwrap()
            .insert("account_decision".into(), serde_json::json!("disabled"));
        let without = map_fact(serde_json::from_value(plain).unwrap()).unwrap();
        let with = map_fact(serde_json::from_value(decided).unwrap()).unwrap();
        assert_eq!(with, without);
        assert_eq!(with.auth_selection.as_deref(), Some("apikey:openai:astro"));
    }

    /// A batch fact's usage carrying a count this decoder does not know is
    /// refused, so the row is set aside rather than stored without it.
    #[test]
    fn system_one_usage_with_an_unknown_count_is_refused() {
        let mut fixture = system_one_fixture();
        fixture["usage"] = serde_json::json!({"input_tokens": 10, "cached_input_tokens": 4});
        let error = serde_json::from_value::<WireSystemOneFact>(fixture).unwrap_err();
        assert!(error.to_string().contains("cached_input_tokens"), "{error}");
    }

    /// Session and batch facts decode without `charge_basis`, as unknown, so
    /// BROCA can stop sending its own answer once the Tracker decides it.
    #[test]
    fn segment_and_system_one_facts_decode_without_charge_basis() {
        let mut segment = wire_fixture();
        assert!(segment
            .as_object_mut()
            .unwrap()
            .remove("charge_basis")
            .is_some());
        let request = map_fact(serde_json::from_value(segment).unwrap()).unwrap();
        assert_eq!(request.charge_basis, ChargeBasis::Unknown);
        assert!(!request.measurements.is_empty());

        let mut batch = system_one_fixture();
        assert!(batch
            .as_object_mut()
            .unwrap()
            .remove("charge_basis")
            .is_some());
        let request = map_system_one_fact(serde_json::from_value(batch).unwrap()).unwrap();
        assert_eq!(request.charge_basis, ChargeBasis::Unknown);
        assert!(!request.measurements.is_empty());
    }

    /// A segment from before an account was selected carries empty usage and
    /// no credential. It is recorded as one call with no measurements, which
    /// pricing reports as unpriced, never as zero.
    #[test]
    fn segment_with_empty_usage_and_no_credential_maps_to_no_measurements() {
        let mut segment = wire_fixture();
        let object = segment.as_object_mut().unwrap();
        object.remove("auth_selection");
        object.remove("resolved_credential_id");
        object.insert("charge_basis".into(), "unknown".into());
        object.insert("usage".into(), serde_json::json!({}));
        let request = map_fact(serde_json::from_value(segment).unwrap()).unwrap();
        assert!(request.measurements.is_empty());
        assert_eq!(request.charge_basis, ChargeBasis::Unknown);
        assert_eq!(request.auth_selection, None);
    }

    #[test]
    fn pushed_event_ingest_refuses_attempted_credit_fields_and_records_nothing() {
        let state = test_state();
        let base = serde_json::json!({
            "producer": "pusher", "producer_ref": "push-credit-1",
            "provider": "openai", "model": "gpt-test",
            "auth_selection": "chatgpt:openai:example",
            "charge_basis": "subscription_included", "occurred_at_ms": 1_000,
            "measurements": [{"role":"input","unit":"token","kind":"billed","source":"usage",
                              "quantity_units":10,"quantity_exponent":0}]
        });

        for extra in [
            serde_json::json!({"plan_credit": {"paid_credits": true}}),
            serde_json::json!({"plan_credit": null}),
            serde_json::json!({"paid_credits": true}),
            serde_json::json!({"paid_credits": false}),
            serde_json::json!({"paid_credits": null}),
            serde_json::json!({"provider_paid_credits": true}),
            serde_json::json!({"provider_paid_credits": false}),
            serde_json::json!({"provider_paid_credits": null}),
        ] {
            let mut params = base.clone();
            for (key, value) in extra.as_object().unwrap() {
                params
                    .as_object_mut()
                    .unwrap()
                    .insert(key.clone(), value.clone());
            }
            let refusal = crate::ops::dispatch(&state, crate::ops::OP_EVENT_INGEST, params)
                .expect_err("credit field must be refused on spend.event.ingest");
            assert_eq!(refusal.0, "malformed", "{extra}: {refusal:?}");
            let field = extra.as_object().unwrap().keys().next().unwrap();
            assert!(refusal.1.contains(field), "{extra}: {refusal:?}");
        }

        let counts: (i64, i64, i64) = state
            .with_conn(|conn| {
                Ok((
                    conn.query_row("SELECT COUNT(*) FROM usage_event", [], |r| r.get(0))
                        .map_err(|e| e.to_string())?,
                    conn.query_row("SELECT COUNT(*) FROM redelivery_log", [], |r| r.get(0))
                        .map_err(|e| e.to_string())?,
                    conn.query_row("SELECT COUNT(*) FROM rejected_delivery", [], |r| r.get(0))
                        .map_err(|e| e.to_string())?,
                ))
            })
            .unwrap();
        assert_eq!(counts, (0, 0, 0));

        // The same push without credit fields still records verbatim as before.
        let outcome = crate::ops::dispatch(&state, crate::ops::OP_EVENT_INGEST, base).unwrap();
        assert_eq!(outcome["disposition"], "recorded");
        let stored: (String, (String, String, String), i64) = state
            .with_conn(|conn| {
                let basis = conn
                    .query_row("SELECT charge_basis FROM usage_event", [], |r| r.get(0))
                    .map_err(|e| e.to_string())?;
                let decision = conn
                    .query_row(
                        "SELECT producer_basis,decided_basis,source FROM charge_basis_decision",
                        [],
                        |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
                    )
                    .map_err(|e| e.to_string())?;
                let deferred = conn
                    .query_row("SELECT COUNT(*) FROM charge_basis_deferred", [], |r| {
                        r.get(0)
                    })
                    .map_err(|e| e.to_string())?;
                Ok((basis, decision, deferred))
            })
            .unwrap();
        assert_eq!(
            stored,
            (
                "subscription_included".into(),
                (
                    "subscription_included".into(),
                    "subscription_included".into(),
                    "producer".into()
                ),
                0
            )
        );
    }

    #[test]
    fn reader_mappings_leave_credit_evidence_absent_and_shares_decide_alone() {
        assert_eq!(
            map_fact(serde_json::from_value(wire_fixture()).unwrap())
                .unwrap()
                .plan_credit,
            None
        );
        assert_eq!(
            map_system_one_fact(serde_json::from_value(system_one_fixture()).unwrap())
                .unwrap()
                .plan_credit,
            None
        );

        // The envelope names `google` and an API-key `auth_selection`, while
        // the paying credential resolved from the vault is ChatGPT's sign-in.
        // Only the two OpenAI shares are eligible, each on its own provider.
        let wire = serde_json::json!({
            "kind": "model_attempt", "fact_id": "attempt-credit-1", "run_id": "run-1",
            "session": {"harness": "broca", "session": "session-1"},
            "step_id": 1, "attempt": 0, "outcome": "complete",
            "provider": "google", "model": "envelope-model",
            "usage_by_model": [
                {"provider": "openai", "model": "gpt-a", "segment_fact_id": "seg-a",
                 "usage": {"input_tokens": 10}},
                {"provider": "anthropic", "model": "claude-b", "segment_fact_id": "seg-b",
                 "usage": {"input_tokens": 20}},
                {"provider": "openai", "model": "gpt-c", "segment_fact_id": "seg-c",
                 "usage": {"input_tokens": 30}}
            ],
            "reasoning_included_in_output": true,
            "content_received": true, "response_bytes": 64,
            "auth_selection": "apikey:openai:route",
            "resolved_credential_id": "chatgpt:openai:example",
            "charge_basis": "subscription_included",
            "sent_at_ms": 1_000, "recorded_at_ms": 1_500
        });
        let attempt = map_attempt(serde_json::from_value(wire).unwrap()).unwrap();
        let mark = PlanCredit::new(true, Some(false));
        let mut providers = Vec::new();
        let kept: Vec<Option<PlanCredit>> = attempt
            .calls
            .iter()
            .map(|call| {
                assert_eq!(call.event.plan_credit, None);
                providers.push(call.event.provider.clone());
                let mut event = call.event.clone();
                plan_credit::attach(&mut event, StatedSignIn::default(), mark);
                event.plan_credit
            })
            .collect();
        assert_eq!(
            providers,
            [
                Some("openai".into()),
                Some("anthropic".into()),
                Some("openai".into())
            ]
        );
        assert_eq!(kept, vec![mark, None, mark]);

        // A plugin selection's own value drops the mark even when the store
        // holds vault answers, and recording is unchanged from an unmarked call.
        let state = test_state();
        let measured = state
            .ordered_write(|tx| {
                tx.execute(
                    "INSERT INTO vault_charge_basis_cache(credential_id,charge_basis,charge_basis_source)
                     VALUES('chatgpt:openai:example','metered_api','method')",
                    [],
                )
                .map_err(|e| e.to_string())?;
                let mut plugin_request = map_fact(serde_json::from_value(wire_fixture()).unwrap())?;
                plugin_request.provider = Some("openai".into());
                plugin_request.auth_selection = Some("cred-1".into());
                plugin_request.resolved_credential = None;
                plugin_request.charge_basis = ChargeBasis::SubscriptionIncluded;
                let expected_measurements =
                    i64::try_from(plugin_request.measurements.len()).map_err(|e| e.to_string())?;
                plan_credit::attach(&mut plugin_request, StatedSignIn::default(), mark);
                assert_eq!(plugin_request.plan_credit, None);
                let outcome = astrocyte_core::ingest::record_event_in_tx(
                    tx,
                    &plugin_request,
                    2_000,
                    astrocyte_core::ingest::DeliveryPath::Read,
                )
                .map_err(|e| format!("{e:?}"))?;
                assert_eq!(
                    outcome.disposition,
                    astrocyte_core::ingest::RecordDisposition::Recorded
                );
                Ok((expected_measurements, true))
            })
            .unwrap();
        let stored: (String, i64, i64, i64, i64) = state
            .with_conn(|conn| {
                Ok((
                    conn.query_row("SELECT charge_basis FROM usage_event", [], |r| r.get(0))
                        .map_err(|e| e.to_string())?,
                    conn.query_row("SELECT COUNT(*) FROM measurement", [], |r| r.get(0))
                        .map_err(|e| e.to_string())?,
                    conn.query_row("SELECT COUNT(*) FROM charge_basis_decision", [], |r| {
                        r.get(0)
                    })
                    .map_err(|e| e.to_string())?,
                    conn.query_row("SELECT COUNT(*) FROM charge_basis_deferred", [], |r| {
                        r.get(0)
                    })
                    .map_err(|e| e.to_string())?,
                    conn.query_row("SELECT COUNT(*) FROM rejected_delivery", [], |r| r.get(0))
                        .map_err(|e| e.to_string())?,
                ))
            })
            .unwrap();
        assert_eq!(stored, ("subscription_included".into(), measured, 0, 0, 0));
    }
}
