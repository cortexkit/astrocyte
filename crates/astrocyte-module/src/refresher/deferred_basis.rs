//! Decides the calls whose charge basis was postponed while the Model Catalog
//! could not be used, once it can be used again.

use super::*;
use astrocyte_core::{
    charge_basis::{self, DeferredCall},
    fact::ChargeBasis,
    ingest::{correct_basis_in_tx, BasisCorrectRequest},
    pricing::{PricingError, PricingRefusal},
    subscription::{self, ResolvedSubscriptionReprice, SubscriptionError, SubscriptionRepricePlan},
};

/// Time one tick may spend starting decisions. A decided metered call is
/// priced here too, so this shares a tick with the pricing pass.
pub(super) const TICK_BUDGET: Duration = Duration::from_secs(2);
const COMMIT_GROUP: usize = 100;
const REASON: &str = "decided once the Model Catalog could be used";

/// The last waiting call reached. Resuming after it keeps calls that cannot
/// be resolved yet from holding back the calls behind them.
#[derive(Debug, Default)]
pub(crate) struct DeferredWalk {
    after: i64,
}

type Correction = Box<(SubscriptionRepricePlan, ResolvedSubscriptionReprice)>;

enum Outcome {
    /// The vault has to list again before the call can be decided.
    Wait,
    /// The call needs no correction and only leaves the queue.
    Settled,
    Correct(Correction),
}

/// Decide waiting calls from the vault's answers and the catalog's rules, as
/// intake would have. A call that gets a known basis is corrected through the
/// same path as an operator's correction, which appends its charge rows. A call
/// that is still unknown stays as recorded. Returns how many calls left the
/// queue.
pub(super) fn decide_deferred(
    state: &SharedState,
    recorded_at_ms: i64,
    stop: &AtomicBool,
    walk: &mut DeferredWalk,
    budget: Duration,
) -> Result<usize, String> {
    if state.check_catalog_trust().is_some() {
        return Ok(0);
    }
    // An empty fact cache would let the producer's basis stand, so wait until
    // the facts have been read under the present trust.
    let Some((_, facts)) = state.charge_basis_cache().snapshot() else {
        return Ok(0);
    };
    let Some(catalog) = state.catalog_client() else {
        return Ok(0);
    };
    let started = std::time::Instant::now();
    let mut decided = 0;
    let mut first_error = None;
    loop {
        let calls = state.with_conn(|conn| {
            charge_basis::deferred_calls(conn, walk.after, COMMIT_GROUP)
                .map_err(|error| error.to_string())
        })?;
        let reached_end = calls.len() < COMMIT_GROUP;
        let mut resolved = Vec::with_capacity(calls.len());
        let mut last = walk.after;
        let mut interrupted = false;
        for call in calls {
            if stop.load(Ordering::Relaxed)
                || started.elapsed() >= budget
                || state.catalog_trust().waiting().is_some()
            {
                interrupted = true;
                break;
            }
            last = call.event_key;
            match resolve_call(state, &call, &facts, &catalog) {
                Ok(Outcome::Wait) => {}
                Ok(Outcome::Settled) => resolved.push((call, None)),
                Ok(Outcome::Correct(correction)) => resolved.push((call, Some(correction))),
                Err(error) => {
                    first_error.get_or_insert(format!("event {}: {error}", call.event_id));
                }
            }
        }
        // Every read above finished before this transaction starts. A call that
        // changed meanwhile fails its own savepoint and is decided again later.
        if !resolved.is_empty() {
            decided += state.ordered_write(|tx| {
                let mut committed = 0;
                for (call, correction) in &resolved {
                    match commit_call(tx, call, correction.as_deref(), recorded_at_ms)? {
                        Ok(()) => committed += 1,
                        Err(error) => {
                            first_error.get_or_insert(format!("event {}: {error}", call.event_id));
                        }
                    }
                }
                Ok((committed, committed != 0))
            })?;
        }
        walk.after = if reached_end && !interrupted { 0 } else { last };
        if reached_end || interrupted {
            break;
        }
    }
    first_error.map_or(Ok(decided), Err)
}

fn resolve_call(
    state: &SharedState,
    call: &DeferredCall,
    facts: &charge_basis::ChargeBasisFacts,
    catalog: &CatalogClient,
) -> Result<Outcome, String> {
    // An operator corrected the call while it waited, and that stands.
    if call.recorded_basis != ChargeBasis::Unknown {
        return Ok(Outcome::Settled);
    }
    let answer = call
        .credential
        .as_deref()
        .and_then(|id| state.vault_answer(id));
    let vault = answer.as_ref().and_then(|answer| answer.usable());
    // Only the vault judges some sign-ins. For those, a missing answer counts
    // only once the vault has listed in the present trust period.
    let retired = vault.is_none()
        && (answer.is_some() || !(call.catalog_judges || state.catalog_trust().vault_listed()));
    if retired && !call.catalog_judges {
        return Ok(Outcome::Wait);
    }
    let corrected_basis = state.with_conn(|conn| {
        call.decide(conn, vault, facts)
            .map_err(|error| error.to_string())
    })?;
    if retired && corrected_basis == ChargeBasis::Unknown {
        return Ok(Outcome::Wait);
    }
    if corrected_basis == ChargeBasis::Unknown {
        return Ok(Outcome::Settled);
    }
    let request = BasisCorrectRequest {
        event_id: call.event_id.clone(),
        corrected_basis,
        reason: REASON.into(),
    };
    let plan =
        match state.with_conn(|conn| Ok(subscription::read_basis_correction(conn, &request)))? {
            Ok(plan) => plan,
            // The correction path records a basis with the charge rows it appends,
            // and a call with nothing billed has none.
            Err(SubscriptionError::Pricing(PricingError::Refused(
                PricingRefusal::NoMeasurementsToPrice,
            ))) => return Ok(Outcome::Settled),
            Err(error) => return Err(describe(&error)),
        };
    let resolved = state
        .resolve_charges(&plan, Some(catalog))
        .map_err(|error| describe(&error))?;
    Ok(Outcome::Correct(Box::new((plan, resolved))))
}

/// The outer error is a failure of the group's transaction; the inner one
/// belongs to this call, whose writes are undone and which stays queued.
fn commit_call(
    tx: &Transaction<'_>,
    call: &DeferredCall,
    correction: Option<&(SubscriptionRepricePlan, ResolvedSubscriptionReprice)>,
    recorded_at_ms: i64,
) -> Result<Result<(), String>, String> {
    tx.execute_batch("SAVEPOINT deferred_basis")
        .map_err(|error| error.to_string())?;
    // The plan was read after the page this call came from. An operator who
    // corrected the call in between decided it, so there is nothing to correct.
    let undecided = tx
        .prepare_cached("SELECT charge_basis=?2 FROM usage_event WHERE event_key=?1")
        .and_then(|mut basis| {
            basis.query_row(
                rusqlite::params![call.event_key, ChargeBasis::Unknown.as_str()],
                |row| row.get::<_, bool>(0),
            )
        })
        .map_err(|error| error.to_string())?;
    let written = match correction.filter(|_| undecided) {
        Some((plan, resolved)) => correct_basis_in_tx(tx, plan, resolved, recorded_at_ms)
            .map(|_| ())
            .map_err(|error| describe(&error)),
        None => Ok(()),
    };
    let written = written.and_then(|()| {
        charge_basis::resolve_deferred_in_tx(tx, call.event_key).map_err(|error| error.to_string())
    });
    let finish = if written.is_ok() {
        "RELEASE deferred_basis"
    } else {
        "ROLLBACK TO deferred_basis; RELEASE deferred_basis"
    };
    tx.execute_batch(finish)
        .map_err(|error| error.to_string())?;
    Ok(written)
}

fn describe(error: &SubscriptionError) -> String {
    format!("{}: {}", error.code(), error.message())
}
