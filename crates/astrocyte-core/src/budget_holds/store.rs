//! Durable grants and link facts. Reservations are never persisted.

use std::collections::BTreeMap;

use rusqlite::{params, Connection, Transaction};

use super::{
    checked_add, Hold, HoldIndex, HoldOwner, Increment, MatchedByRequest, MatchedSpend,
    PredecessorSummary, RequestTerms,
};
use crate::allowance::{BilledFraction, Billing};
use crate::budget_periods::BudgetPeriods;
use crate::report::reported_quantity_sql;
use serde::{de::DeserializeOwned, Serialize};

mod mirror;
mod proof;
pub use mirror::{
    append_event, load_cards, load_events, newest_event_cursor, page_events, page_newest_events,
    save_card, BudgetCard, CardBalance, CardContext, CardFilingRequest, CardFormat,
    CardWaitWording, LimitEvent, LimitKey, RunQuestion,
};
pub use proof::{CardParticipant, CardProof, CardTarget, FirstUse, ParticipantJoin, RunMark};

fn encode<T: Serialize>(value: Option<&T>) -> rusqlite::Result<Option<String>> {
    value
        .map(serde_json::to_string)
        .transpose()
        .map_err(|error| rusqlite::Error::ToSqlConversionFailure(Box::new(error)))
}

fn decode<T: DeserializeOwned>(
    row: &rusqlite::Row<'_>,
    index: usize,
) -> rusqlite::Result<Option<T>> {
    row.get::<_, Option<String>>(index)?
        .as_deref()
        .map(serde_json::from_str)
        .transpose()
        .map_err(|error| {
            rusqlite::Error::FromSqlConversionFailure(
                index,
                rusqlite::types::Type::Text,
                Box::new(error),
            )
        })
}

/// A batch keeps only the last snapshot of each hold. A released hold can
/// still be queued when another hold takes one of its step IDs. The grant
/// decides which hold owns that step, not the order of the saves.
#[derive(Default)]
pub struct GrantChanges {
    requests: BTreeMap<String, String>,
}

impl GrantChanges {
    pub fn note(&mut self, hold: &Hold, request: &str) {
        self.requests
            .insert(request.into(), hold.request_id.clone());
    }

    pub fn save(
        &self,
        tx: &Transaction<'_>,
        holds: &BTreeMap<String, Hold>,
    ) -> rusqlite::Result<()> {
        for (request, owner) in &self.requests {
            // A former placement ID can itself become a step on another hold.
            if request != owner {
                crate::store::execute_cached(
                    tx,
                    "DELETE FROM budget_hold WHERE request_id=?1",
                    [request],
                )?;
            }
        }
        for (request, hold) in holds {
            if self
                .requests
                .get(request)
                .is_none_or(|owner| owner == request)
            {
                save_owned(tx, hold, self)?;
            }
        }
        Ok(())
    }
}

/// Save one hold and its grants in the caller's write transaction.
pub fn save_hold(tx: &Transaction<'_>, hold: &Hold) -> rusqlite::Result<()> {
    save_owned(tx, hold, &GrantChanges::default())
}

fn save_owned(tx: &Transaction<'_>, hold: &Hold, changes: &GrantChanges) -> rusqlite::Result<()> {
    // An earlier hold of this request was given back unspent, or had expired when the
    // request was asked again. Its grants go with it, so that a restart doesn't add
    // them to this one's.
    tx.execute(
        "DELETE FROM budget_hold WHERE request_id=?1 AND incarnation<?2",
        params![hold.request_id, hold.incarnation],
    )?;
    // The attempted placement already superseded its previous row, even if a
    // later placement has since taken the ID it wanted to save.
    let superseded: bool = tx.query_row(
        "SELECT EXISTS(SELECT 1 FROM budget_hold WHERE request_id=?1 AND incarnation>?3)
             OR EXISTS(SELECT 1 FROM budget_hold WHERE hold_id=?2 AND request_id<>?1 AND incarnation>=?3)",
        params![hold.request_id, hold.hold_id, hold.incarnation],
        |row| row.get(0),
    )?;
    if superseded {
        return Ok(());
    }
    displace_hold(tx, &hold.hold_id, hold.incarnation)?;
    tx.execute(
        "INSERT INTO budget_hold(request_id,hold_id,agent_id,project_id,credential_id,
              placed_at_ms,last_granted_at_ms,released_at_ms,allowance_epoch,lapsed_nanos,
              incarnation,predecessor_summary) VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,?12)
         ON CONFLICT(request_id) DO UPDATE SET last_granted_at_ms=excluded.last_granted_at_ms,
              released_at_ms=excluded.released_at_ms, credential_id=excluded.credential_id,
              allowance_epoch=excluded.allowance_epoch, lapsed_nanos=excluded.lapsed_nanos,
              predecessor_summary=excluded.predecessor_summary",
        params![
            hold.request_id,
            hold.hold_id,
            hold.owner.agent_id,
            hold.owner.project_id,
            hold.latest_credential_id,
            hold.placed_at_ms,
            hold.last_granted_at_ms,
            hold.released_at_ms,
            hold.allowance_epoch,
            hold.lapsed_nanos,
            hold.incarnation,
            encode((!hold.predecessor_summary.is_empty()).then_some(&hold.predecessor_summary))?,
        ],
    )?;
    // A re-granted step can change holds even when its grant time and credential are unchanged.
    let mut statement = tx.prepare_cached(
        "INSERT INTO budget_increment(request_id,hold_request_id,estimated_nanos,credential_id,granted_at_ms,request_terms,allowance_grant)
         VALUES (?1,?2,?3,?4,?5,?6,?7) ON CONFLICT(request_id) DO UPDATE SET
              hold_request_id=excluded.hold_request_id,
              estimated_nanos=excluded.estimated_nanos,credential_id=excluded.credential_id,
              granted_at_ms=excluded.granted_at_ms,request_terms=excluded.request_terms,
              allowance_grant=excluded.allowance_grant
         WHERE hold_request_id<>excluded.hold_request_id
            OR credential_id IS NOT excluded.credential_id
            OR granted_at_ms<>excluded.granted_at_ms",
    )?;
    for increment in hold.increments.values() {
        if changes
            .requests
            .get(&increment.request_id)
            .is_some_and(|owner| owner != &hold.request_id)
        {
            continue;
        }
        statement.execute(params![
            increment.request_id,
            hold.request_id,
            increment.estimated_nanos,
            increment.credential_id,
            increment.granted_at_ms,
            encode(hold.terms(&increment.request_id))?,
            encode(hold.allowance_grants.get(&increment.request_id))?,
        ])?;
    }
    Ok(())
}

/// Remove older rows for this hold ID, even if the placement that took it was
/// itself replaced or pruned before the batch was saved.
pub fn displace_hold(
    tx: &Transaction<'_>,
    hold_id: &str,
    incarnation: i64,
) -> rusqlite::Result<()> {
    crate::store::execute_cached(
        tx,
        "DELETE FROM budget_hold WHERE hold_id=?1 AND incarnation<?2",
        params![hold_id, incarnation],
    )?;
    Ok(())
}

/// Reload the index in a read transaction that keeps holds and grants on one snapshot.
pub fn load_holds(tx: &Connection) -> rusqlite::Result<HoldIndex> {
    let mut index = HoldIndex::default();
    let mut holds = tx.prepare(
        "SELECT request_id,hold_id,agent_id,project_id,credential_id,placed_at_ms,
                 last_granted_at_ms,released_at_ms,allowance_epoch,lapsed_nanos,
                 incarnation,predecessor_summary FROM budget_hold",
    )?;
    let mut rows = holds.query([])?;
    while let Some(row) = rows.next()? {
        let hold = Hold {
            request_id: row.get(0)?,
            hold_id: row.get(1)?,
            incarnation: row.get(10)?,
            predecessor_summary: PredecessorSummary::read(
                row.get::<_, Option<String>>(11)?.as_deref(),
            ),
            owner: HoldOwner {
                agent_id: row.get(2)?,
                project_id: row.get(3)?,
                credential_id: None,
            },
            latest_credential_id: row.get(4)?,
            placed_at_ms: row.get(5)?,
            last_granted_at_ms: row.get(6)?,
            released_at_ms: row.get(7)?,
            increments: Default::default(),
            request_terms: Default::default(),
            allowance_grants: Default::default(),
            allowance_epoch: row.get(8)?,
            lapsed_nanos: row.get(9)?,
        };
        index.observe_incarnation(hold.incarnation);
        index
            .by_hold_id
            .insert(hold.hold_id.clone(), hold.request_id.clone());
        index.holds.insert(hold.request_id.clone(), hold);
    }
    let mut increments = tx.prepare(
        "SELECT request_id,hold_request_id,estimated_nanos,credential_id,granted_at_ms,request_terms,allowance_grant FROM budget_increment",
    )?;
    let mut rows = increments.query([])?;
    while let Some(row) = rows.next()? {
        let request_id: String = row.get(1)?;
        let increment = Increment {
            request_id: row.get(0)?,
            estimated_nanos: row.get(2)?,
            credential_id: row.get(3)?,
            granted_at_ms: row.get(4)?,
        };
        let hold = index
            .holds
            .get_mut(&request_id)
            .ok_or(rusqlite::Error::QueryReturnedNoRows)?;
        // The placement grant keeps its original sign-in. The hold row keeps the
        // last explicitly named sign-in so links can use it even after a restart.
        if increment.request_id == request_id {
            hold.owner
                .credential_id
                .clone_from(&increment.credential_id);
        }
        index
            .by_increment
            .insert(increment.request_id.clone(), request_id);
        if let Some(terms) = decode(row, 5)? {
            hold.request_terms
                .insert(increment.request_id.clone(), terms);
        }
        if let Some(grant) = decode(row, 6)? {
            hold.allowance_grants
                .insert(increment.request_id.clone(), grant);
        }
        hold.increments
            .insert(increment.request_id.clone(), increment);
    }
    let linked_incarnation = tx.query_row(
        "SELECT max(incarnation) FROM budget_event_link",
        [],
        |row| row.get::<_, Option<i64>>(0),
    )?;
    if let Some(incarnation) = linked_incarnation {
        index.observe_incarnation(incarnation);
    }
    Ok(index)
}

/// A link survives a lost hold row; its owner fields must not depend on reloading the hold.
/// A link can commit while the hold that supplied its owner is only in memory.
/// The newest linked incarnation is sufficient evidence, regardless of charge basis.
pub fn linked_incarnations(tx: &Connection) -> rusqlite::Result<BTreeMap<String, i64>> {
    tx.prepare(
        "SELECT request_id,max(incarnation) FROM budget_event_link
         WHERE incarnation IS NOT NULL GROUP BY request_id",
    )?
    .query_map([], |row| Ok((row.get(0)?, row.get(1)?)))?
    .collect()
}

pub fn save_link(
    tx: &Transaction<'_>,
    event_key: i64,
    request_id: &str,
    owner: &HoldOwner,
    linked_at_ms: i64,
) -> rusqlite::Result<()> {
    save_link_with_terms(tx, event_key, request_id, owner, linked_at_ms, None, None)
}

pub fn save_link_with_terms(
    tx: &Transaction<'_>,
    event_key: i64,
    request_id: &str,
    owner: &HoldOwner,
    linked_at_ms: i64,
    terms: Option<&RequestTerms>,
    incarnation: Option<i64>,
) -> rusqlite::Result<()> {
    let media_kind = terms.and_then(RequestTerms::alfonso_kind);
    let workspace_id = terms.and_then(|terms| terms.workspace_id.as_deref());
    tx.execute(
        "INSERT INTO budget_event_link(event_id,request_id,agent_id,project_id,credential_id,linked_at_ms,media_kind,workspace_id,incarnation)
         VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9)",
        params![event_key, request_id, owner.agent_id, owner.project_id, owner.credential_id, linked_at_ms, media_kind, workspace_id, incarnation],
    )?;
    Ok(())
}

pub struct MediaCharge {
    pub at_ms: i64,
    pub nanos: i128,
    pub kind: String,
    pub agent_id: Option<String>,
    pub project_id: Option<String>,
    pub workspace_id: Option<String>,
}

pub fn read_billed_media_charges(
    conn: &Connection,
    billing: Option<&Billing<'_>>,
) -> Result<Vec<MediaCharge>, String> {
    let mut statement = conn.prepare_cached(&format!(
        "SELECT COALESCE(e.occurred_at_ms,e.recorded_at_ms),c.charge_nanos,
                l.media_kind,l.agent_id,l.project_id,l.workspace_id,e.resolved_credential,e.auth_selection,e.event_key
         FROM budget_event_link l INDEXED BY budget_event_link_media
         CROSS JOIN usage_event e ON e.event_key=l.event_id
         CROSS JOIN measurement m ON m.event_key=e.event_key
         CROSS JOIN priced_charge c ON {CURRENT_HEAD}
         WHERE l.media_kind IS NOT NULL AND e.charge_basis='metered_api'
           AND {PRICEABLE_MEASUREMENT} AND c.outcome='priced' AND c.currency='USD'
           AND c.charge_basis='metered_api' AND c.charge_nanos IS NOT NULL"
    )).map_err(|error| error.to_string())?;
    let rows = statement
        .query_map([], |row| {
            Ok((
                MediaCharge {
                    at_ms: row.get(0)?,
                    nanos: i128::from(row.get::<_, i64>(1)?),
                    kind: row.get(2)?,
                    agent_id: row.get(3)?,
                    project_id: row.get(4)?,
                    workspace_id: row.get(5)?,
                },
                row.get::<_, Option<String>>(6)?,
                row.get::<_, Option<String>>(7)?,
                row.get::<_, i64>(8)?,
            ))
        })
        .map_err(|error| error.to_string())?;
    let mut charges = Vec::new();
    let mut discounted = BTreeMap::<i64, (MediaCharge, BilledFraction)>::new();
    for row in rows {
        let (charge, resolved, selected, event) = row.map_err(|error| error.to_string())?;
        if let Some((_, _, fraction)) =
            billing.and_then(|b| b.fraction(charge.at_ms, resolved.as_deref(), selected.as_deref()))
        {
            // A media window can start mid-day, so keep each call's timestamp
            // but round its billed spend only after summing the charge amounts for that call.
            let nanos = charge.nanos;
            let (total, _) = discounted
                .entry(event)
                .or_insert((MediaCharge { nanos: 0, ..charge }, fraction));
            total.nanos = checked_add(total.nanos, nanos)?;
        } else {
            charges.push(charge);
        }
    }
    for (mut charge, fraction) in discounted.into_values() {
        charge.nanos = fraction.apply(charge.nanos)?;
        charges.push(charge);
    }
    Ok(charges)
}

// Observations are never priced, so they cannot keep a metered call unresolved.
pub(crate) const PRICEABLE_MEASUREMENT: &str = "m.kind <> 'observed'";
// Model Runner puts a session on every segment and attempt, never on a batch
// item. One priced item spends part of the batch's grant, but says nothing
// about when the other items will arrive. We cannot use broca_scope_stamp.call_kind
// here: items with no agent or flow have no row in that table.
pub(crate) const SETTLES_STEP: &str = "(e.producer <> 'broca' OR e.session IS NOT NULL)";
// Both reservation matching and the status count use the same current-head test.
pub(crate) const CURRENT_HEAD: &str = "c.event_key=m.event_key AND c.role=m.role AND c.unit=m.unit
    AND NOT EXISTS (SELECT 1 FROM priced_charge next WHERE next.supersedes=c.charge_key)";

/// True when a measurement's USD amount is not known. Never NULL.
///
/// Like event totals in `report`, a declined measurement of exactly zero is worth
/// nothing at any rate, so it leaves nothing open. An absent quantity is not a
/// zero, and a measurement that no pricing pass has examined stays open whatever
/// its quantity. A charge in another currency can be above zero without usage
/// when the rate has a minimum quantity, so only a zero amount settles it.
pub(crate) fn unresolved_sql() -> String {
    format!(
        "c.charge_key IS NULL
         OR ((c.outcome='unpriced' OR c.currency IS NOT 'USD')
             AND (COALESCE(c.charge_nanos,0)<>0 OR ({}) IS NOT 0))",
        reported_quantity_sql()
    )
}

/// Count the metered calls dated in the current month that have no budget link
/// and at least one unresolved measurement. The month totals leave out what
/// these calls cost. An undated call belongs to no month and is not counted.
pub fn count_unresolved_unmatched(
    conn: &Connection,
    periods: BudgetPeriods,
) -> rusqlite::Result<i64> {
    let unresolved = unresolved_sql();
    let managed = crate::usage_origin::columns_sql(
        crate::usage_origin::Origin::CortexKit,
        "e.producer",
        "e.runner",
    );
    conn.prepare_cached(&format!(
        "SELECT COUNT(*) FROM usage_event e INDEXED BY usage_event_budget_occurred
         WHERE e.charge_basis='metered_api' AND e.occurred_at_ms>=?1 AND e.occurred_at_ms<?2
           AND {managed}
           AND NOT EXISTS (SELECT 1 FROM budget_event_link l WHERE l.event_id=e.event_key)
           AND EXISTS (
               SELECT 1 FROM measurement m LEFT JOIN priced_charge c ON {CURRENT_HEAD}
               WHERE m.event_key=e.event_key AND {PRICEABLE_MEASUREMENT} AND ({unresolved})
           )"
    ))?
    .query_row(
        [periods.month.start_ms, periods.month.resets_at_ms],
        |row| row.get(0),
    )
}

/// Recompute reservation inputs for linked calls, including any without a durable hold yet.
/// The caller reads priced totals on the same ledger snapshot.
pub fn read_matched(conn: &Connection) -> Result<MatchedByRequest, String> {
    read_billed_matched(conn, None)
}

pub fn read_billed_matched(
    conn: &Connection,
    billing: Option<&Billing<'_>>,
) -> Result<MatchedByRequest, String> {
    read_matched_window(conn, billing, None)
}

/// Recheck only the links of a run whose match key had calls before placement.
pub(crate) fn read_billed_matched_for_run(
    conn: &Connection,
    billing: Option<&Billing<'_>>,
    request: &str,
    placed_at_ms: i64,
) -> Result<Option<MatchedSpend>, String> {
    Ok(read_matched_window(conn, billing, Some((request, placed_at_ms)))?.remove(request))
}

fn read_matched_window(
    conn: &Connection,
    billing: Option<&Billing<'_>>,
    run: Option<(&str, i64)>,
) -> Result<MatchedByRequest, String> {
    let unresolved = unresolved_sql();
    let managed = crate::usage_origin::columns_sql(
        crate::usage_origin::Origin::CortexKit,
        "e.producer",
        "e.runner",
    );
    let window = if run.is_some() {
        "AND l.request_id=?1 AND COALESCE(e.occurred_at_ms,e.recorded_at_ms)>=?2"
    } else {
        ""
    };
    // Starting from links avoids a ledger-wide scan. An inner measurement join
    // skips calls without priceable measurements: they are already resolved at zero.
    let mut statement = conn.prepare_cached(&format!(
            "SELECT l.request_id,COALESCE(e.occurred_at_ms,e.recorded_at_ms),
                    CASE WHEN c.outcome='priced' AND c.currency='USD' AND c.charge_basis='metered_api'
                         THEN c.charge_nanos END,
                     ({unresolved}),e.resolved_credential,e.auth_selection,{SETTLES_STEP}
             FROM budget_event_link l
             CROSS JOIN usage_event e ON e.event_key=l.event_id
             CROSS JOIN measurement m ON m.event_key=e.event_key
             LEFT JOIN priced_charge c ON {CURRENT_HEAD}
              WHERE e.charge_basis='metered_api' AND {PRICEABLE_MEASUREMENT} AND {managed} {window}",
        )).map_err(|error| error.to_string())?;
    let (id, placed_at_ms) = run.unwrap_or_default();
    let args: [&dyn rusqlite::ToSql; 2] = [&id, &placed_at_ms];
    let args: &[&dyn rusqlite::ToSql] = if run.is_some() { &args } else { &[] };
    let rows = statement
        .query_map(args, |row| {
            Ok((
                row.get::<_, String>(0)?,
                row.get::<_, i64>(1)?,
                row.get::<_, Option<i64>>(2)?,
                row.get::<_, bool>(3)?,
                row.get::<_, Option<String>>(4)?,
                row.get::<_, Option<String>>(5)?,
                row.get::<_, bool>(6)?,
            ))
        })
        .map_err(|error| error.to_string())?;
    let mut matched = MatchedByRequest::new();
    let mut list_by_key_day = BTreeMap::<(String, &str, u32), (i128, BilledFraction)>::new();
    for row in rows {
        let (request, at, nanos, unresolved, resolved, selected, settles_step) =
            row.map_err(|error| error.to_string())?;
        let spend = matched.entry(request.clone()).or_default();
        if let Some(nanos) = nanos {
            if settles_step {
                spend.newest_priced_ms = spend.newest_priced_ms.max(Some(at));
            }
            if let Some((key, day, fraction)) =
                billing.and_then(|b| b.fraction(at, resolved.as_deref(), selected.as_deref()))
            {
                let entry = list_by_key_day
                    .entry((request, key, day))
                    .or_insert((0, fraction));
                entry.0 = checked_add(entry.0, i128::from(nanos))?;
            } else {
                spend.priced_nanos = checked_add(spend.priced_nanos, i128::from(nanos))?;
            }
        }
        if unresolved {
            spend.earliest_unresolved_ms = Some(
                spend
                    .earliest_unresolved_ms
                    .map_or(at, |earliest| earliest.min(at)),
            );
        }
    }
    for ((request, _, _), (list, fraction)) in list_by_key_day {
        let spend = matched.entry(request).or_default();
        spend.priced_nanos = checked_add(spend.priced_nanos, fraction.apply(list)?)?;
    }
    Ok(matched)
}

/// Delete holds selected by the index and age out old links, including orphan links.
pub fn prune(
    tx: &Transaction<'_>,
    request_ids: &[String],
    previous_month_start_ms: i64,
) -> rusqlite::Result<bool> {
    let mut cards = tx.prepare_cached("DELETE FROM budget_card WHERE hold_request_id=?1")?;
    let mut holds = tx.prepare_cached("DELETE FROM budget_hold WHERE request_id=?1")?;
    for request_id in request_ids {
        cards.execute([request_id])?;
        holds.execute([request_id])?;
    }
    let links = tx.execute(
        "DELETE FROM budget_event_link WHERE linked_at_ms<?1 AND media_kind IS NULL",
        [previous_month_start_ms],
    )?;
    Ok(links != 0)
}
