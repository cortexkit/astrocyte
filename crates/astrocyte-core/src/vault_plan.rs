//! Append-only observations of the plan attached to a vault record.

use fusiform_protocol::PlanPricesResponse;
use rusqlite::{params, Connection, OptionalExtension, Transaction};
use serde::Serialize;
use std::collections::{BTreeMap, BTreeSet};

use crate::sign_in_names::{call_providers, plan_providers};
use crate::subscription::{
    self, CloseSubscriptionRequest, PlanLedger, SetSubscriptionRequest, SubscriptionPeriod,
};

pub const VAULT_OPERATOR: &str = "vault";

mod aliases;
mod people;
pub(crate) use aliases::{person_alias_sql, VaultAliases};
pub use people::{note_listing_in_tx, presence_differs};
pub(crate) use people::{shared_accounts, Presence};

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize)]
pub struct Diagnostics {
    pub unknown_plans: Vec<VaultPlan>,
    pub unpriced_plans: Vec<UnpricedPlan>,
    pub hand_vault_differences: Vec<HandDifference>,
    pub chatgpt_account_mismatches: Vec<AccountMismatch>,
    pub vault_record_differences: Vec<RecordDifference>,
    pub reconciliation_refusals: Vec<ReconciliationRefusal>,
    /// Plans with a price that aren't in the ledger yet, because no call has
    /// named them.
    pub waiting_plans: Vec<WaitingPlan>,
}

/// A plan whose fee has no start yet: it starts at the plan's first call.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct WaitingPlan {
    provider: String,
    /// A call is the plan's if it names one of these sign-ins or accounts.
    sign_ins: BTreeSet<String>,
    accounts: BTreeSet<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct ReconciliationRefusal {
    pub provider: String,
    pub identity: String,
    pub ledger: &'static str,
    pub code: &'static str,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct RecordDifference {
    pub provider: Option<String>,
    pub account_id: String,
    pub records: Vec<VaultPlan>,
    pub winning_plan: Option<String>,
    pub ambiguous: bool,
}

/// Records sharing an account are ordered by their effective observation, not
/// by list order. Equal-time disagreements have no winner.
///
/// Each person of an account in `shared` has a winner of their own, because
/// each pays for a seat. A record there that names no person can't be
/// anybody's, so it wins nothing and opens no plan.
pub fn account_winners(
    plans: &[VaultPlan],
    shared: &BTreeSet<String>,
) -> (Vec<VaultPlan>, Vec<RecordDifference>) {
    type Group = (Option<String>, String, Option<String>);
    let mut groups: BTreeMap<Group, Vec<&VaultPlan>> = BTreeMap::new();
    for plan in plans {
        if let Some(account) = &plan.account_id {
            let person = if shared.contains(account) {
                let Some(person) = plan.person() else {
                    continue;
                };
                Some(person.to_owned())
            } else {
                None
            };
            groups
                .entry((plan.provider.clone(), account.clone(), person))
                .or_default()
                .push(plan);
        }
    }
    let mut winners = Vec::new();
    let mut differences = Vec::new();
    for ((provider, account_id, _), mut records) in groups {
        if records.iter().any(|record| record.source != "config") {
            records.retain(|record| record.source != "config");
        }
        records.sort_by_key(|record| (record.effective_from_ms, &record.credential_id));
        let latest = *records.last().unwrap();
        let ambiguous = records.iter().any(|record| {
            record.effective_from_ms == latest.effective_from_ms
                && record.plan_key != latest.plan_key
        });
        if records
            .iter()
            .map(|record| &record.plan_key)
            .collect::<BTreeSet<_>>()
            .len()
            > 1
        {
            differences.push(RecordDifference {
                provider,
                account_id,
                records: records.iter().map(|record| (*record).clone()).collect(),
                winning_plan: (!ambiguous).then(|| latest.plan_key.clone()).flatten(),
                ambiguous,
            });
        }
        if !ambiguous {
            winners.push(latest.clone());
        }
    }
    (winners, differences)
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct UnpricedPlan {
    pub plan_key: String,
    pub provider: String,
    pub plan_tier: String,
    pub accounts: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct HandDifference {
    pub provider: String,
    pub account_id: String,
    pub ledger_plan: String,
    pub vault_plan: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct AccountMismatch {
    pub credential_id: String,
    pub account_id: String,
    pub account_refs: Vec<String>,
}

/// Build read-only ledger actions after prices are resolved. Only vault-owned
/// plans are eligible to close; `spend.subscription.set` writes a NULL operator,
/// which identifies a hand-recorded plan.
///
/// Vault plans are reconciled on the credential ledger. Account observations
/// identify aliases, not successor plan intervals. An in-force hand plan on
/// the current account or a Vault-stated alias blocks reconciliation.
///
/// `vault_tiers` maps each credential in the vault's latest listing to the plan
/// key the vault states for it now. Config seeds are skipped, except a seed of
/// a credential with no account id whose plan key the vault currently states:
/// the vault confirmed it, but appended no history row because its tier
/// equalled the seed's. Such a plan starts at the credential's first recorded
/// call, and is only opened when the credential has no ledger plan yet.
pub fn prepare_reconciliation(
    conn: &Connection,
    plans: &[VaultPlan],
    vault_tiers: &BTreeMap<String, String>,
    prices: &PlanPricesResponse,
    now: i64,
) -> Result<Reconciliation, String> {
    let confirmed_seed = |plan: &VaultPlan| {
        plan.source == "config"
            && plan.account_id.is_none()
            && plan.plan_key.is_some()
            && vault_tiers.get(&plan.credential_id) == plan.plan_key.as_ref()
    };
    let mut diagnostics = Diagnostics::default();
    let mut changes = Vec::new();
    for plan in plans
        .iter()
        .filter(|plan| plan.source != "config" || confirmed_seed(plan))
    {
        if plan.plan_key.is_none() {
            diagnostics.unknown_plans.push(plan.clone());
            continue;
        }
        if ledger_price(plan, prices, now).is_none() {
            if let (Some(key), Some(provider), Some(tier)) =
                (&plan.plan_key, &plan.provider, &plan.plan_tier)
            {
                let identity = plan.account_id.as_ref().unwrap_or(&plan.credential_id);
                if let Some(entry) = diagnostics
                    .unpriced_plans
                    .iter_mut()
                    .find(|entry| entry.plan_key == *key)
                {
                    if !entry.accounts.contains(identity) {
                        entry.accounts.push(identity.clone());
                    }
                } else {
                    diagnostics.unpriced_plans.push(UnpricedPlan {
                        plan_key: key.clone(),
                        provider: provider.clone(),
                        plan_tier: tier.clone(),
                        accounts: vec![identity.clone()],
                    });
                }
            }
        }
    }
    let shared = accounts_with_several_plans(conn, plans).map_err(|error| error.to_string())?;
    let (winners, differences) = account_winners(plans, &shared);
    diagnostics.vault_record_differences = differences;
    for plan in plans.iter().filter(|plan| plan.source != "config") {
        close_obsolete_credential_keys(conn, plan, now, &mut changes)?;
    }
    for plan in winners
        .iter()
        .chain(plans.iter().filter(|plan| plan.account_id.is_none()))
    {
        let seed = confirmed_seed(plan);
        if plan.source == "config" && !seed {
            continue;
        }
        let Some(provider) = &plan.provider else {
            continue;
        };
        // A more recently observed record can win the tier for a shared
        // account. While the open plan's owner still lists that account, keep
        // one fee interval rather than opening another on the winning record.
        // In a shared account only this person's sign-ins can own their plan.
        let person = plan
            .account_id
            .as_ref()
            .filter(|account| shared.contains(*account))
            .and(plan.person());
        let owner = if let Some(account) = &plan.account_id {
            let mut open = subscription::open_vault_credentials(conn, provider, account)
                .map_err(|error| error.to_string())?;
            if person.is_some() {
                open.retain(|(_, owner)| owner.as_deref() == person);
            }
            <[_; 1]>::try_from(open)
                .ok()
                .map(|[(owner, _)]| owner)
                .filter(|owner| {
                    plans.iter().any(|other| {
                        other.credential_id == *owner
                            && other.provider.as_ref() == Some(provider)
                            && other.account_id.as_ref() == Some(account)
                    })
                })
        } else {
            None
        };
        let seat: Option<Vec<&str>> = person.map(|person| {
            plans
                .iter()
                .filter(|other| other.account_id == plan.account_id)
                .filter(|other| other.person() == Some(person))
                .map(|other| other.credential_id.as_str())
                .collect()
        });
        reconcile_key(
            conn,
            provider,
            owner.as_deref().unwrap_or(&plan.credential_id),
            plan,
            seat.as_deref(),
            seed,
            prices,
            now,
            &mut diagnostics,
            &mut changes,
        )?;
    }
    Ok(Reconciliation {
        diagnostics,
        changes,
    })
}

/// The accounts whose fees go by person: the vault states several people for
/// them now, or several of their running plans belong to different people.
/// Without the second case, a person's further sign-in would open one more fee
/// once the other person has left, because two running plans have no one owner.
fn accounts_with_several_plans(
    conn: &Connection,
    plans: &[VaultPlan],
) -> rusqlite::Result<BTreeSet<String>> {
    let presence = Presence::load(conn)?;
    let mut shared = shared_accounts(plans, |credential| presence.stated_now(credential));
    let named: BTreeSet<_> = plans
        .iter()
        .filter(|plan| plan.person().is_some())
        .filter_map(|plan| Some((plan.provider.as_ref()?, plan.account_id.as_ref()?)))
        .collect();
    for (provider, account) in named {
        if shared.contains(account) {
            continue;
        }
        let owners: BTreeSet<_> = subscription::open_vault_credentials(conn, provider, account)?
            .into_iter()
            .filter_map(|(_, person)| person)
            .collect();
        if owners.len() > 1 {
            shared.insert(account.clone());
        }
    }
    Ok(shared)
}

fn close_obsolete_credential_keys(
    conn: &Connection,
    plan: &VaultPlan,
    now: i64,
    changes: &mut Vec<LedgerChange>,
) -> Result<(), String> {
    // A provider change can retire a plan; an account alias change cannot.
    let mut query = conn
        .prepare_cached(
            "SELECT s.provider, (
             SELECT changed.observed_at_ms FROM vault_plan_history changed
             WHERE changed.credential_id=s.credential_ref AND changed.source<>'config'
               AND changed.effective_from_ms<=?3
               AND changed.provider<>s.provider
               AND changed.history_id > (
                   SELECT previous.history_id FROM vault_plan_history previous
                   WHERE previous.credential_id=s.credential_ref AND previous.provider=s.provider
                     AND previous.effective_from_ms<=?3
                   ORDER BY previous.history_id DESC LIMIT 1
               )
             ORDER BY changed.history_id LIMIT 1
         ) FROM credential_subscription s
         WHERE s.credential_ref=?1 AND s.effective_to_ms IS NULL AND s.operator=?4
           AND s.provider<>?2
         ORDER BY s.provider",
        )
        .map_err(|error| error.to_string())?;
    let rows = query
        .query_map(
            params![plan.credential_id, plan.provider, now, VAULT_OPERATOR],
            |row| Ok((row.get::<_, String>(0)?, row.get::<_, Option<i64>>(1)?)),
        )
        .map_err(|error| error.to_string())?;
    for row in rows {
        let (provider, boundary) = row.map_err(|error| error.to_string())?;
        if let Some(effective_to) = boundary {
            if subscription::hand_plan_for_credential(
                conn,
                &provider,
                &plan.credential_id,
                plan.account_id.as_deref(),
                now,
            )
            .map_err(|error| error.message())?
            .is_some()
            {
                continue;
            }
            changes.push(LedgerChange::Close(
                PlanLedger::Credential,
                CloseSubscriptionRequest {
                    provider,
                    account_ref: plan.credential_id.clone(),
                    effective_to,
                },
            ));
        }
    }
    Ok(())
}

/// Reconcile one ledger key against its winning vault record. `confirmed_seed`
/// marks a config seed the vault currently confirms; it may only open the
/// key's first plan. `seat` holds the sign-ins of the person whose plan this is
/// in a shared account.
#[allow(clippy::too_many_arguments)]
fn reconcile_key(
    conn: &Connection,
    provider: &str,
    key: &str,
    plan: &VaultPlan,
    seat: Option<&[&str]>,
    confirmed_seed: bool,
    prices: &PlanPricesResponse,
    now: i64,
    diagnostics: &mut Diagnostics,
    changes: &mut Vec<LedgerChange>,
) -> Result<(), String> {
    let ledger = PlanLedger::Credential;
    if let Some(hand) =
        subscription::hand_plan_for_credential(conn, provider, key, plan.account_id.as_deref(), now)
            .map_err(|error| error.message())?
    {
        if plan.plan_key.as_ref() != Some(&hand.plan_name) {
            let difference = HandDifference {
                provider: provider.into(),
                account_id: hand.account_ref,
                ledger_plan: hand.plan_name,
                vault_plan: plan.plan_key.clone(),
            };
            // One hand plan covers every seat of a shared account.
            if !diagnostics.hand_vault_differences.contains(&difference) {
                diagnostics.hand_vault_differences.push(difference);
            }
        }
        return Ok(());
    }
    let open = conn
        .query_row(
            "SELECT credential_ref,provider,plan_name,recurring_cost_minor,currency,
                    amount_exponent,period,effective_from_ms,effective_to_ms,operator
             FROM credential_subscription WHERE provider=?1 AND credential_ref=?2 AND effective_to_ms IS NULL",
            params![provider, key],
            subscription::read_subscription,
        )
        .optional()
        .map_err(|error| error.to_string())?;
    if let Some(open) = &open {
        let same_key = plan.plan_key.as_ref() == Some(&open.plan_name);
        if open.operator.as_deref() != Some(VAULT_OPERATOR) {
            if !same_key {
                diagnostics.hand_vault_differences.push(HandDifference {
                    provider: provider.to_string(),
                    account_id: key.to_string(),
                    ledger_plan: open.plan_name.clone(),
                    vault_plan: plan.plan_key.clone(),
                });
            }
            return Ok(());
        }
        if same_key {
            // A successor bounds the old interval without changing its fee.
            // A boundary at or before its start cannot bound it without erasing it.
            if let Some(price) = ledger_price(plan, prices, now)
                .filter(|price| price.boundary_at_ms > open.effective_from)
            {
                let unchanged = price.currency == open.currency
                    && price.period == open.period
                    && open.recurring_cost_nanos().ok() == Some(price.nanos);
                if !unchanged {
                    changes.push(LedgerChange::Set(
                        ledger,
                        price.set_request(
                            provider,
                            key,
                            open.plan_name.clone(),
                            price.boundary_at_ms,
                        ),
                        plan.account_id.clone(),
                    ));
                }
            }
            return Ok(());
        }
    }
    let (has_history, ended_ms): (bool, Option<i64>) = conn
        .query_row(
            "SELECT COUNT(*)>0,MAX(effective_to_ms) FROM credential_subscription
             WHERE provider=?1 AND credential_ref=?2",
            params![provider, key],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .map_err(|error| error.to_string())?;
    // A confirmed seed carries no start of its own (its effective time is the
    // seed's zero), so it can't date a successor to an existing plan.
    if confirmed_seed && has_history {
        return Ok(());
    }
    let price = ledger_price(plan, prices, now);
    // A person can state a start before that of the running plan, for example
    // after another account signed in under the same id, whose plan is older. The
    // running plan can't end before it started, so the change then counts from
    // when we first saw it. Otherwise the old fee would go on for good.
    //
    // An earlier look can have ended the old plan without opening this one,
    // because its price or its tier wasn't known yet. Then it goes on from that
    // end, or from the end of a hand-recorded plan that took over in between.
    let starts_ms = match &open {
        Some(open) if plan.effective_from_ms <= open.effective_from => plan.observed_at_ms,
        Some(_) => plan.effective_from_ms,
        None => {
            let hand_ended_ms =
                subscription::last_hand_plan_end(conn, provider, key, plan.account_id.as_deref())
                    .map_err(|error| error.to_string())?;
            [ended_ms, hand_ended_ms]
                .into_iter()
                .flatten()
                .fold(plan.effective_from_ms, i64::max)
        }
    };
    if open.is_some() {
        changes.push(LedgerChange::Close(
            ledger,
            CloseSubscriptionRequest {
                provider: provider.to_string(),
                account_ref: key.to_string(),
                effective_to: starts_ms,
            },
        ));
    }
    let Some(price) = price else {
        return Ok(());
    };
    let first_call = match seat {
        Some(sign_ins) => first_paid_call(conn, provider, sign_ins),
        None => first_account_call(conn, provider, key, plan),
    }
    .map_err(|error| error.to_string())?;
    let Some(first_call) = first_call else {
        diagnostics.waiting_plans.push(
            waiting_plan(conn, provider, key, plan, seat).map_err(|error| error.to_string())?,
        );
        return Ok(());
    };
    let from = if has_history {
        starts_ms
    } else {
        // Another sign-in of the same account can have had the plan until now.
        let taken_until = other_sign_in_ended(conn, provider, key, plan, seat)
            .map_err(|error| error.to_string())?;
        first_call.max(taken_until.unwrap_or(first_call))
    };
    changes.push(LedgerChange::Set(
        ledger,
        price.set_request(provider, key, plan.plan_key.clone().unwrap(), from),
        plan.account_id.clone(),
    ));
    Ok(())
}

/// When the last plan of another sign-in of this account ended, or of this person
/// in a shared account. Its days have their fee.
fn other_sign_in_ended(
    conn: &Connection,
    provider: &str,
    key: &str,
    plan: &VaultPlan,
    seat: Option<&[&str]>,
) -> rusqlite::Result<Option<i64>> {
    let mut ended = conn.prepare_cached(
        "SELECT p.credential_ref,MAX(p.effective_to_ms) FROM credential_subscription p
         WHERE p.provider=?1 AND p.operator=?2 AND p.credential_ref<>?3
           AND p.effective_to_ms IS NOT NULL
           AND EXISTS(SELECT 1 FROM vault_plan_history h
               WHERE h.credential_id=p.credential_ref AND h.account_id=?4 AND h.source<>'config')
         GROUP BY p.credential_ref",
    )?;
    let rows = ended.query_map(
        params![provider, VAULT_OPERATOR, key, plan.account_id],
        |row| Ok((row.get::<_, String>(0)?, row.get::<_, i64>(1)?)),
    )?;
    let mut last = None;
    for row in rows {
        let (sign_in, end) = row?;
        if seat.is_none_or(|sign_ins| sign_ins.contains(&sign_in.as_str())) {
            last = last.max(Some(end));
        }
    }
    Ok(last)
}

/// What a call must name to be the first one of a plan: the same as in
/// [`first_paid_call`] for a seat of a shared account, and otherwise as in
/// [`first_account_call`].
fn waiting_plan(
    conn: &Connection,
    provider: &str,
    key: &str,
    plan: &VaultPlan,
    seat: Option<&[&str]>,
) -> rusqlite::Result<WaitingPlan> {
    let (sign_ins, accounts) = if let Some(sign_ins) = seat {
        let sign_ins = sign_ins.iter().map(|&sign_in| sign_in.to_string());
        (sign_ins.collect(), BTreeSet::new())
    } else {
        let mut accounts: BTreeSet<String> = conn
            .prepare_cached(
                "SELECT DISTINCT account_id FROM vault_plan_history
                 WHERE (provider=?1 OR provider IS NULL) AND credential_id=?2
                   AND source<>'config' AND account_id IS NOT NULL",
            )?
            .query_map(params![provider, key], |row| row.get(0))?
            .collect::<rusqlite::Result<_>>()?;
        accounts.extend(plan.account_id.clone());
        (BTreeSet::from([key.to_string()]), accounts)
    };
    Ok(WaitingPlan {
        provider: provider.to_string(),
        sign_ins,
        accounts,
    })
}

/// The newest call's place in the ledger, or 0 without one.
pub fn newest_call(conn: &Connection) -> rusqlite::Result<i64> {
    conn.query_row(
        "SELECT COALESCE(MAX(event_key),0) FROM usage_event",
        [],
        |row| row.get(0),
    )
}

/// Whether a call recorded after the place `seen` names one of the waiting plans.
/// Reads each new call once: `seen` moves on to the last one read.
pub fn first_call_arrived(
    conn: &Connection,
    waiting: &[WaitingPlan],
    seen: &mut i64,
) -> rusqlite::Result<bool> {
    let mut statement = conn.prepare_cached(
        "SELECT event_key,provider,COALESCE(resolved_credential,auth_selection),account_ref
         FROM usage_event WHERE event_key>?1 ORDER BY event_key",
    )?;
    let mut calls = statement.query([*seen])?;
    while let Some(call) = calls.next()? {
        let provider = call.get_ref(1)?.as_str_or_null()?;
        let sign_in = call.get_ref(2)?.as_str_or_null()?;
        let account = call.get_ref(3)?.as_str_or_null()?;
        *seen = call.get(0)?;
        if waiting.iter().any(|plan| {
            provider.is_some_and(|name| plan_providers(name).any(|name| name == plan.provider))
                && (sign_in.is_some_and(|name| plan.sign_ins.contains(name))
                    || account.is_some_and(|name| plan.accounts.contains(name)))
        }) {
            return Ok(true);
        }
    }
    Ok(false)
}

/// The first call that names the plan's sign-in or its account.
fn first_account_call(
    conn: &Connection,
    provider: &str,
    key: &str,
    plan: &VaultPlan,
) -> rusqlite::Result<Option<i64>> {
    let mut statement = conn.prepare_cached(
        "SELECT min(first_call) FROM (
             SELECT min(occurred_at_ms) AS first_call FROM usage_event WHERE provider=?4
               AND (COALESCE(resolved_credential,auth_selection)=?2 OR account_ref=?3)
             UNION ALL
             SELECT min(e.occurred_at_ms) FROM vault_plan_history h CROSS JOIN usage_event e
               ON e.provider=?4 AND e.account_ref=h.account_id
             WHERE (h.provider=?1 OR h.provider IS NULL) AND h.credential_id=?2 AND h.source<>'config'
               AND h.account_id IS NOT NULL
         )",
    )?;
    let mut first = None;
    for name in call_providers(provider) {
        let call: Option<i64> = statement
            .query_row(params![provider, key, plan.account_id, name], |row| {
                row.get(0)
            })?;
        first = first.into_iter().chain(call).min();
    }
    Ok(first)
}

/// The first call paid with one of these sign-ins. In a shared account the
/// account alone doesn't count: its calls can be another person's, and a new
/// seat would be billed from the first person's start.
fn first_paid_call(
    conn: &Connection,
    provider: &str,
    sign_ins: &[&str],
) -> rusqlite::Result<Option<i64>> {
    let mut statement = conn.prepare_cached(
        "SELECT min(occurred_at_ms) FROM usage_event
         WHERE provider=?1 AND COALESCE(resolved_credential,auth_selection)=?2",
    )?;
    let mut first = None;
    for name in call_providers(provider) {
        for sign_in in sign_ins {
            let call: Option<i64> =
                statement.query_row(params![name, sign_in], |row| row.get(0))?;
            first = first.into_iter().chain(call).min();
        }
    }
    Ok(first)
}

/// Read from the hourly summaries, in one pass for all credentials. They name
/// the same pairs as the calls, except for an hour that isn't built yet.
const CHATGPT_ACCOUNTS_SQL: &str = "
    SELECT DISTINCT s.value,a.value FROM summary_cell c
     JOIN summary_value s ON s.value_id=c.auth_selection
     JOIN summary_value a ON a.value_id=c.account
     WHERE c.provider=(SELECT value_id FROM summary_value WHERE value='openai')
     AND c.charge_basis=(SELECT value_id FROM summary_value WHERE value='subscription_included')
     AND s.value IS NOT NULL AND a.value IS NOT NULL ORDER BY s.value,a.value";

/// Read mismatches for the vault's credentials. The caller caches the results
/// between snapshots and the daily check.
pub fn chatgpt_account_mismatches(
    conn: &Connection,
    plans: &[VaultPlan],
) -> Result<Vec<AccountMismatch>, String> {
    let recorded = conn
        .prepare(CHATGPT_ACCOUNTS_SQL)
        .map_err(|error| error.to_string())?
        .query_map([], |row| Ok((row.get(0)?, row.get(1)?)))
        .map_err(|error| error.to_string())?
        .collect::<rusqlite::Result<Vec<(String, String)>>>()
        .map_err(|error| error.to_string())?;
    let mut mismatches = Vec::new();
    for plan in plans
        .iter()
        .filter(|plan| plan.provider.as_deref() == Some("openai"))
    {
        let Some(account) = &plan.account_id else {
            continue;
        };
        let refs: Vec<String> = recorded
            .iter()
            .filter(|(credential, used)| credential == &plan.credential_id && used != account)
            .map(|(_, used)| used.clone())
            .collect();
        if !refs.is_empty() {
            mismatches.push(AccountMismatch {
                credential_id: plan.credential_id.clone(),
                account_id: account.clone(),
                account_refs: refs,
            });
        }
    }
    Ok(mismatches)
}

pub struct Reconciliation {
    pub diagnostics: Diagnostics,
    changes: Vec<LedgerChange>,
}

enum LedgerChange {
    Close(PlanLedger, CloseSubscriptionRequest),
    Set(PlanLedger, SetSubscriptionRequest, Option<String>),
}

impl LedgerChange {
    fn key(&self) -> (PlanLedger, &str, &str) {
        match self {
            Self::Close(ledger, request) => (*ledger, &request.provider, &request.account_ref),
            Self::Set(ledger, request, _) => (*ledger, &request.provider, &request.account_ref),
        }
    }

    fn apply(&self, tx: &Transaction<'_>) -> Result<(), subscription::SubscriptionError> {
        match self {
            Self::Close(ledger, request) => {
                subscription::close_plan_in_tx(tx, *ledger, request).map(|_| ())
            }
            Self::Set(ledger, request, alias) => subscription::set_plan_with_alias_in_tx(
                tx,
                *ledger,
                request,
                Some(VAULT_OPERATOR),
                alias.as_deref(),
            )
            .map(|_| ()),
        }
    }
}

impl Reconciliation {
    pub fn has_changes(&self) -> bool {
        !self.changes.is_empty()
    }

    /// Apply actions prepared in this write transaction, so intervening
    /// hand-recorded plans cannot be overwritten by an earlier preview.
    pub fn apply_in_tx(mut self, tx: &Transaction<'_>) -> Result<Diagnostics, String> {
        // A successor's close and set are one plan change. If either is
        // refused, preserve the old interval and keep reconciling other keys.
        for changes in self.changes.chunk_by(|a, b| a.key() == b.key()) {
            let (ledger, provider, identity) = changes[0].key();
            tx.execute_batch("SAVEPOINT vault_plan_change")
                .map_err(|error| error.to_string())?;
            match changes.iter().try_for_each(|change| change.apply(tx)) {
                Ok(()) => tx
                    .execute_batch("RELEASE vault_plan_change")
                    .map_err(|error| error.to_string())?,
                Err(error) => {
                    tx.execute_batch("ROLLBACK TO vault_plan_change; RELEASE vault_plan_change")
                        .map_err(|error| error.to_string())?;
                    if error.code() == "internal" {
                        return Err(error.message());
                    }
                    self.diagnostics
                        .reconciliation_refusals
                        .push(ReconciliationRefusal {
                            provider: provider.into(),
                            identity: identity.into(),
                            ledger: match ledger {
                                PlanLedger::Account => "account",
                                PlanLedger::Credential => "credential",
                            },
                            code: error.code(),
                        });
                }
            }
        }
        Ok(self.diagnostics)
    }
}

struct LedgerPrice<'a> {
    minor_units: i64,
    exponent: u32,
    currency: &'a str,
    period: SubscriptionPeriod,
    nanos: i64,
    boundary_at_ms: i64,
}

impl LedgerPrice<'_> {
    fn set_request(
        &self,
        provider: &str,
        key: &str,
        plan_name: String,
        from: i64,
    ) -> SetSubscriptionRequest {
        SetSubscriptionRequest {
            provider: provider.into(),
            account_ref: key.into(),
            plan_name,
            recurring_cost_minor: self.minor_units,
            currency: self.currency.into(),
            amount_exponent: self.exponent,
            period: self.period,
            effective_from: from,
        }
    }
}

fn ledger_price<'a>(
    plan: &VaultPlan,
    prices: &'a PlanPricesResponse,
    now: i64,
) -> Option<LedgerPrice<'a>> {
    let row = plan
        .plan_key
        .as_ref()
        .and_then(|key| {
            prices
                .prices
                .iter()
                .filter(|price| {
                    format!("{}/{}", price.provider_id, price.tier) == *key
                        && price.boundary_at_ms <= now
                })
                .max_by_key(|price| price.boundary_at_ms)
        })
        .filter(|price| price.refusal_reason.is_none())?;
    let price = row.price.as_ref()?;
    if price.minor_units < 0
        || price.currency.len() != 3
        || !price.currency.bytes().all(|byte| byte.is_ascii_uppercase())
    {
        return None;
    }
    let period = match price.period.as_str() {
        "month" => SubscriptionPeriod::Month,
        "year" => SubscriptionPeriod::Year,
        _ => return None,
    };
    // Normalize only exact decimal representations. The ledger accepts scales
    // zero through nine; never round a sourced recurring amount to fit it.
    let (minor_units, exponent) = if price.minor_units == 0 {
        (0, 0)
    } else if price.exponent < 0 {
        let zeros = u32::try_from(price.exponent.checked_neg()?).ok()?;
        (
            price.minor_units.checked_mul(10_i64.checked_pow(zeros)?)?,
            0,
        )
    } else {
        let mut minor = price.minor_units;
        let mut exponent = u32::try_from(price.exponent).ok()?;
        while exponent > 9 {
            if minor % 10 != 0 {
                return None;
            }
            minor /= 10;
            exponent -= 1;
        }
        (minor, exponent)
    };
    let nanos = subscription::recurring_cost_nanos(minor_units, exponent).ok()?;
    Some(LedgerPrice {
        minor_units,
        exponent,
        currency: &price.currency,
        period,
        nanos,
        boundary_at_ms: row.boundary_at_ms,
    })
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct VaultPlan {
    pub credential_id: String,
    pub provider: Option<String>,
    pub account_id: Option<String>,
    #[serde(skip)]
    pub person_id: Option<String>,
    pub plan_tier: Option<String>,
    pub plan_key: Option<String>,
    pub source: String,
    pub effective_from_ms: i64,
    pub observed_at_ms: i64,
}

impl VaultPlan {
    /// The person the vault states for the sign-in, if any.
    pub(crate) fn person(&self) -> Option<&str> {
        self.person_id
            .as_deref()
            .filter(|person| !person.is_empty())
    }

    /// True when both rows describe the same plan: provider, account, tier
    /// and plan key. Who stated the tier (`source`) and the start and
    /// observation times are compared separately by `differs_from_latest`.
    pub fn same_facts(&self, other: &VaultPlan) -> bool {
        self.provider == other.provider
            && self.account_id == other.account_id
            && self.plan_tier == other.plan_tier
            && self.plan_key == other.plan_key
    }
}

/// A change to the plan, to who stated its tier, or to its start date appends
/// new evidence. A repeated observation of the same row does not.
pub fn append_in_tx(tx: &Transaction<'_>, plan: &VaultPlan) -> rusqlite::Result<bool> {
    if !differs_from_latest(tx, plan)? {
        return Ok(false);
    }
    let distinct_alias = aliases::is_new_alias(tx, plan)?;
    tx.execute(
        "INSERT INTO vault_plan_history(credential_id,provider,account_id,plan_tier,plan_key,source,effective_from_ms,observed_at_ms,person_id)
         VALUES(?1,?2,?3,?4,?5,?6,?7,?8,?9)",
        params![plan.credential_id,plan.provider,plan.account_id,plan.plan_tier,plan.plan_key,plan.source,plan.effective_from_ms,plan.observed_at_ms,plan.person_id],
    )?;
    if distinct_alias {
        aliases::invalidate_coverage_in_tx(tx, plan)?;
    }
    Ok(true)
}

/// Compare a listing without starting a write transaction for an unchanged plan.
///
/// A source change alone, such as an operator tier giving way to the same
/// detected tier, appends a row. The exception is a row seeded from an older
/// config (`source = "config"`) that the vault now states with the same tier.
/// It stays the newest row, so `prepare_reconciliation` keeps its seed rules:
/// the vault confirmed the seed, and its plan opens from the credential's
/// first recorded call only when the credential has no ledger plan yet.
pub fn differs_from_latest(conn: &Connection, plan: &VaultPlan) -> rusqlite::Result<bool> {
    Ok(latest(conn, &plan.credential_id)?.is_none_or(|previous| {
        !previous.same_facts(plan)
            || previous.effective_from_ms != plan.effective_from_ms
            || (previous.source != plan.source && previous.source != "config")
            || (plan.person_id.is_some() && previous.person_id != plan.person_id)
    }))
}

/// The newest recorded row of one credential, by history ID.
pub fn latest(conn: &Connection, credential_id: &str) -> rusqlite::Result<Option<VaultPlan>> {
    conn.query_row(LATEST_PLAN_SQL, [credential_id], |row| {
        Ok(VaultPlan {
            credential_id: row.get(0)?,
            provider: row.get(1)?,
            account_id: row.get(2)?,
            plan_tier: row.get(3)?,
            plan_key: row.get(4)?,
            source: row.get(5)?,
            effective_from_ms: row.get(6)?,
            observed_at_ms: row.get(7)?,
            person_id: row.get(8)?,
        })
    })
    .optional()
}

const CREDENTIALS_CTE: &str = "WITH RECURSIVE credential(id) AS (
         SELECT (SELECT credential_id FROM vault_plan_history ORDER BY credential_id LIMIT 1)
         UNION ALL
         SELECT (SELECT n.credential_id FROM vault_plan_history n WHERE n.credential_id>credential.id
                  ORDER BY n.credential_id LIMIT 1)
           FROM credential WHERE credential.id IS NOT NULL)";

/// Candidate effective boundaries strictly inside a half-open interval.
/// A backdated correction can shadow rows at these boundaries; callers check
/// membership using the same snapshot lookup as at the interval end.
pub(crate) fn boundaries_between(
    conn: &Connection,
    start_ms: i64,
    end_ms: i64,
) -> rusqlite::Result<Vec<i64>> {
    conn.prepare_cached(&format!(
        "{CREDENTIALS_CTE}
         SELECT DISTINCT h.effective_from_ms FROM credential
          CROSS JOIN vault_plan_history h INDEXED BY vault_plan_record_history
          WHERE h.credential_id=credential.id AND h.effective_from_ms>?1 AND h.effective_from_ms<?2
          ORDER BY h.effective_from_ms"
    ))?
    .query_map(params![start_ms, end_ms], |row| row.get(0))?
    .collect()
}

/// Newest row of one credential by history ID, read through
/// `vault_plan_credential_latest` so an unchanged listing costs one seek.
const LATEST_PLAN_SQL: &str =
    "SELECT credential_id,provider,account_id,plan_tier,plan_key,source,effective_from_ms,observed_at_ms,person_id
       FROM vault_plan_history WHERE credential_id=?1 ORDER BY history_id DESC LIMIT 1";

/// Newest recorded row for each credential that starts before the instant.
/// A backdated correction replaces older evidence from its own start onward.
///
/// The recursive step jumps from one credential to the next through a
/// credential-leading index, and each credential's row is one backwards seek
/// on `vault_plan_credential_latest`, stopping at the first eligible row rather
/// than sorting the credential's history. Future-start rows are skipped until
/// an eligible row is found. A row recorded before the vault stated people
/// takes the person of the sign-in's next row that names one, unless the
/// account changed in between. The result keeps the order by effective time and history ID.
pub fn at(conn: &Connection, end_ms: i64) -> rusqlite::Result<Vec<VaultPlan>> {
    conn.prepare_cached(&at_sql())?
        .query_map([end_ms], |row| {
            Ok(VaultPlan {
                credential_id: row.get(0)?,
                provider: row.get(1)?,
                account_id: row.get(2)?,
                plan_tier: row.get(3)?,
                plan_key: row.get(4)?,
                source: row.get(5)?,
                effective_from_ms: row.get(6)?,
                observed_at_ms: row.get(7)?,
                person_id: row.get(8)?,
            })
        })?
        .collect()
}

fn at_sql() -> String {
    format!(
        "{CREDENTIALS_CTE}
         SELECT h.credential_id,h.provider,h.account_id,h.plan_tier,h.plan_key,h.source,
                 h.effective_from_ms,h.observed_at_ms,
                 COALESCE(NULLIF(h.person_id,''),(
                     SELECT CASE WHEN later.account_id=h.account_id THEN later.person_id END
                       FROM vault_plan_history later
                      WHERE later.credential_id=h.credential_id AND later.history_id>h.history_id
                        AND (later.person_id<>'' OR later.account_id IS NOT h.account_id)
                      ORDER BY later.history_id LIMIT 1))
           FROM credential CROSS JOIN vault_plan_history h
          WHERE h.history_id=(SELECT l.history_id FROM vault_plan_history l INDEXED BY vault_plan_credential_latest
                               WHERE l.credential_id=credential.id AND l.effective_from_ms<?1
                               ORDER BY l.history_id DESC LIMIT 1)
          ORDER BY h.effective_from_ms,h.history_id"
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::multiplier::vm_steps;

    #[test]
    fn ledger_regression_vault_refusal_does_not_roll_back_other_accounts() {
        for refused_first in [true, false] {
            let mut conn = crate::test_support::conn();
            conn.execute_batch("INSERT INTO account_subscription(account_ref,provider,plan_name,recurring_cost_minor,currency,amount_exponent,period,effective_from_ms,operator) VALUES('A','openai','old',2000,'USD',2,'month',2000,'vault');").unwrap();
            let refused = LedgerChange::Close(
                PlanLedger::Account,
                CloseSubscriptionRequest {
                    provider: "openai".into(),
                    account_ref: "A".into(),
                    effective_to: 1_500,
                },
            );
            let allowed = LedgerChange::Set(
                PlanLedger::Account,
                SetSubscriptionRequest {
                    provider: "openai".into(),
                    account_ref: "B".into(),
                    plan_name: "plus".into(),
                    recurring_cost_minor: 2000,
                    currency: "USD".into(),
                    amount_exponent: 2,
                    period: SubscriptionPeriod::Month,
                    effective_from: 3000,
                },
                None,
            );
            let changes = if refused_first {
                vec![refused, allowed]
            } else {
                vec![allowed, refused]
            };
            let tx = conn.transaction().unwrap();
            let diagnostics = Reconciliation {
                diagnostics: Diagnostics::default(),
                changes,
            }
            .apply_in_tx(&tx)
            .unwrap();
            assert_eq!(
                diagnostics.reconciliation_refusals,
                [ReconciliationRefusal {
                    provider: "openai".into(),
                    identity: "A".into(),
                    ledger: "account",
                    code: "close_before_effective_from",
                }]
            );
            tx.commit().unwrap();
            let rows: Vec<(String, String, Option<i64>)> = conn.prepare("SELECT account_ref,plan_name,effective_to_ms FROM account_subscription ORDER BY account_ref").unwrap()
                .query_map([], |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?))).unwrap().collect::<rusqlite::Result<_>>().unwrap();
            assert_eq!(
                rows,
                [
                    ("A".into(), "old".into(), None),
                    ("B".into(), "plus".into(), None)
                ]
            );
        }
    }

    fn history_row(
        conn: &Connection,
        credential: &str,
        account: Option<&str>,
        plan: Option<&str>,
        effective_from_ms: i64,
    ) {
        conn.execute(
            "INSERT INTO vault_plan_history(credential_id,provider,account_id,plan_tier,plan_key,
                 source,effective_from_ms,observed_at_ms)
             VALUES(?1,'anthropic',?2,'tier',?3,'detected',?4,?4)",
            params![credential, account, plan, effective_from_ms],
        )
        .unwrap();
    }

    /// Independent successor check: newer recorded evidence replaces each row
    /// whenever both rows start before the query's exclusive end.
    fn successor_rule_at(conn: &Connection, end_ms: i64) -> Vec<VaultPlan> {
        conn.prepare(
            "SELECT credential_id,provider,account_id,plan_tier,plan_key,source,effective_from_ms,observed_at_ms,person_id
             FROM vault_plan_history h WHERE effective_from_ms<?1 AND NOT EXISTS (
               SELECT 1 FROM vault_plan_history n WHERE n.credential_id=h.credential_id
                AND n.effective_from_ms<?1 AND n.history_id>h.history_id)
             ORDER BY effective_from_ms,history_id",
        )
        .unwrap()
        .query_map([end_ms], |row| {
            Ok(VaultPlan {
                credential_id: row.get(0)?,
                provider: row.get(1)?,
                account_id: row.get(2)?,
                plan_tier: row.get(3)?,
                plan_key: row.get(4)?,
                source: row.get(5)?,
                effective_from_ms: row.get(6)?,
                observed_at_ms: row.get(7)?,
                person_id: row.get(8)?,
            })
        })
        .unwrap()
        .collect::<rusqlite::Result<_>>()
        .unwrap()
    }

    fn query_plan(conn: &Connection, sql: &str) -> String {
        let mut statement = conn.prepare(&format!("EXPLAIN QUERY PLAN {sql}")).unwrap();
        let unbound = vec![rusqlite::types::Null; statement.parameter_count()];
        let details: Vec<String> = statement
            .query_map(rusqlite::params_from_iter(unbound), |row| row.get(3))
            .unwrap()
            .collect::<rusqlite::Result<_>>()
            .unwrap();
        details.join("\n")
    }

    #[test]
    fn snapshot_matches_the_successor_rule_at_every_end() {
        let conn = crate::test_support::conn();
        // Equal effective times break by history ID; a later row with an
        // absent plan still replaces an earlier known one.
        for (credential, account, plan, effective) in [
            ("c", Some("acct"), Some("anthropic/max"), 5),
            ("a", Some("acct"), Some("anthropic/pro"), 1),
            ("a", Some("acct"), None, 3),
            ("b", None, Some("anthropic/max"), 3),
            ("b", None, Some("anthropic/pro"), 3),
            ("a", Some("acct"), Some("anthropic/max"), 3),
            ("c", Some("acct"), None, 0),
            ("d", None, None, 9),
            ("b", None, Some("anthropic/team"), 2),
        ] {
            history_row(&conn, credential, account, plan, effective);
        }
        for end in [i64::MIN, -1, 0, 1, 2, 3, 4, 5, 6, 9, 10, i64::MAX] {
            assert_eq!(
                at(&conn, end).unwrap(),
                successor_rule_at(&conn, end),
                "end {end}"
            );
        }
        assert_eq!(at(&conn, 10).unwrap().len(), 4);
    }

    #[test]
    fn vault_plan_backdated_gmail_correction_replaces_later_effective_older_rows() {
        let conn = crate::test_support::conn();
        let since = 1_794_096_000_000; // 2026-11-08T00:00Z
        let day = 86_400_000;
        for (plan, effective) in [
            ("openai/pro_200", since - 7 * day),
            ("openai/pro_200", since + day),
            ("openai/pro_500", 1_794_393_291_713),
            ("openai/pro_500", since),
        ] {
            history_row(
                &conn,
                "chatgpt:openai:gmail",
                Some("acct"),
                Some(plan),
                effective,
            );
        }
        // at() takes an exclusive interval end, so a row at the exact end
        // belongs to the next interval rather than the one being measured.
        for end in [since - 1, since] {
            assert_eq!(
                at(&conn, end).unwrap()[0].plan_key.as_deref(),
                Some("openai/pro_200")
            );
        }
        for end in [since + 1, since + day, since + 2 * day, since + 4 * day] {
            assert_eq!(
                at(&conn, end).unwrap()[0].plan_key.as_deref(),
                Some("openai/pro_500"),
                "end {end}"
            );
            assert_eq!(at(&conn, end).unwrap()[0].effective_from_ms, since);
        }
        let future = since + 7 * day;
        history_row(
            &conn,
            "chatgpt:openai:gmail",
            Some("acct"),
            Some("openai/plus"),
            future,
        );
        for end in [since + 1, since + 4 * day, future] {
            assert_eq!(
                at(&conn, end).unwrap()[0].plan_key.as_deref(),
                Some("openai/pro_500")
            );
        }
        assert_eq!(
            at(&conn, future + 1).unwrap()[0].plan_key.as_deref(),
            Some("openai/plus")
        );
    }

    #[test]
    fn snapshot_reads_one_row_per_record_not_its_history() {
        let measure = |versions: i64| {
            let conn = crate::test_support::conn();
            for effective in 0..versions {
                let plan = ["anthropic/pro", "anthropic/max"][usize::from(effective % 2 == 0)];
                history_row(&conn, "busy", Some("acct"), Some(plan), effective);
            }
            history_row(
                &conn,
                "busy",
                Some("acct"),
                Some("anthropic/team"),
                1_000_000,
            );
            for other in ["x", "y", "z"] {
                history_row(&conn, other, None, Some("anthropic/pro"), 5);
                history_row(&conn, other, None, None, 7);
            }
            vm_steps(&conn, || at(&conn, 2_000_000).unwrap())
        };
        let (small, small_steps) = measure(100);
        let (large, large_steps) = measure(1_000);
        assert_eq!(small, large);
        assert_eq!(small.len(), 4);
        assert_eq!(
            large_steps, small_steps,
            "{small_steps} -> {large_steps} VM steps"
        );
        let conn = crate::test_support::conn();
        let plan = query_plan(&conn, &at_sql());
        for expected in [
            "SEARCH h USING INTEGER PRIMARY KEY (rowid=?)",
            "SEARCH l USING INDEX vault_plan_credential_latest (credential_id=?)",
        ] {
            assert!(plan.contains(expected), "{expected} missing from:\n{plan}");
        }
        assert!(plan.contains("SEARCH n USING COVERING INDEX"), "{plan}");
        assert!(
            !plan.contains("SCAN h") && !plan.contains("SCAN l"),
            "{plan}"
        );
    }

    #[test]
    fn unchanged_listing_reads_only_the_newest_row() {
        let measure = |versions: i64| {
            let conn = crate::test_support::conn();
            // Effective times run backwards so the newest row by history ID
            // is not the newest by effective time.
            for version in 0..versions {
                let plan = ["anthropic/pro", "anthropic/max"][usize::from(version % 2 == 0)];
                history_row(&conn, "busy", Some("acct"), Some(plan), versions - version);
            }
            history_row(&conn, "busy", Some("acct"), Some("anthropic/team"), 0);
            let listing = VaultPlan {
                credential_id: "busy".into(),
                provider: Some("anthropic".into()),
                account_id: Some("acct".into()),
                person_id: None,
                plan_tier: Some("tier".into()),
                plan_key: Some("anthropic/team".into()),
                source: "detected".into(),
                effective_from_ms: 0,
                observed_at_ms: 0,
            };
            vm_steps(&conn, || differs_from_latest(&conn, &listing).unwrap())
        };
        let (small, small_steps) = measure(100);
        let (large, large_steps) = measure(1_000);
        assert!(!small && !large, "the newest row by history ID matches");
        assert_eq!(
            large_steps, small_steps,
            "{small_steps} -> {large_steps} VM steps"
        );
        let plan = query_plan(&crate::test_support::conn(), LATEST_PLAN_SQL);
        assert_eq!(
            plan,
            "SEARCH vault_plan_history USING INDEX vault_plan_credential_latest (credential_id=?)"
        );
    }

    /// The calls number in the millions and the check runs at every start.
    #[test]
    fn the_chatgpt_account_check_never_walks_the_calls() {
        let plan = query_plan(&crate::test_support::conn(), CHATGPT_ACCOUNTS_SQL);
        assert!(plan.contains("USING COVERING INDEX"), "{plan}");
        assert!(!plan.contains("usage_event"), "{plan}");
    }

    /// A change to the tier, provider, account or tier source appends a row
    /// even when the plan key stays the same, so the newest row always agrees
    /// with the vault. Restamping only the observation time appends nothing.
    #[test]
    fn regression_vault_plan_history_records_every_fact_change_under_one_key() {
        let mut conn = crate::test_support::conn();
        let mut plan = VaultPlan {
            credential_id: "cred".into(),
            provider: None,
            account_id: Some("account-a".into()),
            person_id: None,
            plan_tier: Some("ultra".into()),
            plan_key: None,
            source: "operator".into(),
            effective_from_ms: 100,
            observed_at_ms: 100,
        };
        let tx = conn.transaction().unwrap();
        assert!(append_in_tx(&tx, &plan).unwrap());
        let changes: [fn(&mut VaultPlan); 4] = [
            |plan| plan.plan_tier = Some("max_20x".into()),
            |plan| plan.source = "detected".into(),
            |plan| plan.account_id = Some("account-b".into()),
            |plan| plan.provider = Some("anthropic".into()),
        ];
        for (step, change) in changes.into_iter().enumerate() {
            change(&mut plan);
            plan.observed_at_ms += 1;
            assert!(append_in_tx(&tx, &plan).unwrap(), "change {step} appends");
            assert_eq!(latest(&tx, "cred").unwrap().unwrap(), plan, "change {step}");
            plan.observed_at_ms += 1;
            assert!(
                !append_in_tx(&tx, &plan).unwrap(),
                "repeat {step} appends nothing"
            );
        }
        tx.commit().unwrap();
        let current = &at(&conn, 101).unwrap()[0];
        assert_eq!(current.account_id.as_deref(), Some("account-b"));
        assert_eq!(current.plan_tier.as_deref(), Some("max_20x"));
        assert_eq!(current.source, "detected");
    }

    #[test]
    fn reconciliation_retires_a_provider_key_but_not_an_account_alias() {
        for (next_provider, next_account) in [("openai", Some("account")), ("anthropic", None)] {
            let mut conn = crate::test_support::conn();
            let mut plan = VaultPlan {
                credential_id: "cred".into(),
                provider: Some("openai".into()),
                account_id: None,
                person_id: None,
                plan_tier: Some("plus".into()),
                plan_key: Some("openai/plus".into()),
                source: "detected".into(),
                effective_from_ms: 100,
                observed_at_ms: 200,
            };
            let tx = conn.transaction().unwrap();
            assert!(append_in_tx(&tx, &plan).unwrap());
            tx.execute_batch(
                "INSERT INTO credential_subscription(credential_ref,provider,plan_name,recurring_cost_minor,currency,amount_exponent,period,effective_from_ms,operator)
                 VALUES('cred','openai','openai/plus',2000,'USD',2,'month',150,'vault'),
                       ('cred','manual','hand plan',1000,'USD',2,'month',175,NULL);",
            ).unwrap();
            // A plan's tier date does not establish when its billing identity changed.
            plan.provider = Some(next_provider.into());
            plan.account_id = next_account.map(str::to_string);
            plan.plan_key = Some(format!("{next_provider}/plus"));
            plan.observed_at_ms = 400;
            assert!(append_in_tx(&tx, &plan).unwrap());
            plan.plan_tier = Some("team".into());
            plan.plan_key = Some(format!("{next_provider}/team"));
            plan.observed_at_ms = 500;
            assert!(append_in_tx(&tx, &plan).unwrap());
            let plans = at(&tx, 501).unwrap();
            let prices = PlanPricesResponse {
                trust_id: None,
                prices: Vec::new(),
                resolved_at_ms: 500,
                tier_vocabulary: String::new(),
                unit_policy: String::new(),
                quota_pools: Vec::new(),
                service_tier_models: Vec::new(),
                charge_basis: Vec::new(),
                plan_charge_basis: Vec::new(),
                credit_billing: Vec::new(),
            };
            prepare_reconciliation(&tx, &plans, &BTreeMap::new(), &prices, 500)
                .unwrap()
                .apply_in_tx(&tx)
                .unwrap();
            tx.commit().unwrap();
            let intervals = conn.prepare(
                "SELECT provider,effective_from_ms,effective_to_ms FROM credential_subscription ORDER BY provider",
            ).unwrap().query_map([], |r| Ok((r.get::<_, String>(0)?, r.get::<_, i64>(1)?, r.get::<_, Option<i64>>(2)?))).unwrap().collect::<rusqlite::Result<Vec<_>>>().unwrap();
            assert_eq!(
                intervals,
                [
                    ("manual".into(), 175, None),
                    // The account that is known from 400 on is another name for
                    // the same sign-in, so only the new tier at 500 ends its plan.
                    (
                        "openai".into(),
                        150,
                        Some(if next_provider == "openai" { 500 } else { 400 })
                    )
                ]
            );
        }
    }

    #[test]
    fn vault_plan_history_appends_only_changes_and_cannot_be_replaced() {
        let mut conn = crate::test_support::conn();
        let mut plan = VaultPlan {
            credential_id: "cred".into(),
            provider: Some("anthropic".into()),
            account_id: Some("account".into()),
            person_id: None,
            plan_tier: Some("max_20x".into()),
            plan_key: Some("anthropic/max_20x".into()),
            source: "detected".into(),
            effective_from_ms: 100,
            observed_at_ms: 200,
        };
        let tx = conn.transaction().unwrap();
        assert!(append_in_tx(&tx, &plan).unwrap());
        plan.observed_at_ms = 300;
        assert!(!append_in_tx(&tx, &plan).unwrap());
        plan.plan_key = None;
        plan.effective_from_ms = 400;
        assert!(append_in_tx(&tx, &plan).unwrap());
        tx.commit().unwrap();
        assert_eq!(
            at(&conn, 400).unwrap()[0].plan_key.as_deref(),
            Some("anthropic/max_20x")
        );
        assert_eq!(at(&conn, 401).unwrap()[0].plan_key, None);
        for sql in [
            "UPDATE vault_plan_history SET source='other'",
            "DELETE FROM vault_plan_history",
            "INSERT OR REPLACE INTO vault_plan_history SELECT * FROM vault_plan_history WHERE history_id=1",
        ] { assert!(conn.execute(sql, []).is_err(), "{sql}"); }
        assert_eq!(
            conn.query_row("SELECT count(*) FROM vault_plan_history", [], |row| row
                .get::<_, i64>(0))
                .unwrap(),
            2
        );
    }

    /// A sign-in's rows from before the vault stated people belong to the
    /// person it names later, but not across a change of the account.
    #[test]
    fn a_row_without_a_person_takes_the_next_one_of_the_same_account() {
        let mut conn = crate::test_support::conn();
        let tx = conn.transaction().unwrap();
        let mut plan = VaultPlan {
            credential_id: "sign-in".into(),
            provider: Some("openai".into()),
            account_id: Some("old".into()),
            person_id: None,
            plan_tier: Some("team".into()),
            plan_key: Some("openai/team".into()),
            source: "detected".into(),
            effective_from_ms: 1,
            observed_at_ms: 1,
        };
        for (at, account, person) in [
            (1, "old", None),
            (2, "workspace", None),
            (3, "workspace", None),
            (4, "workspace", Some("ann")),
            (5, "workspace", Some("bob")),
        ] {
            plan.account_id = Some(account.into());
            plan.person_id = person.map(str::to_owned);
            plan.effective_from_ms = at;
            assert!(append_in_tx(&tx, &plan).unwrap());
        }
        tx.commit().unwrap();
        let people: Vec<_> = (1..=5)
            .map(|at_ms| at(&conn, at_ms + 1).unwrap()[0].person_id.clone())
            .collect();
        assert_eq!(
            people,
            [None, Some("ann"), Some("ann"), Some("ann"), Some("bob")]
                .map(|person| person.map(str::to_owned))
        );
    }
}
