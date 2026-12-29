use std::{cell::Cell, cmp::Reverse};

use rusqlite::{params, CachedStatement, Connection, OptionalExtension, Params, StatementStatus};

use super::{in_force_sql, read_subscription, AccountSubscription, PlanLedger, SubscriptionError};
use crate::sign_in_names::{catalog_provider, plan_providers};

pub(crate) trait MatchPlan {
    fn operator(&self) -> Option<&str>;
    fn start(&self) -> i64;
    fn end(&self) -> Option<i64>;
}

impl<P: MatchPlan> MatchPlan for &P {
    fn operator(&self) -> Option<&str> {
        P::operator(*self)
    }

    fn start(&self) -> i64 {
        P::start(*self)
    }

    fn end(&self) -> Option<i64> {
        P::end(*self)
    }
}

impl MatchPlan for AccountSubscription {
    fn operator(&self) -> Option<&str> {
        self.operator.as_deref()
    }

    fn start(&self) -> i64 {
        self.effective_from
    }

    fn end(&self) -> Option<i64> {
        self.effective_to
    }
}

pub(crate) enum PlanMatch<P> {
    Found(PlanLedger, P),
    AmbiguousVault,
    Missing,
}

#[derive(Clone, Copy)]
pub(crate) enum PlanFilter {
    Any,
    Hand,
    Vault,
}

impl PlanFilter {
    pub(crate) fn accepts(self, plan: &impl MatchPlan) -> bool {
        match self {
            Self::Any => true,
            Self::Hand => plan.operator().is_none(),
            Self::Vault => plan.operator() == Some(crate::vault_plan::VAULT_OPERATOR),
        }
    }
}

/// A wholly shadowed Vault interval does not have a second fee. Check the
/// opening account and its stated aliases; partial overlaps carry normal fees.
pub(crate) fn vault_fee_is_shadowed<P: MatchPlan>(
    plan: &impl MatchPlan,
    account: Option<&str>,
    aliases: &[String],
    mut hand_at_start: impl FnMut(&str) -> Option<P>,
) -> bool {
    plan.operator() == Some(crate::vault_plan::VAULT_OPERATOR)
        && account
            .into_iter()
            .chain(aliases.iter().map(String::as_str))
            .any(|account| {
                hand_at_start(account).is_some_and(|hand| {
                    hand.operator().is_none()
                        && hand
                            .end()
                            .is_none_or(|end| plan.end().is_some_and(|to| to <= end))
                })
            })
}

/// A credential can have multiple hand plans on different aliases. Prefer the
/// latest start, then the smallest account ID so all readers pick the same plan.
pub(crate) fn latest_hand_plan<'a, P: MatchPlan, E>(
    accounts: impl IntoIterator<Item = &'a str>,
    mut active: impl FnMut(&str) -> Result<Option<P>, E>,
) -> Result<Option<P>, E> {
    let mut best: Option<_> = None;
    for account in accounts {
        if let Some(plan) = active(account)?.filter(|plan| plan.operator().is_none()) {
            let priority = (plan.start(), Reverse(account));
            if best.as_ref().is_none_or(|(key, _)| priority > *key) {
                best = Some((priority, plan));
            }
        }
    }
    Ok(best.map(|(_, plan)| plan))
}

/// Whether every one of these owners is a different, stated person.
pub(super) fn different_people<'a>(owners: impl Iterator<Item = Option<&'a str>>) -> bool {
    let mut seen = std::collections::BTreeSet::new();
    owners
        .into_iter()
        .all(|person| person.is_some_and(|person| seen.insert(person)))
}

/// Resolve call coverage in ledger order. Borrow a hand plan only through the
/// call's actual payer, not through another credential that happens to know
/// the same account. Vault's fallback still requires an unambiguous owner,
/// except in an account that several people share: there each has a plan, and
/// the one that started first covers a call that names only the account.
pub(crate) fn match_plan<P, E, K, H, V, N>(
    account: Option<&str>,
    payer: Option<&str>,
    mut active: impl FnMut(PlanLedger, &str, PlanFilter) -> Result<Option<P>, E>,
    hand_aliases: impl FnOnce(&str, &str) -> Result<H, E>,
    vault_owners: impl FnOnce(&str) -> Result<V, E>,
    owner_person: impl Fn(&str, &str) -> Result<Option<N>, E>,
) -> Result<PlanMatch<P>, E>
where
    P: MatchPlan,
    K: AsRef<str>,
    H: AsRef<[String]>,
    V: IntoIterator<Item = K>,
    N: AsRef<str>,
{
    let known_account = account.filter(|account| !account.is_empty());
    let payer = payer.filter(|payer| !payer.is_empty());
    if let Some(account) = known_account {
        if let Some(plan) = active(PlanLedger::Account, account, PlanFilter::Any)? {
            return Ok(PlanMatch::Found(PlanLedger::Account, plan));
        }
        if let Some(payer) = payer {
            let aliases = hand_aliases(payer, account)?;
            if let Some(plan) =
                latest_hand_plan(aliases.as_ref().iter().map(String::as_str), |alias| {
                    active(PlanLedger::Account, alias, PlanFilter::Hand)
                })?
            {
                return Ok(PlanMatch::Found(PlanLedger::Account, plan));
            }
        }
    }
    if let Some(payer) = payer {
        let filter = if account.is_none() {
            PlanFilter::Any
        } else {
            PlanFilter::Vault
        };
        if let Some(plan) = active(PlanLedger::Credential, payer, filter)? {
            return Ok(PlanMatch::Found(PlanLedger::Credential, plan));
        }
    }
    let Some(account) = known_account else {
        return Ok(PlanMatch::Missing);
    };
    let mut found = Vec::new();
    for owner in vault_owners(account)? {
        if let Some(plan) = active(PlanLedger::Credential, owner.as_ref(), PlanFilter::Vault)? {
            found.push((owner, plan));
        }
    }
    if found.len() > 1 {
        let people = found
            .iter()
            .map(|(owner, _)| owner_person(account, owner.as_ref()))
            .collect::<Result<Vec<_>, _>>()?;
        if !different_people(people.iter().map(|person| person.as_ref().map(N::as_ref))) {
            return Ok(PlanMatch::AmbiguousVault);
        }
    }
    let first = found
        .into_iter()
        .min_by(|(a_id, a), (b_id, b)| (a.start(), a_id.as_ref()).cmp(&(b.start(), b_id.as_ref())));
    Ok(first.map_or(PlanMatch::Missing, |(_, plan)| {
        PlanMatch::Found(PlanLedger::Credential, plan)
    }))
}

pub(super) struct SqlPlanLookup<'a> {
    conn: &'a Connection,
    steps: Cell<i64>,
}

impl<'a> SqlPlanLookup<'a> {
    pub(super) fn new(conn: &'a Connection) -> Self {
        Self {
            conn,
            steps: Cell::new(0),
        }
    }

    pub(super) fn steps(&self) -> i64 {
        self.steps.get()
    }

    fn query<T>(
        &self,
        sql: &str,
        run: impl FnOnce(&mut CachedStatement<'_>) -> rusqlite::Result<T>,
    ) -> rusqlite::Result<T> {
        let mut stmt = self.conn.prepare_cached(sql)?;
        stmt.reset_status(StatementStatus::VmStep);
        let result = run(&mut stmt);
        self.steps.set(
            self.steps
                .get()
                .saturating_add(i64::from(stmt.get_status(StatementStatus::VmStep))),
        );
        result
    }

    fn identities(&self, sql: &str, params: impl Params) -> rusqlite::Result<Vec<String>> {
        self.query(sql, |stmt| {
            stmt.query_map(params, |row| row.get(0))?.collect()
        })
    }

    pub(super) fn covering_plan(
        &self,
        provider: &str,
        account: Option<&str>,
        payer: Option<&str>,
        at: i64,
    ) -> Result<Option<(PlanLedger, AccountSubscription)>, SubscriptionError> {
        let found = match_plan(
            account,
            payer,
            |ledger, key, filter| {
                for provider in plan_providers(provider) {
                    let plan = self.query(&in_force_sql(ledger), |stmt| {
                        stmt.query_row(params![provider, key, at], read_subscription)
                            .optional()
                    })?;
                    if plan.as_ref().is_some_and(|plan| filter.accepts(plan)) {
                        return Ok(plan);
                    }
                }
                Ok(None)
            },
            |payer, account| self.identities(HAND_ALIASES, [payer, account]),
            |account| {
                self.identities(
                    "SELECT DISTINCT credential_id FROM vault_plan_history
                 WHERE (provider IN (?1,?3) OR provider IS NULL) AND account_id=?2 AND source<>'config'",
                    params![provider, account, catalog_provider(provider)],
                )
            },
            |account, credential| {
                self.query(OWNER_PERSON, |stmt| {
                    stmt.query_row([credential, account], |row| row.get::<_, String>(0))
                        .optional()
                })
            },
        )?;
        Ok(match found {
            PlanMatch::Found(ledger, plan) => Some((ledger, plan)),
            PlanMatch::AmbiguousVault | PlanMatch::Missing => None,
        })
    }
}

/// The person last stated for a sign-in in this account.
const OWNER_PERSON: &str = "SELECT person_id FROM vault_plan_history
     WHERE credential_id=?1 AND account_id=?2 AND source<>'config' AND person_id<>''
     ORDER BY history_id DESC LIMIT 1";

/// Accounts the payer's history names as the same sign-in as `?2`, under the
/// shape rule `person_alias_sql!` explains (a Claude person and its account,
/// never a ChatGPT workspace and one of its seats).
const HAND_ALIASES: &str = concat!(
    "SELECT person_id FROM vault_plan_history WHERE credential_id=?1 AND account_id=?2 AND ",
    crate::vault_plan::person_alias_sql!(),
    " UNION SELECT account_id FROM vault_plan_history WHERE credential_id=?1 AND person_id=?2 AND ",
    crate::vault_plan::person_alias_sql!()
);

pub(crate) fn hand_plan_for_credential(
    conn: &Connection,
    provider: &str,
    credential: &str,
    account: Option<&str>,
    at: i64,
) -> Result<Option<AccountSubscription>, SubscriptionError> {
    let active = |account: &str| super::subscription_in_force(conn, provider, account, at);
    let Some(account) = account.filter(|account| !account.is_empty()) else {
        return Ok(None);
    };
    if let Some(plan) = active(account)?.filter(|plan| plan.operator.is_none()) {
        return Ok(Some(plan));
    }
    let aliases = SqlPlanLookup::new(conn).identities(HAND_ALIASES, [credential, account])?;
    latest_hand_plan(aliases.iter().map(String::as_str), active)
}

/// When the last hand plan ended that [`hand_plan_for_credential`] would find.
pub(crate) fn last_hand_plan_end(
    conn: &Connection,
    provider: &str,
    credential: &str,
    account: Option<&str>,
) -> rusqlite::Result<Option<i64>> {
    let Some(account) = account.filter(|account| !account.is_empty()) else {
        return Ok(None);
    };
    let mut accounts = SqlPlanLookup::new(conn).identities(HAND_ALIASES, [credential, account])?;
    accounts.push(account.to_owned());
    let mut end = conn.prepare_cached(
        "SELECT MAX(effective_to_ms) FROM account_subscription
         WHERE provider=?1 AND account_ref=?2 AND operator IS NULL",
    )?;
    let mut last = None;
    for account in accounts {
        last = last.max(end.query_row(params![provider, account], |row| row.get(0))?);
    }
    Ok(last)
}
