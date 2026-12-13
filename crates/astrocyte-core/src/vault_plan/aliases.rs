use std::collections::{BTreeMap, BTreeSet};

use rusqlite::{params, Connection, Transaction};

use super::VaultPlan;

/// A report or measurement uses the aliases visible in its store snapshot,
/// not just the ones that had been observed when a call or reading occurred.
#[derive(Debug, Default)]
pub(crate) struct VaultAliases {
    accounts: BTreeMap<String, BTreeMap<String, BTreeSet<String>>>,
    current: BTreeMap<String, BTreeMap<String, (i64, String)>>,
    hand_accounts: BTreeMap<(String, String), Vec<String>>,
    hand_candidates: BTreeMap<String, BTreeSet<String>>,
}

impl VaultAliases {
    pub(crate) fn load(conn: &Connection) -> rusqlite::Result<Self> {
        let mut aliases = Self::default();
        let mut statement = conn.prepare_cached(
            "SELECT COALESCE(provider,''),account_id,credential_id,MAX(history_id) FROM vault_plan_history
             WHERE account_id IS NOT NULL AND account_id<>'' AND source<>'config'
             GROUP BY provider,account_id,credential_id ORDER BY MAX(history_id)",
        )?;
        let mut rows = statement.query([])?;
        while let Some(row) = rows.next()? {
            let (provider, account, credential): (String, String, String) =
                (row.get(0)?, row.get(1)?, row.get(2)?);
            aliases
                .current
                .entry(provider.clone())
                .or_default()
                .insert(credential.clone(), (row.get(3)?, account.clone()));
            aliases
                .accounts
                .entry(provider)
                .or_default()
                .entry(account)
                .or_default()
                .insert(credential);
        }
        let mut statement = conn.prepare_cached(
            "SELECT DISTINCT credential_id,account_id,person_id FROM vault_plan_history
             WHERE account_id<>'' AND person_id<>'' AND account_id<>person_id",
        )?;
        let mut rows = statement.query([])?;
        while let Some(row) = rows.next()? {
            let (credential, account, person): (String, String, String) =
                (row.get(0)?, row.get(1)?, row.get(2)?);
            for (from, to) in [(&account, &person), (&person, &account)] {
                aliases
                    .hand_accounts
                    .entry((credential.clone(), from.clone()))
                    .or_default()
                    .push(to.clone());
                aliases
                    .hand_candidates
                    .entry(from.clone())
                    .or_default()
                    .insert(to.clone());
            }
        }
        Ok(aliases)
    }

    pub(crate) fn hand_accounts(&self, credential: &str, account: &str) -> &[String] {
        self.hand_accounts
            .get(&(credential.into(), account.into()))
            .map_or(&[], Vec::as_slice)
    }

    /// Hand accounts a summary without a payer might match. This does not
    /// select an account: only a call's actual payer can establish the match.
    pub(crate) fn possible_hand_accounts(&self, account: &str) -> impl Iterator<Item = &str> {
        self.hand_candidates
            .get(account)
            .into_iter()
            .flatten()
            .map(String::as_str)
    }

    pub(crate) fn credentials(&self, provider: &str, account: &str) -> impl Iterator<Item = &str> {
        let stated = self
            .accounts
            .get(provider)
            .and_then(|accounts| accounts.get(account));
        let unstated = self
            .accounts
            .get("")
            .and_then(|accounts| accounts.get(account));
        stated
            .into_iter()
            .flatten()
            .chain(
                unstated
                    .into_iter()
                    .flatten()
                    .filter(move |id| stated.is_none_or(|stated| !stated.contains(*id))),
            )
            .map(String::as_str)
    }

    pub(crate) fn current(&self, provider: &str, credential: &str) -> Option<&str> {
        [provider, ""]
            .into_iter()
            .filter_map(|provider| self.current.get(provider)?.get(credential))
            .max_by_key(|(id, _)| id)
            .map(|(_, account)| account.as_str())
    }

    pub(crate) fn unique_login(&self, account: &str) -> Option<&str> {
        // Quota sources do not always state an API provider. Do not merge a
        // reading stream if its account label has more than one possible owner.
        let mut credentials = self
            .accounts
            .values()
            .filter_map(|accounts| accounts.get(account))
            .flatten();
        let first = credentials.next()?;
        credentials
            .all(|other| other == first)
            .then_some(first.as_str())
    }
}

pub(super) fn is_new_alias(conn: &Connection, plan: &VaultPlan) -> rusqlite::Result<bool> {
    if plan.account_id.as_deref().is_none_or(str::is_empty) {
        return Ok(false);
    }
    conn.query_row(
        "SELECT (?4<>'config' AND NOT EXISTS(SELECT 1 FROM vault_plan_history
                   WHERE provider IS ?1 AND account_id=?2 AND credential_id=?3 AND source<>'config'))
                OR (?5<>'' AND ?5<>?2 AND NOT EXISTS(SELECT 1 FROM vault_plan_history
                   WHERE credential_id=?3 AND ((account_id=?2 AND person_id=?5)
                                            OR (account_id=?5 AND person_id=?2))))",
        params![plan.provider, plan.account_id, plan.credential_id, plan.source, plan.person_id.as_deref().unwrap_or_default()],
        |row| row.get(0),
    )
}

pub(super) fn invalidate_coverage_in_tx(
    tx: &Transaction<'_>,
    plan: &VaultPlan,
) -> rusqlite::Result<()> {
    // The new alias can affect historic, already-priced calls and cached fee
    // allocation even though no ledger interval changed.
    if tx.query_row(
        "SELECT EXISTS(SELECT 1 FROM credential_subscription WHERE (provider=?1 OR ?1 IS NULL) AND credential_ref=?2 AND operator='vault')
                OR EXISTS(SELECT 1 FROM account_subscription WHERE ?4<>'' AND account_ref IN (?3,?4) AND operator IS NULL)",
        params![plan.provider, plan.credential_id, plan.account_id, plan.person_id.as_deref().unwrap_or_default()], |row| row.get::<_, bool>(0),
    )? {
        tx.execute("UPDATE pricing_selection_state SET plan_generation=plan_generation+1 WHERE id=1", [])?;
        tx.execute(
            "UPDATE valuation_hour SET state='dirty',revision=revision+1 WHERE kind=0 AND EXISTS (
                 SELECT 1 FROM credential_subscription p WHERE (p.provider=?1 OR ?1 IS NULL) AND p.credential_ref=?2 AND p.operator='vault'
                 AND hour_number BETWEEN p.effective_from_ms/3600000
                      AND COALESCE((p.effective_to_ms-1)/3600000,9223372036854775807)
                UNION ALL
                SELECT 1 FROM account_subscription p
                WHERE ?4<>'' AND p.account_ref IN (?3,?4) AND p.operator IS NULL
                  AND hour_number BETWEEN p.effective_from_ms/3600000
                      AND COALESCE((p.effective_to_ms-1)/3600000,9223372036854775807)
              )", params![plan.provider, plan.credential_id, plan.account_id, plan.person_id.as_deref().unwrap_or_default()],
        )?;
        tx.execute("UPDATE valuation_state SET plan_generation=plan_generation+1 WHERE id=1", [])?;
    }
    Ok(())
}
