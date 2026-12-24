//! Which sign-ins the vault holds, and which accounts several people share.
//!
//! The plan history keeps the newest row of every sign-in it ever saw. That is
//! right for plans, but the people of an account are those who are signed in:
//! an account that passed from one person to another never had two at once.

use std::collections::{BTreeMap, BTreeSet};

use rusqlite::{params, Connection, Transaction};

use super::VaultPlan;

/// When the vault held the sign-ins of accounts that had several people.
#[derive(Debug, Default)]
pub(crate) struct Presence {
    /// The first listing of each. A plan can have begun long before its person
    /// signed in here, so its start says nothing about who was signed in.
    first_listed: BTreeMap<String, i64>,
    /// The first listing without it, for each that the vault lacks now.
    absent_since: BTreeMap<String, i64>,
}

impl Presence {
    /// Reads only accounts whose history names several people. For all others
    /// nothing depends on who is signed in.
    pub(crate) fn load(conn: &Connection) -> rusqlite::Result<Self> {
        let mut presence = Self::default();
        let mut statement = conn.prepare_cached(
            "SELECT h.credential_id,min(h.observed_at_ms),
                    (SELECT a.since_ms FROM vault_credential_absent a WHERE a.credential_id=h.credential_id)
             FROM vault_plan_history h WHERE h.source<>'config' AND h.account_id IN (
                 SELECT account_id FROM vault_plan_history
                 WHERE person_id<>'' AND account_id<>'' AND source<>'config'
                 GROUP BY account_id HAVING count(DISTINCT person_id)>1)
             GROUP BY h.credential_id",
        )?;
        let mut rows = statement.query([])?;
        while let Some(row) = rows.next()? {
            let credential: String = row.get(0)?;
            if let Some(since) = row.get(2)? {
                presence.absent_since.insert(credential.clone(), since);
            }
            presence.first_listed.insert(credential, row.get(1)?);
        }
        Ok(presence)
    }

    pub(crate) fn stated_now(&self, credential: &str) -> bool {
        !self.absent_since.contains_key(credential)
    }

    pub(crate) fn stated_at(&self, credential: &str, at_ms: i64) -> bool {
        self.first_listed
            .get(credential)
            .is_none_or(|&first| at_ms >= first)
            && self
                .absent_since
                .get(credential)
                .is_none_or(|&since| at_ms < since)
    }

    /// The instants strictly between the two at which a sign-in came or went.
    pub(crate) fn changes_between(&self, from: i64, to: i64) -> impl Iterator<Item = i64> + '_ {
        self.first_listed
            .values()
            .chain(self.absent_since.values())
            .copied()
            .filter(move |at| *at > from && *at < to)
    }
}

/// The accounts for which the stated sign-ins name two or more people. One
/// person's several sign-ins, or sign-ins that name nobody, don't share one.
pub(crate) fn shared_accounts(
    plans: &[VaultPlan],
    stated: impl Fn(&str) -> bool,
) -> BTreeSet<String> {
    let mut people = BTreeMap::<&str, BTreeSet<&str>>::new();
    for plan in plans.iter().filter(|plan| plan.source != "config") {
        if let (Some(account), Some(person)) = (&plan.account_id, plan.person()) {
            if stated(&plan.credential_id) {
                people.entry(account).or_default().insert(person);
            }
        }
    }
    people
        .into_iter()
        .filter(|(_, people)| people.len() > 1)
        .map(|(account, _)| account.to_owned())
        .collect()
}

const ABSENT_SQL: &str = "SELECT DISTINCT credential_id FROM vault_plan_history h
     WHERE credential_id<>'' AND NOT EXISTS (SELECT 1 FROM json_each(?1) WHERE value=h.credential_id)
       AND NOT EXISTS (SELECT 1 FROM vault_credential_absent a WHERE a.credential_id=h.credential_id)";
const RETURNED_SQL: &str = "SELECT credential_id FROM vault_credential_absent a
     WHERE EXISTS (SELECT 1 FROM json_each(?1) WHERE value=a.credential_id)";

fn json(listed: &BTreeSet<String>) -> rusqlite::Result<String> {
    serde_json::to_string(listed)
        .map_err(|error| rusqlite::Error::ToSqlConversionFailure(Box::new(error)))
}

/// Whether an applied listing with these sign-ins changes which are absent.
pub fn presence_differs(conn: &Connection, listed: &BTreeSet<String>) -> rusqlite::Result<bool> {
    let listed = json(listed)?;
    for sql in [RETURNED_SQL, ABSENT_SQL] {
        if conn.prepare_cached(sql)?.exists([&listed])? {
            return Ok(true);
        }
    }
    Ok(false)
}

/// Records which sign-ins an applied listing lacks, and since when. Only a
/// listing that was read completely may be passed: a failed read says nothing
/// about who is signed in.
pub fn note_listing_in_tx(
    tx: &Transaction<'_>,
    listed: &BTreeSet<String>,
    listed_at_ms: i64,
) -> rusqlite::Result<()> {
    let listed = json(listed)?;
    tx.execute(
        &format!("DELETE FROM vault_credential_absent WHERE credential_id IN ({RETURNED_SQL})"),
        [&listed],
    )?;
    tx.execute(
        &format!(
            "INSERT INTO vault_credential_absent(credential_id,since_ms)
             SELECT credential_id,?2 FROM ({ABSENT_SQL})"
        ),
        params![listed, listed_at_ms.max(0)],
    )?;
    Ok(())
}
