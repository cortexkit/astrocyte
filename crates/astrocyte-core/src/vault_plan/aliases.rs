use std::collections::{BTreeMap, BTreeSet};

use rusqlite::{params, Connection, Transaction};

use super::VaultPlan;

/// SQL condition, over one `vault_plan_history` row, that is true when the
/// row's `person_id` and `account_id` name the same sign-in, so a hand plan
/// recorded on either ID also applies to calls under the other.
///
/// A Claude account ID is `<person>:<organization>`: it names the person, and
/// Vault states the part before the colon as `person_id`. Hand plans recorded
/// before Vault changed to that ID form are on the bare person ID, so the two
/// IDs must match each other. A ChatGPT account ID instead names a shared
/// workspace that several people can sign in to, and its `person_id` names one
/// of those people. Treating those as one sign-in would join every seat of the
/// workspace. The rule therefore checks the ID shape, not the provider: the
/// person ID is an alias only when the account ID is exactly the person ID,
/// a colon and a non-empty rest. `person_is_account_alias` is the same rule
/// for values held in Rust; keep the two in step.
macro_rules! person_alias_sql {
    () => {
        "(person_id<>'' AND length(account_id)>length(person_id)+1 \
          AND substr(account_id,1,length(person_id)+1)=person_id||':')"
    };
}
pub(crate) use person_alias_sql;

/// True when `person` and `account` from one Vault sign-in name the same login.
/// This is the rule `person_alias_sql!` applies inside SQL; see it for why.
pub(crate) fn person_is_account_alias(account: &str, person: &str) -> bool {
    !person.is_empty()
        && account
            .strip_prefix(person)
            .and_then(|rest| rest.strip_prefix(':'))
            .is_some_and(|rest| !rest.is_empty())
}

/// The person ID of a listing row when it is an alias of the row's account ID,
/// and an empty string otherwise (absent, empty, or a workspace seat).
fn stated_alias(plan: &VaultPlan) -> &str {
    match (plan.account_id.as_deref(), plan.person_id.as_deref()) {
        (Some(account), Some(person)) if person_is_account_alias(account, person) => person,
        _ => "",
    }
}

/// A report or measurement uses the aliases visible in its store snapshot,
/// not just the ones that had been observed when a call or reading occurred.
#[derive(Debug, Default)]
pub(crate) struct VaultAliases {
    accounts: BTreeMap<String, BTreeMap<String, BTreeSet<String>>>,
    current: BTreeMap<String, BTreeMap<String, (i64, String)>>,
    hand_accounts: BTreeMap<(String, String), Vec<String>>,
    hand_candidates: BTreeMap<String, BTreeSet<String>>,
    /// The person last stated for each sign-in of an account.
    owners: BTreeMap<String, BTreeMap<String, String>>,
    /// The smallest sign-in ever stated for each account and person.
    first_sign_ins: BTreeMap<(String, String), String>,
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
        let mut statement = conn.prepare_cached(concat!(
            "SELECT DISTINCT credential_id,account_id,person_id FROM vault_plan_history WHERE ",
            person_alias_sql!()
        ))?;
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
        let mut statement = conn.prepare_cached(
            "SELECT account_id,credential_id,person_id FROM vault_plan_history
             WHERE person_id<>'' AND account_id<>'' AND source<>'config' ORDER BY history_id",
        )?;
        let mut rows = statement.query([])?;
        while let Some(row) = rows.next()? {
            let (account, credential, person): (String, String, String) =
                (row.get(0)?, row.get(1)?, row.get(2)?);
            let first = aliases
                .first_sign_ins
                .entry((account.clone(), person.clone()))
                .or_insert_with(|| credential.clone());
            if credential < *first {
                first.clone_from(&credential);
            }
            aliases
                .owners
                .entry(account)
                .or_default()
                .insert(credential, person);
        }
        Ok(aliases)
    }

    /// The name of a person's login: a sign-in that stays the same when the
    /// person signs in again.
    pub(crate) fn first_sign_in(&self, account: &str, person: &str) -> Option<&str> {
        self.first_sign_ins
            .get(&(account.into(), person.into()))
            .map(String::as_str)
    }

    /// The person of a sign-in in this account.
    pub(crate) fn person(&self, account: &str, credential: &str) -> Option<&str> {
        self.owners
            .get(account)?
            .get(credential)
            .map(String::as_str)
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
    // A person ID that is not an alias of the account (a workspace seat) adds
    // no alias, so its arrival or change alone invalidates nothing.
    conn.query_row(
        "SELECT (?4<>'config' AND NOT EXISTS(SELECT 1 FROM vault_plan_history
                   WHERE provider IS ?1 AND account_id=?2 AND credential_id=?3 AND source<>'config'))
                OR (?5<>'' AND NOT EXISTS(SELECT 1 FROM vault_plan_history
                   WHERE credential_id=?3 AND account_id=?2 AND person_id=?5))",
        params![plan.provider, plan.account_id, plan.credential_id, plan.source, stated_alias(plan)],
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
        params![plan.provider, plan.credential_id, plan.account_id, stated_alias(plan)], |row| row.get::<_, bool>(0),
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
              )", params![plan.provider, plan.credential_id, plan.account_id, stated_alias(plan)],
        )?;
        tx.execute("UPDATE valuation_state SET plan_generation=plan_generation+1 WHERE id=1", [])?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::vault_plan::append_in_tx;

    const WORKSPACE: &str = "workspace-0001";
    const SEAT: &str = "chatgpt:openai:seat-a";

    fn chatgpt(person: Option<&str>, observed_at_ms: i64) -> VaultPlan {
        VaultPlan {
            credential_id: SEAT.into(),
            provider: Some("openai".into()),
            account_id: Some(WORKSPACE.into()),
            person_id: person.map(str::to_owned),
            plan_tier: Some("team".into()),
            plan_key: Some("openai/team".into()),
            source: "detected".into(),
            effective_from_ms: 0,
            observed_at_ms,
        }
    }

    /// A store with a hand plan on the workspace account and two built
    /// valuation hours, so any coverage invalidation is visible.
    fn store() -> Connection {
        let conn = crate::test_support::conn();
        conn.execute_batch(
            "INSERT INTO account_subscription(account_ref,provider,plan_name,recurring_cost_minor,currency,amount_exponent,period,effective_from_ms)
             VALUES('workspace-0001','openai','business seats',6000,'USD',2,'month',0);
             INSERT INTO valuation_hour(kind,hour_number,state) VALUES(0,0,'built'),(0,1,'built');",
        )
        .unwrap();
        conn
    }

    /// The counters `invalidate_coverage_in_tx` bumps, and each valuation hour.
    fn invalidation(conn: &Connection) -> (i64, i64, Vec<(i64, String)>) {
        let hours = conn
            .prepare("SELECT revision,state FROM valuation_hour ORDER BY hour_number")
            .unwrap()
            .query_map([], |row| Ok((row.get(0)?, row.get(1)?)))
            .unwrap()
            .collect::<rusqlite::Result<_>>()
            .unwrap();
        conn.query_row(
            "SELECT (SELECT plan_generation FROM pricing_selection_state WHERE id=1),
                    (SELECT plan_generation FROM valuation_state WHERE id=1)",
            [],
            |row| Ok((row.get(0)?, row.get(1)?, hours)),
        )
        .unwrap()
    }

    fn append(conn: &mut Connection, plan: &VaultPlan) -> bool {
        let tx = conn.transaction().unwrap();
        let appended = append_in_tx(&tx, plan).unwrap();
        tx.commit().unwrap();
        appended
    }

    fn assert_no_aliases(conn: &Connection, ids: &[&str]) {
        let aliases = VaultAliases::load(conn).unwrap();
        for id in ids {
            assert_eq!(aliases.hand_accounts(SEAT, id), &[] as &[String], "{id}");
            assert_eq!(aliases.possible_hand_accounts(id).count(), 0, "{id}");
            // The hand plan on the workspace must not reach a seat's person ID.
            let hand =
                crate::subscription::hand_plan_for_credential(conn, "openai", SEAT, Some(id), 1);
            assert_eq!(hand.unwrap().is_some(), *id == WORKSPACE, "{id}");
        }
    }

    #[test]
    fn person_alias_rule_matches_only_a_person_prefix_of_the_account() {
        let conn = crate::test_support::conn();
        for (account, person, alias) in [
            ("person:organization", "person", true),
            ("person:org:unit", "person:org", true),
            ("workspace-0001", "user-a", false),
            ("person", "person", false),
            ("person:", "person", false),
            ("person:organization", "", false),
            ("personal:organization", "person", false),
            ("person:organization", "person:organization", false),
            ("person", "person:organization", false),
            ("person%:organization", "person_", false),
        ] {
            assert_eq!(
                person_is_account_alias(account, person),
                alias,
                "{account} {person}"
            );
            let sql: Option<bool> = conn
                .query_row(
                    concat!(
                        "SELECT ",
                        person_alias_sql!(),
                        " FROM (SELECT ?1 AS account_id, ?2 AS person_id)"
                    ),
                    [account, person],
                    |row| row.get(0),
                )
                .unwrap();
            assert_eq!(sql.unwrap_or(false), alias, "SQL: {account} {person}");
        }
    }

    #[test]
    fn chatgpt_person_id_is_no_alias_and_invalidates_no_coverage() {
        let mut conn = store();
        assert!(append(&mut conn, &chatgpt(None, 1)));
        let before = invalidation(&conn);
        let arrived = chatgpt(Some("user-a"), 2);
        assert!(!is_new_alias(&conn, &arrived).unwrap());
        // The person ID is still recorded, but it changes no coverage.
        assert!(append(&mut conn, &arrived));
        assert_eq!(
            crate::vault_plan::latest(&conn, SEAT)
                .unwrap()
                .unwrap()
                .person_id
                .as_deref(),
            Some("user-a")
        );
        assert_eq!(invalidation(&conn), before);
        assert_no_aliases(&conn, &[WORKSPACE, "user-a"]);
    }

    #[test]
    fn chatgpt_first_listing_with_person_id_invalidates_like_one_without() {
        let mut without = store();
        assert!(append(&mut without, &chatgpt(None, 1)));
        let mut with = store();
        assert!(append(&mut with, &chatgpt(Some("user-a"), 1)));
        assert_eq!(invalidation(&with), invalidation(&without));
        assert_no_aliases(&with, &[WORKSPACE, "user-a"]);
    }

    #[test]
    fn chatgpt_relogin_to_another_seat_makes_no_alias_between_people() {
        let mut conn = store();
        assert!(append(&mut conn, &chatgpt(Some("user-a"), 1)));
        let before = invalidation(&conn);
        let relogin = chatgpt(Some("user-b"), 2);
        assert!(!is_new_alias(&conn, &relogin).unwrap());
        assert!(append(&mut conn, &relogin));
        assert_eq!(invalidation(&conn), before);
        assert_no_aliases(&conn, &[WORKSPACE, "user-a", "user-b"]);
    }

    #[test]
    fn absent_person_id_after_a_present_one_changes_nothing() {
        let mut conn = store();
        assert!(append(&mut conn, &chatgpt(Some("user-a"), 1)));
        let before = invalidation(&conn);
        assert!(!append(&mut conn, &chatgpt(None, 2)));
        assert_eq!(invalidation(&conn), before);
        assert_eq!(
            crate::vault_plan::latest(&conn, SEAT)
                .unwrap()
                .unwrap()
                .person_id
                .as_deref(),
            Some("user-a")
        );
    }

    #[test]
    fn claude_person_id_stays_an_alias_and_invalidates_its_hand_plan() {
        let mut conn = crate::test_support::conn();
        conn.execute_batch(
            "INSERT INTO account_subscription(account_ref,provider,plan_name,recurring_cost_minor,currency,amount_exponent,period,effective_from_ms)
             VALUES('person','anthropic','manual',20000,'USD',2,'month',0);
             INSERT INTO valuation_hour(kind,hour_number,state) VALUES(0,0,'built');",
        )
        .unwrap();
        let mut plan = VaultPlan {
            credential_id: "oauth:anthropic:login".into(),
            provider: Some("anthropic".into()),
            account_id: Some("person:organization".into()),
            person_id: None,
            plan_tier: Some("max_20x".into()),
            plan_key: Some("anthropic/max_20x".into()),
            source: "detected".into(),
            effective_from_ms: 0,
            observed_at_ms: 1,
        };
        assert!(append(&mut conn, &plan));
        let before = invalidation(&conn);
        plan.person_id = Some("person".into());
        plan.observed_at_ms = 2;
        assert!(is_new_alias(&conn, &plan).unwrap());
        assert!(append(&mut conn, &plan));
        let after = invalidation(&conn);
        assert_eq!((after.0, after.1), (before.0 + 1, before.1 + 1));
        assert_eq!(after.2, [(before.2[0].0 + 1, "dirty".to_string())]);
        let aliases = VaultAliases::load(&conn).unwrap();
        assert_eq!(
            aliases.hand_accounts("oauth:anthropic:login", "person:organization"),
            ["person"]
        );
        assert_eq!(
            aliases.hand_accounts("oauth:anthropic:login", "person"),
            ["person:organization"]
        );
        assert_eq!(
            aliases
                .possible_hand_accounts("person:organization")
                .collect::<Vec<_>>(),
            ["person"]
        );
    }
}
