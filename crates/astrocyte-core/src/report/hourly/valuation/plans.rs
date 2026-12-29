use super::*;
use crate::sign_in_names::plan_providers;
use crate::subscription::{
    match_plan, vault_fee_is_shadowed, MatchPlan, PlanFilter, PlanLedger, PlanMatch,
};

#[derive(Clone, Debug)]
pub struct PlanRecord {
    pub id: PlanRecordId,
    pub until_ms: Option<i64>,
    pub minor: i64,
    pub exponent: u32,
    pub currency: String,
    pub period: String,
    pub(crate) operator: Option<String>,
    pub opening_account: Option<String>,
}

impl PlanRecord {
    /// Rebuild fee inputs from a plan record reported by another computer.
    pub fn from_share(
        id: PlanRecordId,
        until_ms: Option<i64>,
        (minor, exponent, currency, period): (i64, u32, String, String),
        vault: bool,
        opening_account: Option<String>,
    ) -> Self {
        Self {
            id,
            until_ms,
            minor,
            exponent,
            currency,
            period,
            operator: vault.then(|| crate::vault_plan::VAULT_OPERATOR.into()),
            opening_account,
        }
    }

    pub fn is_vault(&self) -> bool {
        self.operator.as_deref() == Some(crate::vault_plan::VAULT_OPERATOR)
    }

    fn in_force(&self, at: i64) -> bool {
        self.id.effective_from_ms <= at && self.until_ms.is_none_or(|until| at < until)
    }

    pub fn member(&self) -> PlanMember {
        // Keep the account label and cache key of an existing plan when its
        // ledger key moves from an account to a credential.
        let mut id = self.id.clone();
        if let Some(account) = &self.opening_account {
            id.ledger = PlanLedger::Account;
            id.identity.clone_from(account);
        }
        id.into_member()
    }
}

impl MatchPlan for PlanRecord {
    fn operator(&self) -> Option<&str> {
        self.operator.as_deref()
    }

    fn start(&self) -> i64 {
        self.id.effective_from_ms
    }

    fn end(&self) -> Option<i64> {
        self.until_ms
    }
}

impl PlanRecordId {
    pub(super) fn into_member(self) -> PlanMember {
        PlanMember {
            plan: self.provider.clone(),
            plan_account: Some(self.identity.clone()),
            record: Some(self),
        }
    }
}

/// One snapshot of the small subscription ledgers, shared by a build chunk or
/// report. Identity lookup and interval membership never perform per-call SQL.
#[derive(Default)]
pub struct PlanBook {
    pub(crate) records: Vec<PlanRecord>,
    by_identity: BTreeMap<(PlanLedger, String, String), Vec<usize>>,
    aliases: crate::vault_plan::VaultAliases,
}

impl PlanBook {
    pub(super) fn for_origin(
        conn: &Connection,
        origin: crate::usage_origin::Origin,
    ) -> Result<Self, ReportError> {
        match origin {
            crate::usage_origin::Origin::CortexKit => Self::load(conn),
            crate::usage_origin::Origin::Unmanaged => Ok(Self::default()),
        }
    }

    pub fn load(conn: &Connection) -> Result<Self, ReportError> {
        let mut book = Self {
            records: Vec::new(),
            by_identity: BTreeMap::new(),
            aliases: crate::vault_plan::VaultAliases::load(conn)?,
        };
        for ledger in [PlanLedger::Account, PlanLedger::Credential] {
            let opening_account = if ledger == PlanLedger::Credential {
                "account_alias_at_open"
            } else {
                "NULL"
            };
            let mut stmt = conn.prepare(&format!("SELECT {},provider,effective_from_ms,effective_to_ms,recurring_cost_minor,amount_exponent,currency,period,operator,{opening_account} FROM {}", ledger.key_column(), ledger.table()))?;
            let mut rows = stmt.query([])?;
            while let Some(row) = rows.next()? {
                let id = PlanRecordId {
                    ledger,
                    identity: row.get(0)?,
                    provider: row.get(1)?,
                    effective_from_ms: row.get(2)?,
                };
                book.by_identity
                    .entry((ledger, id.provider.clone(), id.identity.clone()))
                    .or_default()
                    .push(book.records.len());
                book.records.push(PlanRecord {
                    id,
                    until_ms: row.get(3)?,
                    minor: row.get(4)?,
                    exponent: row.get(5)?,
                    currency: row.get(6)?,
                    period: row.get(7)?,
                    operator: row.get(8)?,
                    opening_account: row.get(9)?,
                });
            }
        }
        Ok(book)
    }

    pub(super) fn matching(
        &self,
        provider: &str,
        account: Option<&str>,
        payer: Option<&str>,
        at: i64,
    ) -> PlanMember {
        match match_plan(
            account,
            payer,
            |ledger, key, filter| {
                let mut records = self.active(ledger, provider, key, at, filter);
                let first = records.next();
                // The ledger guard normally prevents overlaps. If it was
                // bypassed, valuation must not assign either record's fee.
                if records.next().is_some() {
                    Err(())
                } else {
                    Ok(first)
                }
            },
            |payer, account| Ok(self.aliases.hand_accounts(payer, account)),
            |account| Ok(self.aliases.credentials(provider, account)),
            |account, credential| Ok(self.aliases.person(account, credential)),
        ) {
            Ok(PlanMatch::Found(_, record)) => record.member(),
            Err(()) | Ok(PlanMatch::AmbiguousVault) => PlanMember::non_pool("pool_conflict"),
            Ok(PlanMatch::Missing) => PlanMember::non_pool("none"),
        }
    }

    pub(super) fn fee_is_shadowed(&self, record: &PlanRecord) -> bool {
        if record.id.ledger != PlanLedger::Credential || !record.is_vault() {
            return false;
        }
        let account = record.opening_account.as_deref();
        vault_fee_is_shadowed(record, account, self.hand_aliases(record), |account| {
            self.active(
                PlanLedger::Account,
                &record.id.provider,
                account,
                record.start(),
                PlanFilter::Hand,
            )
            .next()
        })
    }

    pub(super) fn hand_aliases(&self, record: &PlanRecord) -> &[String] {
        record.opening_account.as_deref().map_or(&[], |account| {
            self.aliases.hand_accounts(&record.id.identity, account)
        })
    }

    /// The person of the sign-in that owns a vault plan.
    pub(super) fn owner_person(&self, record: &PlanRecord) -> Option<&str> {
        let sign_in = record
            .is_vault()
            .then_some(&record.id)
            .filter(|id| id.ledger == PlanLedger::Credential)?;
        record
            .opening_account
            .as_deref()
            .or_else(|| self.aliases.current(&sign_in.provider, &sign_in.identity))
            .and_then(|account| self.aliases.person(account, &sign_in.identity))
    }

    pub(super) fn active(
        &self,
        ledger: PlanLedger,
        provider: &str,
        identity: &str,
        at: i64,
        filter: PlanFilter,
    ) -> impl Iterator<Item = &PlanRecord> {
        let accepted = move |record: &PlanRecord| record.in_force(at) && filter.accepts(&record);
        // Only the first name with such a plan counts: the same plan can stand
        // under the vendor's name as well.
        plan_providers(provider)
            .map(|provider| (ledger, provider.to_owned(), identity.to_owned()))
            .filter_map(|key| self.by_identity.get(&key))
            .find(|plans| plans.iter().any(|index| accepted(&self.records[*index])))
            .into_iter()
            .flatten()
            .map(|index| &self.records[*index])
            .filter(move |record| accepted(record))
    }

    pub(super) fn possible_credentials<'a>(
        &'a self,
        provider: &'a str,
        from: i64,
        last: i64,
        account: Option<&str>,
    ) -> impl Iterator<Item = &'a PlanRecord> + 'a {
        let exact_account = account.is_some_and(|id| {
            self.active(PlanLedger::Account, provider, id, from, PlanFilter::Any)
                .any(|record| record.until_ms.is_none_or(|until| last < until))
        });
        let accountless = account.is_none();
        self.records.iter().filter(move |record| {
            record.id.ledger == PlanLedger::Credential
                && !exact_account
                && (accountless || record.is_vault())
                && plan_providers(provider).any(|name| name == record.id.provider)
                && record.id.effective_from_ms <= last
                && record.until_ms.is_none_or(|until| until > from)
        })
    }

    pub(super) fn possible_hand_plans<'a>(
        &'a self,
        provider: &'a str,
        from: i64,
        last: i64,
        account: Option<&'a str>,
    ) -> impl Iterator<Item = &'a PlanRecord> + 'a {
        let account = account.filter(|id| {
            !self
                .active(PlanLedger::Account, provider, id, from, PlanFilter::Any)
                .any(|record| record.until_ms.is_none_or(|until| last < until))
        });
        account
            .into_iter()
            .flat_map(|account| self.aliases.possible_hand_accounts(account))
            .flat_map(move |alias| {
                plan_providers(provider).filter_map(move |provider| {
                    self.by_identity
                        .get(&(PlanLedger::Account, provider.into(), alias.into()))
                })
            })
            .flatten()
            .map(|index| &self.records[*index])
            .filter(move |record| {
                record.operator.is_none()
                    && record.start() <= last
                    && record.until_ms.is_none_or(|until| until > from)
            })
    }
}

#[cfg(test)]
mod sign_in_name_tests;
