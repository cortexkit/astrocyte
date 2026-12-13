use super::*;
use crate::subscription::PlanLedger;

pub(crate) struct PlanRecord {
    pub id: PlanRecordId,
    pub until_ms: Option<i64>,
    pub minor: i64,
    pub exponent: u32,
    pub currency: String,
    pub period: String,
    is_vault: bool,
    opening_account: Option<String>,
}

impl PlanRecord {
    pub(super) fn member(&self) -> PlanMember {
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

impl PlanRecordId {
    pub(super) fn into_member(self) -> PlanMember {
        PlanMember {
            plan: self.provider.clone(),
            plan_account: Some(self.identity.clone()),
            record: Some(self),
        }
    }
}

fn unique_member<'a>(mut records: impl Iterator<Item = &'a PlanRecord>) -> Option<PlanMember> {
    let first = records.next()?;
    Some(if records.next().is_some() {
        PlanMember::non_pool("pool_conflict")
    } else {
        first.member()
    })
}

/// One snapshot of the small subscription ledgers, shared by a build chunk or
/// report. Identity lookup and interval membership never perform per-call SQL.
pub struct PlanBook {
    pub(crate) records: Vec<PlanRecord>,
    by_identity: BTreeMap<(PlanLedger, String, String), Vec<usize>>,
    aliases: crate::vault_plan::VaultAliases,
}

impl PlanBook {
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
                    is_vault: row.get::<_, Option<String>>(8)?.as_deref()
                        == Some(crate::vault_plan::VAULT_OPERATOR),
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
        if let Some(account) = account.filter(|account| !account.is_empty()) {
            if let Some(found) =
                unique_member(self.active(PlanLedger::Account, provider, account, at))
            {
                return found;
            }
        }
        if let Some(payer) = payer.filter(|payer| !payer.is_empty()) {
            if let Some(found) = unique_member(
                self.active(PlanLedger::Credential, provider, payer, at)
                    .filter(|record| account.is_none() || record.is_vault),
            ) {
                return found;
            }
        }
        let aliases = account
            .filter(|account| !account.is_empty())
            .into_iter()
            .flat_map(|account| self.aliases.credentials(provider, account))
            .flat_map(|credential| self.active(PlanLedger::Credential, provider, credential, at))
            .filter(|record| record.is_vault);
        unique_member(aliases).unwrap_or_else(|| PlanMember::non_pool("none"))
    }

    pub(super) fn active(
        &self,
        ledger: PlanLedger,
        provider: &str,
        identity: &str,
        at: i64,
    ) -> impl Iterator<Item = &PlanRecord> {
        self.by_identity
            .get(&(ledger, provider.into(), identity.into()))
            .into_iter()
            .flatten()
            .map(|index| &self.records[*index])
            .filter(move |record| {
                record.id.effective_from_ms <= at && record.until_ms.is_none_or(|until| at < until)
            })
    }

    pub(super) fn possible_credentials<'a>(
        &'a self,
        provider: &'a str,
        from: i64,
        last: i64,
        account: Option<&str>,
    ) -> impl Iterator<Item = &'a PlanRecord> + 'a {
        let exact_account = account.is_some_and(|id| {
            self.active(PlanLedger::Account, provider, id, from)
                .any(|record| record.until_ms.is_none_or(|until| last < until))
        });
        let accountless = account.is_none();
        self.records.iter().filter(move |record| {
            record.id.ledger == PlanLedger::Credential
                && !exact_account
                && (accountless || record.is_vault)
                && record.id.provider == provider
                && record.id.effective_from_ms <= last
                && record.until_ms.is_none_or(|until| until > from)
        })
    }
}
