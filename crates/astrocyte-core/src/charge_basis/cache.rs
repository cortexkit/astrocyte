use std::collections::BTreeMap;

use rusqlite::{params, Connection, OptionalExtension, Transaction};

use super::{
    sort_and_validate, sort_and_validate_credit_billing, ChargeBasisFacts, VaultAllowance,
    VaultAnswer, VaultBasis, VaultBasisSource, MAX_CATALOG_FACTS,
};
use crate::fact::ChargeBasis;

/// The Credential Vault's answers from its last applied listing, by credential
/// id. A restart loads them so new calls are decided as before the restart
/// until the vault answers again. A row whose basis no longer decodes is left
/// out, as an unknown basis in a listing is.
pub fn load_vault_answers(conn: &Connection) -> Result<BTreeMap<String, VaultAnswer>, String> {
    let mut statement = conn
        .prepare_cached(
            "SELECT credential_id,charge_basis,charge_basis_source,charge_allowance,retired FROM vault_charge_basis_cache",
        )
        .map_err(|error| error.to_string())?;
    let rows = statement
        .query_map([], |row| {
            Ok((
                row.get::<_, String>(0)?,
                row.get::<_, String>(1)?,
                row.get::<_, Option<String>>(2)?,
                row.get::<_, Option<String>>(3)?,
                row.get::<_, bool>(4)?,
            ))
        })
        .map_err(|error| error.to_string())?;
    let mut answers = BTreeMap::new();
    for row in rows {
        let (id, basis, source, allowance, retired) = row.map_err(|error| error.to_string())?;
        let basis = match ChargeBasis::parse(&basis) {
            Some(ChargeBasis::Unknown) | None => continue,
            Some(known) => known,
        };
        let source = source.as_deref().and_then(VaultBasisSource::parse);
        let allowance = allowance
            .filter(|_| basis == ChargeBasis::MeteredApi)
            .and_then(|json| serde_json::from_str::<VaultAllowance>(&json).ok())
            .filter(|value| {
                value.setting.quantity().is_some()
                    && chrono::NaiveDate::parse_from_str(
                        &format!("{}-01", value.first_seen_month),
                        "%Y-%m-%d",
                    )
                    .is_ok()
            });
        answers.insert(
            id,
            VaultAnswer {
                decision: VaultBasis { basis, source },
                allowance,
                retired,
            },
        );
    }
    Ok(answers)
}

/// Replace the saved vault answers with exactly one listing's answers. The
/// caller compares first, so an unchanged listing opens no write.
pub fn replace_vault_answers(
    tx: &Transaction<'_>,
    answers: &BTreeMap<String, VaultAnswer>,
    month: &str,
    listed_at_ms: i64,
) -> Result<(), String> {
    crate::allowance::append_history(tx, answers, month, listed_at_ms)
        .map_err(|error| error.to_string())?;
    tx.execute("DELETE FROM vault_charge_basis_cache", [])
        .map_err(|error| error.to_string())?;
    let mut insert = tx
        .prepare_cached(
            "INSERT INTO vault_charge_basis_cache(credential_id,charge_basis,charge_basis_source,charge_allowance,retired)
             VALUES (?1,?2,?3,?4,?5)",
        )
        .map_err(|error| error.to_string())?;
    for (id, answer) in answers {
        let allowance = answer
            .allowance
            .as_ref()
            .map(serde_json::to_string)
            .transpose()
            .map_err(|error| error.to_string())?;
        insert
            .execute(params![
                id,
                answer.decision.basis.as_str(),
                answer.decision.source.map(VaultBasisSource::as_str),
                allowance,
                answer.retired,
            ])
            .map_err(|error| error.to_string())?;
    }
    Ok(())
}

/// Stop the saved answers that the vault derived from the Model Catalog from
/// deciding calls until its next listing replaces them. See
/// [`VaultAnswer::retire`].
pub(crate) fn retire_vault_answers_in_tx(tx: &Transaction<'_>) -> rusqlite::Result<()> {
    tx.execute(
        "UPDATE vault_charge_basis_cache SET retired=1 WHERE charge_basis_source IS NOT 'override'",
        [],
    )?;
    Ok(())
}

impl ChargeBasisFacts {
    /// Restore the last good facts. Only a missing row means nothing has been loaded.
    pub fn load_cached(conn: &Connection) -> Result<Option<(i64, Self)>, String> {
        let row: Option<(i64, String)> = conn
            .query_row(
                "SELECT rates_version,facts_json FROM charge_basis_cache WHERE id=1",
                [],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .optional()
            .map_err(|error| error.to_string())?;
        let Some((rates_version, json)) = row else {
            return Ok(None);
        };
        let mut facts: Self = serde_json::from_str(&json).map_err(|error| error.to_string())?;
        let entries = facts
            .pairs
            .values()
            .chain(facts.plans.values())
            .flat_map(|group| group.values())
            .map(Vec::len)
            .sum::<usize>();
        if entries.saturating_add(facts.credit_billing.as_ref().map_or(0, Vec::len))
            > MAX_CATALOG_FACTS
        {
            return Err("too many stored charge-basis facts".into());
        }
        sort_and_validate(&mut facts.pairs)
            .map_err(|()| "invalid stored charge-basis pair timeline")?;
        sort_and_validate(&mut facts.plans)
            .map_err(|()| "invalid stored charge-basis plan timeline")?;
        if let Some(entries) = &mut facts.credit_billing {
            sort_and_validate_credit_billing(entries)
                .map_err(|()| "invalid stored credit billing timeline")?;
        }
        Ok(Some((rates_version, facts)))
    }

    /// Replace the cache with decoded facts from a successful catalog read.
    pub fn publish_cached(
        &self,
        tx: &Transaction<'_>,
        rates_version: i64,
        read_at_ms: i64,
    ) -> Result<(), String> {
        let json = serde_json::to_string(self).map_err(|error| error.to_string())?;
        tx.execute(
            "INSERT INTO charge_basis_cache(id,rates_version,read_at_ms,facts_json)
             VALUES(1,?1,?2,?3)
             ON CONFLICT(id) DO UPDATE SET rates_version=excluded.rates_version,
                 read_at_ms=excluded.read_at_ms,facts_json=excluded.facts_json",
            params![rates_version, read_at_ms, json],
        )
        .map_err(|error| error.to_string())?;
        Ok(())
    }
}
