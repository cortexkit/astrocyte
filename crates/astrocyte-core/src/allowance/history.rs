use std::collections::{BTreeMap, BTreeSet};

use rusqlite::{params, Connection, OptionalExtension, Transaction};

use super::Setting;
use crate::charge_basis::VaultAnswer;

pub(crate) fn append_history(
    tx: &Transaction<'_>,
    answers: &BTreeMap<String, VaultAnswer>,
    month: &str,
    listed_at_ms: i64,
) -> rusqlite::Result<()> {
    let mut ids = tx.prepare_cached(
        "SELECT credential_id FROM vault_charge_basis_cache WHERE charge_allowance IS NOT NULL",
    )?;
    let mut ids = ids
        .query_map([], |row| row.get::<_, String>(0))?
        .collect::<rusqlite::Result<BTreeSet<_>>>()?;
    ids.extend(
        answers
            .iter()
            .filter_map(|(id, answer)| answer.allowance.as_ref().map(|_| id.clone())),
    );
    let mut latest = tx.prepare_cached(
        "SELECT amount,unit FROM vault_allowance_history WHERE credential_id=?1
         ORDER BY rowid DESC LIMIT 1",
    )?;
    let mut insert = tx.prepare_cached(
        "INSERT INTO vault_allowance_history(credential_id,effective_month,amount,unit,recorded_at_ms)
         VALUES (?1,?2,?3,?4,?5)",
    )?;
    for id in ids {
        let next = answers
            .get(&id)
            .and_then(|answer| answer.allowance.as_ref())
            .map(|allowance| (&*allowance.setting.amount, &*allowance.setting.unit));
        let current = latest.query_row([&id], setting).optional()?.flatten();
        if current.as_ref().map(|s| (&*s.amount, &*s.unit)) != next {
            let (amount, unit) = next.unzip();
            insert.execute(params![id, month, amount, unit, listed_at_ms])?;
        }
    }
    Ok(())
}

pub(crate) fn settings_at(
    conn: &Connection,
    month: &str,
) -> rusqlite::Result<BTreeMap<String, Setting>> {
    let mut stmt = conn.prepare_cached(
        "SELECT h.amount,h.unit,h.credential_id FROM vault_allowance_history h
         WHERE h.amount IS NOT NULL AND h.rowid=(
             SELECT old.rowid FROM vault_allowance_history old
             WHERE old.credential_id=h.credential_id AND old.effective_month<=?1
             ORDER BY old.effective_month DESC,old.recorded_at_ms DESC,old.rowid DESC LIMIT 1
         )",
    )?;
    let mut rows = stmt.query([month])?;
    let mut settings = BTreeMap::new();
    while let Some(row) = rows.next()? {
        if let Some(setting) = setting(row)?.filter(|setting| setting.quantity().is_some()) {
            settings.insert(row.get(2)?, setting);
        }
    }
    Ok(settings)
}

fn setting(row: &rusqlite::Row<'_>) -> rusqlite::Result<Option<Setting>> {
    let (amount, unit) = (
        row.get::<_, Option<String>>(0)?,
        row.get::<_, Option<String>>(1)?,
    );
    Ok(amount
        .zip(unit)
        .map(|(amount, unit)| Setting { amount, unit }))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn allowance_history_keeps_old_months_and_prefers_the_last_listing_in_a_month() {
        let conn = crate::test_support::conn();
        conn.execute_batch(
            "INSERT INTO vault_allowance_history VALUES
                ('key','2025-01','10','request',1),
                ('key','2025-03','2.50','usd',2),
                ('key','2025-03','3.00','usd',3),
                ('key','2025-04',NULL,NULL,4)",
        )
        .unwrap();
        for (month, expected) in [
            ("2024-12", None),
            ("2025-01", Some(("10", "request"))),
            ("2025-02", Some(("10", "request"))),
            ("2025-03", Some(("3.00", "usd"))),
            ("2025-04", None),
        ] {
            let settings = settings_at(&conn, month).unwrap();
            assert_eq!(
                settings
                    .get("key")
                    .map(|s| (s.amount.as_str(), s.unit.as_str())),
                expected
            );
        }
    }
}
