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
        "SELECT amount,unit,effective_month FROM vault_allowance_history WHERE credential_id=?1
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
        let previous = latest
            .query_row([&id], |row| Ok((setting(row)?, row.get::<_, String>(2)?)))
            .optional()?;
        let current = previous.as_ref().and_then(|(current, _)| current.as_ref());
        if current.map(|s| (&*s.amount, &*s.unit)) != next {
            let (amount, unit) = next.unzip();
            // `settings_at` prefers the entry written last in every month from the
            // entry's own. Under a clock that runs behind, this one would also
            // replace the months before the previous entry.
            let earliest = match previous {
                Some((_, since)) if since.as_str() > month => match newest_month(tx)? {
                    // The clock ran ahead when the previous entry was written.
                    // Waiting for its month could take years.
                    Some(newest) => since.min(newest),
                    None => since,
                },
                _ => month.to_owned(),
            };
            let month = month.max(earliest.as_str());
            insert.execute(params![id, month, amount, unit, listed_at_ms])?;
        }
    }
    Ok(())
}

/// The month of the newest recorded call, or the next one if the call was made on
/// the month's last day, where the month may have changed in another time zone.
fn newest_month(conn: &Connection) -> rusqlite::Result<Option<String>> {
    conn.query_row(
        "SELECT strftime('%Y-%m',MAX(occurred_at_ms)/1000+86400,'unixepoch') FROM usage_event",
        [],
        |row| row.get(0),
    )
}

pub(crate) fn settings_at(
    conn: &Connection,
    month: &str,
) -> rusqlite::Result<BTreeMap<String, Setting>> {
    // The newest entry is the one written last, as `append_history` takes it. The
    // month and the time of an entry come from a clock that can be set back.
    let mut stmt = conn.prepare_cached(
        "SELECT h.amount,h.unit,h.credential_id FROM vault_allowance_history h
         WHERE h.amount IS NOT NULL AND h.rowid=(
             SELECT MAX(old.rowid) FROM vault_allowance_history old
             WHERE old.credential_id=h.credential_id AND old.effective_month<=?1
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
    use crate::charge_basis::{replace_vault_answers, VaultAllowance, VaultBasis};
    use crate::fact::ChargeBasis;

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

    fn answer(allowance: Option<&str>) -> VaultAnswer {
        VaultAnswer {
            decision: VaultBasis {
                basis: ChargeBasis::MeteredApi,
                source: None,
            },
            allowance: allowance.map(|amount| VaultAllowance {
                setting: Setting {
                    amount: amount.into(),
                    unit: "request".into(),
                },
                provider: None,
                first_seen_month: "2025-03".into(),
            }),
            retired: false,
        }
    }

    fn list(conn: &mut Connection, allowance: Option<&str>, month: &str, at_ms: i64) {
        let answers = BTreeMap::from([("key".to_string(), answer(allowance))]);
        let tx = conn.transaction().unwrap();
        replace_vault_answers(&tx, &answers, month, at_ms).unwrap();
        tx.commit().unwrap();
    }

    /// A computer started with its clock years behind, and the vault listed a new
    /// allowance before the clock was corrected.
    #[test]
    fn an_allowance_listed_under_an_old_clock_leaves_past_months_alone() {
        let mut conn = crate::test_support::conn();
        for (amount, month, at_ms) in [
            ("10", "2025-01", 100),
            ("20", "2025-03", 300),
            ("30", "2015-01", 1),
            ("30", "2025-04", 400),
            ("40", "2025-05", 500),
        ] {
            list(&mut conn, Some(amount), month, at_ms);
        }
        for (month, expected) in [
            ("2015-01", None),
            ("2025-01", Some("10")),
            ("2025-02", Some("10")),
            ("2025-03", Some("30")),
            ("2025-04", Some("30")),
            ("2025-05", Some("40")),
        ] {
            let settings = settings_at(&conn, month).unwrap();
            let amount = settings.get("key").map(|setting| setting.amount.as_str());
            assert_eq!(amount, expected, "{month}");
        }
    }

    /// The clock ran years ahead when the vault listed an allowance. Later changes
    /// still count from the month in which they are made.
    #[test]
    fn an_allowance_listed_under_a_clock_ahead_does_not_hold_later_ones_back() {
        let mut conn = crate::test_support::conn();
        conn.execute(
            "INSERT INTO usage_event(event_id,producer,producer_ref,occurred_at_ms,recorded_at_ms,charge_basis)
             VALUES('call','fixture','call',1796428800000,1,'metered_api')", // 5 December 2026
            [],
        )
        .unwrap();
        for (amount, month, at_ms) in [
            (Some("10"), "2026-11", 100),
            (Some("20"), "2035-01", 900),
            (Some("30"), "2026-12", 200),
            (None, "2027-02", 300),
        ] {
            list(&mut conn, amount, month, at_ms);
        }
        for (month, expected) in [
            ("2026-11", Some("10")),
            ("2026-12", Some("30")),
            ("2027-01", Some("30")),
            ("2027-02", None),
            ("2035-01", None),
        ] {
            let settings = settings_at(&conn, month).unwrap();
            let amount = settings.get("key").map(|setting| setting.amount.as_str());
            assert_eq!(amount, expected, "{month}");
        }
    }

    /// The clock was set back before the allowance was removed, within a month
    /// and across the end of one. The entry written last counts.
    #[test]
    fn an_allowance_removed_after_the_clock_was_set_back_stays_removed() {
        for (month, at_ms) in [("2025-03", 400), ("2025-02", 400)] {
            let mut conn = crate::test_support::conn();
            list(&mut conn, Some("10"), "2025-03", 500);
            list(&mut conn, None, month, at_ms);
            let entries: i64 = conn
                .query_row("SELECT COUNT(*) FROM vault_allowance_history", [], |row| {
                    row.get(0)
                })
                .unwrap();
            assert_eq!(entries, 2);
            assert_eq!(settings_at(&conn, "2025-03").unwrap(), BTreeMap::new());
        }
    }
}
