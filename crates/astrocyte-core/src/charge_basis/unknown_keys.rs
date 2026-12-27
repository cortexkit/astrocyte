//! Which API keys this month's calls with an unknown charge basis used, and how
//! many calls each one had.
//!
//! Both reads use the hourly summaries. The ledger itself has no index for this
//! question, and it can hold millions of calls. The summaries cover whole UTC
//! hours, so an hour that a month start or end splits is left out: its calls
//! can't be told apart by month.

use fusiform_protocol::ChargeAuthMethod;
use rusqlite::{params, Connection};

use super::vault_sign_in_method;
use crate::budget_periods::PeriodBounds;
use crate::usage_origin::UNMANAGED_PRODUCERS_SQL;

const HOUR_MS: i64 = 3_600_000;

/// Every column named here is in the summaries' unique index, so this reads no
/// table rows.
fn key_uses_sql() -> String {
    let managed = managed_cells();
    format!(
        "
    SELECT used.auth_selection,used.provider,k.value,p.value FROM (
        SELECT DISTINCT auth_selection,provider FROM summary_cell
        WHERE kind=0 AND hour_number>=?1 AND hour_number<?2
          AND charge_basis=(SELECT value_id FROM summary_value WHERE value='unknown')
          AND {managed}
    ) used
    CROSS JOIN summary_value k ON k.value_id=used.auth_selection
    CROSS JOIN summary_value p ON p.value_id=used.provider"
    )
}

fn managed_cells() -> String {
    // The dictionary reserves 0 for NULL. Resolve the small producer set
    // once while keeping the summary index's covering scan.
    format!(
        "(runner<>0 OR producer NOT IN (SELECT value_id FROM summary_value
              WHERE value IN ({UNMANAGED_PRODUCERS_SQL})))"
    )
}

/// An API key or gateway login, and the provider that calls through it named.
/// The Model Catalog's rules judge a call by its own provider, which can differ
/// from the one in the credential id.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct KeyUse {
    pub credential: String,
    pub provider: Option<String>,
    /// The ids of the two texts in `summary_value`.
    value_ids: (i64, i64),
}

/// The API keys and gateway logins that this month's calls with an unknown
/// basis name as their `auth_selection`.
///
/// Other sign-ins are left out. A plan covers their calls, and only the plan's
/// name is unknown.
pub fn unknown_key_uses(conn: &Connection, month: PeriodBounds) -> rusqlite::Result<Vec<KeyUse>> {
    let (from, to) = whole_hours(month);
    let mut statement = conn.prepare(&key_uses_sql())?;
    let mut rows = statement.query(params![from, to])?;
    let mut uses = Vec::new();
    while let Some(row) = rows.next()? {
        let Some(credential) = row.get::<_, Option<String>>(2)?.filter(|id| is_key(id)) else {
            continue;
        };
        uses.push(KeyUse {
            credential,
            provider: row.get(3)?,
            value_ids: (row.get(0)?, row.get(1)?),
        });
    }
    Ok(uses)
}

/// This month's calls with an unknown basis for each of `uses`, in their order.
pub fn count_unknown_calls(
    conn: &Connection,
    month: PeriodBounds,
    uses: &[KeyUse],
) -> rusqlite::Result<Vec<i64>> {
    let mut calls = vec![0; uses.len()];
    if uses.is_empty() {
        return Ok(calls);
    }
    let (from, to) = whole_hours(month);
    let mut statement = conn.prepare(&count_sql(uses))?;
    let mut rows = statement.query(params![from, to])?;
    while let Some(row) = rows.next()? {
        let value_ids = (row.get(0)?, row.get(1)?);
        if let Some(index) = uses.iter().position(|key| key.value_ids == value_ids) {
            calls[index] = row.get(2)?;
        }
    }
    Ok(calls)
}

fn count_sql(uses: &[KeyUse]) -> String {
    let pairs: Vec<_> = uses
        .iter()
        .map(|key| format!("({},{})", key.value_ids.0, key.value_ids.1))
        .collect();
    let managed = managed_cells();
    format!(
        "SELECT auth_selection,provider,SUM(json_extract(payload,'$.events')) FROM summary_cell
         WHERE kind=0 AND hour_number>=?1 AND hour_number<?2
           AND charge_basis=(SELECT value_id FROM summary_value WHERE value='unknown')
           AND {managed}
           AND (auth_selection,provider) IN (VALUES {})
         GROUP BY auth_selection,provider",
        pairs.join(",")
    )
}

fn is_key(credential: &str) -> bool {
    matches!(
        vault_sign_in_method(credential),
        Some(ChargeAuthMethod::APIKEY | ChargeAuthMethod::GATEWAY)
    )
}

/// The UTC hours that lie completely inside the period, as a half-open range.
fn whole_hours(period: PeriodBounds) -> (i64, i64) {
    let first =
        period.start_ms.div_euclid(HOUR_MS) + i64::from(period.start_ms.rem_euclid(HOUR_MS) != 0);
    (first, period.resets_at_ms.div_euclid(HOUR_MS))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn plan(conn: &Connection, sql: &str) -> Vec<String> {
        conn.prepare(&format!("EXPLAIN QUERY PLAN {sql}"))
            .unwrap()
            .query_map(params![0, 720], |row| row.get(3))
            .unwrap()
            .collect::<rusqlite::Result<_>>()
            .unwrap()
    }

    #[test]
    fn unknown_payer_queries_search_the_summaries_by_hour_range() {
        let conn = crate::test_support::conn();
        let uses = [(1, 2), (3, 4)].map(|value_ids| KeyUse {
            credential: "apikey:nano-gpt".into(),
            provider: None,
            value_ids,
        });
        for (sql, access) in [
            (key_uses_sql().as_str(), "USING COVERING INDEX"),
            (&count_sql(&uses), "USING INDEX"),
        ] {
            let steps = plan(&conn, sql);
            let cells: Vec<_> = steps
                .iter()
                .filter(|step| step.contains("summary_cell"))
                .collect();
            assert_eq!(cells.len(), 1, "{steps:?}");
            assert!(
                cells[0].starts_with(&format!("SEARCH summary_cell {access}")),
                "{steps:?}"
            );
            assert!(
                cells[0].ends_with("(kind=? AND hour_number>? AND hour_number<?)"),
                "{steps:?}"
            );
        }
    }

    #[test]
    fn unknown_payer_month_leaves_out_a_split_hour() {
        let zone = |name: &str| name.parse::<chrono_tz::Tz>().unwrap();
        let january = 1_767_340_800_000;
        let hours = |name| {
            let month = crate::budget_periods::BudgetPeriods::at(january, zone(name))
                .unwrap()
                .month;
            let (from, to) = whole_hours(month);
            (
                from * HOUR_MS - month.start_ms,
                month.resets_at_ms - to * HOUR_MS,
            )
        };
        assert_eq!(hours("Europe/Madrid"), (0, 0));
        // India is five and a half hours ahead, so both ends are at half past.
        assert_eq!(hours("Asia/Kolkata"), (HOUR_MS / 2, HOUR_MS / 2));
    }

    #[test]
    fn unknown_payer_prompt_and_counts_ignore_unmanaged_calls() {
        use crate::report::hourly::SummaryMaintenance;
        let mut conn = crate::test_support::conn();
        let at = HOUR_MS + 1;
        for (reference, runner, credential) in [
            ("managed", Some("thalamus"), "apikey:nano-gpt"),
            ("unmanaged", None, "apikey:nano-gpt"),
            ("outside-only", None, "apikey:openai"),
        ] {
            let mut request: crate::ingest::EventRecordRequest = serde_json::from_value(serde_json::json!({
                "producer":"pi", "producer_ref":reference, "occurred_at_ms":at,
                "provider":"openai", "auth_selection":credential, "charge_basis":"unknown",
                "measurements":[{"role":"input","unit":"token","kind":"billed","source":"fixture","quantity_units":1,"quantity_exponent":0}]
            })).unwrap();
            request.runner = runner.map(str::to_owned);
            crate::ingest::record_event(&mut conn, &request, at).unwrap();
        }
        let mut maintenance = SummaryMaintenance::default();
        for _ in 0..8 {
            let now = crate::test_support::AFTER_EVERY_HOUR_MS;
            if maintenance.read_chunk(&conn, now).unwrap() {
                let tx = conn.transaction().unwrap();
                maintenance.publish(&tx, now).unwrap();
                tx.commit().unwrap();
            }
        }
        let month = crate::budget_periods::BudgetPeriods::at(at, chrono_tz::UTC)
            .unwrap()
            .month;
        let uses = unknown_key_uses(&conn, month).unwrap();
        assert_eq!(uses.len(), 1);
        assert_eq!(uses[0].credential, "apikey:nano-gpt");
        assert_eq!(count_unknown_calls(&conn, month, &uses).unwrap(), [1]);
    }
}
