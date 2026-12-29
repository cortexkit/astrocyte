use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use chrono::{Datelike, Months};
use chrono_tz::Tz;
use rusqlite::{params, Connection};
use serde::{Deserialize, Serialize};
use serde_json::Value;

use super::super::{midnight, MAX_KEYS, MAX_MONTHS};
use super::{decode_object, history, json_string_bytes, Error, Month, ReportError};
use crate::allowance::{measured_quantity, Days, Setting};
use crate::calendar::local_date;
use crate::usage_origin::{event_sql, Origin};

#[cfg(test)]
mod tests;
mod wire;
#[cfg(test)]
mod wire_tests;

#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
pub struct EvidenceRequest {
    #[serde(serialize_with = "super::serialize_zone")]
    time_zone: Tz,
    first: Month,
    last: Month,
    credentials: Credentials,
    #[serde(skip)]
    month_count: usize,
}

#[derive(Clone, Debug, Eq, PartialEq)]
struct Credentials(Arc<[Arc<str>]>);

impl Serialize for Credentials {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.collect_seq(self.0.iter().map(AsRef::<str>::as_ref))
    }
}

#[derive(Debug, Eq, PartialEq)]
pub enum EvidenceState {
    Unused,
    Missing,
    Removed,
    Active { setting: Arc<Setting>, days: Days },
}

/// States are dense within one bounded request. The credential references are
/// stored once, in the request, rather than repeated per month or usage day.
#[derive(Debug, Eq, PartialEq)]
pub struct Evidence {
    request: EvidenceRequest,
    entries: Vec<Vec<EvidenceState>>,
}

impl Evidence {
    pub fn request(&self) -> &EvidenceRequest {
        &self.request
    }

    pub fn months(&self) -> impl Iterator<Item = (Month, &[EvidenceState])> + '_ {
        std::iter::successors(Some(self.request.first), |month| month.next())
            .zip(self.entries.iter().map(Vec::as_slice))
    }

    pub(super) fn states(&self, index: usize) -> &[EvidenceState] {
        &self.entries[index]
    }
}

impl EvidenceRequest {
    pub fn new(
        time_zone: Tz,
        first: Month,
        last: Month,
        credentials: Vec<String>,
        credential_byte_limit: usize,
    ) -> Result<Self, Error> {
        let month_count = first
            .months_through(last)
            .filter(|&count| u32::try_from(count).is_ok_and(|count| count <= MAX_MONTHS))
            .ok_or(Error::Invalid(
                "shared allowance evidence needs 1 to 14 months",
            ))?;
        if !(1..=MAX_KEYS).contains(&credentials.len()) {
            return Err(Error::Invalid(
                "shared allowance evidence needs 1 to 64 credentials",
            ));
        }
        let mut seen = BTreeSet::new();
        let mut bytes = 0_usize;
        for credential in &credentials {
            if credential.is_empty() || !seen.insert(credential.as_str()) {
                return Err(Error::Invalid(
                    "shared allowance evidence needs distinct credentials",
                ));
            }
            bytes = json_string_bytes(credential)
                .and_then(|length| length.checked_mul(month_count))
                .and_then(|length| bytes.checked_add(length))
                .filter(|&length| length <= credential_byte_limit)
                .ok_or(Error::TooLarge)?;
        }
        Ok(Self::planned(
            time_zone,
            first,
            last,
            credentials.into_iter().map(Arc::from).collect(),
        ))
    }

    /// From the planner, which has already checked the candidate and wire budgets.
    pub(super) fn planned(
        time_zone: Tz,
        first: Month,
        last: Month,
        credentials: Vec<Arc<str>>,
    ) -> Self {
        Self {
            time_zone,
            first,
            last,
            credentials: Credentials(credentials.into()),
            month_count: first.months_through(last).expect("planned evidence span"),
        }
    }

    /// Decode the evidence-specific members after validating the common share members.
    pub fn decode(value: Value, credential_byte_limit: usize) -> Result<Self, Error> {
        #[derive(Deserialize)]
        #[serde(deny_unknown_fields)]
        struct Wire {
            time_zone: String,
            first: Month,
            last: Month,
            credentials: Vec<String>,
        }
        let Wire {
            time_zone,
            first,
            last,
            credentials,
        } = decode_object(value)?;
        Self::new(
            super::parse_zone(&time_zone)?,
            first,
            last,
            credentials,
            credential_byte_limit,
        )
    }

    pub fn time_zone(&self) -> Tz {
        self.time_zone
    }

    pub fn first(&self) -> Month {
        self.first
    }

    pub fn last(&self) -> Month {
        self.last
    }

    pub fn credentials(&self) -> &[Arc<str>] {
        &self.credentials.0
    }

    pub fn read(&self, conn: &Connection) -> Result<Evidence, Error> {
        if !conn.is_autocommit() {
            return self.read_snapshot(conn);
        }
        let snapshot = conn.unchecked_transaction()?;
        let evidence = self.read_snapshot(&snapshot)?;
        snapshot.commit()?;
        Ok(evidence)
    }

    fn read_snapshot(&self, conn: &Connection) -> Result<Evidence, Error> {
        let mut cells: Vec<Vec<_>> = (0..self.month_count)
            .map(|_| {
                (0..self.credentials().len())
                    .map(|_| Cell::default())
                    .collect()
            })
            .collect();
        let credentials = serde_json::to_string(&self.credentials)
            .map_err(|_| ReportError::Integrity("cannot encode shared allowance credentials"))?;
        self.read_settings(conn, &credentials, &mut cells)?;
        self.read_usage(conn, &credentials, &mut cells)?;
        let entries = cells
            .into_iter()
            .map(|month| {
                month
                    .into_iter()
                    .map(|cell| {
                        if cell.used {
                            cell.state
                        } else {
                            EvidenceState::Unused
                        }
                    })
                    .collect()
            })
            .collect();
        Ok(Evidence {
            request: self.clone(),
            entries,
        })
    }

    fn read_settings(
        &self,
        conn: &Connection,
        credentials: &str,
        cells: &mut [Vec<Cell>],
    ) -> Result<(), Error> {
        let slots = self.slots();
        let mut stmt = conn.prepare_cached(
            "SELECT credential_id,effective_month,amount,unit,rowid FROM vault_allowance_history
             WHERE credential_id IN (SELECT value FROM json_each(?2)) AND effective_month<=?1
             ORDER BY credential_id ASC,effective_month ASC,rowid DESC",
        )?;
        let rows = stmt.query(params![self.last.to_string(), credentials])?;
        history::segments(rows, self.last, |row, end| {
            let first = row.first.max(self.first);
            if end < first {
                return Ok(());
            }
            let setting = row.setting()?.map(Arc::new);
            let slot = slots[&*row.credential];
            let from = self
                .month_index(first)
                .expect("intersected evidence months");
            let to = self
                .month_index(end)
                .expect("history is bounded by the last month");
            for month in &mut cells[from..=to] {
                month[slot].state = match &setting {
                    Some(setting) => EvidenceState::Active {
                        setting: Arc::clone(setting),
                        days: Days::new(),
                    },
                    None => EvidenceState::Removed,
                };
            }
            Ok(())
        })
    }

    fn read_usage(
        &self,
        conn: &Connection,
        credentials: &str,
        cells: &mut [Vec<Cell>],
    ) -> Result<(), Error> {
        let start = midnight(self.time_zone, self.first.start())?;
        // A clock change can bring back the last day after the next month's
        // first midnight. Get those calls too, then classify by local date.
        let after = self
            .last
            .start()
            .checked_add_months(Months::new(1))
            .and_then(|next| next.succ_opt())
            .ok_or(ReportError::Calendar)?;
        let end = midnight(self.time_zone, after)?;
        let mut stmt = conn.prepare_cached(&usage_sql())?;
        let mut rows = stmt.query(params![start, end, credentials])?;
        while let Some(row) = rows.next()? {
            let at = row.get(1)?;
            let date = local_date(at, self.time_zone).ok_or(ReportError::Calendar)?;
            let Some(month) = Month::containing(date).and_then(|month| self.month_index(month))
            else {
                continue;
            };
            let slot = usize::try_from(row.get::<_, i64>(0)?).map_err(|_| {
                ReportError::Integrity("invalid allowance evidence credential index")
            })?;
            let cell = cells[month].get_mut(slot).ok_or(ReportError::Integrity(
                "invalid allowance evidence credential index",
            ))?;
            cell.used = true;
            let EvidenceState::Active { setting, days } = &mut cell.state else {
                continue;
            };
            let unit: Option<&str> =
                match row.get_ref(2)? {
                    rusqlite::types::ValueRef::Null => None,
                    value => Some(value.as_str().map_err(|_| {
                        ReportError::Integrity("invalid recorded measurement unit")
                    })?),
                };
            let amount = match unit {
                None => continue,
                Some(_) if setting.unit == "usd" => {
                    let nanos = row.get::<_, Option<i64>>(5)?.map(i128::from);
                    measured_quantity("usd", None, nanos)
                }
                Some(unit) if unit == setting.unit => {
                    let measured = row.get::<_, Option<i64>>(3)?.zip(row.get(4)?);
                    measured_quantity(unit, measured, None)
                }
                Some(_) => continue,
            }
            .map_err(ReportError::Allowance)?;
            if amount > 0 {
                add_quantity(days.entry(date.day()).or_default(), amount)?;
                add_quantity(&mut cell.total, amount)?;
            }
        }
        Ok(())
    }

    fn slots(&self) -> BTreeMap<&str, usize> {
        self.credentials()
            .iter()
            .map(AsRef::as_ref)
            .enumerate()
            .map(|(slot, credential)| (credential, slot))
            .collect()
    }

    fn month_index(&self, month: Month) -> Option<usize> {
        (month <= self.last).then_some(())?;
        self.first.months_through(month)?.checked_sub(1)
    }
}

struct Cell {
    used: bool,
    state: EvidenceState,
    total: i128,
}

impl Default for Cell {
    fn default() -> Self {
        Self {
            used: false,
            state: EvidenceState::Missing,
            total: 0,
        }
    }
}

fn add_quantity(total: &mut i128, quantity: i128) -> Result<(), ReportError> {
    *total = total.checked_add(quantity).ok_or(ReportError::Arithmetic)?;
    Ok(())
}

// Match the budget reader's instant, recorded payer and charge-head rules. The
// measurement join is optional: a call participates even without a measurement.
fn usage_sql() -> String {
    let managed = event_sql(Origin::CortexKit);
    format!("WITH keys AS MATERIALIZED (SELECT key AS slot,value AS credential FROM json_each(?3)),
metered(event_key,budget_date) AS (
    SELECT event_key,occurred_at_ms FROM usage_event INDEXED BY usage_event_budget_occurred
    WHERE charge_basis='metered_api' AND occurred_at_ms>=?1 AND occurred_at_ms<?2 AND {managed}
    UNION ALL
    SELECT event_key,recorded_at_ms FROM usage_event INDEXED BY usage_event_budget_undated_recorded
    WHERE charge_basis='metered_api' AND occurred_at_ms IS NULL AND recorded_at_ms>=?1 AND recorded_at_ms<?2 AND {managed}
)
SELECT keys.slot,calls.budget_date,m.unit,m.quantity_units,m.quantity_exponent,c.charge_nanos
FROM metered calls CROSS JOIN usage_event e ON e.event_key=calls.event_key
CROSS JOIN keys ON keys.credential=COALESCE(e.resolved_credential,e.auth_selection)
LEFT JOIN measurement m ON m.event_key=calls.event_key AND m.kind<>'observed'
LEFT JOIN priced_charge c ON c.event_key=m.event_key AND c.role=m.role AND c.unit=m.unit
    AND c.charge_basis='metered_api' AND c.currency='USD' AND c.outcome='priced'
    AND NOT EXISTS (SELECT 1 FROM priced_charge next WHERE next.supersedes=c.charge_key)")
}
