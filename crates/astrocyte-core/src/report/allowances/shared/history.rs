use std::sync::Arc;

use rusqlite::Rows;

use super::{Error, Month, ReportError};
use crate::allowance::Setting;

pub(super) struct HistoryRow {
    pub credential: Arc<str>,
    pub first: Month,
    append_order: i64,
    amount: Option<String>,
    unit: Option<String>,
}

impl HistoryRow {
    pub fn setting(&self) -> Result<Option<Setting>, ReportError> {
        match (&self.amount, &self.unit) {
            (None, None) => Ok(None),
            (Some(amount), Some(unit)) => {
                let setting = Setting {
                    amount: amount.clone(),
                    unit: unit.clone(),
                };
                if setting.quantity().is_some() {
                    return Ok(Some(setting));
                }
                Err(ReportError::Integrity("invalid recorded allowance setting"))
            }
            _ => Err(ReportError::Integrity(
                "incomplete recorded allowance setting",
            )),
        }
    }
}

/// Visit each setting only for the interval on which it is the last applicable
/// append. Rows arrive in credential and month order, newest append first on a
/// tie. An older append cannot regain precedence when its effective month starts.
pub(super) fn segments(
    mut rows: Rows<'_>,
    last: Month,
    mut visit: impl FnMut(&HistoryRow, Month) -> Result<(), Error>,
) -> Result<(), Error> {
    let mut previous: Option<HistoryRow> = None;
    while let Some(row) = rows.next()? {
        let credential = row.get_ref(0)?.as_str().map_err(|_| {
            ReportError::Integrity("invalid recorded allowance credential reference")
        })?;
        let append_order = row.get(4)?;
        let same_key = previous
            .as_ref()
            .is_some_and(|old| &*old.credential == credential);
        if same_key
            && previous
                .as_ref()
                .is_some_and(|old| old.append_order >= append_order)
        {
            continue;
        }
        let first = row
            .get::<_, String>(1)?
            .parse::<Month>()
            .map_err(|_| ReportError::Integrity("invalid recorded allowance effective month"))?;
        let credential = if let Some(old) = previous.take() {
            let end = if same_key {
                first.previous().ok_or(ReportError::Calendar)?
            } else {
                last
            };
            visit(&old, end)?;
            if same_key {
                old.credential
            } else {
                Arc::from(credential)
            }
        } else {
            Arc::from(credential)
        };
        previous = Some(HistoryRow {
            credential,
            first,
            append_order,
            amount: row.get(2)?,
            unit: row.get(3)?,
        });
    }
    if let Some(old) = previous {
        visit(&old, last)?;
    }
    Ok(())
}
