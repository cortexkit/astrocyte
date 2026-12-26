use super::{sql, Revision};
use rusqlite::{params, Connection, Transaction};
use serde::{Deserialize, Serialize};

/// How long an open run without a sign of life still counts as running. A run can wait
/// for an approval, a long build or an account's reset for days, and its runner reports
/// every end, also after a crash. So this is only for an end that never reached us.
const ACTIVE_FOR_MS: i64 = 7 * 24 * 60 * 60 * 1000;

#[derive(Clone, Copy, Debug, Eq, PartialEq, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Status {
    Running,
    Unknown,
    Succeeded,
    Stopped,
    Failed,
    CompletedUnclassified,
}

impl Status {
    pub(super) const fn as_str(self) -> &'static str {
        match self {
            Self::Running => "running",
            Self::Unknown => "unknown",
            Self::Succeeded => "succeeded",
            Self::Stopped => "stopped",
            Self::Failed => "failed",
            Self::CompletedUnclassified => "completed_unclassified",
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum GoverningInput {
    Runs,
    Prefrontal,
}

// Used both to derive one row's status and to build SQL page and count filters.
pub(super) const TERMINALS: &[(Option<GoverningInput>, Status, &[&str])] = &[
    (
        Some(GoverningInput::Runs),
        Status::Succeeded,
        &["completed"],
    ),
    (
        Some(GoverningInput::Prefrontal),
        Status::Succeeded,
        &["succeeded"],
    ),
    (
        Some(GoverningInput::Runs),
        Status::Stopped,
        &["cancelled", "interrupted"],
    ),
    (None, Status::Stopped, &["stopped"]),
    (
        Some(GoverningInput::Runs),
        Status::Failed,
        &[
            "error",
            "max_steps",
            "budget_exhausted",
            "transform_unavailable",
        ],
    ),
    (None, Status::Failed, &["failed"]),
];

impl GoverningInput {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Runs => "runs",
            Self::Prefrontal => "prefrontal",
        }
    }

    pub(super) fn required_start(self) -> &'static str {
        match self {
            Self::Runs => "runner",
            Self::Prefrontal => "job",
        }
    }

    fn terminal_status(self, terminal: Option<&str>) -> Status {
        terminal
            .and_then(|terminal| {
                TERMINALS.iter().find_map(|(input, status, words)| {
                    (input.is_none_or(|input| input == self) && words.contains(&terminal))
                        .then_some(*status)
                })
            })
            .unwrap_or(Status::CompletedUnclassified)
    }
}

/// A read's view of input currency and the activity deadline. The default has
/// no current input, as on startup before either reader catches up.
#[derive(Clone, Copy, Debug, Default, Eq, Hash, PartialEq)]
pub struct StatusSnapshot {
    runs_first: Option<i64>,
    prefrontal_first: Option<i64>,
}

impl StatusSnapshot {
    pub fn new(now_ms: i64, runs_current: bool, prefrontal_current: bool) -> Self {
        // The row stops running at exactly that age, even at millisecond resolution.
        let first = now_ms.saturating_sub(ACTIVE_FOR_MS - 1);
        Self {
            runs_first: runs_current.then_some(first),
            prefrontal_first: prefrontal_current.then_some(first),
        }
    }

    /// Oldest activity timestamp eligible for Running, or `None` when the
    /// governing input is not current and Running is not possible.
    pub fn first_running_activity_ms(self, input: GoverningInput) -> Option<i64> {
        match input {
            GoverningInput::Runs => self.runs_first,
            GoverningInput::Prefrontal => self.prefrontal_first,
        }
    }

    /// Derive status from the projection's lifecycle fields. A job may show
    /// its member's runner start, but only its own job start establishes liveness.
    pub fn derive(
        self,
        input: GoverningInput,
        start_source: &str,
        ended: bool,
        terminal: Option<&str>,
        last_activity_ms: i64,
    ) -> Status {
        if ended {
            input.terminal_status(terminal)
        } else if start_source == input.required_start()
            && self
                .first_running_activity_ms(input)
                .is_some_and(|first| last_activity_ms >= first)
        {
            Status::Running
        } else {
            Status::Unknown
        }
    }
}

const CHANGED_STATUS: &str = "SELECT EXISTS (
    SELECT 1 FROM execution INDEXED BY execution_last_activity
    WHERE ended=0 AND last_activity_ms BETWEEN ?1 AND ?2
      AND governing_input=(SELECT value_id FROM summary_value WHERE value=?3)
      AND start_source=(SELECT value_id FROM summary_value WHERE value=?4)
)";

/// Bump the persisted revision once if the clock or input currency changes
/// any open row's status. No row stores its derived status.
pub fn tick_status(
    tx: &Transaction<'_>,
    previous: StatusSnapshot,
    next: StatusSnapshot,
) -> Result<bool, String> {
    if status_changed(tx, previous, next)? {
        Revision::default().changed(tx)?;
        return Ok(true);
    }
    Ok(false)
}

pub(super) fn status_changed(
    conn: &Connection,
    previous: StatusSnapshot,
    next: StatusSnapshot,
) -> Result<bool, String> {
    for input in [GoverningInput::Runs, GoverningInput::Prefrontal] {
        // Only look between the two cutoffs. If one input became stale or
        // current, look at the entire recently active range for that input.
        let (first, last) = match (
            previous.first_running_activity_ms(input),
            next.first_running_activity_ms(input),
        ) {
            (old, new) if old == new => continue,
            (Some(old), Some(new)) => (old.min(new), old.max(new) - 1),
            (Some(first), None) | (None, Some(first)) => (first, i64::MAX),
            (None, None) => continue,
        };
        let changed = sql(sql(conn.prepare_cached(CHANGED_STATUS))?.query_row(
            params![first, last, input.as_str(), input.required_start()],
            |row| row.get::<_, bool>(0),
        ))?;
        if changed {
            return Ok(true);
        }
    }
    Ok(false)
}
