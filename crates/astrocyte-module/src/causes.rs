//! Facts for readers that provide their own words. The existing error code,
//! message and health summary are still used by older readers.

use cortexkit_causes::{Cause, CauseDefinition, CauseList, Group, Value, ValueSpec};

mod phrases;

// Declare each code once. Serving a cause doesn't build or search the list.
macro_rules! definitions {
    ($($name:ident: $code:literal, $group:ident, $about:literal $(, $values:ident)?;)*) => {
        #[derive(Clone, Copy)]
        pub(crate) enum Problem { $($name,)* }

        impl Problem {
            pub(crate) const fn code(self) -> &'static str {
                match self { $(Self::$name => $code,)* }
            }

            pub(crate) fn cause(self) -> Cause {
                Cause::new(self.code(), match self { $(Self::$name => Group::$group,)* })
            }
        }

        /// `--causes` prints the contents of `causes-astrocyte.json` without
        /// opening a store or connecting to the service.
        pub fn list() -> CauseList {
            CauseList::new("astrocyte").with_causes([
                $(CauseDefinition::new($code, Group::$group, $about)$(.with_values($values()))?,)*
            ]).with_phrases(phrases::definitions())
        }
    };
}

definitions! {
    Freshness: "freshness_unknown", DEFECT, "Spending Tracker could not check how current its records are. This alone does not mean data was lost.";
    Settings: "settings_not_applied", SETTINGS, "The new settings could not be applied. Earlier settings still apply.";
    Limits: "limits_not_updated", OTHER, "Spending Tracker could not refresh the totals used for spending limits. Earlier figures may still apply.";
    PeerData: "shared_totals_unreadable", UPDATE, "A computer sent unreadable spending totals. The offline rule stops paid work under a limit.";
    PeerSync: "shared_totals_unavailable", CONNECTION, "Spending totals have not been exchanged recently. The offline rule stops paid work under a limit.";
    Approvals: "approvals_unavailable", CONNECTION, "A spending request needed approval, but Approvals was unavailable. Requests needing approval cannot go ahead.";
    Unread: "records_skipped", OTHER, "Most new records from this source in the past hour could not be used. Spending may be missing.", source_fields;
    Failed: "recording_failed", OTHER, "A read or recording failed, or a call came back with different details. Some spending may be missing.", source_fields;
    TimeZone: "limits_use_utc", SETTINGS, "The local time zone is unknown. Spending limits use UTC until the time zone is available.";
    Late: "records_late", WAIT, "There has been no recent successful read of this source. Spending Tracker will try again.", source_fields;
    TooLarge: "reply_too_large", LIMIT, "The result is too large to send. Ask for less at a time.";
    DateRange: "invalid_date_range", INPUT, "The report needs a start date before the end date.";
    Period: "period_too_long", LIMIT, "The period exceeds the maximum for this report. Choose a shorter period.";
    UnknownZone: "unknown_time_zone", INPUT, "This time zone name is not recognized. Choose another time zone.";
    Offset: "hour_offset_unsupported", INPUT, "An hourly report cannot use a time zone with a fractional hour offset in the selected period. Choose daily figures or UTC.";
    Filter: "filter_empty", INPUT, "A spending filter has no selected value. Choose a value or remove the filter.";
    Dimension: "breakdown_unavailable", INPUT, "Spending cannot be shown by the selected category. Choose another category.";
    Combination: "breakdowns_incompatible", INPUT, "The chosen spending categories cannot be used together. Choose a different combination.";
    Charge: "call_not_found", NOT_FOUND, "No call matches the requested spending record.";
    Run: "run_not_found", NOT_FOUND, "The requested run was not found or its computer is no longer listed.";
    Harness: "history_not_supported", UPDATE, "This version cannot show cache history for that program.";
    Fleet: "combined_read_unavailable", CONNECTION, "Spending Tracker could not start a report across computers. Read one computer instead.";
    Position: "step_position_expired", WAIT, "This position is no longer in the live history. Reload the steps.";
    SpendingHistoryHere: "spending_history_here", INPUT, "This computer already has spending records. A restore cannot replace or combine them.";
}

fn source_fields() -> [ValueSpec; 2] {
    [
        ValueSpec::thing("module", "module").optional(),
        ValueSpec::thing("program", "program").optional(),
    ]
}

impl Problem {
    /// Only operation and code pairs with a single meaning. For example,
    /// `range_too_large` on cache sessions can refer to dates or to page size.
    /// Never try to distinguish them from the English message.
    pub(crate) fn read(method: &str, code: &str) -> Option<Self> {
        use crate::ops::{
            OP_CACHE_SESSIONS, OP_CACHE_STEPS, OP_CHARGE_EXPLAIN, OP_QUOTA_HISTORY, OP_REPORT,
            OP_RUNS_DETAIL, OP_RUNS_LIST, OP_RUNS_ROWS, OP_STEPS_READ,
        };
        match (method, code) {
            (OP_REPORT | OP_RUNS_LIST | OP_RUNS_ROWS | OP_QUOTA_HISTORY, "range_too_large") => {
                Some(Self::Period)
            }
            (OP_REPORT, "invalid_range") => Some(Self::DateRange),
            (OP_REPORT, "invalid_timezone") => Some(Self::UnknownZone),
            (OP_REPORT, "hour_timezone_unsupported") => Some(Self::Offset),
            (OP_REPORT, "invalid_filter") => Some(Self::Filter),
            (OP_REPORT, "dimension_unavailable") => Some(Self::Dimension),
            (OP_REPORT, "combination_unavailable") => Some(Self::Combination),
            (OP_CHARGE_EXPLAIN, "not_found") => Some(Self::Charge),
            (OP_RUNS_DETAIL, "not_found") => Some(Self::Run),
            (OP_CACHE_SESSIONS | OP_CACHE_STEPS, "unknown_harness") => Some(Self::Harness),
            (
                OP_REPORT | OP_QUOTA_HISTORY | OP_RUNS_LIST | OP_RUNS_ROWS | OP_RUNS_DETAIL,
                "fleet_unavailable",
            ) => Some(Self::Fleet),
            (OP_STEPS_READ, "cursor_expired") => Some(Self::Position),
            (
                OP_REPORT | OP_QUOTA_HISTORY | OP_RUNS_LIST | OP_RUNS_ROWS | OP_RUNS_DETAIL
                | OP_CACHE_SESSIONS | OP_CACHE_STEPS | OP_STEPS_READ | OP_CHARGE_EXPLAIN,
                "reply_too_large",
            ) => Some(Self::TooLarge),
            _ => None,
        }
    }

    /// App names stay the same between languages, but the name of the module
    /// that runs an app is translated separately. Only recognized sources
    /// can supply a name; an unknown source might contain a private path.
    pub(crate) fn source(self, key: &str) -> Cause {
        let cause = self.cause();
        let program = match key {
            "broca" | "colliculus" => return cause.with_value("module", Value::thing(key)),
            "thalamus-payer" => {
                return cause.with_value("module", Value::thing("thalamus-harness"))
            }
            "claude-code-thalamus" | "pi-thalamus" | "opencode-thalamus" => {
                let id = key.trim_end_matches("-thalamus");
                return cause
                    .with_value(
                        "program",
                        Value::thing_named(id, crate::set_aside_watch::display_name(id)),
                    )
                    .with_value("module", Value::thing("thalamus-harness"));
            }
            "claude-code" | "pi" | "opencode" | "opencode-v2" | "codex" | "omp" | "goose"
            | "gemini" | "kimi" => key,
            _ => return cause,
        };
        cause.with_value(
            "program",
            Value::thing_named(program, crate::set_aside_watch::display_name(program)),
        )
    }
}

#[test]
fn offline_list_matches_the_release_file() {
    let codes = list();
    codes.check().unwrap();
    assert_eq!(
        codes.to_json(),
        include_str!("../test-vectors/causes-astrocyte.json")
    );
}
