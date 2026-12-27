//! The one sentence about a problem that people see in `ck health` and in the
//! apps. The health `detail` is a note for operators and stays hidden there,
//! so every reason for "degraded" needs a sentence here.
//!
//! Only the most important reason is said. `ck health astrocyte --verbose`
//! shows them all.

use crate::causes::Problem;
use crate::set_aside_watch::display_name;
use cortexkit_causes::{Causes, MAX_CAUSES};

/// Every reason for "degraded", as health finds it.
#[derive(Default)]
pub(super) struct Reasons<'a> {
    pub(super) records_unreadable: bool,
    pub(super) settings_refused: bool,
    pub(super) limits_failed: bool,
    pub(super) stopped_without_peers: bool,
    pub(super) peer_unreadable: bool,
    pub(super) approvals_missing: bool,
    pub(super) unread: Vec<String>,
    pub(super) failed_sources: Vec<&'a str>,
    pub(super) time_zone_unknown: bool,
    pub(super) late_sources: Vec<&'a str>,
}

impl Reasons<'_> {
    /// Whether the module can't do its work. The others can come from a start
    /// alone, or are true although everything else is served.
    pub(super) fn fails_work(&self) -> bool {
        self.records_unreadable || self.settings_refused || self.limits_failed
    }

    /// Match the order in `sentence`. A backlog can affect many apps;
    /// show each separately, never pack English names into a translated value.
    pub(super) fn causes(&self) -> Option<Causes> {
        let sync = if self.peer_unreadable {
            Problem::PeerData
        } else {
            Problem::PeerSync
        };
        let entries = [
            (self.records_unreadable, Problem::Freshness),
            (self.settings_refused, Problem::Settings),
            (self.limits_failed, Problem::Limits),
            (self.stopped_without_peers, sync),
            (self.approvals_missing, Problem::Approvals),
        ]
        .into_iter()
        .filter(|(active, _)| *active)
        .map(|(_, problem)| problem.cause())
        .chain(self.unread.iter().map(|key| Problem::Unread.source(key)))
        .chain(
            self.failed_sources
                .iter()
                .map(|key| Problem::Failed.source(key)),
        )
        .chain(self.time_zone_unknown.then(|| Problem::TimeZone.cause()))
        .chain(
            self.late_sources
                .iter()
                .map(|key| Problem::Late.source(key)),
        )
        .take(MAX_CAUSES)
        .collect();
        Causes::new(entries).ok()
    }
}

/// The sentence for the first reason that applies. What stops work or hides
/// spending comes before what ends by itself.
///
/// The service drops a sentence that is longer than 200 characters, breaks the
/// line, or has backticks other than around one `ck` command at its end.
pub(super) fn sentence(reasons: &Reasons<'_>) -> Option<String> {
    if reasons.records_unreadable {
        Some("Spending Tracker can't read its own records. If this stays, run `ck doctor`".into())
    } else if reasons.settings_refused {
        Some(why(
            "The new settings could not be used, so the earlier ones stay in force.",
        ))
    } else if reasons.limits_failed {
        Some(why("Spending limits could not be brought up to date, so they may be checked with earlier totals."))
    } else if reasons.stopped_without_peers && reasons.peer_unreadable {
        Some("Paid work under a spending limit is stopped, because the totals of one of your computers can't be read. Updating CortexKit on all of them usually fixes this.".into())
    } else if reasons.stopped_without_peers {
        Some("Paid work under a spending limit is stopped, because this computer can't reach your other computers. It goes on once it can.".into())
    } else if reasons.approvals_missing {
        Some("You can't be asked at a spending limit, because Approvals isn't available. Paid work over a limit is refused until it is.".into())
    } else if !reasons.unread.is_empty() {
        let names = named(reasons.unread.iter().map(String::as_str));
        Some(format!("New records of {names} could not be read, so spending may be missing. Updating CortexKit usually fixes this."))
    } else if let Some(source) = reasons.failed_sources.first() {
        let name = display_name(source);
        Some(why(&format!(
            "Some new calls of {name} could not be recorded."
        )))
    } else if reasons.time_zone_unknown {
        Some("The time zone of this computer is unknown, so the days and months of spending limits start at midnight UTC.".into())
    } else if !reasons.late_sources.is_empty() {
        let names = named(reasons.late_sources.iter().copied());
        Some(format!(
            "The newest calls of {names} are not in yet. They are added with the next read."
        ))
    } else {
        None
    }
}

fn why(sentence: &str) -> String {
    format!("{sentence} To see why, run `ck health astrocyte --verbose`")
}

/// "Pi", "Pi and Codex", or "Pi and 3 others".
fn named<'a>(mut keys: impl ExactSizeIterator<Item = &'a str>) -> String {
    let count = keys.len();
    let first = display_name(keys.next().unwrap_or_default());
    match (count, keys.next()) {
        (2, Some(second)) => format!("{first} and {}", display_name(second)),
        (3.., _) => format!("{first} and {} others", count - 1),
        _ => first.to_owned(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The service relays a sentence only by its rule for `summary`.
    fn relayed(sentence: &str) -> bool {
        let command = sentence.split_once('`').is_none_or(|(_, rest)| {
            rest.starts_with("ck ") && rest.find('`') == Some(rest.len() - 1)
        });
        command
            && sentence.chars().count() <= subc_protocol::session::HEALTH_SUMMARY_MAX_CHARS
            && !sentence.contains(['{', '['])
            && !sentence.chars().any(char::is_control)
    }

    #[test]
    fn every_reason_keeps_its_sentence_and_whether_work_can_continue() {
        let longest = "claude-code-thalamus";
        let all = [
            (
                Reasons { records_unreadable: true, ..Reasons::default() },
                "Spending Tracker can't read its own records. If this stays, run `ck doctor`",
                true,
            ),
            (
                Reasons { settings_refused: true, ..Reasons::default() },
                "The new settings could not be used, so the earlier ones stay in force. To see why, run `ck health astrocyte --verbose`",
                true,
            ),
            (
                Reasons { limits_failed: true, ..Reasons::default() },
                "Spending limits could not be brought up to date, so they may be checked with earlier totals. To see why, run `ck health astrocyte --verbose`",
                true,
            ),
            (
                Reasons { stopped_without_peers: true, ..Reasons::default() },
                "Paid work under a spending limit is stopped, because this computer can't reach your other computers. It goes on once it can.",
                false,
            ),
            (
                Reasons { stopped_without_peers: true, peer_unreadable: true, ..Reasons::default() },
                "Paid work under a spending limit is stopped, because the totals of one of your computers can't be read. Updating CortexKit on all of them usually fixes this.",
                false,
            ),
            (
                Reasons { approvals_missing: true, ..Reasons::default() },
                "You can't be asked at a spending limit, because Approvals isn't available. Paid work over a limit is refused until it is.",
                false,
            ),
            (
                Reasons { unread: vec![longest.into(), "opencode-thalamus".into()], ..Reasons::default() },
                "New records of Claude Code in Third-Party Harnesses and OpenCode in Third-Party Harnesses could not be read, so spending may be missing. Updating CortexKit usually fixes this.",
                false,
            ),
            (
                Reasons { failed_sources: vec![longest], ..Reasons::default() },
                "Some new calls of Claude Code in Third-Party Harnesses could not be recorded. To see why, run `ck health astrocyte --verbose`",
                false,
            ),
            (
                Reasons { time_zone_unknown: true, ..Reasons::default() },
                "The time zone of this computer is unknown, so the days and months of spending limits start at midnight UTC.",
                false,
            ),
            (
                Reasons { late_sources: vec![longest, "opencode-thalamus"], ..Reasons::default() },
                "The newest calls of Claude Code in Third-Party Harnesses and OpenCode in Third-Party Harnesses are not in yet. They are added with the next read.",
                false,
            ),
        ];
        let mut sentences = std::collections::BTreeSet::new();
        let mut codes = std::collections::BTreeSet::new();
        for (reasons, expected, fails_work) in all {
            let actual = sentence(&reasons).unwrap();
            assert_eq!(actual, expected);
            assert!(relayed(&actual), "{actual}");
            assert_eq!(reasons.fails_work(), fails_work, "{expected}");
            assert!(sentences.insert(actual));
            let causes = reasons.causes().unwrap();
            assert!(codes.insert(causes.first().code.clone()));
            for entry in causes.as_slice() {
                crate::causes::list().allows(entry).unwrap();
            }
        }
        assert_eq!(sentence(&Reasons::default()), None);
        assert!(!Reasons::default().fails_work());
    }

    #[test]
    fn health_causes_keep_the_first_problem_and_distinct_sources() {
        let problems = Reasons {
            settings_refused: true,
            stopped_without_peers: true,
            peer_unreadable: true,
            unread: vec!["claude-code-thalamus".into(), "pi".into()],
            failed_sources: vec!["broca", "thalamus-payer"],
            time_zone_unknown: true,
            late_sources: vec!["colliculus", "goose"],
            ..Default::default()
        };
        let list = crate::causes::list();
        let causes = problems.causes().unwrap();
        causes.check().unwrap();
        assert_eq!(causes.len(), 8);
        let codes = causes
            .as_slice()
            .iter()
            .map(|cause| {
                list.allows(cause).unwrap();
                cause.code.as_str()
            })
            .collect::<Vec<_>>();
        assert_eq!(
            codes,
            [
                "settings_not_applied",
                "shared_totals_unreadable",
                "records_skipped",
                "records_skipped",
                "recording_failed",
                "recording_failed",
                "limits_use_utc",
                "records_late"
            ]
        );
        let sent = serde_json::to_value(causes).unwrap();
        assert_eq!(sent[2]["values"]["program"]["id"], "claude-code");
        assert_eq!(sent[2]["values"]["module"]["id"], "thalamus-harness");
        assert_eq!(sent[3]["values"]["program"]["id"], "pi");
        assert!(sent[3]["values"].get("module").is_none());
        assert_eq!(sent[4]["values"]["module"]["id"], "broca");
        assert!(sent[4]["values"].get("program").is_none());
        assert_eq!(sent[5]["values"]["module"]["id"], "thalamus-harness");
        assert_eq!(sent[7]["values"]["module"]["id"], "colliculus");
        assert!(Problem::Failed.source("unknown/private").values.is_empty());
        assert!(Reasons::default().causes().is_none());
    }

    #[test]
    fn health_says_the_weightiest_problem() {
        let state = crate::state::test_state();
        let says = |status, detail, summary| {
            let health = state.public_projection().health(10_000);
            assert_eq!(
                (
                    health.status.as_str(),
                    health.degraded_reason.as_deref(),
                    health.summary.as_deref()
                ),
                (status, detail, summary),
            );
        };
        says(
            "degraded",
            Some("ingest_freshness_unavailable"),
            Some("The newest calls of Model Runner are not in yet. They are added with the next read."),
        );
        let says_producer = || {
            says(
                "degraded",
                Some("producer pi degraded: unreadable store"),
                Some("Some new calls of Pi could not be recorded. To see why, run `ck health astrocyte --verbose`"),
            );
        };
        state.mark_producer_degraded("pi", "unreadable store".into());
        says_producer();
        state
            .ordered_write(|tx| {
                tx.execute("UPDATE source_runtime SET last_success_ms = 9000", [])
                    .map_err(|error| error.to_string())?;
                Ok(((), true))
            })
            .unwrap();
        says_producer();
        let says_settings = || {
            says(
                "degraded",
                Some("invalid settings"),
                Some("The new settings could not be used, so the earlier ones stay in force. To see why, run `ck health astrocyte --verbose`"),
            );
        };
        state.mark_config_degraded("invalid settings".into());
        says_settings();
        state.clear_producer_degraded("pi");
        says_settings();
        let records =
            Some("Spending Tracker can't read its own records. If this stays, run `ck doctor`");
        *state.0.projection_degraded.write().unwrap() = Some("projection stale".into());
        says("degraded", Some("invalid settings"), records);
        state.0.desired.write().unwrap().degraded = None;
        says("degraded", Some("projection stale"), records);
        *state.0.projection_degraded.write().unwrap() = None;
        says("ok", None, None);
    }

    /// Without this, an update is taken back on a computer where the first read
    /// of all histories takes longer than `ck upgrade` waits.
    #[test]
    fn a_start_does_not_degrade_health_until_its_time_is_up() {
        let health = |state: &crate::state::SharedState| {
            let health = state.public_projection().health(10_000);
            (
                health.status.as_str(),
                health.summary.is_some(),
                health.degraded_reason.is_some(),
            )
        };
        let state = crate::state::test_state();
        assert_eq!(health(&state), ("degraded", true, true));
        state.begin_start(std::time::Duration::from_secs(3_600));
        assert_eq!(health(&state), ("ok", true, true));
        state.mark_producer_degraded("pi", "unreadable store".into());
        assert_eq!(health(&state), ("ok", true, true));
        state.mark_config_degraded("invalid settings".into());
        assert_eq!(health(&state), ("degraded", true, true));

        let state = crate::state::test_state();
        state.begin_start(std::time::Duration::ZERO);
        assert_eq!(health(&state), ("degraded", true, true));
    }

    #[test]
    fn sources_are_named_as_people_know_them() {
        let late = |keys: &[&'static str]| {
            sentence(&Reasons {
                late_sources: keys.to_vec(),
                ..Reasons::default()
            })
            .unwrap()
        };
        assert!(late(&["pi"]).starts_with("The newest calls of Pi are"));
        assert!(
            late(&["pi", "claude-code"]).starts_with("The newest calls of Pi and Claude Code are")
        );
        assert!(
            late(&["pi", "codex", "goose"]).starts_with("The newest calls of Pi and 2 others are")
        );
    }
}
