//! `QuotaPart` is one computer's share of quota history. Each `ShareWindow`
//! has the last accepted reading in the widened UTC range, independent of the
//! part's `data_through_ms` across all selected providers and dates. The merge
//! selects an entire `Window`, including resets, and puts its source computer on
//! the result. The caller uses the parts' `data_through_ms` on its roster entries.

use serde::{Deserialize, Serialize};

use crate::quota_history;

#[derive(Debug, Deserialize, Serialize)]
pub struct QuotaPart {
    pub windows: Vec<ShareWindow>,
    pub earliest_sample_ms: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub data_through_ms: Option<i64>,
}

#[derive(Debug, Serialize)]
pub struct ShareWindow {
    #[serde(flatten)]
    pub window: Window,
    pub last_accepted_ms: i64,
}

impl<'de> Deserialize<'de> for ShareWindow {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        // Flatten buffers decimal numbers as internal maps when serde_json
        // has arbitrary precision enabled. Read percentages as typed floats
        // directly, without changing the flat wire shape.
        #[derive(Deserialize)]
        struct Wire {
            quota_provider: String,
            account: Option<String>,
            person: Option<String>,
            credential: Option<String>,
            pool: String,
            window_minutes: Option<i64>,
            buckets: Vec<Bucket>,
            resets: Vec<Reset>,
            last_accepted_ms: i64,
        }

        let wire = Wire::deserialize(deserializer)?;
        Ok(Self {
            window: Window {
                quota_provider: wire.quota_provider,
                account: wire.account,
                person: wire.person,
                credential: wire.credential,
                pool: wire.pool,
                window_minutes: wire.window_minutes,
                buckets: wire.buckets,
                resets: wire.resets,
            },
            last_accepted_ms: wire.last_accepted_ms,
        })
    }
}

#[derive(Debug, Deserialize, Serialize)]
pub struct Window {
    pub quota_provider: String,
    pub account: Option<String>,
    /// Set only for one person's series in an account that several people
    /// share. A computer with an older version never sends it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub person: Option<String>,
    pub credential: Option<String>,
    pub pool: String,
    pub window_minutes: Option<i64>,
    pub buckets: Vec<Bucket>,
    pub resets: Vec<Reset>,
}

#[derive(Debug, Deserialize, Serialize)]
pub struct Bucket {
    pub start_ms: i64,
    pub used_percent_max: f64,
    pub samples: u64,
}

#[derive(Debug, Deserialize, Serialize)]
pub struct Reset {
    pub at_ms: i64,
    pub from_percent: f64,
    pub to_percent: f64,
}

impl From<quota_history::Window> for Window {
    fn from(window: quota_history::Window) -> Self {
        Self {
            quota_provider: window.quota_provider,
            account: window.account,
            person: window.person,
            credential: window.credential,
            pool: window.pool,
            window_minutes: window.window_minutes,
            buckets: window
                .buckets
                .into_iter()
                .map(|bucket| Bucket {
                    start_ms: bucket.start_ms,
                    used_percent_max: bucket.used_percent_max,
                    samples: bucket.samples,
                })
                .collect(),
            resets: window
                .resets
                .into_iter()
                .map(|reset| Reset {
                    at_ms: reset.at_ms,
                    from_percent: reset.from_percent,
                    to_percent: reset.to_percent,
                })
                .collect(),
        }
    }
}

type SeriesKey<'a> = (
    &'a str,
    bool,
    Option<&'a str>,
    Option<&'a str>,
    Option<&'a str>,
    &'a str,
);

impl Window {
    fn key(&self) -> SeriesKey<'_> {
        // Account-backed series sort before account-less ones (`account.is_none()`
        // is the second key), the same order `quota_history` uses on one computer.
        (
            &self.quota_provider,
            self.account.is_none(),
            self.account.as_deref(),
            self.person.as_deref(),
            self.credential.as_deref(),
            &self.pool,
        )
    }
}

#[derive(Debug, Serialize)]
pub struct FleetWindow {
    #[serde(flatten)]
    pub window: Window,
    pub computer: String,
}

#[derive(Debug, Serialize)]
pub struct FleetHistory {
    pub windows: Vec<FleetWindow>,
    pub earliest_sample_ms: Option<i64>,
}

/// Merge replies from included computers only, before adding the roster entries.
pub fn merge<'a>(parts: impl IntoIterator<Item = (&'a str, QuotaPart)>) -> FleetHistory {
    let mut earliest_sample_ms = None;
    let mut windows = Vec::new();
    for (computer, part) in parts {
        earliest_sample_ms = earliest_sample_ms
            .into_iter()
            .chain(part.earliest_sample_ms)
            .min();
        windows.extend(part.windows.into_iter().map(|window| (computer, window)));
    }
    // Ordering within a series puts the winner first, even if its older
    // history is shorter or its bucket maxima are lower than the loser's.
    windows.sort_unstable_by(|(a_id, a), (b_id, b)| {
        a.window
            .key()
            .cmp(&b.window.key())
            .then_with(|| b.last_accepted_ms.cmp(&a.last_accepted_ms))
            .then_with(|| a_id.cmp(b_id))
    });
    windows.dedup_by(|(_, a), (_, b)| a.window.key() == b.window.key());
    FleetHistory {
        windows: windows
            .into_iter()
            .map(|(computer, share)| FleetWindow {
                window: share.window,
                computer: computer.into(),
            })
            .collect(),
        earliest_sample_ms,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::{json, Value};

    #[test]
    fn quota_part_round_trips_decimal_buckets_and_resets() {
        let mut sample = window(Some("account"), "credential", 250, 35.0);
        sample.window.resets.push(Reset {
            at_ms: 200,
            from_percent: 97.0,
            to_percent: 12.5,
        });
        let part = QuotaPart {
            windows: vec![sample],
            earliest_sample_ms: Some(50),
            data_through_ms: Some(250),
        };
        let bytes = serde_json::to_vec(&part).unwrap();
        let decoded: QuotaPart = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(serde_json::to_vec(&decoded).unwrap(), bytes);
    }

    fn window(account: Option<&str>, credential: &str, accepted: i64, percent: f64) -> ShareWindow {
        ShareWindow {
            last_accepted_ms: accepted,
            window: Window {
                quota_provider: "quota-provider".into(),
                account: account.map(str::to_owned),
                person: None,
                credential: Some(credential.into()),
                pool: "weekly".into(),
                window_minutes: Some(10_080),
                buckets: vec![Bucket {
                    start_ms: 0,
                    used_percent_max: percent,
                    samples: 1,
                }],
                resets: vec![],
            },
        }
    }

    fn part(
        earliest_sample_ms: Option<i64>,
        data_through_ms: i64,
        windows: Vec<ShareWindow>,
    ) -> QuotaPart {
        QuotaPart {
            windows,
            earliest_sample_ms,
            data_through_ms: Some(data_through_ms),
        }
    }

    #[test]
    fn freshest_series_wins_whole_even_in_one_bucket() {
        let mut loser = window(Some("account-1"), "sign-in", 90, 95.0);
        loser.window.buckets.insert(
            0,
            Bucket {
                start_ms: -3_600_000,
                used_percent_max: 40.0,
                samples: 3,
            },
        );
        loser.window.resets.push(Reset {
            at_ms: -20,
            from_percent: 100.0,
            to_percent: 0.0,
        });
        // Computer "a" reports a newer `data_through_ms` (800) than "b" (95), but
        // its last accepted reading for this series is older (90 against 95), so
        // "b"'s whole series wins.
        let mut winner = window(Some("account-1"), "sign-in", 95, 10.0);
        winner.window.resets.push(Reset {
            at_ms: 95,
            from_percent: 90.0,
            to_percent: 10.0,
        });
        let fleet = merge([
            (
                "a",
                part(
                    Some(-3_600_000),
                    800,
                    vec![loser, window(Some("account-2"), "sign-in", 85, 15.0)],
                ),
            ),
            (
                "b",
                part(
                    Some(13),
                    95,
                    vec![winner, window(Some("account-2"), "sign-in", 75, 20.0)],
                ),
            ),
            ("c", part(None, 1000, vec![])),
        ]);
        assert_eq!(fleet.earliest_sample_ms, Some(-3_600_000));
        let wire = serde_json::to_value(fleet).unwrap();
        assert_eq!(wire["windows"].as_array().unwrap().len(), 2);
        assert_eq!(wire["windows"][0]["computer"], "b");
        assert_eq!(
            wire["windows"][0]["buckets"],
            json!([
                {"start_ms": 0, "used_percent_max": 10.0, "samples": 1}
            ])
        );
        assert_eq!(
            wire["windows"][0]["resets"],
            json!([
                {"at_ms": 95, "from_percent": 90.0, "to_percent": 10.0}
            ])
        );
        assert_eq!(wire["windows"][1]["computer"], "a");
        assert_eq!(
            wire["windows"][1]["buckets"][0]["used_percent_max"],
            json!(15.0)
        );
        assert!(wire["windows"][0].get("last_accepted_ms").is_none());
    }

    #[test]
    fn accountless_credentials_are_distinct_and_ties_use_lowest_box_id() {
        let fleet = merge([
            (
                "b",
                part(
                    Some(20),
                    100,
                    vec![
                        window(None, "credential-1", 75, 25.0),
                        window(None, "credential-2", 100, 40.0),
                    ],
                ),
            ),
            (
                "a",
                part(
                    Some(15),
                    75,
                    vec![
                        window(None, "credential-1", 75, 20.0),
                        window(Some("account"), "credential-1", 65, 50.0),
                    ],
                ),
            ),
        ]);
        assert_eq!(fleet.earliest_sample_ms, Some(15));
        let rows: Vec<_> = fleet
            .windows
            .iter()
            .map(|w| {
                (
                    &w.window.account,
                    w.window.credential.as_deref(),
                    w.computer.as_str(),
                )
            })
            .collect();
        assert_eq!(
            rows,
            [
                (&Some("account".into()), Some("credential-1"), "a"),
                (&None, Some("credential-1"), "a"),
                (&None, Some("credential-2"), "b"),
            ]
        );
        let wire = serde_json::to_value(fleet).unwrap();
        assert_eq!(wire["windows"][1]["account"], Value::Null);
        assert_eq!(
            wire["windows"][1]["buckets"][0]["used_percent_max"],
            json!(20.0)
        );
    }

    #[test]
    fn each_persons_series_comes_from_the_computer_with_its_newest_reading() {
        let person = |person: Option<&str>, accepted, percent| {
            let mut share = window(Some("workspace"), "sign-in", accepted, percent);
            share.window.person = person.map(str::to_owned);
            share.window.credential = None;
            share
        };
        // A part travels as JSON, so the member has to survive the wire.
        let wire = |part: QuotaPart| -> QuotaPart {
            serde_json::from_slice(&serde_json::to_vec(&part).unwrap()).unwrap()
        };
        let fleet = merge([
            (
                "a",
                wire(part(
                    Some(0),
                    90,
                    vec![
                        person(None, 95, 1.0),
                        person(Some("ann"), 90, 10.0),
                        person(Some("bob"), 40, 20.0),
                    ],
                )),
            ),
            (
                "b",
                wire(part(
                    Some(0),
                    80,
                    vec![person(Some("ann"), 50, 30.0), person(Some("bob"), 80, 40.0)],
                )),
            ),
        ]);
        let rows: Vec<_> = fleet
            .windows
            .iter()
            .map(|entry| {
                (
                    entry.window.person.as_deref(),
                    entry.computer.as_str(),
                    entry.window.buckets[0].used_percent_max,
                )
            })
            .collect();
        assert_eq!(
            rows,
            [
                (None, "a", 1.0),
                (Some("ann"), "a", 10.0),
                (Some("bob"), "b", 40.0)
            ]
        );
    }
}
