use astrocyte_core::report::{overview::comparisons, spend_report_in_zone, ReportRequest};

use super::{fixture::*, *};

pub(super) struct Ordinary {
    pub(super) current: Value,
    pub(super) previous: Value,
    compare: Value,
    lists: Vec<(String, Value)>,
}

fn request(input: &Value, window: &str, grain: &Value, group: Option<&str>) -> Value {
    json!({
        "computers":"fleet", "grouping":group.into_iter().collect::<Vec<_>>(),
        "grain":grain, "timezone":input["timezone"],
        "from_ms":input[window]["from_ms"], "to_ms":input[window]["to_ms"],
    })
}

impl Ordinary {
    pub(super) fn read(state: &SharedState, input: &Value) -> Self {
        let report =
            |params| ops::dispatch_with_clock(state, ops::OP_REPORT, params, || NOW).unwrap();
        let split = input["split"].as_str();
        Self {
            current: report(request(input, "current", &input["grain"], split)),
            previous: report(request(input, "previous", &input["grain"], split)),
            compare: report(request(input, "previous", &input["compare_grain"], None)),
            lists: input["lists"]
                .as_array()
                .unwrap()
                .iter()
                .map(|name| {
                    let name = name.as_str().unwrap();
                    (
                        name.into(),
                        report(request(input, "current", &json!("range"), Some(name))),
                    )
                })
                .collect(),
        }
    }

    pub(super) fn check(&self, overview: &Value, split: &str) {
        assert_eq!(
            overview.get("first_recorded_ms"),
            self.current.get("first_recorded_ms")
        );
        for field in ["current", "compare"] {
            let actual = &overview[field];
            let (ordinary, group) = if field == "current" {
                assert_eq!(
                    actual.get("attribution_coverage"),
                    self.current.get("attribution_coverage")
                );
                (&self.current, Some(split))
            } else {
                assert!(actual.get("attribution_coverage").is_none());
                (&self.compare, None)
            };
            assert_eq!(actual["totals"], totals(ordinary), "{field}");
            if group == Some("project") {
                assert!(actual.get("rows").is_none());
            } else {
                assert_eq!(actual["rows"], rows(ordinary, group, true), "{field}");
            }
        }
        assert_eq!(
            overview["lists"].as_object().unwrap().len(),
            self.lists.len()
        );
        for (name, ordinary) in &self.lists {
            let actual = &overview["lists"][name];
            assert_eq!(actual["rows"], rows(ordinary, Some(name), false), "{name}");
            assert_eq!(
                actual.get("attribution_coverage"),
                ordinary.get("attribution_coverage"),
                "{name}"
            );
        }
    }

    pub(super) fn comparisons(&self, combined: &SharedState, input: &Value) -> Value {
        let split = input["split"].as_str().unwrap();
        let control = |window| {
            let mut params = request(input, window, &input["grain"], Some(split));
            params.as_object_mut().unwrap().remove("computers");
            let req: ReportRequest = serde_json::from_value(params).unwrap();
            combined
                .with_conn(|conn| {
                    Ok(spend_report_in_zone(conn, &req, NOW, "UTC".parse().unwrap()).unwrap())
                })
                .unwrap()
        };
        let current = control("current");
        let previous = control("previous");
        // Check the reports from the combined ledger against independent fleet
        // reports before using the combined ledger's typed rows to rank paths.
        for (ordinary, typed) in [(&self.current, &current), (&self.previous, &previous)] {
            let wire = serde_json::to_value(typed).unwrap();
            assert_eq!(
                rows(ordinary, Some(split), true),
                rows(&wire, Some(split), true)
            );
            assert_eq!(totals(ordinary), totals(&wire));
        }
        serde_json::to_value(
            comparisons(
                &current,
                &previous,
                split,
                input["current"]["compare_to_ms"].as_i64().unwrap(),
                input["previous"]["compare_to_ms"].as_i64().unwrap(),
            )
            .unwrap(),
        )
        .unwrap()
    }
}

fn select(value: &mut Value, fields: &[&str]) {
    value
        .as_object_mut()
        .unwrap()
        .retain(|key, _| fields.contains(&key.as_str()));
}

fn figures(mut value: Value, extra: &[&str]) -> Value {
    let mut fields = vec![
        "currency",
        "total_nanos",
        "events_total",
        "events_unpriced",
        "tokens",
        "unknown_quantities",
        "list_value",
        "deduced",
    ];
    fields.extend_from_slice(extra);
    select(&mut value, &fields);
    select(
        &mut value["tokens"],
        &["input", "cache_read", "cache_write", "output", "reasoning"],
    );
    select(
        &mut value["list_value"],
        &[
            "nanos",
            "not_yet_valued_hours",
            "base_rate_tier_untested_tokens",
            "unvalued",
        ],
    );
    select(&mut value["list_value"]["unvalued"], &["measurements"]);
    if let Some(deduced) = value.get_mut("deduced") {
        select(deduced, &["nanos", "pending_days"]);
    }
    value
}

fn rows(ordinary: &Value, group: Option<&str>, bucketed: bool) -> Value {
    let mut fields: Vec<_> = group.into_iter().collect();
    if bucketed {
        fields.extend(["bucket_start_ms", "bucket_end_ms"]);
    }
    Value::Array(
        ordinary["rows"]
            .as_array()
            .unwrap()
            .iter()
            .cloned()
            .map(|row| figures(row, &fields))
            .collect(),
    )
}

fn totals(ordinary: &Value) -> Value {
    Value::Array(
        ordinary["totals"]
            .as_array()
            .unwrap()
            .iter()
            .cloned()
            .map(|total| {
                figures(
                    total,
                    &[
                        "deduced_unspread_nanos",
                        "deduced_non_usd_plans",
                        "deduced_conflict_plans",
                    ],
                )
            })
            .collect(),
    )
}

pub(super) fn currency_total<'a>(ordinary: &'a Value, currency: &str) -> &'a Value {
    ordinary["totals"]
        .as_array()
        .unwrap()
        .iter()
        .find(|row| row["currency"] == currency)
        .unwrap()
}

#[test]
fn overview_fleet_matches_complete_reports_and_ranks_paths_after_merging() {
    let local = state(LOCAL);
    let peer = state(OWNER);
    seed_computers(&local, Some("0.01"), &["local"], true);
    seed_computers(&peer, Some("0.01"), &["peer"], true);
    let mut input = selection("project");
    input["lists"] = json!(["provider", "alfonso", "model"]);

    let mut this = input.clone();
    this["computers"] = json!("this");
    for computer in [&local, &peer] {
        let own = read(computer, this.clone()).unwrap();
        let keys = own["paths"]["tokens"]["keys"].as_array().unwrap();
        assert_eq!(keys.iter().filter(|key| key.is_string()).count(), 6);
        assert!(!keys.contains(&json!(WINNER)));
    }

    let daemon = Daemon::start(move |target, call| {
        let peer = peer.clone();
        async move {
            if open(&call) {
                return Reply::Invalid;
            }
            if target == "callosum" {
                return peer_roster();
            }
            assert_eq!(target, "fed:owner:astrocyte");
            assert_eq!(call["method"], ops::OP_SHARE_READ);
            Reply::Result(serve(peer, call["params"].clone()).await)
        }
    });
    daemon.install(&local);
    let actual = read(&local, input.clone()).unwrap();
    assert_eq!(
        remote_entry(&actual),
        &json!({"computer":OWNER,"name":"Peer","included":true})
    );
    assert_eq!(actual["first_recorded_ms"], NOVEMBER + HOUR);

    let ordinary = Ordinary::read(&local, &input);
    ordinary.check(&actual, "project");
    let usd = currency_total(&ordinary.current, "USD");
    assert_eq!(usd["allowance_credit"]["nanos"], 10_000_000);
    assert_eq!(
        currency_total(&ordinary.current, "EUR")["total_nanos"],
        5_000
    );
    let project = |name| {
        ordinary.current["rows"]
            .as_array()
            .unwrap()
            .iter()
            .find(|row| row["project"] == name)
            .unwrap()
    };
    assert_eq!(project("/local/fee")["deduced"]["nanos"], 2_500_000);
    assert_eq!(project("/peer/fee")["deduced"]["nanos"], 7_500_000);

    let combined = state(LOCAL);
    seed_computers(&combined, Some("0.01"), &["local", "peer"], true);
    let expected = ordinary.comparisons(&combined, &input);
    assert_eq!(actual["paths"], expected["paths"]);
    assert_eq!(actual["changes"], expected["changes"]);
    assert_eq!(
        actual["paths"]["tokens"]["keys"],
        json!([
            WINNER, "/shared/allowance", "/local/rank-5", "/peer/rank-5", "/local/rank-4", "/peer/rank-4",
            null, {"other":true}
        ])
    );
    assert_eq!(
        actual["paths"]["tokens"]["bars"][1]["cells"][0]["amount"],
        18_000
    );
}

#[test]
fn overview_fleet_accepts_an_undated_peer_with_zero_coverage() {
    let local = state(LOCAL);
    let peer = state(OWNER);
    let daemon = Daemon::start(move |target, call| {
        let peer = peer.clone();
        async move {
            if open(&call) {
                return Reply::Invalid;
            }
            if target == "callosum" {
                return peer_roster();
            }
            assert_eq!(call["params"]["part"], "overview");
            let reply = serve(peer, call["params"].clone()).await;
            let part = serde_json::to_value(unpack(&reply)).unwrap();
            for slot in part["reports"].as_array().unwrap() {
                assert!(slot["report"].get("first_recorded_ms").is_none());
            }
            assert_eq!(
                part["reports"][0]["report"]["attribution_coverage"],
                json!({"attributed_calls":0, "unattributed_calls":0})
            );
            Reply::Result(reply)
        }
    });
    daemon.install(&local);
    let actual = read(&local, selection("alfonso")).unwrap();
    assert_eq!(
        remote_entry(&actual),
        &json!({"computer":OWNER,"name":"Peer","included":true})
    );
    assert!(actual.get("first_recorded_ms").is_none());
    assert_eq!(actual["current"]["rows"], json!([]));
    assert_eq!(
        actual["current"]["attribution_coverage"],
        json!({"attributed_calls":0, "unattributed_calls":0})
    );
}
