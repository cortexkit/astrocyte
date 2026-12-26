use super::*;
use cortexkit_role_budget::MAX_NANOS;
use std::path::Path;
use subc_protocol::MachineId;

mod differs;
mod retained;
mod unreadable;
pub(in crate::state::budget::tests) mod vectors;

pub(super) const OWN: &str = "00000000000000000000000000000001";
pub(super) const PEER: &str = "00000000000000000000000000000002";
const OTHER: &str = "00000000000000000000000000000003";
const DOLLAR: u64 = 1_000_000_000;
const SIX_MINUTES: i64 = 360_000;

fn tracked_state() -> SharedState {
    let state = test_state();
    state.identify_budget_computer(Some(MachineId::parse(OWN).unwrap()));
    state.reconcile_budget_at(NOW, zone("UTC"));
    state
}

fn settings_fingerprint(state: &SharedState) -> String {
    state
        .0
        .desired
        .read()
        .unwrap()
        .config
        .spend_limits
        .fingerprint()
}

pub(super) fn record(computer: &str, written_at_ms: i64, scopes: Vec<Value>) -> Value {
    let periods = BudgetPeriods::at(written_at_ms, zone("UTC").zone()).unwrap();
    json!({
        "v":1, "computer":computer, "written_at_ms":written_at_ms, "time_zone":"UTC",
        "day_start_ms":periods.day.start_ms, "month_start_ms":periods.month.start_ms,
        "limits_fingerprint":"a".repeat(64), "scopes": scopes,
    })
}

fn amounts(priced: u64, held: u64, estimated: u64) -> Value {
    json!({"priced_nanos":priced*DOLLAR,"held_nanos":held*DOLLAR,"estimated_nanos":estimated*DOLLAR})
}

pub(super) fn receive(
    state: &SharedState,
    record: &Value,
    received_at_ms: i64,
) -> Result<bool, String> {
    let key = MachineId::parse(record["computer"].as_str().unwrap()).unwrap();
    state.receive_fleet_totals(&key, &serde_json::to_vec(record).unwrap(), received_at_ms)
}

fn status(state: &SharedState, at: i64) -> Value {
    dispatch_with_clock(state, "spend.limits.status", json!({}), || at).unwrap()
}

fn scoped_request(request_id: &str, dollars: u64) -> Value {
    let mut params = request(request_id, dollars);
    params["agent_id"] = json!("example-agent");
    params["project_id"] = json!("example-project");
    params["credential_id"] = json!("example-sign-in");
    params
}

/// What happens at a limit differs between the computers. That is only worth a
/// warning once there is a limit.
#[test]
fn budget_fleet_computers_without_a_limit_match_whatever_happens_at_one() {
    let fingerprint = |settings: Value| {
        let state = test_state();
        limits(&state, settings);
        settings_fingerprint(&state)
    };
    let with = |limit: Value, at_limit: &str| {
        let mut settings = limit;
        settings["at_limit"] = json!(at_limit);
        fingerprint(settings)
    };
    let untouched = fingerprint(json!({}));
    assert_eq!(with(json!({}), "card"), untouched);
    assert_eq!(
        with(json!({"alfonso":{},"when_unreachable":"stop"}), "card"),
        untouched
    );
    for limit in [
        json!({"overall":{"day_usd":10}}),
        json!({"alfonso_default":{"month_usd":10}}),
        json!({"alfonso":{"fonso":{"day_usd":10}}}),
        json!({"project":{"project":{"day_usd":10}}}),
        json!({"sign_in":{"apikey:one":{"day_usd":10}}}),
        json!({"media":[{"id":"one","scope":{"overall":true},"kind":"image","mode":"ask"}]}),
    ] {
        assert_ne!(
            with(limit.clone(), "card"),
            with(limit.clone(), "refuse"),
            "{limit}"
        );
    }
}

#[test]
fn budget_fleet_counts_every_computer_whose_day_starts_at_the_same_moment() {
    let computer = |id, time_zone| {
        let state = test_state();
        state.identify_budget_computer(Some(MachineId::parse(id).unwrap()));
        limits(
            &state,
            json!({"time_zone":time_zone,"overall":{"day_usd":10}}),
        );
        state.reconcile_budget_inner(NOW, None, Upkeep::default());
        state
    };
    let own = computer(OWN, "Europe/Madrid");
    // Paris and Madrid have the same midnight under two names.
    let peer = computer(PEER, "Europe/Paris");
    let other = computer(OTHER, "America/New_York");
    let now = NOW;
    assert_eq!(settings_fingerprint(&own), settings_fingerprint(&other));
    for (state, id, spend) in [(&own, OWN, 2), (&peer, PEER, 3), (&other, OTHER, 8)] {
        hold(&verdict(state, request(id, spend), now));
    }
    for (target, source, id) in [
        (&own, &peer, PEER),
        (&own, &other, OTHER),
        (&peer, &own, OWN),
    ] {
        let bytes = source.fleet_totals_record(now, None).unwrap().unwrap();
        assert!(target
            .receive_fleet_totals(&MachineId::parse(id).unwrap(), &bytes, now)
            .unwrap());
    }
    for state in [&own, &peer] {
        let status = status(state, now);
        assert_eq!(status["computers"][1]["limits_match"], true);
        assert_eq!(status["computers"][1]["differs"], json!([]));
        assert_eq!(status["overall"]["day"]["held_nanos"], 5 * DOLLAR);
        assert_eq!(
            status["overall"]["day"]["by_computer"][OWN],
            amounts(0, 2, 0)
        );
        assert_eq!(
            status["overall"]["day"]["by_computer"][PEER],
            amounts(0, 3, 0)
        );
        assert!(status["overall"]["day"]["by_computer"].get(OTHER).is_none());
    }
    assert_eq!(
        status(&peer, now)["computers"][1]["time_zone"],
        "Europe/Madrid"
    );
    let shown = status(&own, now);
    assert_eq!(shown["time_zone"], "Europe/Madrid");
    assert_eq!(shown["computers"][1]["time_zone"], "Europe/Paris");
    let excluded = &shown["computers"][2];
    assert_eq!(excluded["time_zone"], "America/New_York");
    assert_eq!(excluded["limits_match"], false);
    assert_eq!(
        excluded["differs"],
        json!([{"what":"time_zone", "here":"Europe/Madrid", "there":"America/New_York"}])
    );
    assert_eq!(
        verdict(&own, request("fleet-crossing", 6), now)["limit"]["spent_nanos"],
        5 * DOLLAR
    );
}

/// Nothing tells this computer that a person has removed another one. So it is
/// listed for a month after its last record, like one that is only switched off.
#[test]
fn budget_fleet_computer_without_a_record_for_over_a_month_is_not_listed() {
    let state = tracked_state();
    let scopes = vec![json!({"scope":"overall", "month":amounts(1, 0, 0)})];
    receive(&state, &record(PEER, NOW, scopes), NOW).unwrap();
    let listed = |days: i64| {
        let at = NOW + days * 86_400_000;
        status(&state, at)["computers"]
            .as_array()
            .unwrap()
            .iter()
            .any(|computer| computer["computer"] == PEER)
    };
    assert!(listed(0));
    assert!(listed(31));
    assert!(!listed(33));
}

/// Two zones can share today's midnight and still end the month at different
/// moments. Then the month's spend counts from its common start, and `differs`
/// says that the calendars aren't the same.
#[test]
fn budget_fleet_zones_that_part_later_this_month_still_differ() {
    // 10 March 2026, 12:00 UTC. Madrid changes its clocks on the 29th, Lagos never.
    let now = 1_773_144_000_000;
    let computer = |id, time_zone| {
        let state = test_state();
        state.identify_budget_computer(Some(MachineId::parse(id).unwrap()));
        limits(
            &state,
            json!({"time_zone":time_zone,"overall":{"month_usd":10}}),
        );
        state.reconcile_budget_inner(now, None, Upkeep::default());
        state
    };
    let own = computer(OWN, "Europe/Madrid");
    let peer = computer(PEER, "Africa/Lagos");
    hold(&verdict(&peer, request("peer", 3), now));
    let bytes = peer.fleet_totals_record(now, None).unwrap().unwrap();
    assert!(own
        .receive_fleet_totals(&MachineId::parse(PEER).unwrap(), &bytes, now)
        .unwrap());
    let status = status(&own, now);
    assert_eq!(status["overall"]["month"]["held_nanos"], 3 * DOLLAR);
    assert_eq!(status["computers"][1]["limits_match"], false);
    assert_eq!(status["computers"][1]["differs"][0]["what"], "time_zone");
}

#[test]
fn budget_unpriced_extension_checks_the_shared_limit_and_keeps_local_reservations() {
    let local = tracked_state();
    let remote = test_state();
    remote.identify_budget_computer(Some(MachineId::parse(PEER).unwrap()));
    for state in [&local, &remote] {
        limits(state, json!({"overall":{"day_usd":5}, "time_zone":"UTC"}));
        state.reconcile_budget_at(NOW, zone("UTC"));
    }
    let placed = verdict(&local, request("local", 2), NOW);
    let id = hold(&placed);
    let receive_remote = |at| {
        let bytes = remote.fleet_totals_record(at, None).unwrap().unwrap();
        assert!(local
            .receive_fleet_totals(&MachineId::parse(PEER).unwrap(), &bytes, at)
            .unwrap());
    };
    hold(&verdict(&remote, request("remote", 2), NOW));
    receive_remote(NOW);
    let step = |request_id| json!({"request_id":request_id, "hold_id":id, "kind":"model"});
    let reply = verdict(&local, step("below"), NOW + 1);
    assert_eq!(hold(&reply), id);
    assert_eq!(
        status(&local, NOW + 1)["overall"]["day"]["by_computer"][OWN],
        amounts(0, 2, 0)
    );

    hold(&verdict(&remote, request("remote-next", 1), NOW + 2));
    receive_remote(NOW + 2);
    let refused = verdict(&local, step("at-limit"), NOW + 3);
    assert_eq!(refused["decision"], "refuse");
    assert_eq!(refused["limit"]["spent_nanos"], 5 * DOLLAR);
    assert_eq!(verdict(&local, step("below"), NOW + 4), reply);
    local.with_budget_ledger(|ledger, _, _| {
        assert!(ledger.holds.by_increment("at-limit").is_none());
    });
}

#[test]
fn budget_fleet_verdict_sums_each_scope_and_period_across_computers() {
    for (scope, id) in [
        ("overall", None),
        ("alfonso", Some("example-agent")),
        ("project", Some("example-project")),
        ("sign_in", Some("example-sign-in")),
    ] {
        for (period, setting) in [("day", "day_usd"), ("month", "month_usd")] {
            let state = tracked_state();
            let cap = json!({(setting):10});
            limits(
                &state,
                match id {
                    Some(id) => json!({(scope):{(id):cap}}),
                    None => json!({(scope):cap}),
                },
            );
            hold(&verdict(&state, scoped_request("local-work", 2), NOW));
            for (computer, spend) in [(PEER, amounts(4, 2, 1)), (OTHER, amounts(1, 0, 0))] {
                // Only the chosen scope and period sum to the amount at the limit.
                let mut row = json!({"scope":scope,(period):spend});
                let mut scopes = vec![];
                if let Some(id) = id {
                    row["id"] = json!(id);
                    scopes.push(json!({"scope":"overall", "month":amounts(40, 0, 0)}));
                    scopes
                        .push(json!({"scope":scope, "id":"unrelated", (period):amounts(50, 0, 0)}));
                }
                scopes.push(row);
                assert!(receive(&state, &record(computer, NOW, scopes), NOW).unwrap());
            }
            let reply = verdict(&state, scoped_request("would-cross", 1), NOW);
            assert_eq!(reply["decision"], "refuse", "{scope}/{period}");
            assert_eq!(reply["limit"]["scope"], scope);
            assert_eq!(reply["limit"]["period"], period);
            assert_eq!(reply["limit"]["spent_nanos"], 10 * DOLLAR);
            assert!(reply["limit"].get("held_nanos").is_none());
            crate::state::budget::assert_reserved(
                &state,
                &scoped_request("would-cross", 1),
                NOW,
                4 * DOLLAR,
            );
            let status = status(&state, NOW);
            let row = id.map_or(&status[scope], |id| &status[scope][id]);
            assert_eq!(row[period]["priced_nanos"], 5 * DOLLAR);
            assert_eq!(row[period]["held_nanos"], 4 * DOLLAR);
            assert_eq!(row[period]["estimated_nanos"], DOLLAR);
            assert_eq!(row[period]["by_computer"][OWN], amounts(0, 2, 0));
            assert_eq!(row[period]["by_computer"][PEER], amounts(4, 2, 1));
            assert_eq!(row[period]["by_computer"][OTHER], amounts(1, 0, 0));
            assert_eq!(row[period]["reached"], true);
            state.with_budget_ledger(|ledger, _, _| {
                assert!(ledger.holds.by_increment("would-cross").is_none())
            });
        }
    }
}

#[test]
fn budget_fleet_verdict_counts_stale_totals_whenever_local_mode_permits_checking() {
    for mode in ["keep_going", "stop"] {
        let state = tracked_state();
        limits(
            &state,
            json!({"when_unreachable":mode,"overall":{"day_usd":10}}),
        );
        let later = NOW + SIX_MINUTES;
        state.note_fleet_totals_published(later - 1, later - 1, None);
        state.note_fleet_totals_read(later);
        assert!(receive(
            &state,
            &record(
                PEER,
                NOW,
                vec![json!({"scope":"overall","day":amounts(10, 0, 0)})]
            ),
            later
        )
        .unwrap());
        let status = status(&state, later);
        assert_eq!(status["computers"][1]["stale"], true);
        assert_eq!(status["synced_at_ms"], later - 1);
        let reply = verdict(&state, request("stale-crossing", 1), later);
        assert_eq!(reply["decision"], "refuse");
        assert_eq!(reply["limit"]["spent_nanos"], 10 * DOLLAR);
        assert!(state.flush_budget_mirror().unwrap());
        assert_eq!(status["overall"]["day"]["priced_nanos"], 10 * DOLLAR);
    }
}

/// A hold ends by itself 30 minutes after its last question, also on a computer that
/// sleeps and can't say so. What it had spent goes on counting.
#[test]
fn budget_fleet_reservations_of_a_sleeping_computer_end_after_thirty_minutes() {
    let state = tracked_state();
    limits(
        &state,
        json!({"overall":{"day_usd":10,"month_usd":10}, "at_limit":"refuse"}),
    );
    let spend = amounts(1, 6, 2);
    let scopes = vec![json!({"scope":"overall", "day":spend, "month":spend})];
    assert!(receive(&state, &record(PEER, NOW, scopes.clone()), NOW).unwrap());
    let ended = NOW + 30 * 60_000;
    for (now, held) in [(ended - 1, 6), (ended, 0)] {
        let status = status(&state, now);
        for period in ["day", "month"] {
            let row = &status["overall"][period];
            assert_eq!(row["held_nanos"], held * DOLLAR, "{period}");
            assert_eq!(row["by_computer"][PEER], amounts(1, held, 2), "{period}");
        }
    }
    let refused = verdict(&state, request("before", 2), ended - 1);
    assert_eq!(refused["decision"], "refuse");
    assert_eq!(refused["limit"]["spent_nanos"], 9 * DOLLAR);
    assert!(refused["limit"].get("held_nanos").is_none());
    crate::state::budget::assert_reserved(&state, &request("before", 2), ended - 1, 6 * DOLLAR);
    let refused = verdict(&state, request("after", 8), ended);
    assert_eq!(refused["limit"]["spent_nanos"], 3 * DOLLAR);
    assert!(refused["limit"].get("held_nanos").is_none());
    crate::state::budget::assert_reserved(&state, &request("after", 8), ended, 0);
    // Under `stop`, the refusal without current totals names the same sum.
    limits(
        &state,
        json!({"overall":{"day_usd":10}, "when_unreachable":"stop"}),
    );
    let unsynced = verdict(&state, request("unsynced", 1), ended);
    assert_eq!(unsynced["limit"]["reason"], "totals_unsynced");
    assert_eq!(unsynced["limit"]["spent_nanos"], 3 * DOLLAR);
    assert!(unsynced["limit"].get("held_nanos").is_none());

    limits(&state, json!({"overall":{"day_usd":10}}));
    hold(&verdict(&state, request("fits", 7), ended));
    // Once the computer is awake again, its new record says what it holds.
    assert!(receive(&state, &record(PEER, ended, scopes), ended).unwrap());
    let status = status(&state, ended);
    assert_eq!(status["overall"]["day"]["held_nanos"], 13 * DOLLAR);
}

#[test]
fn budget_fleet_excludes_old_periods_independently_and_ignores_own_id() {
    let state = tracked_state();
    let older = NOW - 24 * 60 * 60_000;
    let last_month = older - 24 * 60 * 60_000;
    let scopes =
        vec![json!({"scope":"overall", "day":amounts(10, 0, 0), "month":amounts(10, 0, 0)})];
    assert!(!receive(&state, &record(OWN, NOW, scopes.clone()), NOW).unwrap());
    assert!(receive(&state, &record(PEER, older, scopes.clone()), NOW).unwrap());
    assert!(receive(&state, &record(OTHER, last_month, scopes), NOW).unwrap());
    let status = status(&state, NOW);
    assert_eq!(status["computers"].as_array().unwrap().len(), 3);
    assert!(status["overall"]["day"]["by_computer"].get(PEER).is_none());
    assert_eq!(status["overall"]["day"]["priced_nanos"], 0);
    assert_eq!(status["overall"]["month"]["priced_nanos"], 10 * DOLLAR);
    assert!(status["overall"]["month"]["by_computer"]
        .get(OTHER)
        .is_none());
    limits(&state, json!({"overall":{"day_usd":10,"month_usd":11}}));
    hold(&verdict(&state, request("fits-both-periods", 1), NOW));
}

#[test]
fn budget_fleet_stop_needs_both_recent_operations_and_never_cards_unsynced() {
    let state = tracked_state();
    limits(
        &state,
        json!({"when_unreachable":"stop", "at_limit":"card", "overall":{"day_usd":9},
        "sign_in":{"example-sign-in":{"day_usd":10}}}),
    );
    state.0.budget.published.write().unwrap().card_capabilities =
        Some(cards::Capabilities::default());
    let scopes = vec![
        json!({"scope":"overall", "day":amounts(2, 0, 0)}),
        json!({"scope":"sign_in", "id":"example-sign-in", "day":amounts(1, 0, 0)}),
    ];
    assert!(receive(&state, &record(PEER, NOW, scopes), NOW).unwrap());
    let refuse = |id, at| {
        let reply = verdict(&state, scoped_request(id, 1), at);
        assert_eq!(reply["decision"], "refuse");
        assert_eq!(reply["limit"]["scope"], "sign_in");
        assert_eq!(reply["limit"]["reason"], "totals_unsynced");
        assert_eq!(reply["limit"]["spent_nanos"], DOLLAR);
        assert_no_acknowledgement(&state, id);
    };
    refuse("no-sync", NOW);
    state.note_fleet_totals_read(NOW);
    refuse("only-read", NOW);
    state.note_fleet_totals_published(NOW + 1, NOW + 2, None);
    refuse("expired-read", NOW + 60_001);
    state.note_fleet_totals_read(NOW + 60_001);
    refuse("expired-write", NOW + 60_003);
    state.note_fleet_totals_published(NOW + 60_003, NOW + 60_004, None);
    let synced = status(&state, NOW + 60_004);
    assert_eq!(synced["synced_at_ms"], NOW + 60_001);
    assert_eq!(synced["computers"][0]["written_at_ms"], NOW + 60_003);
    hold(&verdict(&state, scoped_request("synced", 1), NOW + 60_004));
}

#[test]
fn budget_fleet_without_machine_id_keeps_local_totals_and_is_never_synced() {
    let (state, _) = fixture();
    let (_listening, problems) = crate::test_support::listen_to_problems();
    state.identify_budget_computer(Some(MachineId::parse(OWN).unwrap()));
    assert!(problems.lock().unwrap().is_empty());
    // Every new connection names it again; the log says it once.
    state.identify_budget_computer(None);
    state.identify_budget_computer(None);
    let logged = std::mem::take(&mut *problems.lock().unwrap());
    assert!(
        matches!(&logged[..], [line] if line.contains("did not provide a machine ID")),
        "{logged:?}"
    );
    limits(&state, json!({"overall":{"day_usd":10}}));
    let scopes = vec![json!({"scope":"overall", "day":amounts(9, 0, 0)})];
    assert!(!receive(&state, &record(PEER, NOW, scopes), NOW).unwrap());
    assert!(state.fleet_totals_record(NOW, None).unwrap().is_none());
    let local = status(&state, NOW);
    assert_eq!(local["overall"]["day"]["priced_nanos"], PRICE);
    assert_eq!(local["overall"]["day"]["by_computer"], json!({}));
    assert_eq!(local["computers"], json!([]));
    hold(&verdict(&state, request("local-only", 1), NOW));
    assert!(state.flush_budget_mirror().unwrap());
    limits(
        &state,
        json!({"overall":{"day_usd":10}, "when_unreachable":"stop"}),
    );
    state.note_fleet_totals_read(NOW);
    state.note_fleet_totals_published(NOW, NOW, None);
    assert!(status(&state, NOW)["synced_at_ms"].is_null());
    assert_eq!(
        verdict(&state, request("missing-id", 1), NOW)["decision"],
        "refuse"
    );
    assert_no_acknowledgement(&state, "missing-id");
    hold(&verdict(&state, request("free", 0), NOW));
    limits(&state, json!({"when_unreachable":"stop"}));
    assert_eq!(
        verdict(&state, request("no-limit", 1), NOW),
        json!({"decision":"allow"})
    );
}

#[test]
fn budget_fleet_status_watch_advances_for_changed_remote_status_only() {
    let state = tracked_state();
    let mut watch = state.open_budget_watch().unwrap();
    let before = watch.borrow_and_update().status_revision;
    let scopes = vec![json!({"scope":"overall", "day":amounts(9, 0, 0)})];
    let mut remote = record(PEER, NOW, scopes);
    remote["limits_fingerprint"] = json!(settings_fingerprint(&state));
    assert!(receive(&state, &remote, NOW).unwrap());
    assert!(watch.has_changed().unwrap());
    assert!(watch.borrow_and_update().status_revision > before);
    assert!(receive(&state, &remote, NOW + 1).unwrap());
    assert!(!watch.has_changed().unwrap());
    let current = status(&state, NOW + 1);
    assert_eq!(current["computers"][1]["limits_match"], true);
    let older = record(PEER, NOW - 1, vec![json!({"scope":"overall"})]);
    assert!(!receive(&state, &older, NOW + 1).unwrap());
    remote["written_at_ms"] = json!(NOW + 2);
    remote["limits_fingerprint"] = json!("0".repeat(64));
    assert!(receive(&state, &remote, NOW + 2).unwrap());
    let mismatched = status(&state, NOW + 2);
    assert!(watch.has_changed().unwrap());
    assert_eq!(mismatched["computers"][1]["limits_match"], false);
    assert_eq!(mismatched["overall"]["day"]["priced_nanos"], 9 * DOLLAR);
    assert_eq!(watch.borrow_and_update().events_cursor, 0);
}

#[test]
fn budget_fleet_record_keeps_configured_scopes_and_nonzero_default_alfonsos() {
    let state = tracked_state();
    limits(
        &state,
        json!({"overall":{"day_usd":10}, "alfonso_default":{"day_usd":12},
        "alfonso":{"example-override":{"month_usd":20}}, "project":{"configured":{"day_usd":30}},
        "sign_in":{"configured":{"month_usd":40}}}),
    );
    hold(&verdict(&state, scoped_request("example-work", 2), NOW));
    let bytes = state.fleet_totals_record(NOW, None).unwrap().unwrap();
    let record: Value = serde_json::from_slice(&bytes).unwrap();
    assert_eq!(
        record["scopes"],
        json!([
            {"scope":"overall", "day":amounts(0, 2, 0), "month":amounts(0, 2, 0)},
            {"scope":"alfonso", "id":"example-agent", "day":amounts(0, 2, 0), "month":amounts(0, 2, 0)},
            {"scope":"alfonso", "id":"example-override"}, {"scope":"project", "id":"configured"},
            {"scope":"project", "id":"example-project", "day":amounts(0, 2, 0), "month":amounts(0, 2, 0)},
            {"scope":"sign_in", "id":"configured"},
            {"scope":"sign_in", "id":"example-sign-in", "day":amounts(0, 2, 0), "month":amounts(0, 2, 0)},
        ])
    );
    let peer = test_state();
    peer.identify_budget_computer(Some(MachineId::parse(PEER).unwrap()));
    assert!(peer
        .receive_fleet_totals(&MachineId::parse(OWN).unwrap(), &bytes, NOW)
        .unwrap());
    assert_eq!(
        status(&state, NOW)["project"]["example-project"]["day"]["held_nanos"],
        2 * DOLLAR
    );
}

/// The laptop has a limit for a project and the desktop has none, or doesn't have it
/// yet. What the desktop spends on the project still counts on the laptop.
#[test]
fn budget_fleet_limit_set_on_one_computer_counts_what_another_spent_on_it() {
    for scope in ["alfonso", "project", "sign_in"] {
        let id = match scope {
            "alfonso" => "example-agent",
            "project" => "example-project",
            _ => "example-sign-in",
        };
        let desktop = test_state();
        desktop.identify_budget_computer(Some(MachineId::parse(PEER).unwrap()));
        limits(&desktop, json!({"overall":{"day_usd":1000}}));
        desktop.reconcile_budget_at(NOW, zone("UTC"));
        hold(&verdict(&desktop, scoped_request("desktop", 15), NOW));
        let bytes = desktop.fleet_totals_record(NOW, None).unwrap().unwrap();

        let laptop = tracked_state();
        limits(&laptop, json!({(scope):{(id):{"month_usd":20}}}));
        hold(&verdict(&laptop, scoped_request("laptop", 4), NOW));
        assert!(laptop
            .receive_fleet_totals(&MachineId::parse(PEER).unwrap(), &bytes, NOW)
            .unwrap());
        let refused = verdict(&laptop, scoped_request("over", 2), NOW);
        assert_eq!(refused["decision"], "refuse", "{scope}: {refused}");
        assert_eq!(refused["limit"]["spent_nanos"], 19 * DOLLAR, "{scope}");
        assert_eq!(
            status(&laptop, NOW)[scope][id]["month"]["by_computer"][PEER],
            amounts(0, 15, 0),
            "{scope}"
        );
    }
}

/// A record takes 64 KiB. This computer stays synced when not everything fits, and
/// what it leaves out is what matters least to a limit.
#[test]
fn budget_fleet_full_record_leaves_out_the_smallest_scopes_without_a_limit() {
    use astrocyte_core::budget_totals::PricedSpend;

    let state = tracked_state();
    limits(
        &state,
        json!({"overall":{"day_usd":10}, "when_unreachable":"stop",
            "project":{"limited":{"month_usd":10}}}),
    );
    let project = |number: i128| format!("project-{number:04}-{}", "x".repeat(40));
    {
        let mut published = state.0.budget.published.write().unwrap();
        let totals = Arc::make_mut(published.totals.as_mut().unwrap());
        // The order of the names is the reverse of the order of the amounts.
        for number in 0..1000 {
            let spend = PricedSpend {
                day_nanos: 0,
                month_nanos: i128::from(DOLLAR) * (1000 - number),
            };
            totals.scopes.insert(Scope::Project(project(number)), spend);
        }
        let little = PricedSpend {
            day_nanos: 0,
            month_nanos: 1,
        };
        totals
            .scopes
            .insert(Scope::Project("limited".into()), little);
    }

    let (_listening, problems) = crate::test_support::listen_to_problems();
    let bytes = state.fleet_totals_record(NOW, None).unwrap().unwrap();
    assert!(bytes.len() < 64 * 1024);
    assert!(bytes.len() > 62 * 1024, "{} bytes", bytes.len());
    let record: Value = serde_json::from_slice(&bytes).unwrap();
    let sent: Vec<_> = record["scopes"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|row| row["scope"] == "project")
        .map(|row| row["id"].as_str().unwrap().to_owned())
        .collect();
    let largest = sent.len() - 1;
    let mut expected = vec!["limited".to_owned()];
    expected.extend((0..i128::try_from(largest).unwrap()).map(project));
    assert_eq!(sent, expected);

    // A record is made every second, and the log says it once.
    state.fleet_totals_record(NOW + 1, None).unwrap().unwrap();
    let logged = std::mem::take(&mut *problems.lock().unwrap());
    let left_out = format!("left_out: {}", 1000 - largest);
    assert!(
        matches!(&logged[..], [line] if line.contains("leave out") && line.contains(&left_out)),
        "{left_out}: {logged:?}"
    );

    state.note_fleet_totals_published(NOW, NOW, None);
    state.note_fleet_totals_read(NOW);
    hold(&verdict(&state, request("still-synced", 1), NOW));
}

/// Adds a member that this version doesn't know to every object in `value`.
fn with_newer_members(value: &mut Value) {
    match value {
        Value::Array(items) => items.iter_mut().for_each(with_newer_members),
        Value::Object(members) => {
            members.values_mut().for_each(with_newer_members);
            members.insert("added_later".into(), json!({"any": [1, null]}));
        }
        _ => {}
    }
}

/// People update their computers one after the other. Until this one is
/// updated, too, the other one's spending still counts toward its limits.
#[test]
fn budget_fleet_record_from_a_newer_tracker_still_counts() {
    let state = tracked_state();
    let usual = record(
        PEER,
        NOW,
        vec![
            json!({"scope":"overall", "day":amounts(3, 2, 1), "month":amounts(4, 2, 1)}),
            json!({"scope":"alfonso", "id":"example-agent", "day":amounts(3, 0, 0)}),
        ],
    );
    assert!(receive(&state, &usual, NOW).unwrap());
    let expected = status(&state, NOW);

    let mut newer = usual.clone();
    newer["media"] = json!([{
        "rule_id":"rule", "rule_digest":"a".repeat(64), "window_start_ms":0,
        "priced_nanos":1, "held_nanos":0, "estimated_nanos":0,
    }]);
    let usage = json!({"unit":"usd", "days":[[1, "5"]]});
    let scopes = newer["scopes"].as_array_mut().unwrap();
    scopes.push(json!({"scope":"some_later_scope", "day":amounts(9, 0, 0)}));
    scopes.push(json!({"scope":"some_later_scope", "id":"other", "day":amounts(0, 0, 0)}));
    with_newer_members(&mut newer);
    // Its keys are credential ids, so a later version can't add members to it.
    newer["allowance_usage"] = json!({"apikey:example": usage});
    with_newer_members(&mut newer["allowance_usage"]["apikey:example"]);

    let other = tracked_state();
    assert!(receive(&other, &newer, NOW).unwrap());
    let read = status(&other, NOW);
    assert_eq!(read["overall"], expected["overall"]);
    assert_eq!(read["alfonso"], expected["alfonso"]);
}

#[test]
fn budget_fleet_decoder_rejects_bad_records_without_changing_totals() {
    let state = tracked_state();
    let row = json!({"scope":"overall", "day":amounts(3, 0, 0)});
    let good = record(PEER, NOW, vec![row.clone()]);
    assert!(receive(&state, &good, NOW).unwrap());
    for (field, invalid) in [
        ("v", json!(2)),
        ("v", json!("1")),
        ("name", Value::Null),
        ("name", json!("")),
        ("limits_fingerprint", json!("not-a-digest")),
        ("written_at_ms", json!(false)),
        ("time_zone", json!("Not/An_IANA_Zone")),
        ("scopes", json!([])),
        ("scopes", json!([row, row])),
        ("scopes", json!([{"scope":"overall", "id":null}])),
        ("scopes", json!([{"scope":"overall", "day":null}])),
        (
            "scopes",
            json!([{"scope":"overall", "day":amounts(0, 0, 0)}]),
        ),
        (
            "scopes",
            json!([{"scope":"overall", "day":{"priced_nanos":MAX_NANOS + 1, "held_nanos":0, "estimated_nanos":0}}]),
        ),
        (
            "scopes",
            json!([{"scope":"overall", "day":{"priced_nanos":-1, "held_nanos":0, "estimated_nanos":0}}]),
        ),
    ] {
        let mut bad = good.clone();
        bad[field] = invalid;
        assert!(receive(&state, &bad, NOW + 1).is_err(), "accepted {bad}");
    }
    let bytes = serde_json::to_string(&good).unwrap();
    let peer = MachineId::parse(PEER).unwrap();
    let duplicate = format!("{{\"v\":1,{}", &bytes[1..]);
    assert!(state
        .receive_fleet_totals(&peer, duplicate.as_bytes(), NOW + 1)
        .is_err());
    assert!(state
        .receive_fleet_totals(&MachineId::parse(OTHER).unwrap(), bytes.as_bytes(), NOW + 1)
        .is_err());
    assert!(state
        .receive_fleet_totals(&peer, &vec![b' '; 64 * 1024], NOW + 1)
        .is_err());
    assert_eq!(
        status(&state, NOW + 1)["overall"]["day"]["priced_nanos"],
        3 * DOLLAR
    );
}

#[test]
fn budget_fleet_oversize_local_record_requires_a_fresh_publication() {
    let state = tracked_state();
    let base = json!({"when_unreachable":"stop", "overall":{"day_usd":10}});
    let mut large = base.clone();
    large["project"] = (0..1000)
        .map(|id| {
            (
                format!("project-{id:04}-{}", "x".repeat(40)),
                json!({"day_usd":2}),
            )
        })
        .collect::<serde_json::Map<_, _>>()
        .into();
    limits(&state, large);
    state.note_fleet_totals_published(NOW, NOW, None);
    state.note_fleet_totals_read(NOW);
    assert!(state.fleet_totals_record(NOW, None).unwrap().is_none());
    limits(&state, base);
    assert!(state.fleet_totals_record(NOW, None).unwrap().is_some());
    assert_eq!(
        verdict(&state, request("oversize-record", 1), NOW)["decision"],
        "refuse"
    );
    assert_no_acknowledgement(&state, "oversize-record");
    state.note_fleet_totals_published(NOW, NOW, None);
    hold(&verdict(&state, request("record-published", 1), NOW));
}
