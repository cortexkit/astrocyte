use std::sync::OnceLock;

use tokio::runtime::Handle;

use super::super::shared_credit;
use super::*;
use crate::fleet::reads::PAUSE_SESSION_CLOCK;

#[derive(Clone, Default)]
struct Clock(Arc<OnceLock<Handle>>);

impl Clock {
    fn for_next_session() -> Self {
        let clock = Self::default();
        assert!(PAUSE_SESSION_CLOCK.replace(Some(clock.0.clone())).is_none());
        clock
    }

    async fn advance_ms(&self, ms: u64) {
        let client = self.0.get().expect("session installed its clock");
        let advance = client.spawn(tokio::time::advance(Duration::from_millis(ms)));
        if let Err(error) = tokio::time::timeout(HANG_GUARD, advance).await.unwrap() {
            // Advancing past an exchange deadline can end the session before
            // Tokio's advance future gets polled again.
            assert!(error.is_cancelled(), "{error}");
        }
    }
}

#[test]
fn overview_fleet_deadline_shares_fifteen_seconds_from_discovery() {
    // Both results take 8 seconds of allowance replies. Including discovery,
    // the final replies would arrive at 14.75 and 15.25 virtual seconds.
    for (overview_delay, included) in [(6_000, true), (6_500, false)] {
        let local = state(LOCAL);
        let peer = state(OWNER);
        seed_plan(&local);
        seed(&peer, false);

        let clock = Clock::for_next_session();
        let daemon = Daemon::start(move |target, request| {
            let clock = clock.clone();
            let peer = peer.clone();
            async move {
                if open(&request) {
                    assert_ne!(target, "fed:other:astrocyte");
                    return Reply::Invalid;
                }
                if target == "callosum" {
                    clock.advance_ms(750).await;
                    let mut offline = computer(OTHER, "other", json!("Away"), true, false);
                    offline["away_since_ms"] = json!("123");
                    return roster(vec![
                        computer(OWNER, "owner", json!("Peer"), true, true),
                        offline,
                    ]);
                }
                let part = &request["params"];
                let delay = match part["part"].as_str().unwrap() {
                    "allowance_usage" => 2_000,
                    "overview" => overview_delay,
                    other => panic!("unexpected share {other}"),
                };
                let reply = fixture::serve(peer, part.clone()).await;
                clock.advance_ms(delay).await;
                Reply::Result(reply)
            }
        });
        daemon.install(&local);

        let reply = read(&local, params()).unwrap();
        assert_eq!(
            remote_entry(&reply),
            &if included {
                json!({"computer":OWNER,"name":"Peer","included":true})
            } else {
                json!({"computer":OWNER,"name":"Peer","included":false,"reason":"timeout"})
            }
        );
        assert_eq!(reply["computers"][0]["computer"], LOCAL);
        assert_eq!(reply["computers"][0]["included"], true);
        assert_eq!(
            reply["computers"][2],
            json!({"computer":OTHER,"name":"Away","included":false,
                "reason":"offline","away_since_ms":123})
        );
        assert_eq!(
            reply["current"]["rows"][0]["events_total"],
            if included { 2 } else { 1 }
        );
        assert_eq!(
            reply["current"]["totals"][0]["total_nanos"],
            if included { 2_000_000 } else { 1_000_000 }
        );
        let requests = daemon.requests();
        let parts: Vec<_> = requests[1..]
            .iter()
            .map(|(_, request)| request["params"]["part"].as_str().unwrap())
            .collect();
        assert_eq!(
            parts,
            [
                "allowance_usage",
                "allowance_usage",
                "allowance_usage",
                "allowance_usage",
                "overview"
            ]
        );
    }
}

#[test]
fn overview_fleet_deadline_leaves_other_reads_at_three_seconds() {
    for (body_delay, included) in [(2_750, true), (3_250, false)] {
        let local = state(LOCAL);
        let clock = Clock::for_next_session();
        let daemon = Daemon::start(move |target, request| {
            let clock = clock.clone();
            async move {
                if open(&request) {
                    return Reply::Invalid;
                }
                if target == "callosum" {
                    clock.advance_ms(750).await;
                    return peer_roster();
                }
                assert_eq!(request["params"]["part"], "quota");
                clock.advance_ms(body_delay).await;
                Reply::Result(json!({"windows":[],"earliest_sample_ms":null,"data_through_ms":80}))
            }
        });
        daemon.install(&local);

        let reply = run(&local, ops::OP_QUOTA_HISTORY, quota()).unwrap();
        assert_eq!(
            remote_entry(&reply),
            &if included {
                json!({"computer":OWNER,"name":"Peer","included":true,"data_through_ms":80})
            } else {
                json!({"computer":OWNER,"name":"Peer","included":false,"reason":"timeout"})
            }
        );
    }
}

#[test]
fn shared_credit_deadline_excludes_only_the_stalled_peer() {
    for (is_overview, stalled, advance, closed_count) in [
        (false, "allowance_calendar", 1_600, 1),
        (false, "allowance_evidence", 3_100, 2),
        (true, "allowance_calendar", 5_100, 1),
        (true, "allowance_evidence", 7_600, 2),
    ] {
        let local = state(LOCAL);
        local.reconcile_budget_in_utc_for_test(NOW);
        let healthy = state(OWNER);
        seed(&healthy, true);
        let stalled_peer = state(OTHER);
        let clock = Clock::for_next_session();
        let closed = Arc::new(tokio::sync::Notify::new());
        let ready = closed.clone();
        let count = AtomicUsize::new(0);
        let daemon = Daemon::start_with_close(
            move |target, request| {
                let clock = clock.clone();
                let healthy = healthy.clone();
                let stalled_peer = stalled_peer.clone();
                let ready = ready.clone();
                async move {
                    if open(&request) {
                        return Reply::Invalid;
                    }
                    if target == "callosum" {
                        return roster(vec![
                            computer(OWNER, "owner", json!("Healthy"), true, true),
                            computer(OTHER, "other", json!("Stalled"), true, true),
                        ]);
                    }
                    let part = &request["params"];
                    if target == "fed:other:astrocyte" {
                        if part["part"] == stalled {
                            tokio::time::timeout(HANG_GUARD, ready.notified())
                                .await
                                .unwrap();
                            clock.advance_ms(advance).await;
                            return Reply::Invalid;
                        }
                        assert_eq!(part["part"], "allowance_calendar");
                        return Reply::Result(fixture::serve(stalled_peer, part.clone()).await);
                    }
                    let reply = fixture::serve(healthy, part.clone()).await;
                    if is_overview && part["part"] == "overview" {
                        // Six seconds exceeds one third of the original deadline.
                        // A fast earlier phase leaves extra time for the figures.
                        clock.advance_ms(6_000).await;
                    }
                    Reply::Result(reply)
                }
            },
            move |target| {
                if target == "fed:owner:astrocyte"
                    && count.fetch_add(1, Ordering::SeqCst) + 1 == closed_count
                {
                    closed.notify_one();
                }
            },
        );
        daemon.install(&local);
        let reply = if is_overview {
            let mut input = params();
            input["credit_history"] = json!("shared");
            read(&local, input).unwrap()
        } else {
            shared_credit::report(&local, shared_credit::report_params()).unwrap()
        };
        assert_eq!(
            shared_credit::entry(&reply, OTHER)["reason"],
            "timeout",
            "{is_overview}: {stalled}"
        );
        assert_eq!(
            shared_credit::entry(&reply, OWNER)["included"],
            true,
            "{is_overview}: {stalled}"
        );
        assert_eq!(reply["credit_warnings"], json!([]));
        let total = if is_overview {
            &reply["current"]["totals"][0]
        } else {
            &reply["totals"][0]
        };
        assert_eq!(total["events_total"], 1);
        assert_eq!(total["total_nanos"], 0);
        if !is_overview {
            assert_eq!(total["allowance_credit"]["nanos"], 6_000_000);
        }
    }
}
