use std::sync::OnceLock;

use tokio::runtime::Handle;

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
