use std::sync::OnceLock;

use tokio::runtime::Handle;

use super::allowance_vectors::{seed, NOW};
use super::report_rounds::peer_roster;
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
fn fleet_quota_has_its_own_three_second_peer_deadline() {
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
            &reply["computers"][1],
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
    for (stalled, advance, closed_count) in [
        ("allowance_calendar", 1_600, 1),
        ("allowance_evidence", 3_100, 2),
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
                        return Reply::Result(serve_share(stalled_peer, part.clone()).await);
                    }
                    Reply::Result(serve_share(healthy, part.clone()).await)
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
        let reply = shared_credit::report(&local, shared_credit::report_params()).unwrap();
        assert_eq!(
            shared_credit::entry(&reply, OTHER)["reason"],
            "timeout",
            "{stalled}"
        );
        assert_eq!(
            shared_credit::entry(&reply, OWNER)["included"],
            true,
            "{stalled}"
        );
        assert_eq!(reply["credit_warnings"], json!([]));
        let total = &reply["totals"][0];
        assert_eq!(total["events_total"], 1);
        assert_eq!(total["total_nanos"], 0);
        assert_eq!(total["allowance_credit"]["nanos"], 6_000_000);
    }
}
