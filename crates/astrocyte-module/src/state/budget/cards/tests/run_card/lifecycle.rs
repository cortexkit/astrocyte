use std::sync::atomic::{AtomicI64, AtomicUsize, Ordering};

use cortexkit_role_budget::VerdictReply;

use super::*;

const AT: i64 = FIRST_OF_MONTH + 10;
const MACHINE: &str = "00000000000000000000000000000001";

fn saved(state: &SharedState, id: &str) -> BudgetCard {
    state.with_budget_ledger(|ledger, _, _| ledger.cards()[id].clone())
}

fn run_verdict(state: &SharedState, clock: impl FnOnce() -> i64) -> VerdictReply {
    let mut params = request("run-step", 6, None);
    params["run_id"] = json!("example-run");
    let ask = cortexkit_role_budget::decode_verdict_ask(&params).unwrap();
    state
        .budget_verdict_with_clock(ask, "broca", false, clock)
        .unwrap()
        .0
}

fn pending_run(state: &SharedState, presence: bool) -> BudgetCard {
    pending_run_with_limits(state, presence, 5, 100)
}

fn pending_run_with_limits(
    state: &SharedState,
    presence: bool,
    day: u64,
    month: u64,
) -> BudgetCard {
    prepare(state, day, month);
    state.identify_budget_computer_from_hello_at(Some(MACHINE), AT);
    state.publish_card_capabilities(Some(capabilities_with_presence(presence)));
    let reply = json!(run_verdict(state, || AT));
    saved(state, pending_id(&reply))
}

#[tokio::test]
async fn run_card_pending_withdrawal_before_and_after_filing() {
    for (filed, presence) in [(false, true), (true, true), (true, false)] {
        let state = test_state();
        let pending = pending_run(&state, presence);
        assert!(pending.names_run());
        assert_eq!(run_question(&pending).is_some(), presence);
        let peer = Fake::default();
        if filed {
            flush_and_file(&state, &peer, AT + 1).await;
            state.reload_budget_with_clock(|| AT + 2).unwrap();
        }
        let retry = json!(run_verdict(&state, || AT + 2));
        assert_eq!(pending_id(&retry), pending.card_id);
        assert!(!state
            .withdraw_card_using(&pending.request_id, "thalamus-harness", &peer, AT + 3)
            .await
            .unwrap());
        assert!(state
            .withdraw_card_using(&pending.request_id, "broca", &peer, AT + 3)
            .await
            .unwrap());
        assert_eq!(saved(&state, &pending.card_id).state, "abandoned");
        assert!(state.flush_budget_mirror().unwrap());
        state.reload_budget_with_clock(|| AT + 4).unwrap();
        assert!(!state
            .withdraw_card_using(&pending.request_id, "broca", &peer, AT + 4)
            .await
            .unwrap());
        assert!(state.pending_card_work(|| AT + 4).is_empty());
        let records = peer.0.lock().unwrap();
        if filed {
            assert_eq!(records.records[&pending.card_id]["state"], "withdrawn");
        } else {
            assert!(records.calls.is_empty());
        }
    }
}

#[tokio::test]
async fn run_card_first_answer_sets_a_deadline_even_without_a_pending_poll() {
    for advance in [0, 1] {
        let state = test_state();
        let card = pending_run(&state, true);
        let peer = Fake::default();
        flush_and_file(&state, &peer, AT + 1).await;
        assert_eq!(saved(&state, &card.card_id).card_expires_at_ms, None);

        // The first reply that carries an expiry can be the answer itself.
        let end = AT + 10;
        peer.0
            .lock()
            .unwrap()
            .records
            .get_mut(&card.card_id)
            .unwrap()["expires_at_ms"] = json!(end);
        peer.answer(&card.card_id, "answered", Some(ALLOW_RUN), true);
        let now = end - 1 + advance;
        tick(&state, &peer, now).await;
        let current = saved(&state, &card.card_id);
        assert_eq!(
            current.card_expires_at_ms,
            Some(u64::try_from(end).unwrap())
        );
        assert_eq!(
            current.state,
            if now < end { "approved" } else { "timed_out" }
        );
        assert!(state.flush_budget_mirror().unwrap());
        state.reload_budget_with_clock(|| end).unwrap();
        let retired = saved(&state, &card.card_id);
        assert_eq!(
            retired.state,
            if now < end { "abandoned" } else { "timed_out" }
        );
        assert_eq!(state.flush_budget_mirror().unwrap(), now < end);
        state.reload_budget_with_clock(|| end - 1).unwrap();
        assert_eq!(saved(&state, &card.card_id), retired);
    }
}

#[tokio::test]
async fn run_card_peer_deadline_freezes_and_reply_cannot_cross_it() {
    let state = test_state();
    let card = pending_run(&state, true);
    let fake = Fake::default();
    flush_and_file(&state, &fake, AT + 1).await;
    let deadlines = |deadline| {
        fake.0
            .lock()
            .unwrap()
            .records
            .get_mut(&card.card_id)
            .unwrap()["expires_at_ms"] = json!(deadline);
    };
    deadlines(AT + 10);
    tick(&state, &fake, AT + 2).await;
    assert!(state.flush_budget_mirror().unwrap());
    deadlines(AT + 20);
    tick(&state, &fake, AT + 3).await;
    assert_eq!(
        saved(&state, &card.card_id).card_expires_at_ms,
        Some(u64::try_from(AT + 10).unwrap())
    );
    assert!(!state.flush_budget_mirror().unwrap());

    struct AdvanceOnGet<'a> {
        fake: &'a Fake,
        time: &'a AtomicI64,
    }
    impl ConsentPeer for AdvanceOnGet<'_> {
        async fn call(&self, method: &str, params: Value) -> Result<Vec<u8>, Unavailable> {
            assert_eq!(method, "consent.get");
            self.time.store(AT + 10, Ordering::SeqCst);
            self.fake.call(method, params).await
        }
    }

    fake.answer(&card.card_id, "answered", Some(ALLOW_RUN), true);
    let time = AtomicI64::new(AT + 9);
    let peer = AdvanceOnGet {
        fake: &fake,
        time: &time,
    };
    let clock = || time.load(Ordering::SeqCst);
    state
        .poll_budget_cards(
            &peer,
            full_capabilities(),
            state.pending_card_work(clock),
            clock,
        )
        .await;
    let expired = saved(&state, &card.card_id);
    assert_eq!(expired.state, "timed_out");
    assert_eq!(expired.answered_at_ms, None);
    assert_eq!(
        expired.card_expires_at_ms,
        Some(u64::try_from(AT + 10).unwrap())
    );
    assert!(state.flush_budget_mirror().unwrap());
    state.reload_budget_with_clock(|| AT + 11).unwrap();
    assert!(state.pending_card_work(|| AT + 11).is_empty());
    assert_eq!(saved(&state, &card.card_id), expired);
}

#[test]
fn run_card_fallback_deadline_applies_on_verdict_and_reload_not_to_grants() {
    for presence in [true, false] {
        let state = test_state();
        let pending = pending_run_with_limits(&state, presence, 100, 5);
        let deadline = AT + CARD_LIFETIME_MS;
        assert_eq!(
            pending_id(&json!(run_verdict(&state, || deadline - 1))),
            pending.card_id
        );
        let reply = json!(run_verdict(&state, || {
            assert!(state.0.budget.published.try_write().is_err());
            deadline
        }));
        assert_ne!(reply["decision"], "allow");
        assert_eq!(saved(&state, &pending.card_id).state, "timed_out");
    }
    for first_use in [false, true] {
        let state = test_state();
        let mut approved = pending_run_with_limits(&state, true, 100, 5);
        approved.state = "approved".into();
        approved.answered_at_ms = Some(AT + 1);
        approved.elicitation_id = Some("verified-answer".into());
        if first_use {
            approved.proof.as_mut().unwrap().first_use =
                SavedField::Valid(FirstUse { used_at_ms: AT + 2 });
        }
        state.with_budget_ledger(|ledger, _, _| {
            ledger.stage_card(approved.clone(), AT + 2);
            assert!(ledger.active_card(&approved.request_id).is_none());
            assert_eq!(ledger.run_card(&approved.request_id).is_none(), first_use);
        });
        assert!(state.flush_budget_mirror().unwrap());
        state
            .reload_budget_with_clock(|| AT + CARD_LIFETIME_MS - 1)
            .unwrap();
        assert_eq!(saved(&state, &approved.card_id), approved);
        state
            .reload_budget_with_clock(|| AT + CARD_LIFETIME_MS)
            .unwrap();
        assert_eq!(
            saved(&state, &approved.card_id).state,
            if first_use { "approved" } else { "abandoned" }
        );
        state.with_budget_ledger(|ledger, _, _| {
            assert!(ledger.active_card(&approved.request_id).is_none())
        });
    }
}

fn join_participant(state: &SharedState, id: &str, incarnation: i64) {
    state.with_budget_ledger(|ledger, _, _| {
        let mut current = ledger.cards()[id].clone();
        current
            .proof
            .as_mut()
            .unwrap()
            .participants
            .as_mut()
            .unwrap()
            .push(CardParticipant {
                placement: PlacementId {
                    request_id: format!("join-{incarnation}"),
                    hold_id: format!("hold-{incarnation}"),
                    incarnation,
                },
                last_ordinal: 0,
                join: Some(ParticipantJoin {
                    joined_at_ms: AT + 1,
                    deduction_nanos: Some(0),
                }),
            });
        ledger.stage_card(current, AT + 1);
    });
}

fn record(card: &BudgetCard, id: &str, status: &str, expires: i64) -> Value {
    json!({
        "elicitation_id": id, "state": status, "kind": "consent",
        "requester_ref": card.card_id, "answered_choice_id": ALLOW_RUN,
        "presence": "verified", "expires_at_ms": expires,
    })
}

fn peer_reply(result: Value) -> Vec<u8> {
    serde_json::to_vec(&json!({"result":result})).unwrap()
}

#[tokio::test]
async fn run_card_recovery_keeps_the_earlier_answer_and_concurrent_joins() {
    struct Refile<'a> {
        state: &'a SharedState,
        card: &'a BudgetCard,
        lookups: AtomicUsize,
    }
    impl ConsentPeer for Refile<'_> {
        async fn call(&self, method: &str, params: Value) -> Result<Vec<u8>, Unavailable> {
            let result = match method {
                "consent.answers" => match self.lookups.fetch_add(1, Ordering::SeqCst) {
                    0 => json!({"records": []}),
                    1 => {
                        join_participant(self.state, &self.card.card_id, 2);
                        json!({"records": [record(self.card, "earlier", "answered", AT + 30)]})
                    }
                    _ => json!({"records": [record(self.card, "second", "answered", AT + 60)]}),
                },
                "consent.request" => {
                    assert_eq!(params, filing(self.card).unwrap());
                    join_participant(self.state, &self.card.card_id, 1);
                    json!({"elicitation_id": "second"})
                }
                "consent.withdraw" => {
                    assert_eq!(params, json!({"elicitation_id":"second"}));
                    return Err(Unavailable::Peer);
                }
                _ => panic!("unexpected method {method}"),
            };
            Ok(peer_reply(result))
        }
    }

    for withdrawal in [false, true] {
        let state = test_state();
        let pending = pending_run(&state, true);
        assert!(state.flush_budget_mirror().unwrap());
        // The load cannot know whether the unsent draft reached the peer.
        state.reload_budget_with_clock(|| AT + 1).unwrap();
        let peer = Refile {
            state: &state,
            card: &pending,
            lookups: AtomicUsize::new(0),
        };
        if withdrawal {
            assert!(!state
                .withdraw_card_using(&pending.request_id, "broca", &peer, AT + 2)
                .await
                .unwrap());
        } else {
            state
                .poll_budget_cards(
                    &peer,
                    full_capabilities(),
                    state.pending_card_work(|| AT + 2),
                    || AT + 2,
                )
                .await;
        }
        let answer = saved(&state, &pending.card_id);
        assert_eq!(answer.state, "approved");
        assert_eq!(answer.elicitation_id.as_deref(), Some("earlier"));
        assert_eq!(
            answer.card_expires_at_ms,
            Some(u64::try_from(AT + 30).unwrap())
        );
        assert_eq!(
            answer
                .proof
                .as_ref()
                .unwrap()
                .participants
                .as_ref()
                .unwrap()
                .len(),
            2
        );
        assert_eq!(filing(&answer).unwrap(), filing(&pending).unwrap());
        assert!(state.flush_budget_mirror().unwrap());
        state.reload_budget_with_clock(|| AT + 3).unwrap();
        let loaded = saved(&state, &pending.card_id);
        assert_eq!(loaded, answer);
        assert!(recovered(&peer, &loaded)
            .await
            .is_ok_and(|answer| answer.is_none()));
        state.with_budget_ledger(|ledger, _, _| {
            assert!(ledger.holds.by_increment(&pending.request_id).is_none());
        });
    }
}

#[tokio::test]
async fn run_card_known_peer_updates_preserve_joins_without_reviving_a_question() {
    struct JoinOnCall<'a> {
        state: &'a SharedState,
        card: &'a BudgetCard,
        withdraw: bool,
        retire: bool,
    }
    impl ConsentPeer for JoinOnCall<'_> {
        async fn call(&self, method: &str, params: Value) -> Result<Vec<u8>, Unavailable> {
            assert_eq!(
                method,
                if self.withdraw {
                    "consent.withdraw"
                } else {
                    "consent.get"
                }
            );
            assert_eq!(params, json!({"elicitation_id":"el_1"}));
            join_participant(self.state, &self.card.card_id, 1);
            if self.retire {
                self.state.with_budget_ledger(|ledger, _, _| {
                    let current = ledger.cards()[&self.card.card_id].clone();
                    ledger.abandon_card(current, AT + 1);
                });
            }
            let status = if self.withdraw {
                "withdrawn"
            } else {
                "answered"
            };
            Ok(peer_reply(record(self.card, "el_1", status, AT + 30)))
        }
    }

    for (withdraw, retire) in [(false, false), (true, false), (false, true)] {
        let state = test_state();
        let pending = pending_run(&state, true);
        flush_and_file(&state, &Fake::default(), AT + 1).await;
        let peer = JoinOnCall {
            state: &state,
            card: &pending,
            withdraw,
            retire,
        };
        if withdraw {
            assert!(state
                .withdraw_card_using(&pending.request_id, "broca", &peer, AT + 2)
                .await
                .unwrap());
        } else {
            state
                .poll_budget_cards(
                    &peer,
                    full_capabilities(),
                    state.pending_card_work(|| AT + 2),
                    || AT + 2,
                )
                .await;
        }
        let current = saved(&state, &pending.card_id);
        assert_eq!(
            current.state,
            if withdraw || retire {
                "abandoned"
            } else {
                "approved"
            }
        );
        assert_eq!(current.answered_at_ms, (!retire).then_some(AT + 2));
        assert_eq!(
            current
                .proof
                .as_ref()
                .unwrap()
                .participants
                .as_ref()
                .unwrap()
                .len(),
            1
        );
        assert!(state.pending_card_work(|| AT + 2).is_empty());
    }
}

#[tokio::test]
async fn run_card_marked_without_presence_uses_the_drafted_presence_rule() {
    let state = test_state();
    let pending = pending_run(&state, false);
    let peer = Fake::default();
    flush_and_file(&state, &peer, AT + 1).await;
    peer.answer(&pending.card_id, "answered", Some(ALLOW), false);
    tick(&state, &peer, AT + 2).await;
    let approved = saved(&state, &pending.card_id);
    assert!(approved.names_run());
    assert!(run_question(&approved).is_none());
    assert_eq!(approved.state, "approved");
    assert!(state.flush_budget_mirror().unwrap());
    state
        .reload_budget_with_clock(|| AT + CARD_LIFETIME_MS)
        .unwrap();
    assert_eq!(saved(&state, &pending.card_id).state, "abandoned");
}
