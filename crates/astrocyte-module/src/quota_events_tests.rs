use super::*;
use crate::refresher::{CapacitySource, PullError};
use crate::test_support::{wait_until, Background};
use serde_json::{json, Value};
use std::sync::atomic::AtomicUsize;
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::net::{TcpListener, TcpStream};

fn runtime() -> tokio::runtime::Runtime {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap()
}

fn entry(account: &str, used: f64) -> Value {
    json!({"provider":"codex", "apiProvider":"openai", "account":account,
        "source":"oauth", "fetchedAt":"2026-10-18T10:00:00Z",
        "usage":{"primary":{"usedPercent":used}}})
}

struct Capacity(AtomicUsize);
impl CapacitySource for Capacity {
    fn poll(&self) -> Result<CapacitySnapshot, PullError> {
        self.0.fetch_add(1, Ordering::SeqCst);
        let entries: Vec<ProviderUsage> =
            serde_json::from_value(json!([entry("a", 20.0), entry("b", 70.0)])).unwrap();
        Ok(crate::capacity_map::map_usage_array(&entries, Some(["codex".into()].into())).unwrap())
    }
}

fn tick(state: &SharedState, capacity: Option<&dyn CapacitySource>) {
    crate::refresher::run_iteration_with_capacity(state, &[], capacity, &AtomicBool::new(false));
}

fn seeded() -> (SharedState, Capacity) {
    let state = crate::state::test_state();
    state
        .configure_capacity_runtime(true, 30_000, now_ms())
        .unwrap();
    let capacity = Capacity(AtomicUsize::new(0));
    tick(&state, Some(&capacity));
    (state, capacity)
}

fn rows(state: &SharedState) -> Vec<(String, f64, i64)> {
    state.with_conn(|conn| {
        let mut statement = conn.prepare("SELECT account_ref,used_percent,observed_at_ms FROM capacity_window ORDER BY account_ref").unwrap();
        let rows = statement.query_map([], |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?))).unwrap().collect::<Result<_,_>>().unwrap();
        Ok(rows)
    }).unwrap()
}

fn sample_count(state: &SharedState) -> i64 {
    state
        .with_conn(|conn| {
            Ok(conn
                .query_row("SELECT count(*) FROM window_sample", [], |row| row.get(0))
                .unwrap())
        })
        .unwrap()
}

fn notice(seq: u64, epoch: &str) -> Notice {
    Notice {
        provider: "codex".into(),
        account: Some("a".into()),
        person: None,
        epoch: epoch.into(),
        seq,
        key: "a".repeat(64),
        digest: String::new(),
    }
}

fn body(notice: &mut Notice) -> Vec<u8> {
    // Intentionally non-alphabetic field order: hashing a parsed/reordered Value must fail.
    let account = notice
        .account
        .as_ref()
        .map(|account| format!(",\"account\":{}", serde_json::to_string(account).unwrap()))
        .unwrap_or_default();
    let person = notice
        .person
        .as_ref()
        .map(|person| format!(",\"personId\":{}", serde_json::to_string(person).unwrap()))
        .unwrap_or_default();
    let body = format!(
        r#"{{"provider":"codex"{account}{person},"epoch":"{}","seq":{},"source":"oauth","fetchedAt":"2026-10-18T10:01:00Z","usage":{{"primary":{{"usedPercent":42.0}}}}}}"#,
        notice.epoch, notice.seq
    );
    notice.digest = format!("{:x}", Sha256::digest(body.as_bytes()));
    format!(r#"{{"result":{{"body":{body},"digest":"{}","event_key":"{}","event_name":"quota_sampled","published_at":{}}}}}"#,
        notice.digest, notice.key, now_ms() + 60_000).into_bytes()
}

fn cursors() -> Cursors {
    Cursors(Mutex::new(
        [(
            (("codex".into(), Some("a".into())), None),
            ("run1".into(), 1),
        )]
        .into(),
    ))
}

#[test]
fn quota_readings_of_two_people_in_one_account_are_never_mixed() {
    let (state, capacity) = seeded();
    let control = state.quota_bus();
    control.pulled(chrono::Utc::now().timestamp() + 900, now_ms());
    let mut fetched = Vec::new();
    runtime().block_on(async {
        // The first notice from each person establishes a cursor and requires a full read.
        for person in ["alice", "bob"] {
            let mut first = notice(1, "run1");
            first.person = Some(person.into());
            control
                .1
                .admit(control, first, async {
                    panic!("first notice fetched a body")
                })
                .await
                .unwrap();
        }
        tick(&state, Some(&capacity));
        assert_eq!(capacity.0.load(Ordering::SeqCst), 2);
        let readings = |state: &SharedState| -> Vec<_> {
            let rows = rows(state).into_iter();
            rows.map(|(account, used, _)| (account, used)).collect()
        };
        let before = (readings(&state), sample_count(&state));

        // The full reads show the account as a whole, so nothing says yet that
        // its readings may be stored by person. Each event asks again.
        for (reads, (person, seq)) in
            (3..).zip([("alice", 2), ("bob", 2), ("alice", 3), ("bob", 3)])
        {
            let mut next = notice(seq, "run1");
            next.person = Some(person.into());
            let bytes = body(&mut next);
            // A recorded reading would wait here for the write of the next tick.
            let admitted = control.1.admit(control, next, async {
                fetched.push((person, seq));
                Ok(bytes)
            });
            tokio::time::timeout(Duration::from_secs(5), admitted)
                .await
                .expect("a second person's reading was queued for writing")
                .unwrap();
            tick(&state, Some(&capacity));
            assert_eq!(capacity.0.load(Ordering::SeqCst), reads);
        }
        assert_eq!((readings(&state), sample_count(&state)), before);
    });
    assert!(fetched.is_empty(), "{fetched:?}");
    assert!(state.capacity_poll_ticket(now_ms()).is_none());
}

/// Full reads in which the account "a" has the given people.
struct People(Vec<&'static str>, AtomicUsize);
impl CapacitySource for People {
    fn poll(&self) -> Result<CapacitySnapshot, PullError> {
        self.1.fetch_add(1, Ordering::SeqCst);
        let entries: Vec<Value> = self
            .0
            .iter()
            .map(|person| {
                let mut entry = entry("a", 20.0);
                entry["personId"] = json!(person);
                entry
            })
            .collect();
        let entries: Vec<ProviderUsage> = serde_json::from_value(json!(entries)).unwrap();
        Ok(crate::capacity_map::map_usage_array(&entries, Some(["codex".into()].into())).unwrap())
    }
}

/// A state whose last full read found `people`, and whose event cursors are at
/// sequence 1 for `followed`.
fn seeded_people(people: Vec<&'static str>, followed: &[&str]) -> (SharedState, People) {
    let (state, _) = seeded();
    let people = People(people, AtomicUsize::new(0));
    let control = state.quota_bus();
    control.pulled(chrono::Utc::now().timestamp() + 900, now_ms());
    control.owe_snapshot();
    tick(&state, Some(&people));
    assert_eq!(people.1.load(Ordering::SeqCst), 1);
    for person in followed {
        control.1 .0.lock().unwrap().insert(
            (("codex".into(), Some("a".into())), Some((*person).into())),
            ("run1".into(), 1),
        );
    }
    (state, people)
}

fn person_samples(state: &SharedState) -> Vec<(String, f64)> {
    state
        .with_conn(|conn| {
            Ok(conn
                .prepare(
                    "SELECT person_id,used_percent FROM person_window_sample
                     ORDER BY person_id,fetched_at_instant",
                )
                .unwrap()
                .query_map([], |row| Ok((row.get(0)?, row.get(1)?)))
                .unwrap()
                .collect::<Result<_, _>>()
                .unwrap())
        })
        .unwrap()
}

/// Admits the person's event 2 and drains it. Returns whether its body was read.
fn admit(state: &SharedState, person: Option<&str>) -> bool {
    let control = state.quota_bus();
    let mut next = notice(2, "run1");
    next.person = person.map(str::to_owned);
    let bytes = body(&mut next);
    let mut fetched = false;
    runtime().block_on(async {
        let mut admitted = Box::pin(control.1.admit(control, next, async {
            fetched = true;
            Ok(bytes)
        }));
        if futures_util::poll!(admitted.as_mut()).is_pending() {
            drain(state, &AtomicBool::new(false));
            admitted.await.unwrap();
        }
    });
    fetched
}

/// A reading of a credential without an account is stored only as a sample. When
/// it repeats a known one, nothing but the runtime's times could move.
#[test]
fn a_known_reading_moves_the_stored_times_at_most_every_thirty_seconds() {
    let (state, _) = seeded();
    let deliver = |fetched_at: &str| {
        let control = state.quota_bus();
        let boundary = control.0.lock().unwrap().snapshot_boundary_ms;
        let reading = astrocyte_core::capacity::CapacityProviderReading {
            provider: "codex".into(),
            api_provider: None,
            credential_ref: Some("credential".into()),
            pool_key: "slot:primary".into(),
            slot_kind: "primary".into(),
            external_id: None,
            title: None,
            extra_ordinal: None,
            used_percent: 20.0,
            raw_used_percent: None,
            resets_at: None,
            window_minutes: None,
            model_scope: None,
            used_count: None,
            total_count: None,
            source: None,
            fetched_at: Some(fetched_at.into()),
        };
        let snapshot = CapacitySnapshot {
            windows: Vec::new(),
            person_windows: Vec::new(),
            people: AccountPeople::new(),
            observations: Vec::new(),
            provider_readings: vec![reading],
            windowless_entries: Vec::new(),
            complete_providers: None,
            degraded_entries: 0,
        };
        let mut event = notice(2, "run1");
        event.account = None;
        let completed = control.submit(&event, snapshot, boundary + 1).unwrap();
        let commits = crate::state::transaction_commits_for_test();
        drain(&state, &AtomicBool::new(false));
        runtime().block_on(completed).unwrap().unwrap();
        crate::state::transaction_commits_for_test() - commits
    };
    let last_success = || {
        state
            .with_conn(|conn| {
                astrocyte_core::capacity::freshness(conn).map_err(|error| error.to_string())
            })
            .unwrap()
            .last_success_ms
            .unwrap()
    };
    let set_times = |at: i64| {
        state
            .ordered_write(|tx| {
                tx.execute(
                    "UPDATE capacity_runtime SET last_success_ms=?1,last_attempt_ms=?1",
                    [at],
                )
                .map_err(|error| error.to_string())?;
                Ok(((), true))
            })
            .unwrap();
        at
    };
    let known = "2026-10-18T10:00:00Z";
    assert_eq!(deliver(known), 1);

    let recent = set_times(now_ms() - 10_000);
    assert_eq!(deliver(known), 0);
    assert_eq!(last_success(), recent);
    assert_eq!(
        deliver("2026-10-18T10:01:00Z"),
        1,
        "a new reading is stored"
    );
    assert!(last_success() > recent);

    let older = set_times(now_ms() - 30_001);
    assert_eq!(deliver(known), 1);
    assert!(last_success() > older);

    // A clock that went back must not freeze the times.
    let ahead = set_times(now_ms() + 600_000);
    assert_eq!(deliver(known), 1);
    assert!(last_success() < ahead);

    // Neither may a failure recorded since then stay on show.
    state
        .ordered_write(|tx| {
            astrocyte_core::capacity::record_failed_attempt(tx, now_ms(), "unreachable")
                .map_err(|error| error.to_string())?;
            Ok(((), true))
        })
        .unwrap();
    assert_eq!(deliver(known), 1);
}

#[test]
fn an_event_of_a_shared_account_is_stored_by_its_person() {
    let (state, people) = seeded_people(vec!["alice", "bob"], &["alice", "bob"]);
    let samples = sample_count(&state);
    assert!(admit(&state, Some("alice")));
    assert_eq!(
        person_samples(&state),
        [
            ("alice".to_string(), 20.0),
            ("alice".to_string(), 42.0),
            ("bob".to_string(), 20.0)
        ]
    );
    assert_eq!(sample_count(&state), samples);
    assert!(rows(&state).iter().all(|(account, ..)| account != "a"));
    assert!(state.capacity_poll_ticket(now_ms()).is_none());
    assert_eq!(people.1.load(Ordering::SeqCst), 1);
}

#[test]
fn an_event_whose_person_can_not_be_placed_owes_a_full_read() {
    // Bob wasn't in the last full read, and neither can Alice's reading stand
    // for the account once he has been seen.
    for person in ["bob", "alice"] {
        let (state, _) = seeded_people(vec!["alice"], &["alice", "bob"]);
        let before = (sample_count(&state), rows(&state));
        assert!(!admit(&state, Some(person)), "{person}");
        assert!(state.capacity_poll_ticket(now_ms()).is_some(), "{person}");
        assert_eq!((sample_count(&state), rows(&state)), before);
        assert_eq!(person_samples(&state), []);
    }
    // An event of the whole account, while the last full read had two people.
    let (state, _) = seeded_people(vec!["alice", "bob"], &[]);
    state.quota_bus().1 .0.lock().unwrap().insert(
        (("codex".into(), Some("a".into())), None),
        ("run1".into(), 1),
    );
    assert!(!admit(&state, None));
    assert!(state.capacity_poll_ticket(now_ms()).is_some());

    // Before the first full read nothing says how many people there are.
    let state = crate::state::test_state();
    let control = state.quota_bus();
    control.1 .0.lock().unwrap().insert(
        (("codex".into(), Some("a".into())), Some("alice".into())),
        ("run1".into(), 1),
    );
    assert!(!admit(&state, Some("alice")));
    assert_eq!(control.0.lock().unwrap().owed, 2);
}

#[test]
fn a_person_who_left_does_not_hold_back_the_remaining_ones_events() {
    let (state, _) = seeded_people(vec!["alice", "bob"], &["alice", "bob"]);
    let alone = People(vec!["alice"], AtomicUsize::new(0));
    state.quota_bus().owe_snapshot();
    tick(&state, Some(&alone));
    let samples = sample_count(&state);
    assert!(admit(&state, Some("alice")));
    assert_eq!(sample_count(&state), samples + 1);
    assert_eq!(rows(&state)[0].1.to_bits(), 42_f64.to_bits());
    assert!(state.capacity_poll_ticket(now_ms()).is_none());
}

/// The reading was mapped for an account with one person, and a full read
/// finds a second one before the reading is written.
#[test]
fn a_queued_reading_is_dropped_when_a_full_read_splits_its_account() {
    let (state, _) = seeded_people(vec!["alice"], &["alice"]);
    let control = state.quota_bus();
    let mut next = notice(2, "run1");
    next.person = Some("alice".into());
    let bytes = body(&mut next);
    runtime().block_on(async {
        let mut admitted = Box::pin(control.1.admit(control, next, async { Ok(bytes) }));
        assert!(futures_util::poll!(admitted.as_mut()).is_pending());
        let samples = sample_count(&state);
        let ticket = control.poll_ticket(now_ms(), None).unwrap();
        let both = People(vec!["alice", "bob"], AtomicUsize::new(0));
        control.finish_poll(ticket, Some(&both.poll().unwrap()));
        drain(&state, &AtomicBool::new(false));
        admitted.await.unwrap();
        assert_eq!(sample_count(&state), samples);
        assert_eq!(person_samples(&state), []);
    });
    assert!(state.capacity_poll_ticket(now_ms()).is_some());
}

#[test]
fn quota_new_person_sequence_restart_is_not_skipped() {
    let (state, capacity) = seeded();
    let control = state.quota_bus();
    control.pulled(chrono::Utc::now().timestamp() + 900, now_ms());
    runtime().block_on(async {
        control
            .1
            .admit(control, notice(80, "run1"), async {
                panic!("first notice fetched a body")
            })
            .await
            .unwrap();
        tick(&state, Some(&capacity));
        assert_eq!(capacity.0.load(Ordering::SeqCst), 2);

        let mut first_person = notice(1, "run1");
        first_person.person = Some("alice".into());
        control
            .1
            .admit(control, first_person, async {
                panic!("first person notice fetched a body")
            })
            .await
            .unwrap();
        tick(&state, Some(&capacity));
        assert_eq!(capacity.0.load(Ordering::SeqCst), 3);

        let mut next = notice(2, "run1");
        next.person = Some("alice".into());
        let bytes = body(&mut next);
        let mut admitted = Box::pin(control.1.admit(control, next, async { Ok(bytes) }));
        assert!(futures_util::poll!(admitted.as_mut()).is_pending());
        tick(&state, Some(&capacity));
        admitted.await.unwrap();
    });
    assert_eq!(rows(&state)[0].1.to_bits(), 42_f64.to_bits());
    assert_eq!(capacity.0.load(Ordering::SeqCst), 3);
}

#[test]
fn quota_decodes_an_optional_nonempty_person_header() {
    for (header, expected) in [
        (None, Ok(None)),
        (Some("alice"), Ok(Some("alice"))),
        (Some(""), Err("quota notice identity invalid")),
    ] {
        let mut headers = async_nats::HeaderMap::new();
        let key = "a".repeat(64);
        for (name, value) in [
            ("kind", "quota_sampled"),
            ("provider", "codex"),
            ("account", "a"),
            ("epoch", "run1"),
            ("seq", "2"),
            ("Nats-Msg-Id", key.as_str()),
            ("Ck-Content-Digest", key.as_str()),
        ] {
            headers.insert(name, value);
        }
        if let Some(person) = header {
            headers.insert("person", person);
        }
        let message = async_nats::Message {
            subject: "quota".into(),
            reply: None,
            payload: Default::default(),
            headers: Some(headers),
            status: None,
            description: None,
            length: 0,
        };
        let decoded = Notice::decode(&message);
        assert_eq!(
            decoded
                .as_ref()
                .map(|notice| notice.person.as_deref())
                .map_err(|error| *error),
            expected
        );
    }
}

#[test]
fn quota_body_person_mismatch_is_refused() {
    let (state, _) = seeded();
    let before = rows(&state);
    let control = state.quota_bus();
    control.pulled(chrono::Utc::now().timestamp() + 900, now_ms());
    let mut next = notice(2, "run1");
    next.person = Some("alice".into());
    let cursors = Cursors(Mutex::new(
        [((next.account(), next.person.clone()), ("run1".into(), 1))].into(),
    ));
    let mut other = next.clone();
    other.person = Some("bob".into());
    let bytes = body(&mut other);
    next.digest = other.digest;
    let mut fetched = false;
    runtime().block_on(async {
        let mut admitted = std::pin::pin!(cursors.admit(control, next, async {
            fetched = true;
            Ok(bytes)
        }));
        assert!(futures_util::poll!(admitted.as_mut()).is_ready());
    });
    assert!(fetched);
    assert!(state.capacity_poll_ticket(now_ms()).is_some());
    tick(&state, None);
    assert_eq!(rows(&state), before);
    assert_eq!(sample_count(&state), 2);
}

#[test]
fn regression_quota_pending_read_cannot_replace_newer_committed_snapshot() {
    struct Next;
    impl CapacitySource for Next {
        fn poll(&self) -> Result<CapacitySnapshot, PullError> {
            let entries =
                serde_json::from_value::<Vec<ProviderUsage>>(json!([entry("a", 30.0)])).unwrap();
            Ok(crate::capacity_map::map_usage_array(&entries, None).unwrap())
        }
    }
    let (state, _) = seeded();
    let control = state.quota_bus();
    let boundary = control.0.lock().unwrap().snapshot_boundary_ms;
    let old = serde_json::from_value::<Vec<ProviderUsage>>(json!([entry("a", 20.0)])).unwrap();
    let old = crate::capacity_map::map_usage_array(&old, None).unwrap();
    let completed = control
        .submit(&notice(2, "run1"), old, boundary + 1)
        .unwrap();
    let ticket = control.poll_ticket(boundary + 2, None).unwrap();
    state
        .ordered_write(|tx| {
            astrocyte_core::capacity::apply_snapshot_in_tx(tx, &Next.poll().unwrap(), boundary + 2)
                .map_err(|error| error.to_string())?;
            Ok(((), true))
        })
        .unwrap();
    control.finish_poll(ticket, Some(&Next.poll().unwrap()));
    tick(&state, None);
    assert_eq!(rows(&state)[0].1.to_bits(), 30_f64.to_bits());
    runtime().block_on(completed).unwrap().unwrap();
}

#[test]
fn quota_in_sequence_fetches_exact_digest_persists_only_its_account_before_completion() {
    let (state, _) = seeded();
    state
        .quota_bus()
        .pulled(chrono::Utc::now().timestamp() + 900, now_ms());
    state
        .ordered_write(|tx| {
            tx.execute(
                "UPDATE capacity_runtime SET last_success_ms=?1 WHERE id=1",
                [now_ms() - 90_000],
            )
            .unwrap();
            Ok(((), true))
        })
        .unwrap();
    let before = rows(&state);
    let mut notice = notice(2, "run1");
    let bytes = body(&mut notice);
    let fetched = AtomicUsize::new(0);
    let cursors = cursors();
    runtime().block_on(async {
        let mut admitted = Box::pin(cursors.admit(state.quota_bus(), notice, async {
            fetched.fetch_add(1, Ordering::SeqCst);
            Ok(bytes)
        }));
        assert!(
            futures_util::poll!(admitted.as_mut()).is_pending(),
            "delivery completed before the account write committed"
        );
        assert_eq!(fetched.load(Ordering::SeqCst), 1);
        assert_eq!(rows(&state), before);
        tick(&state, None);
        admitted.await.unwrap();
    });
    let after = rows(&state);
    assert_eq!(after.len(), 2);
    assert_eq!(after[0].1.to_bits(), 42_f64.to_bits());
    assert_eq!(
        after[1], before[1],
        "another account was retired or touched"
    );
    assert_eq!(sample_count(&state), 3);
    assert!(
        state.capacity_poll_ticket(now_ms()).is_none(),
        "event commit did not reset the quiet-reading timer"
    );
}

#[test]
fn quota_gap_epoch_missing_body_or_digest_mismatch_owes_snapshot_before_completion() {
    for case in [
        "first",
        "gap",
        "epoch",
        "missing",
        "digest",
        "reply-digest",
        "body-identity",
    ] {
        let (state, capacity) = seeded();
        let before = rows(&state);
        let cursors = if case == "first" {
            Cursors::default()
        } else {
            cursors()
        };
        let mut notice = notice(
            if case == "gap" { 3 } else { 2 },
            if case == "epoch" { "run2" } else { "run1" },
        );
        let mut bytes = body(&mut notice);
        if case == "digest" {
            notice.digest = "0".repeat(64);
        }
        if case == "reply-digest" {
            bytes = String::from_utf8(bytes)
                .unwrap()
                .replace(
                    &format!("\"digest\":\"{}\"", notice.digest),
                    &format!("\"digest\":\"{}\"", "0".repeat(64)),
                )
                .into_bytes();
        }
        if case == "body-identity" {
            let mut other = notice.clone();
            other.seq = 99;
            bytes = body(&mut other);
            notice.digest = other.digest;
        }
        let fetched = AtomicUsize::new(0);
        runtime().block_on(async {
            let mut admitted = std::pin::pin!(cursors.admit(state.quota_bus(), notice, async {
                fetched.fetch_add(1, Ordering::SeqCst);
                if case == "missing" {
                    Err(PullError::Unavailable("event_not_found".into()))
                } else {
                    Ok(bytes)
                }
            }));
            assert!(
                futures_util::poll!(admitted.as_mut()).is_ready(),
                "{case}: tried a partial write instead of recording a snapshot"
            );
        });
        let ticket = state
            .capacity_poll_ticket(now_ms())
            .expect("snapshot was not owed before completion");
        state.quota_bus().finish_poll(ticket, None);
        assert_eq!(rows(&state), before, "{case}: wrote partial state");
        assert_eq!(sample_count(&state), 2);
        assert_eq!(
            fetched.load(Ordering::SeqCst),
            usize::from(!matches!(case, "first" | "gap" | "epoch"))
        );
        tick(&state, Some(&capacity));
        assert_eq!(
            capacity.0.load(Ordering::SeqCst),
            2,
            "{case}: refresher did not take the owed snapshot"
        );
    }
}

#[test]
fn quota_duplicate_and_redelivery_do_not_fetch_write_or_owe_another_snapshot() {
    let (state, _) = seeded();
    state
        .quota_bus()
        .pulled(chrono::Utc::now().timestamp() + 900, now_ms());
    let before = rows(&state);
    let cursors = cursors();
    runtime().block_on(async {
        for seq in [1, 1] {
            cursors
                .admit(state.quota_bus(), notice(seq, "run1"), async {
                    panic!("duplicate fetched a second body");
                })
                .await
                .unwrap();
        }
    });
    assert!(
        state.capacity_poll_ticket(now_ms()).is_none(),
        "duplicate incurred a new snapshot"
    );
    tick(&state, None);
    assert_eq!(rows(&state), before);
    assert_eq!(sample_count(&state), 2);
}

#[test]
fn quota_unlabeled_event_updates_provider_readings_without_touching_labeled_accounts() {
    let (state, _) = seeded();
    let before = rows(&state);
    let mut notice = notice(2, "run1");
    notice.account = None;
    let bytes = body(&mut notice);
    let cursors = Cursors(Mutex::new(
        [((("codex".into(), None), None), ("run1".into(), 1))].into(),
    ));
    runtime().block_on(async {
        let mut admitted = Box::pin(cursors.admit(state.quota_bus(), notice, async { Ok(bytes) }));
        assert!(futures_util::poll!(admitted.as_mut()).is_pending());
        tick(&state, None);
        admitted.await.unwrap();
    });
    assert_eq!(rows(&state), before);
    assert_eq!(sample_count(&state), 2);
    let used: f64 = state
        .with_conn(|conn| {
            Ok(conn
                .query_row(
                    "SELECT used_percent FROM capacity_provider_reading WHERE provider='codex'",
                    [],
                    |row| row.get(0),
                )
                .unwrap())
        })
        .unwrap();
    assert_eq!(used.to_bits(), 42_f64.to_bits());
}

#[test]
fn quota_healthy_reader_bounds_backstop_by_freshness_and_dead_reader_polls_every_tick() {
    let (state, capacity) = seeded();
    let now = now_ms();
    let exp = chrono::Utc::now().timestamp() + 3600;
    state.quota_bus().pulled(exp, now);
    tick(&state, Some(&capacity));
    tick(&state, Some(&capacity));
    assert_eq!(capacity.0.load(Ordering::SeqCst), 1);
    let freshness = state
        .with_conn(|conn| Ok(astrocyte_core::capacity::freshness(conn).unwrap()))
        .unwrap();
    let started = freshness.last_success_ms.unwrap();
    let quiet_interval = freshness.horizon_ms() - freshness.effective_cadence_ms;
    assert_eq!(quiet_interval, 90_000);
    state.quota_bus().pulled(exp, started + quiet_interval - 1);
    assert!(state
        .capacity_poll_ticket(started + quiet_interval - 1)
        .is_none());
    state.quota_bus().pulled(exp, started + quiet_interval);
    let ticket = state
        .capacity_poll_ticket(started + quiet_interval)
        .expect("quiet capacity would become stale before the backstop");
    state
        .quota_bus()
        .finish_poll(ticket, Some(&Capacity(AtomicUsize::new(0)).poll().unwrap()));
    state.quota_bus().unavailable("no credential");
    tick(&state, Some(&capacity));
    tick(&state, Some(&capacity));
    assert_eq!(capacity.0.load(Ordering::SeqCst), 3);
    state.quota_bus().pulled(exp, now_ms() - PULL_FRESH_MS);
    tick(&state, Some(&capacity));
    assert_eq!(
        capacity.0.load(Ordering::SeqCst),
        4,
        "stalled pull suppressed fallback"
    );

    state
        .configure_capacity_runtime(true, 300_000, now_ms())
        .unwrap();
    state.quota_bus().unavailable("bus down");
    tick(&state, Some(&capacity));
    let started = state
        .quota_bus()
        .0
        .lock()
        .unwrap()
        .last_snapshot_ms
        .unwrap();
    state.quota_bus().pulled(exp, started + BACKSTOP_MS - 1);
    assert!(state
        .capacity_poll_ticket(started + BACKSTOP_MS - 1)
        .is_none());
    state.quota_bus().pulled(exp, started + BACKSTOP_MS);
    assert!(
        state.capacity_poll_ticket(started + BACKSTOP_MS).is_some(),
        "backstop exceeded ten minutes"
    );
}

#[test]
fn regression_quota_complete_snapshot_retires_only_missing_labeled_cursors() {
    struct NewInventory;
    impl CapacitySource for NewInventory {
        fn poll(&self) -> Result<CapacitySnapshot, PullError> {
            let entries =
                serde_json::from_value::<Vec<ProviderUsage>>(json!([entry("a", 30.0)])).unwrap();
            Ok(
                crate::capacity_map::map_usage_array(&entries, Some(["codex".into()].into()))
                    .unwrap(),
            )
        }
    }
    let (state, _) = seeded();
    let cursors = &state.quota_bus().1;
    let active: CursorKey = (("codex".into(), Some("a".into())), None);
    let alice = (active.0.clone(), Some("alice".into()));
    let bob = (active.0.clone(), Some("bob".into()));
    let retired = (("codex".into(), Some("b".into())), Some("alice".into()));
    let unlabeled = (("codex".into(), None), None);
    let other_provider = (("claude".into(), Some("c".into())), None);
    for key in [&active, &alice, &bob, &retired, &unlabeled, &other_provider] {
        cursors
            .0
            .lock()
            .unwrap()
            .insert(key.clone(), ("epoch".into(), 100));
    }
    tick(&state, Some(&NewInventory));
    assert_eq!(
        rows(&state)
            .iter()
            .map(|row| row.0.as_str())
            .collect::<Vec<_>>(),
        ["a"]
    );
    let kept = cursors.0.lock().unwrap();
    assert_eq!(kept.len(), 5);
    assert!(!kept.contains_key(&retired));
    for key in [&active, &alice, &bob, &unlabeled, &other_provider] {
        assert_eq!(kept.get(key).unwrap().1, 100);
    }
}

type Reply = Arc<dyn Fn(&Value) -> Option<(subc_protocol::FrameType, Vec<u8>)> + Send + Sync>;

struct Peer {
    path: PathBuf,
    requests: Arc<Mutex<Vec<Value>>>,
    opens: Arc<Mutex<Vec<Value>>>,
    thread: Option<Background<()>>,
}

impl Peer {
    fn start(reply: Reply) -> Self {
        let (listener, path, mut connection) =
            crate::test_support::fake_daemon("quota-events", 31, 32);
        connection.daemon_ver = "0.39.0".into();
        subc_transport::connection_file::write_atomic(&path, &connection).unwrap();
        let requests = Arc::new(Mutex::new(Vec::new()));
        let opens = Arc::new(Mutex::new(Vec::new()));
        let (server_requests, server_opens) = (requests.clone(), opens.clone());
        let (release, mut released) = oneshot::channel();
        let thread = std::thread::spawn(move || {
            runtime().block_on(async {
            let listener = tokio::net::TcpListener::from_std(listener).unwrap();
            loop {
                tokio::select! {
                    _ = &mut released => break,
                    accepted = listener.accept() => {
                        let (mut stream, _) = accepted.unwrap();
                        let (reply, requests, opens, connection) = (reply.clone(), server_requests.clone(), server_opens.clone(), connection.clone());
                        tokio::spawn(async move {
                            use subc_transport::{read_frame, write_frame};
                            use tokio::io::AsyncWriteExt;
                            if subc_transport::auth::authenticate_server(&mut stream, &connection.key, &connection.daemon_id, &connection.daemon_ver, Duration::from_secs(2)).await.is_err() { return; }
                            while let Ok(Some(request)) = read_frame(&mut stream).await {
                                if request.header.ty != subc_protocol::FrameType::Request { continue; }
                                let value: Value = serde_json::from_slice(&request.body).unwrap();
                                let (kind, bytes) = if value["op"] == "server.describe" {
                                    (subc_protocol::FrameType::Error, serde_json::to_vec(&json!({"code":"unknown_op","message":"fixture has no description"})).unwrap())
                                } else if value["op"] == "route.open" {
                                    opens.lock().unwrap().push(value);
                                    (subc_protocol::FrameType::Response, serde_json::to_vec(&json!({"op":"route.open","route_channel":7,"route_epoch":1})).unwrap())
                                } else {
                                    requests.lock().unwrap().push(value.clone());
                                    match reply(&value) {
                                        Some(reply) => reply,
                                        None => { std::future::pending::<()>().await; unreachable!() }
                                    }
                                };
                                let frame = subc_protocol::Frame::build(kind, subc_protocol::Flags::new(false, subc_protocol::Priority::Passive, false),
                                    request.header.channel, request.header.epoch, request.header.corr, bytes).unwrap();
                                if write_frame(&mut stream, &frame).await.is_err() || stream.flush().await.is_err() { return; }
                            }
                        });
                    }
                }
            }
        })
        });
        Self {
            path,
            requests,
            opens,
            thread: Some(Background::new("quota fake daemon", thread, move || {
                let _ = release.send(());
            })),
        }
    }
}

impl Drop for Peer {
    fn drop(&mut self) {
        drop(self.thread.take());
        let _ = std::fs::remove_file(&self.path);
    }
}

#[test]
fn quota_reader_shutdown_cancels_mid_session_and_joins_within_the_drain_guard() {
    let peer = Peer::start(Arc::new(|_| None));
    let state = Arc::new(crate::state::test_state());
    state.install_quota_bus_access(
        peer.path.clone(),
        "astrocyte".into(),
        "fixture-handoff".into(),
    );
    state.acknowledge_module_hello();
    let stop = Arc::new(AtomicBool::new(false));
    let reader = Reader::start(
        state.clone(),
        Some(crate::peer_exchange::PeerAccess::Fixture(peer.path.clone())),
        stop.clone(),
    )
    .unwrap();
    let stopped = stop.clone();
    let (ended, joined) = std::sync::mpsc::channel();
    let joining = std::thread::spawn(move || {
        reader.join();
        let _ = ended.send(());
    });
    let joining = Background::new("quota reader shutdown", joining, move || {
        stopped.store(true, Ordering::Relaxed)
    });
    wait_until("ckbus credential request", || {
        !peer.requests.lock().unwrap().is_empty()
    });
    let opens = peer.opens.lock().unwrap();
    assert_eq!(opens.len(), 1);
    assert_eq!(opens[0]["target"]["module_id"], "ckbus");
    assert!(opens[0].get("consumer_identity").is_none());
    drop(opens);
    stop.store(true, Ordering::Relaxed);
    joined
        .recv_timeout(Duration::from_secs(3))
        .expect("quota reader exceeded the three-second drain bound");
    joining.stop_and_join();
    assert!(!state.quota_bus().0.lock().unwrap().attached);
    assert!(state.capacity_poll_ticket(now_ms()).is_some());
}

#[test]
fn attested_consumers_wait_for_hello_ack_and_share_the_staged_identity() {
    let state = crate::state::test_state();
    state.install_quota_bus_access(
        "unused-daemon.json".into(),
        "astrocyte".into(),
        "fixture-handoff".into(),
    );
    assert!(!state.quota_bus().hello_acked());
    assert!(state.quota_bus().access().is_none());
    state.acknowledge_module_hello();
    assert!(state.quota_bus().hello_acked());
    let access = state.quota_bus().access().unwrap();
    assert_eq!(access.module_id, "astrocyte");
    assert!(access.nonce == "fixture-handoff");
}

#[test]
fn quota_refused_consumer_identity_keeps_polling_and_does_not_fail_the_module() {
    let peer = Peer::start(Arc::new(|_| {
        Some((
            subc_protocol::FrameType::Error,
            serde_json::to_vec(
                &json!({"code":"bad_consumer_identity", "message":"fixture-handoff"}),
            )
            .unwrap(),
        ))
    }));
    let access = Access {
        path: peer.path.clone(),
        module_id: "astrocyte".into(),
        nonce: "fixture-handoff".into(),
    };
    let client = quota_bus_client::Client::new(access);
    let result = runtime().block_on(quota_bus_client::credential(&client, None));
    assert!(matches!(result, Err("ckbus identity refused")));
    let (state, capacity) = seeded();
    state.quota_bus().unavailable("ckbus identity refused");
    tick(&state, Some(&capacity));
    assert_eq!(capacity.0.load(Ordering::SeqCst), 2);
    assert!(state.crash_cause().is_none());
}

pub(crate) struct NatsServer {
    child: std::process::Child,
    directory: tempfile::TempDir,
    pub(crate) url: String,
}

/// How long a started nats-server may take to write its ports file. Only a
/// hang bound: nats-server with JetStream has taken over 5 s to start under the
/// full Windows suite, and a server that starts quickly costs nothing extra.
const NATS_READY_DEADLINE: Duration = Duration::from_secs(30);

impl NatsServer {
    pub(crate) fn stop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
    pub(crate) fn start() -> Option<Self> {
        Self::start_with_config("")
    }

    /// Starts nats-server on a client port the server picks itself (`-p -1`)
    /// and reads the real client URL from the ports file it writes once its
    /// listener is bound. Choosing a free port in the test and handing it over
    /// would leave a gap in which another test's server, or any process, could
    /// take that port first.
    ///
    /// Command-line flags override the config file in nats-server, so a
    /// `port` or `listen` set in `config` is ignored: the client always binds
    /// a random port on 127.0.0.1, and `url` is whatever the server reports.
    pub(crate) fn start_with_config(config: &str) -> Option<Self> {
        let version = match std::process::Command::new("nats-server")
            .arg("--version")
            .output()
        {
            Ok(output) => output,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                assert!(
                    std::env::var_os("ASTROCYTE_REQUIRE_NATS_SERVER").is_none(),
                    "ASTROCYTE_REQUIRE_NATS_SERVER is set, but nats-server is absent from PATH"
                );
                eprintln!("SKIP real quota bus fixture: nats-server absent");
                return None;
            }
            Err(error) => panic!("cannot start nats-server: {error}"),
        };
        assert!(version.status.success());
        eprintln!("{}", String::from_utf8_lossy(&version.stdout).trim());
        let directory = tempfile::tempdir().unwrap();
        let config_path = directory.path().join("server.conf");
        std::fs::write(&config_path, config).unwrap();
        let stderr = std::fs::File::create(directory.path().join("server.log")).unwrap();
        let child = std::process::Command::new("nats-server")
            .args(["-js", "-a", "127.0.0.1", "-p", "-1", "-sd"])
            .arg(directory.path())
            .arg("--ports_file_dir")
            .arg(directory.path())
            .arg("-c")
            .arg(config_path)
            .stdout(std::process::Stdio::null())
            .stderr(stderr)
            .spawn()
            .unwrap();
        let mut server = Self {
            child,
            directory,
            url: String::new(),
        };
        // A panic below drops `server`, which kills the child.
        server.url = server.wait_for_client_url();
        Some(server)
    }

    fn wait_for_client_url(&mut self) -> String {
        let deadline = std::time::Instant::now() + NATS_READY_DEADLINE;
        loop {
            self.panic_if_exited("before writing its ports file");
            if let Some(url) = self.ports_file_url() {
                return url;
            }
            assert!(
                std::time::Instant::now() < deadline,
                "nats-server wrote no ports file within {NATS_READY_DEADLINE:?}; server.log tail:\n{}",
                self.log_tail()
            );
            std::thread::sleep(Duration::from_millis(10));
        }
    }

    /// Reads the client URL from `<executable name>_<pid>.ports`, a JSON
    /// object whose `nats` member lists client URLs. Matching on the pid alone
    /// keeps this independent of the executable name, which carries `.exe` on
    /// some Windows launches. Returns `None` until the file exists and parses:
    /// nats-server writes it in place, so an early read can see half of it.
    fn ports_file_url(&self) -> Option<String> {
        let suffix = format!("_{}.ports", self.child.id());
        let path = std::fs::read_dir(self.directory.path())
            .unwrap()
            .filter_map(Result::ok)
            .map(|entry| entry.path())
            .find(|path| {
                path.file_name()
                    .and_then(|name| name.to_str())
                    .is_some_and(|name| name.ends_with(&suffix))
            })?;
        let ports: serde_json::Value = serde_json::from_slice(&std::fs::read(path).ok()?).ok()?;
        ports["nats"]
            .as_array()?
            .iter()
            .find_map(serde_json::Value::as_str)
            .map(str::to_owned)
    }

    /// Panics with the server's log tail if nats-server has already exited, so
    /// a server that failed to start is reported at once with its own reason
    /// instead of as a connect loop running out of time.
    pub(crate) fn panic_if_exited(&mut self, context: &str) {
        if let Some(status) = self.child.try_wait().unwrap() {
            panic!(
                "nats-server exited ({status}) {context}; server.log tail:\n{}",
                self.log_tail()
            );
        }
    }

    fn log_tail(&self) -> String {
        let log = std::fs::read(self.directory.path().join("server.log")).unwrap_or_default();
        let log = String::from_utf8_lossy(&log);
        let lines: Vec<&str> = log.lines().collect();
        lines[lines.len().saturating_sub(20)..].join("\n")
    }
}

impl Drop for NatsServer {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

#[test]
fn quota_nats_concurrent_servers_get_distinct_connectable_urls() {
    const SERVERS: usize = 16;
    // Every server stays up until all are checked, so two servers sharing a
    // port would show as a duplicate URL or as a failed start.
    let servers: Vec<NatsServer> = std::thread::scope(|scope| {
        let starts: Vec<_> = (0..SERVERS)
            .map(|_| scope.spawn(NatsServer::start))
            .collect();
        starts
            .into_iter()
            .filter_map(|start| start.join().unwrap())
            .collect()
    });
    if servers.is_empty() {
        return;
    }
    assert_eq!(servers.len(), SERVERS);
    let urls: std::collections::HashSet<&str> =
        servers.iter().map(|server| server.url.as_str()).collect();
    assert_eq!(urls.len(), SERVERS, "duplicate client URLs: {urls:?}");
    let server_ids: std::collections::HashSet<String> = runtime().block_on(async {
        let mut server_ids = std::collections::HashSet::new();
        for server in &servers {
            // The ports file is written once the listener is bound, so the
            // first attempt must succeed; no retry loop.
            let client =
                tokio::time::timeout(Duration::from_secs(10), async_nats::connect(&server.url))
                    .await
                    .unwrap_or_else(|_| panic!("connect to {} timed out", server.url))
                    .unwrap_or_else(|error| panic!("connect to {}: {error}", server.url));
            server_ids.insert(client.server_info().server_id);
        }
        server_ids
    });
    // Distinct server ids show that every URL reaches a separate running
    // server rather than one that another start already owns.
    assert_eq!(server_ids.len(), SERVERS, "URLs reached shared servers");
}

#[test]
fn quota_nats_requirement_probe() {
    if std::env::var_os("ASTROCYTE_NATS_REQUIREMENT_PROBE").is_some() {
        assert!(NatsServer::start().is_none());
    }
}

fn missing_nats_probe(required: bool) -> std::process::Output {
    let directory = tempfile::tempdir().unwrap();
    let mut command = std::process::Command::new(std::env::current_exe().unwrap());
    command
        .args([
            "--exact",
            "quota_events::tests::quota_nats_requirement_probe",
            "--nocapture",
        ])
        .current_dir(directory.path())
        .env("PATH", directory.path())
        .env("ASTROCYTE_NATS_REQUIREMENT_PROBE", "1")
        .env_remove("ASTROCYTE_REQUIRE_NATS_SERVER");
    if required {
        command.env("ASTROCYTE_REQUIRE_NATS_SERVER", "1");
    }
    crate::test_support::output_within(&mut command, "the missing-NATS requirement probe")
}

#[test]
fn quota_missing_required_nats_server_fails_instead_of_skipping() {
    let output = missing_nats_probe(true);
    assert!(
        !output.status.success(),
        "required NATS fixture silently skipped"
    );
    assert!(String::from_utf8_lossy(&output.stderr)
        .contains("ASTROCYTE_REQUIRE_NATS_SERVER is set, but nats-server is absent from PATH"));
}

#[test]
fn quota_missing_optional_nats_server_still_skips_locally() {
    let output = missing_nats_probe(false);
    assert!(
        output.status.success(),
        "optional NATS fixture did not skip: {output:?}"
    );
    assert!(String::from_utf8_lossy(&output.stderr)
        .contains("SKIP real quota bus fixture: nats-server absent"));
}

#[test]
fn quota_real_reader_credentials_attach_and_shutdown_mid_pull() {
    let Some(server) = NatsServer::start() else {
        return;
    };
    let names = AccountNames::derive("box_quota_reader").unwrap();
    runtime().block_on(async {
        let client = tokio::time::timeout(Duration::from_secs(10), async {
            loop {
                if let Ok(client) = async_nats::connect(&server.url).await {
                    break client;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap();
        let stream = jetstream::new(client)
            .create_stream(jetstream::stream::Config {
                name: names.streams().event.clone(),
                subjects: vec![names.event_subject("insula", "quota_sampled", 1).unwrap()],
                ..Default::default()
            })
            .await
            .unwrap();
        stream
            .create_consumer(jetstream::consumer::pull::Config {
                durable_name: Some(QUOTA_DURABLE.to_owned()),
                ..Default::default()
            })
            .await
            .unwrap();
    });
    let url = server.url.clone();
    let peer = Peer::start(Arc::new(move |request| {
        let value = match request["method"].as_str().unwrap() {
            "ckbus.credential" => {
                json!({"result": {"jwt":"fixture", "exp":chrono::Utc::now().timestamp() + 900,
                "acct":"box_quota_reader", "inbox_prefix":"_INBOX.quota_fixture", "server_url":url,
                "credential_public":"quota_fixture", "spawn_generation":1, "credential_epoch":1}})
            }
            "ckbus.nonce_sign" => {
                json!({"result":{"signature_b64":base64::Engine::encode(&base64::engine::general_purpose::STANDARD, [0_u8;64])}})
            }
            _ => panic!("unexpected management operation"),
        };
        Some((
            subc_protocol::FrameType::Response,
            serde_json::to_vec(&value).unwrap(),
        ))
    }));
    let (state, _) = seeded();
    let state = Arc::new(state);
    state.install_quota_bus_access(
        peer.path.clone(),
        "astrocyte".into(),
        "fixture-handoff".into(),
    );
    state.acknowledge_module_hello();
    let stop = Arc::new(AtomicBool::new(false));
    let reader = Reader::start(
        state.clone(),
        Some(crate::peer_exchange::PeerAccess::Fixture(peer.path.clone())),
        stop.clone(),
    )
    .unwrap();
    let stopping = stop.clone();
    let (ended, joined) = std::sync::mpsc::channel();
    let joining = Background::new(
        "quota reader mid-pull shutdown",
        std::thread::spawn(move || {
            reader.join();
            let _ = ended.send(());
        }),
        move || stopping.store(true, Ordering::Relaxed),
    );
    wait_until("authenticated quota reader pull", || {
        state.quota_bus().0.lock().unwrap().attached
    });
    assert!(state.capacity_poll_ticket(now_ms()).is_none());
    stop.store(true, Ordering::Relaxed);
    joined
        .recv_timeout(Duration::from_secs(3))
        .expect("quota pull exceeded the three-second drain bound");
    joining.stop_and_join();
    assert!(state.capacity_poll_ticket(now_ms()).is_some());
    assert!(peer
        .requests
        .lock()
        .unwrap()
        .iter()
        .any(|request| request["method"] == "ckbus.credential"));
}

/// Without insula the bus reader still authenticates once and follows the
/// runners' live subjects: a step event published on a real server becomes a
/// `runner` feed row through the whole reader path.
#[test]
fn bus_reader_without_insula_serves_runner_step_events() {
    assert_runner_delivery(false);
}

#[test]
fn regression_missing_quota_durable_does_not_block_runner_delivery() {
    assert_runner_delivery(true);
}

fn assert_runner_delivery(configure_insula: bool) {
    let Some(server) = NatsServer::start() else {
        return;
    };
    let names = AccountNames::derive("box_runner_reader").unwrap();
    let url = server.url.clone();
    let peer = Peer::start(Arc::new(move |request| {
        let value = match request["method"].as_str().unwrap() {
            "ckbus.credential" => {
                json!({"result": {"jwt":"fixture", "exp":chrono::Utc::now().timestamp() + 900,
                "acct":"box_runner_reader", "inbox_prefix":"_INBOX.runner_fixture", "server_url":url,
                "credential_public":"runner_fixture", "spawn_generation":1, "credential_epoch":1}})
            }
            "ckbus.nonce_sign" => {
                json!({"result":{"signature_b64":base64::Engine::encode(&base64::engine::general_purpose::STANDARD, [0_u8;64])}})
            }
            _ => panic!("unexpected management operation"),
        };
        Some((
            subc_protocol::FrameType::Response,
            serde_json::to_vec(&value).unwrap(),
        ))
    }));
    let state = Arc::new(crate::state::test_state());
    state.install_quota_bus_access(
        peer.path.clone(),
        "astrocyte".into(),
        "fixture-handoff".into(),
    );
    state.acknowledge_module_hello();
    let stop = Arc::new(AtomicBool::new(false));
    let insula =
        configure_insula.then(|| crate::peer_exchange::PeerAccess::Fixture(peer.path.clone()));
    let reader = Reader::start(state.clone(), insula, stop.clone()).unwrap();
    let (subject, body) = crate::runner_steps::test_event(&names, "minimal", "thalamus", |_| {});
    runtime().block_on(async {
        let publisher = tokio::time::timeout(Duration::from_secs(10), async {
            loop {
                if let Ok(client) = async_nats::connect(&server.url).await {
                    break client;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("nats-server did not become ready");
        // A live publish is not stored, so publish until the reader has
        // subscribed and served it.
        tokio::time::timeout(crate::test_support::HANG_GUARD, async {
            while state.step_feed().runner_counts().appended == 0 {
                publisher
                    .publish(subject.clone(), body.clone().into())
                    .await
                    .unwrap();
                publisher.flush().await.unwrap();
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        })
        .await
        .expect("the reader never served the runner step event");
    });
    stop.store(true, Ordering::Relaxed);
    reader.join();
    let page = crate::step_feed::read(
        &state,
        json!({"harness": "thalamus", "session": "session_a"}),
    )
    .unwrap_or_else(|refusal| panic!("steps read refused: {}", refusal.message));
    assert_eq!(page.rows.len(), 1);
    assert_eq!(page.rows[0]["source"], "runner");
    assert_eq!(page.rows[0]["step_ref"], "attempt_invented_b");
    // One module credential: the reader never asks ckbus for a second one.
    let fresh = peer
        .requests
        .lock()
        .unwrap()
        .iter()
        .filter(|request| request["method"] == "ckbus.credential")
        .count();
    assert_eq!(fresh, 1);
}

type BusWire = BufReader<TcpStream>;

// Exercise async-nats's actual authentication and resubscription without a
// nats-server process. Rejected attempts close the socket before sending CONNECT.
async fn accept_bus_wire(listener: &TcpListener) -> (Value, BusWire) {
    loop {
        let mut wire = BufReader::new(listener.accept().await.unwrap().0);
        wire.write_all(
            b"INFO {\"nonce\":\"fixture\",\"max_payload\":1048576,\"headers\":true}\r\n",
        )
        .await
        .unwrap();
        let mut line = String::new();
        if wire.read_line(&mut line).await.unwrap() == 0 {
            continue;
        }
        let connect = serde_json::from_str(line.strip_prefix("CONNECT ").unwrap()).unwrap();
        line.clear();
        wire.read_line(&mut line).await.unwrap();
        assert_eq!(line, "PING\r\n");
        wire.write_all(b"PONG\r\n").await.unwrap();
        return (connect, wire);
    }
}

async fn next_bus_command(wire: &mut BusWire) -> String {
    let mut line = String::new();
    assert_ne!(wire.read_line(&mut line).await.unwrap(), 0);
    let mut words = line.split_ascii_whitespace();
    match words.next() {
        Some("PING") => wire.write_all(b"PONG\r\n").await.unwrap(),
        Some("PUB" | "HPUB") => {
            let len = words.last().unwrap().parse::<usize>().unwrap();
            wire.read_exact(&mut vec![0; len + 2]).await.unwrap();
        }
        _ => {}
    }
    line
}

async fn deliver_runner_step(
    wire: &mut BusWire,
    names: &AccountNames,
    state: Arc<SharedState>,
    expected: u64,
) {
    let (subject, body) = crate::runner_steps::test_event(names, "minimal", "thalamus", |body| {
        body["attempt_id"] = json!(format!("attempt_{expected}"));
    });
    let mut pending = crate::runner_steps::subjects(names).unwrap();
    let mut sid = String::new();
    while !pending.is_empty() {
        let line = next_bus_command(wire).await;
        let mut words = line.split_ascii_whitespace();
        if words.next() == Some("SUB") {
            let subscribed = words.next().unwrap();
            pending.retain(|expected| expected != subscribed);
            if subscribed == subject {
                sid = words.last().unwrap().to_owned();
            }
        }
    }
    wire.write_all(format!("MSG {subject} {sid} {}\r\n", body.len()).as_bytes())
        .await
        .unwrap();
    wire.write_all(&body).await.unwrap();
    wire.write_all(b"\r\n").await.unwrap();
    let appended = tokio::task::spawn_blocking(move || {
        wait_until("runner step delivered over the bus", || {
            state.step_feed().runner_counts().appended == expected
        });
    });
    // Keep responding to bus commands until the reader has served the step.
    tokio::select! {
        result = appended => result.unwrap(),
        () = async { loop { next_bus_command(wire).await; } } => unreachable!(),
    }
}

fn assert_reader_reconnect(refusal: Option<&'static str>) {
    runtime().block_on(async {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("nats://{}", listener.local_addr().unwrap());
        let names = AccountNames::derive("box_runner_reconnect").unwrap();
        let disconnected = Arc::new(AtomicBool::new(false));
        let peer = Peer::start(Arc::new({
            let disconnected = disconnected.clone();
            let account = names.account().to_owned();
            move |request| {
                use subc_protocol::FrameType::{Error, Response};
                let retired = refusal.filter(|_| disconnected.load(Ordering::Acquire));
                let (kind, value) = match request["method"].as_str().unwrap() {
                    "ckbus.credential" => {
                        let (key, epoch) = if retired.is_some() { ("replacement", 2) } else { ("original", 1) };
                        (Response, json!({"result": {"jwt":key, "exp":chrono::Utc::now().timestamp() + 900,
                            "acct":account, "inbox_prefix":format!("_INBOX.{key}"), "server_url":url,
                            "credential_public":key, "spawn_generation":1, "credential_epoch":epoch}}))
                    }
                    "ckbus.credential_renew" => (Error, json!({"code":retired.unwrap(), "message":"refused"})),
                    "ckbus.nonce_sign" if retired.is_some() && request["params"]["credential_public"] == "original" => {
                        (Error, json!({"code":retired.unwrap(), "message":"refused"}))
                    }
                    "ckbus.nonce_sign" => (Response, json!({"result":{"signature_b64":base64::Engine::encode(&base64::engine::general_purpose::STANDARD, [0_u8;64])}})),
                    _ => panic!("unexpected management operation"),
                };
                Some((kind, serde_json::to_vec(&value).unwrap()))
            }
        }));
        let state = Arc::new(crate::state::test_state());
        state.install_quota_bus_access(peer.path.clone(), "astrocyte".into(), "fixture-handoff".into());
        state.acknowledge_module_hello();
        let live = |state: &SharedState| {
            crate::ops::dispatch(state, crate::ops::OP_SPEED_READ, json!({})).unwrap()["live"] == true
        };
        assert!(!live(&state));
        let reader = Reader::start(state.clone(), None, Arc::new(AtomicBool::new(false))).unwrap();

        let (connect, mut original) = tokio::time::timeout(Duration::from_secs(5), accept_bus_wire(&listener))
            .await.expect("reader did not connect with the original credential");
        assert_eq!(connect["jwt"], "original");
        tokio::time::timeout(Duration::from_secs(5), deliver_runner_step(&mut original, &names, state.clone(), 1))
            .await.expect("reader did not subscribe before the disconnect");
        assert!(live(&state), "a delivered event proves the attachment");

        disconnected.store(true, Ordering::Release);
        drop(original);
        // The client can't reconnect until this test accepts its connection.
        wait_until("output speed no longer live after the disconnect", || !live(&state));
        if refusal.is_none() {
            // The server is still unavailable on the first reconnect attempt.
            let (missed, _) = tokio::time::timeout(Duration::from_secs(5), listener.accept())
                .await.expect("client did not try reconnecting").unwrap();
            drop(missed);
        }
        let (connect, mut reconnected) = tokio::time::timeout(Duration::from_secs(5), accept_bus_wire(&listener))
            .await.expect("reader did not reconnect after nonce signing");
        let expected_key = if refusal.is_some() { "replacement" } else { "original" };
        assert_eq!(connect["jwt"], expected_key);
        tokio::time::timeout(Duration::from_secs(5), deliver_runner_step(&mut reconnected, &names, state.clone(), 2))
            .await.expect("reader did not subscribe after reconnecting");
        wait_until("output speed live again after reconnecting", || live(&state));

        let mut expected = vec![("ckbus.credential", None), ("ckbus.nonce_sign", Some("original")), ("ckbus.nonce_sign", Some("original"))];
        if let Some(reason) = refusal {
            assert_eq!(state.quota_bus().0.lock().unwrap().reason, reason);
            expected.extend([("ckbus.credential_renew", Some("original")), ("ckbus.credential", None), ("ckbus.nonce_sign", Some(expected_key))]);
        }
        let requests = peer.requests.lock().unwrap();
        let calls: Vec<_> = requests.iter().map(|request| (request["method"].as_str().unwrap(), request["params"]["credential_public"].as_str())).collect();
        assert_eq!(calls, expected);
        drop(requests);
        drop(reader);
    });
}

#[test]
fn quota_reader_reconnect_replaces_a_superseded_credential() {
    assert_reader_reconnect(Some("ckbus_credential_superseded"));
}

#[test]
fn quota_reader_reconnect_replaces_a_revoked_credential() {
    assert_reader_reconnect(Some("ckbus_credential_revoked"));
}

#[test]
fn quota_reader_reconnect_reuses_a_valid_credential() {
    assert_reader_reconnect(None);
}

#[test]
fn event_wakes_quota_real_durable_survives_refused_catalog_and_never_creates_topology() {
    use cortexkit_bus_trait::PermissionViolationSource;
    let Some(server) = NatsServer::start_with_config(
        r#"
        no_auth_user: admin
        authorization { users: [
            {user: admin, password: fixture},
            {user: reader, password: fixture, permissions: {
                publish: {allow: [">"], deny: ["$JS.API.CONSUMER.INFO.*.m_astrocyte_catalog"]}
                subscribe: {allow: [">"]}
            }}
        ] }
    "#,
    ) else {
        return;
    };
    let (state, _) = seeded();
    let before = rows(&state);
    let mut notice = notice(2, "run1");
    let response = body(&mut notice);
    let peer = Peer::start(Arc::new(move |_| {
        Some((subc_protocol::FrameType::Response, response.clone()))
    }));
    let insula = crate::qta_client::QtaClient::for_test(&peer.path).unwrap();
    runtime().block_on(async {
        let admin = tokio::time::timeout(Duration::from_secs(10), async {
            loop {
                if let Ok(client) = async_nats::connect(&server.url).await { break client; }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        }).await.expect("nats-server did not become ready");
        let names = AccountNames::derive("box_quota_test").unwrap();
        let subject = names.event_subject("insula", "quota_sampled", 1).unwrap();
        let js = jetstream::new(admin.clone());
        let stream = js.create_stream(jetstream::stream::Config {
            name: names.streams().event.clone(), subjects: vec![subject.clone()], ..Default::default()
        }).await.unwrap();
        let empty = js.create_stream(jetstream::stream::Config {
            name: "quota_empty".into(), subjects: vec!["quota.empty.>".into()], ..Default::default()
        }).await.unwrap();
        let mut observer = stream.create_consumer(jetstream::consumer::pull::Config {
            durable_name: Some(QUOTA_DURABLE.into()), filter_subject: subject.clone(),
            ack_policy: jetstream::consumer::AckPolicy::Explicit, ack_wait: Duration::from_secs(30),
            ..Default::default()
        }).await.unwrap();
        let mut api = admin.subscribe("$JS.API.>").await.unwrap();
        admin.flush().await.unwrap();
        let connection = NatsConnection::connect(&server.url, async_nats::ConnectOptions::new().user_and_password("reader".into(), "fixture".into()),
            cortexkit_bus_nats::ConnectConfig::new("quota_fixture").unwrap()).await.unwrap();
        assert!(bind(&connection, &empty.cached_info().config.name).await.is_err());
        let consumer = bind(&connection, &names.streams().event).await.unwrap();
        let mut headers = async_nats::HeaderMap::new();
        for (key, value) in [("kind", "quota_sampled"), ("provider", "codex"), ("account", "a"),
            ("epoch", "run1"), ("seq", "2"), ("Nats-Msg-Id", notice.key.as_str()), ("Ck-Content-Digest", notice.digest.as_str())] {
            headers.insert(key, value);
        }
        js.publish_with_headers(subject.clone(), headers, Vec::new().into()).await.unwrap().await.unwrap();
        let credential = Credential { jwt: "fixture".into(), exp: chrono::Utc::now().timestamp() + 900,
            acct: names.account().into(), inbox_prefix: "unused".into(), server_url: server.url.clone(),
            credential_public: "quota_fixture".into(), spawn_generation: 1, credential_epoch: 1 };
        let cursors = cursors();
        let session = run_session(state.quota_bus(), &insula, &credential, &consumer, &subject, &cursors);
        tokio::pin!(session);
        let wakes = crate::event_wakes::follow(&state, &connection, &names);
        tokio::pin!(wakes);
        let mut violations = connection.permission_violations();
        let mut refused_catalog = false;
        let mut committed = false;
        tokio::time::timeout(Duration::from_secs(10), async {
            loop {
                tokio::select! {
                    result = &mut session => panic!("reader ended before acknowledgement: {result:?}"),
                    () = &mut wakes => panic!("wake followers ended after catalog refusal"),
                    violation = violations.next_violation(), if !refused_catalog => {
                        let violation = violation.unwrap().unwrap();
                        assert!(violation.subject.ends_with(".m_astrocyte_catalog"));
                        refused_catalog = true;
                    }
                    _ = tokio::time::sleep(Duration::from_millis(10)) => {
                        if refused_catalog && !state.quota_bus().0.lock().unwrap().pending.is_empty() {
                            assert_eq!(observer.info().await.unwrap().num_ack_pending, 1, "acknowledged before commit");
                            assert_eq!(rows(&state), before);
                            tick(&state, None);
                            committed = true;
                        }
                        if committed && observer.info().await.unwrap().num_ack_pending == 0 { break; }
                    }
                }
            }
        }).await.expect("account delivery was not committed and acknowledged");
        assert!(committed);
        assert_eq!(rows(&state)[1], before[1]);
        assert_eq!(rows(&state)[0].1.to_bits(), 42_f64.to_bits());
        assert_eq!(sample_count(&state), 3);
        assert_eq!(peer.requests.lock().unwrap()[0]["method"], "events_get");
        assert_eq!(peer.requests.lock().unwrap()[0]["params"]["event_key"], notice.key);
        admin.flush().await.unwrap();
        let mut infos = 0;
        while let Ok(Some(message)) = tokio::time::timeout(Duration::from_millis(50), api.next()).await {
            let subject = message.subject.as_str();
            assert!(!subject.contains("CREATE") && !subject.contains("DELETE") && !subject.contains("UPDATE"), "reader attempted topology mutation: {subject}");
            infos += usize::from(subject.contains(".CONSUMER.INFO."));
        }
        assert!(infos >= 2, "test did not observe the durable bindings");
    });
}
