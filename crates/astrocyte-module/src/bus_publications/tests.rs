use super::*;
use crate::quota_events::tests::NatsServer;
use crate::state::test_state;
use crate::step_feed::{record_steps_for_test, TestStep};
use cortexkit_bus_trait::PermissionViolationSource;
use futures_util::FutureExt;
use std::sync::atomic::Ordering;

pub(crate) struct TestBus {
    pub(crate) server: NatsServer,
    pub(crate) names: AccountNames,
    pub(crate) connection: NatsConnection,
    pub(crate) multiplier: async_nats::jetstream::kv::Store,
    pub(crate) read_marks: async_nats::jetstream::kv::Store,
    control: Control,
    task: tokio::task::JoinHandle<()>,
}

impl TestBus {
    pub(crate) async fn start(state: &SharedState) -> Option<Self> {
        let mut server = NatsServer::start()?;
        let names = AccountNames::derive("astrocyte_test").unwrap();
        // Only a hang bound: nats-server with JetStream has taken over 5 s to
        // accept connections under the full Windows suite. A ready server
        // connects at once, so this costs nothing when it starts quickly.
        // A server that has exited fails the start at once with its log.
        let connection = tokio::time::timeout(Duration::from_secs(30), async {
            loop {
                if let Ok(connection) = NatsConnection::connect(
                    &server.url,
                    async_nats::ConnectOptions::new(),
                    cortexkit_bus_nats::ConnectConfig::new("astrocyte-test").unwrap(),
                )
                .await
                {
                    break connection;
                }
                server.panic_if_exited("while the test bus was connecting");
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("nats-server did not become ready");
        let js = async_nats::jetstream::new(connection.client());
        let mut stores = Vec::new();
        for bucket in ["multiplier", "read-marks"] {
            let row = cortexkit_bus_naming::MODULE_BUCKETS
                .iter()
                .find(|row| row.owner == "astrocyte" && row.name == bucket)
                .unwrap();
            stores.push(
                js.create_key_value(async_nats::jetstream::kv::Config {
                    bucket: names.module_bucket_name("astrocyte", bucket).unwrap(),
                    history: i64::from(row.history),
                    max_value_size: i32::try_from(row.max_value_bytes).unwrap(),
                    max_bytes: i64::try_from(row.max_bytes).unwrap(),
                    ..Default::default()
                })
                .await
                .unwrap(),
            );
        }
        let read_marks = stores.pop().unwrap();
        let multiplier = stores.pop().unwrap();
        let control = state.bus_publications().clone();
        let task = Self::publish(&control, &connection, &names);
        let bus = Self {
            server,
            names,
            connection,
            multiplier,
            read_marks,
            control,
            task,
        };
        bus.after(0).await;
        Some(bus)
    }

    fn publish(
        control: &Control,
        connection: &NatsConnection,
        names: &AccountNames,
    ) -> tokio::task::JoinHandle<()> {
        let (publisher, writer, account) = (control.clone(), connection.clone(), names.clone());
        tokio::spawn(async move {
            publisher.follow(&writer, &account).await;
        })
    }

    /// End the publisher's session and begin another, as when the credential is
    /// renewed.
    async fn renew_session(&mut self) {
        self.task.abort();
        assert!((&mut self.task).await.unwrap_err().is_cancelled());
        self.task = Self::publish(&self.control, &self.connection, &self.names);
    }

    /// The mirrors whose buckets were opened since the last look, without
    /// repeats: a slow computer can make the publisher try one more than once.
    fn take_bucket_opens(&self) -> Vec<String> {
        let mut opened = std::mem::take(&mut *self.control.bucket_opens.lock().unwrap());
        opened.sort_unstable();
        opened.dedup();
        opened
    }

    pub(crate) fn attempts(&self) -> u64 {
        self.control.attempts.load(Ordering::Acquire)
    }

    /// Wait until the present state is published. On a busy computer one step
    /// can take longer than the publisher allows it. That attempt fails, and the
    /// publisher repeats it after 5 s, so a failed attempt doesn't end the wait.
    pub(crate) async fn after(&self, before: u64) {
        self.reached(before, &self.control.published_generation)
            .await;
    }

    /// Wait until the publisher has tried to publish the present state, for
    /// tests in which that fails.
    pub(crate) async fn after_attempt(&self, before: u64) {
        self.reached(before, &self.control.processed_generation)
            .await;
    }

    async fn reached(&self, before: u64, reached: &std::sync::atomic::AtomicU64) {
        let generation = self.control.desired.lock().unwrap().generation;
        tokio::time::timeout(crate::test_support::HANG_GUARD, async {
            loop {
                let attempted = self.control.attempted.notified();
                if self.attempts() > before && reached.load(Ordering::Acquire) >= generation {
                    return;
                }
                attempted.await;
            }
        })
        .await
        .expect("publisher did not process its post-commit snapshot");
    }

    pub(crate) async fn finish(self) {
        self.task.abort();
        assert!(self.task.await.unwrap_err().is_cancelled());
        let _ = self.connection.close(Duration::from_secs(1)).await;
    }
}

#[test]
fn bus_publications_key_components_are_total_and_unambiguous() {
    assert_eq!(key_component("a/_.é"), "x612f5f2ec3a9");
    assert_eq!(multiplier_key("a.b", "c", "d/é"), "x612e62.x63.x642fc3a9");
    assert_ne!(
        multiplier_key("a.b", "c", "d"),
        multiplier_key("a", "b.c", "d")
    );
    assert_eq!(key_component(""), "x");
}

#[tokio::test]
async fn bus_publications_failed_put_retries_without_another_change() {
    let state = test_state();
    let Some(bus) = TestBus::start(&state).await else {
        return;
    };
    let before = bus.attempts();
    bus.control.fail_next_put.store(true, Ordering::Relaxed);
    let latest =
        json!({"quota_provider":"codex", "plan":"synthetic", "pool_id":"primary", "multiplier":3});
    state
        .bus_publications()
        .multiplier(std::slice::from_ref(&latest));
    bus.after_attempt(before).await;
    assert!(
        !bus.control.fail_next_put.load(Ordering::Relaxed),
        "test must reach the injected failed put"
    );
    let key = multiplier_key("codex", "synthetic", "primary");
    assert!(bus.multiplier.get(&key).await.unwrap().is_none());
    let failed = bus.attempts();
    let generation = bus.control.desired.lock().unwrap().generation;
    tokio::time::pause();
    tokio::time::advance(Duration::from_secs(5)).await;
    tokio::time::resume();
    bus.after(failed).await;
    let landed = bus.multiplier.get(&key).await.unwrap().unwrap();
    assert_eq!(
        serde_json::from_slice::<serde_json::Value>(&landed).unwrap(),
        latest
    );
    assert_eq!(
        bus.control.desired.lock().unwrap().generation,
        generation,
        "no new change may drive the repair"
    );
    bus.finish().await;
}

#[tokio::test]
async fn regression_bus_slow_bucket_revokes_stale_acknowledgement() {
    let state = test_state();
    let Some(bus) = TestBus::start(&state).await else {
        return;
    };
    let stale = "thalamus.ack.source.stale";
    let current = "thalamus.ack.source.current";
    bus.read_marks
        .put(stale, b"old".to_vec().into())
        .await
        .unwrap();
    bus.read_marks
        .put(current, b"existing".to_vec().into())
        .await
        .unwrap();
    let mut mirror = Mirror {
        key_read_delay: Duration::from_millis(1_100),
        ..Mirror::default()
    };
    assert!(
        mirror
            .apply(
                &bus.connection,
                &bus.names,
                "read-marks",
                &[(current.into(), b"existing".to_vec())].into(),
                Some(&["thalamus.ack.source.".into()]),
                declared_value_cap("read-marks")
            )
            .await
    );
    assert!(bus.read_marks.get(stale).await.unwrap().is_none());
    assert_eq!(
        bus.read_marks.get(current).await.unwrap().unwrap().as_ref(),
        b"existing"
    );
    bus.finish().await;
}

#[tokio::test]
async fn bus_publications_denied_bucket_does_not_interrupt_runner_steps() {
    let Some(server) = NatsServer::start_with_config(
        r#"accounts {
            ledger {
                jetstream: enabled
                users: [
                    {user: admin, password: fixture},
                    {user: reader, password: fixture, permissions: {
                        publish: {allow: ["ck.denied_publications.live.astrocyte.>"]}
                        subscribe: {allow: [
                            "_INBOX.>",
                            "ck.denied_publications.live.broca.step.finished.v1",
                            "ck.denied_publications.live.thalamus-harness.step.finished.v1",
                            "ck.denied_publications.live.thalamus.step.finished.v1"
                        ]}
                    }}
                ]
            }
        }"#,
    ) else {
        return;
    };
    let admin = tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            if let Ok(client) = async_nats::ConnectOptions::new()
                .user_and_password("admin".into(), "fixture".into())
                .connect(&server.url)
                .await
            {
                break client;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("nats-server did not become ready");
    let connection = NatsConnection::connect(
        &server.url,
        async_nats::ConnectOptions::new().user_and_password("reader".into(), "fixture".into()),
        cortexkit_bus_nats::ConnectConfig::new("denied-publications").unwrap(),
    )
    .await
    .unwrap();
    let names = AccountNames::derive("denied_publications").unwrap();
    let state = test_state();
    state.bus_publications().multiplier(&[]);
    let mut violations = connection.permission_violations();
    let runner = crate::runner_steps::follow(&state, &connection, &names);
    tokio::pin!(runner);
    // Register the runner's first subscription before the publisher sends its
    // denied request, so the shared permission event arrives during subscribe.
    assert!(futures_util::poll!(runner.as_mut()).is_pending());
    let publisher = state.bus_publications().follow(&connection, &names);
    tokio::pin!(publisher);
    let bucket = names.module_bucket_name("astrocyte", "multiplier").unwrap();
    let denied_subject = format!("$JS.API.STREAM.INFO.KV_{bucket}");
    let (subject, body) = crate::runner_steps::test_event(&names, "minimal", "broca", |_| {});
    let delivered = async {
        let refusal = violations.next_violation().await.unwrap().unwrap();
        assert_eq!(refusal.subject, denied_subject);
        assert!(refusal.reason.contains("Permissions Violation"));
        // Publish once: a subscription dropped and recreated after the refusal
        // cannot recover a live event, because NATS does not retain it.
        admin.publish(subject, body.into()).await.unwrap();
        admin.flush().await.unwrap();
        while state.step_feed().runner_counts().appended == 0 {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    };
    tokio::time::timeout(crate::test_support::HANG_GUARD, async {
        tokio::select! {
            () = &mut runner => panic!("runner follower ended after a publisher refusal"),
            () = &mut publisher => panic!("publisher ended after its bucket was refused"),
            () = delivered => {},
        }
    })
    .await
    .expect("runner step was lost after the publisher's bucket request was refused");
    let page = crate::step_feed::read(&state, json!({"harness":"broca", "session":"session_a"}))
        .unwrap_or_else(|refusal| panic!("steps read refused: {}", refusal.message));
    assert_eq!(page.rows.len(), 1);
    assert_eq!(page.rows[0]["source"], "runner");
    assert_eq!(page.rows[0]["step_ref"], "attempt_invented_b");
    assert_eq!(
        connection.client().connection_state(),
        async_nats::connection::State::Connected
    );
}

#[tokio::test]
async fn bus_publications_steps_follow_commit_and_coalesce_to_newest_cursor() {
    let state = test_state();
    let Some(bus) = TestBus::start(&state).await else {
        return;
    };
    let subject = bus
        .names
        .live_subject("astrocyte", "steps_committed", 1)
        .unwrap();
    assert_eq!(
        subject,
        "ck.astrocyte_test.live.astrocyte.steps_committed.v1"
    );
    let mut hints = bus.connection.subscribe(&subject).await.unwrap();
    record_steps_for_test(&state, "pi", &[TestStep::now("rollback", "rb:1")], true).unwrap_err();
    assert!(state
        .bus_publications()
        .desired
        .lock()
        .unwrap()
        .steps
        .is_none());
    for step in ["s:1", "s:2", "s:3"] {
        record_steps_for_test(&state, "pi", &[TestStep::now("session", step)], false).unwrap();
    }
    let hint = tokio::time::timeout(Duration::from_secs(5), hints.next())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(hint.subject.as_str(), subject);
    assert_eq!(hint.payload.as_ref(), br#"{"cursor":"c3"}"#);
    assert_eq!(state.step_feed().through(), Some(3));
    assert!(hints.next().now_or_never().is_none());
    bus.finish().await;
}

#[tokio::test]
async fn bus_publications_step_hint_opens_no_bucket_of_an_applied_mirror() {
    let state = test_state();
    let Some(bus) = TestBus::start(&state).await else {
        return;
    };
    let latest =
        json!({"quota_provider":"codex", "plan":"synthetic", "pool_id":"primary", "multiplier":3});
    let before = bus.attempts();
    state
        .bus_publications()
        .multiplier(std::slice::from_ref(&latest));
    state
        .bus_publications()
        .acknowledgements("fixture", [("session", 1)]);
    store_watermarks(&state, 123, false).unwrap();
    bus.after(before).await;
    assert_eq!(bus.take_bucket_opens(), ["multiplier", "read-marks"]);

    let subject = bus
        .names
        .live_subject("astrocyte", "steps_committed", 1)
        .unwrap();
    let mut hints = bus.connection.subscribe(&subject).await.unwrap();
    let before = bus.attempts();
    record_steps_for_test(&state, "pi", &[TestStep::now("session", "s:1")], false).unwrap();
    bus.after(before).await;
    let hint = tokio::time::timeout(Duration::from_secs(5), hints.next())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(hint.payload.as_ref(), br#"{"cursor":"c1"}"#);
    let opened = bus.take_bucket_opens();
    assert!(
        opened.is_empty(),
        "a step hint must not open the bucket of a mirror that did not change: {opened:?}"
    );

    // A stale key shows that an equal snapshot still reads the whole bucket.
    let stale = multiplier_key("codex", "synthetic", "gone");
    bus.multiplier
        .put(&stale, b"{}".to_vec().into())
        .await
        .unwrap();
    let before = bus.attempts();
    state
        .bus_publications()
        .multiplier(std::slice::from_ref(&latest));
    bus.after(before).await;
    assert!(bus.multiplier.get(&stale).await.unwrap().is_none());
    assert_eq!(
        bus.take_bucket_opens(),
        ["multiplier"],
        "a multiplier snapshot must leave the read-marks bucket alone"
    );
    bus.finish().await;
}

#[tokio::test]
async fn bus_publications_failed_mark_stays_owed_and_a_new_session_owes_everything() {
    let state = test_state();
    let Some(mut bus) = TestBus::start(&state).await else {
        return;
    };
    let mark = |session: &str| {
        format!(
            "thalamus.ack.{}.{}",
            key_component("fixture"),
            key_component(session)
        )
    };
    let through = |entry: Option<async_nats::jetstream::kv::Entry>| {
        entry.map(|entry| {
            serde_json::from_slice::<Value>(&entry.value).unwrap()["through_ms"].clone()
        })
    };
    let before = bus.attempts();
    state
        .bus_publications()
        .acknowledgements("fixture", [("kept", 1), ("removed", 1)]);
    store_watermarks(&state, 123, false).unwrap();
    bus.after(before).await;

    bus.control.fail_next_put.store(true, Ordering::Relaxed);
    let before = bus.attempts();
    state
        .bus_publications()
        .acknowledgements("fixture", [("kept", 2)]);
    bus.after_attempt(before).await;
    assert!(
        !bus.control.fail_next_put.load(Ordering::Relaxed),
        "test must reach the injected failed put"
    );
    assert!(
        bus.read_marks.get(mark("removed")).await.unwrap().is_none(),
        "the removed session is revoked before the put that fails"
    );
    // The hint's own pass repairs the mark, although only the cursor is new.
    let before = bus.attempts();
    record_steps_for_test(&state, "pi", &[TestStep::now("session", "s:1")], false).unwrap();
    bus.after(before).await;
    assert_eq!(
        through(bus.read_marks.entry(mark("kept")).await.unwrap()),
        Some(json!(2))
    );

    bus.read_marks
        .put(mark("kept"), b"{}".to_vec().into())
        .await
        .unwrap();
    let before = bus.attempts();
    bus.renew_session().await;
    bus.after(before).await;
    assert_eq!(
        through(bus.read_marks.entry(mark("kept")).await.unwrap()),
        Some(json!(2)),
        "a new session applies the mirrors again without a new change"
    );
    bus.finish().await;
}

fn store_watermarks(state: &SharedState, at: i64, fail: bool) -> Result<(), String> {
    state.ordered_write(|tx| {
        for source in ["opencode-thalamus", "thalamus-payer"] {
            tx.execute("INSERT INTO read_watermark VALUES (?1,?2,?2) ON CONFLICT(source_key) DO UPDATE SET watermark_ms=excluded.watermark_ms,updated_at_ms=excluded.updated_at_ms",
                rusqlite::params![source, at]).map_err(|error| error.to_string())?;
        }
        if fail { return Err("rollback watermark".into()); }
        Ok(((), true))
    })
}

#[tokio::test]
async fn bus_publications_watermark_matches_served_value_only_after_commit() {
    let state = test_state();
    let Some(bus) = TestBus::start(&state).await else {
        return;
    };
    store_watermarks(&state, 120, true).unwrap_err();
    assert!(bus
        .read_marks
        .get("thalamus.watermark")
        .await
        .unwrap()
        .is_none());
    let before = bus.attempts();
    store_watermarks(&state, 123, false).unwrap();
    bus.after(before).await;
    let entry = bus
        .read_marks
        .entry("thalamus.watermark")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(entry.value.as_ref(), br#"{"watermark_ms":123}"#);
    let principal = subc_protocol::Principal::Reserved {
        module_id: "thalamus-harness".into(),
    };
    let served = crate::ops::watermark_get(&state, Some(&principal), json!({})).unwrap();
    assert_eq!(entry.value.as_ref(), serde_json::to_vec(&served).unwrap());
    let before = bus.attempts();
    store_watermarks(&state, 123, false).unwrap();
    assert_eq!(bus.attempts(), before);
    assert_eq!(
        bus.read_marks
            .entry("thalamus.watermark")
            .await
            .unwrap()
            .unwrap()
            .revision,
        entry.revision
    );
    bus.finish().await;
}

#[tokio::test]
async fn bus_publications_watermark_commit_does_not_wait_for_held_reader() {
    let directory = tempfile::tempdir().unwrap();
    let state = crate::state::leased_test_state(&directory);
    let Some(bus) = TestBus::start(&state).await else {
        return;
    };
    let (held_tx, held_rx) = std::sync::mpsc::channel();
    let (release_tx, release_rx) = std::sync::mpsc::channel();
    let reader_state = state.clone();
    let reader = std::thread::spawn(move || {
        reader_state
            .with_read_op(|conn| {
                conn.query_row("SELECT COUNT(*) FROM read_watermark", [], |row| {
                    row.get::<_, i64>(0)
                })
                .unwrap();
                held_tx.send(()).unwrap();
                let _ = release_rx.recv_timeout(Duration::from_secs(30));
                Ok(())
            })
            .unwrap();
    });
    let reader = crate::test_support::Background::new("held report reader", reader, move || {
        let _ = release_tx.send(());
    });
    held_rx
        .recv_timeout(Duration::from_secs(5))
        .expect("report never acquired the reader");
    let before = bus.attempts();
    let writer_state = state.clone();
    let writer = tokio::task::spawn_blocking(move || store_watermarks(&writer_state, 123, false));
    match tokio::time::timeout(Duration::from_secs(3), writer).await {
        Ok(result) => result.unwrap().unwrap(),
        Err(error) => {
            drop(reader);
            panic!("watermark commit waited behind an open reader: {error}");
        }
    }
    // Observe delivery before releasing the report, not merely a successful commit.
    bus.after(before).await;
    assert_eq!(
        bus.read_marks
            .get("thalamus.watermark")
            .await
            .unwrap()
            .unwrap()
            .as_ref(),
        br#"{"watermark_ms":123}"#
    );
    drop(reader);
    bus.finish().await;
}

#[tokio::test]
async fn bus_publications_outage_never_rolls_back_steps_or_watermarks_or_health() {
    let state = test_state();
    let Some(mut bus) = TestBus::start(&state).await else {
        return;
    };
    bus.server.stop();
    tokio::time::timeout(Duration::from_secs(5), async {
        while bus.connection.client().connection_state() == async_nats::connection::State::Connected
        {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    let before = bus.attempts();
    record_steps_for_test(&state, "pi", &[TestStep::now("kept", "k:1")], false).unwrap();
    store_watermarks(&state, 456, false).unwrap();
    bus.after_attempt(before).await;
    assert_eq!(state.step_feed().through(), Some(1));
    let principal = subc_protocol::Principal::Reserved {
        module_id: "thalamus-harness".into(),
    };
    assert_eq!(
        crate::ops::watermark_get(&state, Some(&principal), json!({})).unwrap(),
        json!({"watermark_ms":456})
    );
    assert!(state.crash_cause().is_none());
    bus.finish().await;
}

#[tokio::test]
async fn bus_publications_multiplier_removes_legacy_and_oversized_keys() {
    let state = test_state();
    let Some(bus) = TestBus::start(&state).await else {
        return;
    };
    let old_key = "x636f646578.x6f70656e61692f70726f5f323078";
    bus.multiplier
        .put(old_key, b"{}".to_vec().into())
        .await
        .unwrap();
    let latest = json!({"quota_provider":"codex","plan":"openai/pro_20x","pool_id":"a.b","window_pool_key":"extra:3:a.b","multiplier":3});
    let before = bus.attempts();
    state
        .bus_publications()
        .multiplier(std::slice::from_ref(&latest));
    bus.after(before).await;
    assert!(bus.multiplier.get(old_key).await.unwrap().is_none());
    let key = "x636f646578.x6f70656e61692f70726f5f323078.x612e62";
    let entry = bus.multiplier.entry(key).await.unwrap().unwrap();
    assert_eq!(entry.value.as_ref(), serde_json::to_vec(&latest).unwrap());
    let before = bus.attempts();
    state
        .bus_publications()
        .multiplier(std::slice::from_ref(&latest));
    bus.after(before).await;
    assert_eq!(
        bus.multiplier.entry(key).await.unwrap().unwrap().revision,
        entry.revision
    );
    let mut large = latest.clone();
    large["samples"] = json!("");
    let envelope = serde_json::to_vec(&large).unwrap().len();
    let cap = declared_value_cap("multiplier");
    // Real Codex plan values exceed 8 KiB. Publish a 16 KiB row as well as one
    // at the declared limit, then verify that one byte over revokes the key.
    for size in [16 * 1024, cap] {
        large["samples"] = json!("a".repeat(size - envelope));
        let bytes = serde_json::to_vec(&large).unwrap();
        assert_eq!(bytes.len(), size);
        let before = bus.attempts();
        state
            .bus_publications()
            .multiplier(std::slice::from_ref(&large));
        bus.after(before).await;
        let published = bus.multiplier.get(key).await.unwrap();
        assert_eq!(
            published.as_deref(),
            Some(bytes.as_slice()),
            "{size}-byte row"
        );
    }
    let before = bus.attempts();
    large["samples"] = json!("a".repeat(cap + 1 - envelope));
    state.bus_publications().multiplier(&[large]);
    bus.after(before).await;
    assert!(bus.multiplier.get(key).await.unwrap().is_none());
    assert!(bus.control.warnings.lock().unwrap().oversized["multiplier"].contains(key));
    let before = bus.attempts();
    state.bus_publications().multiplier(&[latest]);
    bus.after(before).await;
    assert!(bus.multiplier.get(key).await.unwrap().is_some());
    let longest = multiplier_key(
        "kimi-for-coding",
        "kimi-code-plan-global/allegro",
        "long.opaque/pool",
    );
    bus.multiplier
        .put(&longest, b"{}".to_vec().into())
        .await
        .unwrap();
    assert_eq!(
        bus.multiplier
            .get(&longest)
            .await
            .unwrap()
            .unwrap()
            .as_ref(),
        b"{}"
    );
    bus.finish().await;
}
