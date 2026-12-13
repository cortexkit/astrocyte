use super::*;
use crate::quota_events::tests::NatsServer;
use crate::state::{test_state, transaction_commits_for_test};
use async_nats::jetstream::consumer::pull;
use cortexkit_bus_naming::event_consumer_specs;
use cortexkit_bus_nats::ConnectConfig;
use std::collections::BTreeMap;

#[derive(Deserialize)]
struct Sample {
    events: Vec<SampleEvent>,
}

#[derive(Deserialize)]
struct SampleEvent {
    claim_check: SampleClaim,
    run_event_get: SampleReply,
}

#[derive(Deserialize)]
struct SampleClaim {
    event_key: String,
    headers: BTreeMap<String, String>,
    sha256: String,
    subject: String,
}

#[derive(Deserialize)]
struct SampleReply {
    event_key: String,
    jcs: String,
    state: String,
}

fn load_samples() -> Vec<SampleEvent> {
    [
        include_str!("../../test-vectors/broca-run-lifecycle-events-v1/completed.json"),
        include_str!("../../test-vectors/broca-run-lifecycle-events-v1/cancelled.json"),
    ]
    .into_iter()
    .flat_map(|sample| serde_json::from_str::<Sample>(sample).unwrap().events)
    .collect()
}

struct RecordingFetcher<'a> {
    replies: &'a [SampleEvent],
    calls: Mutex<Vec<(String, String)>>,
}

impl<'a> RecordingFetcher<'a> {
    fn new(replies: &'a [SampleEvent]) -> Self {
        Self {
            replies,
            calls: Mutex::default(),
        }
    }
}

impl BodyFetcher for RecordingFetcher<'_> {
    fn available(&self) -> bool {
        true
    }

    async fn fetch(&self, session_ref: &str, event_key: &str) -> Result<Vec<u8>, &'static str> {
        self.calls
            .lock()
            .unwrap()
            .push((session_ref.into(), event_key.into()));
        let sample = self
            .replies
            .iter()
            .find(|sample| {
                sample.claim_check.headers["session_ref"] == session_ref
                    && sample.run_event_get.event_key == event_key
            })
            .ok_or("run_event_unavailable")?;
        assert_eq!(sample.run_event_get.state, "found");
        Ok(sample.run_event_get.jcs.as_bytes().to_vec())
    }
}

struct Bus {
    names: AccountNames,
    subjects: Subjects,
    connection: NatsConnection,
    js: jetstream::Context,
    _server: NatsServer,
}

impl Bus {
    async fn new() -> Option<Self> {
        let server = NatsServer::start()?;
        let names = AccountNames::derive("sample_machine").unwrap();
        let connection = time::timeout(Duration::from_secs(10), async {
            loop {
                if let Ok(connection) = NatsConnection::connect(
                    &server.url,
                    async_nats::ConnectOptions::new(),
                    ConnectConfig::new("runs_fixture").unwrap(),
                )
                .await
                {
                    break connection;
                }
                time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("nats-server did not become ready");
        let subjects = Subjects::new(&names).unwrap();
        let js = jetstream::new(connection.client());
        Some(Self {
            names,
            subjects,
            connection,
            js,
            _server: server,
        })
    }

    fn stream_name(&self) -> &str {
        &self.names.streams().event
    }

    async fn create_stream(&self, durables: &[&str]) {
        let stream = self
            .js
            .create_stream(jetstream::stream::Config {
                name: self.stream_name().into(),
                subjects: vec![self.names.event_binding()],
                storage: jetstream::stream::StorageType::Memory,
                ..Default::default()
            })
            .await
            .unwrap();
        let specs = event_consumer_specs(&self.names).unwrap();
        for &durable in durables {
            let spec = specs
                .iter()
                .find(|spec| spec.consumer.durable == durable)
                .unwrap();
            stream
                .create_consumer(pull::Config {
                    durable_name: Some(durable.into()),
                    filter_subjects: spec.consumer.filter_subjects.clone(),
                    ack_policy: jetstream::consumer::AckPolicy::Explicit,
                    ack_wait: spec.ack_wait,
                    ..Default::default()
                })
                .await
                .unwrap();
        }
    }

    async fn runs(&self) -> PullConsumer {
        bind(&self.connection, self.stream_name()).await.unwrap()
    }

    async fn publish(&self, claim: &SampleClaim) {
        let mut headers = async_nats::HeaderMap::new();
        for (name, value) in &claim.headers {
            headers.insert(name.as_str(), value.as_str());
        }
        headers.insert("Nats-Msg-Id", claim.event_key.as_str());
        headers.insert("Ck-Content-Digest", claim.sha256.as_str());
        self.js
            .publish_with_headers(claim.subject.clone(), headers, Default::default())
            .await
            .unwrap()
            .await
            .unwrap();
    }

    async fn tick(
        &self,
        state: &SharedState,
        consumer: &PullConsumer,
        fetcher: &impl BodyFetcher,
    ) -> Duration {
        pull_once(
            state,
            &self.connection.client(),
            consumer,
            &self.subjects,
            fetcher,
        )
        .await
        .unwrap()
    }

    async fn replay(&self, state: &SharedState, samples: &[SampleEvent]) {
        self.create_stream(&[RUNS_DURABLE]).await;
        let runs = self.runs().await;
        let fetcher = RecordingFetcher::new(samples);
        for sample in samples {
            self.publish(&sample.claim_check).await;
        }
        for _ in samples {
            assert_eq!(self.tick(state, &runs, &fetcher).await, Duration::ZERO);
        }
        assert_eq!(self.tick(state, &runs, &fetcher).await, IDLE_POLL);
        assert!(state.broca_run_events_current());
        assert_eq!(
            fetcher.calls.into_inner().unwrap(),
            samples
                .iter()
                .map(|sample| {
                    (
                        sample.claim_check.headers["session_ref"].clone(),
                        sample.claim_check.event_key.clone(),
                    )
                })
                .collect::<Vec<_>>()
        );
    }
}

fn evidence(state: &SharedState) -> Vec<(String, String)> {
    state.with_conn(|conn| {
        let mut stmt = conn.prepare("SELECT locator, reason FROM set_aside_record WHERE source_key='run_event' ORDER BY locator").unwrap();
        Ok(stmt.query_map([], |row| Ok((row.get(0)?, row.get(1)?))).unwrap().collect::<Result<_, _>>().unwrap())
    }).unwrap()
}

fn recorded(state: &SharedState) -> Vec<(i64, Option<String>, Vec<u8>)> {
    state
        .with_conn(|conn| {
            let mut stmt = conn
                .prepare("SELECT seq, terminal, body FROM run_event ORDER BY seq")
                .unwrap();
            Ok(stmt
                .query_map([], |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)))
                .unwrap()
                .collect::<Result<_, _>>()
                .unwrap())
        })
        .unwrap()
}

#[tokio::test]
async fn run_events_replay_stores_exact_bodies_ignores_seq_gaps_and_sets_aside_conflicts() {
    let Some(bus) = Bus::new().await else { return };
    let state = test_state();
    let mut samples = load_samples();
    bus.replay(&state, &samples).await;
    let original = recorded(&state);
    assert_eq!(
        original,
        samples
            .iter()
            .zip([
                (3, None),
                (12, Some("completed")),
                (14, None),
                (19, Some("cancelled"))
            ])
            .map(|(sample, (seq, terminal))| (
                seq,
                terminal.map(str::to_owned),
                sample.run_event_get.jcs.as_bytes().to_vec()
            ))
            .collect::<Vec<_>>()
    );
    assert!(evidence(&state).is_empty());

    // Recreate the stream so JetStream's publish-side deduplication cannot
    // make an application-level replay test pass without delivering anything.
    let commits = transaction_commits_for_test();
    bus.js.delete_stream(bus.stream_name()).await.unwrap();
    bus.replay(&state, &samples).await;
    assert_eq!(recorded(&state), original);
    assert_eq!(transaction_commits_for_test(), commits);
    assert!(evidence(&state).is_empty());

    bus.js.delete_stream(bus.stream_name()).await.unwrap();
    let changed = &mut samples[0];
    changed.run_event_get.jcs = changed
        .run_event_get
        .jcs
        .replace("1797116685051", "1797116685052");
    changed.claim_check.sha256 =
        ContentDigest::of_bytes(changed.run_event_get.jcs.as_bytes()).to_string();
    bus.replay(&state, &samples[..1]).await;
    assert_eq!(recorded(&state), original);
    assert_eq!(
        evidence(&state),
        [(
            format!("{}:1", bus.stream_name()),
            "event_key_content_mismatch".into()
        )]
    );
}

#[tokio::test]
async fn run_events_missing_and_wrong_bodies_retry_then_set_aside() {
    let Some(bus) = Bus::new().await else { return };
    let state = test_state();
    let samples = load_samples();
    bus.create_stream(&[RUNS_DURABLE]).await;
    let runs = bus.runs().await;
    let mut wrong = load_samples().remove(1);
    wrong.run_event_get.jcs.push(' ');
    let fetcher = RecordingFetcher::new(std::slice::from_ref(&wrong));

    assert_eq!(bus.tick(&state, &runs, &fetcher).await, IDLE_POLL);
    assert!(state.broca_run_events_current());
    bus.publish(&samples[0].claim_check).await;
    bus.publish(&wrong.claim_check).await;

    let mut saw_waiting_for_retry = false;
    time::timeout(Duration::from_secs(45), async {
        loop {
            let delay = bus.tick(&state, &runs, &fetcher).await;
            if delay == IDLE_POLL {
                break;
            }
            assert!(!state.broca_run_events_current());
            saw_waiting_for_retry |= !delay.is_zero();
            assert!(recorded(&state).is_empty());
            time::sleep(delay).await;
        }
    })
    .await
    .expect("retry deliveries did not finish");
    assert!(saw_waiting_for_retry);
    assert_eq!(runs.get_info().await.unwrap().num_ack_pending, 0);
    assert_eq!(
        evidence(&state),
        [
            (
                format!("{}:1", bus.stream_name()),
                "run_event_unavailable".into()
            ),
            (
                format!("{}:2", bus.stream_name()),
                "run_event_digest_mismatch".into()
            ),
        ]
    );
    for event in [&samples[0], &wrong] {
        assert_eq!(
            fetcher
                .calls
                .lock()
                .unwrap()
                .iter()
                .filter(|(_, key)| key == &event.claim_check.event_key)
                .count(),
            5
        );
    }
    assert!(state.broca_run_events_current());
}

#[tokio::test]
async fn run_events_commit_failure_leaves_the_message_unacknowledged() {
    let Some(bus) = Bus::new().await else { return };
    let state = test_state();
    state.with_conn(|conn| {
        conn.execute_batch("CREATE TRIGGER reject_run BEFORE INSERT ON run_event BEGIN SELECT RAISE(ABORT, 'fixture'); END;")
            .map_err(|error| error.to_string())
    }).unwrap();
    bus.create_stream(&[RUNS_DURABLE]).await;
    let samples = load_samples();
    let fetcher = RecordingFetcher::new(&samples);
    let runs = bus.runs().await;
    bus.publish(&samples[0].claim_check).await;
    let result = pull_once(
        &state,
        &bus.connection.client(),
        &runs,
        &bus.subjects,
        &fetcher,
    )
    .await;
    assert_eq!(result, Err("runs store transaction failed"));
    assert!(recorded(&state).is_empty());
    assert!(evidence(&state).is_empty());
    assert_eq!(runs.get_info().await.unwrap().num_ack_pending, 1);
}

#[tokio::test]
async fn run_events_exact_durables_isolate_quota_and_runs() {
    let Some(bus) = Bus::new().await else { return };
    let quota_subject = bus
        .names
        .event_subject("insula", "quota_sampled", 1)
        .unwrap();
    let publish_quota = || async {
        bus.js
            .publish(quota_subject.clone(), Default::default())
            .await
            .unwrap()
            .await
            .unwrap();
    };
    let bind_quota = || crate::quota_events::bind(&bus.connection, bus.stream_name());
    bus.create_stream(&["m_astrocyte"]).await;
    assert!(bind(&bus.connection, bus.stream_name()).await.is_err());
    let quota = bind_quota().await.unwrap();
    publish_quota().await;
    let batch = crate::quota_events::pull(&quota).await.unwrap();
    assert_eq!(batch.len(), 1);
    assert_eq!(batch[0].subject.as_str(), quota_subject);
    batch[0].double_ack().await.unwrap();

    bus.js.delete_stream(bus.stream_name()).await.unwrap();
    bus.create_stream(&[RUNS_DURABLE, "m_astrocyte"]).await;
    let quota = bind_quota().await.unwrap();
    let runs = bus.runs().await;
    let state = test_state();
    let mut samples = load_samples();
    samples[0].claim_check.headers.remove("session");
    let fetcher = RecordingFetcher::new(&samples);
    publish_quota().await;
    bus.publish(&samples[0].claim_check).await;
    let thalamus = bus
        .names
        .event_subject("thalamus-harness", "turn_started", 1)
        .unwrap();
    bus.js
        .publish(thalamus, Default::default())
        .await
        .unwrap()
        .await
        .unwrap();

    // Both fetchers are unavailable in production. No message is pulled or
    // acknowledged, even when there is a backlog and a known runs durable.
    let mut paused = std::pin::pin!(follow(&state, &bus.connection, &bus.names));
    assert!(futures_util::poll!(&mut paused).is_pending());
    assert!(state.run_events().paused_notice.is_completed());
    let info = runs.get_info().await.unwrap();
    assert_eq!(info.num_pending, 2);
    assert_eq!(info.num_ack_pending, 0);
    assert!(recorded(&state).is_empty());
    assert!(evidence(&state).is_empty());
    assert!(!state.broca_run_events_current());

    let batch = crate::quota_events::pull(&quota).await.unwrap();
    assert_eq!(batch.len(), 1);
    assert_eq!(batch[0].subject.as_str(), quota_subject);
    batch[0].double_ack().await.unwrap();
    for _ in 0..2 {
        assert_eq!(bus.tick(&state, &runs, &fetcher).await, Duration::ZERO);
    }
    assert_eq!(bus.tick(&state, &runs, &fetcher).await, IDLE_POLL);
    assert!(evidence(&state).is_empty());
    assert_eq!(fetcher.calls.lock().unwrap().len(), 1);
    state
        .with_conn(|conn| {
            let session: Option<String> = conn
                .query_row("SELECT session FROM run_event", [], |row| row.get(0))
                .unwrap();
            assert_eq!(session, None);
            Ok(())
        })
        .unwrap();
    assert_eq!(recorded(&state).len(), 1);
    assert_eq!(quota.get_info().await.unwrap().num_ack_pending, 0);
    assert_eq!(runs.get_info().await.unwrap().num_ack_pending, 0);
}

#[tokio::test]
async fn run_events_idle_follower_refreshes_currency_and_clears_it_on_stop() {
    let Some(bus) = Bus::new().await else { return };
    let state = test_state();
    bus.create_stream(&[RUNS_DURABLE]).await;
    let fetcher = RecordingFetcher::new(&[]);
    {
        let mut follower =
            std::pin::pin!(follow_with(&state, &bus.connection, &bus.names, &fetcher));
        let mut last_pull = None;
        for _ in 0..2 {
            let next_pull = time::timeout(Duration::from_secs(5), async {
                loop {
                    tokio::select! {
                        () = &mut follower => panic!("run follower stopped"),
                        () = time::sleep(Duration::from_millis(10)) => {
                            let at = state.run_events().caught_up.lock().unwrap().as_ref().map(|(at, _)| *at);
                            if let Some(at) = at.filter(|at| Some(*at) > last_pull) {
                                break at;
                            }
                        }
                    }
                }
            }).await.expect("idle follower never refreshed currency");
            assert!(state.broca_run_events_current());
            assert!(!state
                .run_events()
                .is_current_at(next_pull + CURRENT_FOR + Duration::from_secs(1)));
            last_pull = Some(next_pull);

            time::pause();
            time::advance(IDLE_POLL).await;
            time::resume();
        }
    }
    assert!(!state.broca_run_events_current());
    assert!(fetcher.calls.lock().unwrap().is_empty());
}

#[tokio::test]
async fn execution_status_tick_tracks_run_stream_expiry_idle_recovery_and_activity_expiry() {
    use crate::ops::{dispatch_with_clock, OP_RUNS_LIST, OP_RUNS_ROWS};
    use astrocyte_core::execution::{revision, GoverningInput, Status, StatusSnapshot};
    use serde_json::json;

    let Some(bus) = Bus::new().await else { return };
    let state = test_state();
    state.identify_budget_computer(Some(
        subc_protocol::MachineId::parse("00000000000000000000000000000001").unwrap(),
    ));
    bus.create_stream(&[RUNS_DURABLE]).await;
    let runs = bus.runs().await;
    let samples = load_samples();
    let fetcher = RecordingFetcher::new(&samples);
    let start = samples
        .iter()
        .find(|sample| sample.claim_check.subject == bus.subjects.started)
        .unwrap();
    bus.publish(&start.claim_check).await;
    assert_eq!(bus.tick(&state, &runs, &fetcher).await, Duration::ZERO);

    let read_revision = || {
        state
            .with_conn(|conn| revision(conn).map_err(|e| e.to_string()))
            .unwrap()
    };
    let activity = state
        .with_conn(|conn| {
            conn.query_row("SELECT last_activity_ms FROM execution", [], |row| {
                row.get::<_, i64>(0)
            })
            .map_err(|e| e.to_string())
        })
        .unwrap();

    let initial_revision = read_revision();
    let mut previous = StatusSnapshot::default();
    let mut watch_v2 = state.open_runs_watch(true).unwrap();
    let watch_v1 = state.open_runs_watch(false).unwrap();
    let key = dispatch_with_clock(
        &state,
        OP_RUNS_LIST,
        json!({"v":2,"from_ms":activity,"to_ms":activity+1}),
        || activity,
    )
    .unwrap()["rows"][0]["key"]
        .clone();
    let mut check = |age_ms, expected_status, expected_revision| {
        let now = activity + age_ms;
        let filter = json!({"status":["running"]});
        let list = || {
            dispatch_with_clock(
                &state,
                OP_RUNS_LIST,
                json!({"v":2,"from_ms":activity,"to_ms":activity+1,"where":filter}),
                || now,
            )
            .unwrap()
        };
        let rows = || {
            dispatch_with_clock(
                &state,
                OP_RUNS_ROWS,
                json!({"v":2,"keys":[key],"from_ms":activity,"to_ms":activity+1,"where":filter}),
                || now,
            )
            .unwrap()
        };
        let running = expected_status == Status::Running;
        let before = read_revision();
        // A read must not wait for the tick to invalidate a cached status.
        let refreshed = rows();
        assert_eq!(refreshed["totals"]["running"], u64::from(running));
        assert_eq!(
            refreshed["left"],
            if running { json!([]) } else { json!([key]) }
        );
        crate::run_status::tick(&state, &mut previous, activity + age_ms, Instant::now()).unwrap();
        let derived = state
            .with_conn(|conn| {
                conn.query_row(
                    "SELECT source.value,e.ended,terminal.value,e.last_activity_ms FROM execution e
                     JOIN execution_local_id k ON k.local_id=e.execution_id
                     JOIN summary_value source ON source.value_id=e.start_source
                     LEFT JOIN summary_value terminal ON terminal.value_id=e.terminal
                     WHERE k.kind='broca'",
                    [],
                    |row| {
                        let source: String = row.get(0)?;
                        let terminal: Option<String> = row.get(2)?;
                        Ok(previous.derive(
                            GoverningInput::Runs,
                            &source,
                            row.get(1)?,
                            terminal.as_deref(),
                            row.get(3)?,
                        ))
                    },
                )
                .map_err(|e| e.to_string())
            })
            .unwrap();
        assert_eq!(derived, expected_status);
        assert_eq!(read_revision(), initial_revision + expected_revision);
        let listed = list();
        let refreshed = rows();
        assert_eq!(refreshed["totals"], listed["totals"]);
        assert_eq!(refreshed["rows"], listed["rows"]);
        assert_eq!(listed["totals"]["executions"], u64::from(running));
        assert_eq!(watch_v2.has_changed().unwrap(), before != read_revision());
        let notice = serde_json::to_value(&*watch_v2.borrow_and_update()).unwrap();
        assert_eq!(notice["revision"], refreshed["revision"]);
        assert!(notice["cursor"].as_str().unwrap().starts_with("runs2:"));
        assert!(
            !watch_v1.has_changed().unwrap(),
            "status changes don't alter the v1 watermark"
        );
    };

    async fn advance(duration: Duration) {
        // Keep the real broker calls on a live clock; only idle time is virtual.
        time::pause();
        time::advance(duration).await;
        time::resume();
    }

    check(0, Status::Unknown, 0);
    assert_eq!(bus.tick(&state, &runs, &fetcher).await, IDLE_POLL);
    check(0, Status::Running, 1);
    advance(Duration::from_secs(121)).await;
    check(121_000, Status::Unknown, 2);

    assert_eq!(bus.tick(&state, &runs, &fetcher).await, IDLE_POLL);
    check(121_000, Status::Running, 3);
    advance(Duration::from_millis(7_199_999 - 121_000)).await;
    assert_eq!(bus.tick(&state, &runs, &fetcher).await, IDLE_POLL);
    check(7_199_999, Status::Running, 3);
    check(7_200_000, Status::Unknown, 4);
    check(7_230_000, Status::Unknown, 4);
    assert_eq!(fetcher.calls.lock().unwrap().len(), 1);
}

#[tokio::test]
async fn runs_rows_running_filter_moves_a_successful_run_to_left_and_notifies() {
    use crate::ops::{dispatch_with_clock, OP_RUNS_LIST, OP_RUNS_ROWS};
    use serde_json::json;

    let Some(bus) = Bus::new().await else { return };
    let state = test_state();
    state.identify_budget_computer(Some(
        subc_protocol::MachineId::parse("00000000000000000000000000000001").unwrap(),
    ));
    bus.create_stream(&[RUNS_DURABLE]).await;
    let runs = bus.runs().await;
    let samples = load_samples();
    let fetcher = RecordingFetcher::new(&samples);
    bus.publish(&samples[0].claim_check).await;
    assert_eq!(bus.tick(&state, &runs, &fetcher).await, Duration::ZERO);
    assert_eq!(bus.tick(&state, &runs, &fetcher).await, IDLE_POLL);
    let at = state
        .with_conn(|conn| {
            conn.query_row("SELECT at_ms FROM run_event", [], |row| {
                row.get::<_, i64>(0)
            })
            .map_err(|error| error.to_string())
        })
        .unwrap();
    let now = at + 100;
    let list = |status| {
        dispatch_with_clock(
            &state,
            OP_RUNS_LIST,
            json!({"v":2,"from_ms":at,"to_ms":now,"where":{"status":[status]}}),
            || now,
        )
        .unwrap()
    };
    let before = list("running");
    assert_eq!(before["totals"]["running"], 1);
    let key = before["rows"][0]["key"].clone();
    let mut watch = state.open_runs_watch(true).unwrap();
    bus.publish(&samples[1].claim_check).await;
    assert_eq!(bus.tick(&state, &runs, &fetcher).await, Duration::ZERO);
    let refreshed = dispatch_with_clock(
        &state,
        OP_RUNS_ROWS,
        json!({"v":2,"keys":[key],"from_ms":at,"to_ms":now,"where":{"status":["running"]}}),
        || now,
    )
    .unwrap();
    assert_eq!(refreshed["left"], json!([key]));
    assert_eq!(refreshed["rows"], json!([]));
    assert_eq!(refreshed["totals"]["running"], 0);
    assert_eq!(refreshed["totals"], list("running")["totals"]);
    assert_eq!(list("succeeded")["rows"][0]["key"], key);
    assert!(watch.has_changed().unwrap());
    let notice = serde_json::to_value(&*watch.borrow_and_update()).unwrap();
    assert_eq!(notice["revision"], refreshed["revision"]);
    assert_ne!(before["revision"], refreshed["revision"]);
}
