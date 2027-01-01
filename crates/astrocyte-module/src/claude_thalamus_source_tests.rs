const PAYER_COMPLETION_MS: i64 = 1_788_220_801_000;
const OWNER_SESSION: &str = "ses_core_bound_conversation";

#[test]
fn declared_claude_keeps_the_first_payload_and_skips_gateway_requests() {
    let f = Fixture::new();
    let original = f.temp.path().join("original");
    write_call(&original, "copied", true);
    run_iteration_with_claude_code(
        &f.state,
        &[],
        &ClaudeCodeSource::at(original.join("projects")),
        &AtomicBool::new(false),
    );
    let gateway = serde_json::from_value(json!({
        "producer": "thalamus", "producer_ref": "gateway", "session": "gateway-session",
        "vendor_request_id": "overlap", "charge_basis": "unknown",
    }))
    .unwrap();
    f.state
        .ordered_write(|tx| {
            astrocyte_core::ingest::record_event_in_tx(
                tx,
                &gateway,
                100,
                astrocyte_core::ingest::DeliveryPath::Read,
            )
            .unwrap();
            Ok(((), true))
        })
        .unwrap();
    for request in ["copied", "overlap", "new"] {
        f.call(SESSION, request, true);
    }
    let copy = f
        .config(SESSION)
        .join("projects/encoded-cwd/session/subagents/copied.jsonl");
    let changed = fs::read_to_string(&copy)
        .unwrap()
        .replace(r#""output_tokens":5"#, r#""output_tokens":99"#);
    assert!(changed.contains(r#""output_tokens":99"#));
    fs::write(copy, changed).unwrap();
    f.declare(vec![f.owned_root(true)]);
    f.tick(100);
    assert_eq!(
        f.event_sessions(),
        [
            ("copied".into(), SESSION.into()),
            ("gateway".into(), "gateway-session".into()),
            ("new".into(), OWNER_SESSION.into()),
        ]
    );
    f.state
        .with_conn(|conn| {
            let id = astrocyte_core::fact::event_id("claude-code", None, "copied").unwrap();
            let stored = conn.query_row(
            "SELECT work_class,quantity_units FROM usage_event JOIN measurement USING(event_key)
             WHERE event_id=?1 AND role='output'",
            [id], |r| Ok((r.get::<_, Option<String>>(0)?, r.get::<_, i64>(1)?)),
        ).unwrap();
            assert_eq!(stored, (None, 5));
            let rejected: i64 = conn
                .query_row("SELECT count(*) FROM rejected_delivery", [], |row| {
                    row.get(0)
                })
                .unwrap();
            assert_eq!(rejected, 0);
            Ok(())
        })
        .unwrap();
    assert_eq!(
        f.acks()["read_through"],
        json!([{"session":SESSION,"at_ms":100}])
    );
}

#[test]
fn claude_code_cache_hint_ttl_survives_thalamus_transcript_replacement() {
    use crate::refresher::thalamus_payer_source::ThalamusPayerSource;
    use crate::test_support::thalamus_payer::{insert_recorded_row, open_store};
    use cortexkit_bus_naming::AccountNames;

    let f = Fixture::with_state(test_state());
    let now = crate::state::now_ms();
    let start = now - 1_000;
    let mut hint: Value = serde_json::from_slice(include_bytes!(
        "../test-vectors/claude-code-hint-cache-1205/ttl-long.json"
    ))
    .unwrap();
    hint["started_at_ms"] = json!(start);
    hint["finished_at_ms"] = json!(start + 10);
    let session = hint["session"].as_str().unwrap();
    let step = hint["harness_step_ref"].as_str().unwrap();
    let subject = AccountNames::derive("box_feed")
        .unwrap()
        .live_subject("thalamus-harness", "step.finished", 1)
        .unwrap();
    crate::runner_steps::admit(&f.state, &subject, &serde_json::to_vec(&hint).unwrap());
    let feed = || {
        crate::step_feed::read(
            &f.state,
            json!({"harness":"claude-code", "session":session}),
        )
        .unwrap_or_else(|_| panic!("feed read refused"))
        .rows
    };
    let runner = feed();
    assert_eq!(runner.len(), 1);
    assert_eq!(runner[0]["source"], "runner");
    assert_eq!(runner[0]["step_ref"], step);
    assert_eq!(runner[0]["input"], 11);
    assert_eq!(runner[0]["cache_ttl_ms"], 3_600_000);

    let mut root = f.root(SESSION, true);
    root["owner_session"] = json!(session);
    f.declare(vec![root]);
    let project = f.config(SESSION).join("projects/encoded-cwd");
    fs::create_dir_all(&project).unwrap();
    let record = json!({
        "type": "assistant", "sessionId": SESSION, "requestId": step, "cwd": "/work",
        "timestamp": chrono::DateTime::from_timestamp_millis(start).unwrap().to_rfc3339(),
        "message": {"id": step, "model": "claude-opus-4-5", "stop_reason": "end_turn",
                    "usage": {"input_tokens": 3, "output_tokens": 5}}
    });
    fs::write(
        project.join(format!("{SESSION}.jsonl")),
        format!("{record}\n"),
    )
    .unwrap();

    // The real request's payer supplies attribution, not a TTL.
    let home = fs::canonicalize(f.temp.path()).unwrap();
    let store = open_store(&home);
    store
        .execute(
            "INSERT INTO payer_session VALUES ('claude-code',?1,'owner',?2)",
            (SESSION, start),
        )
        .unwrap();
    insert_recorded_row(
        &store,
        &json!({
            "attempt_id": "claude-main", "harness": "claude-code", "session": SESSION,
            "request_kind": "main", "step_ref": step, "recorded_at_ms": start + 10,
            "provider": "anthropic", "model": "claude-opus-4-5", "auth_selection": "joined-auth"
        }),
    );
    assert_eq!(
        ThalamusPayerSource::from_data_home(home)
            .drain_for_health(&f.state, now, &AtomicBool::new(false))
            .unwrap(),
        None
    );
    f.tick(now);

    let served = feed();
    assert_eq!(served.len(), 1);
    assert_eq!(served[0]["source"], "file");
    assert_eq!(served[0]["step_ref"], step);
    assert_eq!(served[0]["input"], 3);
    assert_eq!(served[0]["cache_ttl_ms"], 3_600_000);
    assert!(served[0].get("warm_up").is_none());
    f.state.with_conn(|conn| {
        let auth: String = conn.query_row(
            "SELECT auth_selection FROM usage_event WHERE producer='claude-code' AND producer_ref=?1",
            [step], |row| row.get(0),
        ).unwrap();
        assert_eq!(auth, "joined-auth");
        let facts: String = conn.query_row(
            "SELECT facts_json FROM step_evidence WHERE harness='claude-code' AND step_ref=?1",
            [step], |row| row.get(0),
        ).unwrap();
        assert_eq!(serde_json::from_str::<Value>(&facts).unwrap(), json!({
            "started_at_ms": start, "finished_at_ms": start + 10, "cache_ttl_ms": 3_600_000
        }));
        let raw: String = conn.query_row(
            "SELECT row_json FROM step_feed WHERE harness='claude-code' AND step_ref=?1 AND source='file'",
            [step], |row| row.get(0),
        ).unwrap();
        assert!(serde_json::from_str::<Value>(&raw).unwrap().get("cache_ttl_ms").is_none());
        Ok(())
    }).unwrap();
}

#[test]
fn recorded_claude_refusal_and_retry_join_payer_rows_and_acknowledge_done_once() {
    use crate::refresher::thalamus_payer_source::ThalamusPayerSource;
    use crate::test_support::thalamus_payer::{insert_recorded_row, open_store};
    use sha2::{Digest, Sha256};

    const FIRST_DRAIN_MS: i64 = 1_795_516_046_200;
    const OWNER: &str = "cc-payer-refusal-sample";
    const REFUSED: &str = "req_sample_refused";
    const RETRY: &str = "req_sample_retry";
    let vector = Path::new(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/tests/vectors/thalamus-payer-refusal-claude-code-v1"
    ));
    let manifest = fs::read_to_string(vector.join("SHA256SUMS")).unwrap();
    assert_eq!(
        format!("{:x}", Sha256::digest(manifest.as_bytes())),
        "4d63688fa2107f35750fbacfb0dd6917ca3b1be7ff58f5302060744f608cd0ed"
    );
    let f = Fixture::with_state(test_state());
    let mut roots: Value =
        serde_json::from_slice(&fs::read(vector.join("claude-session/roots.json")).unwrap())
            .unwrap();
    let session = roots["roots"][0]["session"].as_str().unwrap().to_owned();
    let config = f.config(&session);
    for line in manifest.lines() {
        let (expected, file) = line.split_once("  ").unwrap();
        let bytes = fs::read(vector.join(file)).unwrap();
        assert_eq!(format!("{:x}", Sha256::digest(&bytes)), expected, "{file}");
        if let Some(relative) = file.strip_prefix("claude-session/config/") {
            let dest = config.join(relative);
            fs::create_dir_all(dest.parent().unwrap()).unwrap();
            fs::write(dest, bytes).unwrap();
        }
    }
    assert_eq!(roots["roots"][0]["state"], "active");
    roots["roots"][0]["path"] = json!(config);
    fs::write(&f.roots, roots.to_string()).unwrap();

    let home = fs::canonicalize(f.temp.path()).unwrap();
    let store = open_store(&home);
    let payer = ThalamusPayerSource::from_data_home(home);
    let captured: Value =
        serde_json::from_slice(&fs::read(vector.join("payer-rows.json")).unwrap()).unwrap();
    let declaration = &captured["payer_session"][0];
    store
        .execute(
            "INSERT INTO payer_session(harness,session,owner_principal,declared_at_ms) \
             VALUES (?1,?2,?3,?4)",
            rusqlite::params![
                declaration["harness"].as_str(),
                declaration["session"].as_str(),
                declaration["owner_principal"].as_str(),
                declaration["declared_at_ms"].as_i64(),
            ],
        )
        .unwrap();
    let stop = AtomicBool::new(false);
    let drain = |source: &dyn HarnessSource, at| {
        assert_eq!(source.drain_for_health(&f.state, at, &stop).unwrap(), None);
    };

    // Let the refusal's payer arrive first so the retry must wait for its own row.
    insert_recorded_row(&store, &captured["payer_record"][0]);
    drain(&payer, FIRST_DRAIN_MS);
    drain(&f.source, FIRST_DRAIN_MS);
    let refused_only = [(REFUSED.to_owned(), OWNER.to_owned())];
    assert_eq!(f.event_sessions(), refused_only);
    assert_eq!(f.state.payer_waiting().get(SOURCE_KEY), Some(&1));
    assert_eq!(f.acks()["read_through"], json!([]));

    // The capture is active. Mark only the working copy done while the retry is pending.
    let done_at = FIRST_DRAIN_MS + 1;
    roots["roots"][0]["state"] = json!("done");
    roots["roots"][0]["done_at_ms"] = json!(done_at);
    fs::write(&f.roots, roots.to_string()).unwrap();
    drain(&f.source, done_at);
    assert_eq!(f.event_sessions(), refused_only);
    assert_eq!(f.acks()["read_through"], json!([]));

    let joined_at = done_at + 1;
    insert_recorded_row(&store, &captured["payer_record"][1]);
    drain(&payer, joined_at);
    drain(&f.source, joined_at);
    assert_eq!(f.state.payer_waiting().get(SOURCE_KEY), Some(&0));
    assert_eq!(
        f.acks(),
        json!({"version":1,"read_through":[{"session":session,"at_ms":joined_at}]})
    );
    let ack = fs::read(&f.ack).unwrap();
    drain(&payer, joined_at + 1);
    drain(&f.source, joined_at + 1);
    assert_eq!(fs::read(&f.ack).unwrap(), ack);

    assert_eq!(
        f.event_sessions(),
        [REFUSED, RETRY].map(|request| (request.to_owned(), OWNER.to_owned()))
    );
    assert_eq!(
        f.payer_facts(),
        [REFUSED, RETRY].map(|request| (
            request.to_owned(),
            "unknown".to_owned(),
            Some("oauth:anthropic:two".to_owned()),
            Some("acct-2".to_owned())
        ))
    );
    f.state
        .with_conn(|conn| {
            for table in [
                "rejected_delivery",
                "set_aside_record",
                "thalamus_payer_coverage",
            ] {
                let count: i64 = conn
                    .query_row(&format!("SELECT COUNT(*) FROM {table}"), [], |r| r.get(0))
                    .unwrap();
                assert_eq!(count, 0, "{table}");
            }
            let mut measurements = conn
                .prepare(
                    "SELECT role, unit, quantity_units, quantity_exponent FROM measurement \
                     JOIN usage_event USING(event_key) WHERE producer_ref=?1 ORDER BY role, unit",
                )
                .unwrap();
            for (request, stop_reason, cache_read) in
                [(REFUSED, "refusal", 12), (RETRY, "end_turn", 0)]
            {
                let event = conn
                    .query_row(
                        "SELECT vendor_request_id, provider, model, terminal_status, resolved_credential \
                         FROM usage_event WHERE producer_ref=?1",
                        [request],
                        |r| {
                            Ok((
                                r.get::<_, String>(0)?,
                                r.get::<_, String>(1)?,
                                r.get::<_, String>(2)?,
                                r.get::<_, String>(3)?,
                                r.get::<_, Option<String>>(4)?,
                            ))
                        },
                    )
                    .unwrap();
                // The payer rows name the selected login, not a separate resolved credential.
                assert_eq!(
                    event,
                    (
                        request.to_owned(),
                        "anthropic".to_owned(),
                        "claude-fable-5-2".to_owned(),
                        stop_reason.to_owned(),
                        None,
                    )
                );
                let (writes, other): (Vec<_>, Vec<_>) = measurements
                    .query_map([request], |r| {
                        Ok((
                            r.get::<_, String>(0)?,
                            r.get::<_, String>(1)?,
                            r.get::<_, i64>(2)?,
                            r.get::<_, i64>(3)?,
                        ))
                    })
                    .unwrap()
                    .map(Result::unwrap)
                    .partition(|(role, ..)| role == "cache_write");
                assert_eq!(
                    other,
                    [("cache_read", cache_read), ("input", 17), ("output", 6)]
                        .map(|(role, quantity)| (role.to_owned(), "token".to_owned(), quantity, 0)),
                    "{request}"
                );
                if request == REFUSED {
                    assert!(
                        writes
                            .iter()
                            .all(|(_, _, quantity, exponent)| *quantity == 0 && *exponent == 0),
                        "{request}: {writes:?}"
                    );
                } else {
                    assert_eq!(
                        writes,
                        [("cache_write".to_owned(), "token".to_owned(), 12, 0)],
                        "{request}: aggregate cache writes must not acquire a lifetime"
                    );
                }
            }
            Ok(())
        })
        .unwrap();
}

impl Fixture {
    fn live_call(&self, request: &str) {
        self.call(SESSION, request, true);
        let path = self.config(SESSION).join(format!(
            "projects/encoded-cwd/session/subagents/{request}.jsonl"
        ));
        let mut record: Value = serde_json::from_slice(&fs::read(&path).unwrap()).unwrap();
        // The feed retains only calls from the last day, unlike the ledger.
        record["timestamp"] = json!(chrono::Utc::now().to_rfc3339());
        fs::write(path, format!("{record}\n")).unwrap();
    }

    fn owned_root(&self, done: bool) -> Value {
        let mut root = self.root(SESSION, done);
        root["owner_session"] = json!(OWNER_SESSION);
        root
    }

    fn event_sessions(&self) -> Vec<(String, String)> {
        self.state
            .with_conn(|conn| {
                Ok(conn
                    .prepare("SELECT producer_ref,session FROM usage_event ORDER BY producer_ref")
                    .unwrap()
                    .query_map([], |row| Ok((row.get(0)?, row.get(1)?)))
                    .unwrap()
                    .collect::<rusqlite::Result<Vec<_>>>()
                    .unwrap())
            })
            .unwrap()
    }

    fn feed_rows(&self) -> Value {
        let page = crate::step_feed::read(&self.state, json!({}))
            .unwrap_or_else(|error| panic!("{}: {}", error.code, error.message));
        serde_json::to_value(page).unwrap()["rows"].clone()
    }
}

#[test]
fn claude_owner_session_is_recorded_in_ledger_and_step_feed() {
    for (root_has_owner, expected) in [(true, OWNER_SESSION), (false, SESSION)] {
        let f = Fixture::new();
        f.live_call("one");
        f.declare(vec![if root_has_owner {
            f.owned_root(true)
        } else {
            f.root(SESSION, true)
        }]);
        f.tick(crate::state::now_ms());
        assert_eq!(f.event_sessions(), vec![("one".into(), expected.into())]);
        assert_eq!(
            f.events(),
            vec![(
                "one".into(),
                "claude-code".into(),
                Some("prefrontal-core verbatim".into())
            )]
        );
        let rows = f.feed_rows();
        assert_eq!(rows.as_array().unwrap().len(), 1);
        assert_eq!(rows[0]["session"], expected);
        assert_eq!(rows[0]["harness"], "claude-code");
        assert_eq!(rows[0]["step_ref"], "one");
        assert_eq!(f.acks()["read_through"][0]["session"], SESSION);
    }
}

#[test]
fn claude_owner_session_refuses_empty_or_wrong_type() {
    for value in [
        json!(""),
        json!(null),
        json!(42),
        json!(false),
        json!([]),
        json!({}),
    ] {
        let f = Fixture::new();
        f.call(SESSION, "unreadable", true);
        let mut root = f.root(SESSION, true);
        root["owner_session"] = value.clone();
        f.declare(vec![root]);
        f.tick(PAYER_COMPLETION_MS);
        assert!(f.events().is_empty(), "owner_session {value}");
        assert!(f.feed_rows().as_array().unwrap().is_empty());
        assert_eq!(f.runtime(), Some((Some(PAYER_COMPLETION_MS), true)));
        assert!(!f.ack.exists());
    }
}

#[test]
fn claude_owner_session_appearing_later_preserves_recorded_calls() {
    for managed in [false, true] {
        let mut f = Fixture::new();
        if managed {
            f.manage_payer_session();
            f.payer("old", "metered_api");
            f.payer("new", "metered_api");
        }
        f.live_call("old");
        f.declare(vec![f.root(SESSION, true)]);
        let at = crate::state::now_ms();
        f.tick(at);
        assert_eq!(f.event_sessions(), vec![("old".into(), SESSION.into())]);
        f.state
            .with_conn(|conn| {
                assert_eq!(
                    conn.query_row("SELECT runner FROM usage_event", [], |r| r
                        .get::<_, String>(0))
                        .unwrap(),
                    "thalamus"
                );
                Ok(())
            })
            .unwrap();
        f.declare(vec![f.owned_root(true)]);
        f.live_call("new");
        // A fresh reader must redeliver the old call, not skip it via file offsets.
        f.source = ClaudeThalamusSource::from_data_home(fs::canonicalize(f.temp.path()).unwrap());
        f.tick(at + 1);
        assert_eq!(
            f.event_sessions(),
            vec![
                ("new".into(), OWNER_SESSION.into()),
                ("old".into(), SESSION.into())
            ]
        );
        let rows = f.feed_rows();
        assert_eq!(rows.as_array().unwrap().len(), 2);
        assert_eq!(rows[0]["session"], SESSION);
        assert_eq!(rows[1]["session"], OWNER_SESSION);
        f.state
            .with_conn(|conn| {
                assert_eq!(
                    conn.query_row("SELECT COUNT(*) FROM rejected_delivery", [], |row| row
                        .get::<_, i64>(0))
                        .unwrap(),
                    0
                );
                Ok(())
            })
            .unwrap();
        assert_eq!(f.runtime(), Some((Some(at + 1), false)));
        assert_eq!(f.acks()["read_through"][0]["session"], SESSION);
    }
}

#[test]
fn claude_owner_session_updates_unrecorded_waiting_calls() {
    for (initial_owner, final_owner, expected) in [
        (None, Some(OWNER_SESSION), OWNER_SESSION),
        (Some(OWNER_SESSION), None, SESSION),
        (Some(OWNER_SESSION), Some("ses_rebound"), "ses_rebound"),
    ] {
        let f = Fixture::new();
        f.manage_payer_session();
        f.call(SESSION, "waiting", true);
        let mut root = f.root(SESSION, true);
        if let Some(owner) = initial_owner {
            root["owner_session"] = json!(owner);
        }
        f.declare(vec![root]);
        f.tick(PAYER_COMPLETION_MS);
        assert!(f.events().is_empty());
        assert_eq!(f.state.payer_waiting().get(SOURCE_KEY), Some(&1));
        assert_eq!(f.acks()["read_through"], json!([]));
        let mut root = f.root(SESSION, true);
        if let Some(owner) = final_owner {
            root["owner_session"] = json!(owner);
        }
        f.declare(vec![root]);
        f.payer("waiting", "metered_api");
        f.tick(PAYER_COMPLETION_MS + 1);
        assert_eq!(
            f.event_sessions(),
            vec![("waiting".into(), expected.into())]
        );
        assert_eq!(
            f.payer_facts(),
            vec![(
                "waiting".into(),
                "metered_api".into(),
                Some("vault-login".into()),
                Some("provider-account".into())
            )]
        );
        assert_eq!(f.state.payer_waiting().get(SOURCE_KEY), Some(&0));
        assert_eq!(f.acks()["read_through"][0]["session"], SESSION);
    }
}

#[test]
fn claude_owner_session_keeps_native_payer_join_and_deletion_ack() {
    let f = Fixture::new();
    f.manage_payer_session();
    f.call(SESSION, "waiting", true);
    f.declare(vec![f.owned_root(true)]);
    f.tick(PAYER_COMPLETION_MS);
    assert!(f.events().is_empty());
    assert_eq!(f.state.payer_waiting().get(SOURCE_KEY), Some(&1));
    assert_eq!(f.acks()["read_through"], json!([]));
    f.payer("waiting", "subscription_included");
    f.fast(PAYER_COMPLETION_MS + 1);
    assert_eq!(
        f.event_sessions(),
        vec![("waiting".into(), OWNER_SESSION.into())]
    );
    assert_eq!(
        f.payer_facts(),
        vec![(
            "waiting".into(),
            "subscription_included".into(),
            Some("vault-login".into()),
            Some("provider-account".into())
        )]
    );
    f.tick(PAYER_COMPLETION_MS + 2);
    assert_eq!(
        f.acks()["read_through"],
        json!([{"session":SESSION,"at_ms":PAYER_COMPLETION_MS + 2}])
    );
    assert_eq!(f.state.payer_waiting().get(SOURCE_KEY), Some(&0));
}

#[test]
fn claude_payer_idle_fast_pass_starts_no_store_transaction() {
    use crate::state::transaction_attempts_for_test;

    let f = Fixture::new();
    let before = transaction_attempts_for_test();
    f.fast(PAYER_COMPLETION_MS);
    let after_source = transaction_attempts_for_test();
    let mut queue = WaitQueue::default();
    claude_code_source::record_requests_in_lane(
        &f.state,
        SOURCE_KEY,
        &[],
        &[],
        PAYER_COMPLETION_MS,
        &mut ClaudeCodeDrainOutcome::default(),
        &|| false,
        harness_drain::DrainMode::Fast,
        Some(ClaudePayerWait {
            queue: &mut queue,
            calls: &[],
            early_stops: &HashSet::new(),
        }),
    )
    .unwrap();
    let after_recorder = transaction_attempts_for_test();
    assert_eq!(
        (after_source - before, after_recorder - after_source),
        (0, 0)
    );
}

#[test]
fn claude_payer_completion_queries_only_pending_responses_after_a_change() {
    let f = Fixture::new();
    fs::create_dir_all(f.config(SESSION)).unwrap();
    f.declare(vec![f.root(SESSION, false)]);
    f.tick(100);
    PAYER_CHECKS.with(|count| count.set(0));
    f.state.note_claude_payer_rows();
    f.fast(101);
    f.tick(102);
    PAYER_CHECKS.with(|count| assert_eq!(count.get(), 0, "no pending response"));

    f.call(SESSION, "in-flight", false);
    f.tick(103);
    PAYER_CHECKS.with(|count| assert_eq!(count.get(), 1, "first observation"));
    f.fast(104);
    f.tick(105);
    PAYER_CHECKS.with(|count| assert_eq!(count.get(), 1, "no new payer row"));
    f.payer("another-step", "metered_api");
    f.state.note_claude_payer_rows();
    f.fast(106);
    f.fast(107);
    f.tick(108);
    PAYER_CHECKS.with(|count| assert_eq!(count.get(), 2, "one recheck after a payer change"));
    assert!(f.events().is_empty());
}

impl Fixture {
    fn manage_payer_session(&self) {
        self.state
            .ordered_write(|tx| {
                tx.execute(
                    "INSERT INTO thalamus_payer_session VALUES ('claude-code',?1,'owner',0)",
                    [SESSION],
                )
                .unwrap();
                Ok(((), true))
            })
            .unwrap();
    }

    fn payer(&self, reference: &str, basis: &str) {
        self.state.ordered_write(|tx| {
            tx.execute("INSERT INTO thalamus_payer_record(attempt_id,seq,incarnation,harness,session,request_kind,step_ref,recorded_at_ms,provider,model,charge_basis,auth_selection,account_ref) VALUES (?1,1,'first','claude-code',?2,'main',?1,0,'anthropic','claude-opus-5',?3,'vault-login','provider-account')", rusqlite::params![reference, SESSION, basis]).unwrap();
            Ok(((), true))
        }).unwrap();
    }

    fn payer_facts(&self) -> Vec<(String, String, Option<String>, Option<String>)> {
        self.state.with_conn(|conn| {
            Ok(conn.prepare("SELECT producer_ref,charge_basis,auth_selection,account_ref FROM usage_event ORDER BY producer_ref").unwrap()
                .query_map([], |row| Ok((row.get(0)?,row.get(1)?,row.get(2)?,row.get(3)?))).unwrap()
                .collect::<rusqlite::Result<Vec<_>>>().unwrap())
        }).unwrap()
    }

    fn fast(&self, at: i64) {
        self.source
            .drain_fast(&self.state, at, &AtomicBool::new(false))
            .unwrap();
    }
}

#[test]
fn claude_payer_mirrored_facts_are_stated_and_other_call_facts_stay_unchanged() {
    let f = Fixture::new();
    f.manage_payer_session();
    f.call(SESSION, "subscription", true);
    f.call(SESSION, "metered", true);
    f.payer("subscription", "subscription_included");
    f.payer("metered", "metered_api");
    f.declare(vec![f.root(SESSION, true)]);
    f.tick(PAYER_COMPLETION_MS);
    assert_eq!(
        f.payer_facts(),
        vec![
            (
                "metered".into(),
                "metered_api".into(),
                Some("vault-login".into()),
                Some("provider-account".into())
            ),
            (
                "subscription".into(),
                "subscription_included".into(),
                Some("vault-login".into()),
                Some("provider-account".into())
            ),
        ]
    );
    let without_payer = Fixture::new();
    without_payer.call(SESSION, "unmanaged", true);
    without_payer.declare(vec![without_payer.root(SESSION, true)]);
    without_payer.tick(PAYER_COMPLETION_MS);
    assert_eq!(
        without_payer.payer_facts(),
        vec![("unmanaged".into(), "unknown".into(), None, None)]
    );
    assert_eq!(without_payer.acks()["read_through"][0]["session"], SESSION);
    let legacy = test_state();
    harness_drain::ensure_runtime_row(&legacy, SOURCE_KEY).unwrap();
    let read = claude_code_source::read_projects(
        &without_payer.config(SESSION).join("projects"),
        &ClaudeCodeCache::default(),
        PAYER_COMPLETION_MS,
        600_000,
        Some("prefrontal-core verbatim"),
        &AtomicBool::new(false),
        harness_drain::DrainMode::Full,
        ClaudeFileOptions::default(),
        claude_code_source::UnreadableFile::FailRead,
        None,
        None,
    )
    .unwrap();
    claude_code_source::record_requests_in_lane(
        &legacy,
        SOURCE_KEY,
        &read.requests,
        &read.set_aside,
        PAYER_COMPLETION_MS,
        &mut ClaudeCodeDrainOutcome::default(),
        &|| false,
        harness_drain::DrainMode::Full,
        None,
    )
    .unwrap();
    for transaction in read.transactions {
        transaction.commit();
    }
    crate::refresher::price_unpriced_events(&legacy, PAYER_COMPLETION_MS, &AtomicBool::new(false))
        .unwrap();
    fn snapshot(state: &SharedState) -> Vec<Vec<Vec<rusqlite::types::Value>>> {
        state
            .with_conn(|conn| {
                ["usage_event", "measurement"]
                    .into_iter()
                    .map(|table| {
                        let mut statement = conn
                            .prepare(&format!("SELECT * FROM {table} ORDER BY rowid"))
                            .unwrap();
                        // Thalamus-declared sessions now record their runner even without a
                        // payer row. All earlier call facts must still agree.
                        let columns: Vec<_> = (0..statement.column_count())
                            .filter(|column| statement.column_name(*column).unwrap() != "runner")
                            .collect();
                        statement
                            .query_map([], |row| {
                                columns.iter().map(|column| row.get(*column)).collect()
                            })
                            .unwrap()
                            .collect::<rusqlite::Result<Vec<Vec<rusqlite::types::Value>>>>()
                            .map_err(|e| e.to_string())
                    })
                    .collect()
            })
            .unwrap()
    }
    for (state, runner) in [
        (without_payer.state.as_ref(), Some("thalamus")),
        (&legacy, None),
    ] {
        state
            .with_conn(|conn| {
                assert_eq!(
                    conn.query_row("SELECT runner FROM usage_event", [], |r| r
                        .get::<_, Option<String>>(0))
                        .unwrap()
                        .as_deref(),
                    runner
                );
                Ok(())
            })
            .unwrap();
    }
    assert_eq!(snapshot(&without_payer.state), snapshot(&legacy));
}

#[test]
fn claude_payer_later_pass_records_once_in_fast_lane() {
    let f = Fixture::new();
    f.manage_payer_session();
    f.call(SESSION, "later", true);
    f.declare(vec![f.root(SESSION, true)]);
    f.tick(PAYER_COMPLETION_MS);
    assert!(f.events().is_empty());
    assert_eq!(f.state.payer_waiting().get(SOURCE_KEY), Some(&1));
    astrocyte_readers::read_io::reset_counts();
    f.fast(PAYER_COMPLETION_MS + 1);
    let idle = astrocyte_readers::read_io::counts();
    assert_eq!(idle.file_opens, 0);
    assert_eq!(idle.directory_reads, 0);
    assert_eq!(idle.connection_opens, 0);
    f.payer("later", "metered_api");
    f.state.ordered_write(|tx| {
        tx.execute_batch("CREATE TRIGGER reject_claude BEFORE INSERT ON usage_event BEGIN SELECT RAISE(ABORT,'injected recording failure'); END;").unwrap();
        Ok(((), true))
    }).unwrap();
    assert!(f
        .source
        .drain_fast(&f.state, PAYER_COMPLETION_MS + 2, &AtomicBool::new(false))
        .is_err());
    assert!(f.events().is_empty());
    assert_eq!(f.state.payer_waiting().get(SOURCE_KEY), Some(&1));
    f.state
        .ordered_write(|tx| {
            tx.execute_batch("DROP TRIGGER reject_claude").unwrap();
            Ok(((), true))
        })
        .unwrap();
    f.fast(PAYER_COMPLETION_MS + 2);
    assert_eq!(f.state.payer_waiting().get(SOURCE_KEY), Some(&0));
    f.tick(PAYER_COMPLETION_MS + 3);
    assert_eq!(
        f.payer_facts(),
        vec![(
            "later".into(),
            "metered_api".into(),
            Some("vault-login".into()),
            Some("provider-account".into())
        )]
    );
}

#[test]
fn claude_payer_timeout_uses_completion_not_stream_start() {
    let f = Fixture::new();
    f.manage_payer_session();
    f.call(SESSION, "never", true);
    let path = f
        .config(SESSION)
        .join("projects/encoded-cwd/session/subagents/never.jsonl");
    let finish = fs::read_to_string(&path).unwrap();
    let mut start: Value = serde_json::from_str(finish.trim()).unwrap();
    start["timestamp"] = json!("2026-08-31T23:00:01.000Z");
    start["message"]["stop_reason"] = Value::Null;
    fs::write(path, format!("{start}\n{finish}")).unwrap();
    f.declare(vec![f.root(SESSION, true)]);
    f.tick(PAYER_COMPLETION_MS);
    assert!(f.events().is_empty());
    f.fast(PAYER_COMPLETION_MS + 599_999);
    assert!(f.events().is_empty());
    f.fast(PAYER_COMPLETION_MS + 600_000);
    assert_eq!(
        f.payer_facts(),
        vec![("never".into(), "unknown".into(), None, None)]
    );
    f.fast(PAYER_COMPLETION_MS + 600_001);
    f.tick(PAYER_COMPLETION_MS + 600_002);
    assert_eq!(f.events().len(), 1);
    f.state
        .with_conn(|conn| {
            assert_eq!(
                conn.query_row("SELECT occurred_at_ms FROM usage_event", [], |row| row
                    .get::<_, i64>(0))
                    .unwrap(),
                PAYER_COMPLETION_MS - 3_600_000
            );
            assert_eq!(
                conn.query_row(
                    "SELECT COUNT(*) FROM thalamus_payer_coverage WHERE kind='without_payer'",
                    [],
                    |row| row.get::<_, i64>(0)
                )
                .unwrap(),
                1
            );
            Ok(())
        })
        .unwrap();
}

#[test]
fn claude_payer_wait_survives_reader_restart_and_records_once() {
    let mut f = Fixture::new();
    f.manage_payer_session();
    f.call(SESSION, "restart", true);
    f.declare(vec![f.root(SESSION, true)]);
    f.tick(PAYER_COMPLETION_MS);
    assert!(f.events().is_empty());
    let home = fs::canonicalize(f.temp.path()).unwrap();
    f.source = ClaudeThalamusSource::from_data_home(home);
    f.tick(PAYER_COMPLETION_MS + 1);
    assert!(f.events().is_empty());
    assert_eq!(f.acks()["read_through"], json!([]));
    f.payer("restart", "subscription_included");
    f.tick(PAYER_COMPLETION_MS + 2);
    f.tick(PAYER_COMPLETION_MS + 3);
    assert_eq!(
        f.payer_facts(),
        vec![(
            "restart".into(),
            "subscription_included".into(),
            Some("vault-login".into()),
            Some("provider-account".into())
        )]
    );
}

#[test]
fn claude_payer_wait_holds_deletion_ack_but_keeps_health_current() {
    let f = Fixture::new();
    f.call(SESSION, "old", true);
    f.declare(vec![f.root(SESSION, true)]);
    f.tick(PAYER_COMPLETION_MS - 1);
    assert_eq!(f.runtime(), Some((Some(PAYER_COMPLETION_MS - 1), false)));
    assert_eq!(f.acks()["read_through"][0]["session"], SESSION);
    f.manage_payer_session();
    f.call(SESSION, "waiting", true);
    f.tick(PAYER_COMPLETION_MS);
    assert_eq!(f.acks()["read_through"], json!([]));
    assert_eq!(f.runtime(), Some((Some(PAYER_COMPLETION_MS), false)));
    assert_eq!(f.events().len(), 1);
    f.tick(PAYER_COMPLETION_MS + 1);
    assert_eq!(f.runtime(), Some((Some(PAYER_COMPLETION_MS + 1), false)));
    f.payer("waiting", "metered_api");
    f.tick(PAYER_COMPLETION_MS + 2);
    assert_eq!(f.runtime(), Some((Some(PAYER_COMPLETION_MS + 2), false)));
    assert_eq!(
        f.acks()["read_through"][0]["at_ms"],
        PAYER_COMPLETION_MS + 2
    );
    assert_eq!(f.events().len(), 2);
}
#[test]
fn moved_session_root_claude_bills_only_at_and_after_the_sample_cutoff() {
    for remove in [false, true] {
        claude_sample_cutoff_refusal(remove);
    }
}

fn claude_sample_cutoff_refusal(remove: bool) {
    use declared_roots::moved_session_vectors as vectors;
    use std::io::Write;

    let f = Fixture::new();
    let mut root = vectors::root(vectors::CLAUDE);
    let session = root["session"].as_str().unwrap().to_owned();
    let config = f.config(&session);
    root["path"] = json!(&config);
    let projects = config.join("projects/work");
    fs::create_dir_all(&projects).unwrap();
    let path = projects.join(format!("{session}.jsonl"));
    let timestamp = chrono::Utc::now().to_rfc3339();
    let turn = |id: &str, complete| {
        let record = json!({"type":"assistant","sessionId":session,"requestId":id,
            "cwd":"/réécrit/work","timestamp":timestamp,
            "message":{"id":format!("msg_{id}"),"model":"claude-opus-5",
                       "stop_reason":if complete {Some("end_turn")} else {None},
                       "usage":{"input_tokens":3,"output_tokens":5}}});
        format!("{record}\n")
    };
    let copied =
        vectors::pad_copied_prefix(turn("copied", true) + &turn("copied-open", false), &root);
    fs::write(&path, copied + &turn("first-live", true)).unwrap();
    f.declare(vec![root.clone()]);
    f.tick(100);
    let assert_billed = |expected: &[&str]| {
        assert_eq!(
            f.events()
                .iter()
                .map(|event| event.0.as_str())
                .collect::<Vec<_>>(),
            expected
        );
        assert_eq!(
            vectors::feed(&f.state)
                .iter()
                .map(|row| row["step_ref"].as_str().unwrap())
                .collect::<Vec<_>>(),
            expected
        );
    };
    assert_billed(&["first-live"]);

    fs::OpenOptions::new()
        .append(true)
        .open(&path)
        .unwrap()
        .write_all(turn("second-live", true).as_bytes())
        .unwrap();
    root["state"] = json!("done");
    root["done_at_ms"] = json!(200);
    f.declare(vec![root.clone()]);
    f.tick(200);
    assert_billed(&["first-live", "second-live"]);
    assert_eq!(
        f.acks()["read_through"],
        json!([{"session":session,"at_ms":200}])
    );

    if remove {
        root.as_object_mut()
            .unwrap()
            .remove("imported_through_bytes");
    } else {
        root["imported_through_bytes"] = json!(0);
    }
    f.declare(vec![root]);
    let logs = vectors::CutoffLogs::default();
    let _subscriber = crate::test_support::listen_to_logs(logs.clone());
    for now in [201, 202, 203] {
        f.tick(now);
        assert!(f
            .state
            .producer_degraded_reason(SOURCE_KEY)
            .unwrap()
            .contains("imported_through_bytes changed"));
        assert_billed(&["first-live", "second-live"]);
        assert_eq!(f.acks()["read_through"], json!([]));
    }
    let evidence = vectors::cutoff_refusals(&f.state, SOURCE_KEY);
    assert_eq!(evidence.len(), 1);
    assert!(evidence[0].contains("imported_through_bytes changed"));
    assert_eq!(logs.count(tracing::Level::WARN), 1);
}

fn cutoff_turn(id: &str) -> String {
    let timestamp = chrono::Utc::now().to_rfc3339();
    let record = json!({"type":"assistant","sessionId":SESSION,"requestId":id,
        "cwd":"/work","timestamp":timestamp,
        "message":{"id":format!("msg_{id}"),"model":"claude-opus-5",
                   "stop_reason":"end_turn","usage":{"input_tokens":3,"output_tokens":5}}});
    format!("{record}\n")
}

fn cutoff_path(f: &Fixture) -> PathBuf {
    let projects = f.config(SESSION).join("projects/work");
    fs::create_dir_all(&projects).unwrap();
    projects.join(format!("{SESSION}.jsonl"))
}

fn assert_cutoff_calls(f: &Fixture, expected: &[&str]) {
    use declared_roots::moved_session_vectors as vectors;
    let events = f.events();
    assert_eq!(
        events
            .iter()
            .map(|event| event.0.as_str())
            .collect::<Vec<_>>(),
        expected
    );
    let rows = vectors::feed(&f.state);
    let mut ids: Vec<_> = rows
        .iter()
        .map(|row| row["step_ref"].as_str().unwrap())
        .collect();
    ids.sort_unstable();
    assert_eq!(ids, expected);
}

#[test]
fn moved_session_root_claude_first_open_after_return() {
    use declared_roots::moved_session_vectors::replace_journal;

    let f = Fixture::new();
    let mut root = f.root(SESSION, false);
    let path = cutoff_path(&f);
    fs::write(&path, cutoff_turn("old-live")).unwrap();
    f.declare(vec![root.clone()]);
    let imported = cutoff_turn("copied-only");
    root["imported_through_bytes"] = json!(imported.len());
    let roots = f.roots.clone();
    crate::refresher::jsonl_schedule::after_next_stat(move || {
        replace_journal(&roots, &json!({"version":1,"roots":[root]}).to_string());
        replace_journal(&path, &(imported + &cutoff_turn("new-live")));
    });
    for at in [100, 200] {
        f.tick(at);
        assert_eq!(f.state.producer_degraded_reason(SOURCE_KEY), None);
        assert_cutoff_calls(&f, &["new-live"]);
    }
}

#[test]
fn moved_session_root_claude_defers_an_unconfirmed_first_open() {
    use declared_roots::moved_session_vectors::replace_journal;

    let f = Fixture::new();
    let mut root = f.root(SESSION, true);
    f.declare(vec![root.clone()]);
    let imported = cutoff_turn("copied-only");
    fs::write(
        cutoff_path(&f),
        format!("{imported}{}", cutoff_turn("local")),
    )
    .unwrap();
    let roots = f.roots.clone();
    crate::refresher::jsonl_schedule::after_next_stat(move || {
        replace_journal(&roots, r#"{"version":1,"roots":[]}"#);
    });
    f.tick(100);
    assert_cutoff_calls(&f, &[]);
    assert_eq!(f.acks()["read_through"], json!([]));
    root["imported_through_bytes"] = json!(imported.len());
    f.declare(vec![root]);
    f.tick(200);
    assert_cutoff_calls(&f, &["local"]);
    assert_eq!(f.acks()["read_through"].as_array().unwrap().len(), 1);
}

#[test]
fn moved_session_root_claude_directory_change_keeps_request_identity() {
    let f = Fixture::new();
    let path = cutoff_path(&f);
    let imported = cutoff_turn("copied-only");
    let mut root = f.root(SESSION, false);
    root["imported_through_bytes"] = json!(imported.len());
    f.declare(vec![root]);
    fs::write(&path, format!("{imported}{}", cutoff_turn("local"))).unwrap();
    f.tick(100);
    assert_cutoff_calls(&f, &["local"]);
    let dir = path.parent().unwrap();
    fs::rename(dir, dir.with_file_name("renamed")).unwrap();
    f.tick(200);
    assert_eq!(f.state.producer_degraded_reason(SOURCE_KEY), None);
    assert_cutoff_calls(&f, &["local"]);
}

#[test]
fn moved_session_root_claude_accepts_cutoff_growth_before_replacement() {
    for held in [None, Some(0)] {
        claude_cutoff_replacement(held, false, false);
    }
}

#[test]
fn moved_session_root_claude_refreshes_cutoff_on_replacement_during_pass() {
    for truncate in [false, true] {
        claude_cutoff_replacement(Some(0), true, truncate);
    }
}

fn claude_cutoff_replacement(held: Option<u64>, during_pass: bool, truncate: bool) {
    use declared_roots::moved_session_vectors as vectors;

    let f = Fixture::new();
    let mut root = f.root(SESSION, truncate);
    if let Some(held) = held {
        root["imported_through_bytes"] = json!(held);
    }
    let path = cutoff_path(&f);
    let mut old = cutoff_turn("old-live");
    if truncate {
        // A long non-usage record makes the rewritten journal shorter than the resume point.
        old.push_str(&format!(
            "{}\n",
            json!({"type":"progress","padding":" ".repeat(8192)})
        ));
    }
    fs::write(&path, old).unwrap();
    f.declare(vec![root.clone()]);
    f.tick(100);
    assert_cutoff_calls(&f, &["old-live"]);

    let copied = cutoff_turn("copied-only");
    root["imported_through_bytes"] = json!(copied.len());
    let replacement = copied + &cutoff_turn("new-live");
    let logs = vectors::CutoffLogs::default();
    let _subscriber = crate::test_support::listen_to_logs(logs.clone());
    if during_pass {
        let roots = f.roots.clone();
        crate::refresher::jsonl_schedule::after_next_stat(move || {
            fs::write(roots, json!({"version":1,"roots":[root]}).to_string()).unwrap();
            if truncate {
                fs::write(&path, &replacement).unwrap();
            } else {
                vectors::replace_journal(&path, &replacement);
            }
        });
    } else {
        f.declare(vec![root]);
        f.tick(200);
        assert_cutoff_calls(&f, &["old-live"]);
        vectors::replace_journal(&path, &replacement);
    }
    for at in [300, 400] {
        f.tick(at);
        assert_eq!(f.state.producer_degraded_reason(SOURCE_KEY), None);
        assert_cutoff_calls(&f, &["new-live", "old-live"]);
    }
    assert!(vectors::cutoff_refusals(&f.state, SOURCE_KEY).is_empty());
    assert_eq!(logs.count(tracing::Level::INFO), 1);
    assert_eq!(logs.count(tracing::Level::WARN), 0);
}

#[test]
fn moved_session_root_claude_defers_unconfirmed_cutoff_then_warns_once() {
    use declared_roots::moved_session_vectors as vectors;

    let f = Fixture::new();
    let mut root = f.root(SESSION, true);
    let path = cutoff_path(&f);
    fs::write(&path, cutoff_turn("old-live")).unwrap();
    root["imported_through_bytes"] = json!(0);
    f.declare(vec![root.clone()]);
    f.tick(100);

    let copied = cutoff_turn("copied-only");
    vectors::replace_journal(&path, &(copied.clone() + &cutoff_turn("new-live")));
    let logs = vectors::CutoffLogs::default();
    let _subscriber = crate::test_support::listen_to_logs(logs.clone());
    for (at, degraded, warnings) in [
        (1_000, false, 0),
        (300_999, false, 0),
        (301_000, true, 1),
        (302_000, true, 1),
    ] {
        f.declare(vec![root.clone()]);
        let roots = f.roots.clone();
        crate::refresher::jsonl_schedule::after_next_stat(move || {
            fs::write(roots, r#"{"version":1,"roots":[]}"#).unwrap();
        });
        f.tick(at);
        let health = f.state.producer_degraded_reason(SOURCE_KEY);
        assert_eq!(health.is_some(), degraded, "{health:?}");
        if let Some(reason) = health {
            assert!(
                reason.contains(f.config(SESSION).to_str().unwrap()),
                "{reason}"
            );
        }
        assert_cutoff_calls(&f, &["old-live"]);
        assert_eq!(f.acks()["read_through"], json!([]));
        assert_eq!(logs.count(tracing::Level::WARN), warnings);
    }
    root["imported_through_bytes"] = json!(copied.len());
    f.declare(vec![root]);
    f.tick(303_000);
    assert_eq!(f.state.producer_degraded_reason(SOURCE_KEY), None);
    assert_cutoff_calls(&f, &["new-live", "old-live"]);
    assert_eq!(f.acks()["read_through"][0]["session"], SESSION);
    assert!(vectors::cutoff_refusals(&f.state, SOURCE_KEY).is_empty());
}

#[test]
fn moved_session_root_claude_rejects_malformed_cutoffs() {
    let f = Fixture::new();
    f.call(SESSION, "unread", true);
    for bad in [
        json!(null),
        json!(-1),
        json!(1.0),
        json!(1.5),
        json!("0"),
        json!(false),
    ] {
        let mut root = f.root(SESSION, true);
        root["imported_through_bytes"] = bad.clone();
        f.declare(vec![root]);
        f.tick(100);
        assert!(f.events().is_empty(), "{bad}");
        assert!(
            f.state
                .producer_degraded_reason(SOURCE_KEY)
                .unwrap()
                .contains("decode Claude Code session roots"),
            "{bad}"
        );
        assert!(!f.ack.exists(), "{bad}");
    }
}

impl Fixture {
    /// A response in which another model was asked for advice.
    fn advised_call(&self, request: &str) {
        self.call(SESSION, request, true);
        let path = self
            .config(SESSION)
            .join("projects/encoded-cwd/session/subagents")
            .join(format!("{request}.jsonl"));
        let mut line: Value =
            serde_json::from_str(fs::read_to_string(&path).unwrap().trim()).unwrap();
        line["message"]["usage"]["iterations"] = json!([
            {"type":"message","input_tokens":3,"output_tokens":5},
            {"type":"advisor_message","model":"claude-fable-5","input_tokens":700,
             "output_tokens":30,"cache_read_input_tokens":0,"cache_creation_input_tokens":40}
        ]);
        fs::write(path, format!("{line}\n")).unwrap();
    }

    /// Each call with the turn that Runs shows it in.
    fn turns(&self) -> Vec<(String, Option<String>)> {
        self.state
            .with_conn(|conn| {
                Ok(conn
                    .prepare(
                        "SELECT e.producer_ref,a.atom FROM usage_event e
                         JOIN execution_call_atom a USING(event_key) ORDER BY e.producer_ref",
                    )
                    .unwrap()
                    .query_map([], |row| Ok((row.get(0)?, row.get(1)?)))
                    .unwrap()
                    .collect::<rusqlite::Result<Vec<_>>>()
                    .unwrap())
            })
            .unwrap()
    }

    fn hosted_payer_store(
        &self,
    ) -> (
        rusqlite::Connection,
        super::super::thalamus_payer_source::ThalamusPayerSource,
    ) {
        use super::super::thalamus_payer_source::ThalamusPayerSource;
        use crate::test_support::thalamus_payer::open_store;

        let home = fs::canonicalize(self.temp.path()).unwrap();
        let store = open_store(&home);
        store
            .execute_batch(
                "ALTER TABLE payer_record ADD COLUMN admission_id TEXT;
                 ALTER TABLE payer_record ADD COLUMN turn_id TEXT;
                 ALTER TABLE payer_record ADD COLUMN run_id TEXT;
                 UPDATE payer_meta SET value='2' WHERE key='schema_version';",
            )
            .unwrap();
        store
            .execute(
                "INSERT INTO payer_session VALUES ('claude-code',?1,'owner',0)",
                [SESSION],
            )
            .unwrap();
        (store, ThalamusPayerSource::from_data_home(home))
    }
}

/// Nothing bills the advisor's answer apart from the response, so it waits for
/// the response's payer record. That record's cache split, counts, model, speed
/// and hold are the response's.
#[test]
fn a_call_inside_a_hosted_response_is_paid_by_whoever_paid_for_the_response() {
    use crate::test_support::thalamus_payer::insert_recorded_row;
    use std::io::Write;

    let f = Fixture::new();
    let (store, payers) = f.hosted_payer_store();
    let stop = AtomicBool::new(false);
    payers
        .drain_for_health(&f.state, PAYER_COMPLETION_MS, &stop)
        .unwrap();
    f.advised_call("req");
    f.declare(vec![f.root(SESSION, true)]);
    f.tick(PAYER_COMPLETION_MS);
    assert!(f.events().is_empty());
    assert_eq!(f.state.payer_waiting().get(SOURCE_KEY), Some(&2));
    assert_eq!(f.acks()["read_through"], json!([]));

    let mut config = f.state.desired_config();
    config.spend_limits = serde_json::from_value(json!({"overall":{"day_usd":1}})).unwrap();
    f.state.publish_desired(config, 1);
    f.state
        .reconcile_budget_in_utc_for_test(PAYER_COMPLETION_MS);
    let verdict = crate::ops::budget_verdict_for_module_with_clock(
        &f.state,
        &json!({"request_id":"hold", "kind":"model", "est_cost_nanos":1_000_000}),
        "thalamus-harness",
        || PAYER_COMPLETION_MS,
    )
    .unwrap();
    assert!(verdict["hold_id"].is_string(), "{verdict}");

    insert_recorded_row(
        &store,
        &json!({
            "attempt_id":"attempt", "harness":"claude-code", "session":SESSION,
            "request_kind":"main", "step_ref":"req", "recorded_at_ms":PAYER_COMPLETION_MS,
            "provider":"anthropic", "model":"claude-opus-5", "charge_basis":"metered_api",
            "auth_selection":"vault-login", "account_ref":"provider-account",
            "usage_json":json!({"service_tier_applied":"fast","cache_write_5m_tokens":40,"cache_write_1h_tokens":0}).to_string(),
        }),
    );
    store
        .execute(
            "UPDATE payer_record SET admission_id='hold',turn_id='turn-1'",
            [],
        )
        .unwrap();
    payers
        .drain_for_health(&f.state, PAYER_COMPLETION_MS + 1, &stop)
        .unwrap();

    let position = || {
        f.source
            .cache
            .lock()
            .unwrap()
            .resumes
            .values()
            .next()
            .unwrap()
            .files
            .state_snapshot()
    };
    let before = position();
    // Grow the file so the failed pass has a new position to discard.
    let transcript = f
        .config(SESSION)
        .join("projects/encoded-cwd/session/subagents/req.jsonl");
    writeln!(fs::OpenOptions::new()
        .append(true)
        .open(transcript)
        .unwrap())
    .unwrap();
    f.state
        .with_conn(|conn| {
            conn.execute_batch(
                "CREATE TRIGGER reject_claude_link BEFORE INSERT ON budget_event_link BEGIN
             SELECT RAISE(ABORT, 'injected Claude link failure');
         END;",
            )
            .map_err(|error| error.to_string())
        })
        .unwrap();
    let error = f
        .source
        .drain_for_health(&f.state, PAYER_COMPLETION_MS + 2, &stop)
        .unwrap_err();
    assert!(
        format!("{error:?}").contains("injected Claude link failure"),
        "{error:?}"
    );
    assert!(f.events().is_empty());
    assert_eq!(f.state.payer_waiting().get(SOURCE_KEY), Some(&2));
    assert_eq!(position(), before);
    assert_eq!(f.acks()["read_through"], json!([]));

    let links = || {
        f.state
            .with_conn(|conn| {
                Ok(conn
                    .prepare(
                        "SELECT e.producer_ref,l.request_id FROM budget_event_link l
                        JOIN usage_event e ON e.event_key=l.event_id",
                    )
                    .unwrap()
                    .query_map([], |row| {
                        Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?))
                    })
                    .unwrap()
                    .collect::<rusqlite::Result<Vec<_>>>()
                    .unwrap())
            })
            .unwrap()
    };
    assert!(links().is_empty());
    f.state
        .with_conn(|conn| {
            conn.execute_batch("DROP TRIGGER reject_claude_link")
                .map_err(|error| error.to_string())
        })
        .unwrap();
    f.fast(PAYER_COMPLETION_MS + 3);
    assert_eq!(f.state.payer_waiting().get(SOURCE_KEY), Some(&0));
    assert_eq!(links(), [("req".into(), "hold".into())]);
    assert_eq!(f.acks()["read_through"], json!([]));
    let paid = |reference: &str| {
        (
            reference.to_owned(),
            "metered_api".to_owned(),
            Some("vault-login".to_owned()),
            Some("provider-account".to_owned()),
        )
    };
    assert_eq!(f.payer_facts(), [paid("req"), paid("req:advisor:1")]);
    f.state
        .with_conn(|conn| {
            let facts: (String, i64, String, i64, Option<String>) = conn
                .query_row(
                    "SELECT e.model,
                        (SELECT count(*) FROM budget_event_stamp s WHERE s.event_id=e.event_key),
                        m.unit,m.quantity_units,
                        (SELECT mode FROM event_requested_mode r WHERE r.event_key=e.event_key)
                     FROM usage_event e JOIN measurement m USING(event_key)
                     WHERE e.producer_ref='req:advisor:1' AND m.role='cache_write'",
                    [],
                    |row| {
                        Ok((
                            row.get(0)?,
                            row.get(1)?,
                            row.get(2)?,
                            row.get(3)?,
                            row.get(4)?,
                        ))
                    },
                )
                .unwrap();
            assert_eq!(
                facts,
                ("claude-fable-5".into(), 0, "token".into(), 40, None)
            );
            Ok(())
        })
        .unwrap();

    f.tick(PAYER_COMPLETION_MS + 4);
    assert_eq!(f.events().len(), 2);
    let turn = Some("thalamus:turn-1".to_owned());
    assert_eq!(
        f.turns(),
        [("req".into(), turn.clone()), ("req:advisor:1".into(), turn)]
    );
    assert_eq!(links(), [("req".into(), "hold".into())]);
    assert_ne!(position(), before);
    assert_eq!(
        f.acks()["read_through"],
        json!([{"session":SESSION,"at_ms":PAYER_COMPLETION_MS + 4}])
    );
}

#[test]
fn a_call_inside_a_hosted_response_without_a_payer_is_recorded_with_the_response() {
    let f = Fixture::new();
    f.state.set_recent_steps_now_for_test(PAYER_COMPLETION_MS);
    f.state.rebuild_recent_steps();
    f.manage_payer_session();
    f.advised_call("req");
    f.declare(vec![f.root(SESSION, true)]);
    f.tick(PAYER_COMPLETION_MS);
    f.fast(PAYER_COMPLETION_MS + 599_999);
    assert!(f.events().is_empty());
    f.fast(PAYER_COMPLETION_MS + 600_000);
    let unpaid = |reference: &str| (reference.to_owned(), "unknown".to_owned(), None, None);
    assert_eq!(f.payer_facts(), [unpaid("req"), unpaid("req:advisor:1")]);
    let page = crate::recent_steps::assert_managed_cache_page(&f.state, "claude-code", SESSION);
    assert_eq!(page["steps"].as_array().unwrap().len(), 1);
    assert_eq!(page["steps"][0]["step_ref"], "req");
}

#[test]
fn thalamus_payer_credit_joins_waiting_claude_calls_and_their_response_parts() {
    use crate::refresher::thalamus_payer_join::PAYER_WAIT_MS;
    use crate::refresher::thalamus_payer_source::ThalamusPayerSource;
    use crate::test_support::thalamus_payer::open_store;

    let f = Fixture::new();
    let home = fs::canonicalize(f.temp.path()).unwrap();
    let store = open_store(&home);
    store
        .execute_batch(
            "ALTER TABLE payer_record ADD COLUMN admission_id TEXT;
             ALTER TABLE payer_record ADD COLUMN paid_credits INTEGER;
             ALTER TABLE payer_record ADD COLUMN provider_paid_credits INTEGER;
             UPDATE payer_meta SET value='2' WHERE key='schema_version';",
        )
        .unwrap();
    store
        .execute(
            "INSERT INTO payer_session VALUES ('claude-code',?1,'prefrontal-core verbatim',0)",
            [SESSION],
        )
        .unwrap();

    f.advised_call("paid");
    let path = f
        .config(SESSION)
        .join("projects/encoded-cwd/session/subagents/paid.jsonl");
    let mut line: Value = serde_json::from_str(fs::read_to_string(&path).unwrap().trim()).unwrap();
    line["message"]["usage"]["iterations"].as_array_mut().unwrap().extend([
        json!({"type":"advisor_message","model":"claude-sonnet-4","input_tokens":8,"output_tokens":2}),
        json!({"type":"compaction","input_tokens":12,"output_tokens":4}),
    ]);
    fs::write(path, format!("{line}\n")).unwrap();
    for step in ["included", "conflict", "equal", "invalid", "other-model"] {
        f.call(SESSION, step, true);
    }
    f.declare(vec![f.root(SESSION, true)]);
    let at = PAYER_COMPLETION_MS;
    let payer = ThalamusPayerSource::from_data_home(home);
    let read = |state: &SharedState, at| {
        payer
            .drain_for_health(state, at, &AtomicBool::new(false))
            .unwrap();
    };
    read(&f.state, at);
    f.tick(at);
    assert!(f.events().is_empty());
    assert_eq!(f.state.payer_waiting().get(SOURCE_KEY), Some(&9));
    assert_eq!(f.acks()["read_through"], json!([]));

    for (attempt, step, model, route, answer) in [
        ("paid", "paid", "claude-sonnet-4", Some(1), None),
        ("paid-invalid", "paid", "claude-opus-5", Some(0), None),
        ("included", "included", "claude-opus-5", Some(1), Some(0)),
        ("conflict-a", "conflict", "claude-opus-5", Some(1), None),
        ("conflict-b", "conflict", "claude-opus-5", None, Some(1)),
        ("equal-a", "equal", "claude-opus-5", Some(1), None),
        ("equal-b", "equal", "other-payer-model", Some(1), None),
        ("invalid", "invalid", "claude-opus-5", Some(2), None),
        ("other-model", "other-model", "claude-sonnet-4", None, None),
    ] {
        store
            .execute(
                "INSERT INTO payer_record(attempt_id,harness,session,request_kind,step_ref,recorded_at_ms,
                    provider,model,charge_basis,auth_selection,account_ref,admission_id,
                    paid_credits,provider_paid_credits)
                 VALUES (?1,'claude-code',?2,'main',?3,?4,'anthropic',?5,'subscription_included',
                    'oauth:anthropic:personal','provider-account','same-hold',?6,?7)",
                rusqlite::params![attempt, SESSION, step, at, model, route, answer],
            )
            .unwrap();
    }
    read(&f.state, at + 1);
    f.fast(at + 1);
    assert_eq!(f.events().len(), 8);
    assert_eq!(f.state.payer_waiting().get(SOURCE_KEY), Some(&1));
    assert!(f.events().iter().all(|(step, ..)| step != "invalid"));
    read(&f.state, at + PAYER_WAIT_MS);
    f.tick(at + PAYER_WAIT_MS);
    assert_eq!(f.state.payer_waiting().get(SOURCE_KEY), Some(&0));

    let facts = |state: &SharedState| -> Vec<Value> {
        state.with_conn(|conn| {
            let mut query = conn.prepare(
                "SELECT json_array(e.producer_ref,e.charge_basis,e.model,c.paid_credits,
                                  c.provider_paid_credits,e.auth_selection,e.account_ref,s.budget_request_id)
                 FROM usage_event e LEFT JOIN plan_credit c USING(event_key)
                 LEFT JOIN budget_event_stamp s ON s.event_id=e.event_key ORDER BY e.producer_ref",
            ).unwrap();
            let rows = query.query_map([], |r| r.get::<_, String>(0)).unwrap();
            Ok(rows.map(|r| serde_json::from_str(&r.unwrap()).unwrap()).collect())
        }).unwrap()
    };
    let included = |step, model, route, answer| {
        json!([
            step,
            "subscription_included",
            model,
            route,
            answer,
            "oauth:anthropic:personal",
            "provider-account",
            "same-hold"
        ])
    };
    let paid = |step, model, hold| {
        json!([
            step,
            "metered_api",
            model,
            1,
            null,
            "oauth:anthropic:personal",
            "provider-account",
            hold
        ])
    };
    let unknown = |step| {
        json!([
            step,
            "unknown",
            "claude-opus-5",
            null,
            null,
            null,
            null,
            null
        ])
    };
    assert_eq!(
        facts(&f.state),
        [
            unknown("conflict"),
            paid("equal", "claude-opus-5", Some("same-hold")),
            included("included", "claude-opus-5", Some(1), Some(0)),
            unknown("invalid"),
            included("other-model", "claude-sonnet-4", None, None),
            paid("paid", "claude-sonnet-4", Some("same-hold")),
            paid("paid:advisor:1", "claude-fable-5", None),
            paid("paid:advisor:2", "claude-sonnet-4", None),
            paid("paid:compaction:1", "claude-opus-5", None),
        ]
    );
    f.state
        .with_conn(|conn| {
            let count = |sql| conn.query_row(sql, [], |r| r.get::<_, i64>(0)).unwrap();
            assert_eq!(count("SELECT COUNT(*) FROM thalamus_payer_record"), 7);
            assert_eq!(count("SELECT COUNT(*) FROM set_aside_record"), 4);
            assert_eq!(count("SELECT COUNT(*) FROM rejected_delivery"), 0);
            Ok(())
        })
        .unwrap();

    let raw = test_state();
    read(&raw, at + 1);
    ClaudeCodeSource::at(f.config(SESSION).join("projects"))
        .drain(&raw, at + 1, &AtomicBool::new(false))
        .unwrap();
    let raw_facts = facts(&raw);
    let paid = raw_facts.iter().find(|row| row[0] == "paid").unwrap();
    assert_eq!(paid, &unknown("paid"));
    assert!(raw_facts
        .iter()
        .all(|row| row[3].is_null() && row[4].is_null()));
}

/// Runs finds a call through the payer attempts that name it, and they name only
/// the response. Their link to the turn can arrive before the transcript is read
/// or long after.
#[test]
fn a_call_inside_a_hosted_response_is_in_the_responses_run() {
    use crate::test_support::thalamus_payer::insert_recorded_row;

    for link_first in [true, false] {
        let f = Fixture::new();
        f.advised_call("req");
        f.call(SESSION, "req_other", true);
        f.declare(vec![f.root(SESSION, true)]);
        let (store, payers) = f.hosted_payer_store();
        insert_recorded_row(
            &store,
            &json!({"attempt_id":"attempt","harness":"claude-code","session":SESSION,
                "request_kind":"main","step_ref":"req","recorded_at_ms":PAYER_COMPLETION_MS,
                "provider":"anthropic","model":"claude-opus-5","auth_selection":"login",
                "usage_json":null}),
        );
        store
            .execute("UPDATE payer_record SET turn_id='turn-1'", [])
            .unwrap();
        let read_payers = || {
            payers
                .drain_for_health(&f.state, PAYER_COMPLETION_MS, &AtomicBool::new(false))
                .unwrap()
        };
        if link_first {
            read_payers();
        }
        f.tick(PAYER_COMPLETION_MS + 600_000);
        if !link_first {
            let turns = f.turns();
            assert_eq!(turns.len(), 3);
            assert!(turns.iter().all(|(_, turn)| turn.is_none()), "{turns:?}");
            read_payers();
        }
        let turn = Some("thalamus:turn-1".to_owned());
        assert_eq!(
            f.turns(),
            [
                ("req".to_owned(), turn.clone()),
                ("req:advisor:1".to_owned(), turn),
                ("req_other".to_owned(), None),
            ],
            "link first: {link_first}"
        );
    }
}
