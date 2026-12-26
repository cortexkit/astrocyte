struct TimelineFusiform {
    store: std::path::PathBuf,
    version: std::sync::atomic::AtomicI64,
    requests: std::sync::Mutex<Vec<(String, String)>>,
    /// How long each history read takes, standing in for a slow fusiform.
    delay: Duration,
    /// The deadline each history read was given.
    timeouts: std::sync::Mutex<Vec<Duration>>,
    /// Models whose history read fails, standing in for the catalog timing out.
    failing: Vec<String>,
    /// How many more requests are answered before the catalog is gone, as after
    /// it stopped or the connection to it closed. `None` keeps answering.
    answers_left: std::sync::Mutex<Option<usize>>,
    /// How often the catalog was asked for its status.
    statuses: AtomicUsize,
}

impl TimelineFusiform {
    fn answer(&self) -> Result<(), CatalogCallError> {
        match &mut *self.answers_left.lock().unwrap() {
            Some(0) => Err(CatalogCallError {
                code: "unavailable".into(),
                message: "fusiform exchange: daemon connection unavailable".into(),
            }),
            Some(left) => {
                *left -= 1;
                Ok(())
            }
            None => Ok(()),
        }
    }

    fn outside_write_transaction(&self) {
        let conn = rusqlite::Connection::open(&self.store).unwrap();
        conn.busy_timeout(Duration::ZERO).unwrap();
        conn.execute_batch("BEGIN IMMEDIATE; ROLLBACK;")
            .expect("catalog I/O must not hold the store writer");
    }
}

impl CatalogConnection for TimelineFusiform {
    fn catalog_status(
        &self,
        _: fusiform_protocol::StatusRequest,
    ) -> Result<fusiform_protocol::StatusResponse, CatalogCallError> {
        self.outside_write_transaction();
        self.statuses.fetch_add(1, Ordering::SeqCst);
        self.answer()?;
        Ok(serde_json::from_value(
            json!({"source":"synthetic","catalog_version":self.version.load(Ordering::SeqCst),
            "model_count":3,"era_count":3,"recent_polls":[],"history_begins_at_ms":1}),
        )
        .unwrap())
    }

    fn catalog_get(
        &self,
        request: CatalogGetRequest,
    ) -> Result<CatalogGetResponse, CatalogCallError> {
        self.outside_write_transaction();
        self.answer()?;
        assert!(
            request.at_ms.is_none(),
            "identity reads are current, not dated rate snapshots"
        );
        let provider = request.provider_id.unwrap();
        let model = request.model_id.unwrap();
        let reference = if provider == "openai" && model == "m" {
            let target = if self.version.load(Ordering::SeqCst) < 3 {
                "target-a"
            } else {
                "target-b"
            };
            json!([{"model":"openai/m","target_provider_id":"openai","target_model_id":target,"source_ref":"synthetic"}])
        } else {
            json!([])
        };
        Ok(serde_json::from_value(
            json!({"source":"synthetic","resolved_at_ms":NOW,"catalog_version":1,
            "models":{},"withheld":[],"uncertain":[],"fact_overrides":[],"aliased":reference}),
        )
        .unwrap())
    }

    fn catalog_history(
        &self,
        request: fusiform_protocol::HistoryRequest,
        timeout: Duration,
    ) -> Result<fusiform_protocol::HistoryResponse, CatalogCallError> {
        self.outside_write_transaction();
        self.answer()?;
        assert!(timeout <= RATE_FETCH_MODEL_BUDGET && !timeout.is_zero());
        self.timeouts.lock().unwrap().push(timeout);
        std::thread::sleep(self.delay);
        assert_eq!(request.served, Some(true));
        assert_eq!(request.fact_prefix.as_deref(), Some("rate."));
        self.requests
            .lock()
            .unwrap()
            .push((request.provider_id.clone(), request.model_id.clone()));
        if self.failing.contains(&request.model_id) {
            return Err(CatalogCallError {
                code: "unavailable".into(),
                message: "fusiform exchange: response timeout".into(),
            });
        }
        let units = self.version.load(Ordering::SeqCst) * 1_000_000_000;
        let segments = if request.model_id.starts_with("target-") {
            json!({"rate.input":[{"from_ms":1,"until_ms":null,"state":"value","value":{"state":"priced","currency":"USD","units":units,"exponent":9,"unit_provenance":{"kind":"stated"}}}]})
        } else {
            json!({})
        };
        Ok(serde_json::from_value(json!({"source":"synthetic","provider_id":request.provider_id,"model_id":request.model_id,
            "fact_prefix":"rate.","served_by_key":segments,"eras":[]})).unwrap())
    }
}

#[test]
fn rate_era_refresher_rereads_alias_and_twin_timelines_on_catalog_advance() {
    let directory = tempfile::tempdir().unwrap();
    let state = Arc::new(state::leased_test_state(&directory));
    publish_desired(&state);
    seed_usage(&state);
    state.ordered_write(|tx| {
        tx.execute("INSERT INTO usage_event(event_id,producer,producer_ref,recorded_at_ms,provider,model,charge_basis) VALUES('twin','opencode','twin',0,'openai-codex','m','unknown')",[]).map_err(|error|error.to_string())?;
        Ok(((),true))
    }).unwrap();
    let peer = Arc::new(TimelineFusiform {
        store: directory.path().join("ledger.db"),
        version: std::sync::atomic::AtomicI64::new(1),
        requests: Default::default(),
        delay: Duration::ZERO,
        timeouts: Default::default(),
        failing: Vec::new(),
        answers_left: Default::default(),
        statuses: Default::default(),
    });
    state
        .install_catalog(Some(CatalogClient::connect(peer.clone()).unwrap()))
        .unwrap();
    let expired = state.catalog_client().unwrap().with_budget(Duration::ZERO);
    assert!(expired.history("openai", "m").is_err());
    assert!(
        peer.requests.lock().unwrap().is_empty(),
        "an expired budget sends no request"
    );
    let resolved = || {
        state
            .with_read_op(|conn| {
                astrocyte_core::rate_era::resolve(conn, "openai", "m", NOW)
                    .map_err(|error| (error.code().into(), error.message()))
            })
            .unwrap()
    };
    assert!(resolved().is_none());
    let mut stage = MultiplierStage::new(None);
    let mut refresh = |new_target| {
        const MAX_BETWEEN_TICK_PASSES: usize = 1;
        stage.rates_pending = rate_era_tick(&state, &mut stage.rate_backoff).unwrap();
        if new_target {
            assert!(stage.rates_behind(), "a new target needs a between-tick pass");
        }
        for _ in 0..MAX_BETWEEN_TICK_PASSES {
            stage.fill_rates(&state);
        }
        assert!(
            !stage.rates_behind(),
            "alias and twin timelines must resolve within {MAX_BETWEEN_TICK_PASSES} between-tick pass"
        );
    };
    refresh(true);
    let first = resolved().unwrap();
    assert!(
        matches!(&first,multiplier::ModelResolution::Rates(rates) if rates.base["input"]==multiplier::RateState::Priced {units_per_million:1_000_000_000})
    );
    let count = peer.requests.lock().unwrap().len();
    refresh(false);
    assert_eq!(
        peer.requests.lock().unwrap().len(),
        count,
        "unchanged catalogs fetch no timelines"
    );
    peer.version.store(2, Ordering::SeqCst);
    refresh(false);
    let second = resolved().unwrap();
    assert!(
        matches!(&second,multiplier::ModelResolution::Rates(rates) if rates.base["input"]==multiplier::RateState::Priced {units_per_million:2_000_000_000})
    );
    peer.version.store(3, Ordering::SeqCst);
    refresh(true);
    let third = resolved().unwrap();
    assert!(
        matches!(&third,multiplier::ModelResolution::Rates(rates) if rates.reference_model.as_ref().unwrap().model_id=="target-b")
    );
    let requests = peer.requests.lock().unwrap();
    // A sign-in's name follows the vendor's model without a question of its own.
    assert!(requests
        .iter()
        .all(|(provider, _)| provider != "openai-codex"));
    assert!(requests.contains(&("openai".into(), "target-a".into())));
    assert!(requests.contains(&("openai".into(), "target-b".into())));
}

/// A new rates version makes hundreds of commits. None of them changes what is
/// served from memory, so none refreshes it.
#[test]
fn a_rate_write_refreshes_nothing_that_is_served_from_memory() {
    let directory = tempfile::tempdir().unwrap();
    let state = Arc::new(state::leased_test_state(&directory));
    publish_desired(&state);
    seed_usage(&state);
    let peer = Arc::new(TimelineFusiform {
        store: directory.path().join("ledger.db"),
        version: std::sync::atomic::AtomicI64::new(1),
        requests: Default::default(),
        delay: Duration::ZERO,
        timeouts: Default::default(),
        failing: vec!["target-a".into()],
        answers_left: Default::default(),
        statuses: Default::default(),
    });
    state
        .install_catalog(Some(CatalogClient::connect(peer.clone()).unwrap()))
        .unwrap();
    // From now on a refresh fails and is reported: on the writer's connection,
    // the name of the table with the sources' freshness stands for this view.
    state
        .with_conn(|conn| {
            conn.execute_batch("CREATE TEMP VIEW source_runtime AS SELECT 1 AS unrelated")
                .map_err(|error| error.to_string())
        })
        .unwrap();
    let refreshed = || {
        let health = state.public_projection().health(0);
        health
            .degraded_reason
            .is_some_and(|reason| reason.contains("projection stale"))
    };
    // One timeline is published, and the read of the other one fails.
    let mut stage = MultiplierStage::new(None);
    stage.rates_pending = rate_era_tick(&state, &mut stage.rate_backoff).unwrap();
    stage.fill_rates(&state);
    let requests = peer.requests.lock().unwrap().clone();
    assert!(requests.contains(&("openai".into(), "m".into())));
    assert!(requests.contains(&("openai".into(), "target-a".into())));
    assert!(!refreshed(), "a rate write refreshed the served state");
    state.ordered_write(|_| Ok(((), true))).unwrap();
    assert!(refreshed(), "the view must make a refresh fail");
}

#[test]
fn each_model_read_gets_its_own_deadline_and_reads_continue_between_ticks() {
    let directory = tempfile::tempdir().unwrap();
    let state = Arc::new(state::leased_test_state(&directory));
    publish_desired(&state);
    state
        .ordered_write(|tx| {
            for i in 0..8 {
                let id = format!("slow-{i}");
                tx.execute(
                    "INSERT INTO usage_event(event_id,producer,producer_ref,recorded_at_ms,provider,model,charge_basis) VALUES(?1,'opencode',?1,0,'openai',?1,'unknown')",
                    [&id],
                )
                .map_err(|error| error.to_string())?;
            }
            Ok(((), true))
        })
        .unwrap();
    // Each read takes 400 ms, so one pass reads only some of the models.
    let peer = Arc::new(TimelineFusiform {
        store: directory.path().join("ledger.db"),
        version: std::sync::atomic::AtomicI64::new(1),
        requests: Default::default(),
        delay: Duration::from_millis(400),
        timeouts: Default::default(),
        failing: Vec::new(),
        answers_left: Default::default(),
        statuses: Default::default(),
    });
    state
        .install_catalog(Some(CatalogClient::connect(peer.clone()).unwrap()))
        .unwrap();
    let mut backoff = RateBackoff::default();
    let version = rate_era_tick(&state, &mut backoff)
        .unwrap()
        .expect("a full tick's pass cannot read every slow model");
    let mut stage = MultiplierStage::new(None);
    stage.rates_pending = Some(version);
    let mut passes = 0;
    while stage.rates_behind() {
        stage.fill_rates(&state);
        passes += 1;
        assert!(passes < 10, "between-tick passes must finish the reads");
    }
    let unread = state
        .with_read_op(|conn| {
            astrocyte_core::rate_era::pending(conn, 256)
                .map_err(|error| (error.code().into(), error.message()))
        })
        .unwrap();
    assert!(unread.is_empty(), "every model is read: {unread:?}");
    // A model's read must not inherit what an earlier model left of the pass
    // deadline; that is what made reads time out on this side.
    let timeouts = peer.timeouts.lock().unwrap();
    assert!(timeouts.len() >= 8);
    assert!(
        timeouts
            .iter()
            .all(|timeout| *timeout > RATE_FETCH_MODEL_BUDGET - Duration::from_secs(1)),
        "every read gets close to its own full deadline: {timeouts:?}"
    );
}

#[test]
fn a_model_fusiform_cannot_serve_waits_before_it_is_tried_again() {
    let directory = tempfile::tempdir().unwrap();
    let state = Arc::new(state::leased_test_state(&directory));
    publish_desired(&state);
    state
        .ordered_write(|tx| {
            for id in ["slow", "fine"] {
                tx.execute(
                    "INSERT INTO usage_event(event_id,producer,producer_ref,recorded_at_ms,provider,model,charge_basis) VALUES(?1,'opencode',?1,0,'openai',?1,'unknown')",
                    [id],
                )
                .map_err(|error| error.to_string())?;
            }
            Ok(((), true))
        })
        .unwrap();
    let peer = Arc::new(TimelineFusiform {
        store: directory.path().join("ledger.db"),
        version: std::sync::atomic::AtomicI64::new(1),
        requests: Default::default(),
        delay: Duration::ZERO,
        timeouts: Default::default(),
        failing: vec!["slow".into()],
        answers_left: Default::default(),
        statuses: Default::default(),
    });
    state
        .install_catalog(Some(CatalogClient::connect(peer.clone()).unwrap()))
        .unwrap();
    let mut stage = MultiplierStage::new(None);
    stage.tick(&state, false, NOW);
    let tries = |model: &str| {
        peer.requests
            .lock()
            .unwrap()
            .iter()
            .filter(|(_, requested)| requested == model)
            .count()
    };
    assert_eq!(tries("slow"), 1, "the failing model is tried once");
    assert_eq!(tries("fine"), 1);
    // Only the failing model is left, and it is waiting: no between-tick
    // passes, and the next full tick within the wait does not ask again.
    assert!(!stage.rates_behind());
    stage.tick(&state, false, NOW + 30_000);
    assert_eq!(tries("slow"), 1, "a failed model waits before its next try");
    // Once the wait has passed, the next full tick tries it again.
    let model = ("openai".to_string(), "slow".to_string());
    stage.rate_backoff.waits.get_mut(&model).unwrap().0 = std::time::Instant::now();
    stage.tick(&state, false, NOW + 60_000);
    assert_eq!(tries("slow"), 2);
    assert_eq!(
        stage.rate_backoff.waits[&model].1,
        RateBackoff::FIRST * 2,
        "a second failure doubles the wait"
    );
    // A new catalog version clears the wait: the change may be the cure.
    peer.version.store(2, Ordering::SeqCst);
    stage.tick(&state, false, NOW + 90_000);
    assert_eq!(tries("slow"), 3, "a catalog change retries a waiting model");
}

/// The catalog can go away in the middle of a pass, as when the service stops
/// this module or restarts the catalog. No model is at fault then.
#[test]
fn a_catalog_that_goes_away_ends_the_pass_without_blaming_the_models() {
    let directory = tempfile::tempdir().unwrap();
    let state = Arc::new(state::leased_test_state(&directory));
    publish_desired(&state);
    state
        .ordered_write(|tx| {
            for i in 0..20 {
                let id = format!("model-{i:02}");
                tx.execute(
                    "INSERT INTO usage_event(event_id,producer,producer_ref,recorded_at_ms,provider,model,charge_basis) VALUES(?1,'opencode',?1,0,'openai',?1,'unknown')",
                    [&id],
                )
                .map_err(|error| error.to_string())?;
            }
            Ok(((), true))
        })
        .unwrap();
    let peer = Arc::new(TimelineFusiform {
        store: directory.path().join("ledger.db"),
        version: std::sync::atomic::AtomicI64::new(1),
        requests: Default::default(),
        // One pass reads about four models, so the second pass finds unread ones.
        delay: Duration::from_millis(400),
        timeouts: Default::default(),
        failing: Vec::new(),
        answers_left: Default::default(),
        statuses: Default::default(),
    });
    state
        .install_catalog(Some(CatalogClient::connect(peer.clone()).unwrap()))
        .unwrap();
    let mut stage = MultiplierStage::new(None);
    stage.rates_pending = rate_era_tick(&state, &mut stage.rate_backoff).unwrap();
    assert!(stage.rates_behind());

    let wakes = state.event_wakes();
    let catalog = crate::event_wakes::Source::Catalog;
    wakes.attached(&[catalog], true);
    wakes.begin(catalog, true, NOW).unwrap().finish(true);
    assert!(
        wakes.begin(catalog, true, NOW + 30_000).is_none(),
        "a full tick doesn't read again while events arrive and nothing failed"
    );

    // The first model's identity is still answered, its history no longer is.
    let read = peer.requests.lock().unwrap().len();
    *peer.answers_left.lock().unwrap() = Some(1);
    stage.fill_rates(&state);
    assert_eq!(*peer.answers_left.lock().unwrap(), Some(0));
    assert_eq!(peer.requests.lock().unwrap().len(), read);
    assert!(stage.rate_backoff.waits.is_empty(), "no model has to wait");
    let blamed: i64 = state
        .with_read_op(|conn| {
            conn.query_row(
                "SELECT COUNT(*) FROM rate_model WHERE last_attempt>0 AND catalog_version IS NULL",
                [],
                |row| row.get(0),
            )
            .map_err(|error| ("sqlite".into(), error.to_string()))
        })
        .unwrap();
    assert_eq!(blamed, 0);

    // When the catalog is back, the next full tick takes the reading up again.
    assert!(!stage.rates_behind(), "no between-tick passes until then");
    let ticket = wakes.begin(catalog, true, NOW + 60_000);
    assert!(ticket.is_some(), "the next full tick reads after a failure");
    ticket.unwrap().finish(true);
    *peer.answers_left.lock().unwrap() = None;
    stage.rates_pending = rate_era_tick(&state, &mut stage.rate_backoff).unwrap();
    assert!(peer.requests.lock().unwrap().len() > read);
}

/// Two full pages of calls to one model, and one call to another after them.
/// Returns the state, its catalog and the newest call's key.
fn long_import(directory: &tempfile::TempDir) -> (Arc<SharedState>, Arc<TimelineFusiform>, i64) {
    let state = Arc::new(state::leased_test_state(directory));
    publish_desired(&state);
    let newest = state
        .ordered_write(|tx| {
            tx.execute(
                "WITH RECURSIVE calls(i) AS (VALUES(1) UNION ALL SELECT i+1 FROM calls WHERE i<=?1)
                 INSERT INTO usage_event(event_id,producer,producer_ref,recorded_at_ms,provider,model,charge_basis)
                 SELECT 'call-'||i,'opencode','call-'||i,0,'openai',
                        CASE WHEN i>?1 THEN 'late' ELSE 'known' END,'unknown' FROM calls",
                [2 * DISCOVERY_PAGE],
            )
            .map_err(|error| error.to_string())?;
            Ok((tx.last_insert_rowid(), true))
        })
        .unwrap();
    let peer = Arc::new(TimelineFusiform {
        store: directory.path().join("ledger.db"),
        version: std::sync::atomic::AtomicI64::new(1),
        requests: Default::default(),
        delay: Duration::ZERO,
        timeouts: Default::default(),
        failing: Vec::new(),
        answers_left: Default::default(),
        statuses: Default::default(),
    });
    state
        .install_catalog(Some(CatalogClient::connect(peer.clone()).unwrap()))
        .unwrap();
    (state, peer, newest)
}

/// The newest call whose model is known to the rate cache.
fn discovered_through(state: &SharedState) -> i64 {
    state
        .with_conn(|conn| {
            conn.query_row(
                "SELECT after_event_key FROM rate_cache_state WHERE id=1",
                [],
                |row| row.get(0),
            )
            .map_err(|error| error.to_string())
        })
        .unwrap()
}

#[test]
fn the_models_of_a_long_import_are_found_between_ticks_without_a_status_read() {
    let directory = tempfile::tempdir().unwrap();
    let (state, peer, newest) = long_import(&directory);
    let mut stage = MultiplierStage::new(None);
    stage.rates_pending = rate_era_tick(&state, &mut stage.rate_backoff).unwrap();
    let requested = |model: &str| ("openai".to_string(), model.to_string());
    assert_eq!(*peer.requests.lock().unwrap(), [requested("known")]);
    assert!(
        stage.rates_behind(),
        "a full page of calls must keep the discovery going"
    );
    let statuses = peer.statuses.load(Ordering::SeqCst);

    stage.fill_rates(&state);
    assert!(discovered_through(&state) < newest);
    assert!(stage.rates_behind());
    stage.fill_rates(&state);
    assert_eq!(discovered_through(&state), newest);
    assert!(!stage.rates_behind(), "the last page was not full");
    assert_eq!(
        *peer.requests.lock().unwrap(),
        [requested("known"), requested("late")]
    );
    assert_eq!(peer.statuses.load(Ordering::SeqCst), statuses);
}

#[test]
fn a_failed_discovery_page_is_read_again_from_the_same_call_on_the_next_full_tick() {
    let directory = tempfile::tempdir().unwrap();
    let (state, peer, newest) = long_import(&directory);
    let mut stage = MultiplierStage::new(None);
    stage.rates_pending = rate_era_tick(&state, &mut stage.rate_backoff).unwrap();
    let wakes = state.event_wakes();
    let catalog = crate::event_wakes::Source::Catalog;
    wakes.attached(&[catalog], true);
    wakes.begin(catalog, true, NOW).unwrap().finish(true);
    let statuses = peer.statuses.load(Ordering::SeqCst);
    let through = discovered_through(&state);

    let execute = |sql: &str| {
        state
            .with_conn(|conn| conn.execute_batch(sql).map_err(|error| error.to_string()))
            .unwrap();
    };
    execute(
        "CREATE TRIGGER refuse_page BEFORE UPDATE OF after_event_key ON rate_cache_state
         BEGIN SELECT RAISE(ABORT,'fixture failure'); END",
    );
    stage.fill_rates(&state);
    assert_eq!(discovered_through(&state), through);
    assert!(!stage.rates_behind(), "no between-tick passes until then");
    assert!(
        wakes.begin(catalog, true, NOW + 30_000).is_none(),
        "the catalog did not fail, so it is not asked again"
    );

    execute("DROP TRIGGER refuse_page");
    stage.tick_days(&state, false, NOW, &AtomicBool::new(false));
    assert!(stage.rates_behind());
    stage.fill_rates(&state);
    assert_eq!(discovered_through(&state), newest);
    assert_eq!(peer.requests.lock().unwrap().last().unwrap().1, "late");
    assert_eq!(peer.statuses.load(Ordering::SeqCst), statuses);
}

/// Serves one base model with a `fast` rate and no row for any other name.
/// The catalog version never moves.
struct ModeFusiform(std::sync::Mutex<Vec<String>>);

impl CatalogConnection for ModeFusiform {
    fn catalog_status(
        &self,
        _: fusiform_protocol::StatusRequest,
    ) -> Result<fusiform_protocol::StatusResponse, CatalogCallError> {
        Ok(serde_json::from_value(
            json!({"source":"synthetic","catalog_version":7,"model_count":1,
            "era_count":1,"recent_polls":[],"history_begins_at_ms":1}),
        )
        .unwrap())
    }

    fn catalog_get(
        &self,
        request: CatalogGetRequest,
    ) -> Result<CatalogGetResponse, CatalogCallError> {
        let model = request.model_id.unwrap();
        if model != "m" {
            return Err(CatalogCallError {
                code: "no_coverage".into(),
                message: "no such model".into(),
            });
        }
        Ok(serde_json::from_value(json!({"source":"synthetic","resolved_at_ms":NOW,
            "catalog_version":7,"withheld":[],"uncertain":[],"fact_overrides":[],"aliased":[],
            "models":{"openai/m":{"rate.input":{"state":"priced","currency":"USD",
                "units":2_000_000_000_i64,"exponent":9,"unit_provenance":{"kind":"stated"}}}}}))
        .unwrap())
    }

    fn catalog_history(
        &self,
        request: fusiform_protocol::HistoryRequest,
        _: Duration,
    ) -> Result<fusiform_protocol::HistoryResponse, CatalogCallError> {
        self.0.lock().unwrap().push(request.model_id.clone());
        let era = |units: i64| {
            json!([{"from_ms":1,"until_ms":null,"state":"value","value":{"state":"priced",
                "currency":"USD","units":units,"exponent":9,"unit_provenance":{"kind":"stated"}}}])
        };
        let segments = if request.model_id == "m" {
            json!({"rate.input":era(2_000_000_000),"rate.input.mode.fast":era(5_000_000_000)})
        } else {
            json!({"rate.reasoning":[{"from_ms":1,"until_ms":null,"state":"refused","reason":"no_coverage"}]})
        };
        Ok(serde_json::from_value(json!({"source":"synthetic","provider_id":request.provider_id,
            "model_id":request.model_id,"fact_prefix":"rate.","served_by_key":segments,"eras":[]}))
        .unwrap())
    }
}

/// An earlier release stored `m-fast` as read and without a price. The next
/// change of any price in the catalog makes every known name read again.
#[test]
fn a_mode_name_an_earlier_release_left_unpriced_gets_its_price_at_the_next_rates_version() {
    let directory = tempfile::tempdir().unwrap();
    let state = Arc::new(state::leased_test_state(&directory));
    publish_desired(&state);
    state
        .ordered_write(|tx| {
            tx.execute_batch(
                r#"INSERT INTO usage_event(event_id,producer,producer_ref,recorded_at_ms,provider,model,charge_basis)
                    VALUES('call','opencode','call',0,'openai','m-fast','unknown');
                INSERT INTO rate_model(provider,model,catalog_version) VALUES('openai','m-fast',6);
                INSERT INTO rate_era(provider,model,fact_key,from_ms,until_ms,segment)
                    VALUES('openai','m-fast','rate.reasoning',1,NULL,
                        '{"from_ms":1,"until_ms":null,"state":"refused","reason":"no_coverage"}');
                UPDATE rate_cache_state SET catalog_version=6,
                    after_event_key=(SELECT max(event_key) FROM usage_event) WHERE id=1;"#,
            )
            .map_err(|error| error.to_string())?;
            Ok(((), true))
        })
        .unwrap();
    let peer = Arc::new(ModeFusiform(Default::default()));
    state
        .install_catalog(Some(CatalogClient::connect(peer.clone()).unwrap()))
        .unwrap();
    let mut stage = MultiplierStage::new(None);
    stage.rates_pending = rate_era_tick(&state, &mut stage.rate_backoff).unwrap();
    for _ in 0..3 {
        stage.fill_rates(&state);
    }
    assert!(!stage.rates_behind());
    let call = astrocyte_core::valuation::EventTokens {
        producer: "opencode".into(),
        provider: "openai".into(),
        occurred_at_ms: None,
        model: Some("m-fast".into()),
        mode: None,
        one_request: false,
        roles: vec![(
            "input".into(),
            "token".into(),
            "fixture".into(),
            Some(1_000_000),
            Some(0),
        )],
    };
    let resolution = state
        .with_read_op(|conn| {
            astrocyte_core::rate_era::resolve(conn, "openai", "m-fast", NOW)
                .map_err(|error| (error.code().into(), error.message()))
        })
        .unwrap();
    let value = astrocyte_core::valuation::list_value_event(resolution.as_ref(), &call).unwrap();
    assert_eq!(value.numerator, 5_000_000_000 * 1_000_000);
    assert_eq!(value.unvalued.measurements, 0);
    // Not again on every tick.
    let reads = peer.0.lock().unwrap().len();
    rate_era_tick(&state, &mut stage.rate_backoff).unwrap();
    assert_eq!(peer.0.lock().unwrap().len(), reads);
}
