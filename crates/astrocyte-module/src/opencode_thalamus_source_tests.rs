// Tests for shared stores and for calls waiting on payer records use the
// fixtures in opencode_thalamus_source.

impl Fixture {
    fn worker_path(&self) -> PathBuf {
        self.folder
            .parent()
            .unwrap()
            .join("opencode2-worker-server/data/opencode")
    }

    fn worker_entry(&self, sessions: Vec<Value>) -> Value {
        json!({"path": self.worker_path(), "kind": "shared", "sessions": sessions})
    }
}

#[test]
fn both_shared_stores_record_listed_owners_and_keep_separate_progress() {
    let mut f = Fixture::new();
    let shared = f.shared_path();
    let worker = f.worker_path();
    f.shared_call("shared", "shared-front", true, CREATED);
    f.shared_call("shared", "shared-open", false, T0 - 2);
    f.shared_call("shared", "shared-later", true, T0 - 1);
    Fixture::shared_call_at(&worker, "worker", "worker-open", false, T0 - 4);
    Fixture::shared_call_at(&worker, "worker", "worker-first", true, T0);
    Fixture::shared_call_at(&worker, "worker", "worker-last", true, T0 + 1);
    let shared_entry = f.shared_entry(vec![Fixture::shared_session("shared", false)]);
    let mut worker_session = Fixture::shared_session("worker", false);
    worker_session["owner_principal"] = json!("magic-context");
    f.declare(vec![
        shared_entry.clone(),
        f.worker_entry(vec![worker_session]),
    ]);

    f.tick(T0);
    assert_eq!(
        f.events(),
        [
            ("shared-front".into(), "opencode".into(), Some(OWNER.into())),
            ("shared-later".into(), "opencode".into(), Some(OWNER.into())),
            (
                "worker-first".into(),
                "opencode".into(),
                Some("magic-context".into())
            ),
            (
                "worker-last".into(),
                "opencode".into(),
                Some("magic-context".into())
            ),
        ]
    );
    let shared_progress = Some((3, "shared-open".into()));
    assert_eq!(f.v2_progress(&shared), shared_progress);
    assert_eq!(f.v2_progress(&worker), Some((3, "worker-open".into())));

    // The worker's open call has been quiet long enough first. After a restart
    // it is only known from the position of its own store.
    let worker_quiet = T0 - 4 + QUIET_WINDOW;
    f.restart();
    f.tick(worker_quiet);
    assert_eq!(
        f.refs(),
        [
            "shared-front",
            "shared-later",
            "worker-first",
            "worker-last",
            "worker-open"
        ]
    );
    assert_eq!(f.v2_progress(&shared), shared_progress);
    assert_eq!(f.v2_progress(&worker), Some((3, String::new())));

    f.declare(vec![shared_entry]);
    f.tick(worker_quiet + 1);
    assert_eq!(f.v2_progress(&shared), shared_progress);
    assert_eq!(f.v2_progress(&worker), None);
    assert_eq!(f.degraded(), None);
}

#[test]
fn shared_session_owner_state_and_copy_cutoff_stay_in_the_declaring_store() {
    let f = Fixture::new();
    let worker = f.worker_path();
    let session = "ses_same";
    // Deliberately reuse a native id to check that reading is scoped to the store.
    f.shared_call(session, "shared-complete", true, T0);
    f.shared_call(session, "shared-open", false, T0);
    Fixture::shared_call_at(&worker, session, "worker-copied", false, T0);
    Fixture::shared_call_at(&worker, session, "worker-done", false, T0);
    let mut worker_session = Fixture::shared_session(session, true);
    worker_session["imported_through_seq"] = json!(1);
    f.declare(vec![
        f.shared_entry(vec![]),
        f.worker_entry(vec![worker_session]),
    ]);

    f.tick(T0);
    assert_eq!(
        f.events(),
        [
            ("shared-complete".into(), "opencode".into(), None),
            ("worker-done".into(), "opencode".into(), Some(OWNER.into())),
        ]
    );
    f.tick(T0 + QUIET_WINDOW);
    assert_eq!(
        f.events(),
        [
            ("shared-complete".into(), "opencode".into(), None),
            ("shared-open".into(), "opencode".into(), None),
            ("worker-done".into(), "opencode".into(), Some(OWNER.into())),
        ]
    );
}

#[test]
fn declared_opencode_keeps_distinct_calls_even_with_local_fork_times() {
    for layout in LAYOUTS {
        let f = Fixture::new();
        f.call(ONE, layout, "first", true, CREATED);
        f.call(ONE, layout, "later-copy", true, CREATED + 5);
        let conn = Connection::open(f.database(ONE)).unwrap();
        conn.execute_batch(match layout {
            Layout::V1 => {
                "CREATE TABLE session(id TEXT PRIMARY KEY, time_created INTEGER);
                UPDATE message SET session_id='forked' WHERE id='later-copy';"
            }
            Layout::V2 => {
                "ALTER TABLE session_v2 ADD COLUMN time_created INTEGER;
                UPDATE session_message SET session_id='forked' WHERE id='later-copy';"
            }
        })
        .unwrap();
        let sql = match layout {
            Layout::V1 => "INSERT INTO session VALUES (?1,?2)",
            Layout::V2 => "INSERT INTO session_v2(id,time_created,directory,path)
                           VALUES (?1,?2,'/work/'||?1,'/unused')",
        };
        for (session, created) in [("session", CREATED - 1), ("forked", CREATED + 1)] {
            conn.execute(sql, params![session, created]).unwrap();
        }
        f.declare(vec![f.entry(ONE, false)]);
        f.tick(T0);
        assert_eq!(f.refs(), ["first", "later-copy"], "{layout:?}");
        f.state.with_conn(|conn| {
            for (reference, expected_session) in [("first", "session"), ("later-copy", "forked")] {
                let id = astrocyte_core::fact::event_id("opencode", None, reference).unwrap();
                let stored = conn.query_row(
                    "SELECT session,quantity_units,project_root
                     FROM usage_event JOIN measurement USING(event_key)
                     WHERE event_id=?1 AND role='output'",
                    [id], |r| Ok((r.get::<_, String>(0)?, r.get::<_, i64>(1)?, r.get::<_, String>(2)?)),
                ).unwrap();
                let expected_root = match layout {
                    Layout::V1 => "/work".into(),
                    Layout::V2 => format!("/work/{expected_session}"),
                };
                assert_eq!(stored, (expected_session.into(), 5, expected_root));
            }
            Ok(())
        }).unwrap();
    }
}

#[test]
fn watermark_get_waits_for_worker_store_while_other_stores_keep_recording() {
    let f = Fixture::new();
    let worker = f.worker_path();
    let db = worker.join("opencode.db");
    let saved = worker.join("saved.db");
    let watermark = || {
        let caller = subc_protocol::Principal::Reserved {
            module_id: "thalamus-harness".into(),
        };
        crate::ops::watermark_get(&f.state, Some(&caller), json!({})).unwrap()
    };
    f.shared_call("shared", "shared-first", true, CREATED);
    f.call(ONE, Layout::V2, "folder-first", true, CREATED);
    Fixture::shared_call_at(&worker, "worker", "worker-first", true, CREATED);
    f.declare(vec![
        f.shared_entry(vec![]),
        f.worker_entry(vec![]),
        f.entry(ONE, false),
    ]);

    // The passes below happen at fixed times that can lie ahead of the real clock.
    f.state.set_dispatch_now_for_test(T0 + 2 * TICK);
    fs::rename(&db, &saved).unwrap();
    fs::write(&db, [7_u8; 4096]).unwrap();
    f.tick(T0);
    assert_eq!(f.refs(), ["folder-first", "shared-first"]);
    assert_eq!(watermark(), json!({"watermark_ms": null}));
    assert!(f.degraded().unwrap().contains("opencode2-worker-server"));

    fs::remove_file(&db).unwrap();
    fs::rename(&saved, &db).unwrap();
    f.tick(T0 + TICK);
    assert_eq!(f.refs(), ["folder-first", "shared-first", "worker-first"]);
    let released = json!({"watermark_ms": T0 + TICK - WATERMARK_MARGIN_MS});
    assert_eq!(watermark(), released);
    assert_eq!(f.degraded(), None);

    fs::write(&db, [7_u8; 4096]).unwrap();
    f.shared_call("shared", "shared-second", true, T0 + 2 * TICK);
    f.tick(T0 + 2 * TICK);
    assert_eq!(
        f.refs(),
        [
            "folder-first",
            "shared-first",
            "shared-second",
            "worker-first"
        ]
    );
    assert_eq!(watermark(), released);
}

/// The clock is set back by five minutes after a complete pass, and then a
/// session makes its last call and ends. Its time lies before the watermark of
/// that pass, but the call is unread, so the watermark must not release it.
#[test]
fn a_session_that_ended_after_the_clock_was_set_back_is_not_released_unread() {
    for layout in LAYOUTS {
        let f = Fixture::new();
        let now = T0 - 10 * TICK;
        f.state.set_dispatch_now_for_test(now);
        let served = || {
            let caller = subc_protocol::Principal::Reserved {
                module_id: "thalamus-harness".into(),
            };
            crate::ops::watermark_get(&f.state, Some(&caller), json!({})).unwrap()["watermark_ms"]
                .clone()
        };
        f.call(ONE, layout, "one", true, CREATED);
        f.declare(vec![f.entry(ONE, true)]);
        f.tick(T0);
        assert!(f.watermark().unwrap() > now + WATERMARK_MARGIN_MS);

        f.call(TWO, layout, "two", true, now);
        let mut ended = f.entry(TWO, true);
        ended["done_at_ms"] = json!(now);
        f.declare(vec![f.entry(ONE, true), ended]);
        let database = f.database(TWO);
        let readable = fs::read(&database).unwrap();
        fs::write(&database, [7_u8; 4096]).unwrap();
        f.tick(now);
        assert_eq!(f.refs(), ["one"], "{layout:?}");
        assert_eq!(served(), Value::Null, "{layout:?}");

        fs::write(&database, readable).unwrap();
        f.tick(now);
        assert_eq!(f.refs(), ["one", "two"], "{layout:?}");
        assert_eq!(served(), json!(now - WATERMARK_MARGIN_MS), "{layout:?}");
    }
}

#[test]
fn duplicate_shared_entries_are_malformed_and_keep_last_good_list() {
    for duplicate_worker in [false, true] {
        let f = Fixture::new();
        let worker = f.worker_path();
        f.shared_call("shared", "shared-first", true, CREATED);
        Fixture::shared_call_at(&worker, "worker", "worker-first", true, CREATED);
        let entries = [
            f.shared_entry(vec![Fixture::shared_session("shared", false)]),
            f.worker_entry(vec![Fixture::shared_session("worker", false)]),
        ];
        f.declare(entries.to_vec());
        f.tick(T0);
        assert_eq!(f.refs(), ["shared-first", "worker-first"]);
        let released = f.watermark();

        let repeated = &entries[usize::from(duplicate_worker)];
        let mut other_owner = repeated.clone();
        other_owner["sessions"][0]["owner_principal"] = json!("magic-context");
        f.declare(vec![other_owner, repeated.clone()]);
        Fixture::shared_call_at(&worker, "worker", "worker-second", true, T0 + TICK);
        f.tick(T0 + TICK);
        assert!(f.degraded().unwrap().contains("name one folder twice"));
        assert_eq!(f.watermark(), released);
        assert_eq!(f.position_rows(), 2);
        assert_eq!(
            f.events().last().unwrap(),
            &(
                "worker-second".into(),
                "opencode".into(),
                Some(OWNER.into())
            )
        );
    }
}

fn recorded_cache_split_row(name: &str) -> Value {
    use sha2::{Digest, Sha256};

    const MANIFEST: &[u8] =
        include_bytes!("../tests/vectors/thalamus-payer-cache-split-v1/SHA256SUMS");
    let rows: [(&str, &[u8]); 3] = [
        (
            "split.json",
            include_bytes!("../tests/vectors/thalamus-payer-cache-split-v1/split.json"),
        ),
        (
            "total-only.json",
            include_bytes!("../tests/vectors/thalamus-payer-cache-split-v1/total-only.json"),
        ),
        (
            "one-part-only.json",
            include_bytes!("../tests/vectors/thalamus-payer-cache-split-v1/one-part-only.json"),
        ),
    ];
    assert_eq!(
        format!("{:x}", Sha256::digest(MANIFEST)),
        "0da88caaed8de7c821f3b8ca7ac13d05b43cadcd6afc0688afcd393cd9b153e5"
    );
    let hashes: String = rows
        .iter()
        .map(|(file, bytes)| format!("{:x}  {file}\n", Sha256::digest(bytes)))
        .collect();
    assert_eq!(hashes.as_bytes(), MANIFEST);
    let (_, bytes) = rows.iter().find(|(file, _)| *file == name).unwrap();
    serde_json::from_slice(bytes).unwrap()
}

impl Fixture {
    fn recorded_cache_split_payer(&self, row: &Value) {
        const COLUMNS: [&str; 16] = [
            "seq",
            "attempt_id",
            "harness",
            "session",
            "request_kind",
            "step_ref",
            "recorded_at_ms",
            "provider",
            "model",
            "charge_basis",
            "auth_selection",
            "account_ref",
            "outcome",
            "provider_request_id",
            "provider_response_id",
            "usage_json",
        ];
        assert_eq!(row.as_object().unwrap().len(), COLUMNS.len());
        // Preserve every stored column, including SQL NULL and the original
        // usage_json text, so the reader sees the recorded row rather than a reconstruction.
        let values = COLUMNS.map(|column| match &row[column] {
            Value::Null => rusqlite::types::Value::Null,
            Value::Number(number) => rusqlite::types::Value::Integer(number.as_i64().unwrap()),
            Value::String(text) => rusqlite::types::Value::Text(text.clone()),
            other => panic!("unexpected payer column {column}: {other}"),
        });
        let home = fs::canonicalize(self.temp.path()).unwrap();
        let path = home.join("cortexkit/thalamus-harness/payer/payer.db");
        fs::create_dir_all(path.parent().unwrap()).unwrap();
        let store = Connection::open(path).unwrap();
        store.execute_batch("CREATE TABLE payer_meta(key TEXT PRIMARY KEY,value TEXT NOT NULL);
            INSERT INTO payer_meta VALUES ('schema_version','1'),('incarnation','first');
            CREATE TABLE payer_session(harness TEXT,session TEXT,owner_principal TEXT,declared_at_ms INTEGER,PRIMARY KEY(harness,session));
            CREATE TABLE payer_record(seq INTEGER PRIMARY KEY AUTOINCREMENT,attempt_id TEXT UNIQUE,harness TEXT,session TEXT,request_kind TEXT,step_ref TEXT,recorded_at_ms INTEGER,provider TEXT,model TEXT,charge_basis TEXT,auth_selection TEXT,account_ref TEXT,outcome TEXT,provider_request_id TEXT,provider_response_id TEXT,usage_json TEXT);").unwrap();
        store
            .execute(
                "INSERT INTO payer_session VALUES (?1,?2,?3,0)",
                params![
                    row["harness"].as_str().unwrap(),
                    row["session"].as_str().unwrap(),
                    OWNER
                ],
            )
            .unwrap();
        store.execute(
            &format!("INSERT INTO payer_record ({}) VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,?12,?13,?14,?15,?16)", COLUMNS.join(",")),
            rusqlite::params_from_iter(values),
        ).unwrap();
        assert_eq!(
            crate::refresher::thalamus_payer_source::ThalamusPayerSource::from_data_home(home)
                .drain_for_health(&self.state, T0, &AtomicBool::new(false))
                .unwrap(),
            None
        );
    }

    fn cache_split_payer(&self, attempt: &str, step: &str, usage: Option<&str>) {
        let home = fs::canonicalize(self.temp.path()).unwrap();
        let path = home.join("cortexkit/thalamus-harness/payer/payer.db");
        fs::create_dir_all(path.parent().unwrap()).unwrap();
        let store = Connection::open(path).unwrap();
        store.execute_batch("CREATE TABLE IF NOT EXISTS payer_meta(key TEXT PRIMARY KEY,value TEXT NOT NULL);
            INSERT OR IGNORE INTO payer_meta VALUES ('schema_version','1'),('incarnation','first');
            CREATE TABLE IF NOT EXISTS payer_session(harness TEXT,session TEXT,owner_principal TEXT,declared_at_ms INTEGER,PRIMARY KEY(harness,session));
            CREATE TABLE IF NOT EXISTS payer_record(seq INTEGER PRIMARY KEY AUTOINCREMENT,attempt_id TEXT UNIQUE,harness TEXT,session TEXT,request_kind TEXT,step_ref TEXT,recorded_at_ms INTEGER,provider TEXT,model TEXT,charge_basis TEXT,auth_selection TEXT,account_ref TEXT,outcome TEXT,provider_request_id TEXT,provider_response_id TEXT,usage_json TEXT);").unwrap();
        store
            .execute(
                "INSERT OR IGNORE INTO payer_session VALUES ('opencode','session',?1,0)",
                [OWNER],
            )
            .unwrap();
        store.execute("INSERT INTO payer_record(attempt_id,harness,session,request_kind,step_ref,recorded_at_ms,provider,model,charge_basis,auth_selection,account_ref,usage_json) VALUES (?1,'opencode','session','main',?2,?3,'anthropic','claude-sonnet-4','metered_api','vault-login','provider-account',?4)", params![attempt,step,T0,usage]).unwrap();
        crate::refresher::thalamus_payer_source::ThalamusPayerSource::from_data_home(home)
            .drain_for_health(&self.state, T0, &AtomicBool::new(false))
            .unwrap();
    }

    fn cache_writes(&self) -> Vec<(String, String, i64, i64, String)> {
        self.state.with_conn(|conn| {
            conn.prepare("SELECT unit,source,quantity_units,quantity_exponent,kind FROM measurement WHERE role='cache_write' ORDER BY unit").unwrap()
                .query_map([], |r| Ok((r.get(0)?,r.get(1)?,r.get(2)?,r.get(3)?,r.get(4)?))).unwrap()
                .collect::<rusqlite::Result<Vec<_>>>().map_err(|e| e.to_string())
        }).unwrap()
    }

    fn payer_coverage_count(&self, kind: &str) -> i64 {
        self.state
            .with_conn(|conn| {
                conn.query_row(
                    "SELECT COUNT(*) FROM thalamus_payer_coverage WHERE kind=?1",
                    [kind],
                    |r| r.get(0),
                )
                .map_err(|e| e.to_string())
            })
            .unwrap()
    }

    fn manage_payer_session(&self) {
        self.sql("INSERT INTO thalamus_payer_session VALUES ('opencode','session','owner',0)");
    }

    fn payer_row(&self, step: &str, basis: &str) {
        self.state
            .ordered_write(|tx| {
                tx.execute(
                    "INSERT INTO thalamus_payer_record
                 (attempt_id,seq,incarnation,harness,session,request_kind,step_ref,
                  recorded_at_ms,provider,model,charge_basis,auth_selection,account_ref)
                 VALUES (?1,1,'first','opencode','session','main',?1,?2,
                         'anthropic','claude-sonnet-4',?3,'vault-login','provider-account')",
                    params![step, T0, basis],
                )
                .map_err(|e| e.to_string())?;
                Ok(((), true))
            })
            .unwrap();
    }

    fn payer_call(&self, layout: Layout, id: &str, completed: bool, updated: i64) {
        self.payer_call_in(ONE, layout, id, completed, updated);
    }

    fn payer_call_in(&self, folder: &str, layout: Layout, id: &str, completed: bool, updated: i64) {
        let mut data = payload(layout, completed);
        // Creation predates completion by much more than the payer wait.
        data["time"]["completed"] = if completed { json!(T0) } else { Value::Null };
        data["finish"] = json!("stop");
        insert(
            &self.database(folder),
            layout,
            id,
            "assistant",
            updated,
            &data,
        );
    }

    fn outside_call(&self, layout: Layout, id: &str, updated: i64) {
        self.call(ONE, layout, id, true, updated);
        let table = match layout {
            Layout::V1 => "message",
            Layout::V2 => "session_message",
        };
        Connection::open(self.database(ONE))
            .unwrap()
            .execute(
                &format!("UPDATE {table} SET session_id='outside' WHERE id=?1"),
                [id],
            )
            .unwrap();
    }

    fn payer_facts(&self, step: &str) -> (String, Option<String>, Option<String>) {
        self.state.with_conn(|conn| {
            conn.query_row(
                "SELECT charge_basis,auth_selection,account_ref FROM usage_event WHERE producer_ref=?1",
                [step], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
            ).map_err(|e| e.to_string())
        }).unwrap()
    }

    fn event_bytes(&self, step: &str) -> Vec<rusqlite::types::Value> {
        self.state
            .with_conn(|conn| {
                let mut stmt = conn
                    .prepare("SELECT * FROM usage_event WHERE producer_ref=?1")
                    .map_err(|e| e.to_string())?;
                let columns = stmt.column_count();
                // The integer key is a store-local foreign-key coordinate, not
                // producer evidence, and depends on unrelated insertion order.
                let evidence_columns = (0..columns)
                    .filter(|i| stmt.column_name(*i).unwrap() != "event_key")
                    .collect::<Vec<_>>();
                stmt.query_row([step], |row| {
                    evidence_columns.iter().map(|i| row.get(*i)).collect()
                })
                .map_err(|e| e.to_string())
            })
            .unwrap()
    }

    /// How far each layout was read, and the calls that a restart would look up.
    fn positions(&self) -> Vec<(String, i64, String)> {
        self.state
            .with_conn(|conn| {
                conn.prepare(
                    "SELECT layout,read_rowid,
                       (SELECT ifnull(group_concat(key),'') FROM json_each(open))
                     FROM opencode_position ORDER BY layout",
                )
                .map_err(|e| e.to_string())?
                .query_map([], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)))
                .map_err(|e| e.to_string())?
                .collect::<rusqlite::Result<Vec<_>>>()
                .map_err(|e| e.to_string())
            })
            .unwrap()
    }

    fn fast_tick(&self, at: i64) {
        astrocyte_readers::read_io::reset_counts();
        self.source
            .drain_fast(&self.state, at, &AtomicBool::new(false))
            .unwrap();
        assert_eq!(
            astrocyte_readers::read_io::counts(),
            astrocyte_readers::read_io::Counts::default()
        );
    }
}

struct CacheLifetimeCatalog;

impl CatalogConnection for CacheLifetimeCatalog {
    fn catalog_status(&self, request: StatusRequest) -> Result<StatusResponse, CatalogCallError> {
        DollarCatalog.catalog_status(request)
    }

    fn catalog_get(
        &self,
        request: CatalogGetRequest,
    ) -> Result<CatalogGetResponse, CatalogCallError> {
        let mut response = serde_json::to_value(DollarCatalog.catalog_get(request)?).unwrap();
        for (key, units) in [
            ("rate.cache_write", 1_250_000_000_i64),
            ("rate.cache_write.ttl.5m", 1_250_000_000),
            ("rate.cache_write.ttl.1h", 2_000_000_000),
        ] {
            response["models"]["anthropic/claude-sonnet-4"][key] = json!({"state":"priced","units":units,"exponent":9,"currency":"USD","unit_provenance":{"kind":"stated"}});
        }
        Ok(serde_json::from_value(response).unwrap())
    }
}

fn split_writes(five: i64, hour: i64) -> Vec<(String, String, i64, i64, String)> {
    vec![
        (
            "token_cache_1h".into(),
            "thalamus-payer.cache_write_1h_tokens".into(),
            hour,
            0,
            "billed".into(),
        ),
        (
            "token_cache_5m".into(),
            "thalamus-payer.cache_write_5m_tokens".into(),
            five,
            0,
            "billed".into(),
        ),
    ]
}

fn assert_recorded_cache_split_matches(
    name: &str,
    expected: Vec<(String, String, i64, i64, String)>,
) {
    let row = recorded_cache_split_row(name);
    assert_eq!(row["harness"], "opencode");
    let session = row["session"].as_str().unwrap();
    let step = row["step_ref"].as_str().unwrap();
    for layout in LAYOUTS {
        let f = Fixture::new();
        let mut data = payload(layout, true);
        data["time"]["completed"] = json!(T0);
        data["tokens"]["cache"]["write"] = json!(24_576);
        match layout {
            Layout::V1 => data["modelID"] = row["model"].clone(),
            Layout::V2 => data["model"]["id"] = row["model"].clone(),
        }
        let transcript = store(&f.database(session), layout);
        match layout {
            Layout::V1 => transcript.execute(
                "INSERT INTO message VALUES (?1,?2,?3,?3,?4)",
                params![step, session, CREATED, data.to_string()],
            ),
            Layout::V2 => transcript.execute(
                "INSERT INTO session_message VALUES (?1,?2,'assistant',1,?3,?3,?4)",
                params![step, session, CREATED, data.to_string()],
            ),
        }
        .unwrap();
        drop(transcript);
        f.declare(vec![f.entry(session, false)]);
        f.recorded_cache_split_payer(&row);
        f.tick(T0);
        assert_eq!(f.refs(), vec![step], "{name}: {layout:?}");
        assert_eq!(f.cache_writes(), expected, "{name}: {layout:?}");
        assert_eq!(
            f.payer_facts(step),
            (
                "subscription_included".into(),
                Some("synthetic-vault-anthropic-subscription".into()),
                Some("synthetic-anthropic-account".into()),
            ),
            "{name}: {layout:?}"
        );
        assert_eq!(f.payer_coverage_count("cache_split_mismatch"), 0);
        assert_eq!(f.payer_coverage_count("set_aside"), 0);
        assert_eq!(f.payer_coverage_count("without_payer"), 0);
        assert_eq!(f.degraded(), None);
    }
}

#[test]
fn opencode_payer_cache_split_recorded_split_replaces_plain_total() {
    assert_recorded_cache_split_matches("split.json", split_writes(8_192, 16_384));
}

#[test]
fn opencode_payer_cache_split_recorded_total_only_keeps_plain_total() {
    assert_recorded_cache_split_matches(
        "total-only.json",
        vec![(
            "token".into(),
            "usage.cacheWrite".into(),
            24_576,
            0,
            "billed".into(),
        )],
    );
}

#[test]
fn opencode_payer_cache_split_recorded_one_part_only_keeps_plain_total() {
    assert_recorded_cache_split_matches(
        "one-part-only.json",
        vec![(
            "token".into(),
            "usage.cacheWrite".into(),
            24_576,
            0,
            "billed".into(),
        )],
    );
}

#[test]
fn opencode_payer_cache_split_records_lifetimes_and_prices_hour() {
    for layout in LAYOUTS {
        let f = Fixture::new();
        f.state
            .install_catalog(Some(
                CatalogClient::connect(Arc::new(CacheLifetimeCatalog)).unwrap(),
            ))
            .unwrap();
        f.payer_call(layout, "split", true, CREATED);
        f.declare(vec![f.entry(ONE, false)]);
        f.cache_split_payer(
            "attempt",
            "split",
            Some(r#"{"cache_write_5m_tokens":0,"cache_write_1h_tokens":11}"#),
        );
        f.tick(T0);
        assert_eq!(f.cache_writes(), split_writes(0, 11));
        assert_eq!(f.payer_coverage_count("set_aside"), 0);
        assert_eq!(f.payer_coverage_count("cache_split_mismatch"), 0);
        f.state.with_conn(|conn| {
            let id = astrocyte_core::fact::event_id("opencode", None, "split").unwrap();
            let stored_id: String = conn.query_row("SELECT event_id FROM usage_event", [], |r| r.get(0)).unwrap();
            assert_eq!(stored_id, id);
            let money = conn.prepare("SELECT unit,charge_nanos FROM priced_charge WHERE role='cache_write' ORDER BY unit").unwrap()
                .query_map([], |r| Ok((r.get::<_,String>(0)?,r.get::<_,i64>(1)?))).unwrap().collect::<rusqlite::Result<Vec<_>>>().unwrap();
            assert_eq!(money, vec![("token_cache_1h".into(),22_000),("token_cache_5m".into(),0)]);
            assert_eq!(conn.query_row("SELECT COUNT(*) FROM measurement WHERE role<>'cache_write'", [], |r| r.get::<_,i64>(0)).unwrap(), 4);
            Ok(())
        }).unwrap();
        assert_eq!(f.degraded(), None);
    }
}

#[test]
fn opencode_payer_cache_split_mismatch_keeps_total_and_counts_coverage() {
    for (usage, missing_total) in [
        (
            r#"{"cache_write_5m_tokens":3,"cache_write_1h_tokens":7}"#,
            false,
        ),
        (
            r#"{"cache_write_5m_tokens":0,"cache_write_1h_tokens":0}"#,
            true,
        ),
        (
            r#"{"cache_write_5m_tokens":18446744073709551615,"cache_write_1h_tokens":1}"#,
            false,
        ),
    ] {
        let f = Fixture::new();
        let mut data = payload(Layout::V2, true);
        data["time"]["completed"] = json!(T0);
        if missing_total {
            data["tokens"]["cache"]
                .as_object_mut()
                .unwrap()
                .remove("write");
        }
        insert(
            &f.database(ONE),
            Layout::V2,
            "mismatch",
            "assistant",
            CREATED,
            &data,
        );
        f.declare(vec![f.entry(ONE, false)]);
        f.cache_split_payer("attempt", "mismatch", Some(usage));
        f.tick(T0);
        assert_eq!(f.refs(), vec!["mismatch"]);
        assert_eq!(f.payer_facts("mismatch").0, "metered_api");
        assert_eq!(
            f.cache_writes(),
            if missing_total {
                vec![]
            } else {
                vec![(
                    "token".into(),
                    "usage.cacheWrite".into(),
                    11,
                    0,
                    "billed".into(),
                )]
            }
        );
        f.tick(T0 + TICK);
        assert_eq!(f.payer_coverage_count("cache_split_mismatch"), 1);
        assert_eq!(f.payer_coverage_count("set_aside"), 0);
        f.state
            .with_conn(|conn| {
                let report = astrocyte_core::report::ledger_coverage(
                    conn,
                    &astrocyte_core::report::LedgerCoverageRequest {},
                    T0,
                )
                .unwrap();
                assert_eq!(
                    serde_json::to_value(report).unwrap()["thalamus_payer"]
                        ["cache_split_mismatches"],
                    json!(1)
                );
                assert_eq!(
                    conn.query_row("SELECT COUNT(*) FROM rejected_delivery", [], |r| r
                        .get::<_, i64>(0))
                        .unwrap(),
                    0
                );
                Ok(())
            })
            .unwrap();
        assert_eq!(f.degraded(), None);
    }
}

#[test]
fn opencode_payer_cache_split_empty_preserves_total_and_malformed_stays_refused() {
    for usage in [
        None,
        Some(r#"{"cache_write_5m_tokens":4,"cache_write_1h_tokens":7,"extra":0}"#),
        Some(r#"{"cache_write_5m_tokens":11}"#),
        Some(r#"{"cache_write_1h_tokens":11}"#),
        Some(r#"{"cache_write_5m_tokens":-1,"cache_write_1h_tokens":12}"#),
        Some(r#"{"cache_write_5m_tokens":0.0,"cache_write_1h_tokens":11}"#),
        Some(r#"{"cache_write_5m_tokens":0,"cache_write_1h_tokens":null}"#),
        Some(r#"{"cache_write_5m_tokens":0,"cache_write_5m_tokens":0,"cache_write_1h_tokens":11}"#),
        Some(""),
        Some("{}"),
        Some("[0,11]"),
    ] {
        let f = Fixture::new();
        f.payer_call(Layout::V2, "plain", true, CREATED);
        f.declare(vec![f.entry(ONE, false)]);
        f.cache_split_payer("attempt", "plain", usage);
        f.tick(T0);
        if usage.is_some() {
            assert!(f.refs().is_empty());
        }
        f.tick(T0 + 600_000);
        assert_eq!(
            f.cache_writes(),
            vec![(
                "token".into(),
                "usage.cacheWrite".into(),
                11,
                0,
                "billed".into()
            )]
        );
        assert_eq!(
            f.payer_facts("plain").0,
            if usage.is_some() {
                "unknown"
            } else {
                "metered_api"
            }
        );
        assert_eq!(
            f.payer_coverage_count("set_aside"),
            i64::from(usage.is_some())
        );
        assert_eq!(f.payer_coverage_count("cache_split_mismatch"), 0);
    }
}

#[test]
fn opencode_payer_cache_split_non_anthropic_uses_matching_parts() {
    let f = Fixture::new();
    let mut data = payload(Layout::V2, true);
    data["model"]["providerID"] = json!("openai");
    data["model"]["id"] = json!("gpt-4.1");
    insert(
        &f.database(ONE),
        Layout::V2,
        "openai",
        "assistant",
        CREATED,
        &data,
    );
    f.declare(vec![f.entry(ONE, false)]);
    f.cache_split_payer(
        "attempt",
        "openai",
        Some(r#"{"cache_write_5m_tokens":4,"cache_write_1h_tokens":7}"#),
    );
    f.tick(T0);
    assert_eq!(f.cache_writes(), split_writes(4, 7));
    f.state
        .with_conn(|conn| {
            assert_eq!(
                conn.query_row("SELECT provider FROM usage_event", [], |r| r
                    .get::<_, String>(0))
                    .unwrap(),
                "openai"
            );
            Ok(())
        })
        .unwrap();
}

#[test]
fn opencode_payer_cache_split_late_row_never_changes_recorded_call() {
    let mut f = Fixture::new();
    f.payer_call(Layout::V2, "recorded", true, CREATED);
    f.declare(vec![f.entry(ONE, false)]);
    f.cache_split_payer("first", "recorded", None);
    f.tick(T0);
    let event = f.event_bytes("recorded");
    let writes = f.cache_writes();
    f.cache_split_payer(
        "late",
        "recorded",
        Some(r#"{"cache_write_5m_tokens":0,"cache_write_1h_tokens":11}"#),
    );
    f.tick(T0 + TICK);
    f.restart();
    f.tick(T0 + 2 * TICK);
    assert_eq!(f.event_bytes("recorded"), event);
    assert_eq!(f.cache_writes(), writes);
    assert_eq!(f.payer_coverage_count("late"), 1);
    assert_eq!(f.payer_coverage_count("set_aside"), 0);
    assert_eq!(f.refs(), vec!["recorded"]);
}

#[test]
fn opencode_payer_cache_split_siblings_must_agree_but_absence_is_not_disagreement() {
    let split = Some(r#"{"cache_write_5m_tokens":4,"cache_write_1h_tokens":7}"#);
    let other = Some(r#"{"cache_write_5m_tokens":3,"cache_write_1h_tokens":8}"#);
    for (first, second, mismatch) in [
        (split, split, false),
        (None, split, false),
        (split, None, false),
        (split, other, true),
    ] {
        let f = Fixture::new();
        f.payer_call(Layout::V2, "siblings", true, CREATED);
        f.declare(vec![f.entry(ONE, false)]);
        f.cache_split_payer("first", "siblings", first);
        f.cache_split_payer("second", "siblings", second);
        f.tick(T0);
        assert_eq!(
            f.cache_writes(),
            if mismatch {
                vec![(
                    "token".into(),
                    "usage.cacheWrite".into(),
                    11,
                    0,
                    "billed".into(),
                )]
            } else {
                split_writes(4, 7)
            }
        );
        assert_eq!(f.payer_facts("siblings").0, "metered_api");
        assert_eq!(
            f.payer_coverage_count("cache_split_mismatch"),
            i64::from(mismatch)
        );
        assert_eq!(f.payer_coverage_count("set_aside"), 0);
    }
}

#[test]
fn opencode_payer_roots_owner_wins_and_counts_owner_disagreement() {
    let f = Fixture::new();
    f.manage_payer_session();
    f.payer_row("managed", "metered_api");
    f.payer_call(Layout::V2, "managed", true, CREATED);
    f.declare(vec![f.entry(ONE, false)]);
    f.tick(T0);
    assert_eq!(
        f.events(),
        vec![("managed".into(), "opencode".into(), Some(OWNER.into()))]
    );
    f.state
        .with_conn(|conn| {
            assert_eq!(
                conn.query_row(
                    "SELECT COUNT(*) FROM thalamus_payer_coverage WHERE kind='owner_disagreement'",
                    [],
                    |row| row.get::<_, i64>(0)
                )
                .unwrap(),
                1
            );
            Ok(())
        })
        .unwrap();
    f.tick(T0 + TICK);
    f.state
        .with_conn(|conn| {
            let coverage = astrocyte_core::report::ledger_coverage(
                conn,
                &astrocyte_core::report::LedgerCoverageRequest {},
                T0 + TICK,
            )
            .unwrap();
            assert_eq!(coverage.thalamus_payer.unwrap().owner_disagreements, 1);
            assert_eq!(
                conn.query_row("SELECT COUNT(*) FROM rejected_delivery", [], |row| row
                    .get::<_, i64>(0))
                    .unwrap(),
                0
            );
            Ok(())
        })
        .unwrap();
}

#[test]
fn opencode_payer_join_matched_facts_and_unmanaged_bytes() {
    for layout in LAYOUTS {
        let control = Fixture::new();
        control.outside_call(layout, "unmanaged", CREATED);
        control.declare(vec![control.entry(ONE, false)]);
        control.tick(T0);
        let original = control.event_bytes("unmanaged");
        for basis in ["subscription_included", "metered_api"] {
            let f = Fixture::new();
            f.manage_payer_session();
            f.payer_row("managed", basis);
            f.payer_call(layout, "managed", true, CREATED);
            f.outside_call(layout, "unmanaged", CREATED + 1);
            f.declare(vec![f.entry(ONE, false)]);
            f.tick(T0);
            assert_eq!(
                f.payer_facts("managed"),
                (
                    basis.into(),
                    Some("vault-login".into()),
                    Some("provider-account".into())
                ),
                "{layout:?}"
            );
            assert_eq!(f.event_bytes("unmanaged"), original, "{layout:?}");
            assert_eq!(f.refs(), vec!["managed", "unmanaged"]);
            assert_eq!(f.degraded(), None);
        }
    }
}

#[test]
fn opencode_payer_join_later_empty_full_or_fast_pass_records_once() {
    for layout in LAYOUTS {
        for fast in [false, true] {
            let f = Fixture::new();
            f.manage_payer_session();
            f.payer_call(layout, "later", true, CREATED);
            f.declare(vec![f.entry(ONE, false)]);
            f.tick(T0);
            assert!(f.refs().is_empty(), "waiting for a payer: {layout:?}");
            assert_eq!(f.state.payer_waiting().get(SOURCE_KEY), Some(&1));
            // The payer then resolves on a pass with no new transcript rows.
            f.tick(T0 + 1);
            f.payer_row("later", "metered_api");
            if fast {
                f.fast_tick(T0 + 2);
                f.fast_tick(T0 + 3);
            } else {
                f.tick(T0 + 2);
                f.tick(T0 + 3);
            }
            assert_eq!(f.refs(), vec!["later"], "{layout:?}, fast={fast}");
            assert_eq!(f.state.payer_waiting().get(SOURCE_KEY), Some(&0));
            assert_eq!(
                f.payer_facts("later"),
                (
                    "metered_api".into(),
                    Some("vault-login".into()),
                    Some("provider-account".into())
                )
            );
            f.tick(T0 + TICK);
            assert_eq!(f.refs(), vec!["later"]);
            f.state
                .with_conn(|conn| {
                    assert_eq!(
                        conn.query_row("SELECT COUNT(*) FROM rejected_delivery", [], |r| r
                            .get::<_, i64>(0))
                            .unwrap(),
                        0
                    );
                    Ok(())
                })
                .unwrap();
        }
    }

    let f = Fixture::new();
    f.manage_payer_session();
    for folder in [ONE, TWO] {
        for layout in LAYOUTS {
            f.payer_call_in(
                folder,
                layout,
                &format!("{folder}-{layout:?}"),
                true,
                CREATED,
            );
        }
    }
    f.declare(vec![f.entry(ONE, false), f.entry(TWO, false)]);
    f.tick(T0);
    assert!(f.refs().is_empty());
    assert_eq!(f.state.payer_waiting().get(SOURCE_KEY), Some(&4));
    f.payer_row("s-0001-V1", "metered_api");
    f.fast_tick(T0 + 1);
    assert_eq!(f.refs(), vec!["s-0001-V1"]);
    assert_eq!(f.state.payer_waiting().get(SOURCE_KEY), Some(&3));
    f.fast_tick(T0 + 600_000);
    assert_eq!(f.refs().len(), 4);
    assert_eq!(f.state.payer_waiting().get(SOURCE_KEY), Some(&0));
}

#[cfg(unix)]
#[test]
fn declared_opencode_retarget_preserves_pending_payer_calls() {
    for layout in LAYOUTS {
        let f = Fixture::new();
        f.manage_payer_session();
        f.payer_call(layout, "waiting", true, CREATED);
        f.declare(vec![f.entry(ONE, false)]);
        let link = f.database(ONE);
        let old = link.with_file_name("old.db");
        let new = link.with_file_name("new.db");
        fs::rename(&link, &old).unwrap();
        drop(store(&new, layout));
        std::os::unix::fs::symlink(&old, &link).unwrap();

        f.tick(T0);
        assert_eq!(f.state.payer_waiting().get(SOURCE_KEY), Some(&1));
        assert!(f.refs().is_empty());
        fs::remove_file(&link).unwrap();
        std::os::unix::fs::symlink(&new, &link).unwrap();
        f.tick(T0 + 1);

        f.payer_row("waiting", "metered_api");
        f.tick(T0 + 2);
        f.tick(T0 + 3);
        assert_eq!(f.refs(), ["waiting"], "{layout:?}");
        assert_eq!(f.payer_facts("waiting").0, "metered_api");
        assert_eq!(f.state.payer_waiting().get(SOURCE_KEY), Some(&0));
    }
}

/// Sessions of a shared store end faster than it can be looked through. The look
/// that began with the first one still ends, reaches the call at the back, and
/// releases only what was done before it began.
#[test]
fn sessions_that_end_during_a_look_share_the_next_one() {
    use crate::refresher::opencode_follow::test_seam::set_page_limits;

    const SESSIONS: i64 = 40;
    let f = Fixture::new();
    let database = f.shared_path().join("opencode.db");
    for session in 0..SESSIONS {
        f.shared_call(
            &format!("s-{session}"),
            &format!("open-{session}"),
            false,
            T0,
        );
    }
    fill(&database, Layout::V2, 1_500, T0 + 1);
    f.shared_call("s-39", "back", true, T0 + 2_000);
    f.drop_session_index();
    let ended_at = |session: i64| T0 + (session + 1) * TICK;
    let tick = |at: i64| {
        f.declare(vec![f.shared_entry(
            (0..SESSIONS)
                .map(|session| {
                    Fixture::shared_session(&format!("s-{session}"), ended_at(session) <= at)
                })
                .collect(),
        )]);
        f.tick(at);
        assert_eq!(f.degraded(), None);
        let (refs, watermark) = (f.refs(), f.watermark());
        for session in 0..SESSIONS {
            assert!(
                watermark.is_none_or(|covered| ended_at(session) > covered)
                    || refs.contains(&format!("open-{session}")),
                "session {session} is released at {watermark:?} without its call"
            );
        }
        (refs, watermark)
    };

    set_page_limits(Some((100, 0)));
    let mut released = None;
    for session in 0..SESSIONS {
        let (refs, watermark) = tick(ended_at(session));
        if released.is_none() {
            released = watermark.map(|watermark| (session, watermark, refs));
        }
    }
    let (during, watermark, refs) = released.expect("the look never ended while sessions did");
    assert!(during > 1, "the look took one drain");
    assert_eq!(watermark, ended_at(0) - WATERMARK_MARGIN_MS);
    assert!(
        refs.contains(&"back".into()) && refs.contains(&"open-0".into()),
        "{refs:?}"
    );

    // One more look covers every session that ended during the last one.
    let quiet = (SESSIONS..3 * SESSIONS)
        .find(|drain| tick(ended_at(*drain)).1 == Some(ended_at(*drain) - WATERMARK_MARGIN_MS));
    set_page_limits(None);
    assert!(quiet.is_some(), "the last look never ended");
    assert_eq!(
        f.refs().len(),
        usize::try_from(SESSIONS).unwrap() + 1,
        "every call is recorded once"
    );
}

/// While the roots file can't be used, stores are read with the old list. A session
/// that ends then is not known to have ended, so what was read meanwhile must not
/// count as covering it.
#[test]
fn a_session_that_ends_while_the_roots_file_is_unusable_is_not_released_unread() {
    use crate::refresher::opencode_follow::test_seam::set_page_limits;

    let f = Fixture::new();
    let database = f.shared_path().join("opencode.db");
    f.shared_call("busy", "front", false, T0);
    fill(&database, Layout::V2, 1_500, T0 + 1);
    f.fill_session("ending", 1);
    f.drop_session_index();
    let declare = |ended: bool| {
        f.declare(vec![f.shared_entry(vec![
            Fixture::shared_session("busy", false),
            Fixture::shared_session("ending", ended),
        ])]);
    };
    set_page_limits(Some((100, 0)));
    let mut at = T0;
    declare(false);
    f.tick(at);
    while f.source.has_unread_history() {
        at += TICK;
        assert!(at < T0 + 100 * TICK, "the first read never ended");
        f.tick(at);
    }
    let covered = Some(at - WATERMARK_MARGIN_MS);
    assert_eq!(f.watermark(), covered);

    // Only a look over the whole store finds this call, and only its last page.
    f.unseen_call("ending-0", false, at);
    f.drop_session_index();
    fs::write(&f.roots, "{").unwrap();
    for _ in 0..6 {
        at += TICK;
        f.tick(at);
        assert!(f.degraded().is_some());
        assert_eq!(f.watermark(), covered);
    }

    declare(true);
    at += TICK;
    f.tick(at);
    assert!(
        !f.refs().contains(&"ending-0".into()),
        "the look took one drain"
    );
    assert_eq!(f.watermark(), covered, "released before its call was read");
    let began = at;
    while f.watermark() == covered {
        at += TICK;
        assert!(at < began + 100 * TICK, "the look never ended");
        f.tick(at);
    }
    set_page_limits(None);
    assert!(f.refs().contains(&"ending-0".into()));
}

/// OpenCode 1's table needs one drain and OpenCode 2's many. The first is not
/// read again while the second goes on.
#[test]
fn a_finished_opencode_1_part_is_not_read_again_for_the_same_look() {
    use crate::refresher::opencode_follow::test_seam::set_page_limits;

    let f = Fixture::new();
    let database = f.shared_path().join("opencode.db");
    insert(
        &database,
        Layout::V1,
        "static",
        "assistant",
        CREATED,
        &payload(Layout::V1, true),
    );
    f.shared_call("done", "final", false, T0);
    fill(&database, Layout::V2, 1_500, T0 + 1);
    f.declare(vec![
        f.shared_entry(vec![Fixture::shared_session("done", true)])
    ]);
    set_page_limits(Some((100, 0)));
    let mut drains = 0;
    while f.watermark().is_none() {
        f.tick(T0 + drains * TICK);
        drains += 1;
        assert!(drains < 100, "the look never ended");
        let first = f.source.single_folder(|folder| folder.v1.is_at_rest());
        assert_eq!(
            first,
            Some(true),
            "OpenCode 1 is read again in drain {drains}"
        );
    }
    set_page_limits(None);
    assert!(drains > 2, "the look took {drains} drains");
    assert_eq!(f.refs(), ["final", "static"]);
}

/// After the clock is set back, a session can end before the time at which the
/// running look began.
#[test]
fn a_clock_set_back_starts_the_look_over() {
    let f = Fixture::new();
    let database = f.shared_path().join("opencode.db");
    store(&database, Layout::V2);
    let mut folder = Folder::new(database.parent().unwrap(), &database);
    let done = |names: &[&str]| -> HashSet<String> {
        names.iter().map(|name| (*name).to_owned()).collect()
    };
    let mut read = |at, sessions: &[&str], single: bool| {
        folder.note_done(at, false, done(sessions));
        folder.begin_owed_look(at, single);
        (folder.look, folder.owes_look, folder.ended.is_empty())
    };
    // Without an index on the sessions, the next one waits for another look.
    assert_eq!(read(T0, &["one"], false), (Some(T0), false, true));
    assert_eq!(read(T0 + 1, &["one", "two"], false), (Some(T0), true, true));
    let back = T0 - 1_000;
    assert_eq!(
        read(back, &["one", "two"], false),
        (Some(back), false, true)
    );
    // With one, it is read alone while the look goes on.
    let three = ["one", "two", "three"];
    assert_eq!(read(back + 1, &three, true), (Some(back), false, false));
    assert_eq!(read(back - 1, &three, true), (Some(back - 1), false, true));
    // A session that is read alone can't be missed, but it must be read before
    // anything is released.
    folder.look = None;
    folder.covered_from = Some(back);
    let mut read = |at, sessions: &[&str]| {
        folder.note_done(at, false, done(sessions));
        folder.begin_owed_look(at, true);
        (
            folder.look.is_some(),
            folder.ended.is_empty(),
            folder.covered_from,
        )
    };
    let four = ["one", "two", "three", "four"];
    assert_eq!(read(back, &four), (false, false, Some(back)));
    assert_eq!(read(back - 1, &four), (false, false, None));
}

#[test]
fn opencode_payer_join_timeout_uses_completion_or_durable_first_seen() {
    for layout in LAYOUTS {
        for completed in [true, false] {
            let mut f = Fixture::new();
            f.manage_payer_session();
            f.payer_call(layout, "never", completed, CREATED);
            f.declare(vec![f.entry(ONE, true)]);
            f.tick(T0);
            assert!(f.refs().is_empty(), "{layout:?}, completed={completed}");
            f.restart();
            f.tick(T0 + 599_999);
            assert!(
                f.refs().is_empty(),
                "timeout starts at completion, not creation"
            );
            f.fast_tick(T0 + 600_000);
            assert_eq!(f.refs(), vec!["never"]);
            assert_eq!(f.payer_facts("never"), ("unknown".into(), None, None));
            f.tick(T0 + 600_001);
            assert_eq!(f.refs(), vec!["never"]);
            f.state
                .with_conn(|conn| {
                    assert_eq!(conn.query_row(
                    "SELECT COUNT(*) FROM thalamus_payer_coverage WHERE kind='without_payer'", [],
                    |r| r.get::<_, i64>(0)).unwrap(), 1);
                    Ok(())
                })
                .unwrap();
            assert_eq!(f.degraded(), None);
        }
    }
}

#[test]
fn opencode_payer_join_restart_replays_wait_behind_newer_rows() {
    for layout in LAYOUTS {
        let mut f = Fixture::new();
        f.manage_payer_session();
        f.payer_call(layout, "waiting", true, CREATED);
        f.outside_call(layout, "newer", CREATED + 100);
        f.declare(vec![f.entry(ONE, false)]);
        f.tick(T0);
        assert_eq!(f.refs(), vec!["newer"], "{layout:?}");
        f.restart();
        f.tick(T0 + 1);
        assert_eq!(f.refs(), vec!["newer"]);
        f.payer_row("waiting", "subscription_included");
        f.tick(T0 + 2);
        f.restart();
        f.tick(T0 + 3);
        assert_eq!(f.refs(), vec!["newer", "waiting"]);
        assert_eq!(
            f.payer_facts("waiting"),
            (
                "subscription_included".into(),
                Some("vault-login".into()),
                Some("provider-account".into())
            )
        );
    }
}

/// The queue of waiting calls lives in memory only. A restart finds them by the
/// position's open calls, although the store was read past them.
#[test]
fn opencode_payer_join_wait_survives_a_restart_and_holds_the_watermark_not_health() {
    for layout in LAYOUTS {
        let mut f = Fixture::new();
        store(&f.database(ONE), layout);
        f.declare(vec![f.entry(ONE, false)]);
        f.tick(T0 - TICK);
        let watermark = f.watermark();
        f.manage_payer_session();
        f.payer_call(layout, "waiting", true, CREATED);
        f.outside_call(layout, "newer", CREATED + 100);
        f.declare(vec![f.entry(ONE, true)]);
        let name = match layout {
            Layout::V1 => "opencode-1",
            Layout::V2 => "opencode-2",
        };
        for at in [T0, T0 + 1, T0 + 150_000] {
            f.tick(at);
            let position = (name.to_owned(), 2, "waiting".to_owned());
            assert_eq!(f.positions(), [position]);
            assert_eq!(f.refs(), ["newer"], "{layout:?}");
            assert_eq!(f.watermark(), watermark, "{layout:?}");
            assert_eq!(f.runtime(), Some((Some(at), true)));
            assert_eq!(f.degraded(), None);
            f.restart();
        }
        f.tick(T0 + 150_001);
        assert_eq!(f.watermark(), watermark, "{layout:?}");
        f.restart();
        f.payer_row("waiting", "metered_api");
        f.tick(T0 + 150_002);
        assert_eq!(f.watermark(), Some(T0 + 150_002 - WATERMARK_MARGIN_MS));
        assert_eq!(f.runtime(), Some((Some(T0 + 150_002), false)));
        assert_eq!(f.refs(), vec!["newer", "waiting"]);
        assert_eq!(f.payer_facts("waiting").0, "metered_api", "{layout:?}");
        assert_eq!(f.positions()[0].2, "");
    }
}

#[test]
fn opencode_payer_join_failed_record_keeps_wait_for_empty_fast_retry() {
    for layout in LAYOUTS {
        let f = Fixture::new();
        f.manage_payer_session();
        f.payer_call(layout, "retry", true, CREATED);
        f.declare(vec![f.entry(ONE, false)]);
        f.tick(T0);
        assert!(f.refs().is_empty(), "{layout:?}");
        f.tick(T0 + 1);
        let position = f.positions();
        f.payer_row("retry", "metered_api");
        f.sql(
            "CREATE TRIGGER fail_payer_record BEFORE INSERT ON usage_event
               BEGIN SELECT RAISE(ABORT, 'injected record failure'); END;",
        );
        assert!(f
            .source
            .drain_fast(&f.state, T0 + 2, &AtomicBool::new(false))
            .is_err());
        assert!(f.refs().is_empty());
        assert_eq!(f.positions(), position);
        assert_eq!(f.state.payer_waiting().get(SOURCE_KEY), Some(&1));
        f.sql("DROP TRIGGER fail_payer_record;");
        f.fast_tick(T0 + 3);
        assert_eq!(f.refs(), vec!["retry"]);
        assert_eq!(f.payer_facts("retry").0, "metered_api");
    }

    let f = Fixture::new();
    f.manage_payer_session();
    f.payer_call(Layout::V1, "partial", true, CREATED);
    f.declare(vec![f.entry(ONE, false)]);
    // The v1 reader updates its in-memory wait queue after a successful ledger
    // transaction, before the v2 reader encounters bad schema.
    Connection::open(f.database(ONE))
        .unwrap()
        .execute_batch("CREATE TABLE session_v2(id TEXT);")
        .unwrap();
    assert!(f
        .source
        .drain(&f.state, T0, &AtomicBool::new(false))
        .unwrap()
        .is_some());
    assert!(f.refs().is_empty());
    assert_eq!(f.state.payer_waiting().get(SOURCE_KEY), Some(&1));
}

#[test]
fn opencode_payer_join_empty_fast_pass_never_starts_transaction_or_opens_files() {
    for layout in LAYOUTS {
        let f = Fixture::new();
        f.outside_call(layout, "recorded", CREATED);
        f.declare(vec![f.entry(ONE, false)]);
        f.tick(T0);
        let before = crate::state::transaction_commits_for_test();
        let health = f.runtime();
        astrocyte_readers::read_io::reset_counts();
        // A nested BEGIN fails even if the new transaction would roll back
        // unchanged. Empty fast queues must not open a transaction at all.
        f.sql("BEGIN;");
        let result = f
            .source
            .drain_fast(&f.state, T0 + 1, &AtomicBool::new(false));
        f.sql("ROLLBACK;");
        assert!(
            result.is_ok(),
            "idle fast pass started a transaction: {result:?}"
        );
        assert_eq!(crate::state::transaction_commits_for_test(), before);
        assert_eq!(
            astrocyte_readers::read_io::counts(),
            astrocyte_readers::read_io::Counts::default()
        );
        assert_eq!(f.runtime(), health);
        assert_eq!(f.refs(), vec!["recorded"]);
        f.fast_tick(T0 + 2);
        assert_eq!(crate::state::transaction_commits_for_test(), before);
    }
}

/// A declared store's unread history is read on between ticks only while a
/// drain can get further: also while a call waits for its billing record, but not
/// once the store is gone.
#[test]
fn declared_stores_report_unread_history_only_while_they_can_read_on() {
    // Three pages of a first read in either layout.
    const ROWS: usize = 6_000;
    for layout in LAYOUTS {
        let f = Fixture::new();
        fill(&f.database(ONE), layout, ROWS, T0);
        f.call(TWO, layout, "small", true, T0);
        f.declare(vec![f.entry(ONE, false), f.entry(TWO, false)]);
        f.tick(T0);
        assert!(f.source.has_unread_history(), "{layout:?}");
        let mut ticks = 1;
        while f.source.has_unread_history() {
            f.tick(T0 + ticks);
            ticks += 1;
            assert!(ticks < 20, "{layout:?} never finished");
        }
        assert!(ticks > 2, "{layout:?}");

        let f = Fixture::new();
        fill(&f.database(ONE), layout, ROWS, T0);
        f.declare(vec![f.entry(ONE, false)]);
        f.tick(T0);
        assert!(f.source.has_unread_history(), "{layout:?}");
        fs::remove_file(f.database(ONE)).unwrap();
        f.tick(T0 + 1);
        assert!(!f.source.has_unread_history(), "{layout:?}");
    }

    for layout in LAYOUTS {
        let f = Fixture::new();
        f.manage_payer_session();
        f.payer_call(layout, "waiting", true, CREATED);
        fill(&f.database(ONE), layout, ROWS, T0);
        f.declare(vec![f.entry(ONE, false)]);
        for tick in 0..4 {
            assert_eq!(f.source.has_unread_history(), (1..4).contains(&tick));
            f.tick(T0 + tick);
        }
        assert!(!f.source.has_unread_history(), "{layout:?}");
        assert!(f.refs().is_empty());
    }
}

/// THALAMUS reports the compactions of a store it declares in its payer
/// records, and they are recorded from there. Their rows are neither recorded
/// nor waited for here, whichever way they are read.
#[test]
fn a_declared_store_leaves_its_compactions_to_the_payer_records() {
    let compaction = |status: &str| {
        let mut data = json!({"status": status, "reason": "auto", "summary": "",
            "time": {"created": CREATED}});
        if status != "running" {
            data["tokens"] =
                json!({"input":3,"output":5,"reasoning":2,"cache":{"read":7,"write":11}});
        }
        if status == "completed" {
            data["model"] = json!({"providerID":"anthropic","id":"claude-sonnet-4"});
        }
        data
    };
    for shared in [false, true] {
        let mut f = Fixture::new();
        f.state.set_recent_steps_now_for_test(CREATED + 100);
        f.state.rebuild_recent_steps();
        let database = if shared {
            f.shared_path().join("opencode.db")
        } else {
            f.database(ONE)
        };
        let write = |id: &str, status: &str, updated| {
            insert(
                &database,
                Layout::V2,
                id,
                "compaction",
                updated,
                &compaction(status),
            );
        };
        insert(
            &database,
            Layout::V2,
            "reply",
            "assistant",
            CREATED,
            &payload(Layout::V2, true),
        );
        write("running", "running", T0);
        write("completed", "completed", T0);
        write("failed", "failed", T0);
        f.declare(vec![if shared {
            f.shared_entry(vec![Fixture::shared_session("session", false)])
        } else {
            f.entry(ONE, false)
        }]);
        f.tick(T0);
        f.tick(T0 + 1);
        assert_eq!(f.refs(), ["reply"], "shared: {shared}");
        assert_eq!(f.source.single_v2_probe().unwrap().open, 0);
        assert_eq!(
            f.runtime(),
            Some((Some(T0 + 1), false)),
            "nothing is in flight"
        );
        let session = f
            .state
            .with_conn(|conn| {
                conn.query_row(
                    "SELECT session FROM usage_event WHERE producer_ref='reply'",
                    [],
                    |row| row.get::<_, String>(0),
                )
                .map_err(|error| error.to_string())
            })
            .unwrap();
        let page =
            || crate::recent_steps::assert_managed_cache_page(&f.state, "opencode", &session);
        let before = page();
        assert_eq!(before["steps"].as_array().unwrap().len(), 1);
        assert_eq!(before["steps"][0]["step_ref"], "reply");

        // One ends and one arrives between two passes, then a new reader starts.
        rewrite(
            &database,
            Layout::V2,
            "running",
            "compaction",
            T0 + 2,
            &compaction("completed"),
        );
        write("later", "completed", T0 + 2);
        f.tick(T0 + 3);
        f.restart();
        f.tick(T0 + 4);
        f.tick(T0 + 5);
        assert_eq!(f.refs(), ["reply"], "shared: {shared}");
        assert_eq!(f.degraded(), None);
        assert_eq!(
            crate::recent_steps::assert_managed_cache_page(&f.state, "opencode", &session),
            before
        );

        // A reply initially seen in flight joins the same managed window with
        // its finish detail once the file reports that it completed.
        let late = "late-reply";
        insert(
            &database,
            Layout::V2,
            late,
            "assistant",
            T0 + 6,
            &payload(Layout::V2, false),
        );
        f.tick(T0 + 6);
        assert_eq!(f.refs(), ["reply"]);
        let mut completed = payload(Layout::V2, true);
        completed["time"] = json!({"created": CREATED + 5, "completed": CREATED + 6});
        rewrite(&database, Layout::V2, late, "assistant", T0 + 7, &completed);
        f.tick(T0 + 7);
        let advanced =
            crate::recent_steps::assert_managed_cache_page(&f.state, "opencode", &session);
        assert_eq!(advanced["steps"].as_array().unwrap().len(), 2);
        assert_eq!(advanced["steps"][1]["step_ref"], late);
        assert_eq!(advanced["steps"][1]["finish"], "stop");
    }
}

impl Fixture {
    fn shared_database(&self) -> PathBuf {
        self.shared_path().join("opencode.db")
    }

    /// Declare one shared store with these sessions; `true` for done.
    fn declare_shared(&self, sessions: &[(&str, bool)]) {
        self.declare(vec![self.shared_entry(
            sessions
                .iter()
                .map(|(session, done)| Self::shared_session(session, *done))
                .collect(),
        )]);
    }

    /// Give `session` `count` user rows named `<session>-<seq>`.
    fn fill_session(&self, session: &str, count: i64) {
        store(&self.shared_database(), Layout::V2)
            .execute(
                "WITH RECURSIVE n(i) AS (SELECT 0 UNION ALL SELECT i+1 FROM n WHERE i<?2-1)
                 INSERT INTO session_message
                 SELECT ?1||'-'||i,?1,'user',i,?3,?3,'{}' FROM n",
                params![session, count, CREATED],
            )
            .unwrap();
    }

    /// Turn a row that was read before into a call. Only a read of its session or a
    /// look over the whole store finds it.
    fn unseen_call(&self, id: &str, complete: bool, updated: i64) {
        rewrite(
            &self.shared_database(),
            Layout::V2,
            id,
            "assistant",
            updated,
            &payload(Layout::V2, complete),
        );
    }

    fn probe(&self) -> crate::refresher::opencode_follow::test_seam::Probe {
        self.source.single_v2_probe().unwrap()
    }

    fn ended(&self) -> EndedCost {
        self.source.single_ended_cost().unwrap()
    }

    /// Tick from `at` until the store is read to its end, and once more. Returns
    /// the time of the last tick.
    fn read_through(&self, mut at: i64) -> i64 {
        self.tick(at);
        while self.source.has_unread_history() {
            at += TICK;
            assert!(at < T0 + 100 * TICK, "the first read never ended");
            self.tick(at);
        }
        self.tick(at + TICK);
        at + TICK
    }

    /// Leave the shared store without the index that leads to one session's
    /// rows, so that a session that ends takes a look over the whole store.
    fn drop_session_index(&self) {
        store(&self.shared_database(), Layout::V2)
            .execute_batch("DROP INDEX session_message_session_seq_idx")
            .unwrap();
    }
}

fn covered(at: i64) -> Option<i64> {
    Some(at - WATERMARK_MARGIN_MS)
}

#[test]
fn an_ended_session_costs_the_same_in_a_store_of_any_size() {
    let measure = |others: i64| {
        let f = Fixture::new();
        for other in 0..others {
            f.fill_session(&format!("other-{other}"), 50);
        }
        f.fill_session("ending", 20);
        f.shared_call("ending", "last", true, T0);
        f.declare_shared(&[("ending", false)]);
        let at = f.read_through(T0);
        let before = f.probe();

        f.declare_shared(&[("ending", true)]);
        f.tick(at + TICK);
        let after = f.probe();
        assert_eq!(f.watermark(), covered(at + TICK));
        assert_eq!(after.read_rowid, before.read_rowid);
        let ended = f.ended();
        f.tick(at + 2 * TICK);
        assert_eq!(f.ended(), ended, "read once");
        (after.vm_steps, ended)
    };
    let (small, large) = (measure(10), measure(100));
    assert_eq!(small.1.rows, 21);
    assert_eq!(small.1, large.1);
    // A larger store has some more anchors to look at.
    assert!(large.0 <= small.0 + 200, "{small:?} {large:?}");
}

/// The row was read before it became a call, so only the read of its session can
/// find it. A look over this whole store takes many drains.
#[test]
fn a_row_that_became_a_call_later_is_recorded_when_its_session_ends() {
    use crate::refresher::opencode_follow::test_seam::set_page_limits;

    let f = Fixture::new();
    f.fill_session("ending", 2);
    f.shared_call("ending", "in-flight", false, T0);
    store(&f.shared_database(), Layout::V2)
        .execute(
            "INSERT INTO session_v2 VALUES ('ending','/work/ending','/unused')",
            [],
        )
        .unwrap();
    fill(&f.shared_database(), Layout::V2, 1_500, T0 + 1);
    f.declare_shared(&[("ending", false), ("session", false)]);
    set_page_limits(Some((100, 0)));
    let at = f.read_through(T0);
    let before = f.probe();
    assert_eq!(before.open, 1);
    f.unseen_call("ending-1", false, at + 1);
    f.tick(at + TICK);
    assert!(f.refs().is_empty());

    f.declare_shared(&[("ending", true), ("session", false)]);
    f.tick(at + 2 * TICK);
    set_page_limits(None);
    assert_eq!(f.refs(), ["ending-1", "in-flight"]);
    f.state
        .with_conn(|conn| {
            let rooted: i64 = conn
                .query_row(
                    "SELECT COUNT(*) FROM usage_event WHERE project_root='/work/ending'",
                    [],
                    |row| row.get(0),
                )
                .unwrap();
            assert_eq!(rooted, 2);
            Ok(())
        })
        .unwrap();
    assert_eq!(f.watermark(), covered(at + 2 * TICK));
    assert_eq!(f.probe().open, 0);
    assert_eq!(f.probe().read_rowid, before.read_rowid);
    assert_eq!(f.ended().rows, 3);
}

#[test]
fn a_session_that_ends_while_another_is_read_waits_and_each_row_is_read_once() {
    use crate::refresher::opencode_follow::test_seam::set_page_limits;

    let f = Fixture::new();
    f.fill_session("first", 10);
    f.fill_session("second", 3);
    f.declare_shared(&[("first", false), ("second", false)]);
    set_page_limits(Some((4, 2_000)));
    let mut at = f.read_through(T0);
    let held = f.watermark();
    f.unseen_call("first-9", true, at);
    f.unseen_call("second-2", false, at);

    let mut read = Vec::new();
    for second_done in [false, true, true, true] {
        assert_eq!(f.watermark(), held);
        f.declare_shared(&[("first", true), ("second", second_done)]);
        at += TICK;
        f.tick(at);
        assert_eq!(f.source.has_unread_history(), read.len() < 3);
        read.push(f.ended().rows);
    }
    set_page_limits(None);
    assert_eq!(read, [4, 8, 12, 13]);
    assert_eq!(f.refs(), ["first-9", "second-2"]);
    assert_eq!(f.watermark(), covered(at));
    assert_eq!(f.degraded(), None);
}

#[test]
fn a_session_that_ends_during_the_second_look_does_not_start_it_over() {
    use crate::refresher::opencode_follow::test_seam::{set_page_limits, take_faults};

    const DAY: i64 = 24 * 60 * 60 * 1_000;
    take_faults();
    let f = Fixture::new();
    fill(&f.shared_database(), Layout::V2, 1_500, T0 + 1);
    f.fill_session("ending", 2);
    f.declare_shared(&[("ending", false)]);
    set_page_limits(Some((500, 5_000)));
    let before = f.read_through(T0);
    f.unseen_call("ending-1", false, before);
    // The first look only marks what the next one covers.
    f.tick(before + DAY);
    let started = before + 2 * DAY;
    f.tick(started);
    let look = f.probe().look;
    assert_eq!((look.0, look.1), (500, 1_502), "one page of the look");

    f.declare_shared(&[("ending", true)]);
    let mut at = started + TICK;
    f.tick(at);
    assert_eq!(f.probe().look.0, 1_000);
    assert_eq!(f.refs(), ["ending-1"]);
    assert_eq!(f.watermark(), covered(at));
    while f.source.has_unread_history() {
        at += TICK;
        assert!(at < started + 10 * TICK, "the look never ended");
        f.tick(at);
        assert_eq!(f.watermark(), covered(at));
    }
    set_page_limits(None);
    assert_eq!(f.probe().look, (1_502, 1_502, Some(at)));
    assert_eq!(f.ended().rows, 2);
    assert!(take_faults().is_empty(), "the look came second");
}

/// The first page of the first read has met the call in flight.
#[test]
fn an_ended_sessions_open_call_is_no_longer_waited_for() {
    use crate::refresher::opencode_follow::test_seam::set_page_limits;

    let f = Fixture::new();
    f.shared_call("ending", "in-flight", false, T0);
    fill(&f.shared_database(), Layout::V2, 1_500, T0 + 1);
    f.declare_shared(&[("ending", false)]);
    set_page_limits(Some((100, 0)));
    f.tick(T0);
    assert_eq!((f.probe().open, f.probe().unread), (1, true));
    f.declare_shared(&[("ending", true)]);
    f.tick(T0 + TICK);
    set_page_limits(None);
    assert_eq!(f.refs(), ["in-flight"]);
    assert_eq!((f.probe().open, f.probe().unread), (0, true));
}

#[test]
fn an_ended_session_clears_an_open_call_between_hourly_lookups() {
    let f = Fixture::new();
    let old = T0 - 2 * 86_400_000;
    f.shared_call("ending", "slow", false, old);
    store(&f.shared_database(), Layout::V2)
        .execute(
            "UPDATE session_message SET data=json_remove(data,'$.tokens') WHERE id='slow'",
            [],
        )
        .unwrap();
    f.declare_shared(&[("ending", false)]);
    f.tick(T0);
    assert_eq!(f.probe().open, 1);
    // At this age ordinary ticks look only once an hour. The session's
    // final read must settle the call without help from the next lookup.
    f.unseen_call("slow", true, T0 + 1);
    f.declare_shared(&[("ending", true)]);
    f.tick(T0 + TICK);
    assert_eq!(f.refs(), ["slow"]);
    assert_eq!(f.probe().open, 0);
}

#[test]
fn an_error_while_an_ended_session_is_read_holds_the_watermark_until_it_is_read() {
    use crate::refresher::opencode_follow::test_seam::set_page_limits;

    let f = Fixture::new();
    f.fill_session("ending", 10);
    f.declare_shared(&[("ending", false)]);
    set_page_limits(Some((4, 2_000)));
    let at = f.read_through(T0);
    let held = f.watermark();
    for id in ["ending-1", "ending-5", "ending-9"] {
        f.unseen_call(id, true, at);
    }
    f.declare_shared(&[("ending", true)]);
    f.tick(at + TICK);
    assert_eq!(f.refs(), ["ending-1"]);

    f.sql(
        "CREATE TRIGGER fail_record BEFORE INSERT ON usage_event
           BEGIN SELECT RAISE(ABORT, 'injected record failure'); END;",
    );
    f.tick(at + 2 * TICK);
    assert!(f.degraded().unwrap().contains("injected record failure"));
    assert!(!f.source.has_unread_history(), "it waits for the next tick");
    assert_eq!((f.refs().len(), f.watermark()), (1, held));

    f.sql("DROP TRIGGER fail_record;");
    f.tick(at + 3 * TICK);
    assert_eq!((f.refs().len(), f.watermark()), (2, held));
    f.tick(at + 4 * TICK);
    set_page_limits(None);
    assert_eq!(f.refs(), ["ending-1", "ending-5", "ending-9"]);
    assert_eq!(f.watermark(), covered(at + 4 * TICK));
    assert_eq!(f.ended().rows, 10);
    assert_eq!(f.degraded(), None);
}

/// Nobody knows which sessions end while the roots file can't be used, so the reads
/// of that time cover none of them.
#[test]
fn a_session_that_ended_unnoticed_is_released_only_after_it_is_read() {
    use crate::refresher::opencode_follow::test_seam::set_page_limits;

    let f = Fixture::new();
    f.fill_session("ending", 6);
    f.declare_shared(&[("ending", false)]);
    set_page_limits(Some((4, 2_000)));
    let at = f.read_through(T0);
    let held = f.watermark();
    f.unseen_call("ending-5", false, at);
    fs::write(&f.roots, "{").unwrap();
    f.tick(at + TICK);
    f.declare_shared(&[("ending", true)]);
    f.tick(at + 2 * TICK);
    assert_eq!((f.refs().len(), f.watermark()), (0, held));
    f.tick(at + 3 * TICK);
    set_page_limits(None);
    assert_eq!(f.refs(), ["ending-5"]);
    assert_eq!(f.watermark(), covered(at + 3 * TICK));
}

/// Stop a drain in each of its transactions in turn. The last one is that of the
/// ended session's page.
#[test]
fn a_stop_while_an_ended_session_is_read_loses_nothing() {
    use crate::refresher::forked_copies::test_seam::after_next_page_read;
    use crate::refresher::opencode_follow::test_seam::set_page_limits;

    fn stop_in_transaction(earlier: usize, stop: Arc<AtomicBool>) {
        after_next_page_read(move || {
            if earlier == 0 {
                stop.store(true, Ordering::Relaxed);
            } else {
                stop_in_transaction(earlier - 1, stop);
            }
        });
    }

    let f = Fixture::new();
    f.fill_session("ending", 6);
    f.declare_shared(&[("ending", false)]);
    set_page_limits(Some((4, 2_000)));
    let mut at = f.read_through(T0);
    let held = f.watermark();
    f.unseen_call("ending-1", true, at);
    f.unseen_call("ending-5", true, at);
    f.declare_shared(&[("ending", true)]);
    at += TICK;
    f.tick(at);
    assert_eq!(f.refs(), ["ending-1"]);
    let mut stops = 0;
    loop {
        at += TICK;
        let stop = Arc::new(AtomicBool::new(false));
        stop_in_transaction(stops, stop.clone());
        let result = f.source.drain(&f.state, at, &stop);
        if !stop.load(Ordering::Relaxed) {
            assert_eq!(result.unwrap(), None);
            break;
        }
        assert!(matches!(result, Err(SourceDrainError::Stopped)), "{stops}");
        assert_eq!(f.refs(), ["ending-1"], "{stops}");
        assert_eq!(f.watermark(), held, "{stops}");
        assert_eq!(f.ended().rows, 4, "{stops}");
        stops += 1;
    }
    set_page_limits(None);
    assert!(stops > 0);
    assert_eq!(f.refs(), ["ending-1", "ending-5"]);
    assert_eq!(f.ended().rows, 6);
    assert_eq!(f.watermark(), covered(at));
}

/// Rows that were read before the restart come back only with their session.
#[test]
fn all_ended_sessions_are_read_alone_after_a_start() {
    let mut f = Fixture::new();
    f.fill_session("known", 3);
    f.fill_session("ending", 2);
    f.fill_session("active", 5);
    f.declare_shared(&[("known", true), ("ending", false), ("active", false)]);
    let at = f.read_through(T0) + TICK;
    let held = f.watermark();
    f.source.save_position(&f.state).unwrap();
    f.unseen_call("known-1", true, at);
    f.unseen_call("ending-1", false, at);
    f.unseen_call("active-1", true, at);
    f.restart();
    assert_eq!(f.watermark(), held);
    f.declare_shared(&[("known", true), ("ending", true), ("active", false)]);
    f.tick(at);
    assert_eq!(f.refs(), ["ending-1", "known-1"]);
    assert_eq!((f.ended().rows, f.probe().read_rowid), (5, 10));
    assert_eq!(f.watermark(), covered(at));
}

#[test]
fn an_ended_session_takes_a_look_over_the_store_where_reading_it_alone_proves_nothing() {
    for cause in ["both layouts", "no index"] {
        let f = Fixture::new();
        f.fill_session("ending", 2);
        f.declare_shared(&[("ending", false)]);
        let at = f.read_through(T0) + TICK;
        f.unseen_call("ending-1", false, at);
        match cause {
            "both layouts" => drop(store(&f.shared_database(), Layout::V1)),
            _ => f.drop_session_index(),
        }
        f.declare_shared(&[("ending", true)]);
        f.tick(at);
        assert_eq!(f.ended().pages, 0, "{cause}");
        assert_eq!(f.refs(), ["ending-1"], "{cause}");
        assert_eq!(f.watermark(), covered(at), "{cause}");
    }
}

/// A random history of chats in two equal stores. One lacks the index, so its
/// ended chats take looks over the whole store; the other's are read alone. Whenever a store's
/// watermark covers a chat, all calls of the chat are in its ledger, and in the
/// end both ledgers hold the same.
#[test]
fn ended_sessions_are_recorded_like_in_a_look_over_the_store() {
    use crate::refresher::opencode_follow::test_seam::set_page_limits;

    /// Short enough that no second look finds what reading a chat missed.
    const STEP: i64 = 5_000;

    struct Rng(u64);
    impl Rng {
        fn below(&mut self, bound: usize) -> usize {
            // SplitMix64.
            self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
            let mut z = self.0;
            z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
            z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
            usize::try_from((z ^ (z >> 31)) % u64::try_from(bound).unwrap()).unwrap()
        }
    }

    #[derive(Clone)]
    struct Row {
        id: String,
        seq: i64,
        kind: &'static str,
        updated: Value,
        data: String,
        /// It can still change.
        open: bool,
        billed: bool,
    }

    #[derive(Default)]
    struct Chat {
        name: String,
        rows: Vec<Row>,
        imported_through: Option<i64>,
        managed: bool,
        done_at: Option<i64>,
    }

    fn write(row: &mut Row, kind: usize, at: i64) {
        let mut data = payload(Layout::V2, true);
        data["time"] = json!({"created": at - 5, "completed": at});
        (row.kind, row.open, row.billed) = ("assistant", false, true);
        row.updated = json!(at);
        match kind {
            0 => (row.kind, row.open, row.billed, data) = ("user", true, false, json!({})),
            1 => {
                data["time"]["completed"] = Value::Null;
                row.open = true;
            }
            2 => {
                data["time"]["completed"] = Value::Null;
                data["tokens"] = Value::Null;
                (row.open, row.billed) = (true, false);
            }
            3 => {
                (row.kind, row.billed) = ("compaction", false);
                data["status"] = json!("completed");
            }
            4 => {
                data["model"] = Value::Null;
                row.billed = false;
            }
            5 => {
                row.updated = json!("not a time");
                row.billed = false;
            }
            _ => {}
        }
        row.data = data.to_string();
    }

    fn save(stores: &[Fixture; 2], chat: &str, row: &Row) {
        for f in stores {
            let conn = Connection::open(f.shared_database()).unwrap();
            conn.pragma_update(None, "synchronous", "OFF").unwrap();
            let updated = match &row.updated {
                Value::String(text) => rusqlite::types::Value::Text(text.clone()),
                number => rusqlite::types::Value::Integer(number.as_i64().unwrap()),
            };
            conn.execute(
                "INSERT INTO session_message VALUES (?1,?2,?3,?4,?5,?6,?7)
                 ON CONFLICT(id) DO UPDATE SET type=excluded.type,
                     time_updated=excluded.time_updated,data=excluded.data",
                params![row.id, chat, row.kind, row.seq, CREATED, updated, row.data],
            )
            .unwrap();
        }
    }

    let ledger =
        |f: &Fixture| -> Vec<String> {
            f.state
                .with_conn(|conn| {
                    let mut lines = Vec::new();
                    for sql in [
                    "SELECT json_array(e.producer_ref,e.session,e.work_class,e.runner,e.provider,
                         e.model,e.occurred_at_ms,e.charge_basis,e.auth_selection,e.account_ref,
                         d.finish,m.role,m.source,m.quantity_units)
                     FROM usage_event e JOIN measurement m USING(event_key)
                     LEFT JOIN step_detail d USING(event_key) ORDER BY 1",
                    "SELECT json_array(locator,reason) FROM set_aside_record ORDER BY 1",
                    "SELECT json_array(COUNT(*)) FROM rejected_delivery",
                ] {
                    let mut statement = conn.prepare(sql).unwrap();
                    let rows = statement.query_map([], |row| row.get::<_, String>(0)).unwrap();
                    lines.extend(rows.map(Result::unwrap));
                }
                    Ok(lines)
                })
                .unwrap()
        };

    set_page_limits(Some((7, 2_000)));
    let (mut copies, mut waits, mut set_aside) = (0, 0, 0);
    for seed in if cfg!(windows) { 0..4 } else { 0..24 } {
        let mut rng = Rng(seed);
        let stores = [Fixture::new(), Fixture::new()];
        for f in &stores {
            drop(store(&f.shared_database(), Layout::V2));
        }
        stores[1].drop_session_index();
        let mut chats: Vec<Chat> = Vec::new();
        let mut payers: Vec<(String, String, i64)> = Vec::new();
        let mut next_id = 0;
        let mut at = T0;
        for step in 0..200 {
            assert!(
                step < 199,
                "seed {seed}: a watermark never covered every chat"
            );
            let ending = step >= 25;
            at += STEP;
            if !ending {
                for _ in 0..1 + rng.below(4) {
                    let active: Vec<usize> = (0..chats.len())
                        .filter(|chat| chats[*chat].done_at.is_none())
                        .collect();
                    if active.is_empty() || rng.below(5) == 0 {
                        let mut chat = Chat {
                            name: format!("chat-{}", chats.len()),
                            managed: rng.below(3) == 0,
                            ..Chat::default()
                        };
                        if !chats.is_empty() && rng.below(2) == 0 {
                            let original = &chats[rng.below(chats.len())];
                            chat.imported_through = original.rows.last().map(|row| row.seq);
                            for row in &original.rows {
                                next_id += 1;
                                let mut copy = row.clone();
                                copy.id = format!("m-{next_id}");
                                (copy.open, copy.billed) = (false, false);
                                save(&stores, &chat.name, &copy);
                                chat.rows.push(copy);
                            }
                            copies += 1;
                        }
                        if chat.managed {
                            for f in &stores {
                                f.sql(&format!("INSERT INTO thalamus_payer_session VALUES ('opencode','{}','owner',0)", chat.name));
                            }
                        }
                        chats.push(chat);
                        continue;
                    }
                    let index = active[rng.below(active.len())];
                    let chat = &mut chats[index];
                    let changeable: Vec<usize> = (0..chat.rows.len())
                        .filter(|row| chat.rows[*row].open)
                        .collect();
                    // A user row can become a call after it was read.
                    let row = if !changeable.is_empty() && rng.below(2) == 0 {
                        changeable[rng.below(changeable.len())]
                    } else {
                        next_id += 1;
                        chat.rows.push(Row {
                            id: format!("m-{next_id}"),
                            // Numbers may have gaps.
                            seq: chat.rows.last().map_or(0, |row| row.seq + 1)
                                + i64::try_from(rng.below(2)).unwrap(),
                            kind: "user",
                            updated: Value::Null,
                            data: String::new(),
                            open: true,
                            billed: false,
                        });
                        chat.rows.len() - 1
                    };
                    let kind = if rng.below(3) == 0 { 0 } else { rng.below(9) };
                    let row = &mut chat.rows[row];
                    write(row, kind, at);
                    save(&stores, &chat.name, row);
                }
            }
            for chat in &mut chats {
                if chat.done_at.is_none() && (ending || rng.below(12) == 0) {
                    chat.done_at = Some(at);
                    for row in chat.rows.iter().filter(|row| row.billed && chat.managed) {
                        let delay = STEP * i64::try_from(rng.below(6)).unwrap();
                        payers.push((chat.name.clone(), row.id.clone(), at + delay));
                    }
                }
            }
            let sessions: Vec<Value> = chats
                .iter()
                .map(|chat| {
                    let mut session = Fixture::shared_session(&chat.name, chat.done_at.is_some());
                    session["owner_principal"] = json!(format!("owner of {}", chat.name));
                    if let Some(through) = chat.imported_through {
                        session["imported_through_seq"] = json!(through);
                    }
                    session
                })
                .collect();
            for f in &stores {
                for (session, step, _) in payers.iter().filter(|(_, _, due)| *due <= at) {
                    f.sql(&format!(
                        "INSERT INTO thalamus_payer_record
                         (attempt_id,seq,incarnation,harness,session,request_kind,step_ref,
                          recorded_at_ms,provider,model,charge_basis,auth_selection,account_ref)
                         VALUES ('{step}',1,'first','opencode','{session}','main','{step}',{at},
                                 'anthropic','claude-sonnet-4','metered_api','login','account')"
                    ));
                }
                f.declare(vec![f.shared_entry(sessions.clone())]);
                f.tick(at);
                assert_eq!(f.degraded(), None, "seed {seed}, step {step}");
                let refs: HashSet<String> = f.refs().into_iter().collect();
                let watermark = f.watermark();
                for chat in &chats {
                    if chat.done_at.is_some_and(|done| Some(done) <= watermark) {
                        for row in chat.rows.iter().filter(|row| row.billed) {
                            assert!(
                                refs.contains(&row.id),
                                "seed {seed}, step {step}: {} is covered without {}",
                                chat.name,
                                row.id
                            );
                        }
                    }
                }
            }
            waits += usize::from(stores[0].state.payer_waiting().get(SOURCE_KEY) != Some(&0));
            payers.retain(|(_, _, due)| *due > at);
            if ending && stores.iter().all(|f| f.watermark() >= Some(T0 + 26 * STEP)) {
                break;
            }
        }
        assert!(stores[0].ended().rows > 0, "seed {seed}");
        assert_eq!(stores[1].ended().rows, 0, "seed {seed}");
        let expected = ledger(&stores[1]);
        assert_eq!(ledger(&stores[0]), expected, "seed {seed}");
        let billed: HashSet<&String> = chats
            .iter()
            .flat_map(|chat| chat.rows.iter().filter(|row| row.billed))
            .map(|row| &row.id)
            .collect();
        assert_eq!(
            stores[0].refs().iter().collect::<HashSet<_>>(),
            billed,
            "seed {seed}"
        );
        set_aside += expected
            .iter()
            .filter(|line| line.contains("session_message:"))
            .count();
    }
    set_page_limits(None);
    assert!(copies > 0 && waits > 0 && set_aside > 0);
}
