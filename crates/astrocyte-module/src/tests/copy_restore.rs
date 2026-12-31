use super::*;
use cortexkit_restore::answer::codes;
use cortexkit_restore::folder::{Restored, RestoredStatus};
use rusqlite::types::Value as SqlValue;
use std::fs;

const OLD_COMPUTER: &str = "00000000000000000000000000000001";
const NEW_COMPUTER: &str = "00000000000000000000000000000002";

fn start_at(path: &Path) -> Arc<SharedState> {
    let state = open_state_at_store(path.to_str().unwrap()).unwrap();
    astrocyte_module::hydrate_startup(&state);
    state
}

fn marker() -> Value {
    json!({
        "format": "engram-restore/v1", "module": "astrocyte", "this_computer": false,
        "entries": [{"id": "astrocyte/store", "path": "not-the-store", "to": "store.db",
                     "to_is": "file", "future": {}}],
        "restored_at_ms": 1_798_400_000_000_i64, "future": [1, 2, 3]
    })
}

fn write_marker(path: &Path, marker: &Value) {
    fs::write(path, serde_json::to_vec(marker).unwrap()).unwrap();
}

fn assert_refusal(home: &Path, code: &str) {
    assert!(home.join("restored.json").is_file());
    assert_eq!(
        Restored::status(home).unwrap(),
        RestoredStatus::Refused { code: code.into() }
    );
}

#[test]
fn copy_restore_rejects_foreign_sqlite_before_migration() {
    let home = tempfile::tempdir().unwrap();
    let store = home.path().join("store.db");
    let conn = rusqlite::Connection::open(&store).unwrap();
    conn.execute_batch(
        "CREATE TABLE foreign_ledger(value TEXT); INSERT INTO foreign_ledger VALUES ('keep');",
    )
    .unwrap();
    drop(conn);
    write_marker(&home.path().join("restored.json"), &marker());

    let error = open_state_at_store(store.to_str().unwrap())
        .err()
        .expect("startup migrated foreign SQLite as a new Spending Tracker ledger");
    assert!(
        error.to_string().contains("read restored store schema"),
        "{error}"
    );
    assert_refusal(home.path(), codes::FOLDER_UNREADABLE);
    let conn = rusqlite::Connection::open(&store).unwrap();
    assert_eq!(
        conn.query_row(
            "SELECT count(*) FROM sqlite_schema WHERE type='table' AND name='usage_event'",
            [],
            |row| row.get::<_, i64>(0)
        )
        .unwrap(),
        0
    );
    assert_eq!(
        conn.query_row("SELECT value FROM foreign_ledger", [], |row| row
            .get::<_, String>(0))
            .unwrap(),
        "keep"
    );
}

fn start_source(path: &Path) -> Arc<SharedState> {
    let state = start_at(path);
    state
        .with_conn(|conn| {
            conn.execute_batch(
                "INSERT INTO ledger_computer(since_ms,computer)
                 VALUES (10,'00000000000000000000000000000001');
                 INSERT INTO budget_card(card_id,request_id,hold_request_id,scope,scope_id,
                     period_kind,period_start_ms,limit_nanos,estimated_nanos,created_at_ms,
                     sent_state,state,answered_at_ms,elicitation_id) VALUES
                    ('draft','draft','draft','overall','overall','day',0,20,21,10,'unsent','pending',NULL,NULL),
                    ('filed','filed','filed','overall','overall','day',0,20,21,10,'sent','pending',NULL,'el_old'),
                    ('yes','yes','yes','overall','overall','day',0,20,21,10,'sent','approved',11,'el_yes'),
                    ('old','old','old','overall','overall','day',0,20,21,10,'sent','abandoned',NULL,'el_old'),
                    ('no','no','no','overall','overall','day',0,20,21,10,'sent','denied',12,'el_no');",
            )
            .map_err(|error| error.to_string())
        })
        .unwrap();
    state
}

type CardState = (String, String, Option<i64>, Option<String>);

fn cards(state: &SharedState) -> Vec<CardState> {
    state.with_budget_ledger(|ledger, _, _| {
        ledger
            .cards()
            .values()
            .map(|card| {
                (
                    card.card_id.clone(),
                    card.state.clone(),
                    card.answered_at_ms,
                    card.elicitation_id.clone(),
                )
            })
            .collect()
    })
}

fn seed_ledger(state: &SharedState, historical_path: &Path) {
    state.with_conn(|conn| {
        let seed = || -> rusqlite::Result<()> {
            conn.execute_batch(
                "INSERT INTO usage_event(event_id,producer,producer_ref,charge_basis,occurred_at_ms,recorded_at_ms)
                 VALUES ('call','fixture','call','metered_api',10,11);
                 INSERT INTO measurement(event_key,role,unit,kind,source,quantity_units,quantity_exponent)
                 SELECT event_key,'input','token','billed','producer',123,0 FROM usage_event;
                 UPDATE usage_event SET pricing_generation=1,currency='USD' WHERE event_id='call';
                 INSERT INTO priced_charge(event_key,role,unit,pricing_generation,outcome,charge_basis,basis_covered,currency,
                     charge_nanos,rate_units,rate_exponent,floor_state,catalog_source,resolved_at_ms,catalog_entry,origin,recorded_at_ms)
                 SELECT event_key,'input','token',1,'priced','metered_api',0,'USD',123,1,9,
                     'none','fixture',12,'{}','pricing_pass',12 FROM usage_event;
                 INSERT INTO budget_hold(request_id,hold_id,placed_at_ms,last_granted_at_ms) VALUES ('spent','hold',10,10);
                 INSERT INTO budget_increment(request_id,hold_request_id,estimated_nanos,granted_at_ms) VALUES ('spent','spent',150,10);
                 INSERT INTO budget_event_link(event_id,request_id,linked_at_ms) SELECT event_key,'spent',11 FROM usage_event;
                 INSERT INTO spend_limit_event(cursor,at_ms,scope,scope_id,period_kind,period_start_ms,limit_nanos,spent_nanos,
                     resets_at_ms,decision,request_id,spender_module) VALUES (19,10,'overall','overall','day',0,100,123,1000,'refuse','limit','fixture');
                 INSERT INTO thalamus_payer_cursor(singleton,incarnation,through_seq) VALUES (1,'original',5);
                 INSERT INTO thalamus_payer_record(attempt_id,seq,incarnation,harness,session,request_kind,recorded_at_ms,provider,model,auth_selection)
                 VALUES ('attempt',5,'original','pi','session','model',10,'fixture','fixture','direct');
                 INSERT INTO read_watermark VALUES ('fixture',10,11);
                 UPDATE sqlite_sequence SET seq=4102444800000 WHERE name='step_feed';
                 UPDATE sqlite_sequence SET seq=19 WHERE name='spend_limit_event';",
            )?;
            conn.execute("INSERT INTO opencode_position(source_key,store_path,layout,read_rowid,anchors,open,look_from,look_through,reader_version)
                          VALUES ('opencode-thalamus',?1,'opencode-2',9,'[[9,\"message-9\"]]','{}',0,9,1)",
                         [historical_path.to_str().unwrap()])?;
            Ok(())
        };
        seed().map_err(|error| error.to_string())
    }).unwrap();
}

fn evidence(state: &SharedState) -> Vec<Vec<SqlValue>> {
    [
        "usage_event",
        "measurement",
        "priced_charge",
        "spend_limit_event",
        "budget_hold",
        "budget_increment",
        "budget_event_link",
        "opencode_position",
        "thalamus_payer_cursor",
        "thalamus_payer_record",
    ]
    .into_iter()
    .map(|table| {
        state
            .with_conn(|conn| {
                let read = || -> rusqlite::Result<Vec<SqlValue>> {
                    let mut query = conn.prepare(&format!("SELECT * FROM {table}"))?;
                    let columns = query.column_count();
                    query.query_row([], |row| (0..columns).map(|i| row.get(i)).collect())
                };
                read().map_err(|error| error.to_string())
            })
            .unwrap()
    })
    .collect()
}

fn restore_command_run(store: &Path, handoff: Option<&Path>, undo: &Path) -> String {
    let phase = if handoff.is_some() { "place" } else { "undo" };
    restore_call(store, handoff, undo, phase).code
}

fn restore_call(
    store: &Path,
    handoff: Option<&Path>,
    undo: &Path,
    phase: &str,
) -> cortexkit_restore::answer::Answer {
    use cortexkit_restore::{answer::Answer, folder::restore_json_sha256, plan::Plan};

    let mut args = Vec::<std::ffi::OsString>::new();
    let mut plan = Plan::default();
    plan.backup.commit_hash = "1".repeat(64);
    let mut step = json!({
        "module":"astrocyte", "phase":phase, "undo":undo, "storage":{
            "module_id":"astrocyte", "storage_namespace":"default", "isolation":{"kind":"module"},
            "backend":{"backend":"sqlite","path":store}
        }
    });
    if let Some(handoff) = handoff {
        args.push(handoff.as_os_str().to_owned());
        if phase == "check" {
            args.push("--check".into());
        }
        step["folder"] = json!(handoff);
        step["document_sha256"] = json!(restore_json_sha256(handoff).unwrap());
    } else if phase == "here" {
        args.push("--here".into());
    } else {
        args.extend(["--undo".into(), undo.as_os_str().to_owned()]);
    }
    args.extend(["--run".into(), "rr_1234".into(), "--json".into()]);
    let reply = json!({
        "op":"restore.run", "state":"running", "run":"rr_1234", "confirmed_at_ms":1,
        "plan_sha256":plan.canonical_digest().unwrap(), "plan":plan, "step":step
    });
    let mut stdout = Vec::new();
    let mut stderr = Vec::new();
    let status = astrocyte_module::restore_check::command(
        args.into_iter(),
        |id| {
            assert_eq!(id, "rr_1234");
            Some(reply.clone())
        },
        &mut stdout,
        &mut stderr,
    )
    .unwrap();
    assert!(stderr.is_empty());
    let line = stdout
        .rsplit(|byte| *byte == b'\n')
        .find(|line| !line.is_empty())
        .unwrap();
    let answer: Answer = serde_json::from_slice(line).unwrap();
    assert_eq!(
        status,
        std::process::ExitCode::from(u8::try_from(answer.result.exit_code()).unwrap()),
        "{answer:?}"
    );
    answer
}

#[cfg(any(unix, windows))]
fn directory_alias(target: &Path, alias: &Path) {
    #[cfg(unix)]
    std::os::unix::fs::symlink(target, alias).unwrap();
    #[cfg(windows)]
    {
        // A junction does not require the symlink privilege on Windows.
        let output = std::process::Command::new("cmd.exe")
            .args(["/d", "/c", "mklink", "/j"])
            .arg(alias)
            .arg(target)
            .output()
            .unwrap();
        assert!(output.status.success(), "{output:?}");
    }
}

#[cfg(any(unix, windows))]
#[test]
fn restore_command_follows_layout_aliases_but_keeps_service_spellings() {
    for data_is_link in [false, true] {
        // Use the temporary path as returned: on macOS it can itself name an
        // ancestor through /var, before the aliases made by the test.
        let root = tempfile::tempdir().unwrap();
        let real = root.path().join("real-layout");
        let layout = root.path().join("layout");
        let data = real.join("data");
        let physical_store = data.join("store.db");
        let data_link = root.path().join("data-link");
        let store = if data_is_link {
            data_link.join("store.db")
        } else {
            layout.join("data/store.db")
        };
        let physical_undo = real.join("undo");
        let undo = layout.join("undo");
        let handoff = layout.join("handoff");
        fs::create_dir_all(&real).unwrap();
        subc_os::create_private_directory_exclusive(&physical_undo).unwrap();
        drop(start_at(&physical_store));
        let old_bytes = fs::read(&physical_store).unwrap();
        directory_alias(&real, &layout);
        if data_is_link {
            directory_alias(&data, &data_link);
        }

        let source = real.join("source").join("store.db");
        drop(start_source(&source));
        fs::create_dir_all(handoff.join("entry")).unwrap();
        let source_bytes = fs::read(source).unwrap();
        fs::write(handoff.join("entry/ledger.db"), &source_bytes).unwrap();
        write_marker(
            &handoff.join("restore.json"),
            &json!({
                "format":"engram-restore/v1", "module":"astrocyte", "undo":undo,
                "entries":[{"id":"astrocyte/store", "path":"entry", "to":"store.db", "to_is":"file"}]
            }),
        );

        let descriptor = storage_descriptor_at_store(physical_store.to_str().unwrap());
        let held = cortexkit_store::acquire_store_lease(&descriptor).unwrap();
        assert_eq!(
            restore_call(&store, Some(&handoff), &undo, "check").code,
            "in_use"
        );
        drop(held);
        assert_eq!(restore_call(&store, None, &undo, "here").code, "nothing");
        let checked = restore_call(&store, Some(&handoff), &undo, "check");
        assert_eq!(checked.code, "would_place");
        assert_eq!(checked.undo.as_deref(), Some(undo.as_path()));
        assert_eq!(fs::read(&physical_store).unwrap(), old_bytes);
        let placed = restore_call(&store, Some(&handoff), &undo, "place");
        assert_eq!(placed.code, "placed");
        assert_eq!(placed.undo.as_deref(), Some(undo.as_path()));
        assert_eq!(fs::read(&physical_store).unwrap(), source_bytes);
        assert_eq!(fs::read(physical_undo.join("store.db")).unwrap(), old_bytes);
        let marker = Restored::take(&data).unwrap().unwrap();
        assert_eq!(marker.handoff.undo.as_deref(), undo.to_str());

        let state = start_at(&store);
        assert!(!data.join("restored.json").exists());
        assert!(cards(&state)
            .iter()
            .any(|card| card.0 == "filed" && card.1 == "abandoned"));
        drop(state);
        let new_bytes = fs::read(&physical_store).unwrap();
        assert_eq!(restore_command_run(&store, None, &undo), "undone");
        assert_eq!(fs::read(&physical_store).unwrap(), old_bytes);
        assert_eq!(
            fs::read(physical_undo.join("taken-back/store.db")).unwrap(),
            new_bytes
        );
        assert_eq!(
            fs::read(handoff.join("entry/ledger.db")).unwrap(),
            source_bytes
        );
        assert_eq!(
            restore_call(&store, None, &undo, "here").code,
            "spending_history_here"
        );

        // A junction or symlink used as an ancestor is allowed, but the same
        // object cannot be used as the named handoff or undo folder itself.
        assert_eq!(
            restore_call(&store, None, &layout, "undo").code,
            "folder_unreadable"
        );
        #[cfg(unix)]
        for alias in [&layout, &data_link]
            .into_iter()
            .filter(|path| path.is_symlink())
        {
            fs::remove_file(alias).unwrap();
        }
        #[cfg(windows)]
        for alias in [&layout, &data_link]
            .into_iter()
            .filter(|path| path.is_dir())
        {
            fs::remove_dir(alias).unwrap();
        }
    }
}

#[test]
fn copy_restore_first_start_cannot_serve_without_ack_and_retries_the_same_boundary() {
    let root = tempfile::tempdir().unwrap();
    let store = root.path().join("store.db");
    let state = start_at(&store);
    astrocyte_module::ops::dispatch(
        &state,
        "spend.event.ingest",
        json!({
            "producer":"magic-context", "producer_ref":"already-in-the-backup"
        }),
    )
    .unwrap();
    drop(state);
    let path = root.path().join("restored.json");
    let saved = root.path().join("marker-saved.json");
    write_marker(&path, &marker());
    let result = open_state_at_store_before_ack(store.to_str().unwrap(), || {
        fs::rename(&path, &saved).unwrap();
        fs::create_dir(&path).unwrap();
    });
    let error = result
        .err()
        .expect("a start that did not acknowledge the restore must not serve");
    assert!(
        error.to_string().contains("remove restore marker"),
        "{error}"
    );
    let inspect = || {
        rusqlite::Connection::open(&store)
            .unwrap()
            .query_row(
                "SELECT last_event_key,(SELECT count(*) FROM usage_event),
                    (SELECT count(*) FROM restore_takeover) FROM restore_takeover WHERE id=1",
                [],
                |row| {
                    Ok((
                        row.get::<_, i64>(0)?,
                        row.get::<_, i64>(1)?,
                        row.get::<_, i64>(2)?,
                    ))
                },
            )
            .unwrap()
    };
    let before = inspect();
    assert_eq!(before, (1, 1, 1));
    fs::remove_dir(&path).unwrap();
    fs::rename(&saved, &path).unwrap();
    let state = start_at(&store);
    assert_eq!(inspect(), before);
    assert!(!path.exists());
    astrocyte_module::ops::dispatch(
        &state,
        "spend.event.ingest",
        json!({
            "producer":"magic-context", "producer_ref":"after-takeover"
        }),
    )
    .unwrap();
    drop(state);
    write_marker(&path, &marker());
    drop(start_at(&store));
    assert_eq!(inspect(), (2, 2, 1));
}

#[test]
fn restore_command_real_first_start_and_refresher_carry_post_restore_calls_only_once() {
    use std::{
        sync::atomic::{AtomicBool, Ordering},
        time::{Duration, Instant},
    };

    let root = tempfile::tempdir().unwrap();
    let data = root.path().join("data");
    let store = data.join("store.db");
    let handoff = root.path().join("handoff");
    let undo = root.path().join("undo");
    let retry = root.path().join("retry");
    for folder in [&undo, &retry] {
        subc_os::create_private_directory_exclusive(folder).unwrap();
    }
    fs::create_dir_all(handoff.join("entry")).unwrap();
    drop(start_at(&store));

    let ingest = |state: &SharedState, producer: &str, reference: &str| {
        astrocyte_module::ops::dispatch(state, "spend.event.ingest", json!({
            "producer":producer,"producer_ref":reference,"occurred_at_ms": 1_798_400_000_000_i64,
            "charge_basis":"metered_api","account_ref":"account","auth_selection":"key",
            "budget_request_id":"request","owner":{"agent_id":"agent"},
            "measurements":[{"role":"input","unit":"token","kind":"billed","source":"producer",
                             "quantity_units":7,"quantity_exponent":0}]
        })).unwrap();
    };
    let source = root.path().join("source/store.db");
    let backup = start_at(&source);
    ingest(&backup, "plexus", "backup");
    drop(backup);
    fs::copy(source, handoff.join("entry/ledger.db")).unwrap();
    write_marker(
        &handoff.join("restore.json"),
        &json!({
            "format":"engram-restore/v1", "module":"astrocyte",
            "entries":[{"id":"astrocyte/store", "path":"entry", "to":"store.db", "to_is":"file"}]
        }),
    );
    assert_eq!(restore_command_run(&store, Some(&handoff), &undo), "placed");
    let restored = start_at(&store);
    ingest(&restored, "magic-context", "memory");
    ingest(&restored, "plexus", "search");
    ingest(&restored, "broca", "runner");
    ingest(&restored, "colliculus", "media");
    ingest(&restored, "codex", "own-transcript");
    drop(restored);

    assert_eq!(restore_command_run(&store, None, &undo), "undone");
    for phase in ["check", "place", "here"] {
        let folder = (phase != "here").then_some(handoff.as_path());
        assert_eq!(
            restore_call(&store, folder, &retry, phase).code,
            "spending_history_here"
        );
    }
    let old = start_at(&store);
    let verdict = astrocyte_module::ops::dispatch(&old, "restore.here", json!({})).unwrap();
    assert_eq!(verdict["refused"]["code"], "spending_history_here");
    let verify = |state: &SharedState, expected: &[&str]| {
        state
            .with_conn(|db| {
                let mut query = db
                    .prepare("SELECT producer_ref FROM usage_event ORDER BY producer_ref")
                    .unwrap();
                let calls = query
                    .query_map([], |row| row.get::<_, String>(0))
                    .unwrap()
                    .collect::<Result<Vec<_>, _>>()
                    .unwrap();
                assert_eq!(calls, expected);
                Ok(())
            })
            .unwrap();
    };
    verify(&old, &[]);
    let refresh = |old: &Arc<SharedState>| {
        let stop = Arc::new(AtomicBool::new(false));
        let refresher =
            astrocyte_module::start_refresher(Arc::clone(old), Arc::clone(&stop)).unwrap();
        let deadline = Instant::now() + Duration::from_secs(10);
        while data.join("undone.json").exists() && Instant::now() < deadline {
            std::thread::sleep(Duration::from_millis(10));
        }
        stop.store(true, Ordering::Relaxed);
        refresher.join().unwrap().unwrap();
        assert!(!data.join("undone.json").exists());
    };
    refresh(&old);
    verify(&old, &["memory", "search"]);
    drop(old);
    assert_eq!(restore_command_run(&store, None, &undo), "undone");
    assert!(data.join("undone.json").exists());
    let old = start_at(&store);
    refresh(&old);
    verify(&old, &["memory", "search"]);
}

#[test]
fn restore_command_old_handoff_migrates_on_first_start_and_undo_recovers_without_the_handoff() {
    let root = tempfile::tempdir().unwrap();
    let path = root.path().canonicalize().unwrap();
    let data = path.join("data");
    let store = data.join("store.db");
    let handoff = path.join("handoff");
    let source = handoff.join("entry").join("ledger.db");
    let undo = path.join("undo");
    subc_os::create_private_directory_exclusive(&undo).unwrap();
    drop(start_at(&store));
    let old_descriptor = storage_descriptor_at_store(store.to_str().unwrap());
    let old = open_sqlite(&old_descriptor).unwrap();
    old.with_conn_fenced(|_| Ok(())).unwrap();
    let old_epoch = old.epoch();
    drop(old);
    let old_bytes = fs::read(&store).unwrap();
    let lease = fs::read_dir(&data)
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .find(|path| path.extension().is_some_and(|ext| ext == "lease"))
        .unwrap();
    let lease_epoch = || {
        fs::read_to_string(&lease)
            .unwrap()
            .trim()
            .parse::<u64>()
            .unwrap()
    };

    let source_descriptor = storage_descriptor_at_store(source.to_str().unwrap());
    for _ in 0..(old_epoch + 5) {
        drop(cortexkit_store::acquire_store_lease(&source_descriptor).unwrap());
    }
    let new = open_sqlite(&source_descriptor).unwrap();
    new.with_conn(|db| db.execute_batch("PRAGMA foreign_keys=OFF"))
        .unwrap();
    let latest = MIGRATIONS.last().unwrap().version;
    let previous = MIGRATIONS.partition_point(|migration| migration.version < latest);
    let prior = new
        .migrate("astrocyte", &MIGRATIONS[..previous])
        .unwrap()
        .recorded;
    assert!(prior < latest);
    new.with_conn_fenced(|tx| {
        tx.execute_batch(
            "INSERT INTO budget_card(card_id,request_id,hold_request_id,scope,scope_id,
                 period_kind,period_start_ms,limit_nanos,estimated_nanos,created_at_ms,
                 sent_state,state,elicitation_id)
             VALUES ('source','source','source','overall','overall','day',0,20,21,10,'sent','pending','old_id')",
        )
    }).unwrap();
    let new_epoch = new.epoch();
    drop(new);
    // The entry must hold just the backed-up database, not the source's lease.
    let exported_dir = handoff.join("exported");
    fs::create_dir(&exported_dir).unwrap();
    fs::copy(&source, exported_dir.join("ledger.db")).unwrap();
    write_marker(
        &handoff.join("restore.json"),
        &json!({
            "format":"engram-restore/v1", "module":"astrocyte", "run":"backup",
            "entries":[{"id":"astrocyte/store", "path":"exported", "to":"store.db", "to_is":"file"}]
        }),
    );
    assert_eq!(restore_command_run(&store, Some(&handoff), &undo), "placed");
    let pending = Restored::take(&data).unwrap().unwrap();
    assert_eq!(pending.handoff.undo.as_deref(), undo.to_str());
    assert!(pending.handoff.entries[0].digest.is_none());
    assert!(pending.handoff.entries[0].formats.is_empty());
    assert!(
        lease_epoch() < new_epoch,
        "placement itself must not move or lower the lease"
    );

    let state = start_at(&store);
    assert!(!data.join("restored.json").exists());
    state
        .with_conn(|conn| {
            let version = conn
                .query_row(
                    "SELECT max(version) FROM cortexkit_schema_version WHERE namespace='astrocyte'",
                    [],
                    |row| row.get::<_, u32>(0),
                )
                .unwrap();
            assert_eq!(version, latest);
            let card = conn
                .query_row(
                    "SELECT state,elicitation_id FROM budget_card WHERE card_id='source'",
                    [],
                    |row| Ok((row.get::<_, String>(0)?, row.get::<_, Option<String>>(1)?)),
                )
                .unwrap();
            assert_eq!(card, ("abandoned".into(), None));
            Ok(())
        })
        .unwrap();
    drop(state);
    // Windows lets nobody read the lease file while it is held.
    assert!(
        lease_epoch() > new_epoch,
        "the first open must catch up to the copied fence"
    );

    let writer = rusqlite::Connection::open(&store).unwrap();
    writer
        .set_db_config(
            rusqlite::config::DbConfig::SQLITE_DBCONFIG_NO_CKPT_ON_CLOSE,
            true,
        )
        .unwrap();
    writer
        .execute_batch(
            "PRAGMA journal_mode=WAL; PRAGMA wal_autocheckpoint=0;
        INSERT INTO statement VALUES ('new','provider','a',0,1,'USD',2)",
        )
        .unwrap();
    drop(writer);
    let new_log = fs::read(data.join("store.db-wal")).unwrap();
    assert!(!new_log.is_empty());
    fs::remove_dir_all(&handoff).unwrap();
    let placed_epoch = lease_epoch();
    assert_eq!(restore_command_run(&store, None, &undo), "undone");
    assert_eq!(fs::read(&store).unwrap(), old_bytes);
    assert_eq!(
        fs::read(undo.join("taken-back/store.db-wal")).unwrap(),
        new_log
    );
    assert!(!data.join("store.db-wal").exists());
    assert!(lease_epoch() > placed_epoch);

    let old = start_at(&store);
    old.with_conn(|db| {
        let count = db
            .query_row("SELECT count(*) FROM statement", [], |row| {
                row.get::<_, u32>(0)
            })
            .unwrap();
        assert_eq!(count, 0);
        Ok(())
    })
    .unwrap();
    drop(old);
    assert!(lease_epoch() > old_epoch);
}

#[test]
fn restore_command_old_handoff_does_not_skip_the_first_start_integrity_check() {
    let root = tempfile::tempdir().unwrap();
    let path = root.path().canonicalize().unwrap();
    let data = path.join("data");
    let handoff = path.join("handoff");
    let undo = path.join("undo");
    subc_os::create_private_directory_exclusive(&undo).unwrap();
    let source = path.join("source").join("store.db");
    let store = data.join("store.db");
    drop(start_source(&source));
    let conn = rusqlite::Connection::open(&source).unwrap();
    conn.execute_batch(
        "PRAGMA ignore_check_constraints=ON;
        CREATE TABLE broken (value INTEGER CHECK (value > 0));
        INSERT INTO broken VALUES (-1);",
    )
    .unwrap();
    drop(conn);
    fs::create_dir_all(handoff.join("entry")).unwrap();
    fs::copy(source, handoff.join("entry/ledger.db")).unwrap();
    write_marker(
        &handoff.join("restore.json"),
        &json!({
            "format":"engram-restore/v1", "module":"astrocyte",
            "entries":[{"id":"astrocyte/store", "path":"entry", "to":"store.db", "to_is":"file"}]
        }),
    );
    assert_eq!(restore_command_run(&store, Some(&handoff), &undo), "placed");
    let failure = start_failure(&store);
    assert!(
        failure
            .to_string()
            .contains("check restored store integrity"),
        "{failure}"
    );
    assert_refusal(&data, codes::FOLDER_UNREADABLE);
    assert_eq!(restore_command_run(&store, None, &undo), "undone");
    assert!(!store.exists());
    assert!(undo.join("taken-back/store.db").is_file());
}

#[test]
fn copy_restore_on_this_computer_retires_even_an_already_used_run_approval() {
    use astrocyte_core::budget_holds::{
        store::{
            self, CardBalance, CardFilingRequest, CardProof, CardTarget, FirstUse, RunQuestion,
        },
        SavedField,
    };
    use astrocyte_core::budget_periods::BudgetPeriods;

    let home = tempfile::tempdir().unwrap();
    let path = home.path().join("store.db");
    let state = start_source(&path);
    let now = now_ms();
    // The real startup clock must see a current limit on every opening. Pick
    // a zone away from midnight so the restore, not a daily reset, retires it.
    let (zone, day) = ["UTC", "Asia/Tokyo"]
        .into_iter()
        .map(|name| {
            (
                name,
                BudgetPeriods::at(now, name.parse().unwrap()).unwrap().day,
            )
        })
        .find(|(_, day)| now - day.start_ms > 3_600_000 && day.resets_at_ms - now > 3_600_000)
        .unwrap();
    managed_settings::apply(
        &state,
        json!({"spend_limits":{"overall":{"day_usd":5},"at_limit":"card","time_zone":zone}}),
    )
    .unwrap();
    state
        .with_conn(|conn| {
            let mut card = store::load_cards(conn)
                .map_err(|e| e.to_string())?
                .into_iter()
                .find(|c| c.card_id == "yes")
                .unwrap();
            card.card_id = "run-approval".into();
            card.request_id = "step".into();
            card.hold_request_id = card.request_id.clone();
            card.limit.period_start_ms = day.start_ms;
            card.limit.limit_nanos = 5_000_000_000;
            card.estimated_nanos = 6_000_000_000;
            card.require_presence = true;
            card.credential_id = Some("example-key".into());
            card.elicitation_id = Some("el_run".into());
            card.created_at_ms = now - 2;
            card.answered_at_ms = Some(now - 1);
            card.filing_request = Some(CardFilingRequest {
                spender_module: "broca".into(),
                format: Default::default(),
                round_money: false,
                round_run_total: false,
                wording: None,
                balance: Some(CardBalance {
                    paid_nanos: 0,
                    held_nanos: 0,
                    estimated_nanos: 0,
                    increase_nanos: None,
                }),
                run: SavedField::Valid(RunQuestion {
                    run_id: "example-run".into(),
                    computer: OLD_COMPUTER.into(),
                    resets_at_ms: day.resets_at_ms,
                    run_counted_nanos: 0,
                    projected_nanos: 6_000_000_000,
                    extra_nanos: 5_000_000_000,
                    reusable: true,
                }),
            });
            card.proof = SavedField::Valid(CardProof {
                target: SavedField::Valid(CardTarget::New {
                    highest_issued_incarnation: 0,
                }),
                first_use: SavedField::Valid(FirstUse { used_at_ms: now }),
                ..CardProof::default()
            });
            let tx = conn.unchecked_transaction().map_err(|e| e.to_string())?;
            store::save_card(&tx, &card).map_err(|e| e.to_string())?;
            tx.commit().map_err(|e| e.to_string())
        })
        .unwrap();
    state.close_budget_ledger(true).unwrap();
    drop(state);

    for (mark, expected) in [
        (false, "approved"),
        (true, "abandoned"),
        (false, "abandoned"),
    ] {
        if mark {
            let mut instruction = marker();
            instruction["this_computer"] = json!(true);
            write_marker(&home.path().join("restored.json"), &instruction);
        }
        let state = start_at(&path);
        state.with_budget_ledger(|ledger, _, _| {
            let card = &ledger.cards()["run-approval"];
            assert_eq!(card.state, expected);
            assert_eq!(card.first_use().unwrap().used_at_ms, now);
            assert_eq!(card.elicitation_id.is_some(), expected == "approved");
        });
        // The restore marker, not a missing clean-close marker, must retire it.
        state.close_budget_ledger(true).unwrap();
    }
}

#[test]
fn copy_restore_consumes_marker_and_quiets_cards_on_a_new_home() {
    let source = tempfile::tempdir().unwrap();
    let destination = tempfile::tempdir().unwrap();
    let original = source.path().join("store.db");
    let copy = destination.path().join("store.db");
    let source_state = start_source(&original);
    seed_ledger(&source_state, &source.path().join("opencode.db"));
    let before = evidence(&source_state);
    drop(source_state);
    fs::copy(&original, &copy).unwrap();
    let original_bytes = fs::read(&original).unwrap();

    let instruction = destination.path().join("restored.json");
    let mut contents = marker();
    contents["computer"] = json!({"machine_id": OLD_COMPUTER});
    contents["entries"][0]["formats"]["store.db"] = json!(MIGRATIONS.last().unwrap().version);
    write_marker(&instruction, &contents);
    let restored = start_at(&copy);
    assert!(
        !instruction.exists(),
        "startup must consume the restore marker"
    );
    assert_eq!(
        Restored::status(destination.path()).unwrap(),
        RestoredStatus::TakenOver
    );
    let expected = vec![
        ("draft".into(), "abandoned".into(), None, None),
        ("filed".into(), "abandoned".into(), None, None),
        ("no".into(), "denied".into(), Some(12), Some("el_no".into())),
        ("old".into(), "abandoned".into(), None, None),
        ("yes".into(), "abandoned".into(), Some(11), None),
    ];
    assert_eq!(cards(&restored), expected);
    assert_eq!(evidence(&restored), before);
    restored
        .with_conn(|conn| {
            assert_eq!(
                conn.query_row("SELECT count(*) FROM read_watermark", [], |row| row
                    .get::<_, i64>(0))
                    .unwrap(),
                0
            );
            assert_eq!(
                astrocyte_core::step_feed::through(conn).unwrap(),
                4_102_444_800_000
            );
            assert!(astrocyte_core::budget_holds::store::newest_event_cursor(conn).unwrap() >= 20);
            Ok(())
        })
        .unwrap();
    drop(restored);

    // A crash after the commit can leave the marker in place for the next start.
    write_marker(&instruction, &contents);
    assert_eq!(cards(&start_at(&copy)), expected);
    assert!(!instruction.exists());
    assert_eq!(cards(&start_at(&copy)), expected);
    assert_eq!(fs::read(&original).unwrap(), original_bytes);
    assert_eq!(cards(&start_at(&original))[4].1, "approved");
}

#[test]
fn copy_restore_does_not_acknowledge_a_missing_or_unusable_ledger() {
    let home = tempfile::tempdir().unwrap();
    let store = home.path().join("store.db");
    let instruction = home.path().join("restored.json");
    write_marker(&instruction, &marker());
    assert!(start_failure(&store)
        .to_string()
        .contains("inspect restored store file"));
    assert!(!store.exists());
    assert_refusal(home.path(), codes::FOLDER_UNREADABLE);
    fs::remove_file(home.path().join("restored-refused.json")).unwrap();

    fs::write(&store, []).unwrap();
    assert!(start_failure(&store)
        .to_string()
        .contains("expected a nonempty regular file"));
    assert_eq!(fs::metadata(&store).unwrap().len(), 0);
    assert_refusal(home.path(), codes::FOLDER_UNREADABLE);
    fs::remove_file(home.path().join("restored-refused.json")).unwrap();

    let invalid_sqlite = [b'x'; 4096];
    fs::write(&store, invalid_sqlite).unwrap();
    let error = start_failure(&store);
    assert!(error.to_string().contains("open store"), "{error}");
    assert_eq!(fs::read(&store).unwrap(), invalid_sqlite);
    assert_refusal(home.path(), codes::FOLDER_UNREADABLE);
}

#[test]
fn copy_restore_does_not_acknowledge_hydration_failure() {
    let home = tempfile::tempdir().unwrap();
    let store = home.path().join("store.db");
    let state = start_source(&store);
    state
        .with_conn(|db| {
            db.execute("DROP TABLE ledger_computer", []).unwrap();
            Ok(())
        })
        .unwrap();
    drop(state);
    write_marker(&home.path().join("restored.json"), &marker());
    let err = start_failure(&store);
    assert!(err.to_string().contains("load saved fleet totals"), "{err}");
    assert_refusal(home.path(), codes::FOLDER_UNREADABLE);
}

#[test]
fn copy_restore_does_not_acknowledge_a_failed_card_update() {
    let home = tempfile::tempdir().unwrap();
    let store = home.path().join("store.db");
    let state = start_source(&store);
    state
        .with_conn(|conn| {
            conn.execute_batch(
                "CREATE TRIGGER reject_restore BEFORE UPDATE ON budget_card
             WHEN NEW.state='abandoned' BEGIN SELECT RAISE(ABORT,'card update blocked'); END;",
            )
            .unwrap();
            Ok(())
        })
        .unwrap();
    drop(state);
    write_marker(&home.path().join("restored.json"), &marker());

    let error = start_failure(&store);
    assert!(error.to_string().contains("card update blocked"), "{error}");
    assert_refusal(home.path(), codes::FOLDER_UNREADABLE);
    assert_card_still_approved(&rusqlite::Connection::open(store).unwrap());
}

#[test]
fn copy_restore_refuses_a_held_store_lease() {
    let home = tempfile::tempdir().unwrap();
    let store = home.path().join("store.db");
    let running = start_source(&store);
    write_marker(&home.path().join("restored.json"), &marker());

    let error = start_failure(&store);
    assert!(error.to_string().contains("open store"), "{error}");
    assert_refusal(home.path(), codes::IN_USE);
    running
        .with_conn(|conn| {
            assert_card_still_approved(conn);
            Ok(())
        })
        .unwrap();
}

#[test]
fn copy_restore_a_refusal_is_final_for_this_handoff() {
    let home = tempfile::tempdir().unwrap();
    let store = home.path().join("store.db");
    let running = start_source(&store);
    write_marker(&home.path().join("restored.json"), &marker());
    let _ = start_failure(&store);
    assert_refusal(home.path(), codes::IN_USE);
    drop(running);

    // The conflict is gone, but the service must put the old files back. A restart
    // cannot accept the same copy or retire any of its spending approvals.
    for _ in 0..2 {
        assert!(
            open_state_at_store(store.to_str().unwrap()).is_err(),
            "accepted a handoff that the service already sees as refused"
        );
        assert_refusal(home.path(), codes::IN_USE);
        assert_card_still_approved(&rusqlite::Connection::open(&store).unwrap());
    }
}

#[test]
fn copy_restore_unreadable_refusal_stops_before_inspecting_the_ledger() {
    let home = tempfile::tempdir().unwrap();
    let store = home.path().join("store.db");
    write_marker(&home.path().join("restored.json"), &marker());
    let refusal = home.path().join("restored-refused.json");
    fs::write(&refusal, b"{").unwrap();
    let error = start_failure(&store).to_string();
    assert!(error.contains("read restored-refused.json"), "{error}");
    assert_eq!(fs::read(refusal).unwrap(), b"{");
    assert!(!store.exists());
}

#[test]
fn copy_restore_reports_refusal_write_failure_alongside_the_startup_error() {
    let home = tempfile::tempdir().unwrap();
    let store = home.path().join("store.db");
    let path = home.path().join("restored.json");
    write_marker(&path, &marker());
    let restore = crate::copy_restore::Restore::take(&store).unwrap().unwrap();
    // The destination becomes unwritable after the previous-refusal check.
    fs::create_dir(home.path().join("restored-refused.json")).unwrap();

    let error = restore
        .check_placement(&store)
        .err()
        .unwrap()
        .report(Some(&restore))
        .to_string();
    assert!(error.contains("inspect restored store file"), "{error}");
    assert!(
        error.contains("write restore refusal folder_unreadable"),
        "{error}"
    );
    assert!(path.is_file());
    assert!(!store.exists());
}

#[test]
fn copy_restore_invalid_markers_survive_and_do_not_change_cards() {
    let home = tempfile::tempdir().unwrap();
    let store = home.path().join("store.db");
    let path = home.path().join("restored.json");
    drop(start_source(&store));
    for (field, invalid) in [
        ("format", json!("engram-restore/v2")),
        ("entries", json!([{"id":"other/store"}])),
        (
            "entries",
            json!([{"id":"astrocyte/store","path":"ledger-a","to":"store.db","to_is":"file"},
                   {"id":"astrocyte/store","path":"ledger-b","to":"store.db","to_is":"file"}]),
        ),
        (
            "entries",
            json!([{"id":"astrocyte/store","path":store,"to":"store.db","to_is":"file"}]),
        ),
        ("restored_at_ms", Value::Null),
        ("restored_at_ms", json!(-1)),
        ("future", json!(" ".repeat(1024 * 1024))),
    ] {
        let mut contents = marker();
        contents[field] = invalid;
        write_marker(&path, &contents);
        assert_start_refused(&store);
        assert_eq!(
            serde_json::from_slice::<Value>(&fs::read(&path).unwrap()).unwrap(),
            contents
        );
    }
    fs::write(&path, b"{").unwrap();
    assert_start_refused(&store);
    assert_eq!(fs::read(&path).unwrap(), b"{");
    fs::remove_file(&path).unwrap();
    fs::create_dir(&path).unwrap();
    assert_start_refused(&store);
    assert!(path.is_dir());
    fs::remove_dir(&path).unwrap();
    assert_eq!(cards(&start_at(&store))[4].1, "approved");
}

#[test]
fn copy_restore_refuses_parsed_markers_without_placement_authority() {
    let home = tempfile::tempdir().unwrap();
    let store = home.path().join("store.db");
    let path = home.path().join("restored.json");
    drop(start_source(&store));

    let mut cases = Vec::new();
    let mut wrong_owner = marker();
    wrong_owner["module"] = json!("elsewhere");
    cases.push((wrong_owner, codes::OTHER_MODULE));
    for entries in [
        json!([]),
        json!([{"id":"other/store","path":"ledger","to":"store.db","to_is":"file"}]),
        json!([{"id":"astrocyte/store","path":"ledger"}]),
        json!([{"id":"astrocyte/store","path":"ledger","to":"store.db","to_is":"folder"}]),
        json!([{"id":"astrocyte/store","path":"ledger","to":"other.db","to_is":"file"}]),
        json!([{"id":"astrocyte/store","path":"ledger","to":"store.db","to_is":"file"},
               {"id":"extra","path":"extra","to":"extra.db","to_is":"file"}]),
    ] {
        let mut contents = marker();
        contents["entries"] = entries;
        cases.push((contents, codes::FOLDER_UNREADABLE));
    }
    for (contents, code) in cases {
        write_marker(&path, &contents);
        let error = start_failure(&store);
        assert!(error.to_string().contains("restored.json"), "{error}");
        assert_refusal(home.path(), code);
        assert_eq!(
            serde_json::from_slice::<Value>(&fs::read(&path).unwrap()).unwrap(),
            contents
        );
        fs::remove_file(home.path().join("restored-refused.json")).unwrap();
    }
    fs::remove_file(path).unwrap();
    assert_eq!(cards(&start_at(&store))[4].1, "approved");
}

#[test]
fn copy_restore_checks_declared_version_even_on_a_supported_store() {
    let home = tempfile::tempdir().unwrap();
    let store = home.path().join("store.db");
    let path = home.path().join("restored.json");
    drop(start_source(&store));
    let latest = MIGRATIONS.last().unwrap().version;
    for (version, code) in [
        (latest + 1, codes::UPDATE_REQUIRED),
        (108, codes::FOLDER_UNREADABLE),
    ] {
        let mut contents = marker();
        contents["entries"][0]["formats"]["store.db"] = json!(version);
        write_marker(&path, &contents);
        let error = start_failure(&store);
        assert!(
            error.to_string().contains("declared store schema"),
            "{error}"
        );
        assert_refusal(home.path(), code);
        fs::remove_file(home.path().join("restored-refused.json")).unwrap();
    }
    fs::remove_file(path).unwrap();
    assert_eq!(cards(&start_at(&store))[4].1, "approved");
}

#[test]
fn copy_restore_refuses_a_newer_actual_schema_in_the_wal() {
    let home = tempfile::tempdir().unwrap();
    let store = home.path().join("store.db");
    drop(start_source(&store));
    let latest = MIGRATIONS.last().unwrap().version;
    let conn = rusqlite::Connection::open(&store).unwrap();
    conn.execute_batch("PRAGMA journal_mode=WAL; PRAGMA wal_autocheckpoint=0;")
        .unwrap();
    conn.execute(
        "INSERT INTO cortexkit_schema_version (namespace,version,applied_at_unix) VALUES ('astrocyte',?1,0)",
        [latest + 1],
    ).unwrap();
    assert!(home.path().join("store.db-wal").metadata().unwrap().len() > 0);
    let mut contents = marker();
    contents["entries"][0]["formats"]["store.db"] = json!(latest);
    write_marker(&home.path().join("restored.json"), &contents);

    let error = start_failure(&store);
    assert!(
        error.to_string().contains(&format!(
            "restored store schema version {} is ahead",
            latest + 1
        )),
        "{error}"
    );
    assert_refusal(home.path(), codes::UPDATE_REQUIRED);
    assert_card_still_approved(&conn);
}

#[test]
fn copy_restore_only_skips_the_second_integrity_scan_for_a_verified_copy() {
    use rusqlite::hooks::{AuthAction, AuthContext, Authorization};
    use std::sync::atomic::{AtomicUsize, Ordering};

    let home = tempfile::tempdir().unwrap();
    let path = home.path().join("store.db");
    drop(start_source(&path));
    let store = open_sqlite(&storage_descriptor_at_store(path.to_str().unwrap())).unwrap();
    let scans = Arc::new(AtomicUsize::new(0));
    let count = Arc::clone(&scans);
    store.with_conn_mut(|conn| {
        conn.authorizer(Some(move |ctx: AuthContext<'_>| {
            if matches!(ctx.action, AuthAction::Pragma { pragma_name, .. } if pragma_name.eq_ignore_ascii_case("quick_check")) {
                count.fetch_add(1, Ordering::SeqCst);
            }
            Authorization::Allow
        }))
    }).unwrap();
    let inspect = |run: Option<&str>, digest: bool| {
        let mut contents = marker();
        if let Some(run) = run {
            contents["restore_run"] = json!(run);
        }
        if digest {
            contents["entries"][0]["digest"] = json!("1".repeat(64));
        }
        write_marker(&home.path().join("restored.json"), &contents);
        let restore = crate::copy_restore::Restore::take(&path).unwrap().unwrap();
        assert!(restore.check_placement(&path).is_ok());
        restore.check_store(&store)
    };
    for (run, digest) in [(None, false), (Some("rr_1234"), false), (None, true)] {
        assert!(inspect(run, digest).is_ok());
        assert_eq!(scans.swap(0, Ordering::SeqCst), 1);
    }
    assert!(inspect(Some("rr_1234"), true).is_ok());
    assert_eq!(scans.load(Ordering::SeqCst), 0);
    store
        .with_conn(|conn| conn.execute_batch("DROP TABLE measurement"))
        .unwrap();
    assert!(inspect(Some("rr_1234"), true).is_err());
}

#[test]
fn copy_restore_refuses_a_store_missing_core_tables_or_failing_quick_check() {
    for (damage, message) in [
        ("DROP TABLE measurement", "read restored ledger tables"),
        (
            "DELETE FROM cortexkit_schema_version WHERE namespace='astrocyte' AND version > 108",
            "precedes the first public schema",
        ),
        (
            "PRAGMA ignore_check_constraints=ON;
          CREATE TABLE broken (value INTEGER CHECK (value > 0));
          INSERT INTO broken VALUES (-1);",
            "check restored store integrity",
        ),
    ] {
        let home = tempfile::tempdir().unwrap();
        let store = home.path().join("store.db");
        drop(start_source(&store));
        let conn = rusqlite::Connection::open(&store).unwrap();
        conn.execute_batch(damage).unwrap();
        drop(conn);
        write_marker(&home.path().join("restored.json"), &marker());

        let error = start_failure(&store);
        assert!(error.to_string().contains(message), "{error}");
        assert_refusal(home.path(), codes::FOLDER_UNREADABLE);
        assert_card_still_approved(&rusqlite::Connection::open(store).unwrap());
    }
}

fn start_failure(path: &Path) -> ModuleError {
    open_state_at_store(path.to_str().unwrap())
        .err()
        .expect("startup accepted an unusable restore")
}

fn assert_card_still_approved(conn: &rusqlite::Connection) {
    assert_eq!(
        conn.query_row(
            "SELECT state FROM budget_card WHERE card_id='yes'",
            [],
            |row| row.get::<_, String>(0)
        )
        .unwrap(),
        "approved"
    );
}

fn assert_start_refused(path: &Path) {
    let failure = start_failure(path);
    assert!(failure.to_string().contains("restored.json"), "{failure}");
    let home = path.parent().unwrap();
    assert_eq!(
        Restored::status(home).unwrap(),
        RestoredStatus::Refused {
            code: codes::FOLDER_UNREADABLE.into()
        }
    );
    assert!(!home.join("restored-progress.json").exists());
    fs::remove_file(home.join("restored-refused.json")).unwrap();
}

#[test]
fn copy_restore_damaged_handoff_never_replaces_a_previous_refusal() {
    let home = tempfile::tempdir().unwrap();
    let store = home.path().join("store.db");
    let refusal = home.path().join("restored-refused.json");
    fs::write(home.path().join("restored.json"), b"{").unwrap();
    for previous in [br#"{"code":"in_use"}"#.as_slice(), b"{"] {
        fs::write(&refusal, previous).unwrap();
        assert!(start_failure(&store).to_string().contains("restored.json"));
        assert_eq!(fs::read(&refusal).unwrap(), previous);
        assert!(!store.exists());
    }
}

#[cfg(unix)]
#[test]
fn copy_restore_never_follows_the_marker_symlink() {
    let home = tempfile::tempdir().unwrap();
    let other = tempfile::tempdir().unwrap();
    let store = home.path().join("store.db");
    let path = home.path().join("restored.json");
    let outside = other.path().join("elsewhere.json");
    write_marker(&outside, &marker());
    std::os::unix::fs::symlink(&outside, &path).unwrap();
    assert_start_refused(&store);
    assert!(outside.is_file());
    fs::remove_file(&outside).unwrap();
    assert_start_refused(&store);
    assert!(fs::symlink_metadata(&path).unwrap().is_symlink());
}

#[cfg(unix)]
#[test]
fn copy_restore_never_follows_the_store_symlink() {
    let home = tempfile::tempdir().unwrap();
    let other = tempfile::tempdir().unwrap();
    let store = home.path().join("store.db");
    let outside = other.path().join("store.db");
    drop(start_source(&outside));
    std::os::unix::fs::symlink(&outside, &store).unwrap();
    write_marker(&home.path().join("restored.json"), &marker());

    let error = start_failure(&store);
    assert!(
        error
            .to_string()
            .contains("expected a nonempty regular file"),
        "{error}"
    );
    assert_refusal(home.path(), codes::FOLDER_UNREADABLE);
    assert!(fs::symlink_metadata(&store).unwrap().is_symlink());
    assert_eq!(cards(&start_at(&outside))[4].1, "approved");
}

#[cfg(windows)]
#[test]
fn copy_restore_never_follows_a_windows_marker_reparse_point() {
    use std::os::windows::fs::symlink_file;

    let home = tempfile::tempdir().unwrap();
    let other = tempfile::tempdir().unwrap();
    let store = home.path().join("store.db");
    let path = home.path().join("restored.json");
    let outside = other.path().join("elsewhere.json");
    write_marker(&outside, &marker());
    match symlink_file(&outside, &path) {
        Ok(()) => {
            assert_start_refused(&store);
            assert!(fs::symlink_metadata(&path).unwrap().is_symlink());
        }
        Err(error) if error.raw_os_error() == Some(1314) => {
            // Without the symlink privilege, a directory junction still exercises
            // the Windows check for a reparse point at the marker's name.
            let output = std::process::Command::new("cmd.exe")
                .args(["/d", "/c", "mklink", "/j"])
                .arg(&path)
                .arg(other.path())
                .output()
                .unwrap();
            assert!(output.status.success(), "{output:?}");
            assert_start_refused(&store);
            fs::remove_dir(&path).unwrap();
        }
        Err(error) => panic!("create test symlink: {error}"),
    }
    assert!(outside.is_file());
}

#[cfg(windows)]
#[test]
fn copy_restore_can_retry_when_windows_refuses_marker_removal() {
    use std::os::windows::fs::OpenOptionsExt;

    let home = tempfile::tempdir().unwrap();
    let store = home.path().join("store.db");
    let path = home.path().join("restored.json");
    drop(start_source(&store));
    write_marker(&path, &marker());
    // Let startup read the marker, but don't share permission to delete it.
    let guard = fs::OpenOptions::new()
        .read(true)
        .share_mode(1)
        .open(&path)
        .unwrap();
    let error = open_state_at_store(store.to_str().unwrap()).err().unwrap();
    assert!(
        error.to_string().contains("remove restore marker"),
        "{error}"
    );
    assert!(path.is_file());
    assert_eq!(
        Restored::status(home.path()).unwrap(),
        RestoredStatus::Pending { progress: None }
    );
    let conn = rusqlite::Connection::open(&store).unwrap();
    assert_eq!(
        conn.query_row(
            "SELECT state FROM budget_card WHERE card_id='yes'",
            [],
            |row| row.get::<_, String>(0)
        )
        .unwrap(),
        "abandoned"
    );
    drop(conn);
    drop(guard);
    assert_eq!(cards(&start_at(&store))[4].1, "abandoned");
    assert!(!path.exists());
    assert_eq!(
        Restored::status(home.path()).unwrap(),
        RestoredStatus::TakenOver
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn copy_restore_hello_ack_quiets_a_manual_copy_but_not_an_ordinary_restart() {
    let home = tempfile::tempdir().unwrap();
    let original = home.path().join("store.db");
    drop(start_source(&original));

    for (computer, marked, at_limit, expected, keeps_id) in [
        (OLD_COMPUTER, false, "card", "approved", true),
        (OLD_COMPUTER, false, "refuse", "abandoned", true),
        (OLD_COMPUTER, true, "card", "abandoned", false),
        (NEW_COMPUTER, false, "refuse", "abandoned", false),
    ] {
        let destination = tempfile::tempdir().unwrap();
        let store = destination.path().join("store.db");
        fs::copy(&original, &store).unwrap();
        let path = destination.path().join("restored.json");
        if marked {
            let mut instruction = marker();
            instruction["this_computer"] = json!(true);
            write_marker(&path, &instruction);
        }
        let state = start_at(&store);
        if at_limit == "card" {
            let mut desired = state.desired_config();
            desired.spend_limits.at_limit = config::AtLimit::Card;
            state.publish_desired(desired, 1);
        }
        assert_eq!(
            cards(&state)[4].1,
            if marked { "abandoned" } else { "approved" }
        );
        let daemon = FakeDaemon::start().await;
        let refresher = IdleRefresher::new();
        let serving = serve_idle(&daemon, Arc::clone(&state), &refresher);
        let (mut stream, _) = daemon.accept().await;
        let mut ack: Value = serde_json::from_slice(&hello_ack().body).unwrap();
        ack["machine_id"] = json!(computer);
        send(
            &mut stream,
            route_frame(FrameType::HelloAck, 0, 0, 1, ack.to_string().into_bytes()),
        )
        .await;
        bind_as(&mut stream, 5, 1, Principal::Direct, "h").await;
        assert_eq!(cards(&state)[4].1, expected);
        assert_eq!(cards(&state)[4].3.is_some(), keeps_id);
        assert!(!path.exists());
        drop(stream);
        let _ = served(serving, "restore serving did not end at EOF").await;
    }
}

#[test]
fn copy_restore_release_advertises_the_command_and_only_backs_up_the_ledger() {
    let manifest: Value =
        serde_json::from_str(include_str!("../../../../release-manifest.json")).unwrap();
    // With `copy` nobody would ask again for spending records on this computer after
    // the modules have stopped.
    assert_eq!(manifest["restore"], json!({"how":"command", "copies":true}));
    assert_eq!(manifest["stores"].as_object().unwrap().len(), 1);
    assert!(manifest["stores"]["store.db"].is_u64());
    let catalog: Value = serde_json::from_str(include_str!("../../engram-catalog.json")).unwrap();
    assert_eq!(
        catalog,
        json!({"schema_version":1,"module_id":"astrocyte","entries":[{
            "entry_id":"astrocyte/store","class":"portable","mechanism":"page-db","path":"store.db",
            "writer_interaction":"read-transaction-live"
        }]})
    );
}
