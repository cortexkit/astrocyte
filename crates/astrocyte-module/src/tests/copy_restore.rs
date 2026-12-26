use super::*;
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
        "entries": [{"id": "astrocyte/store", "path": "not-the-store", "future": {}}],
        "restored_at_ms": 1_798_400_000_000_i64, "future": [1, 2, 3]
    })
}

fn write_marker(path: &Path, marker: &Value) {
    fs::write(path, serde_json::to_vec(marker).unwrap()).unwrap();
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

    let instruction = destination.path().join("restored.json");
    let mut contents = marker();
    contents["entries"][0]["path"] = json!(original);
    contents["computer"] = json!({"machine_id": OLD_COMPUTER});
    write_marker(&instruction, &contents);
    let restored = start_at(&copy);
    assert!(
        !instruction.exists(),
        "startup must consume the restore marker"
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
    assert_eq!(cards(&start_at(&original))[4].1, "approved");
}

#[test]
fn copy_restore_does_not_acknowledge_a_missing_or_unusable_ledger() {
    let home = tempfile::tempdir().unwrap();
    let store = home.path().join("store.db");
    let instruction = home.path().join("restored.json");
    write_marker(&instruction, &marker());
    assert_start_refused(&store);
    assert!(!store.exists());
    assert!(instruction.exists());
    fs::write(&store, []).unwrap();
    assert_start_refused(&store);
    assert_eq!(fs::metadata(&store).unwrap().len(), 0);
    assert!(instruction.exists());

    fs::remove_file(&instruction).unwrap();
    let state = start_source(&store);
    state
        .with_conn(|db| {
            db.execute("DROP TABLE ledger_computer", []).unwrap();
            Ok(())
        })
        .unwrap();
    drop(state);
    write_marker(&instruction, &marker());
    let err = open_state_at_store(store.to_str().unwrap()).err().unwrap();
    assert!(err.to_string().contains("load saved fleet totals"), "{err}");
    assert!(instruction.exists());
}

#[test]
fn copy_restore_invalid_markers_survive_and_do_not_change_cards() {
    let home = tempfile::tempdir().unwrap();
    let store = home.path().join("store.db");
    let path = home.path().join("restored.json");
    drop(start_source(&store));
    for (field, invalid) in [
        ("format", json!("engram-restore/v2")),
        ("module", json!("elsewhere")),
        ("entries", json!([{"id":"other/store"}])),
        (
            "entries",
            json!([{"id":"astrocyte/store"},{"id":"astrocyte/store"}]),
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

fn assert_start_refused(path: &Path) {
    let failure = open_state_at_store(path.to_str().unwrap())
        .err()
        .expect("startup accepted an unusable marker");
    assert!(failure.to_string().contains("restored.json"), "{failure}");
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
fn copy_restore_release_advertises_copy_and_only_backs_up_the_ledger() {
    let manifest: Value =
        serde_json::from_str(include_str!("../../../../release-manifest.json")).unwrap();
    assert_eq!(manifest["restore"], json!({"how":"copy"}));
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
