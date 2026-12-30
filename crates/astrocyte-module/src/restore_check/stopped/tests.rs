use super::*;
use cortexkit_restore::{
    manifest::How,
    plan::{Plan, PlanModule},
};
use serde_json::json;

fn service(path: &Path) -> RestoreRunReply {
    let mut plan = Plan::default();
    plan.backup.commit_hash = "1".repeat(64);
    plan.modules.push(PlanModule {
        module: DEFAULT_MODULE_ID.into(),
        how: How::Copy,
        version: "0.1.1".into(),
        ..Default::default()
    });
    let body = json!({
        "op":"restore.run", "state":"running", "run":"rr_1234", "confirmed_at_ms": 1,
        "plan_sha256":plan.canonical_digest().unwrap(), "plan":plan,
        // The service supplies this descriptor. The local writer's namespace
        // does not appear on the wire.
        "step":{"phase":"here","module":"astrocyte", "storage":{
            "module_id":"astrocyte", "storage_namespace":"default",
            "isolation":{"kind":"module"},"backend":{"backend":"sqlite","path":path}
        }}
    });
    RestoreRunReply::decode(&serde_json::to_vec(&body).unwrap()).unwrap()
}

fn check(path: &Path) -> String {
    let reply = answer(Some("rr_1234"), |id| {
        assert_eq!(id, "rr_1234");
        Some(service(path))
    });
    let mut bytes = Vec::new();
    let exit = reply.write_to(&mut bytes).unwrap();
    assert_eq!(exit, i32::from(reply.result == AnswerResult::Refused));
    assert_eq!(bytes.iter().filter(|&&b| b == b'\n').count(), 1);
    assert!(reply.here_now.is_empty());
    assert!(!reply.sentence.contains("Spending Tracker"));
    let wire: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
    if reply.code == "spending_history_here" {
        let rows = wire["causes"].as_array().unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0]["code"], "spending_history_here");
        assert_eq!(rows[0]["module"], "astrocyte");
        assert_eq!(rows[0]["group"], "input");
    } else {
        assert!(wire.get("causes").is_none());
    }
    reply.code
}

#[test]
fn stopped_here_requires_the_confirmed_step_and_store() {
    let root = tempfile::tempdir().unwrap();
    let path = root.path().join("store.db");
    assert_eq!(answer(Some("rr_1234"), |_| None).code, "run_unknown");
    assert_eq!(
        answer(Some("another"), |_| Some(service(&path))).code,
        "run_unknown"
    );
    assert_eq!(check(Path::new("relative/store.db")), "run_unknown");
    assert_eq!(check(&path.with_file_name("another.db")), "run_unknown");
    for mode in 0..10 {
        let mut reply = service(&path);
        let step = reply.step.as_mut().unwrap();
        match mode {
            0 => step.module = "other".into(),
            1 => step.phase = Phase::Place,
            2 => step.storage = None,
            3 => step.storage.as_mut().unwrap()["storage_namespace"] = json!("other"),
            4 => step.storage.as_mut().unwrap()["module_id"] = json!("other"),
            5 => reply.plan_sha256 = Some("2".repeat(64)),
            6 => step.storage.as_mut().unwrap()["isolation"] = json!({"kind":"other"}),
            7 => {
                step.storage.as_mut().unwrap()["backend"] =
                    json!({"backend":"postgres", "dsn":"fixture", "database":"fixture"})
            }
            8 => reply.step = None,
            _ => reply.state = cortexkit_restore::run::RunState::Stopped,
        }
        assert_eq!(
            answer(Some("rr_1234"), |_| Some(reply)).code,
            if mode == 2 {
                "no_destination"
            } else {
                "run_unknown"
            },
            "case {mode}"
        );
    }
    assert_eq!(check(&path), "nothing");
    assert_eq!(fs::read_dir(root.path()).unwrap().count(), 0);
}

#[test]
fn stopped_here_run_uses_the_service_path_and_names_a_damaged_store() {
    let root = tempfile::tempdir().unwrap();
    let path = root.path().join("store.db");
    let run = |mut body: Option<serde_json::Value>, code: &str| {
        let mut stdout = Vec::new();
        let mut stderr = Vec::new();
        let status = command(
            ["--json", "--run", "rr_1234", "--here"]
                .into_iter()
                .map(OsString::from),
            |id| {
                assert_eq!(id, "rr_1234");
                body.take()
            },
            &mut stdout,
            &mut stderr,
        )
        .unwrap();
        assert!(stderr.is_empty());
        assert_eq!(stdout.iter().filter(|&&b| b == b'\n').count(), 1);
        let reply: Answer = serde_json::from_slice(&stdout).unwrap();
        assert_eq!(reply.code, code);
        assert_eq!(
            status,
            if code == "nothing" {
                ExitCode::SUCCESS
            } else {
                ExitCode::FAILURE
            }
        );
        serde_json::from_slice::<serde_json::Value>(&stdout).unwrap()
    };
    let mut body = serde_json::to_value(service(&path)).unwrap();
    body["finished"] = json!([]);
    run(None, "run_unknown");
    run(
        Some(json!({"error":{"code":"unknown_control_op"}})),
        "run_unknown",
    );
    run(Some(json!({"result":body})), "run_unknown");
    run(Some(body.clone()), "nothing");
    assert!(!path.exists());
    fs::write(&path, b"unreadable").unwrap();
    let damaged = run(Some(body.clone()), "here_unreadable");
    assert_eq!(
        damaged["causes"],
        json!([
            {"code": "store_damaged", "group": "disk", "module": "astrocyte",
             "values": {"folder": root.path()}}
        ])
    );
    assert_eq!(fs::read(path).unwrap(), b"unreadable");
    body["step"].as_object_mut().unwrap().remove("storage");
    run(Some(body.clone()), "no_destination");
    body["step"]["module"] = json!("other");
    run(Some(body), "run_unknown");
}

#[test]
fn stopped_here_rejects_bad_arguments_before_lookup() {
    for args in [
        vec![],
        vec!["--here", "--run"],
        vec!["--here", "--run", ""],
        vec!["--here", "--replace"],
        vec!["--here", "unexpected"],
        vec!["folder", "--check", "--replace"],
        vec!["folder", "--run", "one", "--replace"],
        vec!["--undo", "folder", "--check"],
        vec!["--here", "--run", "one", "--run", "two"],
    ] {
        let mut out = Vec::new();
        let mut err = Vec::new();
        let status = command(
            args.into_iter().map(OsString::from),
            |_| panic!("looked up an invalid call"),
            &mut out,
            &mut err,
        )
        .unwrap();
        assert_eq!(status, ExitCode::from(2));
        assert!(out.is_empty());
        assert!(String::from_utf8(err).unwrap().contains("usage: restore"));
    }
}

#[test]
fn stopped_here_reads_uncheckpointed_spending_without_writing() {
    let root = tempfile::tempdir().unwrap();
    let path = root.path().join("store.db");
    let wal = root.path().join("store.db-wal");
    drop(crate::state::leased_test_state(&root));
    fs::rename(root.path().join("ledger.db"), &path).unwrap();
    assert_eq!(check(&path), "nothing");
    let db = Connection::open(&path).unwrap();
    db.set_db_config(DbConfig::SQLITE_DBCONFIG_NO_CKPT_ON_CLOSE, true)
        .unwrap();
    db.execute_batch(
        "PRAGMA journal_mode=WAL; INSERT INTO statement VALUES ('s','provider','a',0,1,'USD',2)",
    )
    .unwrap();
    drop(db);
    let before = fs::read(&path).unwrap();
    let log = fs::read(&wal).unwrap();
    assert!(!log.is_empty());
    assert_eq!(check(&path), "spending_history_here");
    assert!(fs::read(&path).unwrap() == before);
    assert!(fs::read(&wal).unwrap() == log);
}

#[test]
fn stopped_here_never_calls_incomplete_data_empty() {
    let root = tempfile::tempdir().unwrap();
    let path = root.path().join("store.db");
    for name in ["store.db-wal", "store.db-shm", "store.db-journal"] {
        let file = root.path().join(name);
        fs::write(&file, b"invalid").unwrap();
        assert_eq!(check(&path), "here_unreadable", "{name}");
        assert_eq!(fs::read(&file).unwrap(), b"invalid");
        fs::remove_file(file).unwrap();
    }
    fs::create_dir(&path).unwrap();
    assert_eq!(check(&path), "here_unreadable");
}
