use super::*;
use astrocyte_core::store::storage_descriptor_at_store;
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
        "step":{"phase":"here","module":"astrocyte", "storage":storage_descriptor_at_store(path.to_str().unwrap())}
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
    for mode in 0..7 {
        let mut reply = service(&path);
        let step = reply.step.as_mut().unwrap();
        match mode {
            0 => step.module = "other".into(),
            1 => step.phase = Phase::Place,
            2 => step.storage = None,
            3 => step.storage.as_mut().unwrap()["storage_namespace"] = json!("other"),
            4 => step.storage.as_mut().unwrap()["module_id"] = json!("other"),
            5 => reply.plan_sha256 = Some("2".repeat(64)),
            _ => reply.state = cortexkit_restore::run::RunState::Stopped,
        }
        assert_eq!(
            answer(Some("rr_1234"), |_| Some(reply)).code,
            "run_unknown",
            "case {mode}"
        );
    }
    assert_eq!(check(&path), "nothing");
    assert_eq!(fs::read_dir(root.path()).unwrap().count(), 0);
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
fn stopped_here_never_calls_damaged_or_incomplete_data_empty() {
    let root = tempfile::tempdir().unwrap();
    let path = root.path().join("store.db");
    for name in [
        "store.db-wal",
        "store.db-shm",
        "store.db-journal",
        "store.db",
    ] {
        let file = root.path().join(name);
        fs::write(&file, b"invalid").unwrap();
        assert_eq!(check(&path), "here_unreadable", "{name}");
        assert_eq!(fs::read(&file).unwrap(), b"invalid");
        fs::remove_file(file).unwrap();
    }
    fs::create_dir(&path).unwrap();
    assert_eq!(check(&path), "here_unreadable");
}
