use super::super::thalamus_payer_join::test_state_without_payer_source;
use super::*;
use rusqlite::OptionalExtension;
use serde_json::{json, Value};
use std::fs;
use std::sync::Arc;
use tempfile::TempDir;

const TRANSCRIPT: &str = include_str!("../tests/vectors/pi-thalamus/session.jsonl");
const ROOTS: &str = include_str!("../tests/vectors/pi-thalamus/roots.json");
static NEVER_STOP: AtomicBool = AtomicBool::new(false);

#[test]
fn synthetic_vector_bytes_are_pinned() {
    use sha2::{Digest, Sha256};
    assert_eq!(
        format!("{:x}", Sha256::digest(ROOTS.as_bytes())),
        "599c836daf4dc78a82bf37a848e295e76fd403cb70e77a259028bd68d94f2603"
    );
    assert_eq!(
        format!("{:x}", Sha256::digest(TRANSCRIPT.as_bytes())),
        "ac7d32053fe552cb002aeaef2b26b78d4d0a85afbcd47dc808381e5a13dca1ea"
    );
}

struct Fixture {
    home: TempDir,
    roots: PathBuf,
    folder: PathBuf,
    ack: PathBuf,
    source: PiThalamusSource,
    state: Arc<SharedState>,
}

impl Fixture {
    fn new() -> Self {
        Self::with_folder_name("worker-one")
    }

    fn with_folder_name(name: &str) -> Self {
        let home = TempDir::new().unwrap();
        let path = fs::canonicalize(home.path()).unwrap();
        let roots = path.join("cortexkit/thalamus-harness/pi/roots.json");
        fs::create_dir_all(roots.parent().unwrap()).unwrap();
        let folder = path
            .join("cortexkit/thalamus-harness/pi-sessions")
            .join(name);
        fs::create_dir_all(&folder).unwrap();
        Self {
            roots,
            folder,
            ack: path.join("cortexkit/astrocyte/acks/pi.json"),
            source: PiThalamusSource::from_data_home(path),
            home,
            state: Arc::new(test_state_without_payer_source()),
        }
    }
    /// Pi's settings name this folder.
    fn name_session_dir(&mut self, folder: &str) {
        let home = self.home.path();
        let agent = home.join(".pi/agent");
        fs::create_dir_all(&agent).unwrap();
        let settings = json!({ "sessionDir": folder }).to_string();
        fs::write(agent.join("settings.json"), settings).unwrap();
        let env = crate::harness_paths::TestEnv::default()
            .set("HOME", home.as_os_str())
            .set("USERPROFILE", home.as_os_str());
        self.source.normal_settings = crate::harness_paths::pi_settings(&env, home);
    }
    fn root(&self) -> Value {
        let mut value: Value = serde_json::from_str(ROOTS).unwrap();
        value["roots"][0]["path"] = json!(self.folder);
        value["roots"][0].clone()
    }
    fn declare(&self, entries: Vec<Value>) {
        fs::write(
            &self.roots,
            json!({"version":1,"roots":entries}).to_string(),
        )
        .unwrap();
    }
    fn call(&self) {
        fs::write(self.folder.join("session.jsonl"), TRANSCRIPT).unwrap();
    }
    fn tick(&self, at: i64) -> Option<String> {
        self.source
            .drain_for_health(&self.state, at, &NEVER_STOP)
            .unwrap()
    }
    fn count(&self, table: &str) -> i64 {
        self.state
            .with_conn(|conn| {
                conn.query_row(&format!("SELECT COUNT(*) FROM {table}"), [], |r| r.get(0))
                    .map_err(|e| e.to_string())
            })
            .unwrap()
    }
    fn acks(&self) -> Value {
        serde_json::from_slice(&fs::read(&self.ack).unwrap()).unwrap()
    }
    fn managed(&self) {
        self.state.ordered_write(|tx| {
            tx.execute("INSERT INTO thalamus_payer_session VALUES ('pi','pi-synthetic-one','synthetic-owner',0)", []).unwrap();
            Ok(((), true))
        }).unwrap();
    }
}

#[path = "pi_thalamus_vector_tests.rs"]
mod recorded_vector;

#[test]
fn managed_pi_file_drains_keep_memory_and_cache_history_in_agreement() {
    use std::io::Write;

    let f = Fixture::new();
    f.state.set_recent_steps_now_for_test(10_000);
    let mut root = f.root();
    root["state"] = json!("active");
    root["done_at_ms"] = Value::Null;
    f.declare(vec![root]);
    let session = "core-conversation";
    let path = f.folder.join("session.jsonl");
    let mut first: Value = serde_json::from_str(TRANSCRIPT.lines().nth(1).unwrap()).unwrap();
    first["message"]["stopReason"] = json!("toolUse");
    fs::write(&path, cutoff_journal(&format!("{first}\n"))).unwrap();
    assert_eq!(f.tick(10_000), None);
    f.state.rebuild_recent_steps();
    let initial = crate::recent_steps::assert_managed_cache_page(&f.state, "pi", session);
    assert_eq!(initial["steps"].as_array().unwrap().len(), 1);
    assert_eq!(initial["steps"][0]["finish"], "toolUse");
    let mut second = first;
    second["timestamp"] = json!("1970-01-01T00:00:02.000Z");
    second["id"] = json!("entry-two");
    second["message"]["responseId"] = json!("pi-synthetic-response-two");
    second["message"]["stopReason"] = json!("stop");
    writeln!(
        fs::OpenOptions::new().append(true).open(path).unwrap(),
        "{second}"
    )
    .unwrap();
    assert_eq!(f.tick(10_001), None);
    let advanced = crate::recent_steps::assert_managed_cache_page(&f.state, "pi", session);
    assert_eq!(advanced["steps"].as_array().unwrap().len(), 2);
    assert_eq!(advanced["steps"][0], initial["steps"][0]);
    assert_eq!(
        advanced["steps"][1]["step_ref"],
        "pi:response:pi-synthetic-response-two"
    );
    assert_eq!(advanced["steps"][1]["finish"], "stop");
}

#[test]
fn moved_session_root_pi_bills_only_at_and_after_the_sample_cutoff() {
    for remove in [false, true] {
        pi_sample_cutoff_refusal(remove);
    }
}

fn pi_sample_cutoff_refusal(remove: bool) {
    use declared_roots::moved_session_vectors as vectors;
    use std::io::Write;

    let f = Fixture::new();
    let mut root = vectors::root(vectors::PI);
    root["path"] = json!(f.folder);
    let session = root["session"].as_str().unwrap();
    let lines: Vec<_> = TRANSCRIPT.lines().collect();
    let header = lines[0]
        .replace("pi-synthetic-one", session)
        .replace("/synthetic/project", "/réécrit/project");
    let timestamp = chrono::Utc::now().to_rfc3339();
    let turn = |id: &str, input| {
        let mut line: Value = serde_json::from_str(lines[1]).unwrap();
        line["id"] = json!(id);
        line["timestamp"] = json!(timestamp);
        line["message"]["responseId"] = json!(id);
        line["message"]["usage"]["input"] = json!(input);
        format!("{line}\n")
    };
    let copied = vectors::pad_copied_prefix(format!("{header}\n{}", turn("copied", 11)), &root);
    let path = f.folder.join("session.jsonl");
    fs::write(&path, copied + &turn("first-live", 23)).unwrap();
    f.declare(vec![root.clone()]);
    assert_eq!(f.tick(100), None);
    let assert_billed = |inputs: &[u64]| {
        assert_eq!(f.count("usage_event"), i64::try_from(inputs.len()).unwrap());
        let seen: Vec<_> = vectors::feed(&f.state)
            .iter()
            .map(|row| row["input"].as_u64().unwrap())
            .collect();
        assert_eq!(seen, inputs);
    };
    assert_billed(&[23]);

    let next = turn("second-live", 29);
    fs::OpenOptions::new()
        .append(true)
        .open(&path)
        .unwrap()
        .write_all(next.as_bytes())
        .unwrap();
    root["state"] = json!("done");
    root["done_at_ms"] = json!(200);
    f.declare(vec![root.clone()]);
    assert_eq!(f.tick(199), None);
    assert_eq!(
        f.source.cache.lock().unwrap().last_read.0,
        u64::try_from(next.len()).unwrap()
    );
    assert_billed(&[23, 29]);
    assert_eq!(f.acks()["read_through"], json!([]));
    assert_eq!(f.tick(200), None);
    assert_eq!(
        f.acks()["read_through"],
        json!([{"session":root["owner_session"],"at_ms":200}])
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
    for now in [201, 202] {
        assert!(f
            .tick(now)
            .unwrap()
            .contains("imported_through_bytes changed"));
        assert_billed(&[23, 29]);
        assert_eq!(f.acks()["read_through"], json!([]));
    }
    let evidence = vectors::cutoff_refusals(&f.state, SOURCE_KEY);
    assert_eq!(evidence.len(), 1);
    assert!(evidence[0].contains("imported_through_bytes changed"));
    assert_eq!(logs.count(tracing::Level::WARN), 1);
}

fn cutoff_turn(id: &str, input: u64) -> String {
    let mut line: Value = serde_json::from_str(TRANSCRIPT.lines().nth(1).unwrap()).unwrap();
    line["id"] = json!(id);
    line["timestamp"] = json!(chrono::Utc::now().to_rfc3339());
    line["message"]["responseId"] = json!(id);
    line["message"]["usage"]["input"] = json!(input);
    format!("{line}\n")
}

fn cutoff_journal(turns: &str) -> String {
    format!("{}\n{turns}", TRANSCRIPT.lines().next().unwrap())
}

fn assert_cutoff_inputs(f: &Fixture, inputs: &[u64]) {
    use declared_roots::moved_session_vectors as vectors;
    assert_eq!(f.count("usage_event"), i64::try_from(inputs.len()).unwrap());
    let mut seen: Vec<_> = vectors::feed(&f.state)
        .iter()
        .map(|row| row["input"].as_u64().unwrap())
        .collect();
    seen.sort_unstable();
    assert_eq!(seen, inputs);
}

#[test]
fn moved_session_root_pi_first_open_after_folder_rename() {
    use declared_roots::moved_session_vectors::replace_journal;

    let f = Fixture::new();
    let mut root = f.root();
    root["state"] = json!("active");
    let path = f.folder.join("session.jsonl");
    let copied = cutoff_turn("copied-only", 11);
    let old = cutoff_journal(&copied);
    let local = cutoff_turn("local", 23);
    fs::write(&path, format!("{old}{local}")).unwrap();
    root["imported_through_bytes"] = json!(old.len());
    f.declare(vec![root.clone()]);

    // The journal is identical after the header. Growth by exactly one
    // record puts the last copied line at the old first billable byte.
    let suffix = "/ab".repeat(copied.len() / 3) + &"x".repeat(copied.len() % 3);
    let new = old.replace("/synthetic/project", &format!("/synthetic/project{suffix}"));
    assert_eq!(new.len(), old.len() + copied.len());
    root["imported_through_bytes"] = json!(new.len());
    let roots = f.roots.clone();
    crate::refresher::jsonl_schedule::after_next_stat(move || {
        replace_journal(&roots, &json!({"version":1,"roots":[root]}).to_string());
        replace_journal(&path, &format!("{new}{local}"));
    });
    for at in [100, 200] {
        assert_eq!(f.tick(at), None);
        assert_cutoff_inputs(&f, &[23]);
    }
}

#[test]
fn moved_session_root_pi_replacement_recovers_the_first_local_line() {
    use declared_roots::moved_session_vectors::replace_journal;

    // A read between publishing a larger cutoff and swapping the file sees
    // the first local reply below that cutoff. It is not lost on replacement.
    let f = Fixture::new();
    let path = f.folder.join("session.jsonl");
    let mut root = f.root();
    root["state"] = json!("active");
    let old = cutoff_journal(&cutoff_turn("copied-only", 11));
    let local = cutoff_turn("local", 23);
    let new = old.replace("/synthetic/project", "/synthetic/longer-name");
    assert!(new.len() > old.len());
    root["imported_through_bytes"] = json!(new.len());
    f.declare(vec![root]);
    fs::write(&path, format!("{old}{local}")).unwrap();
    assert_eq!(f.tick(100), None);
    assert_cutoff_inputs(&f, &[]);
    replace_journal(&path, &format!("{new}{local}"));
    for at in [200, 300] {
        assert_eq!(f.tick(at), None);
        assert_cutoff_inputs(&f, &[23]);
    }
}

#[test]
fn moved_session_root_pi_padded_header_changes_only_future_replies() {
    use declared_roots::moved_session_vectors::replace_journal;
    use std::io::Write;

    let f = Fixture::new();
    let path = f.folder.join("session.jsonl");
    let mut root = f.root();
    root["state"] = json!("active");
    let prefix = cutoff_journal(&cutoff_turn("copied-only", 11));
    root["imported_through_bytes"] = json!(prefix.len());
    f.declare(vec![root]);
    // Both files have the same length and the same last 64 KiB. Only the
    // change of file identity tells the reader to parse the header again.
    let journal = format!(
        "{prefix}{}\n{}",
        " ".repeat(70_000),
        cutoff_turn("old-local", 23)
    );
    fs::write(&path, &journal).unwrap();
    assert_eq!(f.tick(100), None);
    let padded = journal.replacen("/synthetic/project\"", "/synthetic/new\"    ", 1);
    assert_eq!(journal.len(), padded.len());
    replace_journal(&path, &padded);
    assert_eq!(f.tick(200), None);
    fs::OpenOptions::new()
        .append(true)
        .open(&path)
        .unwrap()
        .write_all(cutoff_turn("new-local", 31).as_bytes())
        .unwrap();
    assert_eq!(f.tick(300), None);
    assert_cutoff_inputs(&f, &[23, 31]);
    f.state
        .with_conn(|conn| {
            let mut stmt = conn
                .prepare("SELECT project_root FROM usage_event ORDER BY event_key")
                .unwrap();
            let projects = stmt
                .query_map([], |row| row.get::<_, String>(0))
                .unwrap()
                .collect::<rusqlite::Result<Vec<_>>>()
                .unwrap();
            assert_eq!(projects, ["/synthetic/project", "/synthetic/new"]);
            Ok(())
        })
        .unwrap();
}

#[test]
fn moved_session_root_pi_defers_an_unconfirmed_first_open() {
    use declared_roots::moved_session_vectors::replace_journal;

    let f = Fixture::new();
    let path = f.folder.join("session.jsonl");
    let mut root = f.root();
    f.declare(vec![root.clone()]);
    let imported = cutoff_journal(&cutoff_turn("copied-only", 11));
    fs::write(path, format!("{imported}{}", cutoff_turn("local", 23))).unwrap();
    let roots = f.roots.clone();
    crate::refresher::jsonl_schedule::after_next_stat(move || {
        replace_journal(&roots, r#"{"version":1,"roots":[]}"#);
    });
    assert_eq!(f.tick(2000), None);
    assert_cutoff_inputs(&f, &[]);
    assert_eq!(f.acks()["read_through"], json!([]));
    root["imported_through_bytes"] = json!(imported.len());
    f.declare(vec![root]);
    assert_eq!(f.tick(3000), None);
    assert_cutoff_inputs(&f, &[23]);
    assert_eq!(f.acks()["read_through"].as_array().unwrap().len(), 1);
}

#[test]
fn moved_session_root_pi_accepts_cutoff_growth_before_replacement() {
    for held in [None, Some(0)] {
        pi_cutoff_replacement(held, false, false);
    }
}

#[test]
fn moved_session_root_pi_refreshes_cutoff_on_replacement_during_pass() {
    for truncate in [false, true] {
        pi_cutoff_replacement(Some(0), true, truncate);
    }
}

fn pi_cutoff_replacement(held: Option<u64>, during_pass: bool, truncate: bool) {
    use declared_roots::moved_session_vectors as vectors;

    let f = Fixture::new();
    let mut root = f.root();
    root["state"] = json!("active");
    if let Some(held) = held {
        root["imported_through_bytes"] = json!(held);
    }
    let path = f.folder.join("session.jsonl");
    let mut old = cutoff_journal(&cutoff_turn("old-live", 7));
    if truncate {
        old.push_str(&" ".repeat(8192));
        old.push('\n');
    }
    fs::write(&path, old).unwrap();
    f.declare(vec![root.clone()]);
    assert_eq!(f.tick(100), None);
    assert_cutoff_inputs(&f, &[7]);

    let copied = cutoff_journal(&cutoff_turn("copied-only", 11));
    root["imported_through_bytes"] = json!(copied.len());
    let replacement = copied + &cutoff_turn("new-live", 23);
    let logs = vectors::CutoffLogs::default();
    let _subscriber = crate::test_support::listen_to_logs(logs.clone());
    if during_pass {
        let roots = f.roots.clone();
        crate::refresher::jsonl_schedule::after_next_stat(move || {
            fs::write(roots, json!({"version":1,"roots":[root]}).to_string()).unwrap();
            if truncate {
                // Rewrite the same inode to a size below its saved resume offset.
                fs::write(&path, &replacement).unwrap();
            } else {
                vectors::replace_journal(&path, &replacement);
            }
        });
    } else {
        f.declare(vec![root]);
        assert_eq!(f.tick(200), None);
        assert_cutoff_inputs(&f, &[7]);
        vectors::replace_journal(&path, &replacement);
    }
    for at in [300, 400] {
        assert_eq!(f.tick(at), None);
        assert_cutoff_inputs(&f, &[7, 23]);
    }
    assert!(vectors::cutoff_refusals(&f.state, SOURCE_KEY).is_empty());
    assert_eq!(logs.count(tracing::Level::INFO), 1);
    assert_eq!(logs.count(tracing::Level::WARN), 0);
}

#[test]
fn moved_session_root_pi_defers_unconfirmed_cutoff_then_warns_once() {
    use declared_roots::moved_session_vectors as vectors;

    let f = Fixture::new();
    let mut root = f.root();
    let path = f.folder.join("session.jsonl");
    fs::write(&path, cutoff_journal(&cutoff_turn("old-live", 7))).unwrap();
    root["imported_through_bytes"] = json!(0);
    f.declare(vec![root.clone()]);
    assert_eq!(f.tick(100), None);

    let copied = cutoff_journal(&cutoff_turn("copied-only", 11));
    vectors::replace_journal(&path, &(copied.clone() + &cutoff_turn("new-live", 23)));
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
        let health = f.tick(at);
        assert_eq!(health.is_some(), degraded, "{health:?}");
        if let Some(reason) = health {
            assert!(reason.contains(f.folder.to_str().unwrap()), "{reason}");
        }
        assert_cutoff_inputs(&f, &[7]);
        assert_eq!(f.acks()["read_through"], json!([]));
        assert_eq!(logs.count(tracing::Level::WARN), warnings);
    }
    root["imported_through_bytes"] = json!(copied.len());
    f.declare(vec![root]);
    assert_eq!(f.tick(303_000), None);
    assert_cutoff_inputs(&f, &[7, 23]);
    assert_eq!(f.acks()["read_through"].as_array().unwrap().len(), 1);
    assert!(vectors::cutoff_refusals(&f.state, SOURCE_KEY).is_empty());
}

#[test]
fn moved_session_root_pi_rejects_malformed_cutoffs() {
    let f = Fixture::new();
    f.call();
    for bad in [
        json!(null),
        json!(-1),
        json!(1.0),
        json!(1.5),
        json!("0"),
        json!(false),
    ] {
        let mut root = f.root();
        root["imported_through_bytes"] = bad.clone();
        f.declare(vec![root]);
        assert!(
            f.tick(100).unwrap().contains("decode Pi session roots"),
            "{bad}"
        );
        assert_eq!(f.count("usage_event"), 0, "{bad}");
        assert!(!f.ack.exists(), "{bad}");
    }
}

#[test]
fn done_pi_torn_tail_blocks_deletion_until_repaired() {
    let f = Fixture::new();
    let path = f.folder.join("session.jsonl");
    let last = TRANSCRIPT.lines().last().unwrap();
    let incomplete = last.strip_suffix('}').unwrap();
    let header = TRANSCRIPT.lines().next().unwrap();
    fs::write(&path, format!("{header}\n{incomplete}")).unwrap();
    f.declare(vec![f.root()]);
    for at in [1001, 1002] {
        f.tick(at);
        assert_eq!(f.count("usage_event"), 0);
        assert_eq!(
            f.acks()["read_through"],
            json!([]),
            "the unread tail can contain usage"
        );
    }

    f.call();
    f.tick(1003);
    assert_eq!(f.count("usage_event"), 1);
    assert_eq!(
        f.acks()["read_through"],
        json!([{"session":"core-conversation","at_ms":1003}])
    );
}

#[test]
fn done_pi_usage_without_model_holds_ack_and_keeps_evidence() {
    let f = Fixture::new();
    let path = f.folder.join("session.jsonl");
    let transcript = TRANSCRIPT.replace(r#""model":"claude-sonnet-4","#, "");
    fs::write(&path, &transcript).unwrap();
    f.declare(vec![f.root()]);
    for at in [1001, 1002] {
        f.tick(at);
        assert_eq!(f.count("usage_event"), 0);
        assert_eq!(
            f.acks()["read_through"],
            json!([]),
            "usage without a model must hold the folder"
        );
    }
    f.state
        .with_conn(|conn| {
            let (locator, reason): (String, String) = conn
                .query_row(
                    "SELECT locator,reason FROM set_aside_record WHERE source_key='pi-thalamus'",
                    [],
                    |row| Ok((row.get(0)?, row.get(1)?)),
                )
                .unwrap();
            let byte = transcript.find('\n').unwrap() + 1;
            assert_eq!(locator, format!("{path:?}:byte:{byte}"));
            assert!(reason.contains("missing model"), "{reason}");
            Ok(())
        })
        .unwrap();
}

#[test]
fn done_pi_changed_usage_is_not_an_acknowledgeable_copy() {
    let f = Fixture::new();
    f.call();
    let conflicting = f.folder.with_file_name("worker-two").join("session.jsonl");
    fs::create_dir(conflicting.parent().unwrap()).unwrap();
    fs::write(
        &conflicting,
        TRANSCRIPT.replace(r#""input":11"#, r#""input":12"#),
    )
    .unwrap();
    let mut other = f.root();
    other["path"] = json!(conflicting.parent().unwrap());
    other["owner_session"] = json!("another-conversation");
    f.declare(vec![f.root(), other]);
    for at in [1001, 1002] {
        f.tick(at);
        assert_eq!(f.count("usage_event"), 1);
        assert_eq!(
            f.acks()["read_through"],
            json!([{"session":"core-conversation","at_ms":1001}]),
            "only the folder with recorded usage may be deleted"
        );
        f.state
            .with_conn(|conn| {
                let id =
                    astrocyte_core::fact::event_id("pi", None, "pi:response:pi-synthetic-response")
                        .unwrap();
                let stored: (String, i64) = conn
                    .query_row(
                        "SELECT session,quantity_units FROM usage_event
                         JOIN measurement USING(event_key) WHERE event_id=?1 AND role='input'",
                        [id],
                        |row| Ok((row.get(0)?, row.get(1)?)),
                    )
                    .unwrap();
                assert_eq!(stored, ("core-conversation".into(), 11));
                Ok(())
            })
            .unwrap();
    }
    f.state
        .with_conn(|conn| {
            let (locator, reason): (String, String) = conn
                .query_row(
                    "SELECT locator,reason FROM set_aside_record WHERE source_key='pi-thalamus'",
                    [],
                    |row| Ok((row.get(0)?, row.get(1)?)),
                )
                .unwrap();
            let offset = TRANSCRIPT.find('\n').unwrap() + 1;
            assert_eq!(locator, format!("{conflicting:?}:byte:{offset}"));
            assert!(reason.contains("token measurements disagree"), "{reason}");
            Ok(())
        })
        .unwrap();
    fs::write(&conflicting, TRANSCRIPT).unwrap();
    f.tick(1003);
    assert_eq!(
        f.acks()["read_through"],
        json!([
            {"session":"another-conversation","at_ms":1003},
            {"session":"core-conversation","at_ms":1001},
        ])
    );
}

#[test]
fn missing_roots_is_absent_and_health_unchanged() {
    let f = Fixture::new();
    assert_eq!(f.tick(1001), None);
    let runtime: Option<i64> = f
        .state
        .with_conn(|conn| {
            conn.query_row(
                "SELECT last_success_ms FROM source_runtime WHERE source_key='pi-thalamus'",
                [],
                |r| r.get(0),
            )
            .optional()
            .map_err(|e| e.to_string())
        })
        .unwrap();
    assert_eq!(runtime, None);
    assert!(!f.ack.exists());
}

#[test]
fn pi_payer_cache_split_resolves_a_wait_with_lifetime_measurements() {
    let f = Fixture::new();
    f.call();
    f.managed();
    f.declare(vec![f.root()]);
    f.tick(1001);
    assert_eq!(f.count("usage_event"), 0);
    f.state.ordered_write(|tx| {
        tx.execute("INSERT INTO thalamus_payer_record(attempt_id,seq,incarnation,harness,session,request_kind,step_ref,recorded_at_ms,provider,model,charge_basis,auth_selection,usage_json) VALUES ('attempt',1,'first','pi','pi-synthetic-one','main','pi:response:pi-synthetic-response',1002,'anthropic','claude-sonnet-4','metered_api','synthetic-login',?1)", [r#"{"cache_write_5m_tokens":5,"cache_write_1h_tokens":12}"#]).unwrap();
        Ok(((),true))
    }).unwrap();
    f.tick(1002);
    f.state.with_conn(|conn| {
        let writes = conn.prepare("SELECT unit,quantity_units,quantity_exponent FROM measurement WHERE role='cache_write' ORDER BY unit").unwrap()
            .query_map([], |r| Ok((r.get::<_,String>(0)?,r.get::<_,i64>(1)?,r.get::<_,i64>(2)?))).unwrap().collect::<rusqlite::Result<Vec<_>>>().unwrap();
        assert_eq!(writes, vec![("token_cache_1h".into(),12,0),("token_cache_5m".into(),5,0)]);
        Ok(())
    }).unwrap();
    assert_eq!(f.count("usage_event"), 1);
    assert_eq!(
        f.acks()["read_through"],
        json!([{"session":"core-conversation","at_ms":1002}])
    );
}

/// The transcript's own parts of the cache write change nothing about a hosted
/// chat: the payer's parts are stored, and a call that was recorded before is the
/// same call, also when the payer's record is gone by then.
#[test]
fn hosted_pi_calls_keep_the_payers_cache_split() {
    let payer = |f: &Fixture, five_minutes: i64, one_hour: i64| {
        let usage = json!({"cache_write_5m_tokens":five_minutes,"cache_write_1h_tokens":one_hour});
        f.state.ordered_write(|tx| {
            tx.execute("INSERT INTO thalamus_payer_record(attempt_id,seq,incarnation,harness,session,request_kind,step_ref,recorded_at_ms,provider,model,charge_basis,auth_selection,usage_json) VALUES ('attempt',1,'first','pi','pi-synthetic-one','main','pi:response:pi-synthetic-response',1002,'anthropic','claude-sonnet-4','metered_api','synthetic-login',?1)", [usage.to_string()]).unwrap();
            Ok(((), true))
        }).unwrap();
    };
    let transcript = |one_hour: i64| {
        TRANSCRIPT.replace(
            r#""cacheWrite":17"#,
            &format!(r#""cacheWrite":17,"cacheWrite1h":{one_hour}"#),
        )
    };
    let by_payer = |five_minutes: i64, one_hour: i64| {
        let part = |unit: &str, quantity: i64, field: &str| {
            let source = format!("thalamus-payer.{field}");
            (unit.to_string(), quantity, source)
        };
        vec![
            part("token_cache_1h", one_hour, "cache_write_1h_tokens"),
            part("token_cache_5m", five_minutes, "cache_write_5m_tokens"),
        ]
    };
    let by_reader = |five_minutes: i64, one_hour: i64| {
        vec![
            (
                "token_cache_1h".to_string(),
                one_hour,
                "usage.cacheWrite1h".to_string(),
            ),
            (
                "token_cache_5m".to_string(),
                five_minutes,
                "usage.cacheWrite-cacheWrite1h".to_string(),
            ),
        ]
    };
    let mismatches = "thalamus_payer_coverage WHERE kind='cache_split_mismatch'";
    // The first transcript doesn't state the parts, and earlier versions didn't read
    // them. So its call is stored as they stored every hosted call.
    for (text, split, expected, disagree) in [
        (TRANSCRIPT.to_string(), (5, 12), by_payer(5, 12), 0),
        (transcript(12), (5, 12), by_payer(5, 12), 0),
        (transcript(17), (0, 17), by_payer(0, 17), 0),
        (transcript(12), (6, 11), by_reader(5, 12), 1),
    ] {
        let f = Fixture::new();
        f.managed();
        payer(&f, split.0, split.1);
        fs::write(f.folder.join("session.jsonl"), &text).unwrap();
        f.declare(vec![f.root()]);
        assert_eq!(f.tick(1003), None);
        let stored = || crate::refresher::harness_drain::cache_writes(&f.state);
        assert_eq!(stored(), expected, "{split:?}");
        assert_eq!(f.count(mismatches), disagree);

        // A later start reads the parts from the transcript.
        let one_hour = if split.1 == 11 { 12 } else { split.1 };
        fs::write(f.folder.join("session.jsonl"), transcript(one_hour)).unwrap();
        f.state
            .ordered_write(|tx| {
                tx.execute_batch(
                    "DROP TRIGGER thalamus_payer_record_no_delete;
                     DELETE FROM thalamus_payer_record;",
                )
                .unwrap();
                Ok(((), true))
            })
            .unwrap();
        let data_home = fs::canonicalize(f.home.path()).unwrap();
        let restarted = PiThalamusSource::from_data_home(data_home);
        let health = restarted.drain_for_health(&f.state, 2003, &NEVER_STOP);
        assert_eq!(health.unwrap(), None);
        assert_eq!(stored(), expected, "{split:?}");
        assert_eq!(f.count("rejected_delivery"), 0);
        assert_eq!(f.count("set_aside_record"), 0);
        // The mark of a finished session doesn't move, and isn't taken back.
        assert_eq!(
            f.acks()["read_through"],
            json!([{"session":"core-conversation","at_ms":1003}])
        );
    }
}

/// Earlier versions didn't read the transcript's own parts. So a call without a
/// payer's split has one plain total, and a payer's split was accepted although
/// the transcript divides the same total otherwise.
#[test]
fn hosted_pi_calls_in_an_earlier_form_are_not_set_aside() {
    let f = Fixture::new();
    f.call();
    f.declare(vec![f.root()]);
    assert_eq!(f.tick(1001), None);
    let restart = |text: &str, at: i64| {
        fs::write(f.folder.join("session.jsonl"), text).unwrap();
        let data_home = fs::canonicalize(f.home.path()).unwrap();
        let restarted = PiThalamusSource::from_data_home(data_home);
        restarted
            .drain_for_health(&f.state, at, &NEVER_STOP)
            .unwrap()
    };
    let one_hour = |part: i64| {
        TRANSCRIPT.replace(
            r#""cacheWrite":17"#,
            &format!(r#""cacheWrite":17,"cacheWrite1h":{part}"#),
        )
    };
    assert_eq!(restart(&one_hour(12), 1002), None);
    assert_eq!(f.count("set_aside_record"), 0);
    let whole = ("token".to_string(), 17, "usage.cacheWrite".to_string());
    assert_eq!(
        crate::refresher::harness_drain::cache_writes(&f.state),
        [whole]
    );

    let f = Fixture::new();
    f.managed();
    f.state.ordered_write(|tx| {
        tx.execute("INSERT INTO thalamus_payer_record(attempt_id,seq,incarnation,harness,session,request_kind,step_ref,recorded_at_ms,provider,model,charge_basis,auth_selection,usage_json) VALUES ('attempt',1,'first','pi','pi-synthetic-one','main','pi:response:pi-synthetic-response',1002,'anthropic','claude-sonnet-4','metered_api','synthetic-login',?1)", [r#"{"cache_write_5m_tokens":5,"cache_write_1h_tokens":12}"#]).unwrap();
        Ok(((), true))
    }).unwrap();
    f.call();
    f.declare(vec![f.root()]);
    assert_eq!(f.tick(1003), None);
    fs::write(f.folder.join("session.jsonl"), one_hour(9)).unwrap();
    let data_home = fs::canonicalize(f.home.path()).unwrap();
    let restarted = PiThalamusSource::from_data_home(data_home);
    let health = restarted.drain_for_health(&f.state, 2003, &NEVER_STOP);
    assert_eq!(health.unwrap(), None);
    assert_eq!(f.count("set_aside_record"), 0);
}

#[test]
fn pi_payer_waits_keep_copy_locations_and_compare_against_split_measurements() {
    let f = Fixture::new();
    f.managed();
    let original = TRANSCRIPT.replace(r#""reasoning":2"#, r#""reasoning":0"#);
    fs::write(f.folder.join("session.jsonl"), &original).unwrap();
    let copy_root = |folder: &str, owner: &str, transcript: &str| {
        let path = f.folder.with_file_name(folder);
        fs::create_dir(&path).unwrap();
        fs::write(path.join("session.jsonl"), transcript).unwrap();
        let mut root = f.root();
        root["path"] = json!(path);
        root["owner_session"] = json!(owner);
        root
    };
    let exact = copy_root("worker-two", "exact-copy", &original);
    let without_reasoning = original.replace(r#","reasoning":0"#, "");
    assert_ne!(original, without_reasoning);
    let conflict = copy_root("worker-three", "conflicting-copy", &without_reasoning);
    f.declare(vec![f.root(), exact, conflict]);
    assert_eq!(f.tick(1001), None);
    assert_eq!(f.acks()["read_through"], json!([]));
    assert_eq!(f.count("usage_event"), 0);

    f.state.ordered_write(|tx| {
        tx.execute("INSERT INTO thalamus_payer_record(attempt_id,seq,incarnation,harness,session,request_kind,step_ref,recorded_at_ms,provider,model,charge_basis,auth_selection,usage_json) VALUES ('attempt',1,'first','pi','pi-synthetic-one','main','pi:response:pi-synthetic-response',1002,'anthropic','claude-sonnet-4','metered_api','synthetic-login',?1)", [r#"{"cache_write_5m_tokens":5,"cache_write_1h_tokens":12}"#]).unwrap();
        Ok(((), true))
    }).unwrap();
    f.source.drain_fast(&f.state, 1002, &NEVER_STOP).unwrap();
    f.tick(1003);
    assert_eq!(f.count("usage_event"), 1);
    assert_eq!(f.count("set_aside_record"), 1);
    assert_eq!(
        f.acks()["read_through"],
        json!([
            {"session":"core-conversation","at_ms":1003},
            {"session":"exact-copy","at_ms":1003},
        ])
    );
}

#[test]
fn null_session_uses_header_for_payer_and_records_owner_and_work_class() {
    let f = Fixture::new();
    f.call();
    f.managed();
    f.declare(vec![f.root()]);
    assert_eq!(f.tick(1001), None);
    assert_eq!(f.count("usage_event"), 0);
    assert_eq!(f.acks()["read_through"], json!([]));
    f.state.ordered_write(|tx| {
        tx.execute("INSERT INTO thalamus_payer_record(attempt_id,seq,incarnation,harness,session,request_kind,step_ref,recorded_at_ms,provider,model,charge_basis,auth_selection,account_ref) VALUES ('attempt',1,'first','pi','pi-synthetic-one','main','pi:response:pi-synthetic-response',1002,'anthropic','claude-sonnet-4','metered_api','synthetic-login','synthetic-account')", []).unwrap();
        Ok(((),true))
    }).unwrap();
    f.tick(1002);
    f.state.with_conn(|conn| {
        let row = conn.query_row("SELECT producer_ref,session,work_class,charge_basis,auth_selection,account_ref FROM usage_event", [], |r| Ok((r.get::<_,String>(0)?,r.get::<_,String>(1)?,r.get::<_,String>(2)?,r.get::<_,String>(3)?,r.get::<_,String>(4)?,r.get::<_,String>(5)?))).unwrap();
        assert_eq!(row, ("pi:response:pi-synthetic-response".into(),"core-conversation".into(),"synthetic-owner".into(),"metered_api".into(),"synthetic-login".into(),"synthetic-account".into()));
        assert_eq!(conn.query_row("SELECT quantity_units FROM measurement WHERE role='input'", [], |r| r.get::<_,i64>(0)).unwrap(), 11);
        assert_eq!(conn.query_row("SELECT runner FROM usage_event", [], |r| r.get::<_,String>(0)).unwrap(), "thalamus");
        Ok(())
    }).unwrap();
    assert_eq!(
        f.acks()["read_through"],
        json!([{"session":"core-conversation","at_ms":1002}])
    );
}

#[test]
fn header_mismatch_refuses_whole_folder_by_name() {
    let f = Fixture::new();
    f.call();
    fs::write(
        f.folder.join("another.jsonl"),
        TRANSCRIPT
            .replace("pi-synthetic-one", "another-pi-session")
            .replace("pi-synthetic-response", "another-response"),
    )
    .unwrap();
    let mut root = f.root();
    root["session"] = json!("pi-synthetic-one");
    f.declare(vec![root]);
    let reason = f.tick(1001).unwrap();
    assert!(
        reason.contains("worker-one") && reason.contains("session"),
        "{reason}"
    );
    assert_eq!(f.count("usage_event"), 0);
    assert_eq!(f.acks()["read_through"], json!([]));
}

#[test]
fn refuses_path_escapes_and_pi_root_and_nested_folders() {
    for suffix in [
        "outside",
        ".pi/agent/sessions/project",
        "cortexkit/thalamus-harness/pi-sessions/worker-one/nested",
        "cortexkit/thalamus-harness/pi-sessions",
    ] {
        let f = Fixture::new();
        let outside = fs::canonicalize(f.home.path()).unwrap().join(suffix);
        fs::create_dir_all(&outside).unwrap();
        fs::write(outside.join("call.jsonl"), TRANSCRIPT).unwrap();
        let mut root = f.root();
        root["path"] = json!(outside);
        f.declare(vec![root]);
        assert!(f.tick(1001).is_some(), "{suffix}");
        assert_eq!(f.count("usage_event"), 0);
        assert_eq!(f.acks()["read_through"], json!([]));
    }
}

#[cfg(unix)]
#[test]
fn refuses_symlink_escape_and_canonical_aliases() {
    for escape in [true, false] {
        let f = Fixture::new();
        f.call();
        let alias = f.folder.with_file_name("alias");
        let target = if escape {
            f.home.path().join("outside")
        } else {
            f.folder.clone()
        };
        fs::create_dir_all(&target).unwrap();
        fs::write(target.join("call.jsonl"), TRANSCRIPT).unwrap();
        std::os::unix::fs::symlink(target, &alias).unwrap();
        let mut root = f.root();
        root["path"] = json!(alias);
        root["owner_session"] = json!("different-owner");
        f.declare(if escape {
            vec![root]
        } else {
            vec![root, f.root()]
        });
        assert!(f.tick(1001).is_some());
        assert_eq!(f.count("usage_event"), 0);
        assert_eq!(f.acks()["read_through"], json!([]));
    }
}

#[test]
fn refuses_duplicate_or_empty_owner_sessions() {
    for duplicate in [true, false] {
        let f = Fixture::new();
        f.call();
        let mut root = f.root();
        if duplicate {
            let other = f.folder.with_file_name("other");
            fs::create_dir_all(&other).unwrap();
            root["path"] = json!(other);
            f.declare(vec![root, f.root()]);
        } else {
            root["owner_session"] = json!("");
            f.declare(vec![root]);
        }
        assert!(f.tick(1001).is_some());
        assert_eq!(f.count("usage_event"), 0);
        assert_eq!(f.acks()["read_through"], json!([]));
    }
}

#[test]
fn acknowledgement_follows_commit_and_failed_commit_retries_calls() {
    let f = Fixture::new();
    f.call();
    f.declare(vec![f.root()]);
    f.state.with_conn(|conn| conn.execute_batch("CREATE TRIGGER refuse_commit BEFORE UPDATE OF last_success_ms ON source_runtime BEGIN SELECT RAISE(ABORT,'refuse commit'); END;").map_err(|e| e.to_string())).unwrap();
    assert!(f
        .source
        .drain_for_health(&f.state, 1001, &NEVER_STOP)
        .is_err());
    assert_eq!(f.count("usage_event"), 0);
    assert!(!f.ack.exists());
    f.state
        .with_conn(|conn| {
            conn.execute_batch("DROP TRIGGER refuse_commit")
                .map_err(|e| e.to_string())
        })
        .unwrap();
    f.tick(1002);
    assert_eq!(f.count("usage_event"), 1);
    assert_eq!(
        f.acks()["read_through"],
        json!([{"session":"core-conversation","at_ms":1002}])
    );
}

#[test]
fn done_empty_folder_and_no_call_file_are_acknowledged_not_before_done_time() {
    for file in [None, Some(""), Some("header")] {
        let f = Fixture::new();
        if file == Some("header") {
            fs::write(
                f.folder.join("empty.jsonl"),
                format!("{}\n", TRANSCRIPT.lines().next().unwrap()),
            )
            .unwrap();
        } else if let Some(contents) = file {
            fs::write(f.folder.join("empty.jsonl"), contents).unwrap();
        }
        let mut root = f.root();
        root["session"] = json!("pi-synthetic-one");
        f.declare(vec![root]);
        f.tick(999);
        assert_eq!(f.acks()["read_through"], json!([]));
        f.tick(1000);
        assert_eq!(
            f.acks()["read_through"],
            json!([{"session":"core-conversation","at_ms":1000}])
        );
        f.tick(2000);
        assert_eq!(f.acks()["read_through"][0]["at_ms"], 1000);
    }
}

#[test]
fn same_call_under_both_roots_is_recorded_once_without_quarantine() {
    let f = Fixture::new();
    f.call();
    let normal = f.home.path().join("pi-root");
    fs::create_dir_all(&normal).unwrap();
    fs::write(normal.join("copy.jsonl"), TRANSCRIPT).unwrap();
    let pi = crate::refresher::pi_source::PiSource::at(&normal);
    crate::refresher::run_iteration_with_pi(&f.state, &[], &pi, &NEVER_STOP);
    assert_eq!(f.count("usage_event"), 1);
    f.declare(vec![f.root()]);
    f.tick(1001);
    assert_eq!(f.count("usage_event"), 1);
    assert_eq!(f.count("rejected_delivery"), 0);
    f.state
        .with_conn(|conn| {
            assert_eq!(
                conn.query_row("SELECT session FROM usage_event", [], |r| r
                    .get::<_, String>(0))
                    .unwrap(),
                "pi-synthetic-one"
            );
            Ok(())
        })
        .unwrap();
    assert_eq!(f.acks()["read_through"].as_array().unwrap().len(), 1);
}

#[test]
fn payer_wait_blocks_ack_through_bound_and_idle_fast_lane_opens_nothing() {
    let f = Fixture::new();
    f.call();
    f.managed();
    f.declare(vec![f.root()]);
    f.tick(1001);
    assert_eq!(f.count("usage_event"), 0);
    astrocyte_readers::read_io::reset_counts();
    f.source.drain_fast(&f.state, 600_999, &NEVER_STOP).unwrap();
    assert_eq!(astrocyte_readers::read_io::counts().file_opens, 0);
    assert_eq!(f.count("usage_event"), 0);
    assert_eq!(f.acks()["read_through"], json!([]));
    f.source.drain_fast(&f.state, 601_000, &NEVER_STOP).unwrap();
    assert_eq!(f.count("usage_event"), 1);
    f.tick(601_001);
    assert_eq!(
        f.acks()["read_through"],
        json!([{"session":"core-conversation","at_ms":601_001}])
    );
    astrocyte_readers::read_io::reset_counts();
    f.source.drain_fast(&f.state, 601_002, &NEVER_STOP).unwrap();
    assert_eq!(astrocyte_readers::read_io::counts().file_opens, 0);
}

#[test]
fn shared_ack_writer_pins_claude_bytes() {
    let f = Fixture::new();
    let path = f.ack.with_file_name("claude-code.json");
    crate::refresher::declared_roots::write_ack(
        &path,
        &crate::refresher::declared_roots::Ack {
            version: 1,
            read_through: vec![crate::refresher::declared_roots::ReadThrough {
                session: "claude-session".into(),
                at_ms: 42,
            }],
        },
    )
    .unwrap();
    assert_eq!(
        fs::read(path).unwrap(),
        b"{\"version\":1,\"read_through\":[{\"session\":\"claude-session\",\"at_ms\":42}]}\n"
    );
}

#[test]
fn refuses_normal_pi_root_even_when_overridden_inside_private_layout() {
    let mut f = Fixture::new();
    f.source.normal_root = Ok(f.folder.parent().unwrap().to_path_buf());
    f.call();
    f.declare(vec![f.root()]);
    assert!(f.tick(1001).is_some());
    assert_eq!(f.count("usage_event"), 0);
    assert_eq!(f.acks()["read_through"], json!([]));
}

/// Pi's own source doesn't follow a setting that names THALAMUS's folder, so the
/// sessions there stay readable here.
#[test]
fn a_named_pi_folder_that_holds_the_declared_ones_refuses_none_of_them() {
    for above in 1..=3 {
        let mut f = Fixture::new();
        let named = f.folder.ancestors().nth(above).unwrap().to_owned();
        f.name_session_dir(named.to_str().unwrap());
        f.call();
        f.declare(vec![f.root()]);
        assert_eq!(f.tick(1001), None, "{named:?}");
        assert_eq!(f.count("usage_event"), 1);
        assert_eq!(f.acks()["read_through"].as_array().unwrap().len(), 1);
    }
}

/// Pi's own source can't read a folder below a file, so it holds no declared one.
#[test]
fn a_named_pi_folder_that_cannot_be_resolved_stops_no_declared_session() {
    let mut f = Fixture::new();
    f.name_session_dir("~/file/sessions");
    fs::write(f.home.path().join("file"), "").unwrap();
    f.call();
    f.declare(vec![f.root()]);
    assert_eq!(f.tick(1001), None);
    assert_eq!(f.count("usage_event"), 1);
}

#[test]
fn copied_call_in_two_declared_folders_keeps_first_event_and_acknowledges_both() {
    let f = Fixture::new();
    f.call();
    let other = f.folder.with_file_name("other");
    fs::create_dir_all(&other).unwrap();
    fs::write(other.join("copy.jsonl"), TRANSCRIPT).unwrap();
    let mut root = f.root();
    root["path"] = json!(other);
    root["owner_session"] = json!("other-owner");
    f.declare(vec![f.root(), root]);
    assert_eq!(f.tick(1001), None);
    assert_eq!(f.count("usage_event"), 1);
    assert_eq!(f.count("rejected_delivery"), 0);
    assert_eq!(f.acks()["read_through"].as_array().unwrap().len(), 2);
}

#[test]
fn active_sessions_are_read_without_ack_and_bad_roots_keep_history_without_new_ack() {
    let f = Fixture::new();
    f.call();
    let mut root = f.root();
    root["state"] = json!("active");
    root["done_at_ms"] = Value::Null;
    f.declare(vec![root]);
    assert_eq!(f.tick(1001), None);
    assert_eq!(f.count("usage_event"), 1);
    assert_eq!(f.acks()["read_through"], json!([]));
    fs::write(&f.roots, "{").unwrap();
    assert!(f.tick(1002).is_some());
    assert_eq!(f.count("usage_event"), 1);
    assert_eq!(f.acks()["read_through"], json!([]));
    f.declare(vec![f.root()]);
    f.tick(1003);
    assert_eq!(
        f.acks()["read_through"],
        json!([{"session":"core-conversation","at_ms":1003}])
    );
}

#[test]
fn source_is_registered_and_old_config_shape_stays_enabled_and_can_exclude_it() {
    let f = Fixture::new();
    f.call();
    f.declare(vec![f.root()]);
    assert!(crate::config::INGEST_SOURCES.contains(&SOURCE_KEY));
    assert!(crate::refresher::refresher_harness_sources()
        .iter()
        .any(|s| s.source_key() == SOURCE_KEY));
    let old: crate::config::HarnessIngest =
        serde_json::from_value(json!({"enabled":true,"exclude":[]})).unwrap();
    assert!(old.ingests(SOURCE_KEY));
    crate::managed_settings::apply(
        &f.state,
        json!({"harness_ingest":{"enabled":true,"exclude":[SOURCE_KEY]}}),
    )
    .unwrap();
    fs::write(&f.roots, "{").unwrap();
    crate::refresher::run_iteration_with_harness(&f.state, &[], &f.source, &NEVER_STOP);
    assert_eq!(f.count("usage_event"), 0);
    assert!(!f.ack.exists());
}

#[test]
fn declared_pi_history_scaling_unchanged_and_grown_files_parse_only_new_bytes() {
    use astrocyte_readers::sessions::pi::PI_PREFIX_WINDOW_BYTES;
    use std::io::Write;
    for done in [false, true] {
        let f = Fixture::new();
        let header = TRANSCRIPT.lines().next().unwrap();
        let call = TRANSCRIPT.lines().nth(1).unwrap();
        let mut transcript = format!("{header}\n");
        for index in 0..1000 {
            transcript.push_str(
                &call
                    .replace("entry-one", &format!("entry-{index}"))
                    .replace("pi-synthetic-response", &format!("response-{index}")),
            );
            transcript.push('\n');
        }
        let file = f.folder.join("session.jsonl");
        fs::write(&file, &transcript).unwrap();
        let at = 1001;
        let mut root = f.root();
        root["session"] = json!("pi-synthetic-one");
        if !done {
            root["state"] = json!("active");
            root["done_at_ms"] = Value::Null;
        }
        f.declare(vec![root.clone()]);
        assert_eq!(f.tick(at), None);
        assert_eq!(f.count("usage_event"), 1000);
        assert_eq!(
            f.source.cache.lock().unwrap().last_read.0,
            u64::try_from(transcript.len()).unwrap()
        );

        assert_eq!(f.tick(at + 30_000), None);
        let (read, hashed) = f.source.cache.lock().unwrap().last_read;
        assert_eq!(read, 0, "unchanged history was parsed again");
        assert!(
            hashed <= PI_PREFIX_WINDOW_BYTES,
            "unchanged history exceeded one tail check: {hashed}"
        );

        let appended = format!(
            "{}\n",
            call.replace("entry-one", "appended-entry")
                .replace("pi-synthetic-response", "appended-response")
        );
        fs::OpenOptions::new()
            .append(true)
            .open(&file)
            .unwrap()
            .write_all(appended.as_bytes())
            .unwrap();
        assert_eq!(f.tick(at + 60_000), None);
        let (read, hashed) = f.source.cache.lock().unwrap().last_read;
        assert_eq!(
            read,
            u64::try_from(appended.len()).unwrap(),
            "growing history was parsed again"
        );
        assert!(
            hashed <= 2 * PI_PREFIX_WINDOW_BYTES + u64::try_from(appended.len()).unwrap(),
            "growing history exceeded tail checks and appended bytes: {hashed}"
        );
        assert_eq!(f.count("usage_event"), 1001);

        let next_day = at + 86_400_000;
        assert_eq!(f.tick(next_day), None);
        let (read, hashed) = f.source.cache.lock().unwrap().last_read;
        assert_eq!(read, 0);
        assert!(
            hashed <= PI_PREFIX_WINDOW_BYTES,
            "the next day should still need at most one tail check"
        );

        root["session"] = json!("different-native-session");
        f.declare(vec![root]);
        assert!(f
            .tick(next_day + 30_000)
            .unwrap()
            .contains("session header mismatch"));
        assert_eq!(f.acks()["read_through"], json!([]));
        assert_eq!(f.count("usage_event"), 1001);
    }
}

#[test]
fn resumed_declared_pi_owner_change_keeps_waiting_calls_unacknowledged() {
    let f = Fixture::new();
    f.call();
    f.managed();
    f.declare(vec![f.root()]);
    f.tick(1001);
    let mut root = f.root();
    root["owner_session"] = json!("replacement-owner");
    f.declare(vec![root]);
    f.tick(1002);
    assert_eq!(f.count("usage_event"), 0);
    assert_eq!(f.acks()["read_through"], json!([]));
    f.tick(601_000);
    assert_eq!(f.count("usage_event"), 1);
    f.state
        .with_conn(|conn| {
            assert_eq!(
                conn.query_row("SELECT session FROM usage_event", [], |row| row
                    .get::<_, String>(0))
                    .unwrap(),
                "replacement-owner"
            );
            Ok(())
        })
        .unwrap();
    assert_eq!(
        f.acks()["read_through"],
        json!([{"session":"replacement-owner","at_ms":601_000}])
    );
}

#[test]
fn resumed_declared_pi_refusal_stays_blocked_until_a_verified_rewrite() {
    let f = Fixture::new();
    let file = f.folder.join("session.jsonl");
    fs::write(&file, format!("{TRANSCRIPT}not-json\n")).unwrap();
    f.declare(vec![f.root()]);
    assert!(f.tick(1001).is_some());
    assert!(f.tick(31_001).is_some());
    assert_eq!(f.count("usage_event"), 1);
    assert_eq!(f.acks()["read_through"], json!([]));
    fs::write(file, TRANSCRIPT).unwrap();
    assert_eq!(f.tick(61_001), None);
    assert_eq!(f.count("usage_event"), 1);
    assert_eq!(
        f.acks()["read_through"],
        json!([{"session":"core-conversation","at_ms":61_001}])
    );
}
