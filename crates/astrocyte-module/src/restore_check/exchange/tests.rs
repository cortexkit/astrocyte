use super::*;
use crate::restore_check::latest_schema;
use cortexkit_restore::{folder::restore_json_sha256, run::RunState};
use rusqlite::{config::DbConfig, Connection};
use serde_json::{json, Value};
use std::{collections::BTreeMap, ffi::OsString};

const RUN: &str = "rr_1234";
const BILL: &str = "INSERT INTO statement VALUES ('s','provider','a',0,1,'USD',2)";

struct Fixture {
    _temp: tempfile::TempDir,
    root: PathBuf,
    data: PathBuf,
    store: PathBuf,
    lease: PathBuf,
    handoff: PathBuf,
    source: PathBuf,
    undo: PathBuf,
}

impl Fixture {
    fn new() -> Self {
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path().to_path_buf();
        let data = root.join("data");
        let handoff = root.join("handoff");
        let entry = handoff.join("entry");
        let undo = root.join("undo");
        fs::create_dir(&data).unwrap();
        fs::create_dir_all(&entry).unwrap();
        subc_os::create_private_directory_exclusive(&undo).unwrap();
        let store = data.join("store.db");
        let descriptor = storage_descriptor_at_store(store.to_str().unwrap());
        let opened = cortexkit_store::open_sqlite(&descriptor).unwrap();
        astrocyte_core::store::migrate_store(&opened).unwrap();
        drop(opened);
        let lease = fs::read_dir(&data)
            .unwrap()
            .map(|entry| entry.unwrap().path())
            .find(|path| path.extension().is_some_and(|ext| ext == "lease"))
            .expect("the real writer created its lease file");
        let source = entry.join("database name");
        fs::copy(&store, &source).unwrap();
        Connection::open(&source)
            .unwrap()
            .execute_batch(BILL)
            .unwrap();
        let fixture = Self {
            _temp: temp,
            root,
            data,
            store,
            lease,
            handoff,
            source,
            undo,
        };
        fixture.write_document(fixture.document());
        fixture
    }

    fn document(&self) -> Value {
        let file = format!("{:x}", Sha256::digest(fs::read(&self.source).unwrap()));
        let digest = format!("{:x}", Sha256::digest(format!("{file}  database name\n")));
        json!({
            "format":"engram-restore/v1", "module":"astrocyte", "this_computer":false,
            "run":"backup", "undo":self.undo,
            "entries":[{"id":"astrocyte/store", "path":"entry", "to":"store.db", "to_is":"file",
                        "formats":{"store.db":latest_schema()}, "digest":digest}]
        })
    }

    fn write_document(&self, document: Value) {
        fs::write(
            self.handoff.join("restore.json"),
            serde_json::to_vec(&document).unwrap(),
        )
        .unwrap();
    }

    fn service(&self, phase: Phase) -> RestoreRunReply {
        let mut plan = Plan::default();
        plan.backup.commit_hash = "1".repeat(64);
        let mut body = json!({
            "op":"restore.run", "state":"running", "run":RUN, "confirmed_at_ms":1,
            "plan_sha256":plan.canonical_digest().unwrap(), "plan":plan,
            "step":{"phase":phase,"module":"astrocyte", "undo":self.undo, "storage":{
                "module_id":"astrocyte", "storage_namespace":"default",
                "isolation":{"kind":"module"},"backend":{"backend":"sqlite","path":self.store}
            }}
        });
        if phase != Phase::Undo {
            body["step"]["folder"] = json!(self.handoff);
            body["step"]["document_sha256"] = json!(restore_json_sha256(&self.handoff).unwrap());
        }
        RestoreRunReply::from_value(body).unwrap()
    }

    fn call(&self, phase: Phase, with_run: bool) -> Call {
        let mut args = Vec::<OsString>::new();
        if phase == Phase::Undo {
            args.extend(["--undo".into(), self.undo.clone().into_os_string()]);
        } else {
            args.push(self.handoff.clone().into_os_string());
        }
        if phase == Phase::Check {
            args.push("--check".into());
        }
        if with_run {
            args.extend(["--run".into(), RUN.into()]);
        }
        args.push("--json".into());
        Call::parse(args).unwrap()
    }

    fn execute(
        &self,
        call: Call,
        lookup: impl FnMut(&str) -> Option<RestoreRunReply>,
        free_bytes: u64,
        boundary: impl FnMut(Boundary) -> io::Result<()>,
    ) -> (Answer, Vec<Value>) {
        let mut out = Vec::new();
        let mut progress = Progress::new(&mut out, "bytes");
        let answer = execute(
            call,
            lookup,
            &mut progress,
            Environment {
                manual_store: || self.store.to_str().unwrap().to_owned(),
                free_bytes: |_: &Path| Ok(free_bytes),
                boundary,
            },
        )
        .unwrap();
        let progress = out
            .split(|byte| *byte == b'\n')
            .filter(|line| !line.is_empty())
            .map(|line| serde_json::from_slice(line).unwrap())
            .collect();
        (answer, progress)
    }

    fn run(&self, phase: Phase, stop: Option<Boundary>) -> Answer {
        let reply = self.service(phase);
        let mut stopped = false;
        let (answer, _) = self.execute(
            self.call(phase, true),
            |id| {
                assert_eq!(id, RUN);
                Some(reply.clone())
            },
            u64::MAX,
            |point| {
                if Some(point) == stop {
                    stopped = true;
                    return Err(io::Error::other("interrupted at a filesystem boundary"));
                }
                Ok(())
            },
        );
        assert_eq!(
            stopped,
            stop.is_some(),
            "stop point {stop:?} was not reached: {answer:?}"
        );
        answer
    }

    fn manual(&self, phase: Phase) -> Answer {
        self.execute(
            self.call(phase, false),
            |_| panic!("a manual call asked the service"),
            u64::MAX,
            |_| Ok(()),
        )
        .0
    }

    fn snapshot(&self) -> Tree {
        tree(&self.root, Some(&self.lease))
    }

    fn old_files(&self) {
        for (name, bytes) in [
            ("store.db-wal", b"".as_slice()),
            ("store.db-shm", b""),
            ("store.db-journal", b"\0old journal"),
            ("restored.json", b"old marker"),
            ("restored-refused.json", b"old refusal"),
            ("restored-progress.json", b"old progress"),
            ("settings.json", b"settings stay"),
            ("runtime.log", b"logs stay"),
            ("backup-list.json", b"backup list stays"),
        ] {
            fs::write(self.data.join(name), bytes).unwrap();
        }
    }

    fn clear_undo_for_retry(&self) {
        // The coordinator clears a completed undo folder before the next place.
        fs::remove_dir_all(&self.undo).unwrap();
        subc_os::create_private_directory_exclusive(&self.undo).unwrap();
    }
}

type Tree = BTreeMap<PathBuf, Option<Vec<u8>>>;

fn tree(root: &Path, except: Option<&Path>) -> Tree {
    let mut snapshot = Tree::new();
    let mut dirs = vec![root.to_path_buf()];
    while let Some(dir) = dirs.pop() {
        for entry in fs::read_dir(dir).unwrap() {
            let path = entry.unwrap().path();
            if Some(path.as_path()) == except {
                continue;
            }
            let relative = path.strip_prefix(root).unwrap().to_path_buf();
            if path.is_dir() {
                snapshot.insert(relative, None);
                dirs.push(path);
            } else {
                snapshot.insert(relative, Some(fs::read(path).unwrap()));
            }
        }
    }
    snapshot
}

// Name the files independently of the exchange implementation: omitting one
// from its move list must leave these tests with a mismatch.
const FILES: [&str; 7] = [
    "store.db",
    "store.db-wal",
    "store.db-shm",
    "store.db-journal",
    "restored.json",
    "restored-refused.json",
    "restored-progress.json",
];

fn ledger_files(folder: &Path) -> Tree {
    FILES
        .into_iter()
        .filter_map(|name| match fs::read(folder.join(name)) {
            Ok(bytes) => Some((PathBuf::from(name), Some(bytes))),
            Err(error) if error.kind() == io::ErrorKind::NotFound => None,
            Err(error) => panic!("read {name}: {error}"),
        })
        .collect()
}

fn assert_recovered(fixture: &Fixture, old: &Tree, new: Option<&Tree>) {
    assert_eq!(fixture.run(Phase::Undo, None).code, "undone");
    assert_eq!(&tree(&fixture.data, Some(&fixture.lease)), old);
    let taken_back = fixture.undo.join("taken-back");
    if let Some(new) = new {
        assert!(taken_back.is_dir());
        assert_eq!(&tree(&taken_back, None), new);
    } else {
        assert!(!taken_back.exists());
    }
    assert!(!fixture.undo.join("taken-back.partial").exists());
    let recovered = fixture.snapshot();
    assert_eq!(fixture.run(Phase::Undo, None).code, "undone");
    assert_eq!(fixture.snapshot(), recovered);
    fixture.clear_undo_for_retry();
    assert_eq!(fixture.run(Phase::Place, None).code, "placed");
    assert_eq!(
        fs::read(&fixture.store).unwrap(),
        fs::read(&fixture.source).unwrap()
    );
    assert!(fixture.data.join("restored.json").exists());
}

#[test]
fn restore_command_place_interruptions_restore_every_old_file() {
    use Boundary::*;

    let steps = [StageCreated, LedgerStaged, RunRechecked]
        .into_iter()
        .chain(FILES.map(OldMoved))
        .chain([
            WitnessStaged,
            ExchangeRecorded,
            MarkerStaged,
            MarkerPublished,
            LedgerPublished,
        ]);
    for stop in steps {
        let fixture = Fixture::new();
        fixture.old_files();
        let old = tree(&fixture.data, Some(&fixture.lease));
        let handoff = tree(&fixture.handoff, None);
        assert_eq!(
            fixture.run(Phase::Place, Some(stop)).result,
            AnswerResult::Refused
        );
        let exchanged = matches!(
            stop,
            ExchangeRecorded | MarkerStaged | MarkerPublished | LedgerPublished
        );
        assert_eq!(
            fixture.undo.join("exchanged.json").exists(),
            exchanged,
            "{stop:?}"
        );
        let new = exchanged.then(|| ledger_files(&fixture.data));
        if let Some(new) = &new {
            let marker_published = matches!(stop, MarkerPublished | LedgerPublished);
            assert_eq!(
                new.contains_key(Path::new("restored.json")),
                marker_published
            );
            assert_eq!(
                new.contains_key(Path::new("store.db")),
                stop == LedgerPublished
            );
            if marker_published {
                let marker = cortexkit_restore::folder::Restored::take(&fixture.data)
                    .unwrap()
                    .unwrap();
                assert_eq!(marker.handoff.undo.as_deref(), fixture.undo.to_str());
            }
        }
        assert_recovered(&fixture, &old, new.as_ref());
        assert_eq!(tree(&fixture.handoff, None), handoff);
    }
}

#[test]
fn restore_command_undo_interruptions_never_take_old_files_back_as_new() {
    use Boundary::*;

    let steps = [TakeBackStarted]
        .into_iter()
        .chain(FILES.map(NewMoved))
        .chain([TakeBackPublished])
        .chain(FILES.map(OldReturned));
    for stop in steps {
        let fixture = Fixture::new();
        fixture.old_files();
        let old = tree(&fixture.data, Some(&fixture.lease));
        assert_eq!(fixture.run(Phase::Place, None).code, "placed");
        for name in FILES
            .into_iter()
            .filter(|name| !matches!(*name, "store.db" | "restored.json"))
        {
            fs::write(fixture.data.join(name), format!("new {name}")).unwrap();
        }
        let new = ledger_files(&fixture.data);
        assert_eq!(
            fixture.run(Phase::Undo, Some(stop)).result,
            AnswerResult::Refused
        );
        assert_recovered(&fixture, &old, Some(&new));
    }
    for (place_stop, undo_stop) in [
        (StageCreated, StageRemoved),
        (WitnessStaged, WitnessStageRemoved),
        (MarkerStaged, MarkerStageRemoved),
    ] {
        let fixture = Fixture::new();
        fixture.old_files();
        let old = tree(&fixture.data, Some(&fixture.lease));
        assert_eq!(
            fixture.run(Phase::Place, Some(place_stop)).result,
            AnswerResult::Refused
        );
        assert_eq!(
            fixture.run(Phase::Undo, Some(undo_stop)).result,
            AnswerResult::Refused
        );
        let empty = Tree::new();
        assert_recovered(
            &fixture,
            &old,
            (place_stop == MarkerStaged).then_some(&empty),
        );
    }
    for stop in [UndoneStaged, UndonePublished] {
        let fixture = Fixture::new();
        fixture.old_files();
        let old = ledger_files(&fixture.data);
        assert_eq!(fixture.run(Phase::Place, None).code, "placed");
        // A successful first start has already acknowledged the restored ledger.
        fs::remove_file(fixture.data.join("restored.json")).unwrap();
        let new = ledger_files(&fixture.data);
        assert_eq!(
            fixture.run(Phase::Undo, Some(stop)).result,
            AnswerResult::Refused
        );
        assert_eq!(ledger_files(&fixture.data), old);
        assert_eq!(ledger_files(&fixture.undo.join("taken-back")), new);
        let marker = fixture.data.join("undone.json");
        assert_eq!(marker.exists(), stop == UndonePublished);
        if stop == UndoneStaged {
            let result = fixture.run(Phase::Undo, Some(UndoneStageRemoved));
            assert_eq!(result.result, AnswerResult::Refused);
        }
        assert_eq!(fixture.run(Phase::Undo, None).code, "undone");
        assert!(marker.is_file());
        assert!(!fixture.data.join("undone.json.partial").exists());
        let before = fixture.snapshot();
        assert_eq!(fixture.run(Phase::Undo, None).code, "undone");
        assert_eq!(fixture.snapshot(), before);
        fs::remove_file(&marker).unwrap();
        assert_eq!(fixture.run(Phase::Undo, None).code, "undone");
        assert!(marker.is_file());
        assert_eq!(fixture.snapshot(), before);
    }
}

#[test]
fn restore_command_empty_undo_is_a_noop_even_for_the_lease() {
    let fixture = Fixture::new();
    fixture.old_files();
    let before = tree(&fixture.root, None);
    assert_eq!(fixture.manual(Phase::Undo).code, "undone");
    assert_eq!(fixture.run(Phase::Undo, None).code, "undone");
    assert_eq!(tree(&fixture.root, None), before);
}

#[test]
fn restore_command_manual_check_place_and_undo_preserve_the_old_files() {
    let fixture = Fixture::new();
    let before = fixture.snapshot();
    let answer = fixture.manual(Phase::Check);
    assert_eq!(answer.code, "would_place");
    assert!(answer.needs_bytes.unwrap() >= fixture.source.metadata().unwrap().len());
    assert_eq!(fixture.snapshot(), before);
    assert_eq!(fixture.manual(Phase::Place).code, "placed");
    let new = ledger_files(&fixture.data);
    assert_eq!(fixture.manual(Phase::Undo).code, "undone");
    assert!(!fixture.data.join("undone.json").exists());
    assert_eq!(tree(&fixture.undo.join("taken-back"), None), new);
    assert_eq!(
        fs::read(&fixture.store).unwrap(),
        before[Path::new("data/store.db")]
            .as_ref()
            .unwrap()
            .as_slice()
    );
}

#[test]
fn restore_command_pending_undo_blocks_live_here_and_stopped_check_until_removed() {
    let fixture = Fixture::new();
    let marker = fixture.data.join(UNDONE_NAME);
    let mark_pending = || {
        fs::write(
            &marker,
            serde_json::to_vec(&Undone::new(fixture.undo.join(TAKEN_BACK))).unwrap(),
        )
        .unwrap();
    };
    let descriptor = storage_descriptor_at_store(fixture.store.to_str().unwrap());
    let live =
        crate::state::SharedState::from_store(cortexkit_store::open_sqlite(&descriptor).unwrap())
            .unwrap();
    let here = || crate::ops::dispatch(&live, crate::ops::OP_RESTORE_HERE, json!({})).unwrap();
    let empty = json!({"here_now":[]});
    assert_eq!(here(), empty);
    mark_pending();
    assert_eq!(here()["refused"]["code"], "spending_history_here");
    fs::remove_file(&marker).unwrap();
    assert_eq!(here(), empty);
    drop(live);

    let check = || fixture.run(Phase::Check, None);
    assert_eq!(check().result, AnswerResult::WouldPlace);
    mark_pending();
    let refusal = check();
    assert_eq!(refusal.code, "spending_history_here");
    assert_eq!(
        refusal.sentence,
        "Spending from before an undo is still waiting to be counted."
    );
    fs::remove_file(&marker).unwrap();
    assert_eq!(check().result, AnswerResult::WouldPlace);
}

#[test]
fn restore_command_undo_refuses_a_marker_for_another_folder_before_moving_files() {
    let fixture = Fixture::new();
    assert_eq!(fixture.run(Phase::Place, None).code, "placed");
    let other = fixture.root.join("another-undo/taken-back");
    fs::write(
        fixture.data.join("undone.json"),
        serde_json::to_vec(&Undone::new(other)).unwrap(),
    )
    .unwrap();
    let before = fixture.snapshot();
    let refusal = fixture.run(Phase::Undo, None);
    assert_eq!(
        refusal.sentence,
        "The undo marker names a different taken-back folder."
    );
    assert_eq!(fixture.snapshot(), before);
}

#[test]
fn restore_command_refuses_a_bill_added_only_to_the_wal_after_check() {
    let fixture = Fixture::new();
    assert_eq!(fixture.run(Phase::Check, None).code, "would_place");
    let database_before = fs::read(&fixture.store).unwrap();
    let writer = Connection::open(&fixture.store).unwrap();
    writer
        .set_db_config(DbConfig::SQLITE_DBCONFIG_NO_CKPT_ON_CLOSE, true)
        .unwrap();
    writer
        .execute_batch("PRAGMA journal_mode=WAL; PRAGMA wal_autocheckpoint=0")
        .unwrap();
    writer.execute_batch(BILL).unwrap();
    drop(writer);
    assert_eq!(fs::read(&fixture.store).unwrap(), database_before);
    assert!(fixture.data.join("store.db-wal").metadata().unwrap().len() > 0);
    let before = fixture.snapshot();
    let refusal = fixture.run(Phase::Place, None);
    assert_eq!(refusal.code, "spending_history_here");
    assert_eq!(
        serde_json::to_value(refusal).unwrap()["causes"][0]["module"],
        "astrocyte"
    );
    assert_eq!(fixture.snapshot(), before);
}

#[test]
fn restore_command_refuses_stopped_records_even_with_replace() {
    let fixture = Fixture::new();
    Connection::open(&fixture.store)
        .unwrap()
        .execute_batch(BILL)
        .unwrap();
    let before = fixture.snapshot();
    assert_eq!(
        fixture.run(Phase::Check, None).code,
        "spending_history_here"
    );
    assert_eq!(
        fixture.run(Phase::Place, None).code,
        "spending_history_here"
    );
    let call = Call::parse([fixture.handoff.clone().into_os_string(), "--replace".into()]).unwrap();
    let refusal = fixture
        .execute(
            call,
            |_| panic!("a manual call asked the service"),
            u64::MAX,
            |_| Ok(()),
        )
        .0;
    assert_eq!(refusal.code, "spending_history_here");
    assert_eq!(fixture.snapshot(), before);
}

#[test]
fn restore_command_refuses_a_damaged_store_and_held_lease_without_changes() {
    let fixture = Fixture::new();
    let descriptor = storage_descriptor_at_store(fixture.store.to_str().unwrap());
    let lease = acquire_store_lease(&descriptor).unwrap();
    // Windows lets nobody read the lease file while it is held.
    let before = fixture.snapshot();
    assert_eq!(fixture.run(Phase::Check, None).code, "in_use");
    assert_eq!(fixture.run(Phase::Place, None).code, "in_use");
    assert_eq!(fixture.snapshot(), before);
    drop(lease);
    fs::write(&fixture.store, b"unreadable store").unwrap();
    let before = fixture.snapshot();
    for phase in [Phase::Check, Phase::Place] {
        let reply = fixture.run(phase, None);
        assert_eq!(reply.code, "here_unreadable");
        let wire = serde_json::to_value(reply).unwrap();
        assert_eq!(
            wire["causes"],
            json!([
                {"code": "store_damaged", "group": "disk", "module": "astrocyte",
                 "values": {"folder": fixture.data}}
            ])
        );
    }
    assert_eq!(fixture.snapshot(), before);
}

#[test]
fn restore_command_rechecks_the_running_step_after_doing_work() {
    for changed in ["stopped", "missing", "digest", "folder", "phase"] {
        let fixture = Fixture::new();
        fixture.old_files();
        let before = fixture.snapshot();
        let first = fixture.service(Phase::Place);
        let mut next = first.clone();
        let step = next.step.as_mut().unwrap();
        match changed {
            "stopped" => next.state = RunState::Stopped,
            "digest" => step.document_sha256 = Some("2".repeat(64)),
            "folder" => step.folder = Some(fixture.undo.clone()),
            "phase" => step.phase = Phase::Undo,
            _ => {}
        }
        let mut calls = 0;
        let (answer, progress) = fixture.execute(
            fixture.call(Phase::Place, true),
            |_| {
                calls += 1;
                match calls {
                    1 => Some(first.clone()),
                    2 if changed != "missing" => Some(next.clone()),
                    2 => None,
                    _ => panic!("the run was asked more than twice"),
                }
            },
            u64::MAX,
            |_| Ok(()),
        );
        assert_eq!(calls, 2);
        assert_eq!(answer.code, "run_unknown", "{changed}");
        assert!(progress[0]["progress"]["done"].as_u64().unwrap() > 0);
        assert_eq!(fixture.snapshot(), before, "{changed}");
    }
}

#[test]
fn restore_command_rejects_an_unconfirmed_step_or_document() {
    for field in [
        "phase",
        "folder",
        "module",
        "document_sha256",
        "missing_digest",
        "undo",
    ] {
        let fixture = Fixture::new();
        let mut reply = fixture.service(Phase::Place);
        let step = reply.step.as_mut().unwrap();
        match field {
            "phase" => step.phase = Phase::Check,
            "folder" => step.folder = Some(fixture.undo.clone()),
            "module" => step.module = "other".into(),
            "document_sha256" => step.document_sha256 = Some("2".repeat(64)),
            "missing_digest" => step.document_sha256 = None,
            "undo" => step.undo = Some(fixture.handoff.clone()),
            _ => unreachable!(),
        }
        let before = fixture.snapshot();
        let (answer, progress) = fixture.execute(
            fixture.call(Phase::Place, true),
            |_| Some(reply.clone()),
            u64::MAX,
            |_| Ok(()),
        );
        assert_eq!(answer.code, "run_unknown", "{field}");
        assert!(progress.is_empty(), "{field}");
        assert_eq!(fixture.snapshot(), before, "{field}");
    }
    let fixture = Fixture::new();
    assert_eq!(fixture.run(Phase::Place, None).code, "placed");
    let mut reply = fixture.service(Phase::Undo);
    reply.step.as_mut().unwrap().undo = Some(fixture.handoff.clone());
    let before = fixture.snapshot();
    let (answer, progress) = fixture.execute(
        fixture.call(Phase::Undo, true),
        |_| Some(reply.clone()),
        u64::MAX,
        |_| Ok(()),
    );
    assert_eq!(answer.code, "run_unknown");
    assert!(progress.is_empty());
    assert_eq!(fixture.snapshot(), before);
}

#[test]
fn restore_command_refuses_wrong_source_other_module_bad_digest_and_version_disagreement() {
    for field in ["source", "module", "digest", "formats", "actual_newer"] {
        let fixture = Fixture::new();
        if field == "actual_newer" {
            Connection::open(&fixture.source).unwrap().execute(
                "INSERT INTO cortexkit_schema_version (namespace,version,applied_at_unix) VALUES ('astrocyte',?1,0)",
                [i64::try_from(latest_schema() + 1).unwrap()],
            ).unwrap();
        }
        let mut document = fixture.document();
        let expected = match field {
            "source" => {
                document["computer"] = json!({"machine_id":"00000000000000000000000001"});
                "folder_unreadable"
            }
            "module" => {
                document["module"] = json!("other");
                "other_module"
            }
            "digest" => {
                document["entries"][0]["digest"] = json!("2".repeat(64));
                "folder_unreadable"
            }
            "formats" => {
                document["entries"][0]["formats"]["store.db"] = json!(latest_schema() - 1);
                "folder_unreadable"
            }
            "actual_newer" => {
                document["entries"][0]
                    .as_object_mut()
                    .unwrap()
                    .remove("formats");
                "update_required"
            }
            _ => unreachable!(),
        };
        fixture.write_document(document);
        let before = fixture.snapshot();
        assert_eq!(fixture.run(Phase::Check, None).code, expected, "{field}");
        assert_eq!(fixture.snapshot(), before, "{field}");
        assert_eq!(fixture.run(Phase::Place, None).code, expected, "{field}");
        assert_eq!(fixture.snapshot(), before, "{field}");
    }
}

#[test]
fn restore_command_refuses_too_little_room_before_verifying_or_copying() {
    let fixture = Fixture::new();
    let before = fixture.snapshot();
    let reply = fixture.service(Phase::Place);
    let (answer, progress) = fixture.execute(
        fixture.call(Phase::Place, true),
        |_| Some(reply.clone()),
        1,
        |_| Ok(()),
    );
    assert_eq!(answer.code, "no_room");
    let values = &serde_json::to_value(answer).unwrap()["values"];
    assert_eq!(values["free_bytes"], 1);
    assert!(values["needs_bytes"].as_u64().unwrap() >= fixture.source.metadata().unwrap().len());
    assert!(progress.is_empty());
    assert_eq!(fixture.snapshot(), before);
}

#[test]
fn restore_command_refuses_unknown_undo_files_and_old_file_collisions() {
    let fixture = Fixture::new();
    fs::write(fixture.undo.join("unrelated"), b"unrelated").unwrap();
    let before = fixture.snapshot();
    assert_eq!(fixture.manual(Phase::Undo).code, "folder_unreadable");
    assert_eq!(fixture.snapshot(), before);
    fs::remove_file(fixture.undo.join("unrelated")).unwrap();
    fs::write(fixture.undo.join("store.db"), b"conflicting old ledger").unwrap();
    fs::write(fixture.undo.join("restored.json"), b"old marker").unwrap();
    let before = fixture.snapshot();
    assert_eq!(fixture.manual(Phase::Undo).code, "folder_unreadable");
    assert_eq!(fixture.snapshot(), before);
}

#[cfg(unix)]
#[test]
fn restore_command_refuses_links_in_either_direction() {
    let fixture = Fixture::new();
    let linked = fixture.root.join("outside");
    fs::write(&linked, b"unrelated").unwrap();
    let log = fixture.data.join("store.db-wal");
    std::os::unix::fs::symlink(&linked, &log).unwrap();
    let before = fixture.snapshot();
    for phase in [Phase::Check, Phase::Place] {
        let reply = fixture.run(phase, None);
        assert_eq!(reply.code, "here_unreadable");
        assert!(serde_json::to_value(reply).unwrap().get("causes").is_none());
    }
    assert_eq!(fixture.snapshot(), before);
    assert_eq!(fs::read_link(&log).unwrap(), linked);
    fs::remove_file(&log).unwrap();
    assert_eq!(fixture.run(Phase::Place, None).code, "placed");
    let taken = fixture.undo.join("taken-back.partial");
    std::os::unix::fs::symlink(&fixture.data, &taken).unwrap();
    let before = tree(&fixture.data, Some(&fixture.lease));
    assert_eq!(fixture.run(Phase::Undo, None).code, "folder_unreadable");
    assert_eq!(tree(&fixture.data, Some(&fixture.lease)), before);
    assert_eq!(fs::read_link(&taken).unwrap(), fixture.data);
    assert_eq!(fs::read(linked).unwrap(), b"unrelated");
}

#[cfg(unix)]
#[test]
fn restore_command_refuses_a_link_at_the_handoff_or_undo_folder() {
    let mut fixture = Fixture::new();
    let old_data = tree(&fixture.data, Some(&fixture.lease));
    let handoff = fixture.handoff.clone();
    let handoff_link = fixture.root.join("handoff-link");
    std::os::unix::fs::symlink(&handoff, &handoff_link).unwrap();
    fixture.handoff = handoff_link.clone();
    assert_eq!(fixture.manual(Phase::Check).code, "folder_unreadable");
    assert_eq!(fixture.manual(Phase::Place).code, "folder_unreadable");
    assert_eq!(&fs::read_link(handoff_link).unwrap(), &handoff);

    fixture.handoff = handoff;
    let undo = fixture.undo.clone();
    let undo_link = fixture.root.join("undo-link");
    std::os::unix::fs::symlink(&undo, &undo_link).unwrap();
    fixture.undo = undo_link.clone();
    fixture.write_document(fixture.document());
    assert_eq!(fixture.manual(Phase::Check).code, "folder_unreadable");
    assert_eq!(fixture.manual(Phase::Place).code, "folder_unreadable");
    assert_eq!(fixture.manual(Phase::Undo).code, "folder_unreadable");
    assert_eq!(fs::read_link(undo_link).unwrap(), undo);
    assert_eq!(tree(&fixture.data, Some(&fixture.lease)), old_data);
    assert!(tree(&undo, None).is_empty());
}

#[test]
fn restore_command_check_and_place_refuse_either_leftover_stage() {
    let fixture = Fixture::new();
    let undo = Directory::private(files::resolve_named_folder(&fixture.undo).unwrap()).unwrap();
    let names = StageNames::for_undo(&undo).unwrap();
    for name in [names.marker, names.ledger] {
        let stage = fixture.data.join(name);
        fs::write(&stage, b"unfinished copy").unwrap();
        let before = fixture.snapshot();
        for phase in [Phase::Check, Phase::Place] {
            let refusal = fixture.run(phase, None);
            assert_eq!(refusal.code, "folder_unreadable");
            assert_eq!(
                refusal.sentence,
                "Undo the interrupted placement before trying again."
            );
            assert_eq!(fixture.snapshot(), before);
        }
        fs::remove_file(stage).unwrap();
    }
}

#[test]
fn restore_command_manual_place_does_not_vouch_for_the_documents_run_id() {
    let fixture = Fixture::new();
    let mut document = fixture.document();
    document["restore_run"] = json!(RUN);
    fixture.write_document(document);
    assert_eq!(fixture.manual(Phase::Place).code, "placed");
    let restored = cortexkit_restore::folder::Restored::take(&fixture.data)
        .unwrap()
        .unwrap();
    // Both facts would let the first start skip its integrity scan.
    assert!(restored.handoff.entries[0].digest.is_some());
    assert_eq!(restored.handoff.restore_run, None);
}

fn assert_old_store_has_its_log(fixture: &Fixture, original: &[u8]) {
    if fs::read(&fixture.store).is_ok_and(|bytes| bytes == original) {
        assert_eq!(fs::read(fixture.data.join("store.db-wal")).unwrap(), b"");
    }
}

#[test]
fn restore_command_old_ledger_moves_away_before_its_log() {
    let fixture = Fixture::new();
    fixture.old_files();
    let original = fs::read(&fixture.store).unwrap();
    let reply = fixture.service(Phase::Place);
    let (answer, _) = fixture.execute(
        fixture.call(Phase::Place, true),
        |_| Some(reply.clone()),
        u64::MAX,
        |_| {
            assert_old_store_has_its_log(&fixture, &original);
            Ok(())
        },
    );
    assert_eq!(answer.code, "placed");
}

#[test]
fn restore_command_old_ledger_returns_after_its_log() {
    let fixture = Fixture::new();
    fixture.old_files();
    let original = fs::read(&fixture.store).unwrap();
    assert_eq!(fixture.run(Phase::Place, None).code, "placed");
    let reply = fixture.service(Phase::Undo);
    let (answer, _) = fixture.execute(
        fixture.call(Phase::Undo, true),
        |_| Some(reply.clone()),
        u64::MAX,
        |_| {
            assert_old_store_has_its_log(&fixture, &original);
            Ok(())
        },
    );
    assert_eq!(answer.code, "undone");
    assert_eq!(fs::read(&fixture.store).unwrap(), original);
}

#[test]
fn restore_command_take_back_collision_moves_no_other_file() {
    let fixture = Fixture::new();
    assert_eq!(fixture.run(Phase::Place, None).code, "placed");
    let partial = fixture.undo.join("taken-back.partial");
    subc_os::create_private_directory_exclusive(&partial).unwrap();
    fs::write(partial.join("store.db-wal"), b"already moved").unwrap();
    fs::write(fixture.data.join("store.db-wal"), b"still here").unwrap();
    let before = fixture.snapshot();
    let refusal = fixture.run(Phase::Undo, None);
    assert_eq!(refusal.code, "folder_unreadable");
    assert_eq!(
        refusal.sentence,
        "store.db-wal already exists in both restore folders."
    );
    assert_eq!(fixture.snapshot(), before);
}

#[test]
fn restore_command_undo_folder_cannot_contain_the_data_folder() {
    let mut fixture = Fixture::new();
    let nested = fixture.undo.join("data");
    fs::rename(&fixture.data, &nested).unwrap();
    fixture.lease = nested.join(fixture.lease.file_name().unwrap());
    fixture.store = nested.join("store.db");
    for store in [
        fixture.store.clone(),
        fixture.root.join("alias/undo/data/store.db"),
    ] {
        if store != fixture.store {
            let alias = fixture.root.join("alias");
            #[cfg(unix)]
            std::os::unix::fs::symlink(&fixture.root, &alias).unwrap();
            #[cfg(windows)]
            {
                let result = std::process::Command::new("cmd.exe")
                    .args(["/d", "/c", "mklink", "/j"])
                    .arg(&alias)
                    .arg(&fixture.root)
                    .output()
                    .unwrap();
                assert!(result.status.success(), "{result:?}");
            }
            // Do not walk the alias: it points back to the test's root.
        }
        fixture.store = store;
        let before = tree(&fixture.undo, Some(&fixture.lease));
        for phase in [Phase::Check, Phase::Place, Phase::Undo] {
            let refusal = fixture.run(phase, None);
            assert_eq!(refusal.code, "folder_unreadable");
            assert_eq!(
                refusal.sentence,
                "The undo folder cannot contain the destination ledger."
            );
            assert_eq!(tree(&fixture.undo, Some(&fixture.lease)), before);
        }
    }
}

#[test]
fn restore_command_place_leaves_a_nonempty_undo_folder_and_ledger_alone() {
    let fixture = Fixture::new();
    fs::write(fixture.undo.join("unrelated"), b"keep these bytes").unwrap();
    let before = tree(&fixture.root, None);
    let refusal = fixture.run(Phase::Place, None);
    assert_eq!(refusal.code, "folder_unreadable");
    assert_eq!(
        refusal.sentence,
        "A placement requires an empty undo folder."
    );
    assert_eq!(tree(&fixture.root, None), before);
}
