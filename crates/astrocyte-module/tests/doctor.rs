//! Run the real CLI with the same empty environment and XDG roots as `ck doctor`.

mod common;

use std::{
    collections::BTreeMap,
    fs, io,
    path::{Path, PathBuf},
    process::Command,
};

use astrocyte_core::store::{migrate_store, storage_descriptor_at_store, MIGRATIONS, STORE_CHAIN};
use common::{ckdev_binary, entries_under, output_within_guard};
use cortexkit_doctor::{CheckOutput, EvidenceValue, Finding, FixClass, PathCategory, Severity};
use cortexkit_doctor_conformance::{Adapter, Outcome};
use cortexkit_store::{open_sqlite, HarmlessStep, MarkedChain, Migration};
use rusqlite::{config::DbConfig, ffi, Connection};

struct Homes {
    root: tempfile::TempDir,
    /// The person's home, or their local application data on Windows.
    home: PathBuf,
    data: PathBuf,
    config: PathBuf,
}

const HOME: &str = if cfg!(windows) {
    "LOCALAPPDATA"
} else {
    "HOME"
};

impl Homes {
    fn new() -> Self {
        let root = tempfile::tempdir().unwrap();
        // URI query and fragment characters must stay part of the filename.
        let data = root.path().join("data # %");
        let config = root.path().join("config");
        fs::create_dir(&data).unwrap();
        fs::create_dir(&config).unwrap();
        Self {
            home: root.path().to_owned(),
            root,
            data,
            config,
        }
    }

    fn store(&self) -> PathBuf {
        store_path(&self.data)
    }

    fn check(&self, full: bool) -> Vec<Finding> {
        let mut command = Command::new(ckdev_binary());
        command
            .args(["doctor", "check"])
            .env_clear()
            .env("XDG_DATA_HOME", &self.data)
            .env("XDG_CONFIG_HOME", &self.config)
            .env(HOME, &self.home)
            // Read a finding's detail and commands, too.
            .env("CORTEXKIT_DOCTOR_READS", "finding-extras/v1");
        if full {
            command.arg("--full");
        }
        command.arg("--json");
        let output = output_within_guard(&mut command, "ckdev-astrocyte doctor check");
        assert!(output.status.success(), "{output:?}");
        CheckOutput::decode(&output.stdout)
            .unwrap()
            .findings()
            .to_vec()
    }
}

fn store_path(root: &Path) -> PathBuf {
    root.join("cortexkit").join("astrocyte").join("store.db")
}

fn build_version() -> u32 {
    MIGRATIONS.last().unwrap().version
}

fn idle_store(path: &Path, version: u32) -> Connection {
    let parent = path.parent().unwrap();
    fs::create_dir_all(parent).unwrap();
    let conn = Connection::open(path).unwrap();
    conn.execute_batch(
        "PRAGMA journal_mode=WAL;
         PRAGMA user_version=9999;
         CREATE TABLE cortexkit_schema_version (
           namespace TEXT NOT NULL, version INTEGER NOT NULL, applied_at_unix INTEGER NOT NULL,
           PRIMARY KEY(namespace, version)
         );
         INSERT INTO cortexkit_schema_version VALUES ('other-module', 9999, 0);",
    )
    .unwrap();
    conn.execute(
        "INSERT INTO cortexkit_schema_version VALUES ('astrocyte', ?1, 0)",
        [version],
    )
    .unwrap();
    make_owner_only(path);
    conn
}

/// Give the store and its folder the rights that the Tracker gives them.
fn make_owner_only(store: &Path) {
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        fs::set_permissions(store.parent().unwrap(), fs::Permissions::from_mode(0o700)).unwrap();
        fs::set_permissions(store, fs::Permissions::from_mode(0o600)).unwrap();
    }
    #[cfg(not(unix))]
    let _ = store;
}

fn expect_one<'a>(findings: &'a [Finding], id: &str, severity: Severity) -> &'a Finding {
    let [finding] = findings else {
        panic!("expected only {id}; got {findings:?}")
    };
    assert_eq!(finding.id().as_str(), id);
    assert_eq!(finding.severity(), severity);
    assert_eq!(finding.fix().class(), FixClass::None);
    assert!(!finding.fix().needs_stop());
    assert!(finding.fix().plan().is_none());
    finding
}

fn evidence<'a>(finding: &'a Finding, name: &str) -> &'a EvidenceValue {
    finding
        .evidence()
        .iter()
        .find(|item| item.name() == name)
        .unwrap()
        .value()
}

fn assert_path(finding: &Finding, name: &str, path: &Path) {
    let EvidenceValue::Path {
        category,
        path: recorded,
    } = evidence(finding, name)
    else {
        panic!("{name} isn't path evidence");
    };
    assert_eq!(*category, PathCategory::Data);
    assert_eq!(Path::new(recorded), path);
}

#[test]
fn doctor_missing_store() {
    let homes = Homes::new();
    expect_one(&homes.check(false), "state.not_initialized", Severity::Info);
    assert!(entries_under(&homes.data).is_empty());
    assert!(entries_under(&homes.config).is_empty());
}

/// The connection stands in for a running Spending Tracker. The store's schema is
/// newer than the program, but what a check reads can be outdated a moment later,
/// so it only reports that the store is in use.
#[test]
fn doctor_store_in_use_is_not_checked() {
    let homes = Homes::new();
    let running = idle_store(&homes.store(), build_version() + 1);
    for full in [false, true] {
        expect_one(&homes.check(full), "store.in_use", Severity::Info);
    }
    drop(running);
    expect_one(
        &homes.check(false),
        "store.newer_than_program",
        Severity::Error,
    );
}

/// A program that was ended by force leaves its newest changes in the `-wal` file.
/// They belong to the store, and reading them must not change a file.
#[test]
fn doctor_reads_the_log_that_a_stopped_module_left() {
    let homes = Homes::new();
    let path = homes.store();
    drop(idle_store(&path, build_version()));
    fs::write(path.with_file_name("astrocyte.lease"), "").unwrap();
    let conn = Connection::open(&path).unwrap();
    conn.set_db_config(DbConfig::SQLITE_DBCONFIG_NO_CKPT_ON_CLOSE, true)
        .unwrap();
    conn.execute(
        "UPDATE cortexkit_schema_version SET version=version+1 WHERE namespace='astrocyte'",
        [],
    )
    .unwrap();
    drop(conn);
    let log = path.with_file_name("store.db-wal");
    assert!(fs::metadata(log).unwrap().len() > 0);

    let before = snapshot(&homes.data);
    for full in [false, true] {
        let findings = homes.check(full);
        expect_one(&findings, "store.newer_than_program", Severity::Error);
        assert!(snapshot(&homes.data) == before, "the check changed a file");
    }
}

/// People move this folder to a larger disk and leave a link in its place.
#[cfg(unix)]
#[test]
fn doctor_checks_a_store_whose_folder_was_moved() {
    let homes = Homes::new();
    let moved = homes.config.join("astrocyte");
    drop(idle_store(&moved.join("store.db"), build_version() + 1));
    let folder = homes.store().parent().unwrap().to_path_buf();
    fs::create_dir_all(folder.parent().unwrap()).unwrap();
    std::os::unix::fs::symlink(moved, folder).unwrap();
    expect_one(
        &homes.check(false),
        "store.newer_than_program",
        Severity::Error,
    );
}

#[test]
fn doctor_store_that_is_a_folder_can_not_be_opened() {
    let homes = Homes::new();
    let path = homes.store();
    fs::create_dir_all(&path).unwrap();
    let findings = homes.check(false);
    let finding = expect_one(&findings, "store.unreadable", Severity::Error);
    assert_path(finding, "path", &path);
}

#[test]
fn doctor_unreadable_store_without_namespace_row() {
    let homes = Homes::new();
    let path = homes.store();
    let conn = idle_store(&path, build_version());
    conn.execute(
        "DELETE FROM cortexkit_schema_version WHERE namespace='astrocyte'",
        [],
    )
    .unwrap();
    drop(conn);
    let findings = homes.check(false);
    let finding = expect_one(&findings, "store.unreadable", Severity::Error);
    assert_path(finding, "path", &path);
    assert_eq!(
        evidence(finding, "sqlite_code"),
        &EvidenceValue::Code(ffi::SQLITE_DONE.to_string())
    );
}

#[test]
fn doctor_unreadable_store_with_missing_or_damaged_schema_records() {
    for (sql, code) in [
        ("DROP TABLE cortexkit_schema_version", ffi::SQLITE_ERROR),
        (
            "UPDATE cortexkit_schema_version SET version='bad' WHERE namespace='astrocyte'",
            ffi::SQLITE_MISMATCH,
        ),
    ] {
        let homes = Homes::new();
        let path = homes.store();
        let conn = idle_store(&path, build_version());
        conn.execute_batch(sql).unwrap();
        drop(conn);
        let before = snapshot(&homes.data);
        let findings = homes.check(false);
        let finding = expect_one(&findings, "store.unreadable", Severity::Error);
        assert_eq!(
            evidence(finding, "sqlite_code"),
            &EvidenceValue::Code(code.to_string())
        );
        assert_eq!(snapshot(&homes.data), before);
        // The folder can hold a sound ledger, so nothing suggests moving it.
        assert!(finding.summary().contains("won't start"));
        assert!(finding.commands().is_empty() && finding.detail().is_none());
    }
}

#[test]
fn doctor_damaged_store_in_a_folder_that_commands_cannot_name() {
    let refused = |homes: &mut Homes| {
        // The contract refuses text that could hold a secret.
        homes.data = homes.data.join("0123456789abcdef".repeat(2));
    };
    let outside = |homes: &mut Homes| homes.home = homes.root.path().join("home");
    for place in [refused as fn(&mut Homes), outside] {
        let mut homes = Homes::new();
        place(&mut homes);
        fs::create_dir_all(homes.store().parent().unwrap()).unwrap();
        fs::write(homes.store(), [0; 512]).unwrap();
        make_owner_only(&homes.store());
        let findings = homes.check(false);
        let finding = expect_one(&findings, "store.unreadable", Severity::Error);
        // Stopping and starting without the rename would change nothing.
        assert!(finding.commands().is_empty());
        assert!(finding.summary().contains("move its data folder aside"));
        assert!(finding.detail().is_some());
    }
}

/// The commands of a damaged store lead to a new start with the old folder kept.
#[test]
fn doctor_damaged_store_names_the_way_to_start_over() {
    let mut homes = Homes::new();
    homes.data = homes.data.join("Uli's $data");
    let folder = homes.store().parent().unwrap().to_owned();
    let taken = folder.with_file_name("astrocyte-damaged");
    fs::create_dir_all(&folder).unwrap();
    fs::create_dir(&taken).unwrap();
    fs::write(homes.store(), [0; 512]).unwrap();
    make_owner_only(&homes.store());
    let findings = homes.check(false);
    let finding = expect_one(&findings, "store.unreadable", Severity::Error);
    for word in ["damaged", "Stop it", "aside", "start it again"] {
        assert!(finding.summary().contains(word), "{}", finding.summary());
    }
    assert!(finding.detail().unwrap().contains("only copy"));
    let [stop, rename, start] = finding.commands() else {
        panic!("{:?}", finding.commands());
    };
    assert_eq!(stop, "ck module stop astrocyte");
    assert_eq!(start, "ck module start astrocyte");

    let mut shell = if cfg!(windows) {
        let mut shell = Command::new("powershell");
        shell.args(["-NoProfile", "-NonInteractive", "-Command"]);
        shell
    } else {
        let mut shell = Command::new("sh");
        shell.arg("-c");
        shell
    };
    // The commands can end in a public report, which must not name the account.
    let home = homes.home.to_str().unwrap();
    assert!(!rename.contains(home), "{rename}");
    let shell = shell.arg(rename).env(HOME, home);
    let output = output_within_guard(shell, "the suggested rename");
    assert!(output.status.success(), "{rename}: {output:?}");
    assert!(!folder.exists());
    let aside = folder.with_file_name("astrocyte-damaged-2");
    assert_eq!(fs::read(aside.join("store.db")).unwrap(), [0; 512]);
    assert_eq!(fs::read_dir(taken).unwrap().count(), 0);
    expect_one(&homes.check(false), "state.not_initialized", Severity::Info);
}

#[cfg(unix)]
#[test]
fn doctor_does_not_open_a_store_file_linked_to_another_folder() {
    let homes = Homes::new();
    let outside = homes.config.join("outside.db");
    drop(idle_store(&outside, build_version() + 1));
    let path = homes.store();
    fs::create_dir_all(path.parent().unwrap()).unwrap();
    std::os::unix::fs::symlink(outside, &path).unwrap();

    expect_one(&homes.check(false), "store.not_checked", Severity::Info);
}

#[test]
fn doctor_unreadable_invalid_sqlite_store() {
    let homes = Homes::new();
    let path = homes.store();
    drop(idle_store(&path, build_version()));
    fs::write(&path, [0; 512]).unwrap();
    let findings = homes.check(false);
    let finding = expect_one(&findings, "store.unreadable", Severity::Error);
    assert_path(finding, "path", &path);
    assert_eq!(
        evidence(finding, "sqlite_code"),
        &EvidenceValue::Code(ffi::SQLITE_NOTADB.to_string())
    );
}

#[test]
fn doctor_newer_store() {
    let homes = Homes::new();
    let version = build_version() + 1;
    drop(idle_store(&homes.store(), version));
    for full in [false, true] {
        let findings = homes.check(full);
        let finding = expect_one(&findings, "store.newer_than_program", Severity::Error);
        assert_eq!(
            evidence(finding, "store_version"),
            &EvidenceValue::Version(version.to_string())
        );
        assert_eq!(
            evidence(finding, "program_version"),
            &EvidenceValue::Version(build_version().to_string())
        );
        assert!(finding.summary().contains("ck upgrade"));
    }
}

#[test]
fn doctor_store_compatibility_does_not_invent_error_codes_for_unreadable_marks() {
    let homes = Homes::new();
    let path = homes.store();
    let conn = idle_store(&path, build_version() + 1);
    conn.execute_batch(
        "CREATE TABLE cortexkit_schema_needed(namespace TEXT PRIMARY KEY, version INTEGER NOT NULL);
         INSERT INTO cortexkit_schema_needed VALUES ('astrocyte', 'bad');",
    ).unwrap();
    drop(conn);
    let before = snapshot(&homes.data);
    for full in [false, true] {
        let findings = homes.check(full);
        let result = expect_one(&findings, "store.unreadable", Severity::Error);
        assert_path(result, "path", &path);
        assert!(result
            .evidence()
            .iter()
            .all(|entry| entry.name() != "sqlite_code"));
        assert_eq!(snapshot(&homes.data), before);
    }
}

#[test]
fn doctor_store_compatibility_checks_marked_next_steps_read_only() {
    let next = build_version() + 1;
    let migrations = [Migration {
        version: next,
        statements: "CREATE TABLE future_notes (note TEXT NOT NULL);",
    }];
    let harmless = [HarmlessStep {
        version: next,
        because: "the old program ignores this table and usage events need no note",
    }];
    for marks in [&harmless[..], &[]] {
        let homes = Homes::new();
        let path = homes.store();
        let descriptor = storage_descriptor_at_store(path.to_str().unwrap());
        let store = open_sqlite(&descriptor).unwrap();
        assert!(migrate_store(&store).unwrap().can_serve());
        let upgraded = store
            .migrate_marked("astrocyte", MarkedChain::new(&migrations, marks))
            .unwrap();
        assert_eq!(upgraded.migrated.recorded, next);
        let expected_needed = if marks.is_empty() {
            next
        } else {
            STORE_CHAIN.needed()
        };
        assert_eq!(upgraded.needed, Some(expected_needed));
        drop(store);

        let before = snapshot(&homes.data);
        for full in [false, true] {
            let findings = homes.check(full);
            if marks.is_empty() {
                expect_one(&findings, "store.newer_than_program", Severity::Error);
            } else {
                assert!(findings.is_empty(), "harmless step: {findings:?}");
            }
            assert_eq!(snapshot(&homes.data), before);
        }
    }
}

#[test]
fn doctor_older_store_has_no_findings() {
    let homes = Homes::new();
    drop(idle_store(&homes.store(), build_version() - 1));
    assert!(homes.check(false).is_empty());
    assert!(homes.check(true).is_empty());
}

#[cfg(any(target_os = "linux", target_os = "macos"))]
#[test]
fn doctor_wide_permissions_on_store_or_data_directory() {
    use std::os::unix::fs::PermissionsExt;

    let homes = Homes::new();
    let store = homes.store();
    drop(idle_store(&store, build_version()));
    for (path, wide, tight) in [
        (&*store, 0o644, 0o600),
        (store.parent().unwrap(), 0o750, 0o700),
    ] {
        fs::set_permissions(path, fs::Permissions::from_mode(wide)).unwrap();
        let findings = homes.check(false);
        let finding = expect_one(&findings, "permissions.not_owner_only", Severity::Warning);
        assert_path(finding, "path", path);
        assert_eq!(
            evidence(finding, "mode"),
            &EvidenceValue::Code(format!("{wide:04o}"))
        );
        assert!(finding.summary().contains("ck module restart astrocyte"));
        assert_eq!(
            fs::metadata(path).unwrap().permissions().mode() & 0o777,
            wide
        );
        fs::set_permissions(path, fs::Permissions::from_mode(tight)).unwrap();
    }
}

#[test]
fn doctor_integrity_is_full_only() {
    let homes = Homes::new();
    let path = homes.store();
    let conn = idle_store(&path, build_version());
    // Mark an existing table strict so quick_check finds its invalid stored type.
    conn.execute_batch(
        "CREATE TABLE damaged(n INTEGER);
         INSERT INTO damaged VALUES ('not an integer');
         PRAGMA writable_schema=ON;
         UPDATE sqlite_schema SET sql='CREATE TABLE damaged(n INTEGER) STRICT' WHERE name='damaged';
         PRAGMA writable_schema=OFF;",
    )
    .unwrap();
    drop(conn);

    assert!(homes.check(false).is_empty());
    let findings = homes.check(true);
    let finding = expect_one(&findings, "store.corrupt", Severity::Error);
    assert_path(finding, "path", &path);
    assert_eq!(evidence(finding, "problem_count"), &EvidenceValue::Count(1));
    assert!(finding.summary().contains("start it again"));
    assert_eq!(finding.commands().len(), 3);
}

fn snapshot(root: &Path) -> BTreeMap<String, Option<Vec<u8>>> {
    entries_under(root)
        .into_iter()
        .map(|name| {
            let path = Path::new(&name);
            let bytes = path.is_file().then(|| fs::read(path).unwrap());
            (name, bytes)
        })
        .collect()
}

#[test]
fn doctor_current_idle_store_is_read_only() {
    let homes = Homes::new();
    drop(idle_store(&homes.store(), build_version()));
    fs::write(homes.config.join("sentinel"), "keep config intact").unwrap();
    let data = snapshot(&homes.data);
    let config = snapshot(&homes.config);
    for full in [false, true] {
        let findings = homes.check(full);
        let after = snapshot(&homes.data);
        assert!(
            data.keys().eq(after.keys()),
            "data entries changed: {:?} -> {:?}",
            data.keys(),
            after.keys()
        );
        for (path, bytes) in after {
            assert!(data[&path] == bytes, "changed {path}");
        }
        assert_eq!(snapshot(&homes.config), config);
        assert!(findings.is_empty(), "current idle store: {findings:?}");
    }
}

struct DoctorAdapter(PathBuf);

impl Adapter for DoctorAdapter {
    fn program(&self) -> &Path {
        &self.0
    }

    fn seed(&mut self, data: &Path, config: &Path) -> io::Result<()> {
        drop(idle_store(&store_path(data), build_version() + 1));
        fs::write(config.join("sentinel"), "keep config intact")
    }

    fn non_prompting(&self) -> bool {
        cfg!(all(feature = "test-support", debug_assertions))
    }
}

#[test]
fn doctor_conformance() {
    let rules = cortexkit_doctor_conformance::run(&mut DoctorAdapter(ckdev_binary()));
    for name in [
        "output.valid",
        "check.read_only",
        "check.full",
        "manifest.valid",
        "manifest.digest",
        "cli.help",
    ] {
        assert!(
            rules.iter().any(|rule| rule.name == name),
            "missing rule {name}"
        );
    }
    for rule in rules {
        let expected = if rule.name.starts_with("fix.") {
            matches!(rule.outcome, Outcome::Skipped { .. })
        } else {
            matches!(rule.outcome, Outcome::Passed)
        };
        assert!(expected, "{}: {:?}", rule.name, rule.outcome);
    }
}
