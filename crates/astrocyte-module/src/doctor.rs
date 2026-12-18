//! Read-only diagnostics for the Spending Tracker's on-disk store.

use std::{
    ffi::OsString,
    fs::{self, Metadata},
    io,
    path::Path,
    process::ExitCode,
};

use astrocyte_core::store::MIGRATIONS;
use astrocyte_readers::sqlite_uri::sqlite_readonly_uri;
use cortexkit_doctor::{
    module::{self, CheckError, FixOutcome, FixRefusal},
    Evidence, EvidenceValue, Finding, FindingId, Fix, Mode, PathCategory, Severity,
};
use rusqlite::{ffi, Connection, OpenFlags};

use crate::DEFAULT_MODULE_ID;

const MANIFEST: &str = include_str!("../doctor-manifest.json");
const NOT_INITIALIZED: &str =
    "The Spending Tracker hasn't started on this computer yet, so there's nothing to check.";
const IN_USE: &str = "The Spending Tracker's store is in use, so this check skipped it.";
const UNREADABLE: &str = "The Spending Tracker can't open its store, so it won't start. In Alfonso Desktop, open Backup & Restore, choose a restore point, then select Restore… beside Spending Tracker.";
const NEWER_THAN_PROGRAM: &str = "The Spending Tracker's store was upgraded by a newer build, so this build won't start on it. Run `ck upgrade` to install the newest release.";
#[cfg(any(target_os = "linux", target_os = "macos"))]
const NOT_OWNER_ONLY: &str = "The Spending Tracker's data folder or store can be read by other accounts on this computer. Run `ck module restart astrocyte` to make them readable only by you.";
const CORRUPT: &str = "The Spending Tracker's store failed its integrity check. In Alfonso Desktop, open Backup & Restore, choose a restore point, then select Restore… beside Spending Tracker.";

pub(super) fn run(args: &[OsString]) -> ExitCode {
    // None of the findings offers a fix, so the helper refuses before either callback.
    let preflight = |_: &Finding| Err(module::PreflightError::Failed);
    let fix = |_: Finding| FixOutcome::refused(FixRefusal::PlanChanged);

    #[cfg(all(feature = "test-support", debug_assertions))]
    if std::env::var_os("CORTEXKIT_DOCTOR_CONFORMANCE").is_some_and(|v| v == "1")
        && std::env::var_os("CORTEXKIT_DOCTOR_TEST_PRESENCE").is_some_and(|v| v == "no_presence")
    {
        let hooks = module::Hooks {
            presence: std::sync::Arc::new(|_, _| module::Outcome::NoPresence),
            ..module::Hooks::default()
        };
        return module::run_with(args, check, preflight, fix, MANIFEST, hooks);
    }

    module::run(args, check, preflight, fix, MANIFEST)
}

fn check(mode: Mode) -> Result<Vec<Finding>, CheckError> {
    // Normal startup may fall back to HOME, but doctor is confined to the runner's
    // data home. With an absolute XDG_DATA_HOME the shared resolver uses it first.
    let home = std::env::var_os("XDG_DATA_HOME")
        .filter(|home| Path::new(home).is_absolute())
        .ok_or(CheckError)?;
    let store = cortexkit_store_types::module_store_path(DEFAULT_MODULE_ID);
    check_store(Path::new(&home), &store, mode)
}

fn check_store(home: &Path, store: &str, mode: Mode) -> Result<Vec<Finding>, CheckError> {
    let path = Path::new(store);
    if let Some(finding) = sidecar_finding(path, path)? {
        return Ok(vec![finding]);
    }
    let resolved = match fs::canonicalize(path) {
        Ok(resolved) if fs::canonicalize(home).is_ok_and(|home| resolved.starts_with(home)) => {
            resolved
        }
        Err(error) if error.kind() == io::ErrorKind::NotFound => {
            return Ok(vec![finding(
                "state.not_initialized",
                Severity::Info,
                NOT_INITIALIZED,
                [],
            )?]);
        }
        _ => return Ok(vec![unreadable(path, ffi::SQLITE_CANTOPEN)?]),
    };
    // SQLite resolves symlinks; a store reached through an alias can have
    // sidecars beside its target rather than beside the alias.
    if resolved != path {
        if let Some(finding) = sidecar_finding(&resolved, path)? {
            return Ok(vec![finding]);
        }
    }
    let metadata = match fs::metadata(&resolved) {
        Ok(metadata) if metadata.is_file() => metadata,
        _ => return Ok(vec![unreadable(path, ffi::SQLITE_CANTOPEN)?]),
    };

    let mut findings = Vec::new();
    let uri = format!("{}&immutable=1", sqlite_readonly_uri(store));
    match Connection::open_with_flags(
        uri,
        OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_URI,
    )
    .and_then(|conn| schema_version(&conn).map(|version| (conn, version)))
    {
        Ok((conn, version)) => {
            if let Some(finding) = schema_finding(version)? {
                findings.push(finding);
            }
            if mode == Mode::Full {
                // A failed query also means the integrity check could not pass.
                let problems = integrity_problems(&conn);
                if !matches!(problems, Ok(0)) {
                    findings.push(finding(
                        "store.corrupt",
                        Severity::Error,
                        CORRUPT,
                        [
                            ("path", data_path(path)),
                            ("problem_count", EvidenceValue::Count(problems.unwrap_or(0))),
                        ],
                    )?);
                }
            }
        }
        Err(error) => findings.push(unreadable(path, sqlite_code(&error))?),
    }
    #[cfg(any(target_os = "linux", target_os = "macos"))]
    if let Some(finding) = permissions(path, &metadata)? {
        findings.push(finding);
    }
    #[cfg(not(any(target_os = "linux", target_os = "macos")))]
    let _ = metadata;
    Ok(findings)
}

fn sidecar_finding(store: &Path, evidence_path: &Path) -> Result<Option<Finding>, CheckError> {
    let sidecars = ["-wal", "-shm"].map(|suffix| {
        let mut sidecar = store.as_os_str().to_os_string();
        sidecar.push(suffix);
        metadata_if_present(fs::symlink_metadata(sidecar))
    });
    if sidecars.iter().any(|result| matches!(result, Ok(Some(_)))) {
        return finding(
            "store.in_use",
            Severity::Info,
            IN_USE,
            [("path", data_path(evidence_path))],
        )
        .map(Some);
    }
    // If access to either sidecar is denied, opening SQLite is not safe.
    if sidecars.iter().any(Result::is_err) {
        return unreadable(evidence_path, ffi::SQLITE_CANTOPEN).map(Some);
    }
    Ok(None)
}

fn metadata_if_present(result: io::Result<Metadata>) -> io::Result<Option<Metadata>> {
    match result {
        Ok(metadata) => Ok(Some(metadata)),
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(None),
        Err(error) => Err(error),
    }
}

fn schema_version(conn: &Connection) -> rusqlite::Result<u32> {
    conn.query_row(
        "SELECT version FROM cortexkit_schema_version WHERE namespace = ?1 ORDER BY version DESC LIMIT 1",
        [DEFAULT_MODULE_ID],
        |row| row.get(0),
    )
}

fn schema_finding(version: u32) -> Result<Option<Finding>, CheckError> {
    let program = MIGRATIONS
        .iter()
        .map(|migration| migration.version)
        .max()
        .ok_or(CheckError)?;
    if version <= program {
        return Ok(None);
    }
    finding(
        "store.newer_than_program",
        Severity::Error,
        NEWER_THAN_PROGRAM,
        [
            ("store_version", EvidenceValue::Version(version.to_string())),
            (
                "program_version",
                EvidenceValue::Version(program.to_string()),
            ),
        ],
    )
    .map(Some)
}

fn integrity_problems(conn: &Connection) -> rusqlite::Result<u64> {
    let mut check = conn.prepare("PRAGMA quick_check")?;
    let mut rows = check.query([])?;
    let mut problems = 0;
    while let Some(row) = rows.next()? {
        if row.get::<_, String>(0)? != "ok" {
            problems += 1;
        }
    }
    Ok(problems)
}

fn unreadable(path: &Path, code: i32) -> Result<Finding, CheckError> {
    finding(
        "store.unreadable",
        Severity::Error,
        UNREADABLE,
        [
            ("path", data_path(path)),
            ("sqlite_code", EvidenceValue::Code(code.to_string())),
        ],
    )
}

fn sqlite_code(error: &rusqlite::Error) -> i32 {
    match error {
        rusqlite::Error::SqliteFailure(error, _) => error.extended_code,
        rusqlite::Error::QueryReturnedNoRows => ffi::SQLITE_DONE,
        _ => ffi::SQLITE_MISMATCH,
    }
}

#[cfg(any(target_os = "linux", target_os = "macos"))]
fn permissions(path: &Path, metadata: &Metadata) -> Result<Option<Finding>, CheckError> {
    use std::os::unix::fs::PermissionsExt;

    let file_mode = metadata.permissions().mode() & 0o777;
    let directory = path.parent().ok_or(CheckError)?;
    let dir_mode = fs::metadata(directory)
        .ok()
        .map_or(0, |metadata| metadata.permissions().mode() & 0o777);
    let mode_code = |mode| EvidenceValue::Code(format!("{mode:04o}"));
    let mut evidence = Vec::new();
    if file_mode & !0o600 != 0 {
        evidence.extend([("path", data_path(path)), ("mode", mode_code(file_mode))]);
    }
    if dir_mode & !0o700 != 0 {
        let names = if evidence.is_empty() {
            ("path", "mode")
        } else {
            ("directory_path", "directory_mode")
        };
        evidence.extend([
            (names.0, data_path(directory)),
            (names.1, mode_code(dir_mode)),
        ]);
    }
    if evidence.is_empty() {
        return Ok(None);
    }
    finding(
        "permissions.not_owner_only",
        Severity::Warning,
        NOT_OWNER_ONLY,
        evidence,
    )
    .map(Some)
}

fn data_path(path: &Path) -> EvidenceValue {
    EvidenceValue::Path {
        category: PathCategory::Data,
        path: path.to_string_lossy().into_owned(),
    }
}

fn finding(
    id: &str,
    severity: Severity,
    summary: &str,
    evidence: impl IntoIterator<Item = (&'static str, EvidenceValue)>,
) -> Result<Finding, CheckError> {
    let id = FindingId::new(id).map_err(|_| CheckError)?;
    let evidence = evidence
        .into_iter()
        .map(|(name, value)| Evidence::new(name, value))
        .collect::<Result<_, _>>()
        .map_err(|_| CheckError)?;
    Finding::new(id, severity, summary, evidence, Fix::none(false)).map_err(|_| CheckError)
}

#[cfg(all(test, any(target_os = "linux", target_os = "macos")))]
mod tests {
    use std::{fs, os::unix::fs::PermissionsExt};

    #[test]
    fn doctor_restart_tightens_store_and_directory_permissions() {
        let home = tempfile::tempdir().unwrap();
        let directory = home.path().join("cortexkit").join("astrocyte");
        let store = directory.join("store.db");
        let open = || crate::open_state_at_store(store.to_str().unwrap()).unwrap();
        drop(open());

        fs::set_permissions(&directory, fs::Permissions::from_mode(0o755)).unwrap();
        fs::set_permissions(&store, fs::Permissions::from_mode(0o644)).unwrap();
        let _state = open();

        let mode = |path| fs::metadata(path).unwrap().permissions().mode() & 0o777;
        assert_eq!(mode(&directory), 0o700);
        assert_eq!(mode(&store), 0o600);
    }
}
