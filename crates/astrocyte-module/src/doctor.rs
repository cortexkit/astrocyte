//! Read-only diagnostics for the Spending Tracker's on-disk store.

use std::{ffi::OsString, io, path::Path, process::ExitCode};

use astrocyte_core::store::STORE_CHAIN;
use astrocyte_module::restore_check::open_read_only as open;
use cortexkit_doctor::{
    module::{self, CheckError, FixOutcome, FixRefusal},
    store::{NotRead, Store},
    Evidence, EvidenceValue, Finding, FindingId, Fix, Mode, PathCategory, Severity,
};
use cortexkit_store::MarkedOutcome;
use rusqlite::{ffi, Connection};

use crate::DEFAULT_MODULE_ID;

const MANIFEST: &str = include_str!("../doctor-manifest.json");
const NOT_INITIALIZED: &str =
    "The Spending Tracker hasn't started on this computer yet, so there's nothing to check.";
const UNREADABLE: &str = "The Spending Tracker can't read its data, so it won't start. Check that its data folder belongs to your account, then run `ck module restart astrocyte`.";
// The summary names the way out as well: `ck doctor` before 0.25.68 shows
// neither the detail nor the commands.
const DAMAGED: &str = "The Spending Tracker's data is damaged, so it can't count spending or check limits. Stop it, move its data folder aside, then start it again.";
const NEWER_THAN_PROGRAM: &str = "The Spending Tracker's store was upgraded by a newer build, so this build won't start on it. Run `ck upgrade` to install the newest release.";
#[cfg(any(target_os = "linux", target_os = "macos"))]
const NOT_OWNER_ONLY: &str = "The Spending Tracker's data folder or store can be read by other accounts on this computer. Run `ck module restart astrocyte` to make them readable only by you.";
const CORRUPT: &str = "Part of the Spending Tracker's data is damaged, so figures can be wrong. To start over, stop it, move its data folder aside, then start it again.";
const STARTING_OVER: &str = "It then starts with an empty ledger. Your spending limits and settings stay. Calls that still stand in the files of your chat apps are counted again; the rest of the history is missing in Analytics.\nDon't delete the folder that you moved aside: it can hold the only copy of your records.";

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
    std::env::var_os("XDG_DATA_HOME")
        .filter(|home| Path::new(home).is_absolute())
        .ok_or(CheckError)?;
    let store = cortexkit_store_types::module_store_path(DEFAULT_MODULE_ID);
    check_store(&store, mode)
}

fn check_store(store: &str, mode: Mode) -> Result<Vec<Finding>, CheckError> {
    let path = Path::new(store);
    #[cfg_attr(windows, allow(unused_mut))]
    let mut findings = match Store::new(path).read(|uri| inspect(uri, path, mode)) {
        Ok(Some(findings)) => findings?,
        Ok(None) => {
            return Ok(vec![finding(
                "state.not_initialized",
                Severity::Info,
                NOT_INITIALIZED,
                [],
            )?]);
        }
        // A store that this account may not open, or that isn't a file, stops the
        // Spending Tracker's start as well.
        Err(NotRead::CannotAsk(error))
            if matches!(
                error.kind(),
                io::ErrorKind::PermissionDenied
                    | io::ErrorKind::NotADirectory
                    | io::ErrorKind::InvalidInput
            ) =>
        {
            return Ok(vec![unreadable(path, Some(ffi::SQLITE_CANTOPEN))?]);
        }
        Err(not_read) => return Ok(vec![not_read.finding()]),
    };
    #[cfg(any(target_os = "linux", target_os = "macos"))]
    if let Some(finding) = permissions(path)? {
        findings.push(finding);
    }
    Ok(findings)
}

/// Read the store under the URI that the doctor library allows for it. The
/// connection must be closed on return, because the library asks again then
/// whether anybody has used the store meanwhile.
fn inspect(uri: &str, path: &Path, mode: Mode) -> Result<Vec<Finding>, CheckError> {
    let conn = match open(uri) {
        Ok(conn) => conn,
        Err(error) => return Ok(vec![unreadable(path, Some(sqlite_code(&error)))?]),
    };
    // The shared check treats absent version records like a fresh store. A
    // Doctor check of an existing file must still report them as unreadable.
    if let Err(error) = schema_version(&conn) {
        return Ok(vec![unreadable(path, Some(sqlite_code(&error)))?]);
    }
    let outcome = match STORE_CHAIN.check(&conn, DEFAULT_MODULE_ID) {
        Ok(outcome) => outcome,
        // The store library does not expose the SQLite code for this read.
        Err(_) => return Ok(vec![unreadable(path, None)?]),
    };
    let mut findings = Vec::from_iter(schema_finding(outcome)?);
    if mode == Mode::Full {
        // A failed query also means the integrity check could not pass.
        let problems = integrity_problems(&conn);
        if !matches!(problems, Ok(0)) {
            let found = finding(
                "store.corrupt",
                Severity::Error,
                CORRUPT,
                [
                    ("path", data_path(path)),
                    ("problem_count", EvidenceValue::Count(problems.unwrap_or(0))),
                ],
            )?;
            findings.push(start_over(found, path)?);
        }
    }
    Ok(findings)
}

fn schema_version(conn: &Connection) -> rusqlite::Result<u32> {
    conn.query_row(
        "SELECT version FROM cortexkit_schema_version WHERE namespace = ?1 ORDER BY version DESC LIMIT 1",
        [DEFAULT_MODULE_ID],
        |row| row.get(0),
    )
}

fn schema_finding(outcome: MarkedOutcome) -> Result<Option<Finding>, CheckError> {
    if outcome.can_serve() {
        return Ok(None);
    }
    finding(
        "store.newer_than_program",
        Severity::Error,
        NEWER_THAN_PROGRAM,
        [
            (
                "store_version",
                EvidenceValue::Version(outcome.migrated.recorded.to_string()),
            ),
            (
                "program_version",
                EvidenceValue::Version(outcome.migrated.chain_max.to_string()),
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

fn unreadable(path: &Path, code: Option<i32>) -> Result<Finding, CheckError> {
    let mut evidence = vec![("path", data_path(path))];
    if let Some(code) = code {
        evidence.push(("sqlite_code", EvidenceValue::Code(code.to_string())));
    }
    // An extended result code keeps its primary code in the lowest byte.
    let damaged =
        code.is_some_and(|code| matches!(code & 0xff, ffi::SQLITE_CORRUPT | ffi::SQLITE_NOTADB));
    if !damaged {
        // Moving the folder aside could hide a sound ledger.
        return finding("store.unreadable", Severity::Error, UNREADABLE, evidence);
    }
    start_over(
        finding("store.unreadable", Severity::Error, DAMAGED, evidence)?,
        path,
    )
}

/// Name the three steps, with the rename as this system writes it.
///
/// `ck doctor --issue` copies commands into a public report unchanged, so they
/// name the folder from the person's home and never with the account's name.
fn start_over(finding: Finding, store: &Path) -> Result<Finding, CheckError> {
    let finding = finding.with_detail(STARTING_OVER).map_err(|_| CheckError)?;
    let commands = store.parent().and_then(|folder| {
        let home = std::env::var_os(if cfg!(windows) {
            "LOCALAPPDATA"
        } else {
            "HOME"
        })?;
        let below_home = folder.strip_prefix(home).ok()?;
        // `mv` onto an existing folder would move this one inside it.
        let aside = (1..100)
            .map(|n| match n {
                1 => "astrocyte-damaged".to_owned(),
                n => format!("astrocyte-damaged-{n}"),
            })
            .find(|name| !folder.with_file_name(name).exists())?;
        let moved = if cfg!(windows) {
            let path = below_home.to_str()?.replace('`', "``").replace('$', "`$");
            format!(r#"Rename-Item -LiteralPath "$env:LOCALAPPDATA\{path}" -NewName '{aside}'"#)
        } else {
            let quoted = |path: &Path| Some(path.to_str()?.replace('\'', r"'\''"));
            format!(
                "mv ~/'{}' ~/'{}'",
                quoted(below_home)?,
                quoted(&below_home.with_file_name(aside))?
            )
        };
        Some(vec![
            "ck module stop astrocyte".into(),
            moved,
            "ck module start astrocyte".into(),
        ])
    });
    // Only the text remains for a folder outside the home, or with a name that
    // the contract refuses, such as one with a line break.
    Ok(commands
        .and_then(|commands| finding.clone().with_commands(commands).ok())
        .unwrap_or(finding))
}

fn sqlite_code(error: &rusqlite::Error) -> i32 {
    match error {
        rusqlite::Error::SqliteFailure(error, _) => error.extended_code,
        rusqlite::Error::QueryReturnedNoRows => ffi::SQLITE_DONE,
        _ => ffi::SQLITE_MISMATCH,
    }
}

#[cfg(any(target_os = "linux", target_os = "macos"))]
fn permissions(path: &Path) -> Result<Option<Finding>, CheckError> {
    use std::os::unix::fs::PermissionsExt;

    let mode =
        |path| std::fs::metadata(path).map_or(0, |metadata| metadata.permissions().mode() & 0o777);
    let file_mode = mode(path);
    let directory = path.parent().ok_or(CheckError)?;
    let dir_mode = mode(directory);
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
