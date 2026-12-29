//! Harness-owned layouts, deliberately separate from Astrocyte's own directories.

use std::collections::HashSet;
use std::io::ErrorKind;
use std::path::{is_separator, Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};

use astrocyte_readers::read_io;
use cortexkit_paths::{env_absolute_path, with_env, EnvSource, PathsError};

pub(crate) struct ClaudeSessionPaths {
    pub(crate) roots: PathBuf,
    pub(crate) ack: PathBuf,
}

/// Private Claude Code session declarations use the same resolved data home as the store.
pub(crate) fn claude_sessions(data_home: PathBuf) -> Result<ClaudeSessionPaths, String> {
    if !data_home.is_absolute() {
        return Err(format!("the data home resolved to the relative {data_home:?}; refusing to resolve Claude Code session roots"));
    }
    let cortexkit = data_home.join("cortexkit");
    Ok(ClaudeSessionPaths {
        roots: cortexkit.join("thalamus-harness/claude-code/roots.json"),
        ack: cortexkit.join("astrocyte/acks/claude-code.json"),
    })
}

/// Pi declares private session folders beside its roots-file directory.
pub(crate) fn pi_sessions(data_home: PathBuf) -> Result<ClaudeSessionPaths, String> {
    if !data_home.is_absolute() {
        return Err(format!("the data home resolved to the relative {data_home:?}; refusing to resolve Pi session roots"));
    }
    let cortexkit = data_home.join("cortexkit");
    Ok(ClaudeSessionPaths {
        roots: cortexkit.join("thalamus-harness/pi/roots.json"),
        ack: cortexkit.join("astrocyte/acks/pi.json"),
    })
}

/// The roots file declaring the OpenCode sessions thalamus-harness runs in
/// private OpenCode servers. The session folders sit beside it, under
/// Astrocyte's own data home.
pub(crate) fn opencode_sessions_roots(data_home: PathBuf) -> Result<PathBuf, String> {
    if !data_home.is_absolute() {
        return Err(format!("the data home resolved to the relative {data_home:?}; refusing to resolve OpenCode session roots"));
    }
    Ok(data_home.join("cortexkit/thalamus-harness/opencode-sessions/roots.json"))
}

// OpenCode keeps one database: `OPENCODE_DB` when set (a file path, not a
// directory), else `<XDG data home>/opencode/opencode.db`. Its data home comes
// from the xdg-basedir package, which uses XDG_DATA_HOME or
// `<home>/.local/share` on every OS, Windows included, so this deliberately
// does not use the Windows application-data folders. OpenCode itself accepts a
// relative OPENCODE_DB; a meter that guessed what it is relative to would read
// the wrong file, so a relative value is refused. Sources: OpenCode v1.3.0
// packages/opencode/src/global/index.ts:2-9 and storage/db.ts:30-39
// (https://github.com/anomalyco/opencode/tree/v1.3.0); xdg-basedir
// index.js:4-8 (https://github.com/sindresorhus/xdg-basedir/blob/main/index.js#L4-L8).
pub(crate) fn opencode(env: &impl EnvSource) -> Result<PathBuf, PathsError> {
    if let Some(path) = env_absolute_path(env, "OPENCODE_DB")? {
        return Ok(path);
    }
    // Reject relative overrides before the shared XDG resolver can fall back.
    env_absolute_path(env, "XDG_DATA_HOME")?;
    Ok(with_env(env)
        .xdg_data_home()?
        .join("opencode")
        .join("opencode.db"))
}

// Pi writes transcripts to `PI_CODING_AGENT_SESSION_DIR` when set; otherwise to
// `sessions` inside its agent directory, which is `PI_CODING_AGENT_DIR` or
// `<home>/.pi/agent`. The session variable names the transcript directory
// itself, so nothing is appended to it. Without it, `sessionDir` in the settings
// counts first (see `PiSettings`). Sources: config.ts:610-650,680-682 and
// main.ts:745-750 in https://github.com/earendil-works/pi at commit
// 99807607b652a36197568751315ed14405b5c9d4, packages/coding-agent/src.
pub(crate) fn pi(env: &impl EnvSource) -> Result<PathBuf, PathsError> {
    if let Some(path) = env_absolute_path(env, PI_SESSION_VARIABLE)? {
        return Ok(path);
    }
    Ok(pi_agent(env)?.join("sessions"))
}

const PI_SESSION_VARIABLE: &str = "PI_CODING_AGENT_SESSION_DIR";

fn pi_agent(env: &impl EnvSource) -> Result<PathBuf, PathsError> {
    Ok(match env_absolute_path(env, "PI_CODING_AGENT_DIR")? {
        Some(path) => path,
        None => with_env(env).home()?.join(".pi").join("agent"),
    })
}

/// Pi's global settings file, whose `sessionDir` names the folder for new sessions
/// when no variable does. A project's own settings can name another one; those
/// aren't read, since Pi keeps no list of its projects.
pub(crate) struct PiSettings {
    file: PathBuf,
    /// What `~` stands for.
    home: Option<PathBuf>,
    /// Oh My Pi writes Pi's format, so its calls would be recorded a second time as
    /// Pi's.
    omp: Option<OmpFolders>,
    /// The folder of Pi sessions that Third-Party Harnesses declares. The
    /// `pi-thalamus` source refuses sessions that lie in one of Pi's own folders.
    declared: Option<PathBuf>,
}

/// `None` when the environment names the session folder, or no folder at all.
/// `data_home` is the one that holds Third-Party Harnesses' folder of Pi sessions.
pub(crate) fn pi_settings(env: &impl EnvSource, data_home: &Path) -> Option<PiSettings> {
    if !matches!(env_absolute_path(env, PI_SESSION_VARIABLE), Ok(None)) {
        return None;
    }
    Some(PiSettings {
        file: pi_agent(env).ok()?.join("settings.json"),
        home: with_env(env).home().ok(),
        omp: omp_folders(env).ok(),
        declared: data_home
            .is_absolute()
            .then(|| data_home.join("cortexkit/thalamus-harness/pi-sessions")),
    })
}

impl PiSettings {
    /// The folder that `sessionDir` names now, or why it can't be read as Pi's own.
    /// Pi uses its usual folder when the file is missing or isn't valid JSON.
    pub(crate) fn session_dir(&self) -> Result<Option<PathBuf>, String> {
        let Ok(text) = std::fs::read_to_string(&self.file) else {
            return Ok(None);
        };
        session_dir_in(&text, self.home.as_deref())
            .and_then(|named| match named {
                Some(folder) => self.refuse_shared(&folder).map(|()| Some(folder)),
                None => Ok(None),
            })
            .map_err(|reason| format!("sessionDir in {} {reason}", self.file.display()))
    }

    /// Refuse a folder that holds more than Pi's sessions. The home folder also has
    /// parts that a background program may not list, and is too large to walk on
    /// every drain.
    fn refuse_shared(&self, named: &Path) -> Result<(), String> {
        let real = real_path(named);
        let home = self.home.as_deref();
        if let Some(home) = home.filter(|home| real_path(home).starts_with(&real)) {
            return Err(format!(
                "must not be the home folder {} or contain it, got {}",
                home.display(),
                named.display()
            ));
        }
        let omp = self.omp.iter().flat_map(OmpFolders::all);
        let others = omp.map(|folder| ("Oh My Pi", folder)).chain(
            self.declared
                .clone()
                .map(|folder| ("Third-Party Harnesses", folder)),
        );
        for (reader, folder) in others {
            let other = real_path(&folder);
            if real.starts_with(&other) || other.starts_with(&real) {
                return Err(format!(
                    "must be apart from {}, whose sessions belong to {reader}, got {}",
                    folder.display(),
                    named.display()
                ));
            }
        }
        Ok(())
    }
}

/// Pi expands `~` and, on Windows, the drive paths of Unix shells (`normalizePath`
/// in utils/paths.ts). It would take a relative folder from wherever it was
/// started, which nobody can know here. It also takes a `file:` address, which is
/// refused in the same way.
fn session_dir_in(settings: &str, home: Option<&Path>) -> Result<Option<PathBuf>, String> {
    let text = settings.strip_prefix('\u{feff}').unwrap_or(settings);
    let settings: Option<serde_json::Value> = serde_json::from_str(text).ok();
    let Some(named) = settings
        .as_ref()
        .and_then(|settings| settings.get("sessionDir")?.as_str())
        .filter(|named| !named.is_empty())
    else {
        return Ok(None);
    };
    #[cfg(windows)]
    let from_shell = windows_shell_path(named);
    #[cfg(windows)]
    let named = from_shell.as_deref().unwrap_or(named);
    let in_home = named
        .strip_prefix('~')
        .filter(|rest| rest.is_empty() || rest.starts_with(is_separator));
    let folder = match in_home {
        Some(rest) => home
            .ok_or("needs a home folder, and none is known")?
            .join(rest.trim_start_matches(is_separator)),
        None => PathBuf::from(named),
    };
    if folder.is_absolute() {
        Ok(Some(folder))
    } else {
        Err(format!("must be absolute, got {named}"))
    }
}

/// `C:\x` for the `/c/x` of Git Bash, `/mnt/c/x` of WSL and `/cygdrive/c/x` of
/// Cygwin.
#[cfg(any(windows, test))]
fn windows_shell_path(path: &str) -> Option<String> {
    let rest = path.strip_prefix('/').filter(|_| !path.contains('\\'))?;
    let lower = rest.to_ascii_lowercase();
    let mount = ["mnt/", "cygdrive/"]
        .into_iter()
        .find(|mount| lower.starts_with(*mount))
        .map_or(0, str::len);
    let mut rest = rest[mount..].chars();
    let drive = rest.next().filter(char::is_ascii_alphabetic)?;
    let tail = rest.as_str();
    if !tail.is_empty() && !tail.starts_with('/') {
        return None;
    }
    let tail = tail.get(1..).unwrap_or_default().replace('/', "\\");
    Some(format!("{}:\\{tail}", drive.to_ascii_uppercase()))
}

// Claude Code keeps per-project transcripts in `projects` inside its config
// directory, which is `CLAUDE_CONFIG_DIR` or `<home>/.claude`; setting the
// variable moves the transcripts with it. Its implementation is not public, so
// this follows its documentation:
// https://code.claude.com/docs/en/settings#settings-files and
// https://code.claude.com/docs/en/how-claude-code-works#work-with-sessions.
pub(crate) fn claude_code(env: &impl EnvSource) -> Result<PathBuf, PathsError> {
    let config = match env_absolute_path(env, "CLAUDE_CONFIG_DIR")? {
        Some(path) => path,
        None => with_env(env).home()?.join(".claude"),
    };
    Ok(config.join("projects"))
}

/// Find the requested Claude Code sessions in one pass through the project
/// folders. Subagent transcripts aren't the session transcripts named by OpenCode.
pub(crate) fn claude_transcripts<'a>(
    projects: &Path,
    mut requested: HashSet<&'a str>,
    stop: &AtomicBool,
) -> HashSet<&'a str> {
    let mut found = HashSet::new();
    let Ok(dirs) = read_io::read_dir(projects) else {
        return found;
    };
    for dir in dirs.flatten() {
        if stop.load(Ordering::Relaxed) {
            break;
        }
        // The Claude Code reader does not follow directory or file symlinks.
        if !dir.file_type().is_ok_and(|kind| kind.is_dir()) {
            continue;
        }
        let Ok(files) = read_io::read_dir(dir.path()) else {
            continue;
        };
        for file in files.flatten() {
            if stop.load(Ordering::Relaxed) {
                return found;
            }
            let name = file.file_name();
            let Some(session) = name.to_str().and_then(|name| name.strip_suffix(".jsonl")) else {
                continue;
            };
            if requested.contains(session)
                && file.file_type().is_ok_and(|kind| kind.is_file())
                && read_io::open(file.path()).is_ok()
            {
                found.extend(requested.take(session));
                if requested.is_empty() {
                    return found;
                }
            }
        }
    }
    found
}

// Codex's home is `CODEX_HOME` or `<home>/.codex`. It writes live transcripts to
// `sessions` and later moves them to `archived_sessions`, both inside that home,
// so this returns the home and the reader reads both; returning `sessions` alone
// would lose every archived call. Sources: utils/home-dir/src/lib.rs:5-17,52-60
// and rollout/src/lib.rs:86-87 in https://github.com/openai/codex/tree/main/codex-rs.
pub(crate) fn codex(env: &impl EnvSource) -> Result<PathBuf, PathsError> {
    match env_absolute_path(env, "CODEX_HOME")? {
        Some(path) => Ok(path),
        None => Ok(with_env(env).home()?.join(".codex")),
    }
}

// Gemini's override replaces the home, not the .gemini directory:
// https://github.com/google-gemini/gemini-cli/blob/main/packages/core/src/utils/paths.ts#L13-L28
// and config/storage.ts:54-60 in the same package. Appending .gemini is essential
// for finding transcripts when GEMINI_CLI_HOME is set.
pub(crate) fn gemini(env: &impl EnvSource) -> Result<PathBuf, PathsError> {
    let home = match env_absolute_path(env, "GEMINI_CLI_HOME")? {
        Some(path) => path,
        None => with_env(env).home()?,
    };
    Ok(home.join(".gemini").join("tmp"))
}

/// Where Gemini CLI writes instead of its `usual` folder while it runs in the
/// sandbox of macOS, whose profile forbids the usual one. In a container it writes
/// to a folder that goes away with it. Source: config/storage.ts:92-108 in the same
/// package, from v0.61.0 on.
pub(crate) fn gemini_in_sandbox(usual: &Path) -> Option<PathBuf> {
    let home = usual.parent()?.parent()?;
    Some(home.join(".cache").join(".gemini").join("tmp"))
}

// Goose's sessions database is `<data>/sessions/sessions.db`, where `<data>` is
// `GOOSE_PATH_ROOT/data` when set; otherwise `<XDG data home>/goose` on macOS
// and Linux, and `%APPDATA%\Block\goose\data` on Windows. Goose resolves this
// with the etcetera crate's app strategy, which is XDG on every non-Windows OS,
// macOS included. Goose's own comments and docs also mention
// `~/Library/Application Support`; that is etcetera's native strategy, which
// Goose never calls, so reading it as well could count a moved store twice.
// Sources: config/paths.rs:9-32 (etcetera 0.11.0)
// https://github.com/block/goose/blob/main/crates/goose/src/config/paths.rs#L9-L32
// and https://block.github.io/goose/docs/guides/logs/.
pub(crate) fn goose(env: &impl EnvSource) -> Result<PathBuf, PathsError> {
    let data = if let Some(root) = env_absolute_path(env, "GOOSE_PATH_ROOT")? {
        root.join("data")
    } else {
        #[cfg(windows)]
        {
            env_absolute_path(env, "APPDATA")?
                .ok_or(PathsError::Unresolved {
                    directory: "Goose roaming data directory",
                    variables: &["APPDATA"],
                })?
                .join("Block")
                .join("goose")
                .join("data")
        }
        #[cfg(not(windows))]
        {
            // Reject relative overrides before the shared XDG resolver can fall back.
            env_absolute_path(env, "XDG_DATA_HOME")?;
            with_env(env).xdg_data_home()?.join("goose")
        }
    };
    Ok(data.join("sessions").join("sessions.db"))
}

// Oh My Pi writes transcripts to `<home>/.omp/agent/sessions`, or to one of the
// folders of `OmpFolders`. It also reads Pi's `PI_CODING_AGENT_DIR`, but when that
// is set it points at Pi's own transcripts, which the Pi reader already ingests;
// following it here would record every one of those calls twice, so it is left
// out. Source: packages/utils/src/dirs.ts:136-151,425-515,1265-1268 in
// https://github.com/can1357/oh-my-pi at commit
// af39403e89fc21250eee47f11e692aab788a7b06.
pub(crate) fn omp(env: &impl EnvSource) -> Result<PathBuf, PathsError> {
    Ok(with_env(env)
        .home()?
        .join(".omp")
        .join("agent")
        .join("sessions"))
}

/// Where Oh My Pi's sessions can be. `OMP_PROFILE`, or `--profile` for a single
/// start, gives a profile folders of its own beside the usual one of `omp`. On macOS
/// and Linux both kinds move to `$XDG_DATA_HOME/omp` once their folder exists there.
/// Which of them a start used isn't recorded, so all are read.
pub(crate) struct OmpFolders {
    pub(crate) usual: PathBuf,
    profiles: PathBuf,
    data: Option<PathBuf>,
    /// Why `$XDG_DATA_HOME/omp` can't be looked for.
    pub(crate) no_data: Option<String>,
}

/// Oh My Pi takes a relative `XDG_DATA_HOME` from wherever it was started, which
/// nobody can know here. The other folders don't depend on it, so only that one is
/// left out.
pub(crate) fn omp_folders(env: &impl EnvSource) -> Result<OmpFolders, PathsError> {
    let (data, no_data) = if cfg!(any(target_os = "macos", target_os = "linux")) {
        match env_absolute_path(env, "XDG_DATA_HOME") {
            Ok(data) => (data, None),
            Err(error) => (None, Some(error.to_string())),
        }
    } else {
        (None, None)
    };
    Ok(OmpFolders {
        usual: omp(env)?,
        profiles: with_env(env).home()?.join(".omp").join("profiles"),
        data: data.map(|data| data.join("omp")),
        no_data,
    })
}

impl OmpFolders {
    /// Every folder that Oh My Pi's source reads now. One that couldn't be listed
    /// stands for the session folders in it.
    fn all(&self) -> Vec<PathBuf> {
        let others = self.sessions();
        let unlisted = others.unlisted.into_iter().map(|unlisted| unlisted.folder);
        std::iter::once(self.usual.clone())
            .chain(others.folders)
            .chain(unlisted)
            .collect()
    }

    /// The session folders besides the usual one that are possible now. They need
    /// not exist.
    pub(crate) fn sessions(&self) -> OtherFolders {
        let mut others = OtherFolders::default();
        others.add_profiles(&self.profiles, &Path::new("agent").join("sessions"));
        if let Some(data) = &self.data {
            // Oh My Pi leaves out `agent` here.
            others.folders.push(data.join("sessions"));
            others.add_profiles(&data.join("profiles"), Path::new("sessions"));
        }
        others
    }
}

/// Session folders that are read together with a harness's usual one.
#[derive(Debug, Default)]
pub(crate) struct OtherFolders {
    /// They need not exist.
    pub(crate) folders: Vec<PathBuf>,
    /// Folders that can hold more of them and couldn't be listed.
    pub(crate) unlisted: Vec<Unlisted>,
}

impl OtherFolders {
    fn add_profiles(&mut self, profiles: &Path, sessions: &Path) {
        match entries(profiles) {
            Ok(profiles) => self
                .folders
                .extend(profiles.into_iter().map(|profile| profile.join(sessions))),
            Err(error) => self.unlisted.push(Unlisted::new(profiles, &error)),
        }
    }
}

/// A folder whose files aren't known now, because it couldn't be listed.
#[derive(Debug)]
pub(crate) struct Unlisted {
    pub(crate) folder: PathBuf,
    pub(crate) reason: String,
}

impl Unlisted {
    pub(crate) fn new(folder: &Path, error: &std::io::Error) -> Self {
        Self {
            folder: folder.to_path_buf(),
            reason: format!("list session folder {}: {error}", folder.display()),
        }
    }
}

/// Everything in `folder`, sorted, or nothing when there is no such folder.
fn entries(folder: &Path) -> std::io::Result<Vec<PathBuf>> {
    let listing = match read_io::read_dir(folder) {
        Ok(listing) => listing,
        Err(error) if is_missing(&error) => return Ok(Vec::new()),
        Err(error) => return Err(error),
    };
    let mut entries = listing
        .map(|entry| entry.map(|entry| entry.path()))
        .collect::<std::io::Result<Vec<_>>>()?;
    entries.sort();
    Ok(entries)
}

/// Below a file Unix says "not a directory", and Windows says "not found".
fn is_missing(error: &std::io::Error) -> bool {
    matches!(error.kind(), ErrorKind::NotFound | ErrorKind::NotADirectory)
}

/// `path` with its links resolved, or as much of it as exists.
pub(crate) fn real_path(path: &Path) -> PathBuf {
    if let Ok(real) = std::fs::canonicalize(path) {
        return real;
    }
    match (path.parent(), path.file_name()) {
        (Some(parent), Some(name)) => real_path(parent).join(name),
        _ => path.to_path_buf(),
    }
}

/// The folders to read a harness's sessions from. Some can lie in others or be the
/// same one under another name; the listing reads each folder once.
#[derive(Debug, Default)]
pub(crate) struct SessionFolders {
    /// `None` when it doesn't exist but another one does.
    pub(crate) usual: Option<PathBuf>,
    pub(crate) others: Vec<PathBuf>,
    pub(crate) unlisted: Vec<Unlisted>,
}

impl SessionFolders {
    /// A folder that stands for them all.
    pub(crate) fn first(&self) -> Option<&Path> {
        let unlisted = self.unlisted.iter().map(|unlisted| &unlisted.folder);
        self.usual
            .iter()
            .chain(&self.others)
            .chain(unlisted)
            .next()
            .map(PathBuf::as_path)
    }
}

/// The usual folder and the `others` as far as they exist. When there is none at
/// all, the usual one is returned for the caller to report.
pub(crate) fn session_folders(usual: &Path, others: OtherFolders) -> SessionFolders {
    let OtherFolders {
        mut folders,
        unlisted,
    } = others;
    // A folder that can't be inspected is kept, so that listing it fails visibly.
    let exists = |folder: &Path| !read_io::metadata(folder).is_err_and(|error| is_missing(&error));
    folders.retain(|folder| exists(folder));
    let alone = folders.is_empty() && unlisted.is_empty();
    SessionFolders {
        usual: (alone || exists(usual)).then(|| usual.to_path_buf()),
        others: folders,
        unlisted,
    }
}

// Kimi: https://github.com/MoonshotAI/kimi-cli/blob/main/src/kimi_cli/share.py#L7-L14
// and metadata.py:34-38. KIMI_SHARE_DIR is the share root, not the sessions root.
pub(crate) fn kimi(env: &impl EnvSource) -> Result<PathBuf, PathsError> {
    let share = match env_absolute_path(env, "KIMI_SHARE_DIR")? {
        Some(path) => path,
        None => with_env(env).home()?.join(".kimi"),
    };
    Ok(share.join("sessions"))
}

// Kimi Code, the successor of Kimi CLI, keeps its sessions in `sessions` inside its
// home, which is `KIMI_CODE_HOME` or `<home>/.kimi-code` on every OS. Source:
// https://github.com/MoonshotAI/kimi-code at commit b097f5b.
pub(crate) fn kimi_code(env: &impl EnvSource) -> Result<PathBuf, PathsError> {
    let home = match env_absolute_path(env, "KIMI_CODE_HOME")? {
        Some(path) => path,
        None => with_env(env).home()?.join(".kimi-code"),
    };
    Ok(home.join("sessions"))
}

#[cfg(test)]
#[derive(Default)]
pub(crate) struct TestEnv(std::collections::BTreeMap<&'static str, std::ffi::OsString>);

#[cfg(test)]
impl TestEnv {
    pub(crate) fn set(mut self, key: &'static str, value: impl Into<std::ffi::OsString>) -> Self {
        self.0.insert(key, value.into());
        self
    }
}

#[cfg(test)]
impl EnvSource for TestEnv {
    fn var_os(&self, key: &str) -> Option<std::ffi::OsString> {
        self.0.get(key).cloned()
    }

    fn path_exists(&self, _path: &std::path::Path) -> bool {
        panic!("harness path resolution must not inspect the filesystem")
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn absolute_root() -> PathBuf {
        if cfg!(windows) {
            PathBuf::from(r"C:\Users\reader")
        } else {
            PathBuf::from("/home/reader")
        }
    }

    fn join(root: &Path, components: &[&str]) -> PathBuf {
        components
            .iter()
            .fold(root.to_path_buf(), |path, part| path.join(part))
    }

    macro_rules! default_tests {
        ($name:ident, $resolver:ident, [$($tail:literal),*]) => {
            #[test]
            fn $name() {
                let home = absolute_root();
                let env = TestEnv::default().set("HOME", home.as_os_str());
                assert_eq!($resolver(&env).unwrap(), join(&home, &[$($tail),*]));
            }
        };
    }

    macro_rules! windows_default_tests {
        ($name:ident, $resolver:ident, [$($tail:literal),*]) => {
            #[cfg(windows)]
            #[test]
            fn $name() {
                let home = absolute_root();
                let env = TestEnv::default().set("USERPROFILE", home.as_os_str());
                assert_eq!($resolver(&env).unwrap(), join(&home, &[$($tail),*]));
            }
        };
    }

    default_tests!(
        opencode_home_default,
        opencode,
        [".local", "share", "opencode", "opencode.db"]
    );
    default_tests!(pi_home_default, pi, [".pi", "agent", "sessions"]);
    default_tests!(
        claude_code_home_default,
        claude_code,
        [".claude", "projects"]
    );
    default_tests!(codex_home_default, codex, [".codex"]);
    default_tests!(gemini_home_default, gemini, [".gemini", "tmp"]);
    default_tests!(omp_home_default, omp, [".omp", "agent", "sessions"]);
    default_tests!(kimi_home_default, kimi, [".kimi", "sessions"]);
    default_tests!(
        kimi_code_home_default,
        kimi_code,
        [".kimi-code", "sessions"]
    );
    #[cfg(not(windows))]
    default_tests!(
        goose_home_default,
        goose,
        [".local", "share", "goose", "sessions", "sessions.db"]
    );

    windows_default_tests!(
        opencode_windows_default,
        opencode,
        [".local", "share", "opencode", "opencode.db"]
    );
    windows_default_tests!(pi_windows_default, pi, [".pi", "agent", "sessions"]);
    windows_default_tests!(
        claude_code_windows_default,
        claude_code,
        [".claude", "projects"]
    );
    windows_default_tests!(codex_windows_default, codex, [".codex"]);
    windows_default_tests!(gemini_windows_default, gemini, [".gemini", "tmp"]);
    windows_default_tests!(omp_windows_default, omp, [".omp", "agent", "sessions"]);
    windows_default_tests!(kimi_windows_default, kimi, [".kimi", "sessions"]);
    windows_default_tests!(
        kimi_code_windows_default,
        kimi_code,
        [".kimi-code", "sessions"]
    );

    #[cfg(windows)]
    #[test]
    fn goose_windows_default() {
        let home = absolute_root();
        let appdata = home.join("AppData").join("Roaming");
        let env = TestEnv::default()
            .set("USERPROFILE", home.as_os_str())
            .set("APPDATA", appdata.as_os_str());
        assert_eq!(
            goose(&env).unwrap(),
            join(
                &appdata,
                &["Block", "goose", "data", "sessions", "sessions.db"]
            )
        );
        for invalid in [None, Some("relative")] {
            let env = match invalid {
                None => TestEnv::default(),
                Some(value) => TestEnv::default().set("APPDATA", value),
            };
            assert!(goose(&env).unwrap_err().to_string().contains("APPDATA"));
        }
    }

    macro_rules! override_tests {
        ($name:ident, $resolver:ident, $var:literal, [$($tail:literal),*]) => {
            #[test]
            fn $name() {
                let root = absolute_root().join("relocated");
                let configured = TestEnv::default().set($var, root.as_os_str());
                assert_eq!($resolver(&configured).unwrap(), join(&root, &[$($tail),*]));
                let relative = TestEnv::default()
                    .set("HOME", absolute_root().as_os_str())
                    .set("USERPROFILE", absolute_root().as_os_str())
                    .set($var, "relative-store");
                let error = $resolver(&relative).unwrap_err().to_string();
                assert!(error.contains($var) && error.contains("must be absolute"), "{error}");
            }
        };
    }

    override_tests!(opencode_override_is_absolute, opencode, "OPENCODE_DB", []);
    override_tests!(
        pi_session_override_is_absolute,
        pi,
        "PI_CODING_AGENT_SESSION_DIR",
        []
    );
    override_tests!(
        pi_agent_override_is_absolute,
        pi,
        "PI_CODING_AGENT_DIR",
        ["sessions"]
    );
    override_tests!(
        claude_code_override_is_absolute,
        claude_code,
        "CLAUDE_CONFIG_DIR",
        ["projects"]
    );
    override_tests!(codex_override_is_absolute, codex, "CODEX_HOME", []);
    override_tests!(
        gemini_override_is_absolute,
        gemini,
        "GEMINI_CLI_HOME",
        [".gemini", "tmp"]
    );
    override_tests!(
        goose_override_is_absolute,
        goose,
        "GOOSE_PATH_ROOT",
        ["data", "sessions", "sessions.db"]
    );
    override_tests!(
        kimi_override_is_absolute,
        kimi,
        "KIMI_SHARE_DIR",
        ["sessions"]
    );
    override_tests!(
        kimi_code_override_is_absolute,
        kimi_code,
        "KIMI_CODE_HOME",
        ["sessions"]
    );

    #[test]
    fn pi_sessions_override_wins_over_agent_override() {
        let root = absolute_root().join("sessions-root");
        let env = TestEnv::default()
            .set("PI_CODING_AGENT_SESSION_DIR", root.as_os_str())
            .set("PI_CODING_AGENT_DIR", "relative-agent");
        assert_eq!(pi(&env).unwrap(), root);
    }

    #[test]
    fn pi_session_dir_is_read_as_pi_reads_it() {
        let home = absolute_root();
        let absolute = home.join("moved");
        let named =
            |value: &serde_json::Value| serde_json::json!({ "sessionDir": value }).to_string();
        let read = |settings: &str| session_dir_in(settings, Some(&home));
        for (value, expected) in [
            (serde_json::json!(absolute), Some(absolute.clone())),
            (
                serde_json::json!("~/pi/sessions"),
                Some(home.join("pi/sessions")),
            ),
            (serde_json::json!("~"), Some(home.clone())),
            (serde_json::json!(""), None),
            (serde_json::json!(null), None),
        ] {
            assert_eq!(read(&named(&value)), Ok(expected), "{value}");
        }
        let marked = format!("\u{feff}{}", named(&serde_json::json!(absolute)));
        assert_eq!(read(&marked), Ok(Some(absolute)));
        for settings in ["", "{}", "[]", "{not json"] {
            assert_eq!(read(settings), Ok(None), "{settings}");
        }
        for relative in ["sessions", "./sessions", "~other/sessions", "file:///moved"] {
            let error = read(&named(&serde_json::json!(relative))).unwrap_err();
            assert_eq!(error, format!("must be absolute, got {relative}"));
        }
        assert!(session_dir_in(&named(&serde_json::json!("~/pi")), None).is_err());
    }

    #[test]
    fn pi_settings_count_only_without_a_session_variable() {
        let home = absolute_root();
        let env = || TestEnv::default().set("HOME", home.as_os_str());
        let pi_settings = |env: &TestEnv| super::pi_settings(env, &home);
        assert_eq!(
            pi_settings(&env()).unwrap().file,
            join(&home, &[".pi", "agent", "settings.json"])
        );
        let agent = home.join("other-agent");
        let moved = env().set("PI_CODING_AGENT_DIR", agent.as_os_str());
        assert_eq!(
            pi_settings(&moved).unwrap().file,
            agent.join("settings.json")
        );
        for value in [home.join("sessions"), PathBuf::from("relative")] {
            let env = env().set(PI_SESSION_VARIABLE, value.as_os_str());
            assert!(pi_settings(&env).is_none());
        }
    }

    /// A folder that holds more than Pi's sessions is refused, by its real path.
    #[test]
    fn pi_session_dir_holds_only_pi_s_sessions() {
        let temp = tempfile::TempDir::new().unwrap();
        let home = temp.path().join("home");
        let env = TestEnv::default()
            .set("HOME", home.as_os_str())
            .set("USERPROFILE", home.as_os_str())
            .set("XDG_DATA_HOME", home.join("xdg").as_os_str());
        for folder in [
            ".pi/agent",
            ".omp/agent/sessions",
            ".omp/profiles/work/agent/sessions",
            "xdg/omp/sessions",
            "data/cortexkit/thalamus-harness/pi-sessions/one",
        ] {
            std::fs::create_dir_all(home.join(folder)).unwrap();
        }
        let settings = pi_settings(&env, &home.join("data")).unwrap();
        let named = |folder: &str| {
            let text = serde_json::json!({ "sessionDir": folder }).to_string();
            std::fs::write(home.join(".pi/agent/settings.json"), text).unwrap();
            settings.session_dir()
        };
        let above = temp.path().to_str().unwrap();
        for folder in ["~", "~/", above] {
            let error = named(folder).unwrap_err();
            assert!(error.contains("must not be the home folder"), "{error}");
        }
        let mut refused = vec![
            ("~/.omp", "Oh My Pi"),
            ("~/.omp/agent/sessions", "Oh My Pi"),
            ("~/.omp/agent/sessions/new", "Oh My Pi"),
            ("~/.omp/profiles/work/agent/sessions", "Oh My Pi"),
            ("~/data", "Third-Party Harnesses"),
            (
                "~/data/cortexkit/thalamus-harness/pi-sessions/one",
                "Third-Party Harnesses",
            ),
        ];
        if cfg!(any(target_os = "macos", target_os = "linux")) {
            refused.push(("~/xdg/omp/sessions", "Oh My Pi"));
        }
        #[cfg(unix)]
        {
            std::os::unix::fs::symlink(home.join(".omp/agent"), home.join("link")).unwrap();
            refused.push(("~/link/sessions", "Oh My Pi"));
        }
        for (folder, reader) in refused {
            let error = named(folder).unwrap_err();
            assert!(
                error.contains("must be apart from") && error.contains(reader),
                "{folder}: {error}"
            );
        }
        for folder in ["moved", ".pi", ".omp-old", ".omp/agent/sessions-of-pi"] {
            let named = named(&format!("~/{folder}"));
            assert_eq!(named, Ok(Some(home.join(folder))));
        }
    }

    #[test]
    fn drive_paths_of_unix_shells_become_windows_paths() {
        for (shell, windows) in [
            ("/c/Users/me/pi", Some(r"C:\Users\me\pi")),
            ("/mnt/d/pi", Some(r"D:\pi")),
            ("/cygdrive/e", Some(r"E:\")),
            ("/home/me", None),
            ("/mnt/data/pi", None),
            ("//server/share", None),
            (r"/c\pi", None),
            ("C:/pi", None),
        ] {
            assert_eq!(windows_shell_path(shell).as_deref(), windows, "{shell}");
        }
    }

    #[test]
    fn session_folders_leave_out_missing_ones() {
        let temp = tempfile::TempDir::new().unwrap();
        let at = |name: &str| temp.path().join(name);
        let (usual, other) = (at("sessions"), at("other"));
        std::fs::create_dir(&usual).unwrap();
        std::fs::create_dir(&other).unwrap();
        std::fs::write(at("file"), "").unwrap();
        let missing = [at("missing"), at("file/agent/sessions")];
        let folders = |usual: &Path, others: &[&PathBuf]| {
            let folders = others.iter().copied().chain(&missing).cloned().collect();
            let found = session_folders(
                usual,
                OtherFolders {
                    folders,
                    unlisted: Vec::new(),
                },
            );
            (found.usual, found.others)
        };
        assert_eq!(folders(&usual, &[]), (Some(usual.clone()), Vec::new()));
        assert_eq!(
            folders(&usual, &[&other]),
            (Some(usual.clone()), vec![other.clone()])
        );
        assert_eq!(folders(&missing[0], &[&other]), (None, vec![other.clone()]));
        assert_eq!(
            folders(&missing[0], &[]),
            (Some(missing[0].clone()), Vec::new())
        );
    }

    #[test]
    fn omp_ignores_pi_overrides_including_relative_values() {
        let home = absolute_root();
        for value in [home.join("pi-relocated"), PathBuf::from("relative-pi")] {
            let env = TestEnv::default()
                .set("HOME", home.as_os_str())
                .set("USERPROFILE", home.as_os_str())
                .set("PI_CODING_AGENT_DIR", value.as_os_str())
                .set("PI_CODING_AGENT_SESSION_DIR", value.as_os_str());
            assert_eq!(
                omp(&env).unwrap(),
                join(&home, &[".omp", "agent", "sessions"])
            );
        }
    }

    #[test]
    fn opencode_honors_xdg_even_when_windows_appdata_is_present() {
        let root = absolute_root();
        let xdg = root.join("xdg");
        let env = TestEnv::default()
            .set("HOME", root.as_os_str())
            .set("USERPROFILE", root.as_os_str())
            .set("XDG_DATA_HOME", xdg.as_os_str())
            .set("LOCALAPPDATA", root.join("local"))
            .set("APPDATA", root.join("roaming"));
        assert_eq!(
            opencode(&env).unwrap(),
            xdg.join("opencode").join("opencode.db")
        );
        assert_eq!(
            opencode(&env.set("OPENCODE_DB", root.join("custom.db"))).unwrap(),
            root.join("custom.db")
        );
    }

    #[test]
    fn opencode_relative_xdg_refuses_instead_of_falling_back() {
        let env = TestEnv::default()
            .set("HOME", absolute_root().as_os_str())
            .set("USERPROFILE", absolute_root().as_os_str())
            .set("XDG_DATA_HOME", "relative-data");
        assert!(opencode(&env)
            .unwrap_err()
            .to_string()
            .contains("XDG_DATA_HOME"));
    }

    #[cfg(not(windows))]
    #[test]
    fn goose_relative_xdg_refuses_instead_of_falling_back() {
        let env = TestEnv::default()
            .set("HOME", absolute_root().as_os_str())
            .set("XDG_DATA_HOME", "relative-data");
        assert!(goose(&env)
            .unwrap_err()
            .to_string()
            .contains("XDG_DATA_HOME"));
    }

    #[cfg(not(windows))]
    #[test]
    fn goose_xdg_is_overridden_by_path_root() {
        let root = absolute_root();
        let xdg = root.join("xdg");
        let env = TestEnv::default().set("XDG_DATA_HOME", xdg.as_os_str());
        assert_eq!(
            goose(&env).unwrap(),
            join(&xdg, &["goose", "sessions", "sessions.db"])
        );
        assert_eq!(
            goose(&env.set("GOOSE_PATH_ROOT", root.as_os_str())).unwrap(),
            join(&root, &["data", "sessions", "sessions.db"])
        );
    }

    #[test]
    fn empty_overrides_fall_back_and_missing_homes_refuse() {
        type Resolver = fn(&TestEnv) -> Result<PathBuf, PathsError>;
        let resolvers: [(Resolver, &[&'static str]); 9] = [
            (opencode, &["OPENCODE_DB"]),
            (pi, &["PI_CODING_AGENT_SESSION_DIR", "PI_CODING_AGENT_DIR"]),
            (claude_code, &["CLAUDE_CONFIG_DIR"]),
            (codex, &["CODEX_HOME"]),
            (gemini, &["GEMINI_CLI_HOME"]),
            (goose, &["GOOSE_PATH_ROOT"]),
            (omp, &[]),
            (kimi, &["KIMI_SHARE_DIR"]),
            (kimi_code, &["KIMI_CODE_HOME"]),
        ];
        let root = absolute_root();
        for (resolve, variables) in resolvers {
            let env = TestEnv::default()
                .set("HOME", root.as_os_str())
                .set("USERPROFILE", root.as_os_str())
                .set("APPDATA", root.join("AppData").join("Roaming"));
            let expected = resolve(&env).unwrap();
            let empty = variables
                .iter()
                .fold(env, |env, variable| env.set(variable, ""));
            assert_eq!(resolve(&empty).unwrap(), expected);
            let error = resolve(&TestEnv::default()).unwrap_err().to_string();
            assert!(
                error.contains(if cfg!(windows) && variables == ["GOOSE_PATH_ROOT"] {
                    "APPDATA"
                } else {
                    "HOME"
                }),
                "{error}"
            );
        }
    }
}
