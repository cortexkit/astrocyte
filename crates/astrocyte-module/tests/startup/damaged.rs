use std::fs;
use std::io::{Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::process::{Command, ExitStatus, Stdio};
use std::time::Duration;

use astrocyte_core::store::{migrate_store, storage_descriptor_at_store, MIGRATIONS};
use cortexkit_store::{acquire_store_lease, open_sqlite, StorageDescriptor};
use rusqlite::{Connection, OpenFlags};
use serde_json::{json, Value};
use subc_client_rs::config::{
    ConfigGetReply, ConfigReviewRequest, ConfigStatus, ConfigView, CONFIG_GATE_CAPABILITY,
};
use subc_os::registration_channel::DAEMON_PID_ENV;
use subc_protocol::{Flags, Frame, FrameType, ModuleHelloAckBody, ModuleHelloBody, Priority};
use subc_transport::auth::authenticate_server;
use subc_transport::connection_file::{self, ConnectionInfo, Endpoint, KEY_LEN, SCHEMA_VERSION};
use subc_transport::{read_frame, write_frame};
use tokio::io::{AsyncRead, AsyncWrite, AsyncWriteExt};
use tokio::net::TcpListener;

use super::supervised_peers::{spawn_registered, ChildGuard};

const BUDGET: Duration = Duration::from_secs(20);
const NON_DATABASE: &[u8] = b"This is not a SQLite database. Keep this file as it was.";
const MESSAGE: &str = "The spending records can't be opened, because their database is damaged. New spending isn't recorded, and spending limits can't be checked.";

struct Setup {
    home: tempfile::TempDir,
    store: PathBuf,
    connection: ConnectionInfo,
    listener: TcpListener,
}

impl Setup {
    async fn new() -> Self {
        let home = tempfile::tempdir().unwrap();
        let data = home.path().join("data");
        let store = PathBuf::from(cortexkit_store_types::sqlite_store_path(
            data.to_str().unwrap(),
            "astrocyte",
        ));
        fs::create_dir_all(store.parent().unwrap()).unwrap();
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let connection = ConnectionInfo {
            schema: SCHEMA_VERSION,
            wire_version: None,
            endpoints: vec![Endpoint {
                host: "127.0.0.1".into(),
                port: listener.local_addr().unwrap().port(),
            }],
            key: vec![7; KEY_LEN],
            daemon_id: [9; 16],
            pid: std::process::id(),
            daemon_ver: "0.41.0".into(),
        };
        connection_file::write_atomic(home.path().join("connection.json"), &connection).unwrap();
        Self {
            home,
            store,
            connection,
            listener,
        }
    }

    fn command(&self) -> Command {
        let home = self.home.path();
        let data = home.join("data");
        let mut command = Command::new(super::ckdev_binary());
        command
            .arg("--subc")
            .arg(home.join("connection.json"))
            .current_dir(home)
            .env_clear()
            .env("HOME", home)
            .env("XDG_DATA_HOME", &data)
            .env("XDG_CONFIG_HOME", home.join("config"))
            .env("LOCALAPPDATA", &data)
            .env("APPDATA", &data)
            .env("USERPROFILE", home)
            .env("SUBC_MODULE_ID", "astrocyte")
            .env("SUBC_LAUNCH_NONCE", "damaged-startup-test-nonce")
            .env(DAEMON_PID_ENV, std::process::id().to_string())
            .stdout(Stdio::null())
            .stderr(fs::File::create(home.join("child.stderr")).unwrap());
        #[cfg(windows)]
        for name in ["SystemRoot", "SystemDrive", "TEMP", "TMP"] {
            command.envs(std::env::var_os(name).map(|value| (name, value)));
        }
        command
    }

    async fn hello(
        &self,
        stream: &mut (impl AsyncRead + AsyncWrite + Unpin),
    ) -> (u64, ModuleHelloBody) {
        authenticate_server(
            stream,
            &self.connection.key,
            &self.connection.daemon_id,
            &self.connection.daemon_ver,
            BUDGET,
        )
        .await
        .unwrap_or_else(|error| {
            panic!(
                "module didn't authenticate: {error}; {}",
                self.diagnostics()
            )
        });
        let frame = read_frame(stream).await.unwrap().expect("module HELLO");
        assert_eq!(frame.header.ty, FrameType::Hello);
        (
            frame.header.corr,
            serde_json::from_slice(&frame.body).unwrap(),
        )
    }

    fn descriptor(&self) -> StorageDescriptor {
        storage_descriptor_at_store(self.store.to_str().unwrap())
    }

    fn diagnostics(&self) -> String {
        let stderr = fs::read_to_string(self.home.path().join("child.stderr")).unwrap_or_default();
        let log: String = fs::read_dir(self.store.with_file_name("logs"))
            .into_iter()
            .flatten()
            .flatten()
            .filter_map(|file| fs::read_to_string(file.path()).ok())
            .collect::<Vec<_>>()
            .join("\n");
        format!("stderr: {stderr}\nlog:\n{log}")
    }

    fn ledger_files(&self) -> [Option<Vec<u8>>; 3] {
        ["store.db", "store.db-wal", "store.db-shm"].map(|name| {
            match fs::read(self.store.with_file_name(name)) {
                Ok(bytes) => Some(bytes),
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => None,
                Err(error) => panic!("read {name}: {error}"),
            }
        })
    }

    async fn wait(&self, child: &mut ChildGuard) -> ExitStatus {
        tokio::time::timeout(BUDGET, async {
            loop {
                if let Some(status) = child.0.try_wait().unwrap() {
                    return status;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap_or_else(|_| panic!("module did not stop; {}", self.diagnostics()))
    }

    async fn expect_exit(&self, error: &str) {
        let mut child = ChildGuard(self.command().spawn().unwrap());
        let status = tokio::select! {
            status = self.wait(&mut child) => status,
            result = self.listener.accept() => panic!("module tried to register: {result:?}; {}", self.diagnostics()),
        };
        assert_eq!(status.code(), Some(1), "{}", self.diagnostics());
        let log = self.diagnostics();
        assert!(
            log.lines()
                .any(|line| line.contains("module stopped") && line.contains(error)),
            "{log}"
        );
        assert!(!log.contains("store damaged"), "{log}");
    }
}

#[tokio::test]
async fn damaged_startup_not_a_database_registers_as_usual() {
    let healthy = Setup::new().await;
    let (mut child, mut stream) = spawn_registered(&mut healthy.command()).await;
    let (corr, hello) = tokio::time::timeout(BUDGET, healthy.hello(&mut stream))
        .await
        .unwrap();
    assert_eq!(hello.manifest.ready, None);
    let expected = serde_json::to_value(hello.manifest).unwrap();
    assert!(expected["capabilities"]["provides"]
        .as_array()
        .unwrap()
        .contains(&json!("budget-limits-known/v1")));
    ack(&mut stream, corr, false).await;
    send(&mut stream, FrameType::Goodbye, 0, vec![]).await;
    assert_eq!(healthy.wait(&mut child).await.code(), Some(0));

    let setup = Setup::new().await;
    fs::write(&setup.store, NON_DATABASE).unwrap();
    let files = setup.ledger_files();
    let (mut child, mut stream) = spawn_registered(&mut setup.command()).await;
    tokio::time::timeout(BUDGET, async {
        let (corr, hello) = setup.hello(&mut stream).await;
        assert_eq!(serde_json::to_value(hello.manifest).unwrap(), expected);
        ack(&mut stream, corr, true).await;
        refuse_settings_delivery(&mut stream).await;
        let health = assert_health(&mut stream, "open store", "file is not a database").await;
        let sample = include_str!("../../test-vectors/store-damaged-v1.1/health.json");
        assert_eq!(health, serde_json::from_str::<Value>(sample).unwrap());
        assert_request_refusal(&mut stream, setup.store.parent().unwrap()).await;
        assert_settings_review_refusal(&mut stream).await;
        assert_health(&mut stream, "open store", "file is not a database").await;
        assert!(child.0.try_wait().unwrap().is_none());
        assert_eq!(setup.ledger_files(), files);
        assert_unleased(&setup);
        send(&mut stream, FrameType::Goodbye, 0, vec![]).await;
    })
    .await
    .unwrap();
    assert_eq!(setup.wait(&mut child).await.code(), Some(0));
    assert_eq!(setup.ledger_files(), files);
    let log = setup.diagnostics();
    let damage: Vec<_> = log
        .lines()
        .filter(|line| line.contains("store damaged"))
        .collect();
    assert_eq!(damage.len(), 1, "{log}");
    assert!(damage[0].contains("store.db"), "{log}");
}

async fn send(stream: &mut (impl AsyncWrite + Unpin), ty: FrameType, corr: u64, body: Vec<u8>) {
    write_frame(
        stream,
        &Frame::build(
            ty,
            Flags::new(false, Priority::Passive, false),
            0,
            0,
            corr,
            body,
        )
        .unwrap(),
    )
    .await
    .unwrap();
    stream.flush().await.unwrap();
}

async fn ack(stream: &mut (impl AsyncWrite + Unpin), corr: u64, config_gate: bool) {
    let ack = ModuleHelloAckBody {
        negotiated_ver: subc_protocol::PROTOCOL_VERSION,
        subc_ops: vec![],
        subc_capabilities: if config_gate {
            vec![CONFIG_GATE_CAPABILITY.into()]
        } else {
            vec![]
        },
        storage: None,
        machine_id: None,
        resume_token: None,
    };
    send(
        stream,
        FrameType::HelloAck,
        corr,
        serde_json::to_vec(&ack).unwrap(),
    )
    .await;
}

async fn exchange(
    stream: &mut (impl AsyncRead + AsyncWrite + Unpin),
    body: Value,
    ty: FrameType,
) -> Value {
    let corr = 100;
    send(
        stream,
        FrameType::Request,
        corr,
        serde_json::to_vec(&body).unwrap(),
    )
    .await;
    let reply = read_frame(stream).await.unwrap().expect("module reply");
    assert_eq!(
        (reply.header.ty, reply.header.corr),
        (ty, corr),
        "{}",
        String::from_utf8_lossy(&reply.body)
    );
    serde_json::from_slice(&reply.body).unwrap()
}

async fn assert_health(
    stream: &mut (impl AsyncRead + AsyncWrite + Unpin),
    step: &str,
    sqlite: &str,
) -> Value {
    let health = exchange(stream, json!({"op":"health.check"}), FrameType::Response).await;
    assert_eq!(health["status"], "failing", "{health}");
    assert_eq!(
        health["summary"],
        format!("{MESSAGE} Run `ck doctor`."),
        "{health}"
    );
    let detail = health["detail"].as_str().unwrap();
    assert!(detail.contains(step) && detail.contains(sqlite), "{detail}");
    assert!(health.get("causes").is_none(), "{health}");
    health
}

async fn assert_request_refusal(stream: &mut (impl AsyncRead + AsyncWrite + Unpin), folder: &Path) {
    let bind = subc_protocol::session::ModuleControlRequest::RouteBind {
        route_channel: 8,
        epoch: 1,
        target: subc_protocol::RouteTarget::ToolProvider {
            module_id: "astrocyte".into(),
        },
        identity: subc_protocol::BindIdentity::new("test", "test"),
        principal: None,
        consumer_capabilities: None,
        role_versions: None,
        admission_facts: None,
        scope: None,
        call_mode: None,
    };
    exchange(
        stream,
        serde_json::to_value(bind).unwrap(),
        FrameType::Response,
    )
    .await;
    let refused = call(stream, "budget.verdict", FrameType::Error).await;
    assert_eq!(refused["message"], MESSAGE);
    let sample = include_str!("../../test-vectors/store-damaged-v1.1/request-refused.json");
    assert_eq!(refused, serde_json::from_str::<Value>(sample).unwrap());
    let here = call(stream, "restore.here", FrameType::Response).await;
    let sample = include_str!("../../test-vectors/store-damaged-v1.1/restore-here.json");
    let mut expected = serde_json::from_str::<Value>(sample).unwrap();
    // The store's path is joined with `/`; on Windows a person reads `\\` only.
    expected["result"]["causes"][0]["values"]["folder"] =
        json!(std::path::absolute(folder).unwrap());
    assert_eq!(here, expected);
}

/// Ask on the route that `assert_request_refusal` opened.
async fn call(
    stream: &mut (impl AsyncRead + AsyncWrite + Unpin),
    method: &str,
    ty: FrameType,
) -> Value {
    let request = Frame::build(
        FrameType::Request,
        Flags::new(false, Priority::Passive, false),
        8,
        1,
        101,
        serde_json::to_vec(&json!({"method":method,"params":{}})).unwrap(),
    );
    write_frame(stream, &request.unwrap()).await.unwrap();
    stream.flush().await.unwrap();
    let reply = read_frame(stream).await.unwrap().expect("route reply");
    let body = String::from_utf8_lossy(&reply.body);
    assert_eq!((reply.header.ty, reply.header.channel), (ty, 8), "{body}");
    serde_json::from_slice(&reply.body).unwrap()
}

async fn assert_settings_review_refusal(stream: &mut (impl AsyncRead + AsyncWrite + Unpin)) {
    let review = ConfigReviewRequest::new(0, vec![], None);
    let reply = exchange(
        stream,
        serde_json::to_value(review).unwrap(),
        FrameType::Response,
    )
    .await;
    assert_eq!(reply["refusals"][0]["code"], "store_damaged", "{reply}");
    assert_eq!(reply["refusals"][0]["reasons"], json!([MESSAGE]));
}

async fn refuse_settings_delivery(stream: &mut (impl AsyncRead + AsyncWrite + Unpin)) {
    async fn request(stream: &mut (impl AsyncRead + Unpin), op: &str) -> (u64, Value) {
        let frame = read_frame(stream)
            .await
            .unwrap()
            .expect("module config call");
        assert_eq!(frame.header.ty, FrameType::Request);
        let body: Value = serde_json::from_slice(&frame.body).unwrap();
        assert_eq!(body["op"], op, "{body}");
        (frame.header.corr, body)
    }
    let (corr, _) = request(stream, "config.declare").await;
    send(
        stream,
        FrameType::Response,
        corr,
        br#"{"op":"config.declare"}"#.to_vec(),
    )
    .await;
    let (corr, _) = request(stream, "config.get").await;
    let mut pending = ConfigView::new(
        2,
        json!({}),
        Default::default(),
        vec![],
        ConfigStatus::Pending,
    );
    pending.attempt = Some(102);
    let pending = ConfigGetReply::new(None, Some(pending));
    send(
        stream,
        FrameType::Response,
        corr,
        serde_json::to_vec(&pending).unwrap(),
    )
    .await;
    let (corr, nack) = request(stream, "config.applied").await;
    assert_eq!(
        nack,
        json!({
            "op":"config.applied", "generation":2, "attempt":102, "result":"nack",
            "reasons":[format!("store_damaged: {MESSAGE}")]
        })
    );
    send(
        stream,
        FrameType::Response,
        corr,
        br#"{"op":"config.applied"}"#.to_vec(),
    )
    .await;
}

fn assert_unleased(setup: &Setup) {
    drop(
        acquire_store_lease(&setup.descriptor()).expect("damaged startup left a writer lease held"),
    );
    assert!(!setup.store.with_file_name("engram-catalog.json").exists());
}

fn seed_before_session_ref_step(setup: &Setup) {
    let store = open_sqlite(&setup.descriptor()).unwrap();
    // At schema 58 there is no session-ref table yet. These migrations over an
    // empty ledger do not need the per-rebuild foreign key check.
    store
        .with_conn(|conn| conn.pragma_update(None, "foreign_keys", false))
        .unwrap();
    let through_58 = MIGRATIONS.partition_point(|migration| migration.version <= 58);
    let outcome = store
        .migrate("astrocyte", &MIGRATIONS[..through_58])
        .unwrap();
    assert_eq!(outcome.recorded, 58);
}

// Invalidate the b-tree page type without touching the SQLite header or any
// other page. Opening the ledger can still succeed, but accessing this page
// must report SQLITE_CORRUPT.
fn damage_table_page(setup: &Setup, table: &str) {
    let conn = Connection::open_with_flags(&setup.store, OpenFlags::SQLITE_OPEN_READ_ONLY).unwrap();
    let root: i64 = conn
        .query_row(
            "SELECT rootpage FROM sqlite_schema WHERE name=?1 AND type='table'",
            [table],
            |row| row.get(0),
        )
        .unwrap();
    assert!(root > 1);
    let page_size: i64 = conn
        .pragma_query_value(None, "page_size", |row| row.get(0))
        .unwrap();
    drop(conn);
    let mut file = fs::OpenOptions::new()
        .write(true)
        .open(&setup.store)
        .unwrap();
    let offset = u64::try_from((root - 1) * page_size).unwrap();
    file.seek(SeekFrom::Start(offset)).unwrap();
    file.write_all(&[0]).unwrap();
}

#[derive(Clone, Copy)]
enum Transport {
    Registration,
    Tcp,
}

#[derive(Clone, Copy)]
enum End {
    Eof,
    Goodbye,
    #[cfg(unix)]
    Sigterm,
}

async fn damaged_page_serves(setup: &Setup, transport: Transport, end: End, step: &str) {
    #[cfg(unix)]
    let before = inode(setup);
    let (mut child, mut stream): (_, Box<dyn subc_client_rs::ModuleStream>) = match transport {
        Transport::Registration => {
            let (child, stream) = spawn_registered(&mut setup.command()).await;
            (child, Box::new(stream))
        }
        Transport::Tcp => {
            let mut child = ChildGuard(setup.command().spawn().unwrap());
            let stream = tokio::select! {
                result = setup.listener.accept() => result.unwrap().0,
                status = setup.wait(&mut child) => panic!("module ended before TCP registration ({status}); {}", setup.diagnostics()),
            };
            (child, Box::new(stream))
        }
    };
    let files = tokio::time::timeout(BUDGET, async {
        let (corr, hello) = setup.hello(&mut stream).await;
        // Absent means ready, as in a usual start.
        assert_eq!(hello.manifest.ready, None);
        let files = setup.ledger_files();
        ack(&mut stream, corr, false).await;
        assert_health(&mut stream, step, "database disk image is malformed").await;
        assert_request_refusal(&mut stream, setup.store.parent().unwrap()).await;
        assert!(child.0.try_wait().unwrap().is_none());
        assert_unleased(setup);
        #[cfg(target_os = "linux")]
        for fd in fs::read_dir(format!("/proc/{}/fd", child.0.id())).unwrap() {
            let path = fd.unwrap().path();
            if let Ok(target) = fs::read_link(path) {
                assert!(
                    !target.starts_with(setup.store.parent().unwrap())
                        || target.starts_with(setup.store.with_file_name("logs")),
                    "open ledger handle: {target:?}"
                );
            }
        }
        assert_eq!(setup.ledger_files(), files);
        match end {
            End::Eof => (),
            End::Goodbye => send(&mut stream, FrameType::Goodbye, 0, vec![]).await,
            #[cfg(unix)]
            End::Sigterm => {
                assert!(Command::new("kill")
                    .args(["-TERM", &child.0.id().to_string()])
                    .status()
                    .unwrap()
                    .success());
                let frame = read_frame(&mut stream)
                    .await
                    .unwrap()
                    .expect("SIGTERM must send GOODBYE before exiting");
                assert_eq!(frame.header.ty, FrameType::Goodbye);
            }
        }
        files
    })
    .await
    .unwrap();
    drop(stream);
    let status = setup.wait(&mut child).await;
    match end {
        End::Eof => assert_eq!(
            status.code(),
            Some(i32::from(matches!(transport, Transport::Registration))),
            "{}",
            setup.diagnostics()
        ),
        End::Goodbye => assert_eq!(status.code(), Some(0), "{}", setup.diagnostics()),
        #[cfg(unix)]
        End::Sigterm => {
            use std::os::unix::process::ExitStatusExt;
            assert_eq!(
                status.signal(),
                Some(libc::SIGTERM),
                "{}",
                setup.diagnostics()
            );
        }
    }
    assert_eq!(setup.ledger_files(), files);
    #[cfg(unix)]
    assert_eq!(inode(setup), before);
}

#[cfg(unix)]
fn inode(setup: &Setup) -> (u64, u64) {
    use std::os::unix::fs::MetadataExt;
    let metadata = fs::metadata(&setup.store).unwrap();
    (metadata.dev(), metadata.ino())
}

#[tokio::test]
async fn damaged_startup_migration_sqlite_corruption_is_not_a_failed_step() {
    let setup = Setup::new().await;
    seed_before_session_ref_step(&setup);
    let store = open_sqlite(&setup.descriptor()).unwrap();
    // The backfill scans the partial session index; a nonempty index makes it
    // fetch a row from the damaged table page rather than stopping at the index.
    store.with_conn(|conn| conn.execute_batch(
        "INSERT INTO attribution_fact(fact_id,publisher,body,subject_kind,subject_runner,
                                      subject_harness,subject_session,workload,effective_from_ms,recorded_at_ms)
         VALUES ('fact','prefrontal','{}','session','thalamus','pi','session','mason',0,1);"
    )).unwrap();
    drop(store);
    damage_table_page(&setup, "attribution_fact");
    damaged_page_serves(&setup, Transport::Registration, End::Eof, "migration 59").await;
    let conn = Connection::open_with_flags(&setup.store, OpenFlags::SQLITE_OPEN_READ_ONLY).unwrap();
    let generation: i64 = conn
        .query_row(
            "SELECT generation FROM desired_config WHERE id=1",
            [],
            |row| row.get(0),
        )
        .unwrap();
    let version: i64 = conn
        .query_row(
            "SELECT MAX(version) FROM cortexkit_schema_version WHERE namespace='astrocyte'",
            [],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!((generation, version), (0, 58));
}

fn seed_hydration_damage(setup: &Setup) {
    let store = open_sqlite(&setup.descriptor()).unwrap();
    migrate_store(&store).unwrap();
    store.with_conn(|conn| conn.execute_batch(
        "INSERT INTO usage_event(event_id,producer,producer_ref,charge_basis,occurred_at_ms,recorded_at_ms)
         VALUES ('call','fixture','preserved','metered_api',10,11);"
    )).unwrap();
    drop(store);
    damage_table_page(setup, "desired_config");
}

fn assert_preserved_event(setup: &Setup) {
    let conn = Connection::open_with_flags(&setup.store, OpenFlags::SQLITE_OPEN_READ_ONLY).unwrap();
    let event: String = conn
        .query_row(
            "SELECT producer_ref FROM usage_event WHERE event_id='call'",
            [],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(event, "preserved");
}

#[tokio::test]
async fn damaged_startup_hydration_sqlite_corruption_keeps_the_ledger() {
    for end in [End::Eof, End::Goodbye] {
        let setup = Setup::new().await;
        seed_hydration_damage(&setup);
        damaged_page_serves(&setup, Transport::Tcp, end, "hydrate state").await;
        assert_preserved_event(&setup);
    }
}

#[cfg(unix)]
#[tokio::test]
async fn damaged_startup_sigterm_sends_goodbye_and_dies_by_signal_on_both_transports() {
    for transport in [Transport::Registration, Transport::Tcp] {
        let setup = Setup::new().await;
        seed_hydration_damage(&setup);
        damaged_page_serves(&setup, transport, End::Sigterm, "hydrate state").await;
        assert_preserved_event(&setup);
    }
}

#[tokio::test]
async fn damaged_startup_control_newer_ledger_still_exits() {
    use cortexkit_store::{MarkedChain, Migration};

    let setup = Setup::new().await;
    let store = open_sqlite(&setup.descriptor()).unwrap();
    migrate_store(&store).unwrap();
    let version = MIGRATIONS.last().unwrap().version + 1;
    let next = [Migration {
        version,
        statements: "SELECT 1;",
    }];
    store
        .migrate_marked("astrocyte", MarkedChain::new(&next, &[]))
        .unwrap();
    drop(store);
    setup
        .expect_exit(&format!("schema version {version} is ahead"))
        .await;
}

#[tokio::test]
async fn damaged_startup_control_failed_step_with_damage_words_still_exits() {
    let setup = Setup::new().await;
    seed_before_session_ref_step(&setup);
    let store = open_sqlite(&setup.descriptor()).unwrap();
    // RAISE emits SQLITE_CONSTRAINT, even when its text sounds like corruption.
    store
        .with_conn(|conn| {
            conn.execute_batch(
                "CREATE TRIGGER refuse_step BEFORE INSERT ON cortexkit_schema_version
         WHEN NEW.version=59 BEGIN SELECT RAISE(ABORT, 'database disk image is malformed'); END;",
            )
        })
        .unwrap();
    drop(store);
    setup
        .expect_exit("namespace 'astrocyte' migration 59: database disk image is malformed")
        .await;
    let conn = Connection::open_with_flags(&setup.store, OpenFlags::SQLITE_OPEN_READ_ONLY).unwrap();
    let applied: i64 = conn
        .query_row(
            "SELECT count(*) FROM cortexkit_schema_version WHERE version=59",
            [],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(applied, 0);
}

#[cfg(unix)]
#[tokio::test]
async fn damaged_startup_control_inaccessible_store_folder_still_exits() {
    use std::os::unix::fs::PermissionsExt;

    let setup = Setup::new().await;
    let folder = setup.store.parent().unwrap();
    // Leave the existing logs directory usable so the failure is at the ledger,
    // not in log setup (which runs first).
    fs::create_dir(folder.join("logs")).unwrap();
    let earlier = fs::metadata(folder).unwrap().permissions();
    fs::set_permissions(folder, fs::Permissions::from_mode(0o500)).unwrap();
    if fs::File::create(folder.join("access-probe")).is_ok() {
        fs::set_permissions(folder, earlier).unwrap();
        eprintln!("skipped: the runner can bypass Unix directory permissions");
        return;
    }
    setup.expect_exit("PermissionDenied").await;
    fs::set_permissions(folder, earlier).unwrap();
    assert!(!setup.store.exists());
}

#[tokio::test]
async fn damaged_startup_control_held_lease_still_exits_before_reading_damage() {
    let setup = Setup::new().await;
    fs::write(&setup.store, NON_DATABASE).unwrap();
    let _lease = acquire_store_lease(&setup.descriptor()).unwrap();
    setup.expect_exit("open store: Lease(Held").await;
    assert_eq!(fs::read(&setup.store).unwrap(), NON_DATABASE);
}

#[tokio::test]
async fn damaged_startup_control_another_owners_ledger_still_exits() {
    let setup = Setup::new().await;
    let descriptor = StorageDescriptor {
        module_id: "another-module".into(),
        ..setup.descriptor()
    };
    let store = open_sqlite(&descriptor).unwrap();
    store
        .with_conn(|conn| {
            conn.execute_batch(
                "CREATE TABLE original_owner (id INTEGER); INSERT INTO original_owner VALUES (42);",
            )
        })
        .unwrap();
    drop(store);
    setup.expect_exit("open store: OwnershipMismatch").await;
    let store = open_sqlite(&descriptor).unwrap();
    let id: i64 = store
        .with_conn(|conn| conn.query_row("SELECT id FROM original_owner", [], |row| row.get(0)))
        .unwrap();
    assert_eq!(id, 42);
}

#[tokio::test]
async fn damaged_startup_control_damaged_restore_copy_still_refuses_and_exits() {
    use cortexkit_restore::answer::codes;
    use cortexkit_restore::folder::{Restored, RestoredStatus};

    let setup = Setup::new().await;
    fs::write(&setup.store, NON_DATABASE).unwrap();
    let marker = setup.store.with_file_name("restored.json");
    fs::write(&marker, serde_json::to_vec(&json!({
        "format": "engram-restore/v1", "module": "astrocyte", "this_computer": false,
        "entries": [{"id": "astrocyte/store", "path": "copy", "to": "store.db", "to_is": "file"}],
        "restored_at_ms": 1_798_400_000_000_i64
    })).unwrap()).unwrap();
    setup.expect_exit("open store: Damaged").await;
    assert!(marker.exists());
    assert_eq!(
        Restored::status(marker.parent().unwrap()).unwrap(),
        RestoredStatus::Refused {
            code: codes::FOLDER_UNREADABLE.into()
        }
    );
    assert_eq!(fs::read(&setup.store).unwrap(), NON_DATABASE);
}
