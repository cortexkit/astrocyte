use std::path::PathBuf;
use std::sync::atomic::AtomicBool;
use std::time::Duration;

use super::*;
use crate::refresher::harness_drain::HarnessSource;
use crate::refresher::opencode_source::OpenCodeSource;
use crate::refresher::opencode_v2_source::OpenCodeV2Source;
use crate::state::test_state;

const HOUR: i64 = 60 * 60 * 1_000;
/// When the store was last written.
const WRITTEN: i64 = 1_790_000_000_000;
/// When the first process reads it, and when the next one starts.
const FIRST: i64 = WRITTEN + HOUR;
const START: i64 = FIRST + 48 * HOUR;

fn set_modified_ms(path: &Path, at: i64) {
    let at = UNIX_EPOCH + Duration::from_millis(u64::try_from(at).unwrap());
    std::fs::File::options()
        .write(true)
        .open(path)
        .unwrap()
        .set_times(std::fs::FileTimes::new().set_modified(at))
        .unwrap();
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Layout {
    One,
    Two,
}
const LAYOUTS: [Layout; 2] = [Layout::One, Layout::Two];

/// The user's own store in one layout, and a ledger.
struct World {
    layout: Layout,
    path: PathBuf,
    state: SharedState,
    _temp: tempfile::TempDir,
}

impl World {
    fn new(layout: Layout) -> Self {
        let temp = tempfile::tempdir().unwrap();
        let world = Self {
            layout,
            path: temp.path().join("opencode.db"),
            state: test_state(),
            _temp: temp,
        };
        world.write(match layout {
            Layout::One => {
                "CREATE TABLE message (id TEXT PRIMARY KEY, session_id TEXT NOT NULL,
                     time_created INTEGER NOT NULL, time_updated INTEGER NOT NULL, data TEXT NOT NULL);
                 CREATE TABLE session (id TEXT PRIMARY KEY, time_created INTEGER);"
            }
            Layout::Two => {
                "CREATE TABLE session_v2 (id TEXT PRIMARY KEY, directory TEXT, path TEXT);
                 CREATE TABLE session_message (id TEXT PRIMARY KEY, session_id TEXT NOT NULL,
                     type TEXT NOT NULL, seq INTEGER NOT NULL, time_created INTEGER NOT NULL,
                     time_updated INTEGER NOT NULL, data TEXT NOT NULL);"
            }
        });
        for index in 0..3 {
            world.call(index, true);
        }
        set_modified_ms(&world.path, WRITTEN);
        world
    }

    /// Runs `sql` and closes the store, which leaves no log behind.
    fn write(&self, sql: &str) {
        let store = rusqlite::Connection::open(&self.path).unwrap();
        store.execute_batch(sql).unwrap();
    }

    fn call(&self, index: i64, complete: bool) {
        let at = WRITTEN - 10 * HOUR + index * 1_000;
        let end = if complete {
            format!(",'completed',{at}),'finish','stop'")
        } else {
            ")".into()
        };
        let tokens = "'tokens',json_object('input',3,'output',5)";
        self.write(&match self.layout {
            Layout::One => format!(
                "INSERT INTO message VALUES ('call-{index}','session',{at},{at},
                   json_object('role','assistant','agent','build','modelID','claude-sonnet-4',
                     'providerID','anthropic','time',json_object('created',{at}{end},{tokens}))"
            ),
            Layout::Two => format!(
                "INSERT INTO session_message VALUES ('call-{index}','session','assistant',{index},
                   {at},{at},json_object('type','assistant','agent','build',
                     'model',json_object('providerID','anthropic','id','claude-sonnet-4'),
                     'time',json_object('created',{at}{end},{tokens}))"
            ),
        });
    }

    /// A reader that knows nothing, as after a start.
    fn start(&self) -> Box<dyn HarnessSource> {
        match self.layout {
            Layout::One => Box::new(OpenCodeSource::at(&self.path)),
            Layout::Two => Box::new(OpenCodeV2Source::at(&self.path)),
        }
    }

    /// Drain once and say whether the store was opened.
    fn drain(&self, source: &dyn HarnessSource, at: i64) -> bool {
        read_io::reset_counts();
        source
            .drain_for_health(&self.state, at, &AtomicBool::new(false))
            .unwrap();
        read_io::counts().connection_opens > 0
    }

    /// Read everything in a first process.
    fn read(&self) {
        let source = self.start();
        for _ in 0..10 {
            assert!(self.drain(source.as_ref(), FIRST));
            if !source.has_unread_history() {
                return;
            }
        }
        panic!("{:?}: the first read never ended", self.layout);
    }

    fn number(&self, sql: &str) -> i64 {
        self.state
            .with_conn(|conn| {
                conn.query_row(sql, [], |row| row.get(0))
                    .map_err(|error| error.to_string())
            })
            .unwrap()
    }

    fn runtime(&self, column: &str) -> i64 {
        let key = self.start().source_key();
        self.number(&format!(
            "SELECT {column} FROM source_runtime WHERE source_key='{key}'"
        ))
    }

    fn calls(&self) -> i64 {
        self.number("SELECT COUNT(*) FROM usage_event")
    }

    fn change_ledger(&self, sql: &str) {
        self.state
            .with_conn(|conn| conn.execute_batch(sql).map_err(|error| error.to_string()))
            .unwrap();
    }
}

#[test]
fn a_start_does_not_read_a_store_that_nobody_wrote_to() {
    for layout in LAYOUTS {
        let world = World::new(layout);
        world.read();
        assert_eq!(world.calls(), 3, "{layout:?}");
        assert_eq!(
            world.number("SELECT COUNT(*) FROM opencode_store_picture"),
            1,
            "{layout:?}"
        );

        let source = world.start();
        assert!(
            !world.drain(source.as_ref(), START),
            "{layout:?}: the unchanged store was opened"
        );
        assert!(!source.has_unread_history(), "{layout:?}");
        assert_eq!(world.calls(), 3);
        assert_eq!(world.runtime("last_success_ms"), START);
        assert_eq!(world.runtime("pending_known+pending_unknown"), 0);
        if layout == Layout::Two {
            assert_eq!(world.runtime("multiplier_covered_through_ms"), START);
        }

        // New calls are found as after a pass that did read, and once.
        world.call(3, true);
        assert!(world.drain(source.as_ref(), START + 30_000));
        assert_eq!(world.calls(), 4, "{layout:?}");
        world.call(4, true);
        source
            .drain_fast(&world.state, START + 32_000, &AtomicBool::new(false))
            .unwrap();
        assert_eq!(world.calls(), 5, "{layout:?}");
        assert_eq!(world.number("SELECT COUNT(*) FROM rejected_delivery"), 0);
    }
}

/// Every doubt about the files or the ledger means an ordinary pass.
#[test]
fn a_start_reads_a_store_that_may_have_changed() {
    type Doubt = fn(&World) -> i64;
    let doubts: [(&str, Doubt); 9] = [
        ("another time", |world| {
            set_modified_ms(&world.path, WRITTEN + 1);
            START
        }),
        ("another size", |world| {
            world.write("CREATE TABLE added (filler TEXT)");
            set_modified_ms(&world.path, WRITTEN);
            START
        }),
        ("another file", |world| {
            let copy = world.path.with_extension("copy");
            std::fs::copy(&world.path, &copy).unwrap();
            set_modified_ms(&copy, WRITTEN);
            std::fs::rename(&copy, &world.path).unwrap();
            START
        }),
        ("a time in the future", |world| {
            set_modified_ms(&world.path, START + 1);
            START
        }),
        ("the clock was set back", |_| FIRST - 1),
        ("work was left", |world| {
            world.change_ledger("UPDATE source_runtime SET pending_unknown=1");
            START
        }),
        ("another cursor", |world| {
            world.change_ledger(
                "UPDATE source_runtime SET consumed_ordinal=consumed_ordinal-1,
                   high_water_ordinal=high_water_ordinal-1",
            );
            START
        }),
        ("no cursor", |world| {
            world.change_ledger(
                "UPDATE source_runtime SET lineage=NULL,consumed_ordinal=NULL,
                   high_water_ordinal=NULL",
            );
            START
        }),
        ("no picture", |world| {
            world.change_ledger("DELETE FROM opencode_store_picture");
            START
        }),
    ];
    for layout in LAYOUTS {
        for (name, doubt) in doubts {
            let world = World::new(layout);
            world.read();
            let at = doubt(&world);
            let source = world.start();
            assert!(
                world.drain(source.as_ref(), at),
                "{layout:?}, {name}: the store was not read"
            );
            assert_eq!(world.calls(), 3, "{layout:?}, {name}");
        }
    }
}

/// An open call, or files written while the pass read them, leave no picture.
#[test]
fn a_pass_that_leaves_something_open_leaves_no_picture() {
    for (layout, table) in [(Layout::One, "message"), (Layout::Two, "session_message")] {
        let world = World::new(layout);
        world.call(3, false);
        // The call was written a moment before the first read, so it is in flight.
        world.write(&format!(
            "UPDATE {table} SET time_updated={} WHERE id='call-3'",
            FIRST - 10_000
        ));
        set_modified_ms(&world.path, FIRST - 10_000);
        world.read();
        assert_eq!(
            world.number("SELECT COUNT(*) FROM opencode_store_picture"),
            0,
            "{layout:?}: a call in flight"
        );
    }

    for layout in LAYOUTS {
        let world = World::new(layout);
        set_modified_ms(&world.path, FIRST - 1_000);
        world.read();
        assert_eq!(world.calls(), 3);
        assert_eq!(
            world.number("SELECT COUNT(*) FROM opencode_store_picture"),
            0,
            "{layout:?}: written a second before the read"
        );
    }
}

#[test]
fn a_picture_shows_the_log_unless_it_is_empty() {
    let temp = tempfile::tempdir().unwrap();
    let database = temp.path().join("opencode.db");
    let wal = temp.path().join("opencode.db-wal");
    assert_eq!(StorePicture::take(&database, START), None, "no store");
    std::fs::write(&database, "database").unwrap();
    set_modified_ms(&database, WRITTEN);
    let without = StorePicture::take(&database, START).unwrap();
    std::fs::write(&wal, "").unwrap();
    assert_eq!(StorePicture::take(&database, START), Some(without.clone()));
    std::fs::write(&wal, "log").unwrap();
    set_modified_ms(&wal, WRITTEN);
    if cfg!(windows) {
        assert_eq!(StorePicture::take(&database, START), None, "a log is there");
        return;
    }
    let with = StorePicture::take(&database, START).unwrap();
    assert_ne!(with, without);
    assert_eq!(StorePicture::take(&database, START), Some(with.clone()));
    std::fs::write(&wal, "new").unwrap();
    set_modified_ms(&wal, WRITTEN + 1);
    assert_ne!(StorePicture::take(&database, START), Some(with));
    set_modified_ms(&wal, START - 1_000);
    assert_eq!(
        StorePicture::take(&database, START),
        None,
        "the log was written a second ago"
    );
}

#[test]
fn a_store_with_a_time_in_the_future_has_no_picture() {
    let temp = tempfile::tempdir().unwrap();
    let database = temp.path().join("opencode.db");
    std::fs::write(&database, "database").unwrap();
    set_modified_ms(&database, START + 1_000);
    assert_eq!(StorePicture::take(&database, START), None);
}

/// SQLite follows a link to the database and keeps the log beside the real file.
#[cfg(unix)]
#[test]
fn a_picture_of_a_linked_store_shows_its_log() {
    let temp = tempfile::tempdir().unwrap();
    let database = temp.path().join("real.db");
    let link = temp.path().join("opencode.db");
    std::fs::write(&database, "database").unwrap();
    set_modified_ms(&database, WRITTEN);
    std::os::unix::fs::symlink(&database, &link).unwrap();
    let without = StorePicture::take(&link, START).unwrap();
    let wal = temp.path().join("real.db-wal");
    std::fs::write(&wal, "log").unwrap();
    set_modified_ms(&wal, WRITTEN);
    let with = StorePicture::take(&link, START).unwrap();
    assert_ne!(with, without);
    assert_eq!(Some(with), StorePicture::take(&database, START));
}
