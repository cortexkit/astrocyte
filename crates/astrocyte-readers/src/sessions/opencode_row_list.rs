//! A list of the rows a long full pass over OpenCode 1's `message` table still
//! has to read, so that a page does not search the table for its rows.
//!
//! No index covers `time_updated` or `time_created`, so an ordinary page walks
//! the whole table. It does that once: one walk finds the oldest message, the
//! newest update, the page's boundary and the rowids of its rows. A pass of many
//! pages would still repeat the walk for every page. Its first page therefore
//! also lists every row to come, and the next pages look their rows up by rowid.
//!
//! A page from the list covers the same rows as an ordinary page from the same
//! cursor would. Where the list cannot tell what those are, it is thrown away
//! and an ordinary page is read. That includes the end of the list: only an
//! ordinary page can say that the pass has reached the store's newest update.

use std::path::Path;
use std::sync::atomic::{AtomicBool, Ordering};

use rusqlite::types::{Value, ValueRef};
use rusqlite::{params, Connection, OptionalExtension};

use super::opencode_schema::{
    add_page_row, add_page_rows, counted_query_row, eligible_row, read_front_row_id, read_lineage,
    sqlite_error, trusted_cursor, with_read_snapshot, OpenCodeCursor, OpenCodePage,
    OpenCodePageOptions, OpenCodeReadError, OpenCodeScanCost, PageRow, EMPTY_LINEAGE,
};

/// The list leaves out rows updated within this time before the read.
///
/// OpenCode stores the current time with every write, so a row that changes
/// after the list was made gets a later time than any row in it and is read
/// after the list. But a writer takes that time before it waits for another
/// process's write lock, so it can commit a slightly older time than one
/// already in the table. OpenCode waits for a lock for a few seconds at most.
const SETTLED_AFTER_MS: i64 = 60_000;

/// One row to read: when it was updated, then where it is. The rowid only
/// makes the order of equal times definite. A page never ends between them.
type RowKey = (i64, i64);

/// The rows a full pass still has to read, oldest update first.
pub struct OpenCodeRowList {
    rows: Vec<RowKey>,
    /// Every row updated from here on is listed, up to `through`.
    lower: i64,
    /// The newest update time a listed row can have.
    through: i64,
    /// The store's newest update when the list was made.
    high_water: i64,
    lineage: String,
    lineage_created: Value,
    front_row_id: Option<String>,
    /// SQLite changes this when a VACUUM or a rebuilt table can give rows
    /// other rowids.
    schema_version: i64,
    /// Rows above this rowid were added since the list was last used.
    newest_rowid: i64,
}

impl std::fmt::Debug for OpenCodeRowList {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("OpenCodeRowList")
            .field("rows", &self.rows.len())
            .field("lower", &self.lower)
            .field("through", &self.through)
            .finish_non_exhaustive()
    }
}

/// Read one page of a full pass, from `list` if it still describes the store.
/// Afterwards `list` holds what the next page may use, or `None`.
///
/// `now_ms` is the time of this read. The other arguments are those of
/// `read_opencode_page_with_options`.
pub fn read_opencode_page_with_list(
    db_path: &Path,
    since: Option<&OpenCodeCursor>,
    options: OpenCodePageOptions,
    limit: usize,
    now_ms: i64,
    list: &mut Option<OpenCodeRowList>,
    stop: &AtomicBool,
) -> Result<OpenCodePage, OpenCodeReadError> {
    if limit == 0 {
        return Err("OpenCode page limit must be positive".to_string().into());
    }
    let previous = list.take();
    with_read_snapshot(db_path, stop, |connection| {
        let mut cost = OpenCodeScanCost::default();
        if let Some(mut current) = previous.filter(|_| !options.check_remount) {
            if let Some(mut page) = current.read_page(connection, since, limit, &mut cost, stop)? {
                page.cost = cost;
                if options.sessions_created {
                    page.add_sessions_created(connection, stop)?;
                }
                *list = Some(current);
                return Ok(page);
            }
        }
        let since = trusted_cursor(connection, &mut cost, since, options.check_remount, stop)?;
        let (mut page, lower, keys) = ordinary_page(connection, since, limit, &mut cost, stop)?;
        if page.consumed_ordinal < page.high_water_ordinal {
            let through = now_ms.saturating_sub(SETTLED_AFTER_MS);
            *list = OpenCodeRowList::from_keys(
                connection, &page, keys, lower, through, &mut cost, stop,
            )?
            .filter(|list| list.rows_after(page.consumed_ordinal) > limit);
        }
        page.cost = cost;
        if options.sessions_created {
            page.add_sessions_created(connection, stop)?;
        }
        Ok(page)
    })
}

/// What one walk over the table finds.
struct Walk {
    /// The oldest message: when it was created, and its ID.
    oldest: Option<(i64, Vec<u8>)>,
    /// Every creation time is a whole number and every ID a text, so that
    /// `oldest` is what SQLite's own order would give.
    ordered: bool,
    /// The newest update time.
    newest: Option<i64>,
    /// The rows updated at or after the time the walk was given.
    keys: Vec<RowKey>,
    /// The rowids of rows whose update time is no whole number.
    malformed: Vec<i64>,
}

impl Walk {
    fn read(
        connection: &Connection,
        lower: i64,
        cost: &mut OpenCodeScanCost,
        stop: &AtomicBool,
    ) -> Result<Self, OpenCodeReadError> {
        let failed = |error| sqlite_error(stop, "walk OpenCode's messages", error);
        let mut walk = Self {
            oldest: None,
            ordered: true,
            newest: None,
            keys: Vec::new(),
            malformed: Vec::new(),
        };
        let mut statement = crate::read_io::prepare_cached(
            connection,
            "SELECT rowid,time_updated,time_created,id FROM message",
        )
        .map_err(failed)?;
        let mut rows = statement.query([]).map_err(failed)?;
        while let Some(row) = rows.next().map_err(failed)? {
            let rowid = row.get(0).map_err(failed)?;
            if let ValueRef::Integer(updated) = row.get_ref(1).map_err(failed)? {
                walk.newest = walk.newest.max(Some(updated));
                if updated >= lower {
                    walk.keys.push((updated, rowid));
                }
            } else {
                walk.malformed.push(rowid);
            }
            let created = row.get_ref(2).map_err(failed)?;
            let id = row.get_ref(3).map_err(failed)?;
            if let (ValueRef::Integer(created), ValueRef::Text(id)) = (created, id) {
                if walk
                    .oldest
                    .as_ref()
                    .is_none_or(|(time, known)| (created, id) < (*time, known.as_slice()))
                {
                    walk.oldest = Some((created, id.to_vec()));
                }
            } else {
                walk.ordered = false;
            }
        }
        drop(rows);
        cost.add_statement(&statement);
        Ok(walk)
    }

    fn lineage(
        &mut self,
        connection: &Connection,
        cost: &mut OpenCodeScanCost,
        stop: &AtomicBool,
    ) -> Result<String, OpenCodeReadError> {
        let oldest = match self.oldest.take() {
            _ if !self.ordered => None,
            None => Some(EMPTY_LINEAGE.to_string()),
            Some((_, id)) => String::from_utf8(id).ok(),
        };
        oldest.map_or_else(|| read_lineage(connection, cost, stop), Ok)
    }
}

/// Read a page from a walk over the table. Also returns the update time the
/// page starts at, and every row from there on in the order of its time.
///
/// The page is the one that `read_snapshot` in `opencode_schema.rs` describes,
/// which also gives the reasons for its bounds.
fn ordinary_page(
    connection: &Connection,
    since: Option<&OpenCodeCursor>,
    limit: usize,
    cost: &mut OpenCodeScanCost,
    stop: &AtomicBool,
) -> Result<(OpenCodePage, i64, Vec<RowKey>), OpenCodeReadError> {
    // The cursor almost always belongs to this store. Then the walk keeps only
    // the rows after it, which are few once the history has been read.
    let mut walk = Walk::read(
        connection,
        since.map_or(0, |cursor| cursor.ordinal),
        cost,
        stop,
    )?;
    let lineage = walk.lineage(connection, cost, stop)?;
    let represented = since.filter(|cursor| cursor.lineage == lineage);
    if represented.is_none() && since.is_some_and(|cursor| cursor.ordinal != 0) {
        walk = Walk::read(connection, 0, cost, stop)?;
    }
    let Walk {
        newest,
        mut keys,
        malformed,
        ..
    } = walk;
    keys.sort_unstable();
    let lower = represented.map_or(0, |cursor| cursor.ordinal);
    let high_water = newest.unwrap_or(0).max(lower);
    let mut cutoff = keys.get(limit - 1).map_or(high_water, |key| key.0);
    if cutoff == lower && lower < high_water {
        let past_the_tie = keys.partition_point(|key| key.0 <= lower);
        cutoff = keys.get(past_the_tie).map_or(high_water, |key| key.0);
    }

    let end = keys.partition_point(|key| key.0 <= cutoff);
    let rowids: Vec<i64> = keys[..end]
        .iter()
        .map(|key| key.1)
        .chain(malformed)
        .collect();
    let rowids = serde_json::to_string(&rowids)
        .map_err(|error| format!("list the rows of an OpenCode page: {error}"))?;
    let failed = |error| sqlite_error(stop, "query OpenCode messages", error);
    let mut statement = crate::read_io::prepare_cached(
        connection,
        &format!(
            "SELECT id,session_id,time_updated,data FROM message
             WHERE rowid IN (SELECT value FROM json_each(?1))
               AND (typeof(time_updated)!='integer' OR {})
             ORDER BY time_updated,id",
            eligible_row(true)
        ),
    )
    .map_err(failed)?;
    let mut rows = statement.query([rowids]).map_err(failed)?;
    let mut page = OpenCodePage::empty(lineage, cutoff, high_water);
    add_page_rows(&mut page, &mut rows, represented, stop)?;
    drop(rows);
    cost.add_statement(&statement);
    page.front_row_id = read_front_row_id(connection, cost, stop)?;
    Ok((page, lower, keys))
}

/// What a listed row's place in the table holds now.
enum Lookup {
    /// The listed row, with its content if it carries final usage.
    Unchanged(Option<PageRow>),
    /// The row was deleted, or changed since. A changed row has a later time
    /// than the whole list, so an ordinary page reads it after the list.
    Outdated,
    /// A row with a time that a change after the list can't have.
    Unexplained,
}

impl OpenCodeRowList {
    /// A list of `keys`, which are every row updated from `lower` on, in order.
    fn from_keys(
        connection: &Connection,
        page: &OpenCodePage,
        mut keys: Vec<RowKey>,
        lower: i64,
        through: i64,
        cost: &mut OpenCodeScanCost,
        stop: &AtomicBool,
    ) -> Result<Option<Self>, OpenCodeReadError> {
        let Some(lineage_created) = created_at(connection, &page.lineage, cost, stop)? else {
            return Ok(None);
        };
        keys.truncate(keys.partition_point(|key| key.0 <= through));
        keys.shrink_to_fit();
        Ok(Some(Self {
            rows: keys,
            lower,
            through,
            high_water: page.high_water_ordinal,
            lineage: page.lineage.clone(),
            lineage_created,
            front_row_id: page.front_row_id.clone(),
            schema_version: schema_version(connection, cost, stop)?,
            newest_rowid: newest_rowid(connection, cost, stop)?,
        }))
    }

    fn rows_after(&self, updated: i64) -> usize {
        self.rows.len() - self.rows.partition_point(|row| row.0 <= updated)
    }

    /// The page an ordinary read would return from `since`, or `None` if the
    /// list can't tell.
    fn read_page(
        &mut self,
        connection: &Connection,
        since: Option<&OpenCodeCursor>,
        limit: usize,
        cost: &mut OpenCodeScanCost,
        stop: &AtomicBool,
    ) -> Result<Option<OpenCodePage>, OpenCodeReadError> {
        // The caller moves the durable cursor only when a page's calls are all
        // recorded, so the page starts from that cursor, not from the last page.
        let cursor = match since {
            Some(cursor) if cursor.lineage == self.lineage => cursor.ordinal,
            None => 0,
            Some(_) => return Ok(None),
        };
        if cursor < self.lower || !self.describes_store(connection, cursor, cost, stop)? {
            return Ok(None);
        }
        let mut statement = crate::read_io::prepare_cached(
            connection,
            &format!(
                "SELECT time_updated,{},id,session_id,data FROM message WHERE rowid=?1",
                eligible_row(true)
            ),
        )
        .map_err(|error| sqlite_error(stop, "prepare OpenCode row lookup", error))?;
        let mut reading = Reading {
            list: self,
            statement: &mut statement,
            stop,
            next: self.rows.partition_point(|row| row.0 < cursor),
            unchanged: 0,
            newest: None,
            rows: Vec::new(),
        };
        let cutoff = reading.read_to_cutoff(cursor, limit)?;
        let Reading { mut rows, .. } = reading;
        cost.add_statement(&statement);
        let Some(cutoff) = cutoff else {
            return Ok(None);
        };

        // The order of an ordinary page: the first of two copies of a call is
        // the one that gets recorded.
        rows.sort_unstable_by(|left, right| {
            (&left.updated_at_ms, &left.id).cmp(&(&right.updated_at_ms, &right.id))
        });
        let mut page = OpenCodePage::empty(self.lineage.clone(), cutoff, self.high_water);
        for row in rows {
            let after_cursor = since.is_none() || row.is_after(cursor);
            add_page_row(&mut page, row, after_cursor);
        }
        page.front_row_id.clone_from(&self.front_row_id);
        Ok(Some(page))
    }

    /// Whether nothing happened to the store that the row lookups would miss.
    fn describes_store(
        &mut self,
        connection: &Connection,
        cursor: i64,
        cost: &mut OpenCodeScanCost,
        stop: &AtomicBool,
    ) -> Result<bool, OpenCodeReadError> {
        if schema_version(connection, cost, stop)? != self.schema_version
            || read_front_row_id(connection, cost, stop)? != self.front_row_id
            || created_at(connection, &self.lineage, cost, stop)?.as_ref()
                != Some(&self.lineage_created)
        {
            return Ok(false);
        }
        // A copied-in session can carry old times. Its rows belong into the
        // part of the pass that the list covers, or make another message the
        // store's oldest.
        let unlisted: bool = counted_query_row(
            connection,
            cost,
            "SELECT EXISTS(SELECT 1 FROM message WHERE rowid>?1 AND
               ((typeof(time_updated)='integer' AND time_updated BETWEEN ?2 AND ?3)
                OR (time_created,id)<(?4,?5)))",
            params![
                self.newest_rowid,
                cursor,
                self.through,
                self.lineage_created,
                self.lineage
            ],
            |row| row.get(0),
        )
        .map_err(|error| sqlite_error(stop, "check new OpenCode rows", error))?;
        self.newest_rowid = newest_rowid(connection, cost, stop)?;
        Ok(!unlisted)
    }
}

/// The lookups of one page.
struct Reading<'a, 'c> {
    list: &'a OpenCodeRowList,
    statement: &'a mut crate::read_io::ReadStatement<'c>,
    stop: &'a AtomicBool,
    /// The next entry of the list.
    next: usize,
    /// Rows found unchanged. Like an ordinary page, a page counts every row
    /// that is there, whether it carries usage or not.
    unchanged: usize,
    /// The latest update time among them.
    newest: Option<i64>,
    rows: Vec<PageRow>,
}

impl Reading<'_, '_> {
    /// Read rows up to an ordinary page's boundary and return its time. `None`
    /// if the list ends first or a row's state is unexplained.
    fn read_to_cutoff(
        &mut self,
        cursor: i64,
        limit: usize,
    ) -> Result<Option<i64>, OpenCodeReadError> {
        let entries = &self.list.rows;
        while self.unchanged < limit {
            let end = (self.next + limit - self.unchanged).min(entries.len());
            if self.next == end || !self.look_up(end)? {
                return Ok(None);
            }
        }
        // Equal times belong to one page, because the cursor holds no more than
        // a time. If they all equal the cursor's own time, it would not move, so
        // the page also takes the next time.
        while self.next < entries.len() {
            let time = entries[self.next].0;
            if self
                .newest
                .is_some_and(|newest| newest > cursor && newest < time)
            {
                return Ok(self.newest);
            }
            let end = self.next + entries[self.next..].partition_point(|row| row.0 == time);
            if !self.look_up(end)? {
                return Ok(None);
            }
        }
        Ok(None)
    }

    /// Look up the entries before `end`. False if one is unexplained.
    fn look_up(&mut self, end: usize) -> Result<bool, OpenCodeReadError> {
        let mut entries = self.list.rows[self.next..end].to_vec();
        self.next = end;
        // Neighbouring rows share database pages.
        entries.sort_unstable_by_key(|row| row.1);
        for (updated, rowid) in entries {
            if self.stop.load(Ordering::Relaxed) {
                return Err(OpenCodeReadError::Stopped);
            }
            match self.look_up_row(updated, rowid)? {
                Lookup::Unchanged(row) => {
                    self.unchanged += 1;
                    self.newest = self.newest.max(Some(updated));
                    self.rows.extend(row);
                }
                Lookup::Outdated => {}
                Lookup::Unexplained => return Ok(false),
            }
        }
        Ok(true)
    }

    fn look_up_row(&mut self, updated: i64, rowid: i64) -> Result<Lookup, OpenCodeReadError> {
        let failed = |error| sqlite_error(self.stop, "look up OpenCode row", error);
        let mut rows = self.statement.query([rowid]).map_err(failed)?;
        let Some(row) = rows.next().map_err(failed)? else {
            return Ok(Lookup::Outdated);
        };
        Ok(match row.get_ref(0).map_err(failed)? {
            ValueRef::Integer(time) if time == updated => {
                let eligible = row.get::<_, Option<bool>>(1).map_err(failed)?;
                Lookup::Unchanged(
                    (eligible == Some(true))
                        .then(|| PageRow::read(row, [2, 3, 0, 4]))
                        .transpose()?,
                )
            }
            ValueRef::Integer(time) if time <= self.list.through => Lookup::Unexplained,
            _ => Lookup::Outdated,
        })
    }
}

fn created_at(
    connection: &Connection,
    id: &str,
    cost: &mut OpenCodeScanCost,
    stop: &AtomicBool,
) -> Result<Option<Value>, OpenCodeReadError> {
    counted_query_row(
        connection,
        cost,
        "SELECT time_created FROM message WHERE id=?1",
        [id],
        |row| row.get(0),
    )
    .optional()
    .map_err(|error| sqlite_error(stop, "read OpenCode's oldest message", error))
}

fn schema_version(
    connection: &Connection,
    cost: &mut OpenCodeScanCost,
    stop: &AtomicBool,
) -> Result<i64, OpenCodeReadError> {
    counted_query_row(connection, cost, "PRAGMA schema_version", [], |row| {
        row.get(0)
    })
    .map_err(|error| sqlite_error(stop, "read OpenCode schema version", error))
}

fn newest_rowid(
    connection: &Connection,
    cost: &mut OpenCodeScanCost,
    stop: &AtomicBool,
) -> Result<i64, OpenCodeReadError> {
    counted_query_row(
        connection,
        cost,
        "SELECT COALESCE(MAX(rowid),0) FROM message",
        [],
        |row| row.get(0),
    )
    .map_err(|error| sqlite_error(stop, "read OpenCode's newest rowid", error))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::sessions::opencode::read_opencode_page_with_options;
    use tempfile::TempDir;

    static NEVER_STOP: AtomicBool = AtomicBool::new(false);
    /// Later than every row the tests list by at least the settling time.
    const NOW: i64 = 1_800_000_000_000;
    const OPTIONS: OpenCodePageOptions = OpenCodePageOptions {
        check_remount: false,
        sessions_created: true,
    };

    struct Store {
        path: std::path::PathBuf,
        connection: Connection,
        _temp: TempDir,
    }

    impl Store {
        /// `rows` calls, `tie` of them at each update time. Call `n` has
        /// rowid `n` and `n` output tokens.
        fn new(rows: i64, tie: i64) -> Self {
            let temp = TempDir::new().unwrap();
            let path = temp.path().join("opencode.db");
            let connection = Connection::open(&path).unwrap();
            connection
                .execute_batch(
                    "CREATE TABLE message (id TEXT PRIMARY KEY, session_id TEXT NOT NULL,
                         time_created INTEGER NOT NULL, time_updated INTEGER NOT NULL,
                         data TEXT NOT NULL)",
                )
                .unwrap();
            connection
                .execute(
                    "WITH RECURSIVE n(x) AS (SELECT 1 UNION ALL SELECT x+1 FROM n WHERE x<?1)
                     INSERT INTO message SELECT printf('msg-%07d',x),'session',100+x,
                       1000+(x-1)/?2,json_object('role','assistant','modelID','m','providerID','p',
                       'time',json_object('created',100+x,'completed',101+x),
                       'tokens',json_object('output',x)) FROM n",
                    [rows, tie],
                )
                .unwrap();
            Self {
                path,
                connection,
                _temp: temp,
            }
        }

        fn page(
            &self,
            since: Option<&OpenCodeCursor>,
            limit: usize,
            list: &mut Option<OpenCodeRowList>,
        ) -> OpenCodePage {
            read_opencode_page_with_list(&self.path, since, OPTIONS, limit, NOW, list, &NEVER_STOP)
                .unwrap()
        }

        fn write(&self, sql: &str) {
            self.connection.execute_batch(sql).unwrap();
        }
    }

    fn cursor(page: &OpenCodePage) -> OpenCodeCursor {
        OpenCodeCursor {
            lineage: page.lineage.clone(),
            ordinal: page.consumed_ordinal,
        }
    }

    fn outputs(page: &OpenCodePage) -> Vec<u64> {
        page.messages
            .iter()
            .map(|message| message.tokens.output.unwrap())
            .collect()
    }

    /// Read on to the end and return every call's output, sorted.
    fn finish(
        store: &Store,
        mut page: OpenCodePage,
        limit: usize,
        list: &mut Option<OpenCodeRowList>,
    ) -> Vec<u64> {
        let mut read = outputs(&page);
        for _ in 0..1_000 {
            if page.consumed_ordinal >= page.high_water_ordinal {
                assert!(list.is_none(), "a finished pass keeps no list");
                read.sort_unstable();
                read.dedup();
                return read;
            }
            page = store.page(Some(&cursor(&page)), limit, list);
            read.extend(outputs(&page));
        }
        panic!("the pass never finished");
    }

    #[test]
    fn a_page_in_the_middle_costs_the_same_in_a_table_of_any_size() {
        let middle = |rows| {
            let store = Store::new(rows, 1);
            let mut list = None;
            let first = store.page(None, 2_000, &mut list);
            assert!(first.cost.fullscan_steps > 0);
            let second = store.page(Some(&cursor(&first)), 2_000, &mut list);
            assert_eq!(second.messages.len(), 2_000);
            second.cost
        };
        let (small, large) = (middle(20_000), middle(200_000));
        assert_eq!(large.fullscan_steps, 0, "the page scanned the table");
        assert_eq!(large, small);
    }

    #[test]
    fn the_first_page_walks_the_table_once() {
        const ROWS: i64 = 20_000;
        let rows = u64::try_from(ROWS).unwrap();
        let store = Store::new(ROWS, 1);
        let mut list = None;
        let first = store.page(None, 2_000, &mut list);
        assert_eq!(first.messages.len(), 2_000);
        assert_eq!(list.as_ref().unwrap().rows.len(), 20_000);
        // A walk takes one step for each row, and the page's lookups a few.
        let walks = |page: &OpenCodePage| page.cost.fullscan_steps / (rows / 10 * 9);
        assert_eq!(walks(&first), 1, "{:?}", first.cost);
        // A start with everything read, and one with the cursor of another store.
        let newest = OpenCodeCursor {
            ordinal: first.high_water_ordinal,
            ..cursor(&first)
        };
        let caught_up = store.page(Some(&newest), 2_000, &mut None);
        assert_eq!(outputs(&caught_up), [rows]);
        assert_eq!(walks(&caught_up), 1, "{:?}", caught_up.cost);
        let foreign = OpenCodeCursor {
            lineage: "elsewhere".into(),
            ..newest
        };
        let restarted = store.page(Some(&foreign), 2_000, &mut None);
        assert_eq!(restarted.messages.len(), 2_000);
        assert_eq!(walks(&restarted), 2, "{:?}", restarted.cost);
    }

    /// The walk decides in Rust what SQL decides in the reference read: the
    /// order of equal and malformed times, and where a page ends.
    #[test]
    fn a_walked_page_equals_one_from_separate_queries() {
        for change in [
            "SELECT 1",
            "DELETE FROM message",
            "UPDATE message SET time_updated=1000",
            "UPDATE message SET time_updated=-rowid",
            // Rows without a usable update time belong to every page.
            "UPDATE message SET time_updated='soon' WHERE rowid IN (3,9);
             UPDATE message SET time_updated=1001.5 WHERE rowid=7;
             UPDATE message SET time_updated=x'00' WHERE rowid=5",
            // Any of these decides which message is the oldest.
            "UPDATE message SET time_created=100 WHERE rowid IN (8,20,30)",
            "UPDATE message SET time_created=99.5 WHERE rowid=11",
            "UPDATE message SET time_created='early'",
        ] {
            let store = Store::new(40, 6);
            store.write(change);
            let first = store.page(None, 5, &mut None);
            let mut cursors = vec![None];
            for ordinal in [0, 999, 1_000, 1_003, first.high_water_ordinal, 9_999] {
                for lineage in [first.lineage.as_str(), "elsewhere"] {
                    cursors.push(Some(OpenCodeCursor {
                        lineage: lineage.into(),
                        ordinal,
                    }));
                }
            }
            for since in &cursors {
                for (limit, check_remount) in [(1, false), (5, true), (6, false), (100, false)] {
                    let options = OpenCodePageOptions {
                        check_remount,
                        ..OPTIONS
                    };
                    let since = since.as_ref();
                    let walked = read_opencode_page_with_list(
                        &store.path,
                        since,
                        options,
                        limit,
                        NOW,
                        &mut None,
                        &NEVER_STOP,
                    )
                    .unwrap();
                    let mut expected = read_opencode_page_with_options(
                        &store.path,
                        since,
                        options,
                        limit,
                        &NEVER_STOP,
                    )
                    .unwrap();
                    expected.cost = walked.cost;
                    assert_eq!(walked, expected, "{change}: {since:?}, limit {limit}");
                }
            }
        }
    }

    #[test]
    fn a_page_from_the_list_equals_a_page_from_the_table() {
        for tie in [1, 7, 60] {
            let store = Store::new(500, tie);
            let mut list = None;
            let mut page = store.page(None, 50, &mut list);
            let mut from_list = 0;
            while page.consumed_ordinal < page.high_water_ordinal {
                let since = cursor(&page);
                from_list += usize::from(list.is_some());
                page = store.page(Some(&since), 50, &mut list);
                let mut scanned = read_opencode_page_with_options(
                    &store.path,
                    Some(&since),
                    OPTIONS,
                    50,
                    &NEVER_STOP,
                )
                .unwrap();
                assert!(page.sessions_created.contains_key("session"));
                scanned.cost = page.cost;
                assert_eq!(page, scanned, "tie {tie}");
            }
            assert!(from_list > 2, "tie {tie}: {from_list}");
        }
    }

    /// The cursor holds only a time, so a page that ended between two rows
    /// with one time would leave the second one behind.
    #[test]
    fn rows_with_one_update_time_stay_on_one_page() {
        let store = Store::new(500, 7);
        let mut list = None;
        let first = store.page(None, 50, &mut list);
        let second = store.page(Some(&cursor(&first)), 50, &mut list);
        assert_eq!(second.cost.fullscan_steps, 0, "read from the list");
        let last = second.messages.last().unwrap();
        let tied: i64 = store
            .connection
            .query_row(
                "SELECT COUNT(*) FROM message WHERE time_updated=?1",
                [last.updated_at_ms],
                |row| row.get(0),
            )
            .unwrap();
        let read = second
            .messages
            .iter()
            .filter(|message| message.updated_at_ms == last.updated_at_ms)
            .count();
        assert_eq!((i64::try_from(read).unwrap(), tied), (7, 7));
        assert_eq!(second.consumed_ordinal, last.updated_at_ms);
    }

    #[test]
    fn a_row_changed_after_it_was_listed_is_read_later_in_its_new_state() {
        let store = Store::new(300, 1);
        let mut list = None;
        let first = store.page(None, 50, &mut list);
        store.write(&format!(
            "UPDATE message SET time_updated={},data=json_set(data,'$.tokens.output',9999)
             WHERE rowid=60;
             DELETE FROM message WHERE rowid=61;",
            NOW - 1
        ));
        let second = store.page(Some(&cursor(&first)), 50, &mut list);
        assert_eq!(second.cost.fullscan_steps, 0, "read from the list");
        assert!(!outputs(&second)
            .iter()
            .any(|output| [60, 61, 9_999].contains(output)));
        let mut read = outputs(&first);
        read.extend(finish(&store, second, 50, &mut list));
        assert!(read.contains(&9_999), "the change was lost");
        assert!(!read.contains(&60), "the old state was read");
    }

    /// Each of these can hide a row from its list entry. The list is dropped
    /// and the pass still reads every call.
    #[test]
    fn a_store_the_list_no_longer_describes_is_read_from_the_table() {
        let late = NOW - 100_000;
        for (change, added) in [
            (
                // The rowids of all rows move by one.
                "CREATE TABLE rebuilt (id TEXT PRIMARY KEY, session_id TEXT NOT NULL,
                     time_created INTEGER NOT NULL, time_updated INTEGER NOT NULL, data TEXT NOT NULL);
                 INSERT INTO rebuilt(rowid,id,session_id,time_created,time_updated,data)
                     SELECT rowid+1,* FROM message;
                 DROP TABLE message; ALTER TABLE rebuilt RENAME TO message;"
                    .to_string(),
                None,
            ),
            ("VACUUM".to_string(), None),
            (
                // A row with an update time inside the listed range.
                "INSERT INTO message SELECT 'copied',session_id,time_created,1200,
                     json_set(data,'$.tokens.output',9999) FROM message WHERE rowid=250"
                    .to_string(),
                Some(9_999),
            ),
            (
                format!(
                    "UPDATE message SET time_updated=1220,data=json_set(data,'$.tokens.output',9999)
                     WHERE rowid=60; UPDATE message SET time_updated={late} WHERE rowid=300"
                ),
                Some(9_999),
            ),
        ] {
            let store = Store::new(300, 1);
            let mut list = None;
            let first = store.page(None, 50, &mut list);
            assert!(list.is_some());
            store.write(&change);
            let second = store.page(Some(&cursor(&first)), 50, &mut list);
            assert!(second.cost.fullscan_steps > 0, "{change}: used the list");
            let mut read = outputs(&first);
            read.extend(finish(&store, second, 50, &mut list));
            // A page starts with the rows at its cursor's own time.
            read.sort_unstable();
            read.dedup();
            let expected = (1..=300)
                .filter(|output| added.is_none() || *output != 60 || change.contains("INSERT"))
                .chain(added)
                .collect::<Vec<_>>();
            assert_eq!(read, expected, "{change}");
        }
    }

    /// A first message that was deleted or preceded starts the pass over, as
    /// it does for an ordinary page.
    #[test]
    fn a_new_oldest_message_starts_the_pass_over() {
        for change in [
            "DELETE FROM message WHERE rowid=1",
            "INSERT INTO message SELECT 'older',session_id,1,1799999999999,data FROM message
             WHERE rowid=9",
        ] {
            let store = Store::new(300, 1);
            let mut list = None;
            let first = store.page(None, 50, &mut list);
            store.write(change);
            let second = store.page(Some(&cursor(&first)), 50, &mut list);
            assert_ne!(second.lineage, first.lineage, "{change}");
            assert!(second.consumed_ordinal <= first.consumed_ordinal + 1);
        }
    }

    /// A writer can store a time from before it waited for its write lock.
    /// Rows of the last minute are therefore not listed.
    #[test]
    fn rows_that_a_late_commit_could_still_precede_are_not_listed() {
        let store = Store::new(300, 1);
        store.write(&format!(
            "UPDATE message SET time_updated={}+rowid WHERE rowid>250",
            NOW - 10_000
        ));
        let mut list = None;
        let first = store.page(None, 50, &mut list);
        let listed = list.as_ref().unwrap().rows.len();
        // An answer from the first page is completed late.
        store.write(&format!(
            "UPDATE message SET time_updated={},data=json_set(data,'$.tokens.output',9999)
             WHERE rowid=5",
            NOW - 9_900
        ));
        let page = store.page(Some(&cursor(&first)), 50, &mut list);
        assert_eq!(page.cost.fullscan_steps, 0, "read from the list");
        assert!(
            finish(&store, page, 50, &mut list).contains(&9_999),
            "the late change was lost"
        );
        assert_eq!(listed, 250);
    }
}
