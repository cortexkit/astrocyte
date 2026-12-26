//! How far one OpenCode store was read. The position is one row of
//! `opencode_position`, written as a whole, so after a crash the reader goes on
//! from a state in which everything fitted together. It then reads the last few
//! rows again, and they come back as the calls that are recorded already.

use std::collections::BTreeMap;

use astrocyte_readers::sessions::opencode_rows::{Anchor, Continuity, Layout, OpenCall, StoreRead};
use rusqlite::{params, OptionalExtension, Transaction};

use super::opencode_follow::StoreHome;

pub(super) const HOUR_MS: i64 = 60 * 60 * 1_000;
pub(super) const DAY_MS: i64 = 24 * HOUR_MS;
/// How long a call that isn't final is looked up again.
pub(super) const OPEN_DAYS_MS: i64 = 7 * DAY_MS;
/// How many of those calls are kept. When there are more, the oldest go.
pub(super) const OPEN_CAP: usize = 4_096;
/// How many of the rows read last belong to the first second look, since they can
/// have been written while the first read ran.
const LOOK_BACK_ROWS: i64 = 2_000;

/// Raise a layout's version when the program begins to read something from old rows
/// that it didn't read before. Every store with that layout is then read once more.
const fn reader_version(layout: Layout) -> i64 {
    match layout {
        Layout::V1 | Layout::V2 => 1,
    }
}

const fn layout_name(layout: Layout) -> &'static str {
    match layout {
        Layout::V1 => "opencode-1",
        Layout::V2 => "opencode-2",
    }
}

/// A call that was read and isn't recorded yet.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct OpenRow {
    pub rowid: i64,
    /// Not later than the row's last change, so that a call whose process died long
    /// before the first read isn't waited for.
    pub first_seen_ms: i64,
}

pub(super) type OpenRows = BTreeMap<String, OpenRow>;

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(super) struct Position {
    /// Every row at or below was read.
    pub read_rowid: i64,
    pub anchors: Vec<Anchor>,
    pub open: OpenRows,
    /// The rows after the first through the second are due for their second look.
    pub look_from: i64,
    pub look_through: i64,
    /// `None` until the store was read to its end once.
    pub looked_at_ms: Option<i64>,
    /// The old sweep mark did not account for quiet tools.
    pub rewind_sleeping_tools: bool,
}

impl Position {
    /// `None` for a store that was never read. A position of an older reader
    /// version starts over, keeping its open calls.
    pub(super) fn load(
        connection: &rusqlite::Connection,
        home: &StoreHome,
        layout: Layout,
    ) -> Result<Option<Self>, String> {
        let row = connection
            .query_row(
                "SELECT read_rowid,anchors,open,look_from,look_through,looked_at_ms,reader_version,
                        rewind_sleeping_tools
                 FROM opencode_position WHERE source_key=?1 AND store_path=?2 AND layout=?3",
                params![home.source_key(), home.store_path(), layout_name(layout)],
                |row| {
                    Ok((
                        Self {
                            read_rowid: row.get(0)?,
                            anchors: Vec::new(),
                            open: OpenRows::new(),
                            look_from: row.get(3)?,
                            look_through: row.get(4)?,
                            looked_at_ms: row.get(5)?,
                            rewind_sleeping_tools: row.get(7)?,
                        },
                        row.get::<_, String>(1)?,
                        row.get::<_, String>(2)?,
                        row.get::<_, i64>(6)?,
                    ))
                },
            )
            .optional()
            .map_err(|error| format!("read an OpenCode position: {error}"))?;
        let Some((position, anchors, open, version)) = row else {
            return Ok(None);
        };
        let unreadable = |error| format!("decode an OpenCode position: {error}");
        let open: BTreeMap<String, (i64, i64)> = serde_json::from_str(&open).map_err(unreadable)?;
        let open = open
            .into_iter()
            .map(|(id, (rowid, first_seen_ms))| {
                let row = OpenRow {
                    rowid,
                    first_seen_ms,
                };
                (id, row)
            })
            .collect();
        if version < reader_version(layout) {
            return Ok(Some(Self {
                open,
                rewind_sleeping_tools: position.rewind_sleeping_tools,
                ..Self::default()
            }));
        }
        let anchors: Vec<(i64, String)> = serde_json::from_str(&anchors).map_err(unreadable)?;
        Ok(Some(Self {
            anchors: anchors
                .into_iter()
                .map(|(rowid, message_id)| Anchor { rowid, message_id })
                .collect(),
            open,
            ..position
        }))
    }

    /// `held` are the calls that wait for their payer record. The queue that holds
    /// them lives in memory only, so a restart has to find them in the store again.
    pub(super) fn save_in_tx(
        &self,
        tx: &Transaction<'_>,
        home: &StoreHome,
        layout: Layout,
        held: &OpenRows,
    ) -> Result<(), String> {
        let encode = |error| format!("encode an OpenCode position: {error}");
        let anchors: Vec<(i64, &str)> = self
            .anchors
            .iter()
            .map(|anchor| (anchor.rowid, anchor.message_id.as_str()))
            .collect();
        let open: BTreeMap<&str, (i64, i64)> = self
            .open
            .iter()
            .chain(held)
            .map(|(id, row)| (id.as_str(), (row.rowid, row.first_seen_ms)))
            .collect();
        tx.prepare_cached(
            "INSERT OR REPLACE INTO opencode_position(source_key,store_path,layout,read_rowid,
               anchors,open,look_from,look_through,looked_at_ms,reader_version,rewind_sleeping_tools)
              VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11)",
        )
        .and_then(|mut statement| {
            statement.execute(params![
                home.source_key(),
                home.store_path(),
                layout_name(layout),
                self.read_rowid,
                serde_json::to_string(&anchors).map_err(to_sql)?,
                serde_json::to_string(&open).map_err(to_sql)?,
                self.look_from,
                self.look_through,
                self.looked_at_ms,
                reader_version(layout),
                self.rewind_sleeping_tools,
            ])
        })
        .map(|_| ())
        .map_err(|error| encode(error.to_string()))
    }

    /// Take over how far `read` came and what it says about the store. The second
    /// look only ever covers rows that were read before it, so where rows are read
    /// again it starts over, too.
    /// Returns whether this read was the end of the first one.
    pub(super) fn advance(&mut self, read: &StoreRead, now: i64) -> bool {
        self.anchors =
            astrocyte_readers::sessions::opencode_rows::next_anchors(&self.anchors, read);
        self.read_rowid = read.read_rowid;
        self.rewind_sleeping_tools = false;
        match read.continuity {
            Continuity::Same => {}
            Continuity::TopDeleted => {
                self.look_through = self.look_through.min(read.start);
                self.look_from = self.look_from.min(read.start);
            }
            Continuity::Renumbered | Continuity::Unknown => {
                self.look_from = 0;
                self.look_through = 0;
                self.looked_at_ms = None;
            }
        }
        // A time ahead of a clock that was set back would put the look off.
        self.looked_at_ms = self.looked_at_ms.map(|at| at.min(now));
        let first_ended = self.looked_at_ms.is_none() && read.read_rowid >= read.newest_rowid;
        if first_ended {
            self.look_from = self.read_rowid.saturating_sub(look_back_rows()).max(0);
            self.look_through = self.look_from;
            self.looked_at_ms = Some(now);
        }
        first_ended
    }

    /// The rows that are due for their second look, a day after the last one.
    pub(super) fn look_due(&self, now: i64) -> Option<(i64, i64)> {
        self.looked_at_ms
            .filter(|at| now.saturating_sub(*at) >= DAY_MS)
            .map(|_| (self.look_from, self.look_through))
    }

    /// Note how far a second look came. Returns whether it is complete; the next one
    /// then covers what was read since the last.
    pub(super) fn looked(&mut self, through: i64, now: i64) -> bool {
        self.look_from = through.min(self.look_through);
        if self.look_from < self.look_through {
            return false;
        }
        self.look_through = self.read_rowid.max(self.look_from);
        self.looked_at_ms = Some(now);
        true
    }

    /// Keep an open call, unless it was given up long ago. Returns whether it is
    /// new.
    pub(super) fn keep_open(&mut self, call: &OpenCall, now: i64) -> bool {
        let known = self.open.get(&call.message_id).copied();
        let row = OpenRow {
            rowid: call.rowid,
            first_seen_ms: known
                .map_or(call.updated_at_ms, |known| known.first_seen_ms)
                .min(now),
        };
        if !call.in_flight && now.saturating_sub(row.first_seen_ms) >= OPEN_DAYS_MS {
            self.open.remove(&call.message_id);
            return false;
        }
        self.open.insert(call.message_id.clone(), row);
        known.is_none()
    }

    /// Drop the calls that were waited for long enough, except the running ones, and
    /// the oldest beyond the limit. Returns the lowest and the highest rowid of
    /// running calls that had to go.
    pub(super) fn drop_old_open(
        &mut self,
        now: i64,
        running: impl Fn(&str) -> bool,
    ) -> Option<(i64, i64)> {
        self.open.retain(|id, row| {
            row.first_seen_ms = row.first_seen_ms.min(now);
            now.saturating_sub(row.first_seen_ms) < OPEN_DAYS_MS || running(id)
        });
        let excess = self.open.len().checked_sub(OPEN_CAP).filter(|n| *n > 0)?;
        let mut rows: Vec<_> = std::mem::take(&mut self.open)
            .into_iter()
            .map(|(id, row)| (running(&id), row.first_seen_ms, row.rowid, id))
            .collect();
        rows.sort_unstable();
        let kept = rows.split_off(excess);
        self.open
            .extend(kept.into_iter().map(|(_, first_seen_ms, rowid, id)| {
                let row = OpenRow {
                    rowid,
                    first_seen_ms,
                };
                (id, row)
            }));
        let gone = rows.into_iter().filter(|(running, ..)| *running);
        gone.map(|(_, _, rowid, _)| (rowid, rowid))
            .reduce(|(low, high), (rowid, _)| (low.min(rowid), high.max(rowid)))
    }

    /// Which open calls to look up now. A young one can end at any moment. After an
    /// hour only full ticks look, and after a day only one an hour.
    pub(super) fn lookups(&self, now: i64, full: bool, hourly: bool) -> Vec<(&str, i64)> {
        self.open
            .iter()
            .filter(|(_, row)| {
                let age = now.saturating_sub(row.first_seen_ms);
                age < HOUR_MS || (full && age < DAY_MS) || hourly
            })
            .map(|(id, row)| (id.as_str(), row.first_seen_ms))
            .collect()
    }
}

fn to_sql(error: serde_json::Error) -> rusqlite::Error {
    rusqlite::Error::ToSqlConversionFailure(Box::new(error))
}

#[cfg(test)]
thread_local! {
    static TEST_LOOK_BACK: std::cell::Cell<Option<i64>> = const { std::cell::Cell::new(None) };
}

#[cfg(test)]
pub(super) fn set_look_back_for_tests(rows: Option<i64>) {
    TEST_LOOK_BACK.with(|cell| cell.set(rows));
}

fn look_back_rows() -> i64 {
    #[cfg(test)]
    if let Some(rows) = TEST_LOOK_BACK.with(std::cell::Cell::get) {
        return rows;
    }
    LOOK_BACK_ROWS
}
