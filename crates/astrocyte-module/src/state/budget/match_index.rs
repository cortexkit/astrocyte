use std::collections::BTreeMap;

use astrocyte_core::budget_holds::{MatchedByRequest, MatchedSpend, ReservationMatches};
use rusqlite::Connection;

#[derive(Clone, Copy, Debug, Default)]
pub(super) struct LinkCounts {
    links: i64,
    metered: i64,
}

impl LinkCounts {
    fn apply(self, delta: &LinkDelta) -> Option<Self> {
        let links = self.links.checked_add(delta.links)?;
        let metered = self.metered.checked_add(delta.metered)?;
        (0..=links)
            .contains(&metered)
            .then_some(Self { links, metered })
    }
}

#[derive(Debug)]
pub(super) struct LinkDelta {
    request: String,
    links: i64,
    metered: i64,
    removals: i64,
}

#[derive(Default)]
struct RequestMatch {
    counts: LinkCounts,
    amount: Option<MatchedSpend>,
    // An announced link in a committed write whose marks could not be read.
    unproved_link: bool,
}

#[derive(Debug, PartialEq, Eq)]
pub(super) enum MatchState {
    Matched,
    Unknown,
    Unrecorded,
}

#[derive(Default)]
pub(super) struct MatchIndex {
    requests: BTreeMap<String, RequestMatch>,
    // Only the current writer has announcements. Values are metered removals,
    // not net changes: an insertion is not evidence before settlement.
    pending: BTreeMap<String, i64>,
    write_unsettled: bool,
    unread: bool,
    repair: bool,
    refresh_owed: bool,
    generation: u64,
    pass_succeeded: bool,
}

#[derive(Clone, Copy)]
pub(super) struct MatchRead {
    generation: u64,
    settled: bool,
    pub(super) refresh: bool,
    pub(super) rebuild_hours: bool,
}

impl ReservationMatches for MatchIndex {
    fn get(&self, request_id: &str) -> Option<&MatchedSpend> {
        Self::get(self, request_id)
    }
}

impl MatchIndex {
    pub(super) fn get(&self, request_id: &str) -> Option<&MatchedSpend> {
        self.requests.get(request_id)?.amount.as_ref()
    }

    pub(super) fn contains_key(&self, request_id: &str) -> bool {
        self.get(request_id).is_some()
    }

    pub(super) fn remove(&mut self, request_id: &str) {
        if let Some(entry) = self.requests.get_mut(request_id) {
            entry.amount = None;
            self.remove_empty(request_id);
        }
    }

    pub(super) fn replace_amounts(&mut self, mut matched: MatchedByRequest) {
        self.requests.retain(|id, entry| {
            entry.amount = matched.remove(id);
            entry.counts.links != 0 || entry.unproved_link || entry.amount.is_some()
        });
        for (id, amount) in matched {
            self.requests.entry(id).or_default().amount = Some(amount);
        }
    }

    pub(super) fn replace_counts(&mut self, mut counts: BTreeMap<String, LinkCounts>) {
        self.requests.retain(|id, entry| {
            entry.counts = counts.remove(id).unwrap_or_default();
            entry.unproved_link = false;
            entry.counts.links != 0 || entry.amount.is_some()
        });
        for (id, counts) in counts {
            self.requests.entry(id).or_default().counts = counts;
        }
    }

    fn remove_empty(&mut self, id: &str) {
        if self.requests.get(id).is_some_and(|entry| {
            entry.counts.links == 0 && !entry.unproved_link && entry.amount.is_none()
        }) {
            self.requests.remove(id);
        }
    }

    /// Evidence of a committed metered call. Unrecorded does not prove that
    /// no call was sent, only that no link to one has been recorded yet.
    pub(super) fn state(&self, id: &str) -> MatchState {
        let removal = self.pending.get(id);
        if self.repair_needed() {
            MatchState::Unknown
        } else if self
            .requests
            .get(id)
            .is_some_and(|entry| entry.counts.metered > removal.copied().unwrap_or_default())
        {
            MatchState::Matched
        } else if removal.is_some() || !self.pass_succeeded {
            MatchState::Unknown
        } else {
            MatchState::Unrecorded
        }
    }

    /// A known or announced link, regardless of charge basis. An announced
    /// link may still roll back, or need a repair read to establish its state.
    pub(super) fn known_link(&self, id: &str) -> bool {
        self.pending.contains_key(id)
            || self
                .requests
                .get(id)
                .is_some_and(|entry| entry.counts.links != 0 || entry.unproved_link)
    }

    /// Whether a call that costs money may belong to this request. A run can have
    /// calls that its subscription covers; they name the same request, but nothing
    /// was reserved for them.
    pub(super) fn may_have_spent(&self, id: &str) -> bool {
        self.known_link(id) && self.state(id) != MatchState::Unrecorded
    }

    pub(super) fn repair_needed(&self) -> bool {
        self.repair || self.unread
    }

    pub(super) fn pass_succeeded(&self) -> bool {
        self.pass_succeeded
    }

    fn advance_generation(&mut self) {
        self.generation = self
            .generation
            .checked_add(1)
            .expect("match generation exhausted");
    }

    pub(super) fn announce_link(&mut self, id: &str) {
        self.announce_write();
        self.pending.entry(id.to_owned()).or_default();
    }

    fn announce_write(&mut self) {
        if !self.write_unsettled {
            self.advance_generation();
            self.write_unsettled = true;
        }
    }

    pub(super) fn announce_marks(&mut self, deltas: &[LinkDelta], unread: bool, hours: bool) {
        if unread || hours || !deltas.is_empty() {
            self.announce_write();
        }
        self.unread = unread;
        for delta in deltas {
            self.pending.insert(delta.request.clone(), delta.removals);
        }
    }

    /// Returns whether another pass needs to read the grouped link counts,
    /// and the first request with inconsistent marks, if there was one.
    pub(super) fn settle(&mut self, committed: Option<Vec<LinkDelta>>) -> (bool, Option<String>) {
        if !self.write_unsettled {
            return (false, None);
        }
        self.advance_generation();
        self.write_unsettled = false;
        let pending = std::mem::take(&mut self.pending);
        let unread = std::mem::take(&mut self.unread);
        let Some(deltas) = committed else {
            return (self.refresh_owed || self.repair, None);
        };
        let mut inconsistent = None;
        for delta in deltas {
            let entry = self.requests.entry(delta.request.clone()).or_default();
            if let Some(counts) = entry.counts.apply(&delta) {
                entry.counts = counts;
            } else {
                inconsistent.get_or_insert_with(|| delta.request.clone());
            }
            self.remove_empty(&delta.request);
        }
        let repair = unread || inconsistent.is_some();
        if repair {
            for id in pending.into_keys() {
                self.requests.entry(id).or_default().unproved_link = true;
            }
            self.repair = true;
        }
        (self.refresh_owed || repair, inconsistent)
    }

    pub(super) fn begin_read(&self, refresh: bool) -> MatchRead {
        MatchRead {
            generation: self.generation,
            settled: !self.write_unsettled,
            refresh: refresh || self.refresh_owed || self.repair_needed(),
            rebuild_hours: self.repair_needed(),
        }
    }

    /// Also used immediately after the first SQLite read pins its snapshot.
    /// The generation includes marks for hours whose owners or links changed
    /// without advancing a stored revision.
    pub(super) fn matches_snapshot(&self, read: MatchRead) -> bool {
        read.settled && !self.write_unsettled && read.generation == self.generation
    }

    /// An overlapping write can be either inside the snapshot or outside it.
    /// Never replace counts with that snapshot and then apply its delta again.
    pub(super) fn publish_read(
        &mut self,
        read: MatchRead,
        counts: Option<BTreeMap<String, LinkCounts>>,
    ) -> bool {
        self.pass_succeeded = true;
        if !read.refresh {
            return false;
        }
        if self.matches_snapshot(read) {
            if let Some(counts) = counts {
                self.replace_counts(counts);
                self.repair = false;
                self.refresh_owed = false;
                return false;
            }
        }
        self.refresh_owed = true;
        // A writer still in flight will wake a pass when it settles.
        !self.write_unsettled
    }

    pub(super) fn pass_failed(&mut self, refresh: bool) {
        self.pass_succeeded = false;
        self.refresh_owed |= refresh;
    }
}

pub(super) fn read_counts(conn: &Connection) -> rusqlite::Result<BTreeMap<String, LinkCounts>> {
    conn.prepare_cached(
        "SELECT l.request_id, count(*), count(CASE WHEN e.charge_basis='metered_api' THEN 1 END)
         FROM budget_event_link l JOIN usage_event e ON e.event_key=l.event_id
         GROUP BY l.request_id",
    )?
    .query_map([], |row| {
        Ok((
            row.get(0)?,
            LinkCounts {
                links: row.get(1)?,
                metered: row.get(2)?,
            },
        ))
    })?
    .collect()
}

pub(super) fn install_link_marks(conn: &Connection) -> rusqlite::Result<()> {
    // Keep the first state and the final state of each link in the transaction.
    // Only a metered link already committed and absent at the end can take
    // away match evidence. Intermediate changes cannot remove it twice.
    let update = "ON CONFLICT(event_id,request_id) DO UPDATE SET
                  new_link=excluded.new_link, new_metered=excluded.new_metered";
    conn.execute_batch(&format!(
        "CREATE TEMP TABLE budget_link_marks (
            event_id INTEGER NOT NULL, request_id TEXT NOT NULL,
            old_link INTEGER NOT NULL, new_link INTEGER NOT NULL,
            old_metered INTEGER NOT NULL, new_metered INTEGER NOT NULL,
            PRIMARY KEY(event_id,request_id)
         ) WITHOUT ROWID;
         CREATE TEMP TRIGGER budget_link_insert AFTER INSERT ON main.budget_event_link BEGIN
             INSERT INTO budget_link_marks
             SELECT NEW.event_id, NEW.request_id, 0, 1, 0, (e.charge_basis='metered_api')
             FROM usage_event e WHERE e.event_key=NEW.event_id
             {update};
         END;
         CREATE TEMP TRIGGER budget_link_delete AFTER DELETE ON main.budget_event_link BEGIN
             INSERT INTO budget_link_marks
             SELECT OLD.event_id, OLD.request_id, 1, 0, (e.charge_basis='metered_api'), 0
             FROM usage_event e WHERE e.event_key=OLD.event_id
             {update};
         END;
         CREATE TEMP TRIGGER budget_link_basis AFTER UPDATE OF charge_basis ON main.usage_event
         WHEN (NEW.charge_basis='metered_api') <> (OLD.charge_basis='metered_api') BEGIN
             INSERT INTO budget_link_marks
             SELECT l.event_id, l.request_id, 1, 1, (OLD.charge_basis='metered_api'),
                    (NEW.charge_basis='metered_api')
             FROM budget_event_link l WHERE l.event_id=NEW.event_key
             {update};
         END;",
    ))
}

pub(super) fn clear_link_marks(conn: &Connection) -> rusqlite::Result<()> {
    conn.prepare_cached("DELETE FROM temp.budget_link_marks")?
        .execute([])?;
    Ok(())
}

pub(super) fn take_link_marks(conn: &Connection) -> rusqlite::Result<Vec<LinkDelta>> {
    let deltas = conn
        .prepare_cached(
            "SELECT request_id, sum(new_link-old_link), sum(new_metered-old_metered),
                    count(CASE WHEN old_metered=1 AND new_metered=0 THEN 1 END)
         FROM temp.budget_link_marks GROUP BY request_id",
        )?
        .query_map([], |row| {
            Ok(LinkDelta {
                request: row.get(0)?,
                links: row.get(1)?,
                metered: row.get(2)?,
                removals: row.get(3)?,
            })
        })?
        .collect::<rusqlite::Result<_>>()?;
    clear_link_marks(conn)?;
    Ok(deltas)
}
