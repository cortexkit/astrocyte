//! When an OpenCode reader's next full pass over its store is due.
//!
//! OpenCode has no index on its update times, so a full pass walks the whole
//! message table, whatever changed. The tails record new and completed calls
//! without it. The pass is the safety net behind them: it finds what a tail
//! can't see, and only its start proves how far the store has been read. Its
//! interval therefore follows its cost.

use std::time::Duration;

use super::multiplier_stage::DAY_MS;

/// How long a store waits for its next pass, in multiples of the time the last
/// one spent reading: half a percent of the time.
const INTERVAL_PER_READING: u32 = 200;
/// How long passes may end without storing their cursor before the next one is
/// owed. A start reads every row again that was updated since the stored one.
const HELD_CURSOR_LIMIT_MS: i64 = 2 * DAY_MS;

/// Kept in memory only, so a reader starts with a pass that is due.
#[derive(Debug, Default)]
pub(crate) struct FullPassSchedule {
    completed: Option<CompletedPass>,
    running: Option<RunningPass>,
    /// When a pass first ended without storing its cursor, because a call was
    /// waiting for its payer record. Cleared by a pass that stores it.
    cursor_held_since: Option<i64>,
    /// A pass was asked for, whatever the interval says.
    required: bool,
}

#[derive(Debug, Clone, Copy)]
struct CompletedPass {
    started_at_ms: i64,
    ended_at_ms: i64,
    reading: Duration,
}

#[derive(Debug, Clone, Copy)]
struct RunningPass {
    started_at_ms: i64,
    reading: Duration,
}

impl FullPassSchedule {
    /// Whether a pass is due at `now_ms`. `shortest_ms` is the interval of a
    /// store that is cheap to read. It also applies while something is `owed`:
    /// a state in which only the next pass finds calls or completes what the
    /// last one left open.
    ///
    /// A new UTC day makes a pass due as well. The multiplier waits two hours
    /// for its sources to be read through midnight, and while calls are in
    /// flight only a pass that starts after midnight proves that. So no store
    /// waits longer than a day. A clock that went backwards doesn't postpone
    /// the pass until it has caught up.
    pub(crate) fn due(&self, now_ms: i64, shortest_ms: i64, owed: bool) -> bool {
        let Some(last) = self.completed.filter(|_| !self.required) else {
            return true;
        };
        let held_too_long = self
            .cursor_held_since
            .is_some_and(|since| now_ms.saturating_sub(since) >= HELD_CURSOR_LIMIT_MS);
        let interval_ms = if owed || held_too_long {
            shortest_ms
        } else {
            let costly = last.reading.saturating_mul(INTERVAL_PER_READING);
            i64::try_from(costly.as_millis())
                .unwrap_or(i64::MAX)
                .max(shortest_ms)
        };
        now_ms < last.ended_at_ms
            || now_ms.saturating_sub(last.ended_at_ms) >= interval_ms
            || now_ms.div_euclid(DAY_MS) != last.started_at_ms.div_euclid(DAY_MS)
    }

    /// Count a page that took `reading`. The first one after a completed pass
    /// starts the next pass. The rests between a pass's pages don't count.
    pub(crate) fn page_read(&mut self, now_ms: i64, reading: Duration) {
        let running = self.running.get_or_insert(RunningPass {
            started_at_ms: now_ms,
            reading: Duration::ZERO,
        });
        running.reading = running.reading.saturating_add(reading);
    }

    /// The running pass has reached the end of the store. `started_at_ms` says
    /// from when its rows were read, if the reader started over on the way.
    /// `cursor_stored` says whether the ledger holds the pass's cursor now.
    pub(crate) fn complete(
        &mut self,
        now_ms: i64,
        started_at_ms: Option<i64>,
        cursor_stored: bool,
    ) {
        let running = self.running.take().unwrap_or(RunningPass {
            started_at_ms: now_ms,
            reading: Duration::ZERO,
        });
        self.completed = Some(CompletedPass {
            started_at_ms: started_at_ms.unwrap_or(running.started_at_ms),
            ended_at_ms: now_ms,
            reading: running.reading,
        });
        self.cursor_held_since = if cursor_stored {
            None
        } else {
            self.cursor_held_since.or(Some(now_ms))
        };
        self.required = false;
    }

    /// Whether a pass has read a page and not ended yet.
    pub(crate) fn is_running(&self) -> bool {
        self.running.is_some()
    }

    /// Make a pass due now, or keep the running one going.
    pub(crate) fn require(&mut self) {
        self.required = true;
    }

    /// The running pass is given up; the next page starts another one.
    pub(crate) fn abandon(&mut self) {
        self.running = None;
    }

    /// Whether a pass has completed since the last `require`.
    pub(crate) fn is_complete(&self) -> bool {
        self.completed_at().is_some()
    }

    /// When the last pass ended, unless another was required since.
    pub(crate) fn completed_at(&self) -> Option<i64> {
        self.completed
            .filter(|_| !self.required)
            .map(|pass| pass.ended_at_ms)
    }

    /// When the last completed pass started.
    pub(crate) fn last_started_at(&self) -> Option<i64> {
        self.completed.map(|pass| pass.started_at_ms)
    }
}

/// The clock that measures reading. It never goes backwards.
#[cfg(not(test))]
pub(crate) fn read_clock() -> Duration {
    static ORIGIN: std::sync::OnceLock<std::time::Instant> = std::sync::OnceLock::new();
    ORIGIN.get_or_init(std::time::Instant::now).elapsed()
}

/// Tests set how long reading takes. Without that it takes no time.
#[cfg(test)]
pub(crate) fn read_clock() -> Duration {
    test_clock::read()
}

#[cfg(test)]
pub(crate) mod test_clock {
    use std::cell::Cell;
    use std::time::Duration;

    #[derive(Clone, Copy)]
    struct Clock {
        now: Duration,
        step: Duration,
        /// The clock advances at every `every`th read.
        every: u32,
        reads: u32,
    }

    thread_local! {
        static CLOCK: Cell<Clock> = const {
            Cell::new(Clock { now: Duration::ZERO, step: Duration::ZERO, every: 1, reads: 0 })
        };
    }

    /// Let this thread's clock advance by `step` whenever it is read. Reads
    /// stand for the work between them, so a page that checks its time limit
    /// often is a page that takes long.
    pub(crate) fn set_step(step: Duration) {
        set_step_every(step, 1);
    }

    pub(crate) fn set_step_every(step: Duration, every: u32) {
        CLOCK.with(|clock| {
            clock.set(Clock {
                step,
                every,
                ..clock.get()
            });
        });
    }

    pub(crate) fn step() -> Duration {
        CLOCK.with(Cell::get).step
    }

    /// The clock's time, without advancing it.
    pub(crate) fn now() -> Duration {
        CLOCK.with(Cell::get).now
    }

    pub(super) fn read() -> Duration {
        CLOCK.with(|cell| {
            let mut clock = cell.get();
            let read_at = clock.now;
            clock.reads = clock.reads.wrapping_add(1);
            if clock.reads.is_multiple_of(clock.every) {
                clock.now += clock.step;
            }
            cell.set(clock);
            read_at
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const HOUR: i64 = 60 * 60 * 1_000;
    /// The first minute of a UTC day.
    const MORNING: i64 = 1_000 * DAY_MS + 60_000;

    fn after_pass(started: i64, ended: i64, reading: Duration) -> FullPassSchedule {
        let mut schedule = FullPassSchedule::default();
        assert!(schedule.due(started, HOUR, false), "a start owes a pass");
        // The time between the two pages is a rest and doesn't count.
        schedule.page_read(started, reading / 4);
        schedule.page_read(ended, reading - reading / 4);
        schedule.complete(ended, None, true);
        schedule
    }

    #[test]
    fn the_interval_follows_what_the_last_pass_spent_reading() {
        for (reading, interval) in [
            (Duration::ZERO, HOUR),
            (Duration::from_secs(18), HOUR),
            (Duration::from_secs(36), 2 * HOUR),
            (Duration::from_secs(180), 10 * HOUR),
        ] {
            let schedule = after_pass(MORNING, MORNING + HOUR, reading);
            let due = MORNING + HOUR + interval;
            assert!(!schedule.due(due - 1, HOUR, false), "{reading:?}");
            assert!(schedule.due(due, HOUR, false), "{reading:?}");
        }
    }

    #[test]
    fn a_new_utc_day_makes_a_pass_due() {
        let evening = MORNING + 20 * HOUR;
        let midnight = 1_001 * DAY_MS;
        let costly = Duration::MAX;
        let schedule = after_pass(evening, evening, costly);
        assert!(!schedule.due(midnight - 1, HOUR, false));
        assert!(schedule.due(midnight, HOUR, false));
        // A pass that started before midnight doesn't prove the day, even if
        // it ended after.
        let schedule = after_pass(midnight - 1, midnight + 1, costly);
        assert!(schedule.due(midnight + 2, HOUR, false));
        // Unless the reader started over after midnight.
        let mut schedule = FullPassSchedule::default();
        schedule.page_read(midnight - 1, costly);
        schedule.complete(midnight + 1, Some(midnight), true);
        assert!(!schedule.due(midnight + 2, HOUR, false));
    }

    #[test]
    fn a_store_that_is_owed_a_pass_keeps_the_shortest_interval() {
        let schedule = after_pass(MORNING, MORNING, Duration::from_secs(1_000));
        assert!(!schedule.due(MORNING + HOUR, HOUR, false));
        assert!(!schedule.due(MORNING + HOUR - 1, HOUR, true));
        assert!(schedule.due(MORNING + HOUR, HOUR, true));
    }

    /// Calls can always be waiting for payer records in a busy store, so a held
    /// cursor alone doesn't bring the next pass forward. Its age does.
    #[test]
    fn a_cursor_held_for_two_days_keeps_the_pass_hourly_until_it_is_stored() {
        let costly = Duration::from_secs(1_000);
        let mut schedule = FullPassSchedule::default();
        let mut pass = |at: i64, stored: bool| {
            schedule.page_read(at, costly);
            schedule.complete(at, None, stored);
            schedule.due(at + HOUR, HOUR, false)
        };
        assert!(!pass(MORNING, false));
        assert!(!pass(MORNING + DAY_MS, false));
        assert!(pass(MORNING + 2 * DAY_MS, false));
        assert!(pass(MORNING + 2 * DAY_MS + HOUR, false));
        assert!(!pass(MORNING + 2 * DAY_MS + 2 * HOUR, true));
        assert!(!pass(MORNING + 3 * DAY_MS, false), "the age starts again");
    }

    #[test]
    fn a_clock_set_back_or_a_required_pass_is_due_at_once() {
        let mut schedule = after_pass(MORNING, MORNING + 5, Duration::from_secs(1_000));
        assert!(schedule.due(MORNING + 4, HOUR, false));
        assert!(!schedule.due(MORNING + 6, HOUR, false));
        assert_eq!(schedule.completed_at(), Some(MORNING + 5));
        schedule.require();
        assert!(schedule.due(MORNING + 6, HOUR, false));
        assert!(!schedule.is_complete());
        schedule.complete(MORNING + 6, None, true);
        assert!(schedule.is_complete());
    }

    #[test]
    fn an_abandoned_pass_counts_neither_its_start_nor_its_reading() {
        let mut schedule = FullPassSchedule::default();
        schedule.page_read(MORNING, Duration::from_secs(1_000));
        schedule.abandon();
        schedule.page_read(MORNING + 7, Duration::ZERO);
        schedule.complete(MORNING + 8, None, true);
        assert_eq!(schedule.last_started_at(), Some(MORNING + 7));
        assert!(schedule.due(MORNING + 8 + HOUR, HOUR, false));
    }
}
