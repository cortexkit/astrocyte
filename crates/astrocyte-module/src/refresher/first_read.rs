//! Work that continues between full ticks: history no source has read yet, and
//! pricing that ended at a limit.
//!
//! A full tick reads one page per source. A new store with a million calls
//! needs hundreds of pages, so at one page per tick it would take hours to do
//! minutes of work. Here the pages follow each other between ticks. The
//! refresher has one thread, so each page is one short piece, and every piece
//! is followed by a rest at least as long as the piece took. The fast lane,
//! quota events and the other work between ticks run during the rest.

use super::*;

/// Facts per piece for producers, and per pull of the fast lane. A full tick's
/// page of 10,000 can take much longer than the two seconds a piece may last.
pub(super) const PRODUCER_PIECE_LIMIT: u32 = 2_000;

/// The turn after the last source and producer belongs to pricing.
enum Turn<'a> {
    Source(&'a dyn harness_drain::HarnessSource),
    Producer(&'a Producer),
    Pricing,
}

impl Turn<'_> {
    fn key(&self) -> &str {
        match self {
            Self::Source(source) => source.source_key(),
            Self::Producer(producer) => &producer.source_key,
            Self::Pricing => "pricing",
        }
    }
}

/// Decides when the next piece runs and whose it is.
#[derive(Default)]
pub(super) struct FirstRead {
    /// The clock time before which no piece starts.
    rest_until: Duration,
    /// Where the search for the next turn starts, so that every source with
    /// unread history gets its turn however much another one has left.
    next_turn: usize,
    /// Sources whose last drain failed. They wait for the next full tick.
    failed: Vec<String>,
}

impl FirstRead {
    /// Start the wait after a full tick. `failed` names the sources whose
    /// drain failed in it.
    pub(super) fn after_tick(&mut self, failed: Vec<String>) {
        self.failed = failed;
    }

    /// Run the next piece if one is waiting and the rest after the last one is
    /// over. With nothing unread this only asks each source for a flag it
    /// keeps in memory.
    #[allow(clippy::too_many_arguments)]
    pub(super) fn step(
        &mut self,
        state: &SharedState,
        producers: &[Producer],
        sources: &FileSources,
        pricing: &mut PricingWalk,
        catalog_pending: bool,
        stop: &AtomicBool,
        elapsed: &impl Fn() -> Duration,
    ) {
        if stop.load(Ordering::Relaxed) || elapsed() < self.rest_until {
            return;
        }
        let turns = sources
            .all()
            .map(Turn::Source)
            .chain(producers.iter().map(Turn::Producer))
            .chain(std::iter::once(Turn::Pricing))
            .enumerate();
        let mut earlier = None;
        let mut chosen = None;
        for (index, turn) in turns {
            if !self.waiting(state, &turn, pricing, catalog_pending) {
                continue;
            }
            if index >= self.next_turn {
                chosen = Some((index, turn));
                break;
            }
            earlier.get_or_insert((index, turn));
        }
        let Some((index, turn)) = chosen.or(earlier) else {
            return;
        };
        let started = elapsed();
        let read = match &turn {
            Turn::Source(source) => drain_harness(state, *source, stop),
            Turn::Producer(producer) => {
                drain_producer(state, producer, PRODUCER_PIECE_LIMIT) != ProducerDrain::Failed
            }
            Turn::Pricing => {
                continue_pricing(state, stop, pricing);
                true
            }
        };
        if !read {
            self.failed.push(turn.key().to_owned());
        }
        self.next_turn = index + 1;
        let ended = elapsed();
        self.rest_until = ended.saturating_add(ended.saturating_sub(started));
    }

    fn waiting(
        &self,
        state: &SharedState,
        turn: &Turn<'_>,
        pricing: &PricingWalk,
        catalog_pending: bool,
    ) -> bool {
        let unread = match turn {
            Turn::Source(source) => source.has_unread_history(),
            Turn::Producer(producer) => producer.client.has_unread_history(),
            Turn::Pricing => {
                #[cfg(any(test, feature = "test-support"))]
                if state.pricing_pass_held() {
                    return false;
                }
                return pricing.has_more() && !catalog_pending;
            }
        };
        unread
            && !self.failed.iter().any(|key| key == turn.key())
            && state
                .desired_config()
                .harness_ingest
                .ingests(ingest_key(turn.key()))
    }
}
