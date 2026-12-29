use serde_json::json;

use super::*;
use crate::allowance::{day_fractions, parse_quantity, read_usage, DayFractions, UNIT_SCALE};
use crate::attribution::{append_aliases, commit_page, Page, Publisher};
use crate::budget_holds::{store, HoldIndex, HoldOwner, Increment};
use crate::budget_totals::{read_billed, read_priced};
use crate::ingest::{record_event_in_tx, DeliveryPath, EventRecordRequest, MeasurementInput};
use rusqlite::{OptionalExtension, Transaction};

mod restarts;
mod run_prices;

const MINUTE: i64 = 60_000;
const DAY: i64 = 24 * HOUR_MS;

fn at(text: &str) -> i64 {
    text.parse::<DateTime<chrono::Utc>>()
        .unwrap()
        .timestamp_millis()
}

struct Random(u64);

impl Random {
    fn below(&mut self, bound: u64) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        (self.0 >> 11) % bound
    }

    fn between(&mut self, low: i64, high: i64) -> i64 {
        low + i64::try_from(self.below(u64::try_from(high - low).unwrap())).unwrap()
    }

    fn one_in(&mut self, bound: u64) -> bool {
        self.below(bound) == 0
    }

    fn pick<'a, T: ?Sized>(&mut self, choices: &[&'a T]) -> &'a T {
        choices[usize::try_from(self.below(choices.len() as u64)).unwrap()]
    }

    fn maybe<'a>(&mut self, choices: &[&'a str]) -> Option<&'a str> {
        (!self.one_in(3)).then(|| self.pick(choices))
    }
}

struct Call<'a> {
    run: Option<&'a str>,
    session: Option<&'a str>,
    flow: Option<&'a str>,
    owner: Option<(&'a str, Option<&'a str>)>,
    paid_by: Option<&'a str>,
    selected: Option<&'a str>,
    basis: &'a str,
    measurements: Vec<MeasurementInput>,
}

fn measurement(role: &str, unit: &str, quantity: Option<(i64, i32)>) -> MeasurementInput {
    MeasurementInput {
        unit: unit.into(),
        quantity_units: quantity.map(|(units, _)| units),
        quantity_exponent: quantity.map(|(_, exponent)| exponent),
        ..crate::test_support::measurement(role, None)
    }
}

fn plain_call(run: &str) -> Call<'_> {
    Call {
        run: Some(run),
        session: None,
        flow: None,
        owner: None,
        paid_by: None,
        selected: None,
        basis: "metered_api",
        measurements: vec![measurement("input", "token", Some((1, 0)))],
    }
}

fn record(
    tx: &Transaction<'_>,
    reference: &str,
    call: &Call<'_>,
    occurred: Option<i64>,
    recorded: i64,
) -> i64 {
    record_with_origin(tx, reference, call, occurred, recorded, false)
}

fn record_with_origin(
    tx: &Transaction<'_>,
    reference: &str,
    call: &Call<'_>,
    occurred: Option<i64>,
    recorded: i64,
    unmanaged: bool,
) -> i64 {
    let mut request: EventRecordRequest = serde_json::from_value(json!({
        "producer":if unmanaged { "pi" } else { "push" }, "producer_ref":reference, "run_ref":call.run,
        "session":call.session, "auth_selection":call.selected,
        "charge_basis":call.basis, "occurred_at_ms":occurred, "measurements":call.measurements,
        "owner":call.owner.map(|(agent, project)| json!({"agent_id":agent,"project_id":project})),
    }))
    .unwrap();
    request.runner = (!unmanaged).then(|| "broca".into());
    request.flow_ref = call.flow.map(str::to_owned);
    request.resolved_credential = call.paid_by.map(str::to_owned);
    let id = record_event_in_tx(tx, &request, recorded, DeliveryPath::Pushed)
        .unwrap()
        .event_id;
    tx.query_row(
        "SELECT event_key FROM usage_event WHERE event_id=?1",
        [id],
        |row| row.get(0),
    )
    .unwrap()
}

/// Append one pricing generation the way `pricing::commit_reprice_in_tx` does:
/// the event header first, then a new head for each measurement `nanos` prices.
fn price(
    tx: &Transaction<'_>,
    event: i64,
    basis: &str,
    currency: &str,
    mut nanos: impl FnMut() -> Option<Option<i64>>,
) {
    let (generation, currency): (i64, String) = tx
        .query_row(
            "UPDATE usage_event SET pricing_generation=pricing_generation+1,charge_basis=?2,
                 currency=COALESCE(currency,?3)
             WHERE event_key=?1 RETURNING pricing_generation,currency",
            params![event, basis, currency],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .unwrap();
    let measurements: Vec<(String, String)> = tx
        .prepare_cached("SELECT role,unit FROM measurement WHERE event_key=?1 AND kind<>'observed'")
        .unwrap()
        .query_map([event], |row| Ok((row.get(0)?, row.get(1)?)))
        .unwrap()
        .collect::<rusqlite::Result<_>>()
        .unwrap();
    for (role, unit) in measurements {
        let Some(nanos) = nanos() else { continue };
        let (outcome, nanos) = match (basis, nanos) {
            ("subscription_included", _) => ("covered", Some(0)),
            ("metered_api", Some(nanos)) => ("priced", Some(nanos)),
            _ => ("unpriced", None),
        };
        tx.prepare_cached(
            "INSERT INTO priced_charge(event_key,role,unit,pricing_generation,outcome,charge_basis,
                 basis_covered,currency,charge_nanos,unpriced_reason,rate_units,rate_exponent,
                 floor_state,catalog_source,resolved_at_ms,catalog_entry,origin,recorded_at_ms,supersedes)
             VALUES (?1,?2,?3,?4,?5,?6,?5='covered',CASE WHEN ?5<>'unpriced' THEN ?7 END,?8,
                 CASE WHEN ?5='unpriced' THEN 'no_rate' END,
                 CASE WHEN ?5='priced' THEN 1 END,CASE WHEN ?5='priced' THEN 9 END,
                 CASE WHEN ?5='priced' THEN 'none' END,CASE WHEN ?5='priced' THEN 'fixture' END,
                 CASE WHEN ?5='priced' THEN 1 END,CASE WHEN ?5='priced' THEN '{}' END,'pricing_pass',1,
                 (SELECT max(charge_key) FROM priced_charge WHERE event_key=?1 AND role=?2 AND unit=?3))",
        )
        .unwrap()
        .execute(params![event, role, unit, generation, outcome, basis, currency, nanos])
        .unwrap();
    }
}

fn fact(tx: &Transaction<'_>, id: &str, subject: serde_json::Value, body: serde_json::Value) {
    let mut fact = json!({"fact_id":id, "subject":subject, "workload":"interactive",
        "effective_from_ms":1, "recorded_at_ms":1});
    fact.as_object_mut()
        .unwrap()
        .extend(body.as_object().unwrap().clone());
    let page = Page {
        facts: vec![fact],
        next: None,
        through: json!(id),
    };
    commit_page(tx, Publisher::Prefrontal, None, &page, 1).unwrap();
}

/// One simulated computer: its ledger, clock and settings, and the kept hours
/// under test.
struct World<'a> {
    tx: &'a Transaction<'a>,
    random: Random,
    spend: HourlySpend,
    /// Hours of writes that the kept hours don't know of yet.
    marked: BTreeSet<Hour>,
    now: i64,
    zone: Tz,
    /// Each allowance's unit, amount and the usage other computers report for it.
    allowances: BTreeMap<String, (&'static str, i128, i128)>,
    holds: HoldIndex,
    events: Vec<i64>,
    facts: Vec<(String, serde_json::Value)>,
    seen: Seen,
}

/// What the simulated histories reached, so the comparison cannot pass by only
/// ever comparing empty results.
#[derive(Debug, Default)]
struct Seen {
    hours_kept: usize,
    /// Hours a restart took over from the store, and those it read again
    /// although some were saved.
    hours_from_store: usize,
    hours_read_beside_saved: usize,
    /// Days whose billed share differs when each hour is rounded by itself.
    rounded: usize,
    matched: usize,
    unresolved: usize,
    /// Unresolved calls the month's count leaves out: kept ones of another
    /// month, and undated ones.
    unresolved_elsewhere: usize,
    unresolved_undated: usize,
    owners: usize,
    linked_usage: usize,
    reservations: usize,
    rolled_back: usize,
}

const RUNS: &[&str] = &["run-a", "run-b", "run-c"];
const SESSIONS: &[&str] = &["session-a", "session-b", "session-c"];
const FLOWS: &[&str] = &["flow-a", "flow-b"];
const KEYS: &[&str] = &["key-a", "key-b", "key-c"];
const REQUESTS: &[&str] = &["request-a", "request-b", "request-c", "request-d"];
const UNITS: &[&str] = &["usd", "token", "request"];
const ZONES: &[&str] = &[
    "UTC",
    "Europe/Madrid",
    "America/New_York",
    "Asia/Kolkata",
    "Asia/Kathmandu",
    "Australia/Lord_Howe",
    "America/Havana",
];
const STARTS: &[&str] = &[
    "2026-03-08T04:20:00Z",
    "2026-03-29T00:40:00Z",
    "2026-03-31T21:50:00Z",
    "2026-04-04T14:45:00Z",
    "2026-10-03T15:10:00Z",
    "2026-10-25T00:30:00Z",
    "2026-10-31T18:20:00Z",
    "2026-11-01T04:30:00Z",
    "2026-12-31T23:30:00Z",
    "2027-02-10T12:00:00Z",
];

impl World<'_> {
    fn allowance(&mut self) -> (&'static str, i128, i128) {
        let unit = self.random.pick(UNITS);
        let amount = parse_quantity(self.random.pick(&["0.000001", "3", "7", "40"]), 9).unwrap();
        let elsewhere = i128::from(self.random.below(3)) * 333_333_333;
        (unit, amount, elsewhere)
    }

    fn new_call(&mut self) {
        let mut measurements = vec![measurement("input", "token", self.quantity())];
        if self.random.one_in(2) {
            measurements.push(measurement("request", "request", self.quantity()));
        }
        if self.random.one_in(4) {
            measurements.push(MeasurementInput {
                kind: "observed".into(),
                ..measurement("total", "token", Some((9, 0)))
            });
        }
        let owner = self.random.one_in(4).then(|| {
            let agent = self.random.pick(&["stamped-a", "stamped-b"]);
            (agent, self.random.maybe(&["stamped-project"]))
        });
        let call = Call {
            run: self.random.maybe(RUNS),
            session: self.random.maybe(SESSIONS),
            flow: self.random.maybe(FLOWS),
            owner,
            paid_by: self.random.maybe(KEYS),
            selected: self.random.maybe(KEYS),
            basis: self
                .random
                .pick(&["metered_api", "metered_api", "metered_api", "unknown"]),
            measurements,
        };
        let distance =
            self.random
                .pick(&[&MINUTE, &(5 * HOUR_MS), &(12 * HOUR_MS), &DAY, &(33 * DAY)]);
        let mut moment = self.now - self.random.between(0, *distance);
        if self.random.one_in(12) {
            moment = self.now + self.random.between(0, 2 * DAY);
        }
        let dated = !self.random.one_in(6);
        let recorded = if dated { self.now } else { moment };
        let reference = format!("call-{}", self.events.len());
        let event = record(
            self.tx,
            &reference,
            &call,
            dated.then_some(moment),
            recorded,
        );
        self.events.push(event);
        if self.random.one_in(3) {
            self.link(event);
        }
        if self.random.one_in(4) {
            self.caller(event);
        }
        if !self.random.one_in(4) {
            self.reprice(event);
        }
    }

    fn quantity(&mut self) -> Option<(i64, i32)> {
        let exponent = self.random.pick(&[&0, &0, &-3]);
        (!self.random.one_in(8)).then(|| (self.random.between(0, 5), *exponent))
    }

    fn link(&mut self, event: i64) {
        let owner = HoldOwner {
            agent_id: self.random.maybe(&["linked-agent"]).map(str::to_owned),
            project_id: self.random.maybe(&["linked-project"]).map(str::to_owned),
            credential_id: self.random.maybe(KEYS).map(str::to_owned),
        };
        let known = "SELECT 1 FROM budget_event_link WHERE event_id=?1";
        if self.missing(known, event) {
            let request = self.random.pick(REQUESTS);
            store::save_link(self.tx, event, request, &owner, self.now).unwrap();
        }
    }

    /// Evidence of the caller that can arrive after the call.
    fn caller(&mut self, event: i64) {
        let agent = self.random.maybe(&["runner-agent"]);
        let (sql, known, run, flow) = match self.random.below(3) {
            0 => (
                "INSERT INTO budget_event_stamp(event_id,agent_id,project_id,budget_request_id)
                 VALUES (?1,?2,'late-project',COALESCE(?3,?4))",
                "SELECT 1 FROM budget_event_stamp WHERE event_id=?1",
                None,
                None,
            ),
            1 => (
                "INSERT INTO media_caller(event_key,agent_id,device)
                 VALUES (?1,COALESCE(?2,?3,?4,'media-agent'),NULL)",
                "SELECT 1 FROM media_caller WHERE event_key=?1",
                None,
                None,
            ),
            _ => (
                "INSERT INTO broca_scope_stamp(event_key,agent_id,agent_run_id,flow_id,call_kind)
                 VALUES (?1,?2,?3,?4,'model_attempt')",
                "SELECT 1 FROM broca_scope_stamp WHERE event_key=?1",
                Some(self.random.pick(RUNS)),
                self.random.maybe(FLOWS),
            ),
        };
        if self.missing(known, event) {
            self.tx
                .prepare_cached(sql)
                .unwrap()
                .execute(params![event, agent, run, flow])
                .unwrap();
        }
    }

    fn missing(&self, sql: &str, event: i64) -> bool {
        self.tx
            .prepare_cached(sql)
            .unwrap()
            .query_row([event], |_| Ok(()))
            .optional()
            .unwrap()
            .is_none()
    }

    fn reprice(&mut self, event: i64) {
        let basis = self.random.pick(&[
            "metered_api",
            "metered_api",
            "metered_api",
            "metered_api",
            "subscription_included",
            "unknown",
        ]);
        let currency = self.random.pick(&["USD", "USD", "USD", "EUR"]);
        let random = &mut self.random;
        price(self.tx, event, basis, currency, || {
            (!random.one_in(6)).then(|| (!random.one_in(6)).then(|| random.between(0, 5) * 777_781))
        });
    }

    fn publish_fact(&mut self) {
        let id = format!("fact-{}", self.facts.len());
        let mut body = json!({"alfonso":self.random.maybe(&["fact-agent-a", "fact-agent-b"]),
            "project_id":self.random.maybe(&["fact-project-a", "fact-project-b"]),
            "recorded_at_ms":self.facts.len() + 1});
        let correct = self.random.one_in(3);
        let subject = if let Some((previous, subject)) = self.facts.last().filter(|_| correct) {
            body["supersedes"] = json!(previous);
            subject.clone()
        } else {
            match self.random.below(3) {
                0 => {
                    json!({"kind":"run","harness":"broca","run_id":self.random.pick(RUNS)})
                }
                1 => json!({"kind":"session","runner":"broca","harness":"broca",
                    "session":self.random.pick(SESSIONS)}),
                _ => json!({"kind":"flow","flow_id":self.random.pick(FLOWS)}),
            }
        };
        fact(self.tx, &id, subject.clone(), body);
        self.facts.push((id, subject));
    }

    fn hold(&mut self) {
        let request = self.random.pick(REQUESTS);
        let hold_id = format!("hold-{request}");
        let mut increment = Increment {
            request_id: request.into(),
            estimated_nanos: self.random.between(0, 5) * 1_000_000,
            credential_id: self.random.maybe(KEYS).map(str::to_owned),
            granted_at_ms: self.now,
        };
        if self.holds.by_request(request).is_none() {
            let owner = HoldOwner {
                agent_id: Some("holder".into()),
                ..HoldOwner::default()
            };
            self.holds.place(hold_id, owner, increment).unwrap();
        } else if self.random.one_in(2) {
            increment.request_id = format!("{request}-{}", self.random.below(1 << 40));
            self.holds.extend(&hold_id, increment).unwrap();
        } else {
            self.holds.release(&hold_id, self.now);
        }
    }

    fn unlink(&mut self, event: i64) {
        self.tx
            .prepare_cached("DELETE FROM budget_event_link WHERE event_id=?1")
            .unwrap()
            .execute([event])
            .unwrap();
    }

    fn adjust(&mut self, event: i64) {
        self.tx
            .prepare_cached(
                "INSERT INTO adjustment(adjustment_id,event_key,currency,amount_nanos,reason,
                     occurred_at_ms,recorded_at_ms,origin)
                 SELECT 'adjustment-'||(SELECT count(*) FROM adjustment),event_key,currency,-1,
                     'refund',1,1,'operator'
                 FROM usage_event WHERE event_key=?1 AND currency IS NOT NULL",
            )
            .unwrap()
            .execute([event])
            .unwrap();
    }

    /// Save as the budget thread does: ended hours while it runs, all of them
    /// when it stops.
    fn save(&mut self) {
        let ended_by = self.random.one_in(2).then(|| self.now - 2 * HOUR_MS);
        let unsaved = self.spend.unsaved(self.tx, ended_by).unwrap();
        for hours in unsaved.chunks(4) {
            let saved = self.spend.save(self.tx, hours, &self.marked).unwrap();
            self.spend.mark_saved(&saved);
        }
    }

    /// A new process has neither the kept hours nor the marks.
    fn restart(&mut self) {
        self.spend = HourlySpend::default();
        self.marked.clear();
    }

    fn write(&mut self) {
        let event = if self.events.is_empty() {
            return self.new_call();
        } else {
            let index = self.random.below(self.events.len() as u64);
            self.events[usize::try_from(index).unwrap()]
        };
        match self.random.below(18) {
            0..=5 => self.new_call(),
            6..=8 => self.reprice(event),
            9 => self.link(event),
            10 | 11 => self.caller(event),
            12 | 13 => self.publish_fact(),
            14 => {
                let (one, other) = (self.random.pick(SESSIONS), self.random.pick(SESSIONS));
                append_aliases(self.tx, "broca", "broca", one, &[other]).unwrap();
            }
            15 => {
                store::prune(self.tx, &[], self.now - self.random.between(0, 2 * DAY)).unwrap();
            }
            16 => self.unlink(event),
            _ => self.adjust(event),
        }
    }

    fn step(&mut self) {
        match self.random.below(20) {
            0 => self.now += self.random.between(0, 2 * DAY),
            1 => self.now += self.random.between(0, 3 * HOUR_MS),
            2 => self.now -= self.random.between(0, 2 * HOUR_MS),
            3 | 4 => self.hold(),
            5 => {
                let key = self.random.pick(KEYS);
                if self.random.one_in(4) {
                    self.allowances.remove(key);
                } else {
                    let allowance = self.allowance();
                    self.allowances.insert(key.to_owned(), allowance);
                }
            }
            6 if self.random.one_in(4) => self.zone = self.random.pick(ZONES).parse().unwrap(),
            7 => {
                // A write that fails part way must leave neither facts nor marks.
                let (events, facts) = (self.events.len(), self.facts.len());
                self.tx.execute_batch("SAVEPOINT failed").unwrap();
                self.write();
                self.tx
                    .execute_batch("ROLLBACK TO failed; RELEASE failed")
                    .unwrap();
                self.events.truncate(events);
                self.facts.truncate(facts);
                self.seen.rolled_back += 1;
            }
            8 => self.save(),
            9 => self.restart(),
            10 => {
                self.save();
                self.restart();
            }
            _ => self.write(),
        }
        self.marked.extend(take_hour_marks(self.tx).unwrap());
    }

    fn compare(&mut self) {
        let (tx, now) = (self.tx, self.now);
        let periods = BudgetPeriods::at(now, self.zone).unwrap();
        let units = self
            .allowances
            .iter()
            .map(|(key, (unit, _, _))| (key.clone(), *unit))
            .collect();
        for hour in std::mem::take(&mut self.marked) {
            self.spend.forget(hour);
        }
        let read = self
            .spend
            .refresh(tx, periods, self.zone, now, &units)
            .unwrap();
        let usage = self.spend.usage(periods, now).unwrap();
        assert_eq!(
            usage,
            read_usage(tx, periods, self.zone, now, &units).unwrap()
        );

        let keys: BTreeMap<String, DayFractions> = self
            .allowances
            .iter()
            .map(|(key, (_, amount, elsewhere))| {
                let mut days = usage
                    .get(key)
                    .map(|usage| usage.days.clone())
                    .unwrap_or_default();
                days.values_mut().for_each(|day| *day += elsewhere);
                (key.clone(), day_fractions(*amount, &days))
            })
            .collect();
        let billing = (!keys.is_empty()).then_some(Billing {
            zone: self.zone,
            month: periods.month,
            keys: &keys,
        });
        let billing = billing.as_ref();
        let totals = self.spend.totals(periods, billing).unwrap();
        let whole = match billing {
            Some(billing) => read_billed(tx, periods, billing),
            None => read_priced(tx, periods),
        };
        assert_eq!(totals, whole.unwrap());
        let matched = self.spend.matched(periods, billing).unwrap();
        let whole = store::read_billed_matched(tx, billing).unwrap();
        assert_eq!(matched, whole);
        let reservations = self.holds.reservations(&matched, periods, now).unwrap();
        assert_eq!(
            reservations,
            self.holds.reservations(&whole, periods, now).unwrap()
        );
        let unresolved = self.spend.unresolved_unmatched(periods).unwrap();
        assert_eq!(
            unresolved,
            store::count_unresolved_unmatched(tx, periods).unwrap()
        );
        let kept: i64 = self
            .spend
            .hours
            .values()
            .flat_map(|entry| &entry.unresolved)
            .map(|(_, calls)| calls)
            .sum();
        let undated: bool = tx
            .prepare_cached(
                "SELECT EXISTS(SELECT 1 FROM usage_event e JOIN measurement m USING(event_key)
                 WHERE e.occurred_at_ms IS NULL AND e.charge_basis='metered_api'
                   AND m.kind<>'observed'
                   AND NOT EXISTS (SELECT 1 FROM priced_charge c WHERE c.event_key=e.event_key)
                   AND NOT EXISTS (SELECT 1 FROM budget_event_link l WHERE l.event_id=e.event_key))",
            )
            .unwrap()
            .query_row([], |row| row.get(0))
            .unwrap();

        // Bill each hour's share of a discounted day by itself, then the whole day.
        let mut days = BTreeMap::<_, (i128, i128)>::new();
        for (key, nanos) in self.spend.hours.values().flat_map(|entry| &entry.charges) {
            let noon =
                key.date.and_time(chrono::NaiveTime::MIN).and_utc() + chrono::Duration::hours(12);
            let fraction = billing.and_then(|billing| {
                billing.fraction(noon.timestamp_millis(), key.payer.as_deref(), None)
            });
            if let Some((id, day, fraction)) = fraction {
                let sums = days.entry((id, day)).or_default();
                sums.0 += fraction.apply(*nanos).unwrap();
                sums.1 += nanos;
            }
        }
        let rounded = days
            .iter()
            .filter(|((id, day), (apart, list))| keys[*id][day].apply(*list).unwrap() != *apart)
            .count();

        let seen = &mut self.seen;
        seen.hours_kept += self.spend.hours.len() - read;
        let reads = self.spend.reads();
        seen.hours_from_store += reads.saved;
        if reads.saved > 0 {
            seen.hours_read_beside_saved += reads.hours;
        }
        seen.rounded += rounded;
        seen.matched += usize::from(matched.values().any(|spend| spend.priced_nanos > 0));
        seen.unresolved += usize::from(unresolved > 0);
        seen.unresolved_elsewhere += usize::from(kept > unresolved);
        seen.unresolved_undated += usize::from(undated);
        seen.owners += totals.scopes.len() - 1;
        seen.linked_usage += usize::from(usage.values().any(|usage| !usage.linked.is_empty()));
        seen.reservations += reservations.len();
    }
}

fn simulate(seeds: std::ops::Range<u64>, steps: usize) {
    let conn = crate::test_support::conn();
    install_hour_marks(&conn).unwrap();
    let mut seen = Seen::default();
    for seed in seeds {
        // Roll each history back instead of migrating a new store for it.
        let tx = conn.unchecked_transaction().unwrap();
        let mut random = Random((seed + 1).wrapping_mul(0x9e37_79b9_7f4a_7c15));
        let mut world = World {
            now: at(random.pick(STARTS)),
            zone: random.pick(ZONES).parse().unwrap(),
            tx: &tx,
            random,
            spend: HourlySpend::default(),
            marked: BTreeSet::new(),
            allowances: BTreeMap::from([("key-a".to_owned(), ("token", 2 * UNIT_SCALE, 0))]),
            holds: HoldIndex::default(),
            events: Vec::new(),
            facts: Vec::new(),
            seen,
        };
        let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            for step in 0..steps {
                world.step();
                if step % 3 == 0 {
                    world.compare();
                }
            }
            world.compare();
        }));
        if let Err(panic) = result {
            eprintln!("the kept hours differed from the ledger for seed {seed}");
            std::panic::resume_unwind(panic);
        }
        seen = world.seen;
    }
    let Seen {
        hours_kept,
        hours_from_store,
        hours_read_beside_saved,
        rounded,
        matched,
        unresolved,
        unresolved_elsewhere,
        unresolved_undated,
        owners,
        linked_usage,
        reservations,
        rolled_back,
    } = seen;
    assert!(
        [
            hours_kept,
            hours_from_store,
            hours_read_beside_saved,
            rounded,
            matched,
            unresolved,
            unresolved_elsewhere,
            unresolved_undated,
            owners,
            linked_usage,
            reservations,
            rolled_back
        ]
        .iter()
        .all(|count| *count > 0),
        "{seen:?}"
    );
}

#[test]
fn budget_hours_match_the_whole_ledger_in_random_histories() {
    simulate(0..200, 24);
}

#[test]
#[ignore = "a longer run of the randomized comparison"]
fn budget_hours_match_the_whole_ledger_in_many_random_histories() {
    simulate(1_000..21_000, 60);
}

#[test]
fn budget_hours_read_only_the_hours_that_changed() {
    let conn = crate::test_support::conn();
    install_hour_marks(&conn).unwrap();
    let tx = conn.unchecked_transaction().unwrap();
    let now = at("2026-03-20T12:30:00Z");
    let zone = chrono_tz::UTC;
    let mut events = Vec::new();
    for hour in 0..40 {
        let run = if hour < 2 { "corrected" } else { "other" };
        let moment = now - hour * HOUR_MS;
        let event = record(
            &tx,
            &hour.to_string(),
            &plain_call(run),
            Some(moment),
            moment,
        );
        price(&tx, event, "metered_api", "USD", || Some(Some(5)));
        events.push(event);
    }
    let undated = record(&tx, "undated", &plain_call("other"), None, now);
    let mut spend = HourlySpend::default();
    let mut refresh = |now: i64| {
        for hour in take_hour_marks(&tx).unwrap() {
            spend.forget(hour);
        }
        let periods = BudgetPeriods::at(now, zone).unwrap();
        let read = spend
            .refresh(&tx, periods, zone, now, &BTreeMap::new())
            .unwrap();
        let totals = spend.totals(periods, None).unwrap();
        assert_eq!(totals, read_priced(&tx, periods).unwrap());
        (read, totals.scopes[&Scope::Overall].month_nanos)
    };
    assert_eq!(refresh(now), (41, 200));
    assert_eq!(refresh(now + 1), (0, 200));

    let late = record(&tx, "late", &plain_call("other"), Some(now - DAY), now);
    price(&tx, late, "metered_api", "USD", || Some(Some(7)));
    assert_eq!(refresh(now), (1, 207));
    price(&tx, events[30], "subscription_included", "USD", || {
        Some(None)
    });
    assert_eq!(refresh(now), (1, 202));
    price(&tx, undated, "metered_api", "USD", || Some(Some(11)));
    assert_eq!(refresh(now), (1, 213));
    let subject = json!({"kind":"run","harness":"broca","run_id":"corrected"});
    fact(&tx, "owner", subject, json!({"alfonso":"agent"}));
    assert_eq!(refresh(now), (2, 213));
    store::save_link(&tx, events[7], "request", &HoldOwner::default(), now).unwrap();
    assert_eq!(refresh(now), (1, 213));
    store::prune(&tx, &[], now + 1).unwrap();
    assert_eq!(refresh(now), (1, 213));

    // A new month needs no call read again. Setting the clock back reads the
    // dated hours whose details were dropped when they left the window.
    let later = at("2026-05-02T00:00:00Z");
    assert_eq!(refresh(later), (0, 0));
    assert_eq!(refresh(now), (40, 213));
}

/// In India a month starts at half past a UTC hour, so one UTC hour can hold
/// calls of two months.
#[test]
fn budget_hours_count_unresolved_calls_of_the_current_local_month() {
    let conn = crate::test_support::conn();
    let tx = conn.unchecked_transaction().unwrap();
    let zone: Tz = "Asia/Kolkata".parse().unwrap();
    let unpriced = |reference: &str, moment: Option<i64>, recorded: &str| {
        let event = record(&tx, reference, &plain_call("run"), moment, at(recorded));
        price(&tx, event, "metered_api", "USD", || Some(None));
    };
    for (reference, moment) in [
        ("mid-march", "2026-03-15T12:00:00Z"),
        ("last-of-march", "2026-03-31T18:20:00Z"),
        ("first-of-april", "2026-03-31T18:30:00Z"),
        ("april-same-hour", "2026-03-31T18:40:00Z"),
    ] {
        unpriced(reference, Some(at(moment)), moment);
    }
    for recorded in ["2026-03-20T12:00:00Z", "2026-04-01T12:00:00Z"] {
        unpriced(recorded, None, recorded);
    }

    let mut spend = HourlySpend::default();
    let mut refresh = |now: &str| {
        let now = at(now);
        let periods = BudgetPeriods::at(now, zone).unwrap();
        let read = spend
            .refresh(&tx, periods, zone, now, &BTreeMap::new())
            .unwrap();
        let unresolved = spend.unresolved_unmatched(periods).unwrap();
        assert_eq!(
            unresolved,
            store::count_unresolved_unmatched(&tx, periods).unwrap()
        );
        (read, unresolved)
    };
    // Two dated hours and the undated calls are read once. A month that turns
    // changes the count without another read.
    assert_eq!(refresh("2026-03-31T18:29:00Z"), (3, 2));
    assert_eq!(refresh("2026-03-31T18:30:00Z"), (0, 2));
    unpriced(
        "later-in-april",
        Some(at("2026-04-02T00:00:00Z")),
        "2026-04-02T00:00:00Z",
    );
    assert_eq!(refresh("2026-04-02T00:00:00Z"), (1, 3));
    assert_eq!(refresh("2026-04-30T18:29:00Z"), (0, 3));
    assert_eq!(refresh("2026-04-30T18:30:00Z"), (0, 0));
    // By June the details of these hours are dropped, and a clock set back
    // reads them again.
    assert_eq!(refresh("2026-06-15T00:00:00Z"), (0, 0));
    assert_eq!(refresh("2026-03-31T18:29:00Z"), (3, 2));
}

#[test]
fn budget_hours_exclude_unmanaged_spend_usage_and_unpriced_at_period_boundary() {
    let conn = crate::test_support::conn();
    let tx = conn.unchecked_transaction().unwrap();
    let zone = "Asia/Kolkata".parse().unwrap();
    let now = at("2026-04-01T01:00:00Z");
    let periods = BudgetPeriods::at(now, zone).unwrap();
    let boundary = at("2026-03-31T18:30:00Z");
    assert_eq!(periods.month.start_ms, boundary);
    let units = BTreeMap::from([("key".to_owned(), "token")]);
    for (unmanaged, nanos) in [(false, 40), (true, 220)] {
        let call = Call {
            paid_by: Some("key"),
            ..plain_call("run")
        };
        for offset in [-1, 0, 1] {
            let event = record_with_origin(
                &tx,
                &format!("priced-{unmanaged}-{offset}"),
                &call,
                Some(boundary + offset),
                now,
                unmanaged,
            );
            price(&tx, event, "metered_api", "USD", || Some(Some(nanos)));
        }
        let event = record_with_origin(
            &tx,
            &format!("unpriced-{unmanaged}"),
            &plain_call("run"),
            Some(boundary),
            now,
            unmanaged,
        );
        price(&tx, event, "metered_api", "USD", || Some(None));
    }
    let mut spend = HourlySpend::default();
    spend.refresh(&tx, periods, zone, now, &units).unwrap();
    let usage = spend.usage(periods, now).unwrap();
    let days = &usage["key"].days;
    assert_eq!(days.values().sum::<i128>(), 2 * UNIT_SCALE);
    assert_eq!(
        read_usage(&tx, periods, zone, now, &units).unwrap()["key"].days,
        *days
    );
    assert_eq!(spend.unresolved_unmatched(periods).unwrap(), 1);
    assert_eq!(store::count_unresolved_unmatched(&tx, periods).unwrap(), 1);
    let gross = spend.totals(periods, None).unwrap();
    assert_eq!(gross.scopes[&Scope::Overall].day_nanos, 80);
    assert_eq!(gross.scopes[&Scope::Overall].month_nanos, 80);
    assert_eq!(read_priced(&tx, periods).unwrap(), gross);
    let keys = BTreeMap::from([("key".to_owned(), day_fractions(UNIT_SCALE, days))]);
    let billing = Billing {
        zone,
        month: periods.month,
        keys: &keys,
    };
    let net = spend.totals(periods, Some(&billing)).unwrap();
    assert_eq!(net.scopes[&Scope::Overall].month_nanos, 40);
    assert_eq!(read_billed(&tx, periods, &billing).unwrap(), net);
}

#[test]
fn budget_hours_round_an_allowance_day_once_over_all_its_hours() {
    let conn = crate::test_support::conn();
    let tx = conn.unchecked_transaction().unwrap();
    let now = at("2026-03-20T12:30:00Z");
    let periods = BudgetPeriods::at(now, chrono_tz::UTC).unwrap();
    for hour in 0..3 {
        let call = Call {
            paid_by: Some("key"),
            ..plain_call("run")
        };
        let moment = Some(now - hour * HOUR_MS);
        let event = record(&tx, &hour.to_string(), &call, moment, now);
        price(&tx, event, "metered_api", "USD", || Some(Some(1)));
        store::save_link(&tx, event, "request", &HoldOwner::default(), now).unwrap();
    }
    let units = BTreeMap::from([("key".to_owned(), "token")]);
    let mut spend = HourlySpend::default();
    spend
        .refresh(&tx, periods, chrono_tz::UTC, now, &units)
        .unwrap();
    let days = &spend.usage(periods, now).unwrap()["key"].days;
    let keys = BTreeMap::from([("key".to_owned(), day_fractions(UNIT_SCALE, days))]);
    let billing = Billing {
        zone: chrono_tz::UTC,
        month: periods.month,
        keys: &keys,
    };
    // One of the three calls is free. Two thirds of one nanodollar rounds to
    // one, so rounding each hour by itself would bill three instead of two.
    let totals = spend.totals(periods, Some(&billing)).unwrap();
    assert_eq!(totals.scopes[&Scope::Overall].month_nanos, 2);
    let matched = spend.matched(periods, Some(&billing)).unwrap();
    assert_eq!(matched["request"].priced_nanos, 2);
}

/// The kept hours group calls by local date, while the full scans compare
/// instants with the period bounds.
#[test]
fn budget_period_bounds_fall_exactly_where_the_local_date_changes() {
    for zone in chrono_tz::TZ_VARIANTS {
        let mut date = NaiveDate::from_ymd_opt(2026, 1, 1).unwrap();
        while date.year() < 2027 {
            let start = crate::calendar::local_midnight_ms(zone, date).unwrap();
            for after in [0, 30 * MINUTE, 90 * MINUTE] {
                assert_eq!(local_date(start + after, zone), Some(date), "{zone}");
            }
            for before in [1, 30 * MINUTE, 90 * MINUTE] {
                assert_eq!(
                    local_date(start - before, zone),
                    date.pred_opt(),
                    "{zone} {date}"
                );
            }
            date = date.succ_opt().unwrap();
        }
    }
}

#[test]
fn budget_hours_name_themselves_for_the_log() {
    let hour = Hour::dated(at("2026-03-20T12:30:00Z"));
    assert_eq!(hour.to_string(), "2026-03-20T12Z");
    assert_eq!(Hour::dated(-1).to_string(), "1969-12-31T23Z");
    assert_eq!(Hour::UNDATED.to_string(), "undated");
}
