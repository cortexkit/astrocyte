//! Finished portions of UTC days, split on the local calendar.
use super::*;

pub(in crate::report::hourly::valuation::surface) mod ordinary;

const HOURS_PER_DAY: i64 = 24;
const DAYS_PER_READ: usize = 32;
const SPAN_CELLS_SQL: &str =
    "SELECT currency,attribution,provider,model,plan_key,recorded,list_numerator,unvalued
    FROM attribution_span_cell WHERE span_id=?1";

const CELLS: Table = Table {
    name: "attribution_span_cell",
    keys: &[
        "span_id",
        "currency",
        "attribution",
        "provider",
        "model",
        "plan_key",
    ],
    values: &[
        "plan",
        "plan_account",
        "plan_record",
        "recorded",
        "list_numerator",
        "unvalued",
    ],
    owned: "span_id=?1",
};

#[derive(Clone, Copy, PartialEq, Eq)]
pub(in crate::report::hourly::valuation::surface) struct Span {
    pub(super) first: i64,
    pub(super) last: i64,
    pub(in crate::report::hourly::valuation::surface) range: (i64, i64),
}

impl Span {
    fn whole(self) -> bool {
        self.first.checked_mul(HOUR_MS) == Some(self.range.0)
            && self
                .last
                .checked_add(1)
                .and_then(|hour| hour.checked_mul(HOUR_MS))
                == Some(self.range.1)
    }
}

fn hour_start(hour: i64) -> Result<i64, ReportError> {
    hour.checked_mul(HOUR_MS).ok_or(ReportError::Calendar)
}

fn day_spans(first: i64, zone: Tz) -> Result<Vec<Span>, ReportError> {
    let mut spans: Vec<(Span, NaiveDate)> = Vec::new();
    for hour in first..first + HOURS_PER_DAY {
        let start = hour_start(hour)?;
        let end = start.checked_add(HOUR_MS).ok_or(ReportError::Calendar)?;
        let date = crate::calendar::local_date(start, zone).ok_or(ReportError::Calendar)?;
        let parts = analytics::day_parts(start, end, zone)?;
        if !parts.is_empty() {
            for range in parts {
                spans.push((
                    Span {
                        first: hour,
                        last: hour,
                        range,
                    },
                    date,
                ));
            }
            continue;
        }
        if let Some((span, previous)) = spans.last_mut() {
            if span.whole() && span.last + 1 == hour && *previous == date {
                span.last = hour;
                span.range.1 = end;
                continue;
            }
        }
        spans.push((
            Span {
                first: hour,
                last: hour,
                range: (start, end),
            },
            date,
        ));
    }
    Ok(spans.into_iter().map(|(span, _)| span).collect())
}

#[derive(Clone, Copy)]
pub(in crate::report::hourly::valuation::surface) struct Built {
    pub(super) id: i64,
    pub(in crate::report::hourly::valuation::surface) span: Span,
}

pub(super) fn built_in(
    conn: &Connection,
    first: i64,
    last: i64,
) -> Result<Vec<Built>, ReportError> {
    // Historical migration fixtures also read from schemas without spans.
    #[cfg(test)]
    if !conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM pragma_table_info('attribution_span') WHERE name='from_ms')",
        [],
        |r| r.get::<_, bool>(0),
    )? {
        return Ok(Vec::new());
    }
    let mut stmt = conn.prepare_cached("SELECT span_id,first_hour,last_hour,from_ms,to_ms FROM attribution_span
        WHERE first_hour>=?1 AND first_hour<=?2 AND last_hour<=?2 AND built=1 ORDER BY first_hour,last_hour DESC")?;
    let rows = stmt.query_map(params![first, last], |row| {
        Ok(Built {
            id: row.get(0)?,
            span: Span {
                first: row.get(1)?,
                last: row.get(2)?,
                range: (row.get(3)?, row.get(4)?),
            },
        })
    })?;
    Ok(rows.collect::<rusqlite::Result<_>>()?)
}

pub(super) fn read_cells(
    conn: &Connection,
    dictionary: &mut Dictionary<'_>,
    span: Built,
) -> Result<ReportCells, ReportError> {
    let mut stmt = conn.prepare_cached(SPAN_CELLS_SQL)?;
    let rows = stmt.query([span.id])?;
    dictionary.read_cells(rows, false)
}

pub(in crate::report::hourly::valuation::surface) struct Ready {
    pub(in crate::report::hourly::valuation::surface) built: Built,
    pub(in crate::report::hourly::valuation::surface) after: usize,
    pub(in crate::report::hourly::valuation::surface) expected: u64,
    pub(in crate::report::hourly::valuation::surface) bounds: (i64, i64),
}

#[derive(Default)]
pub(in crate::report::hourly::valuation::surface) struct Eligible {
    pub(in crate::report::hourly::valuation::surface) whole: BTreeMap<usize, Vec<Ready>>,
    pub(in crate::report::hourly::valuation::surface) parts: BTreeMap<i64, Vec<Built>>,
}

pub(in crate::report::hourly::valuation::surface) fn eligible_spans(
    conn: &Connection,
    parsed: &ParsedReport,
    (from, to): (i64, i64),
    hours: &[HourStatus],
) -> Result<Eligible, ReportError> {
    let mut result = Eligible::default();
    if hours.is_empty() {
        return Ok(result);
    }
    let first = from.div_euclid(HOUR_MS) + i64::from(from.rem_euclid(HOUR_MS) != 0);
    let last = to.div_euclid(HOUR_MS) - 1;
    let scan_end = hours.last().expect("hours is not empty").hour.number;
    'candidate: for built in built_in(conn, from.div_euclid(HOUR_MS), last.max(scan_end))? {
        let span = built.span;
        if !span.whole() {
            if span.first == span.last {
                result.parts.entry(span.first).or_default().push(built);
            }
            continue;
        }
        if span.first < first || span.last > last {
            continue;
        }
        let (start, end) = span.range;
        let day = span.first.div_euclid(HOURS_PER_DAY) * HOURS_PER_DAY;
        if span.last >= day + HOURS_PER_DAY
            || !day_spans(day, parsed.timezone)?
                .iter()
                .any(|local| local.whole() && local.first <= span.first && span.last <= local.last)
        {
            continue;
        }
        let bounds = analytics::bounds(start, parsed.timezone, parsed.grain)?;
        if start < bounds.0 || end > bounds.1 || !parsed.includes_bucket(bounds.0) {
            continue;
        }
        let first = hours.partition_point(|hour| hour.hour.number < span.first);
        let after = hours.partition_point(|hour| hour.hour.number <= span.last);
        let covered = &hours[first..after];
        if covered.is_empty()
            || covered
                .iter()
                .any(|hour| !hour.main_current || !hour.split_current)
        {
            continue;
        }
        let mut expected = 0;
        for hour in covered {
            let at = hour_start(hour.hour.number)?;
            let end = at.checked_add(HOUR_MS).ok_or(ReportError::Calendar)?;
            // A clock change inside an hour can make the ordinary report read
            // two live slices even when their bucket labels are the same.
            if analytics::slice_end(at, end, bounds.1, parsed.timezone, parsed.grain)? != end {
                continue 'candidate;
            }
            add_count(&mut expected, hour.expected)?;
        }
        result.whole.entry(first).or_default().push(Ready {
            built,
            after,
            expected,
            bounds,
        });
    }
    Ok(result)
}

pub(in crate::report::hourly::valuation::surface) fn matching_parts<T>(
    candidates: &[Built],
    slices: &[(i64, i64)],
    expected: u64,
    mut read: impl FnMut(Built) -> Result<T, ReportError>,
    count_cells: impl Fn(&T) -> Result<u64, ReportError>,
) -> Result<Vec<T>, ReportError> {
    let matches: Option<Vec<_>> = slices
        .iter()
        .map(|range| candidates.iter().find(|built| built.span.range == *range))
        .collect();
    let Some(matches) = matches else {
        return Ok(Vec::new());
    };
    let mut parts = Vec::with_capacity(matches.len());
    let mut count = 0;
    for built in matches {
        let cells = read(*built)?;
        add_count(&mut count, count_cells(&cells)?)?;
        parts.push(cells);
    }
    Ok(if count == expected { parts } else { Vec::new() })
}

#[derive(Default)]
pub(in crate::report::hourly) struct Maintenance {
    zone: Option<Tz>,
    yesterday: i64,
    oldest: Option<i64>,
    walks: Vec<(i64, i64)>,
    remaining: Vec<Span>,
    stale_before: Option<(i64, i64)>,
    prefer_walk: bool,
    work: Option<Work>,
}

struct Work {
    span: Option<Span>,
    day: i64,
    desired: Vec<Span>,
    paid_stale: Vec<(i64, Option<String>)>,
}

impl Maintenance {
    pub(in crate::report::hourly) fn read(
        &mut self,
        conn: &Connection,
        now: i64,
        zone: Tz,
    ) -> Result<bool, ReportError> {
        let yesterday = now.div_euclid(DAY_MS) - 1;
        // A store that started empty can import historical calls later in the
        // same day. Until it has a first hour, the indexed MIN can find it.
        if self.zone != Some(zone) || yesterday != self.yesterday || self.oldest.is_none() {
            let first: Option<i64> = conn.query_row(
                "SELECT MIN(hour_number) FROM summary_hour WHERE kind=0",
                [],
                |r| r.get(0),
            )?;
            let oldest = first.map(|hour| hour.div_euclid(HOURS_PER_DAY));
            if self.zone != Some(zone) || yesterday < self.yesterday || self.oldest.is_none() {
                self.walks.clear();
                self.remaining.clear();
                if let Some(first) = oldest.filter(|first| *first <= yesterday) {
                    self.walks.push((first, yesterday));
                }
            } else if let Some(first) = oldest {
                if let Some(previous) = self.oldest.filter(|previous| first < *previous) {
                    self.walks.insert(0, (first, (previous - 1).min(yesterday)));
                }
                let first = first.max(self.yesterday + 1);
                if first <= yesterday {
                    self.walks.push((first, yesterday));
                }
            }
            self.oldest = oldest;
            self.zone = Some(zone);
            self.yesterday = yesterday;
            self.stale_before = None;
        }
        // Give the other source a turn after selecting work, even if the
        // selected span later proves unbuildable at publication.
        self.work = if self.prefer_walk {
            match self.walk(conn, zone)? {
                Some(work) => {
                    self.prefer_walk = false;
                    Some(work)
                }
                None => self.stale(conn, yesterday, zone)?,
            }
        } else {
            match self.stale(conn, yesterday, zone)? {
                Some(work) => {
                    self.prefer_walk = true;
                    Some(work)
                }
                None => self.walk(conn, zone)?,
            }
        };
        Ok(self.work.is_some())
    }

    fn walk(&mut self, conn: &Connection, zone: Tz) -> Result<Option<Work>, ReportError> {
        if let Some(span) = self.remaining.pop() {
            let day = span.first.div_euclid(HOURS_PER_DAY) * HOURS_PER_DAY;
            return Ok(Some(Work {
                span: Some(span),
                day,
                desired: day_spans(day, zone)?,
                paid_stale: Vec::new(),
            }));
        }
        for _ in 0..DAYS_PER_READ {
            let Some(&(first, next)) = self.walks.last() else {
                break;
            };
            if first < next {
                *self.walks.last_mut().expect("day walk present") = (first, next - 1);
            } else {
                self.walks.pop();
            }
            if let Some(work) = self.discover(conn, next * HOURS_PER_DAY, zone)? {
                return Ok(Some(work));
            }
        }
        Ok(None)
    }

    fn discover(
        &mut self,
        conn: &Connection,
        day: i64,
        zone: Tz,
    ) -> Result<Option<Work>, ReportError> {
        let desired = day_spans(day, zone)?;
        let mut cuts: BTreeMap<i64, Vec<(i64, i64)>> = BTreeMap::new();
        for span in desired.iter().filter(|span| !span.whole()) {
            cuts.entry(span.first).or_default().push(span.range);
        }
        let (stored, paid_stale) = discover_rows(conn, day, &cuts)?;
        self.remaining = desired
            .iter()
            .copied()
            .filter(|wanted| !stored.iter().any(|(_, span, _)| span == wanted))
            .collect();
        self.remaining
            .dedup_by(|a, b| !a.whole() && !b.whole() && a.first == b.first);
        let span = self.remaining.pop();
        let cleanup = stored.iter().any(|(_, span, _)| !desired.contains(span))
            && all_built(&desired, &stored);
        Ok(
            (span.is_some() || cleanup || !paid_stale.is_empty()).then_some(Work {
                span,
                day,
                desired,
                paid_stale,
            }),
        )
    }

    fn stale(
        &mut self,
        conn: &Connection,
        yesterday: i64,
        zone: Tz,
    ) -> Result<Option<Work>, ReportError> {
        let ceiling = (yesterday + 1) * HOURS_PER_DAY;
        // Different time-zone layouts can have stale spans with the same
        // first hour. Walk the full key so neither can hide the other.
        let before = self
            .stale_before
            .unwrap_or((hour_start(ceiling)?, i64::MIN));
        let span = conn.prepare_cached("SELECT first_hour,last_hour,from_ms,to_ms FROM attribution_span INDEXED BY attribution_span_stale
            WHERE built=0 AND (from_ms,to_ms)<(?1,?2) ORDER BY from_ms DESC,to_ms DESC LIMIT 1")?
            .query_row(params![before.0, before.1], |r| read_span(r, 0)).optional()?;
        self.stale_before = span.map(|span| span.range);
        let Some(span) = span else { return Ok(None) };
        let day = span.first.div_euclid(HOURS_PER_DAY) * HOURS_PER_DAY;
        let desired = day_spans(day, zone)?;
        Ok(desired.contains(&span).then_some(Work {
            span: Some(span),
            day,
            desired,
            paid_stale: Vec::new(),
        }))
    }

    pub(in crate::report::hourly) fn publish(
        &mut self,
        tx: &Transaction<'_>,
    ) -> Result<bool, ReportError> {
        let Some(Work {
            span,
            day,
            desired,
            paid_stale,
        }) = self.work.take()
        else {
            return Ok(false);
        };
        let mut wrote = false;
        for (hour, previous) in paid_stale {
            wrote |= tx.execute(
                "UPDATE attribution_hour SET paid_revision=NULL,paid_attribution_revision=NULL
                 WHERE kind=0 AND hour_number=?1 AND paid_parts IS ?2 AND paid_revision IS NOT NULL",
                params![hour, previous],
            )? != 0;
        }
        if let Some(span) = span {
            if span.whole() {
                wrote |= publish_span(tx, span, merged(tx, span)?)?;
            } else {
                let parts: Vec<_> = desired
                    .iter()
                    .copied()
                    .filter(|part| !part.whole() && part.first == span.first)
                    .collect();
                if let Some(cells) = reduced_parts(tx, span.first, &parts)? {
                    for (part, cells) in parts.into_iter().zip(cells) {
                        wrote |= publish_span(tx, part, Some(cells))?;
                    }
                } else {
                    for part in parts {
                        wrote |= publish_span(tx, part, None)?;
                    }
                }
            }
        }
        let stored = day_rows(tx, day)?;
        if all_built(&desired, &stored) {
            for (id, _, _) in stored
                .into_iter()
                .filter(|(_, span, _)| !desired.contains(span))
            {
                wrote |= tx.execute("DELETE FROM attribution_span WHERE span_id=?1", [id])? != 0;
            }
        }
        Ok(wrote)
    }
}

fn read_span(row: &rusqlite::Row<'_>, offset: usize) -> rusqlite::Result<Span> {
    Ok(Span {
        first: row.get(offset)?,
        last: row.get(offset + 1)?,
        range: (row.get(offset + 2)?, row.get(offset + 3)?),
    })
}

type Stored = Vec<(i64, Span, bool)>;
type PaidLayouts = Vec<(i64, Option<String>)>;
type Parts = BTreeMap<i64, Vec<(i64, i64)>>;

const DAY_ROWS: &str =
    "SELECT span_id,first_hour,last_hour,from_ms,to_ms,built FROM attribution_span
    WHERE first_hour>=?1 AND first_hour<?2";

fn discover_rows(
    conn: &Connection,
    day: i64,
    cuts: &Parts,
) -> Result<(Stored, PaidLayouts), ReportError> {
    let hours = cuts.keys().copied().collect::<Vec<_>>();
    let mut stmt = conn.prepare_cached(&format!(
        "SELECT *,NULL FROM ({DAY_ROWS})
         UNION ALL SELECT NULL,hour_number,NULL,NULL,NULL,NULL,paid_parts FROM attribution_hour
         WHERE kind=0 AND paid_revision IS NOT NULL AND hour_number IN (
            SELECT hour_number FROM attribution_hour INDEXED BY attribution_paid_split
            WHERE kind=0 AND paid_parts IS NOT NULL AND hour_number>=?1 AND hour_number<?2
            UNION ALL SELECT value FROM json_each(?3)
         )"
    ))?;
    let mut rows = stmt.query(params![day, day + HOURS_PER_DAY, encode(&hours)?])?;
    let mut stored = Vec::new();
    let mut stale = Vec::new();
    while let Some(row) = rows.next()? {
        if let Some(id) = row.get::<_, Option<i64>>(0)? {
            stored.push((id, read_span(row, 1)?, row.get(5)?));
        } else {
            let hour = row.get(1)?;
            let previous: Option<String> = row.get(6)?;
            if previous != cuts.get(&hour).map(encode).transpose()? {
                stale.push((hour, previous));
            }
        }
    }
    Ok((stored, stale))
}

fn day_rows(conn: &Connection, day: i64) -> Result<Stored, ReportError> {
    let mut stmt = conn.prepare_cached(DAY_ROWS)?;
    let rows = stmt.query_map(params![day, day + HOURS_PER_DAY], |r| {
        Ok((r.get(0)?, read_span(r, 1)?, r.get(5)?))
    })?;
    Ok(rows.collect::<rusqlite::Result<_>>()?)
}

fn publish_span(
    tx: &Transaction<'_>,
    span: Span,
    cells: Option<SpanCells>,
) -> Result<bool, ReportError> {
    let id = tx
        .query_row(
            "SELECT span_id FROM attribution_span WHERE from_ms=?1 AND to_ms=?2",
            params![span.range.0, span.range.1],
            |r| r.get(0),
        )
        .optional()?;
    let (id, inserted) = if let Some(id) = id {
        (id, false)
    } else {
        (
            tx.query_row(
                "INSERT INTO attribution_span(first_hour,last_hour,from_ms,to_ms,built)
            VALUES(?1,?2,?3,?4,0) RETURNING span_id",
                params![span.first, span.last, span.range.0, span.range.1],
                |r| r.get(0),
            )?,
            true,
        )
    };
    if let Some(cells) = cells {
        publish_cells(tx, id, cells.attribution)?;
        ordinary::publish(tx, id, cells.ordinary)?;
        tx.execute(
            "UPDATE attribution_span SET built=1 WHERE span_id=?1 AND built=0",
            [id],
        )?;
        Ok(true)
    } else {
        Ok(inserted)
    }
}

#[derive(Default)]
pub(super) struct SpanCells {
    pub(super) attribution: ReportCells,
    pub(super) ordinary: Cells,
}

fn reduced_parts(
    tx: &Transaction<'_>,
    hour: i64,
    parts: &[Span],
) -> Result<Option<Vec<SpanCells>>, ReportError> {
    let cache = valuation_cache_state(tx)?;
    let hours = read_hours(tx, &cache, Some([hour, hour]))?;
    if hours
        .iter()
        .any(|hour| !hour.main_current || !hour.split_current)
    {
        return Ok(None);
    }
    if hours.is_empty() {
        return Ok(Some(
            (0..parts.len()).map(|_| SpanCells::default()).collect(),
        ));
    }
    let plans = PlanBook::load(tx)?;
    let mut live = Live {
        conn: tx,
        plans: &plans,
        resolver: crate::attribution::Resolver::default(),
    };
    let mut result = Vec::with_capacity(parts.len());
    let mut count = 0;
    for part in parts {
        let (at, until) = part.range;
        let (mut cells, fetched) =
            live.both(&format!("occurred_at_ms>={at} AND occurred_at_ms<{until}"))?;
        if !fetched {
            return Ok(None);
        }
        add_count(&mut count, population(&cells.attribution)?)?;
        let mut folded = Cells::new();
        cells.ordinary = if ordinary::merge(&mut folded, cells.ordinary)? {
            folded
        } else {
            Cells::new()
        };
        result.push(cells);
    }
    Ok((count == hours[0].expected).then_some(result))
}

fn all_built(desired: &[Span], stored: &[(i64, Span, bool)]) -> bool {
    desired.iter().all(|wanted| {
        stored
            .iter()
            .any(|(_, span, built)| *built && span == wanted)
    })
}

fn merge_cell(value: &mut ProjectedValue, cell: ProjectedValue) -> Result<(), ReportError> {
    merge_value(&mut value.value, cell.value)?;
    sum(&mut value.metered, cell.metered)?;
    add_count(
        &mut value.stamp_disagreement_calls,
        cell.stamp_disagreement_calls,
    )
}

fn merge_value(value: &mut ValuedCell, cell: ValuedCell) -> Result<(), ReportError> {
    let source = cell.recorded;
    let recorded = &mut value.recorded;
    recorded.cell.merge_recorded(&source.cell)?;
    recorded.base_rate_tier_untested_tokens = checked_add(
        recorded.base_rate_tier_untested_tokens,
        source.base_rate_tier_untested_tokens,
    )?;
    for (key, quantity) in source.quantities {
        merge_quantity(&mut recorded.quantities, &key, &quantity)?;
    }
    for (key, money) in source.money {
        merge_money(&mut recorded.money, &key, &money)?;
    }
    sum(&mut value.numerator, cell.numerator)?;
    merge_unvalued(&mut value.unvalued, &cell.unvalued)
}

fn merged(tx: &Transaction<'_>, span: Span) -> Result<Option<SpanCells>, ReportError> {
    // Both the source cells and the publication mark belong to the same writer
    // transaction; no source write can invalidate the span in between.
    let cache = valuation_cache_state(tx)?;
    let hours = read_hours(tx, &cache, Some([span.first, span.last]))?;
    if hours
        .iter()
        .any(|hour| !hour.main_current || !hour.split_current)
    {
        return Ok(None);
    }
    let mut dictionary = Dictionary::new(tx, [true; 2]);
    let mut merged = BTreeMap::new();
    let mut ordinary = Some(Cells::new());
    for HourStatus { hour, expected, .. } in hours {
        let cells = dictionary.cells(tx, hour, false)?;
        if !current_cells(&cells, expected, true)? {
            return Ok(None);
        }
        for (key, cell) in cells {
            merge_cell(merged.entry(key).or_default(), cell)?;
        }
        if let Some(target) = &mut ordinary {
            let cells = stored_cells(tx, hour)?;
            if event_count(&cells)? != expected || !ordinary::merge(target, cells)? {
                ordinary = None;
            }
        }
    }
    Ok(Some(SpanCells {
        attribution: merged.into_iter().collect(),
        ordinary: ordinary.unwrap_or_default(),
    }))
}

fn publish_cells(tx: &Transaction<'_>, id: i64, cells: ReportCells) -> Result<(), ReportError> {
    let mut ids = HashMap::new();
    let mut rows = Vec::with_capacity(cells.len());
    for ((key, member), cell) in cells {
        let [currency, attribution, provider, model] = key.ids(tx, &mut ids)?;
        let mut row = vec![
            id.into(),
            currency.into(),
            attribution.into(),
            provider.into(),
            model.into(),
        ];
        row.extend(attribution::valued_columns(member, cell, true)?);
        rows.push(row);
    }
    CELLS.publish(tx, params![id], rows)
}
