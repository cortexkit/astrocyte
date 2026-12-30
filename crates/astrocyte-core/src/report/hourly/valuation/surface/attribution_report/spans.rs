//! Finished portions of UTC days, split on the local calendar.
use super::*;

const HOURS_PER_DAY: i64 = 24;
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
pub(super) struct Span {
    pub(super) first: i64,
    pub(super) last: i64,
}

impl Span {
    pub(super) fn interval(self) -> Result<(i64, i64), ReportError> {
        let start = hour_start(self.first)?;
        let last = hour_start(self.last)?;
        Ok((
            start,
            last.checked_add(HOUR_MS).ok_or(ReportError::Calendar)?,
        ))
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
        let bounds = analytics::bounds(start, zone, Grain::Day)?;
        let seam = analytics::slice_end(start, end, bounds.1, zone, Grain::Day)?;
        if seam != end
            && (seam == bounds.1 || crate::calendar::local_date(seam, zone) != Some(date))
        {
            continue;
        }
        if crate::calendar::local_date(end - 1, zone) != Some(date) {
            continue;
        }
        if let Some((span, previous)) = spans.last_mut() {
            if span.last + 1 == hour && *previous == date {
                span.last = hour;
                continue;
            }
        }
        spans.push((
            Span {
                first: hour,
                last: hour,
            },
            date,
        ));
    }
    Ok(spans.into_iter().map(|(span, _)| span).collect())
}

#[derive(Clone, Copy)]
pub(super) struct Built {
    pub(super) id: i64,
    pub(super) span: Span,
}

pub(super) fn built_in(
    conn: &Connection,
    first: i64,
    last: i64,
) -> Result<Vec<Built>, ReportError> {
    // Historical migration fixtures also read from schemas without spans.
    #[cfg(test)]
    if !conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE name='attribution_span')",
        [],
        |r| r.get::<_, bool>(0),
    )? {
        return Ok(Vec::new());
    }
    let mut stmt = conn.prepare_cached("SELECT span_id,first_hour,last_hour FROM attribution_span
        WHERE first_hour>=?1 AND first_hour<=?2 AND last_hour<=?2 AND built=1 ORDER BY first_hour,last_hour DESC")?;
    let rows = stmt.query_map(params![first, last], |row| {
        Ok(Built {
            id: row.get(0)?,
            span: Span {
                first: row.get(1)?,
                last: row.get(2)?,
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

pub(super) struct Ready {
    pub(super) built: Built,
    pub(super) after: usize,
    pub(super) expected: u64,
    pub(super) bounds: (i64, i64),
}

pub(super) fn eligible_spans(
    conn: &Connection,
    parsed: &ParsedReport,
    (from, to): (i64, i64),
    hours: &[HourStatus],
) -> Result<BTreeMap<usize, Vec<Ready>>, ReportError> {
    let mut result = BTreeMap::<_, Vec<_>>::new();
    if hours.is_empty() {
        return Ok(result);
    }
    let first = from.div_euclid(HOUR_MS) + i64::from(from.rem_euclid(HOUR_MS) != 0);
    let last = to.div_euclid(HOUR_MS) - 1;
    'candidate: for built in built_in(conn, first, last)? {
        let span = built.span;
        let (start, end) = span.interval()?;
        let day = span.first.div_euclid(HOURS_PER_DAY) * HOURS_PER_DAY;
        if span.last >= day + HOURS_PER_DAY
            || !day_spans(day, parsed.timezone)?
                .iter()
                .any(|local| local.first <= span.first && span.last <= local.last)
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
        result.entry(first).or_default().push(Ready {
            built,
            after,
            expected,
            bounds,
        });
    }
    Ok(result)
}

#[derive(Default)]
pub(in crate::report::hourly) struct Maintenance {
    zone: Option<Tz>,
    yesterday: i64,
    oldest: Option<i64>,
    walks: Vec<(i64, i64)>,
    remaining: Vec<Span>,
    stale_before: Option<(i64, i64)>,
    work: Option<Work>,
}

struct Work {
    span: Option<Span>,
    day: i64,
    desired: Vec<Span>,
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
        self.work = if let Some(span) = self.remaining.pop() {
            let day = span.first.div_euclid(HOURS_PER_DAY) * HOURS_PER_DAY;
            Some(Work {
                span: Some(span),
                day,
                desired: day_spans(day, zone)?,
            })
        } else if let Some(&(first, next)) = self.walks.last() {
            if first < next {
                *self.walks.last_mut().expect("day walk present") = (first, next - 1);
            } else {
                self.walks.pop();
            }
            self.discover(conn, next * HOURS_PER_DAY, zone)?
        } else {
            self.stale(conn, yesterday, zone)?
        };
        Ok(self.work.is_some())
    }

    fn discover(
        &mut self,
        conn: &Connection,
        day: i64,
        zone: Tz,
    ) -> Result<Option<Work>, ReportError> {
        let desired = day_spans(day, zone)?;
        let stored = day_rows(conn, day)?;
        self.remaining = desired
            .iter()
            .copied()
            .filter(|wanted| !stored.iter().any(|(_, span, _)| span == wanted))
            .collect();
        let span = self.remaining.pop();
        let cleanup = stored.iter().any(|(_, span, _)| !desired.contains(span))
            && all_built(&desired, &stored);
        Ok((span.is_some() || cleanup).then_some(Work { span, day, desired }))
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
        let before = self.stale_before.unwrap_or((ceiling, i64::MIN));
        let span = conn.prepare_cached("SELECT first_hour,last_hour FROM attribution_span INDEXED BY attribution_span_stale
            WHERE built=0 AND (first_hour,last_hour)<(?1,?2) ORDER BY first_hour DESC,last_hour DESC LIMIT 1")?
            .query_row(params![before.0, before.1], |r| {
                Ok(Span { first: r.get(0)?, last: r.get(1)? })
            }).optional()?;
        self.stale_before = span.map(|span| (span.first, span.last));
        let Some(span) = span else { return Ok(None) };
        let day = span.first.div_euclid(HOURS_PER_DAY) * HOURS_PER_DAY;
        let desired = day_spans(day, zone)?;
        Ok(desired.contains(&span).then_some(Work {
            span: Some(span),
            day,
            desired,
        }))
    }

    pub(in crate::report::hourly) fn publish(
        &mut self,
        tx: &Transaction<'_>,
    ) -> Result<bool, ReportError> {
        let Some(Work { span, day, desired }) = self.work.take() else {
            return Ok(false);
        };
        let mut wrote = false;
        if let Some(span) = span {
            let id = tx
                .query_row(
                    "SELECT span_id FROM attribution_span WHERE first_hour=?1 AND last_hour=?2",
                    params![span.first, span.last],
                    |r| r.get(0),
                )
                .optional()?;
            let id = if let Some(id) = id {
                id
            } else {
                wrote = true;
                tx.query_row("INSERT INTO attribution_span(first_hour,last_hour,built) VALUES(?1,?2,0) RETURNING span_id",
                    params![span.first,span.last], |r| r.get(0))?
            };
            if let Some(cells) = merged(tx, span)? {
                publish_cells(tx, id, cells)?;
                tx.execute(
                    "UPDATE attribution_span SET built=1 WHERE span_id=?1 AND built=0",
                    [id],
                )?;
                wrote = true;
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

fn day_rows(conn: &Connection, day: i64) -> Result<Vec<(i64, Span, bool)>, ReportError> {
    let mut stmt = conn.prepare_cached(
        "SELECT span_id,first_hour,last_hour,built FROM attribution_span
        WHERE first_hour>=?1 AND first_hour<?2",
    )?;
    let rows = stmt.query_map(params![day, day + HOURS_PER_DAY], |r| {
        Ok((
            r.get(0)?,
            Span {
                first: r.get(1)?,
                last: r.get(2)?,
            },
            r.get(3)?,
        ))
    })?;
    Ok(rows.collect::<rusqlite::Result<_>>()?)
}

fn all_built(desired: &[Span], stored: &[(i64, Span, bool)]) -> bool {
    desired.iter().all(|wanted| {
        stored
            .iter()
            .any(|(_, span, built)| *built && span == wanted)
    })
}

fn merge_cell(value: &mut ProjectedValue, cell: ProjectedValue) -> Result<(), ReportError> {
    let source = cell.value.recorded;
    let recorded = &mut value.value.recorded;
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
    sum(&mut value.metered, cell.metered)?;
    sum(&mut value.value.numerator, cell.value.numerator)?;
    merge_unvalued(&mut value.value.unvalued, &cell.value.unvalued)?;
    add_count(
        &mut value.stamp_disagreement_calls,
        cell.stamp_disagreement_calls,
    )
}

fn merged(tx: &Transaction<'_>, span: Span) -> Result<Option<ReportCells>, ReportError> {
    // Both the source cells and the publication mark belong to the same writer
    // transaction; no source write can invalidate the span in between.
    let cache = valuation_cache_state(tx)?;
    let hours = read_hours(tx, &cache, span.first, span.last)?;
    if hours
        .iter()
        .any(|hour| !hour.main_current || !hour.split_current)
    {
        return Ok(None);
    }
    let mut dictionary = Dictionary::new(tx, [true; 2]);
    let mut merged = BTreeMap::new();
    for HourStatus { hour, expected, .. } in hours {
        let cells = dictionary.cells(tx, hour, false)?;
        if !current_cells(&cells, expected, true)? {
            return Ok(None);
        }
        for (key, cell) in cells {
            merge_cell(merged.entry(key).or_default(), cell)?;
        }
    }
    Ok(Some(merged.into_iter().collect()))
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
