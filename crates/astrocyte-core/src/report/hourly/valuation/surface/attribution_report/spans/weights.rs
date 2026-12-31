use super::*;

#[derive(Deserialize)]
struct RecordedCount {
    cell: EventCount,
}

#[derive(Deserialize)]
struct EventCount {
    events: u64,
}

fn read(
    conn: &Connection,
    span: Built,
    weights: &mut Vec<(PlanRecordId, i128)>,
) -> Result<u64, ReportError> {
    // The count checks the entire population. Only plan cells need their keys
    // and weights decoded; list price does not use the attribution dictionary.
    let mut stmt = conn.prepare_cached(
        "SELECT recorded,cell_key,list_numerator
         FROM valuation_span_cell WHERE span_id=?1",
    )?;
    let mut rows = stmt.query([span.id])?;
    let mut count = 0;
    while let Some(row) = rows.next()? {
        let recorded: RecordedCount = decode(required_text_column(row, 0)?)?;
        add_count(&mut count, recorded.cell.events)?;
        if required_text_column(row, 2)? == "0" {
            continue;
        }
        let (dimensions, payer, member): (_, Option<String>, PlanMember) =
            decode(required_text_column(row, 1)?)?;
        if let Some(record) = member
            .record
            .filter(|_| key_origin(&(dimensions, None, payer)) != Origin::Unmanaged)
        {
            weights.push((record, parse_exact(row.get(2)?)?));
        }
    }
    Ok(count)
}

/// A Runs fee denominator covers the full UTC day, irrespective of the
/// request's range, filters or zone. Even the two parts of a cut hour can
/// supply its weights, but only together and with the full hour's population.
pub(in crate::report::hourly::valuation) fn day_weights(
    conn: &Connection,
    (day, end): (i64, i64),
    hours: &[HourStatus],
) -> Result<Option<DayWeights>, ReportError> {
    if hours.iter().any(|hour| !hour.span_current()) {
        return Ok(None);
    }
    if hours.is_empty() {
        return Ok(Some(DayWeights::default()));
    }
    let mut candidates = built_in(conn, day.div_euclid(HOUR_MS), (end - 1).div_euclid(HOUR_MS))?;
    candidates.sort_unstable_by_key(|built| built.span.range);
    let mut cover = BTreeMap::new();
    for built in candidates.into_iter().rev() {
        let span = built.span;
        let (from, to) = span.range;
        if from >= day
            && from < to
            && to <= end
            && (to == end || cover.contains_key(&to))
            && (span.whole()
                || (span.first == span.last
                    && from.div_euclid(HOUR_MS) == span.first
                    && (to - 1).div_euclid(HOUR_MS) == span.last))
        {
            cover.entry(from).or_insert(built);
        }
    }
    if !cover.contains_key(&day) {
        return Ok(None);
    }

    let mut population = BTreeMap::new();
    let mut covered = Vec::new();
    let mut at = day;
    while let Some(built) = cover.get(&at).copied() {
        let span = built.span;
        add_count(
            population.entry((span.first, span.last)).or_default(),
            read(conn, built, &mut covered)?,
        )?;
        at = span.range.1;
    }
    for ((first, last), found) in population {
        let start = hours.partition_point(|hour| hour.hour.number < first);
        let after = hours.partition_point(|hour| hour.hour.number <= last);
        let mut expected = 0;
        for hour in &hours[start..after] {
            add_count(&mut expected, hour.expected)?;
        }
        if found != expected {
            return Ok(None);
        }
    }
    let mut weights = DayWeights::default();
    for (record, numerator) in covered {
        weights.weights.checked_add(
            DayMember {
                day_start_ms: day,
                member: record.into_member(),
            },
            numerator,
        )?;
    }
    Ok(Some(weights))
}
