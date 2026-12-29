use super::*;
use crate::fleet_runs::{Read, RunsPart, ShareRow};
use crate::report::allowances::{shared::CreditConflicts, Billing};

/// Read one computer's share of a fleet page. The caller supplies one read
/// transaction and the daemon's own machine ID, not an ID from the fleet request.
/// The fleet read supplies pagination instead of the list request's local cursor.
/// `billing` is the free part of each key's days, from what every computer used.
pub fn runs_part(
    conn: &Connection,
    request: &ListRequest,
    computer: Option<&str>,
    clock: StatusSnapshot,
    now_ms: i64,
    read: Read<'_>,
    billing: &Billing,
) -> Result<RunsPart, Error> {
    read_projected_part(
        conn,
        request,
        computer,
        clock,
        now_ms,
        read,
        Billed::from(billing),
    )
    .map(|(figures, _)| figures)
}

/// A fleet page's figures, selected range hits, and whole-run hits per candidate.
pub type RunsPartHits = (RunsPart, Vec<usize>, Vec<Vec<usize>>);

#[allow(clippy::too_many_arguments)] // The credit plan adds a separate index to the existing share inputs.
pub fn runs_part_with_hits(
    conn: &Connection,
    request: &ListRequest,
    computer: Option<&str>,
    clock: StatusSnapshot,
    now_ms: i64,
    read: Read<'_>,
    billing: &Billing,
    conflicts: &CreditConflicts,
) -> Result<RunsPartHits, Error> {
    let (figures, hits) = read_projected_part(
        conn,
        request,
        computer,
        clock,
        now_ms,
        read,
        Billed::with_conflicts(billing, conflicts),
    )?;
    let (range, rows) = hits.expect("conflict reader collects hits");
    Ok((figures, range, rows))
}

type HitSets = (Vec<usize>, Vec<Vec<usize>>);

fn read_projected_part(
    conn: &Connection,
    request: &ListRequest,
    computer: Option<&str>,
    clock: StatusSnapshot,
    now_ms: i64,
    read: Read<'_>,
    mut billed: Billed,
) -> Result<(RunsPart, Option<HitSets>), Error> {
    if request.v != 2 || !(1..=200).contains(&read.limit) {
        return Err(Error::Refusal("invalid_request"));
    }
    let range = RangeRequest::from(request);
    runs::check_list_range(range.from_ms, range.to_ms)?;
    let revision =
        revision(conn).map_err(|_| ReportError::Integrity("cannot read execution revision"))?;
    if read
        .first_revision
        .is_some_and(|first| !(0..=revision).contains(&first))
    {
        return Err(Error::Refusal("invalid_request"));
    }
    let computer = computer.ok_or(ReportError::Integrity("daemon machine ID unavailable"))?;
    let query = selection::Query::new(&range, clock, now_ms)?;
    let mut valuer = Valuer::new(conn, now_ms)?;
    let (count, amounts) = refresh::range_amounts(conn, &mut valuer, &range, &query, &mut billed)?;
    let totals = amounts.share_totals(&range, count)?;
    let mut hits = billed.take_hits().map(|range| (range, Vec::new()));
    let retired = read
        .first_revision
        .map(|first| retired(conn, computer, first))
        .transpose()?
        .unwrap_or_default();
    let mut rows = Vec::new();
    let mut next = None;
    if !read.figures_only {
        let after = read.position.map(|position| selection::PageAfter {
            sort_start_ms: position.sort_start_ms,
            kind: &position.kind,
            id: &position.id,
            includes_equal: position.includes_equal_on(computer),
        });
        let candidates = measure("selection", || query.select(conn, after, read.limit))?;
        let more = candidates.len() > read.limit;
        for candidate in candidates.into_iter().take(read.limit) {
            let values = measure("row_figures", || {
                amounts::share_row(
                    conn,
                    &mut valuer,
                    &candidate.identity,
                    Some(range.bounds()),
                    &mut billed,
                    None,
                )
            })?;
            rows.push(measure("row_metadata", || {
                render(conn, computer, candidate, values, false)
            })?);
            if let Some((_, row_hits)) = &mut hits {
                row_hits.push(billed.take_hits().expect("conflict reader collects hits"));
            }
        }
        // The merger only needs to know whether this computer has more rows;
        // it builds the next fleet position from the last row it emits.
        next = rows
            .last()
            .filter(|_| more)
            .map(|row| encode(&row.position()).map(hex::encode))
            .transpose()?;
    }
    Ok((
        RunsPart {
            revision,
            rows,
            retired,
            next,
            totals,
        },
        hits,
    ))
}

pub(super) fn render(
    conn: &Connection,
    computer: &str,
    candidate: Candidate,
    values: amounts::RowAmounts<crate::fleet_runs::Figures<crate::fleet_runs::ExactListValue>>,
    with_references: bool,
) -> Result<ShareRow, ReportError> {
    #[derive(Serialize)]
    struct Metadata {
        #[serde(flatten)]
        timing: RowTiming,
        status: Status,
        #[serde(flatten)]
        metadata: RowMetadata,
    }

    let RowHeader {
        key,
        sort_start_ms,
        timing,
        status,
        metadata,
    } = candidate.header(conn, computer, values.no_calls, with_references)?;
    let serde_json::Value::Object(metadata) = serde_json::to_value(Metadata {
        timing,
        status,
        metadata,
    })
    .map_err(|_| ReportError::Integrity("cannot encode shared runs row metadata"))?
    else {
        return Err(ReportError::Integrity("invalid shared runs row metadata"));
    };
    Ok(ShareRow {
        key,
        sort_start_ms,
        range: values.range,
        whole: values.whole,
        models: values
            .models
            .into_iter()
            .map(
                |Model {
                     provider,
                     model,
                     range,
                     whole,
                 }| crate::fleet_runs::Model {
                    provider,
                    model,
                    range,
                    whole,
                },
            )
            .collect(),
        metadata,
    })
}
