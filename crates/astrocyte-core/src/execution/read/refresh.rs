use super::*;
use crate::report::hourly::valuation::fees::Allocation;
use rusqlite::OptionalExtension;
use std::sync::{Arc, Mutex};

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RowsRequest {
    pub v: u32,
    pub keys: Vec<Key>,
    pub from_ms: i64,
    pub to_ms: i64,
    #[serde(default, rename = "where")]
    pub filters: Filters,
    #[serde(default)]
    pub include_unmanaged: bool,
}

#[derive(Debug, Serialize)]
pub struct RowsReply {
    pub v: u32,
    pub revision: i64,
    pub rows: Vec<Row>,
    retired: Vec<Retired>,
    left: Vec<Key>,
    pub totals: Totals,
}

/// A bounded cache for one store. A list followed by a refresh of its visible
/// keys can reuse the filter-wide totals and range fee allocation.
#[derive(Default)]
pub struct TotalsCache(Mutex<Option<Entry>>);

pub(super) struct RangeFigures {
    pub(super) totals: Totals,
    pub(super) allocation: Allocation,
    /// Holds the usage of the range's months, so a row reads only the others it needs.
    pub(super) billed: Billed,
}

#[derive(Clone, Copy, PartialEq, Eq)]
struct Boundary {
    current: TotalsCacheStamp,
    range_started: bool,
}

struct Entry {
    scope: String,
    boundary: Boundary,
    figures: Arc<RangeFigures>,
}

impl Boundary {
    fn matches(self, other: Self, conn: &Connection) -> Result<bool, ReportError> {
        if self.range_started != other.range_started
            || self.current.revision != other.current.revision
            || self.current.figure_watermark != other.current.figure_watermark
            || self.current.fee_day != other.current.fee_day
        {
            return Ok(false);
        }
        // A read can see an input go stale or activity expire before the next
        // tick advances the persisted revision. Check the same indexed bounds.
        super::super::status::status_changed(conn, self.current.status, other.current.status)
            .map(|changed| !changed)
            .map_err(|_| ReportError::Integrity("cannot compare execution status"))
    }
}

pub(super) fn range_figures(
    conn: &Connection,
    valuer: &mut Valuer<'_>,
    range: &RangeRequest<'_>,
    query: &selection::Query,
    clock: StatusSnapshot,
    zone: Tz,
    cache: Option<&TotalsCache>,
) -> Result<Arc<RangeFigures>, ReportError> {
    let lookup = cache
        .map(|cache| {
            let scope = format!("{} {}", range.digest("runs-v2-totals")?, zone.name());
            let boundary = Boundary {
                current: totals_cache_stamp(conn, clock, valuer.now_ms)?,
                range_started: valuer.now_ms >= range.from_ms,
            };
            Ok::<_, ReportError>((cache, scope, boundary))
        })
        .transpose()?;
    if let Some((cache, scope, boundary)) = &lookup {
        let entry = cache
            .0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if let Some(entry) = entry.as_ref() {
            if entry.scope == *scope && entry.boundary.matches(*boundary, conn)? {
                return Ok(Arc::clone(&entry.figures));
            }
        }
    }
    let mut billed = Billed::local(conn, zone)?;
    let (count, amounts) = range_amounts(conn, valuer, range, query, &mut billed)?;
    let allocation = measure("allocation", || {
        valuer.allocation(range.from_ms, range.to_ms)
    })?;
    let totals = measure("totals", || amounts.totals(range, count, &allocation))?;
    let figures = Arc::new(RangeFigures {
        totals,
        allocation,
        billed,
    });
    if let Some((cache, scope, boundary)) = lookup {
        *cache
            .0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = Some(Entry {
            scope,
            boundary,
            figures: Arc::clone(&figures),
        });
    }
    Ok(figures)
}

pub(super) fn range_amounts(
    conn: &Connection,
    valuer: &mut Valuer<'_>,
    range: &RangeRequest<'_>,
    query: &selection::Query,
    billed: &mut Billed,
) -> Result<(Count, amounts::Range), ReportError> {
    let count = query.count(conn)?;
    let amounts = measure("range", || {
        amounts::Range::read(conn, valuer, range, query, billed)
    })?;
    Ok((count, amounts))
}

/// Refresh only the supplied keys. Totals cover all matching executions and
/// ungrouped usage, not just the keys on screen. `zone` is the one `list` takes.
pub fn rows(
    conn: &Connection,
    request: &RowsRequest,
    computer: Option<&str>,
    clock: StatusSnapshot,
    now_ms: i64,
    zone: Tz,
    cache: &TotalsCache,
) -> Result<RowsReply, Error> {
    if request.v != 2 || request.keys.len() > 200 {
        return Err(Error::Refusal("invalid_request"));
    }
    let range = RangeRequest {
        from_ms: request.from_ms,
        to_ms: request.to_ms,
        filters: &request.filters,
        include_unmanaged: request.include_unmanaged,
    };
    runs::check_list_range(range.from_ms, range.to_ms)?;
    let revision =
        revision(conn).map_err(|_| ReportError::Integrity("cannot read execution revision"))?;
    let computer = computer.ok_or(ReportError::Integrity("daemon machine ID unavailable"))?;
    let query = selection::Query::new(&range, clock, now_ms)?;
    let mut valuer = Valuer::new(conn, now_ms)?;
    let figures = range_figures(conn, &mut valuer, &range, &query, clock, zone, Some(cache))?;
    let mut billed = figures.billed.clone();
    let mut reply = RowsReply {
        v: 2,
        revision,
        rows: Vec::new(),
        retired: Vec::new(),
        left: Vec::new(),
        totals: figures.totals.clone(),
    };
    let mut replacement = conn.prepare_cached(
        "SELECT r.kind,r.name FROM execution_local_id k
         CROSS JOIN execution_key e ON e.execution_id=k.local_id
         CROSS JOIN execution_local_id r ON r.local_id=e.replaced_by
         WHERE (k.kind,k.name)=(?1,?2) AND e.state='retired'",
    )?;
    for requested in &request.keys {
        if requested.computer == computer {
            if let Some(candidate) = query.lookup(conn, &requested.identity)? {
                let values = amounts::row(
                    conn,
                    &mut valuer,
                    &candidate.identity,
                    Some((range.bounds(), &figures.allocation)),
                    &mut billed,
                    None,
                )?;
                reply
                    .rows
                    .push(candidate.render(conn, computer, values, false)?);
                continue;
            }
            let (kind, id) = requested.identity.storage_parts();
            if let Some(pair) = replacement
                .query_row(params![kind, id], |r| Ok((r.get(0)?, r.get(1)?)))
                .optional()?
            {
                reply.retired.push(Retired {
                    key: requested.clone(),
                    replaced_by: Some(key(computer, identity(pair)?)),
                });
                continue;
            }
        }
        reply.left.push(requested.clone());
    }
    Ok(reply)
}
