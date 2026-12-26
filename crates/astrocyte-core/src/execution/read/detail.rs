use super::*;
use crate::fleet_runs::FleetRow;
use crate::report::{allowances::Billing, hourly::atoms};

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DetailRequest {
    pub v: u32,
    pub key: Key,
    #[serde(default, deserialize_with = "present")]
    pub from_ms: Option<i64>,
    #[serde(default, deserialize_with = "present")]
    pub to_ms: Option<i64>,
    pub limit: Option<u32>,
    pub after: Option<String>,
}

#[derive(Debug, Serialize)]
pub struct DetailReply<R> {
    pub v: u32,
    pub row: R,
    pub items: Vec<runs::DetailItem>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub next: Option<String>,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct DetailCursor {
    digest: String,
    time: Option<i64>,
    event: i64,
}

/// A range adds clipped figures without restricting the membership or item walk.
/// `zone` is the one `list` takes.
pub fn detail(
    conn: &Connection,
    request: &DetailRequest,
    computer: Option<&str>,
    clock: StatusSnapshot,
    now_ms: i64,
    zone: Tz,
) -> Result<DetailReply<Row>, Error> {
    reply(
        conn,
        request,
        computer,
        clock,
        now_ms,
        |computer, valuer, candidate, bounds| {
            let allocation = bounds
                .map(|(from, to)| valuer.allocation(from, to))
                .transpose()?;
            let values = amounts::row(
                conn,
                valuer,
                &candidate.identity,
                bounds.zip(allocation.as_ref()),
                &mut Billed::local(conn, zone)?,
            )?;
            candidate.render(conn, computer, values, true)
        },
    )
}

/// The detail this computer gives the others. The row has no plan fees, so none
/// are computed: that would value every plan day of the range on each page.
/// Only the owner serves a run's detail, so its values are already rounded. The
/// computer that asks supplies the free part of each key's days, because it depends on
/// what every computer used.
pub fn shared_detail(
    conn: &Connection,
    request: &DetailRequest,
    computer: Option<&str>,
    clock: StatusSnapshot,
    now_ms: i64,
    billing: &Billing,
) -> Result<DetailReply<FleetRow>, Error> {
    reply(
        conn,
        request,
        computer,
        clock,
        now_ms,
        |computer, valuer, candidate, bounds| {
            let values = amounts::share_row(
                conn,
                valuer,
                &candidate.identity,
                bounds,
                &mut Billed::from(billing),
            )?;
            share::render(conn, computer, candidate, values, true)?.render()
        },
    )
}

/// Everything about a detail except how its row is valued. `row` receives this
/// computer's ID, the valuer, the run and the requested range.
fn reply<R>(
    conn: &Connection,
    request: &DetailRequest,
    computer: Option<&str>,
    clock: StatusSnapshot,
    now_ms: i64,
    row: impl FnOnce(&str, &mut Valuer<'_>, Candidate, Option<(i64, i64)>) -> Result<R, ReportError>,
) -> Result<DetailReply<R>, Error> {
    if request.v != 2 {
        return Err(Error::Refusal("invalid_request"));
    }
    let bounds = match (request.from_ms, request.to_ms) {
        (None, None) => None,
        (Some(from), Some(to)) => {
            runs::check_list_range(from, to)?;
            Some((from, to))
        }
        _ => return Err(Error::Refusal("invalid_range")),
    };
    let n = runs::limit(request.limit, 50, 200)?;
    let digest = hex::encode(Sha256::digest(encode(&(
        "usage.runs.detail/v2",
        &request.key,
        bounds,
    ))?));
    let after: Option<DetailCursor> = request.after.as_deref().map(runs::decode).transpose()?;
    if after.as_ref().is_some_and(|cursor| cursor.digest != digest) {
        return Err(Error::Refusal("invalid_request"));
    }
    let computer = computer.ok_or(ReportError::Integrity("daemon machine ID unavailable"))?;
    if request.key.computer != computer {
        return Err(Error::Refusal("not_found"));
    }
    let candidate = selection::lookup_whole(conn, &request.key.identity, clock)?
        .ok_or(Error::Refusal("not_found"))?;
    let mut valuer = Valuer::new(conn, now_ms)?;
    let row = row(computer, &mut valuer, candidate, bounds)?;

    let mut page: Vec<_> = atoms::call_times(conn, &request.key.identity)?
        .into_iter()
        .map(|(event, time)| (time, event))
        .filter(|pair| {
            after
                .as_ref()
                .is_none_or(|cursor| *pair > (cursor.time, cursor.event))
        })
        .collect();
    page.sort_unstable();
    let more = page.len() > n;
    page.truncate(n);
    let next = page
        .last()
        .filter(|_| more)
        .map(|&(time, event)| {
            encode(&DetailCursor {
                digest,
                time,
                event,
            })
            .map(hex::encode)
        })
        .transpose()?;
    let keys: Vec<_> = page.into_iter().map(|(_, event)| event).collect();
    Ok(DetailReply {
        v: 2,
        row,
        items: runs::detail_items(conn, &keys)?,
        next,
    })
}
