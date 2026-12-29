use super::*;
use crate::fleet_runs::FleetRow;
use crate::report::{
    allowances::{shared::CreditConflicts, Billing},
    hourly::atoms,
};

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq)]
#[serde(rename_all = "snake_case")]
pub enum DetailView {
    Summary,
}

#[derive(Debug, Deserialize)]
#[serde(try_from = "DetailMembers")]
pub struct DetailRequest {
    pub v: u32,
    pub key: Key,
    pub from_ms: Option<i64>,
    pub to_ms: Option<i64>,
    pub limit: Option<u32>,
    pub after: Option<String>,
    pub view: Option<DetailView>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct DetailMembers {
    v: u32,
    key: Key,
    #[serde(default, deserialize_with = "present")]
    from_ms: Option<i64>,
    #[serde(default, deserialize_with = "present")]
    to_ms: Option<i64>,
    #[serde(default, deserialize_with = "present")]
    limit: Option<Option<u32>>,
    #[serde(default, deserialize_with = "present")]
    after: Option<Option<String>>,
    #[serde(default, deserialize_with = "present")]
    view: Option<DetailView>,
}

impl TryFrom<DetailMembers> for DetailRequest {
    type Error = &'static str;

    fn try_from(members: DetailMembers) -> Result<Self, Self::Error> {
        if members.view.is_some() && (members.limit.is_some() || members.after.is_some()) {
            return Err("summary does not accept limit or after");
        }
        Ok(Self {
            v: members.v,
            key: members.key,
            from_ms: members.from_ms,
            to_ms: members.to_ms,
            limit: members.limit.flatten(),
            after: members.after.flatten(),
            view: members.view,
        })
    }
}

#[derive(Debug, Serialize)]
#[serde(untagged)]
pub enum DetailReply<R> {
    Page {
        v: u32,
        row: R,
        items: Vec<runs::DetailItem>,
        #[serde(skip_serializing_if = "Option::is_none")]
        next: Option<String>,
    },
    Summary {
        v: u32,
        row: R,
        whole_pricing: WholePricing,
    },
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct WholePricing {
    pub calls: u64,
    pub unpriced_measurements: u64,
    pub pending_measurements: u64,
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
        |computer, valuer, candidate, bounds, keys| {
            let allocation = bounds
                .map(|(from, to)| valuer.allocation(from, to))
                .transpose()?;
            let values = amounts::row(
                conn,
                valuer,
                &candidate.identity,
                bounds.zip(allocation.as_ref()),
                &mut Billed::local(conn, zone)?,
                Some(keys),
            )?;
            let pricing = values.whole_pricing;
            Ok((candidate.render(conn, computer, values, true)?, pricing))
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
    shared_detail_projected(
        conn,
        request,
        computer,
        clock,
        now_ms,
        &mut Billed::from(billing),
    )
}

/// Detail's hits cover the whole run, independently of the range or item page.
pub fn shared_detail_with_hits(
    conn: &Connection,
    request: &DetailRequest,
    computer: Option<&str>,
    clock: StatusSnapshot,
    now_ms: i64,
    billing: &Billing,
    conflicts: &CreditConflicts,
) -> Result<(DetailReply<FleetRow>, Vec<usize>), Error> {
    let mut billed = Billed::with_conflicts(billing, conflicts);
    let figures = shared_detail_projected(conn, request, computer, clock, now_ms, &mut billed)?;
    Ok((
        figures,
        billed.take_hits().expect("conflict reader collects hits"),
    ))
}

fn shared_detail_projected(
    conn: &Connection,
    request: &DetailRequest,
    computer: Option<&str>,
    clock: StatusSnapshot,
    now_ms: i64,
    billed: &mut Billed,
) -> Result<DetailReply<FleetRow>, Error> {
    reply(
        conn,
        request,
        computer,
        clock,
        now_ms,
        |computer, valuer, candidate, bounds, keys| {
            let values = amounts::share_row(
                conn,
                valuer,
                &candidate.identity,
                bounds,
                billed,
                Some(keys),
            )?;
            let pricing = values.whole_pricing;
            let row = share::render(conn, computer, candidate, values, true)?.render()?;
            Ok((row, pricing))
        },
    )
}

/// Everything about a detail except how its row is valued. Both views pass the
/// same set of calls to the row renderer.
fn reply<R>(
    conn: &Connection,
    request: &DetailRequest,
    computer: Option<&str>,
    clock: StatusSnapshot,
    now_ms: i64,
    row: impl FnOnce(
        &str,
        &mut Valuer<'_>,
        Candidate,
        Option<(i64, i64)>,
        &atoms::CallTimes,
    ) -> Result<(R, WholePricing), ReportError>,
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
    let page = match request.view {
        None => Some(Page::read(request, bounds)?),
        Some(DetailView::Summary) if request.limit.is_none() && request.after.is_none() => None,
        Some(DetailView::Summary) => return Err(Error::Refusal("invalid_request")),
    };
    let computer = computer.ok_or(ReportError::Integrity("daemon machine ID unavailable"))?;
    if request.key.computer != computer {
        return Err(Error::Refusal("not_found"));
    }
    let candidate = selection::lookup_whole(conn, &request.key.identity, clock)?
        .ok_or(Error::Refusal("not_found"))?;
    let mut valuer = Valuer::new(conn, now_ms)?;
    let keys = atoms::call_times(conn, &request.key.identity)?;
    // Refuse an inconsistent observed charge before the row can count it
    // against the billed measurements.
    let observed = if page.is_none() {
        amounts::observed_measurements(conn, &keys)?
    } else {
        0
    };
    let (row, mut whole_pricing) = row(computer, &mut valuer, candidate, bounds, &keys)?;
    if let Some(page) = page {
        page.render(conn, row, keys)
    } else {
        whole_pricing.unpriced_measurements = whole_pricing
            .unpriced_measurements
            .checked_add(observed)
            .ok_or(ReportError::Arithmetic)?;
        Ok(DetailReply::Summary {
            v: 2,
            row,
            whole_pricing,
        })
    }
}

struct Page {
    limit: usize,
    digest: String,
    after: Option<DetailCursor>,
}

impl Page {
    fn read(request: &DetailRequest, bounds: Option<(i64, i64)>) -> Result<Self, Error> {
        let limit = runs::limit(request.limit, 50, 200)?;
        let digest = hex::encode(Sha256::digest(encode(&(
            "usage.runs.detail/v2",
            &request.key,
            bounds,
        ))?));
        let after: Option<DetailCursor> = request.after.as_deref().map(runs::decode).transpose()?;
        if after.as_ref().is_some_and(|cursor| cursor.digest != digest) {
            return Err(Error::Refusal("invalid_request"));
        }
        Ok(Self {
            limit,
            digest,
            after,
        })
    }

    fn render<R>(
        self,
        conn: &Connection,
        row: R,
        keys: atoms::CallTimes,
    ) -> Result<DetailReply<R>, Error> {
        let mut page: Vec<_> = keys
            .into_iter()
            .map(|(event, time)| (time, event))
            .filter(|pair| {
                self.after
                    .as_ref()
                    .is_none_or(|cursor| *pair > (cursor.time, cursor.event))
            })
            .collect();
        page.sort_unstable();
        let more = page.len() > self.limit;
        page.truncate(self.limit);
        let next = page
            .last()
            .filter(|_| more)
            .map(|&(time, event)| {
                encode(&DetailCursor {
                    digest: self.digest,
                    time,
                    event,
                })
                .map(hex::encode)
            })
            .transpose()?;
        let keys: Vec<_> = page.into_iter().map(|(_, event)| event).collect();
        Ok(DetailReply::Page {
            v: 2,
            row,
            items: runs::detail_items(conn, &keys)?,
            next,
        })
    }
}
