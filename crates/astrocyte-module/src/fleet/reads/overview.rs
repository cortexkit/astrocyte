use std::time::Duration;

use astrocyte_core::report::overview::{self, OverviewPart};
use tokio::time::Instant;

use super::{
    json, map_report_error, share_read, value, BTreeMap, Billing, BillingRead, Failure, OpResult,
    Origin, Reply, Selection, Session, SharePart, SharedState,
};

const OVERVIEW_PEER_BUDGET: Duration = Duration::from_secs(15);

pub(crate) fn read_overview(state: &SharedState, selection: &Selection, now: i64) -> OpResult {
    let deadline = Instant::now() + OVERVIEW_PEER_BUDGET;
    let session = Session::discover_with_deadline(state, Some(deadline))?;
    let (billing, rejected) = match selection.origin() {
        Origin::CortexKit => session.billing(state, now, BillingRead::Overview(selection))?,
        Origin::Unmanaged => (Billing::default(), BTreeMap::new()),
    };

    let mut params = value(selection.request())?;
    params["now_ms"] = json!(now);
    if let Some(part) = billing.part() {
        params["allowance"] = json!(part);
    }
    let share = share_read::encode(SharePart::Overview, params)?;
    let (computers, peers) = session.all_checked(share, rejected, |id, reply: &OverviewPart| {
        overview::check_peer(selection, now, id, reply)
            .map_err(|error| Failure::Invalid(format!("overview share: {error:?}")))
    })?;

    let local = state.with_read_op(|conn| {
        overview::read_billed_parts(conn, selection, now, &billing).map_err(map_report_error)
    })?;
    let mut parts: BTreeMap<_, _> = peers
        .into_iter()
        .map(|(id, reply)| (id, reply.reports))
        .collect();
    parts.insert(session.local.clone(), local);
    let reports =
        overview::merge(selection, now, &session.local, parts).map_err(map_report_error)?;
    let response = overview::project_fleet(selection, &reports).map_err(map_report_error)?;
    value(Reply {
        response,
        computers,
    })
}
