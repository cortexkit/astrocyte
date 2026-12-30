use std::time::Duration;

use astrocyte_core::report::overview::{self, OverviewPart};
use serde::{de, Deserialize, Deserializer};
use tokio::time::Instant;

use super::{
    json, map_report_error, share_read, split_figure_replies, value, BTreeMap, Billing,
    BillingRead, Failure, OpResult, Origin, Reply, Selection, Session, SharePart, SharedState,
};

const OVERVIEW_PEER_BUDGET: Duration = Duration::from_secs(15);

struct CompactOverview(OverviewPart);

impl<'de> Deserialize<'de> for CompactOverview {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        #[derive(Deserialize)]
        #[serde(deny_unknown_fields)]
        struct Fields {
            overview_v1: String,
        }

        struct Object;
        impl<'de> de::Visitor<'de> for Object {
            type Value = CompactOverview;

            fn expecting(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                formatter.write_str("an object containing overview_v1")
            }

            fn visit_map<A: de::MapAccess<'de>>(self, map: A) -> Result<Self::Value, A::Error> {
                let fields = Fields::deserialize(de::value::MapAccessDeserializer::new(map))?;
                OverviewPart::decode_compact(&fields.overview_v1)
                    .map(CompactOverview)
                    .map_err(|error| de::Error::custom(format_args!("{error:?}")))
            }
        }

        // A derived struct also accepts a JSON array; the wire reply must be an object.
        deserializer.deserialize_map(Object)
    }
}

pub(crate) fn read_overview(
    state: &SharedState,
    selection: &Selection,
    now: i64,
    shared: bool,
) -> OpResult {
    let deadline = Instant::now() + OVERVIEW_PEER_BUDGET;
    let session = Session::discover_with_deadline(state, Some(deadline))?;
    let mut params = value(selection.request())?;
    params["now_ms"] = json!(now);
    let check = |id: &str, reply: &CompactOverview| {
        overview::check_peer(selection, now, id, &reply.0)
            .map_err(|error| Failure::Invalid(format!("overview share: {error:?}")))
    };
    // Credit never applies to usage outside CortexKit, so there is no history to share.
    let (computers, peers, local, warnings) = if shared && selection.origin() == Origin::CortexKit {
        let (credit, rejected) =
            session.shared_credit(state, now, BillingRead::Overview(selection))?;
        let share = share_read::encode(SharePart::Overview, params)?;
        let (computers, peers) = session.all_shared_checked(&share, &credit, rejected, check)?;
        let (peers, mut hits) = split_figure_replies(peers);
        let (local, local_hits) = state.with_read_op(|conn| {
            match &credit.conflicts {
                Some(conflicts) => overview::read_billed_parts_with_hits(
                    conn,
                    selection,
                    now,
                    &credit.billing,
                    conflicts,
                ),
                None => overview::read_billed_parts(conn, selection, now, &credit.billing)
                    .map(|part| (part, Vec::new())),
            }
            .map_err(map_report_error)
        })?;
        hits.extend(local_hits);
        (computers, peers, local, Some(credit.warnings(hits)))
    } else {
        let (billing, rejected) = match selection.origin() {
            Origin::CortexKit => session.billing(state, now, BillingRead::Overview(selection))?,
            Origin::Unmanaged => (Billing::default(), BTreeMap::new()),
        };
        if let Some(part) = billing.part() {
            params["allowance"] = json!(part);
        }
        let share = share_read::encode(SharePart::Overview, params)?;
        let (computers, peers) = session.all_checked(share, rejected, check)?;
        let local = state.with_read_op(|conn| {
            overview::read_billed_parts(conn, selection, now, &billing).map_err(map_report_error)
        })?;
        (computers, peers, local, shared.then(Vec::new))
    };
    let mut parts: BTreeMap<_, _> = peers
        .into_iter()
        .map(|(id, reply)| (id, reply.0.reports))
        .collect();
    parts.insert(session.local.clone(), local);
    let reports =
        overview::merge(selection, now, &session.local, parts).map_err(map_report_error)?;
    let response = overview::project_fleet(selection, &reports).map_err(map_report_error)?;
    value(Reply {
        response,
        computers,
        credit_warnings: warnings,
    })
}
