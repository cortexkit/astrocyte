//! Independent projections share ledger reads and revision checks, not report keys.
use super::valuation::{PlanMember, Recorded, ValuedCell};
use super::{row_diff::Table, *};
pub(crate) use crate::attribution::Attribution;
use crate::broca::ScopeStamp;
use crate::usage_origin::{self, Origin};
use serde::{Deserialize, Serialize};

pub(super) const CELLS: Table = Table {
    name: "attribution_cell",
    keys: &[
        "kind",
        "hour_number",
        "currency",
        "attribution",
        "provider",
        "model",
    ],
    values: &["payload"],
    owned: "kind=?1 AND hour_number=?2",
};
pub(super) const VALUATION_CELLS: Table = Table {
    name: "attribution_valuation_cell",
    keys: &[
        "kind",
        "hour_number",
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
    owned: "kind=?1 AND hour_number=?2",
};

impl Attribution {
    pub fn dictionary_value(&self) -> Result<Option<String>, ReportError> {
        // The fixed null dictionary row represents Not attributed, avoiding a
        // second spelling for the all-null tuple in persisted summary keys.
        if self == &Self::default() {
            Ok(None)
        } else {
            encode(self).map(Some)
        }
    }
}

// Private dictionary tag for outside attribution cells. Inside values stay SQL
// NULL (id 0) for the all-null tuple or a plain JSON Attribution object, so a
// two-element JSON array never collides with an inside spelling. Keeping the tag
// outside `Attribution` itself means it never enters public dimensions and Runs
// cells, which encode `Attribution` directly, never carry it.
const UNMANAGED_TUPLE_TAG: &str = "unmanaged";

fn unmanaged_dictionary_value(attribution: &Attribution) -> Result<String, ReportError> {
    encode(&(UNMANAGED_TUPLE_TAG, attribution))
}

/// Reads a private attribution dictionary value into its attribution tuple and
/// origin. Outside cells always store a tagged array, including when their
/// attribution tuple is all null, so they never share the NULL dictionary row
/// with an inside unattributed cell.
pub(super) fn decode_dictionary_tuple(
    value: Option<&str>,
) -> Result<(Attribution, Origin), ReportError> {
    let Some(text) = value else {
        return Ok((Attribution::default(), Origin::CortexKit));
    };
    if text.trim_start().starts_with('[') {
        let (tag, attribution): (String, Attribution) = serde_json::from_str(text)
            .map_err(|_| ReportError::Integrity("invalid attribution origin tuple"))?;
        if tag != UNMANAGED_TUPLE_TAG {
            return Err(ReportError::Integrity("unknown attribution origin tag"));
        }
        Ok((attribution, Origin::Unmanaged))
    } else {
        serde_json::from_str::<Attribution>(text)
            .map(|attribution| (attribution, Origin::CortexKit))
            .map_err(|_| ReportError::Integrity("invalid attribution tuple"))
    }
}

#[derive(Default)]
pub(super) struct ScopeStamps {
    broca: HashMap<i64, (ScopeStamp, String)>,
    media: HashMap<i64, MediaAttribution>,
}

struct MediaAttribution {
    agent: Option<String>,
    purpose: Option<String>,
    device: Option<String>,
}

impl MediaAttribution {
    fn workload(&self) -> Option<&str> {
        self.purpose.as_deref().map(|purpose| match purpose {
            "voice_call" | "dictation" | "voice_message" => purpose,
            _ => "other",
        })
    }
}

pub(super) fn stamps_sql(events: &str) -> String {
    format!(
        "SELECT s.event_key,s.agent_id,s.agent_run_id,s.flow_id,s.call_kind
             FROM ({events}) e
             CROSS JOIN broca_scope_stamp s ON s.event_key=e.event_key"
    )
}

pub(super) fn stamps(conn: &Connection, filter: &str) -> Result<ScopeStamps, ReportError> {
    read_stamps(
        conn,
        &format!("SELECT event_key FROM usage_event WHERE {filter}"),
        &[],
    )
}

/// A credit applies only to the keys selected by the allowance reader. Even
/// one such call in a busy hour used to fetch the owners of the whole hour.
pub(super) fn credit_stamps(
    conn: &Connection,
    ledger: &Ledger,
) -> Result<ScopeStamps, ReportError> {
    let ids = ledger
        .events
        .iter()
        .map(|event| event.key)
        .collect::<Vec<_>>();
    read_stamps(
        conn,
        "SELECT value AS event_key FROM json_each(?1)",
        &[encode(&ids)?],
    )
}

fn read_stamps(
    conn: &Connection,
    events: &str,
    params: &[String],
) -> Result<ScopeStamps, ReportError> {
    let mut statement = conn.prepare(&stamps_sql(events))?;
    let rows = statement.query_map(rusqlite::params_from_iter(params.iter()), |row| {
        Ok((
            row.get(0)?,
            (
                ScopeStamp {
                    agent_id: row.get(1)?,
                    agent_run_id: row.get(2)?,
                    flow_id: row.get(3)?,
                },
                row.get(4)?,
            ),
        ))
    })?;
    let broca = rows.collect::<rusqlite::Result<_>>()?;
    let mut statement = conn.prepare(&format!(
        "SELECT c.event_key,c.agent_id,c.purpose,
                CASE WHEN json_type(c.device,'$.name')='text' THEN json_extract(c.device,'$.name') END
         FROM ({events}) e
         CROSS JOIN media_caller c ON c.event_key=e.event_key"
    ))?;
    let rows = statement.query_map(rusqlite::params_from_iter(params.iter()), |row| {
        Ok((
            row.get(0)?,
            MediaAttribution {
                agent: row.get(1)?,
                purpose: row.get(2)?,
                device: row.get(3)?,
            },
        ))
    })?;
    Ok(ScopeStamps {
        broca,
        media: rows.collect::<rusqlite::Result<_>>()?,
    })
}

#[cfg(test)]
thread_local! {
    pub(super) static LEGACY_SESSION_READS: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

pub(super) fn prefetch_sessions(
    resolver: &mut crate::attribution::Resolver,
    conn: &Connection,
    ledger: &Ledger,
) {
    #[cfg(test)]
    if LEGACY_SESSION_READS.get() {
        return;
    }
    resolver.prefetch_sessions(
        conn,
        ledger.events.iter().filter_map(|event| {
            let (runner, session) = event.attribution_runner.zip(event.session)?;
            Some((ledger.values.name(runner), ledger.values.name(session)))
        }),
    );
}

pub(super) fn resolve(
    resolver: &mut crate::attribution::Resolver,
    conn: &Connection,
    ledger: &Ledger,
    event: &LedgerEvent,
    stamps: &ScopeStamps,
) -> Result<(Attribution, bool), ReportError> {
    let tuple = resolver
        .resolve(
            conn,
            event.attribution_runner.map(|id| ledger.values.name(id)),
            event.session.map(|id| ledger.values.name(id)),
            event.run_ref.map(|id| ledger.values.name(id)),
            event.flow_ref.map(|id| ledger.values.name(id)),
            event.occurred_at_ms,
        )
        .map_err(|_| ReportError::Integrity("invalid attribution evidence"))?;
    match stamps.broca.get(&event.key) {
        Some((stamp, kind)) => resolver
            .apply_stamp(conn, tuple, stamp, kind, event.occurred_at_ms)
            .map_err(|_| ReportError::Integrity("invalid attribution evidence")),
        None => Ok(match stamps.media.get(&event.key) {
            Some(caller) => tuple.with_media_caller(
                caller.agent.as_deref(),
                caller.workload(),
                caller.device.as_deref(),
            ),
            None => (tuple, false),
        }),
    }
}

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub(super) struct AttributionKey {
    pub(super) currency: Option<String>,
    pub(super) attribution: Attribution,
    pub(super) origin: Origin,
    pub(super) provider: Option<String>,
    pub(super) model: Option<String>,
}
impl AttributionKey {
    pub(super) fn new(key: &Key, attribution: &Attribution) -> Self {
        Self {
            currency: key.1.clone(),
            attribution: attribution.clone(),
            origin: usage_origin::classify(
                key.0[Grouping::Producer as usize].as_deref().unwrap_or(""),
                key.0[Grouping::Runner as usize].as_deref(),
            ),
            provider: key.0[Grouping::Provider as usize].clone(),
            model: key.0[Grouping::Model as usize].clone(),
        }
    }
    pub(super) fn ids(
        &self,
        tx: &Transaction<'_>,
        values: &mut HashMap<Option<String>, i64>,
    ) -> Result<[i64; 4], ReportError> {
        let mut ids = [0; 4];
        let tuple = match self.origin {
            Origin::CortexKit => self.attribution.dictionary_value()?,
            Origin::Unmanaged => Some(unmanaged_dictionary_value(&self.attribution)?),
        };
        for (id, text) in ids
            .iter_mut()
            .zip([&self.currency, &tuple, &self.provider, &self.model])
        {
            *id = value_id(tx, values, text)?;
        }
        Ok(ids)
    }
}

#[derive(Default)]
pub(super) struct Projection {
    pub(super) cells: BTreeMap<AttributionKey, Payload>,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(from = "ReadPayload")]
pub(super) struct Payload {
    #[serde(flatten)]
    pub(super) recorded: Recorded,
    // A pending hour has no list values. Keep its contributing summary
    // keys until rates arrive so reports can defer the right plan fees.
    #[serde(skip_serializing_if = "BTreeSet::is_empty")]
    pub(super) pending_keys: BTreeSet<Key>,
    // The projection no longer has charge_basis in its key. Preserve its
    // exact metered portion before combining different charge bases.
    #[serde(with = "exact")]
    pub(super) metered: i128,
    #[serde(skip_serializing_if = "crate::report::is_zero_calls")]
    pub(super) stamp_disagreement_calls: u64,
}

// Decode known fields directly rather than buffering the entire nested JSON
// through serde flatten. The stored representation stays byte-identical.
#[derive(Deserialize)]
struct ReadPayload {
    #[serde(default)]
    pending_keys: BTreeSet<Key>,
    #[serde(default)]
    base_rate_tier_untested_tokens: i64,
    cell: Cell,
    quantities: Vec<(QuantityKey, Quantity)>,
    money: Vec<((i64, String), Money)>,
    #[serde(with = "exact")]
    metered: i128,
    #[serde(default)]
    stamp_disagreement_calls: u64,
}
impl From<ReadPayload> for Payload {
    fn from(value: ReadPayload) -> Self {
        Self {
            recorded: Recorded {
                base_rate_tier_untested_tokens: value.base_rate_tier_untested_tokens,
                cell: value.cell,
                quantities: value.quantities,
                money: value.money,
            },
            metered: value.metered,
            pending_keys: value.pending_keys,
            stamp_disagreement_calls: value.stamp_disagreement_calls,
        }
    }
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(super) struct ProjectedValue {
    pub(super) value: ValuedCell,
    pub(super) metered: i128,
    pub(super) stamp_disagreement_calls: u64,
    pub(super) original_keys: BTreeSet<Key>,
}
impl Projection {
    fn merge(
        &mut self,
        tuple: &Attribution,
        disagrees: bool,
        data: &Data,
    ) -> Result<(), ReportError> {
        for (key, cell) in &data.cells {
            let projected = self
                .cells
                .entry(AttributionKey::new(key, tuple))
                .or_default();
            if key.0[Grouping::ChargeBasis as usize].as_deref() == Some("metered_api") {
                sum(&mut projected.metered, cell.total)?;
            }
            projected.recorded.cell.merge_recorded(cell)?;
            if disagrees {
                add_count(&mut projected.stamp_disagreement_calls, cell.events)?;
            }
        }
        for ((key, qkey), q) in &data.quantities {
            valuation::merge_quantity(
                &mut self
                    .cells
                    .entry(AttributionKey::new(key, tuple))
                    .or_default()
                    .recorded
                    .quantities,
                qkey,
                q,
            )?;
        }
        for ((key, kind, currency), money) in &data.money {
            valuation::merge_money(
                &mut self
                    .cells
                    .entry(AttributionKey::new(key, tuple))
                    .or_default()
                    .recorded
                    .money,
                &(*kind, currency.clone()),
                money,
            )?;
        }
        Ok(())
    }
    pub(super) fn len(&self) -> usize {
        self.cells.len()
    }
    pub(super) fn replace(
        &self,
        tx: &Transaction<'_>,
        hour: Hour,
        main_revision: i64,
        own_revision: i64,
    ) -> Result<(), ReportError> {
        let mut values = HashMap::new();
        let mut rows = Vec::with_capacity(self.cells.len());
        for (key, cell) in &self.cells {
            let [currency, tuple, provider, model] = key.ids(tx, &mut values)?;
            rows.push(vec![
                hour.kind.into(),
                hour.number.into(),
                currency.into(),
                tuple.into(),
                provider.into(),
                model.into(),
                encode(cell)?.into(),
            ]);
        }
        CELLS.publish(tx, params![hour.kind, hour.number], rows)?;
        tx.execute("UPDATE attribution_hour SET summary_revision=?3,summary_attribution_revision=?4 WHERE kind=?1 AND hour_number=?2",params![hour.kind,hour.number,main_revision,own_revision])?;
        Ok(())
    }
}

pub(super) type ValuationProjection = BTreeMap<(AttributionKey, PlanMember), ProjectedValue>;
pub(super) fn replace_valuation(
    tx: &Transaction<'_>,
    hour: Hour,
    main_revision: i64,
    own_revision: i64,
    cells: ValuationProjection,
    fetched: bool,
) -> Result<(), ReportError> {
    let mut values = HashMap::new();
    let mut rows = Vec::new();
    for ((key, member), cell) in cells {
        let [currency, tuple, provider, model] = key.ids(tx, &mut values)?;
        let mut row = vec![
            hour.kind.into(),
            hour.number.into(),
            currency.into(),
            tuple.into(),
            provider.into(),
            model.into(),
        ];
        row.extend(valued_columns(member, cell, fetched)?);
        rows.push(row);
    }
    VALUATION_CELLS.publish(tx, params![hour.kind, hour.number], rows)?;
    tx.execute("UPDATE attribution_hour SET valuation_revision=?3,valuation_attribution_revision=?4 WHERE kind=?1 AND hour_number=?2",params![hour.kind,hour.number,main_revision,own_revision])?;
    Ok(())
}

pub(super) fn valued_columns(
    member: PlanMember,
    mut cell: ProjectedValue,
    fetched: bool,
) -> Result<[rusqlite::types::Value; 7], ReportError> {
    if !fetched {
        cell.value.numerator = 0;
        cell.value.unvalued = Default::default();
        cell.value.recorded.base_rate_tier_untested_tokens = 0;
    }
    let recorded = Payload {
        recorded: cell.value.recorded,
        pending_keys: if fetched {
            BTreeSet::new()
        } else {
            cell.original_keys
        },
        metered: cell.metered,
        stamp_disagreement_calls: cell.stamp_disagreement_calls,
    };
    Ok([
        encode(&member)?.into(),
        member.plan.into(),
        member.plan_account.into(),
        member.record.as_ref().map(encode).transpose()?.into(),
        encode(&recorded)?.into(),
        cell.value.numerator.to_string().into(),
        encode(&cell.value.unvalued)?.into(),
    ])
}

pub(super) fn own_revision(conn: &Connection, hour: Hour) -> Result<i64, ReportError> {
    Ok(conn
        .query_row(
            "SELECT revision FROM attribution_hour WHERE kind=?1 AND hour_number=?2",
            params![hour.kind, hour.number],
            |r| r.get(0),
        )
        .optional()?
        .unwrap_or(0))
}
pub(super) fn summary_current(conn: &Connection, hour: Hour) -> Result<bool, ReportError> {
    Ok(conn.query_row(&format!("SELECT built_revision=revision AND format_version={FORMAT} AND NOT EXISTS(SELECT 1 FROM summary_dirty_hour d WHERE d.kind=s.kind AND d.hour_number=s.hour_number) FROM summary_hour s WHERE kind=?1 AND hour_number=?2"),params![hour.kind,hour.number],|r|r.get::<_,Option<bool>>(0)).optional()?.flatten().unwrap_or(false))
}
pub(super) fn next_summary(
    conn: &Connection,
    after: Option<Hour>,
) -> Result<Option<Hour>, ReportError> {
    let read = |after: Option<Hour>| {
        conn.query_row(
            "SELECT kind,hour_number FROM attribution_hour INDEXED BY attribution_summary_stale
            WHERE (summary_revision IS NULL OR summary_attribution_revision IS NOT revision)
              AND (?1 IS NULL OR (kind,hour_number)>(?1,?2))
              AND NOT EXISTS (SELECT 1 FROM summary_dirty_hour d
                  WHERE d.kind=attribution_hour.kind AND d.hour_number=attribution_hour.hour_number)
            ORDER BY kind,hour_number LIMIT 1",
            params![after.map(|h| h.kind), after.map(|h| h.number)],
            |r| {
                Ok(Hour {
                    kind: r.get(0)?,
                    number: r.get(1)?,
                })
            },
        )
        .optional()
    };
    Ok(match read(after)? {
        None if after.is_some() => read(None)?,
        hour => hour,
    })
}

pub(super) fn observe(
    data: &mut Data,
    projection: &mut Projection,
    conn: &Connection,
    filter: &str,
    resolver: &mut crate::attribution::Resolver,
) -> Result<usize, ReportError> {
    let mut credits = credit::LedgerCredits::default();
    let ledger = load_scoped_ledger_bound(
        conn,
        &DIMENSIONS,
        Some(filter),
        &[],
        false,
        Some(&mut credits),
    )?;
    credit::check(&credits)?;
    let stamps = stamps(conn, filter)?;
    prefetch_sessions(resolver, conn, &ledger);
    let mut groups: BTreeMap<(Attribution, bool), Data> = BTreeMap::new();
    let mut events = HashMap::new();
    for event in &ledger.events {
        let tuple = resolve(resolver, conn, &ledger, event, &stamps)?;
        let key = summary_cell_key(&ledger, event);
        groups
            .entry(tuple.clone())
            .or_default()
            .observe_event(&ledger, event, &key, &credits)?;
        events.insert(
            event.key,
            (
                tuple,
                key,
                event.occurred_at_ms.is_some() && event.is_fully_priced(),
            ),
        );
    }
    let selected = format!("SELECT event_key FROM usage_event WHERE {filter}");
    let quantity = reported_quantity_sql();
    let mut stmt = conn.prepare(&format!(
        "SELECT m.event_key,m.unit,m.role,{quantity},m.quantity_exponent,
         CASE WHEN {DERIVED_UNPRICED_SQL} THEN 'unpriced' ELSE h.outcome END
         FROM measurement m JOIN usage_event e ON e.event_key=m.event_key
         LEFT JOIN priced_charge h ON h.event_key=m.event_key AND h.role=m.role AND h.unit=m.unit
         AND NOT EXISTS(SELECT 1 FROM priced_charge s WHERE s.supersedes=h.charge_key)
         WHERE m.event_key IN ({selected})"
    ))?;
    let mut rows = stmt.query([])?;
    while let Some(row) = rows.next()? {
        let (tuple, key, complete) =
            events
                .get(&row.get::<_, i64>(0)?)
                .ok_or(ReportError::Integrity(
                    "attribution measurement event absent",
                ))?;
        groups
            .get_mut(tuple)
            .ok_or(ReportError::Integrity("attribution group absent"))?
            .observe_quantity(
                key,
                *complete,
                (row.get(1)?, row.get(2)?, row.get(3)?, row.get(4)?),
                row.get::<_, Option<String>>(5)?.as_deref() == Some("covered"),
            )?;
    }
    let mut stmt = conn.prepare(&format!(
        "SELECT event_key,currency,amount_nanos FROM adjustment WHERE event_key IN ({selected})"
    ))?;
    let mut rows = stmt.query([])?;
    while let Some(row) = rows.next()? {
        let (tuple, key, _) = events
            .get(&row.get::<_, i64>(0)?)
            .ok_or(ReportError::Integrity(
                "attribution adjustment event absent",
            ))?;
        let money = groups
            .get_mut(tuple)
            .ok_or(ReportError::Integrity("attribution group absent"))?
            .money
            .entry((key.clone(), 1, row.get(1)?))
            .or_default();
        sum(&mut money.nanos, i128::from(row.get::<_, i64>(2)?))?;
        add_count(&mut money.contributions, 1)?;
    }
    for ((tuple, disagrees), group) in groups {
        projection.merge(&tuple, disagrees, &group)?;
        add_count(&mut data.events, group.events)?;
        min(&mut data.first, group.first);
        max(&mut data.last, group.last);
        for (key, cell) in group.cells {
            data.cells.entry(key).or_default().merge_recorded(&cell)?;
        }
        for (key, q) in group.quantities {
            data.quantities.entry(key).or_default().merge(&q)?;
        }
        for (key, m) in group.money {
            data.money.entry(key).or_default().merge(&m)?;
        }
        for (key, n) in group.frequencies {
            add_count(data.frequencies.entry(key).or_default(), n)?;
        }
    }
    Ok(ledger.events.len())
}

#[cfg(test)]
pub(super) fn bump(conn: &Connection, hour: Hour) {
    conn.execute(
        "UPDATE attribution_hour SET revision=revision+1 WHERE kind=?1 AND hour_number=?2",
        params![hour.kind, hour.number],
    )
    .unwrap();
}
