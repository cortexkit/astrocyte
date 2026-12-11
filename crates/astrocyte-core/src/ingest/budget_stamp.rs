use rusqlite::{params, Transaction};
use serde::{Deserialize, Deserializer, Serialize};
use serde_json::{Map, Value};

use super::EventRecordRequest;

/// A pushed call can identify either owner without knowing the other one.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct EventOwner {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub agent_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub project_id: Option<String>,
}

pub(super) fn deserialize_owner<'de, D: Deserializer<'de>>(
    deserializer: D,
) -> Result<Option<EventOwner>, D::Error> {
    // A derived struct also accepts a sequence. The pushed owner is an object.
    Option::<Map<String, Value>>::deserialize(deserializer)?
        .map(|owner| {
            EventOwner::deserialize(Value::Object(owner)).map_err(serde::de::Error::custom)
        })
        .transpose()
}

fn is_unstamped(request: &EventRecordRequest) -> bool {
    request.budget_request_id.is_none() && request.owner.is_none()
}

fn owner_ids(request: &EventRecordRequest) -> (Option<&str>, Option<&str>) {
    request
        .owner
        .as_ref()
        .map(|owner| (owner.agent_id.as_deref(), owner.project_id.as_deref()))
        .unwrap_or_default()
}

/// An unstamped retry never changes the original stamp. If there is no stored
/// stamp, even a stamped retry leaves the event unstamped.
pub(super) fn contradicts(
    tx: &Transaction<'_>,
    event_key: i64,
    request: &EventRecordRequest,
) -> rusqlite::Result<bool> {
    if is_unstamped(request) {
        return Ok(false);
    }
    let (agent_id, project_id) = owner_ids(request);
    tx.query_row(
        "SELECT EXISTS(SELECT 1 FROM budget_event_stamp WHERE event_id=?1
         AND NOT (budget_request_id IS ?2 AND agent_id IS ?3 AND project_id IS ?4))",
        params![event_key, request.budget_request_id, agent_id, project_id],
        |row| row.get(0),
    )
}

pub(super) fn insert(
    tx: &Transaction<'_>,
    event_id: &str,
    request: &EventRecordRequest,
) -> rusqlite::Result<()> {
    if !is_unstamped(request) {
        let (agent_id, project_id) = owner_ids(request);
        tx.execute(
            "INSERT INTO budget_event_stamp(event_id,budget_request_id,agent_id,project_id)
             SELECT event_key,?2,?3,?4 FROM usage_event WHERE event_id=?1",
            params![event_id, request.budget_request_id, agent_id, project_id],
        )?;
    }
    Ok(())
}
