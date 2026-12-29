//! Lossless mapping of the media provider's immutable usage records.

use std::collections::{BTreeMap, BTreeSet};

use cortexkit_role_media::usage::{
    self, AuthMethod, ChargeBasis, Measure, UsageCaller, UsageDevice, UsagePurpose, UsageRecord,
};
use rusqlite::{params, OptionalExtension, Row, Transaction};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};

use crate::canon::jcs_serialize;
use crate::ingest::{EventRecordRequest, IngestError, MeasurementInput};

/// Producer-stated media facts stored on the event.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MediaFacts {
    pub selectors: BTreeMap<String, String>,
    pub failure: Option<Value>,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub incomplete: bool,
    /// Only failed or cancelled jobs can gain an incomplete flag on replay.
    /// Earlier readers kept the work ID but not whether it named a job.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub job: Option<bool>,
}

/// Media facts compared on every redelivery. Caller evidence lives outside the
/// event because it affects attribution, not pricing.
#[derive(Debug, Clone, PartialEq)]
pub struct MediaEvidence {
    pub facts: MediaFacts,
    pub caller: Option<UsageCaller>,
}

/// Voice and Media omits a job's incomplete flag for older readers. Normalize
/// only the comparison copy, and return whether the replay supplies new evidence.
/// The caller may append that evidence only after every other field agrees.
pub(crate) fn compare_job_flag(
    stored: Option<&mut MediaEvidence>,
    incoming: Option<&MediaEvidence>,
) -> bool {
    let (Some(stored), Some(incoming)) = (stored, incoming) else {
        return false;
    };
    let old = &mut stored.facts;
    let new = &incoming.facts;
    if old.job.is_none() {
        old.job = new.job;
    }
    if old.job != Some(true) || new.job != Some(true) {
        return false;
    }
    let learned = !old.incomplete && new.incomplete;
    old.incomplete = new.incomplete;
    learned
}

pub fn charge_basis_sign_in_method(record: &UsageRecord) -> Option<&'static str> {
    match record.auth_method.as_ref()? {
        AuthMethod::ApiKey => Some("apikey"),
        AuthMethod::Oauth => Some("oauth"),
        _ => None,
    }
}

pub(crate) fn read_facts(row: &Row<'_>, column: usize) -> rusqlite::Result<Option<MediaFacts>> {
    read_json(row, column)
}

fn read_json<T: serde::de::DeserializeOwned>(
    row: &Row<'_>,
    column: usize,
) -> rusqlite::Result<Option<T>> {
    row.get::<_, Option<String>>(column)?
        .map(|text| {
            serde_json::from_str(&text).map_err(|error| {
                rusqlite::Error::FromSqlConversionFailure(
                    column,
                    rusqlite::types::Type::Text,
                    Box::new(error),
                )
            })
        })
        .transpose()
}

pub(crate) fn read_caller(
    tx: &Transaction<'_>,
    event_key: i64,
) -> rusqlite::Result<Option<UsageCaller>> {
    tx.prepare_cached("SELECT agent_id,device,purpose FROM media_caller WHERE event_key=?1")?
        .query_row([event_key], |row| {
            let mut caller = UsageCaller::new(row.get(0)?, read_json::<UsageDevice>(row, 1)?);
            caller.purpose = row.get::<_, Option<String>>(2)?.map(UsagePurpose::new);
            Ok(caller)
        })
        .optional()
}

pub(crate) fn predates_purpose(tx: &Transaction<'_>, event_key: i64) -> rusqlite::Result<bool> {
    tx.prepare_cached("SELECT ?1<=event_key FROM media_replay_watermark WHERE id=1")?
        .query_row([event_key], |row| row.get(0))
}

pub(crate) fn without_unstored_purpose(
    tx: &Transaction<'_>,
    event_key: i64,
    stored: Option<&MediaEvidence>,
    incoming: Option<&MediaEvidence>,
) -> rusqlite::Result<Option<MediaEvidence>> {
    let Some((stored, incoming)) = stored.zip(incoming) else {
        return Ok(None);
    };
    if purpose(stored.caller.as_ref()).is_some()
        || purpose(incoming.caller.as_ref()).is_none()
        || !predates_purpose(tx, event_key)?
    {
        return Ok(None);
    }
    // Compare the same evidence the old reader could keep. Never use this
    // comparison copy as the stored caller or as evidence of a contradiction.
    let mut incoming = incoming.clone();
    incoming.caller = incoming.caller.and_then(|mut caller| {
        caller.purpose = None;
        has_caller_evidence(&caller).then_some(caller)
    });
    Ok(Some(incoming))
}

fn purpose(caller: Option<&UsageCaller>) -> Option<&str> {
    caller?.purpose.as_ref().map(UsagePurpose::as_str)
}

fn has_caller_evidence(caller: &UsageCaller) -> bool {
    caller.agent_id.is_some() || caller.device.is_some() || caller.purpose.is_some()
}

pub(crate) fn insert_caller(
    tx: &Transaction<'_>,
    event_id: &str,
    caller: &UsageCaller,
) -> Result<(), IngestError> {
    let device = caller
        .device
        .as_ref()
        .map(|device| jcs_serialize(&json!(device)))
        .transpose()?;
    tx.execute(
        "INSERT INTO media_caller(event_key,agent_id,device,purpose)
         SELECT event_key,?2,?3,?4 FROM usage_event WHERE event_id=?1",
        params![event_id, caller.agent_id, device, purpose(Some(caller))],
    )?;
    Ok(())
}

/// `None` is local work: it contributes coverage, but is not a spend event.
pub fn map_record(
    record: &UsageRecord,
) -> Result<Option<(EventRecordRequest, MediaEvidence)>, String> {
    usage::check_usage_record(record).map_err(|error| format!("invalid media record: {error}"))?;
    if record.charge_basis == ChargeBasis::Local {
        return Ok(None);
    }
    let basis = match (&record.charge_basis, &record.auth_method) {
        (ChargeBasis::Vendor, Some(AuthMethod::ApiKey)) => "metered_api",
        (ChargeBasis::Vendor, Some(AuthMethod::Oauth)) => "subscription_included",
        _ => "unknown",
    };
    let mut identities = BTreeSet::new();
    let measurements = record
        .measurements
        .iter()
        .map(|measurement| {
            if !identities.insert((measurement.role.as_str(), measurement.unit.as_str())) {
                return Err("duplicate measurement role and unit".to_string());
            }
            let (units, exponent) = decimal_quantity(&measurement.quantity).map_err(|reason| {
                format!(
                    "measurement {} {} quantity {}: {reason}",
                    measurement.role.as_str(),
                    measurement.unit.as_str(),
                    measurement.quantity
                )
            })?;
            Ok(MeasurementInput {
                role: measurement.role.as_str().to_owned(),
                unit: measurement.unit.as_str().to_owned(),
                kind: match measurement.measure {
                    Measure::Billed => "billed",
                    Measure::Observed => "observed",
                    _ => return Err("unsupported measurement kind".into()),
                }
                .into(),
                source: serde_json::to_value(measurement.source)
                    .map_err(|error| error.to_string())?
                    .as_str()
                    .ok_or("unsupported measurement source")?
                    .to_string(),
                quantity_units: Some(units),
                quantity_exponent: Some(exponent),
            })
        })
        .collect::<Result<Vec<_>, String>>()?;
    let started = i64::try_from(record.started_at_ms).map_err(|_| "started_at_ms out of range")?;
    let finished =
        i64::try_from(record.finished_at_ms).map_err(|_| "finished_at_ms out of range")?;
    let mut request: EventRecordRequest = serde_json::from_value(json!({
        "producer": "colliculus",
        "producer_ref": record.record_id,
        "run_ref": record.job_id.as_ref().or(record.stream_id.as_ref()).or(record.call_id.as_ref()),
        "work_class": record.principal,
        "provider": record.provider,
        "model": record.model,
        "auth_selection": record.credential_ref,
        "vendor_request_id": record.vendor_request_id,
        "budget_request_id": record.budget_request_id,
        "charge_basis": basis,
        "occurred_at_ms": started,
        "emitted_at_ms": finished,
        "terminal_status": record.status,
        "measurements": measurements,
    }))
    .map_err(|error| format!("media event mapping: {error}"))?;
    request.runner = Some("colliculus".into());
    Ok(Some((
        request,
        MediaEvidence {
            facts: MediaFacts {
                selectors: record.selectors.clone(),
                failure: record.failure.as_ref().map(|failure| json!(failure)),
                incomplete: record.incomplete,
                job: matches!(
                    record.status,
                    usage::UsageStatus::Failed | usage::UsageStatus::Cancelled
                )
                .then_some(record.job_id.is_some()),
            },
            // The wire check already bounds each string. Keep the exact IDs so
            // attribution and replay checks cannot confuse two truncated IDs.
            caller: record
                .caller
                .as_ref()
                .filter(|caller| has_caller_evidence(caller))
                .cloned(),
        },
    )))
}

fn decimal_quantity(quantity: &str) -> Result<(i64, i32), String> {
    if !usage::decimal_is_valid(quantity) {
        return Err("invalid decimal quantity".into());
    }
    let (whole, fraction) = quantity.split_once('.').unwrap_or((quantity, ""));
    // The current contract only admits quantities whose coefficient fits the
    // ledger's i64, but a producer on an older contract version may still send
    // finer or larger ones, so keep this guard. Remove only insignificant zeroes;
    // never round a quantity or replace it with zero.
    let fraction = fraction.trim_end_matches('0');
    if fraction.len() > 9 {
        return Err("quantity not representable as i64 units with exponent -9..0".into());
    }
    let coefficient = format!("{whole}{fraction}")
        .parse::<i64>()
        .map_err(|_| "quantity not representable as i64 units with exponent -9..0".to_string())?;
    let exponent = -i32::try_from(fraction.len()).map_err(|_| "quantity exponent out of range")?;
    Ok((coefficient, exponent))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ingest::{record_media_event_in_tx, RecordDisposition};
    use crate::store::MIGRATIONS;
    use rusqlite::Connection;

    pub(crate) fn record(value: Value) -> UsageRecord {
        serde_json::from_value(value).unwrap()
    }

    #[test]
    fn media_usage_vectors_map_without_rounding_or_invented_measurements() {
        let vectors: Value =
            serde_json::from_str(cortexkit_role_media::vectors::file("usage.json").unwrap())
                .unwrap();
        for value in vectors["records"].as_array().unwrap() {
            let record: UsageRecord = serde_json::from_value(value.clone()).unwrap();
            let mapped = map_record(&record);
            match record.record_id.as_str() {
                "r-fraction-edge" | "r-whole-edge" | "r-coefficient-edge" => {
                    let (event, _) = mapped.unwrap().unwrap();
                    assert_eq!(event.producer_ref, record.record_id);
                    assert_eq!(event.measurements.len(), 1);
                    let expected = match record.record_id.as_str() {
                        "r-fraction-edge" => (123_456_789, -9),
                        "r-whole-edge" => (i64::MAX, 0),
                        _ => (i64::MAX, -9),
                    };
                    assert_eq!(event.measurements[0].quantity_units, Some(expected.0));
                    assert_eq!(event.measurements[0].quantity_exponent, Some(expected.1));
                }
                "r-local" => assert!(mapped.unwrap().is_none()),
                "r-incomplete-failed" | "r-incomplete-cancelled" => {
                    let (event, media) = mapped.unwrap().unwrap();
                    assert_eq!(event.producer_ref, record.record_id);
                    assert_eq!(event.run_ref.as_deref(), Some("job-1"));
                    assert_eq!(event.terminal_status.as_deref(), value["status"].as_str());
                    assert!(event.measurements.is_empty());
                    assert!(media.facts.incomplete);
                    assert_eq!(media.facts.failure.as_ref(), value.get("failure"));
                }
                "r-request-derived" => {
                    let (event, _) = mapped.unwrap().unwrap();
                    assert_eq!(event.measurements.len(), 1);
                    assert_eq!(event.measurements[0].kind, "billed");
                    assert_eq!(event.measurements[0].source, "request_derived");
                    assert_eq!(event.measurements[0].quantity_units, Some(12));
                }
                "r-failed" | "r-cancelled" => {
                    let (event, facts) = mapped.unwrap().unwrap();
                    assert_eq!(event.producer, "colliculus");
                    assert_eq!(event.producer_lineage, None);
                    assert_eq!(event.producer_ref, record.record_id);
                    assert_eq!(event.work_class.as_deref(), Some("person-a"));
                    assert_eq!(event.occurred_at_ms, Some(1));
                    assert_eq!(event.emitted_at_ms, Some(2));
                    assert_eq!(event.measurements.len(), record.measurements.len());
                    if record.record_id == "r-failed" {
                        assert_eq!(event.run_ref.as_deref(), Some("stream-1"));
                        assert_eq!(event.terminal_status.as_deref(), Some("failed"));
                        assert_eq!(facts.facts.failure.unwrap()["code"], "routing_refused");
                        assert!(event.measurements.is_empty());
                    } else {
                        assert_eq!(event.run_ref.as_deref(), Some("job-1"));
                        assert_eq!(event.terminal_status.as_deref(), Some("cancelled"));
                        assert_eq!(event.measurements[0].kind, "observed");
                        assert_eq!(event.measurements[0].quantity_units, Some(0));
                    }
                }
                other => panic!("unasserted vector {other}"),
            }
        }
        for case in vectors["refused_records"].as_array().unwrap() {
            let record: UsageRecord = serde_json::from_value(case["record"].clone()).unwrap();
            let reason = map_record(&record).unwrap_err();
            assert!(reason.contains("invalid media record"), "{reason}");
            assert!(reason.contains("invalid_usage_record"), "{reason}");
            let field = case["field"].as_str().unwrap();
            assert!(matches!(field, "quantity" | "incomplete"));
            assert!(reason.contains(field), "{reason}");
        }
        for (quantity, expected) in [
            ("90", (90, 0)),
            ("1.230000000", (123, -2)),
            ("0.000000001", (1, -9)),
            ("9223372036854775807", (i64::MAX, 0)),
        ] {
            assert_eq!(decimal_quantity(quantity).unwrap(), expected);
        }
        assert!(decimal_quantity("9223372036854775808").is_err());
        assert!(decimal_quantity("0.0000000001").is_err());
        assert!(decimal_quantity("1.230000000000").is_err());
    }

    #[test]
    fn media_migration_rehearses_empty_and_existing_store_without_rewriting_events() {
        let empty = crate::test_support::conn();
        assert_eq!(
            empty
                .query_row("SELECT count(*) FROM usage_event", [], |row| row
                    .get::<_, i64>(0))
                .unwrap(),
            0
        );
        let conn = Connection::open_in_memory().unwrap();
        conn.execute_batch("PRAGMA foreign_keys=ON;").unwrap();
        for migration in MIGRATIONS.iter().filter(|migration| migration.version < 37) {
            conn.execute_batch(migration.statements).unwrap();
        }
        conn.execute("INSERT INTO usage_event(event_id,producer,producer_ref,recorded_at_ms,charge_basis) VALUES('old','old','old',1,'unknown')", []).unwrap();
        let before = conn.total_changes();
        conn.execute_batch(
            MIGRATIONS
                .iter()
                .find(|migration| migration.version == 37)
                .unwrap()
                .statements,
        )
        .unwrap();
        assert_eq!(
            conn.total_changes(),
            before,
            "migration must not rewrite rows"
        );
        assert_eq!(
            conn.query_row(
                "SELECT media_facts FROM usage_event WHERE event_id='old'",
                [],
                |row| row.get::<_, Option<String>>(0)
            )
            .unwrap(),
            None
        );
        assert!(conn
            .execute(
                "UPDATE usage_event SET media_facts='{}' WHERE event_id='old'",
                []
            )
            .is_err());
        assert!(conn
            .execute(
                "UPDATE usage_event SET producer='changed' WHERE event_id='old'",
                []
            )
            .is_err());
        assert!(conn
            .execute("DELETE FROM usage_event WHERE event_id='old'", [])
            .is_err());
    }

    #[test]
    fn media_incomplete_job_replay_keeps_true_only_for_the_same_job() {
        use crate::report::{explain_charge, ChargeExplainRequest};

        for (marked_first, legacy) in [(true, false), (false, false), (false, true)] {
            let mut conn = crate::test_support::conn();
            let tx = conn.transaction().unwrap();
            let job = |marked: bool| {
                let mut wire = json!({
                    "record_id":"job-attempt", "principal":"p", "job_id":"j",
                    "provider":"example", "model":"video", "charge_basis":"vendor",
                    "auth_method":"api_key", "started_at_ms":1, "finished_at_ms":2,
                    "status":"cancelled", "selectors":{}, "measurements":[{
                        "role":"input_audio", "unit":"second", "quantity":"3",
                        "measure":"billed", "source":"vendor_reply"
                    }]
                });
                if marked {
                    wire["incomplete"] = json!(true);
                }
                map_record(&record(wire)).unwrap().unwrap()
            };
            let (event, mut first) = job(marked_first);
            if legacy {
                first.facts.job = None;
            }
            let outcome = record_media_event_in_tx(&tx, &event, &first, 3).unwrap();
            let explain = ChargeExplainRequest {
                event_id: outcome.event_id,
            };
            let incomplete = || explain_charge(&tx, &explain).unwrap().event.incomplete;
            assert_eq!(incomplete(), marked_first);
            let (mut changed, next) = job(!marked_first);
            changed.measurements[0].quantity_units = Some(4);
            assert_eq!(
                record_media_event_in_tx(&tx, &changed, &next, 4)
                    .unwrap()
                    .disposition,
                RecordDisposition::QuarantinedRedelivery
            );
            assert_eq!(incomplete(), marked_first, "a conflict cannot add evidence");
            for marked in [!marked_first, true, false] {
                let (_, replay) = job(marked);
                let already_known = incomplete();
                let before = tx.total_changes();
                assert_eq!(
                    record_media_event_in_tx(&tx, &event, &replay, 5)
                        .unwrap()
                        .disposition,
                    RecordDisposition::ExactRedelivery
                );
                assert!(incomplete());
                assert_eq!(tx.total_changes() - before, u64::from(!already_known));
            }
            let counts: (i64,i64,i64) = tx.query_row(
                "SELECT (SELECT count(*) FROM usage_event), (SELECT count(*) FROM measurement), (SELECT count(*) FROM media_job_incomplete)",
                [], |row| Ok((row.get(0)?,row.get(1)?,row.get(2)?))).unwrap();
            assert_eq!(counts, (1, 1, i64::from(!marked_first)));
            if !marked_first {
                for sql in ["DELETE FROM media_job_incomplete", "UPDATE media_job_incomplete SET event_key=event_key",
                    "INSERT OR REPLACE INTO media_job_incomplete SELECT * FROM media_job_incomplete"] {
                    assert!(tx.execute(sql, []).is_err(), "{sql}");
                }
            }
        }
    }

    #[test]
    fn media_selectors_and_failure_are_immutable_redelivery_facts() {
        let mut conn = crate::test_support::conn();
        let record = record(
            json!({"record_id":"r","principal":"p","call_id":"c","provider":"example","model":"speech","charge_basis":"vendor","auth_method":"api_key","vendor_request_id":"v","started_at_ms":1,"finished_at_ms":2,"status":"failed","failure":{"code":"engine_crashed","class":"transient","message":"stopped"},"selectors":{"quality":"high"},"measurements":[{"role":"input_audio","unit":"second","quantity":"90","measure":"billed","source":"vendor_reply"}]}),
        );
        let (event, facts) = map_record(&record).unwrap().unwrap();
        let tx = conn.transaction().unwrap();
        let first = record_media_event_in_tx(&tx, &event, &facts, 3).unwrap();
        assert_eq!(first.disposition, RecordDisposition::Recorded);
        assert_eq!(
            record_media_event_in_tx(&tx, &event, &facts, 4)
                .unwrap()
                .disposition,
            RecordDisposition::ExactRedelivery
        );
        let mut changed = facts.clone();
        changed
            .facts
            .selectors
            .insert("quality".into(), "low".into());
        assert_eq!(
            record_media_event_in_tx(&tx, &event, &changed, 5)
                .unwrap()
                .disposition,
            RecordDisposition::QuarantinedRedelivery
        );
        changed = facts.clone();
        changed.facts.failure = None;
        assert_eq!(
            record_media_event_in_tx(&tx, &event, &changed, 6)
                .unwrap()
                .disposition,
            RecordDisposition::QuarantinedRedelivery
        );
        tx.commit().unwrap();
        assert_eq!(
            conn.query_row("SELECT count(*) FROM usage_event", [], |row| row
                .get::<_, i64>(0))
                .unwrap(),
            1
        );
        assert!(conn
            .execute("UPDATE usage_event SET media_facts='{}'", [])
            .is_err());
        assert_eq!(
            conn.query_row("SELECT vendor_request_id FROM usage_event", [], |row| {
                row.get::<_, String>(0)
            })
            .unwrap(),
            "v"
        );
    }

    #[test]
    fn media_caller_exact_replay_writes_nothing_and_changes_are_quarantined() {
        let mut conn = crate::test_support::conn();
        let agent = "a".repeat(128);
        let device = json!({"class":"phone","name":"Phone","pairing_id":"p","fingerprint":"f"});
        let mut payload = json!({
            "record_id":"r","principal":"reserved:callosum","call_id":"c",
            "provider":"example","model":"speech","charge_basis":"vendor",
            "started_at_ms":1,"finished_at_ms":2,"status":"ended",
            "caller":{"agent_id":agent,"device":device,"purpose":"voice_call"},"selectors":{},"measurements":[]
        });
        let (event, evidence) = map_record(&record(payload.clone())).unwrap().unwrap();
        let tx = conn.transaction().unwrap();
        let first = record_media_event_in_tx(&tx, &event, &evidence, 3).unwrap();
        assert_eq!(first.disposition, RecordDisposition::Recorded);
        let before = tx.total_changes();
        let replay = record_media_event_in_tx(&tx, &event, &evidence, 4).unwrap();
        assert_eq!(replay.disposition, RecordDisposition::ExactRedelivery);
        assert_eq!(
            tx.total_changes(),
            before,
            "exact replay wrote a row or dirtied an hour"
        );

        let different_agent = format!("{}b", "a".repeat(127));
        let other_device =
            json!({"class":"phone","name":"Other","pairing_id":"p","fingerprint":"f"});
        for changed_caller in [
            json!({"agent_id":different_agent,"device":device,"purpose":"voice_call"}),
            json!({"agent_id":agent,"device":other_device,"purpose":"voice_call"}),
            json!({"agent_id":agent,"device":device,"purpose":"voice_message"}),
            json!({"agent_id":agent,"device":device}),
            Value::Null,
        ] {
            payload["caller"] = changed_caller.clone();
            let (event, evidence) = map_record(&record(payload.clone())).unwrap().unwrap();
            let outcome = record_media_event_in_tx(&tx, &event, &evidence, 5).unwrap();
            assert_eq!(
                outcome.disposition,
                RecordDisposition::QuarantinedRedelivery
            );
            assert_eq!(outcome.event_id, first.event_id);
            let rejected: String = tx
                .query_row(
                    "SELECT incoming_payload FROM rejected_delivery ORDER BY rowid DESC LIMIT 1",
                    [],
                    |row| row.get(0),
                )
                .unwrap();
            assert_eq!(
                serde_json::from_str::<Value>(&rejected).unwrap()["caller"],
                changed_caller
            );
        }
        assert_eq!(
            tx.total_changes(),
            before + 5,
            "only rejection rows should be written"
        );
        let stored: (String, String, String) = tx
            .query_row(
                "SELECT agent_id,device,purpose FROM media_caller",
                [],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
            )
            .unwrap();
        assert_eq!(stored.0, agent);
        assert_eq!(
            stored.1,
            r#"{"class":"phone","fingerprint":"f","name":"Phone","pairing_id":"p"}"#
        );
        assert_eq!(stored.2, "voice_call");
        tx.commit().unwrap();
    }

    #[test]
    fn media_caller_legacy_replays_keep_first_content_and_other_fields_strict() {
        let mut conn = Connection::open_in_memory().unwrap();
        crate::store::initialize_connection(&conn).unwrap();
        let (before, upgrade) = crate::store::migration_parts(110);
        for migration in before {
            conn.execute_batch(migration.statements).unwrap();
        }
        let device = json!({"class":"phone","name":"Phone","pairing_id":"p","fingerprint":"f"});
        let sample = |id: &str, caller: Value| {
            record(json!({
                "record_id":id,"principal":"reserved:callosum","call_id":id,
                "provider":"example","model":"speech","charge_basis":"vendor",
                "started_at_ms":1,"finished_at_ms":2,"status":"ended","caller":caller,
                "selectors":{},"measurements":[{"role":"input_audio","unit":"second",
                "quantity":"90","measure":"billed","source":"vendor_reply"}]
            }))
        };
        let caller = json!({"agent_id":"owner","device":device});
        let legacy = sample("legacy", caller.clone());
        let no_caller = sample("legacy-no-caller", Value::Null);
        {
            let tx = conn.transaction().unwrap();
            for record in [&legacy, &no_caller] {
                let (event, mut old) = map_record(record).unwrap().unwrap();
                old.caller = None;
                record_media_event_in_tx(&tx, &event, &old, 3).unwrap();
            }
            tx.execute(
                "INSERT INTO media_caller(event_key,agent_id,device)
                 SELECT event_key,'owner',?1 FROM usage_event WHERE producer_ref='legacy'",
                [device.to_string()],
            )
            .unwrap();
            tx.commit().unwrap();
        }
        // A start runs every later migration, too, before a call can come again.
        let later = crate::store::MIGRATIONS
            .iter()
            .filter(|migration| migration.version >= upgrade.version);
        for migration in later {
            conn.execute_batch(migration.statements).unwrap();
        }
        let tx = conn.transaction().unwrap();
        let deliver = |wire: &UsageRecord, expected| {
            let (event, evidence) = map_record(wire).unwrap().unwrap();
            let result = record_media_event_in_tx(&tx, &event, &evidence, 4).unwrap();
            assert_eq!(result.disposition, expected, "{}", wire.record_id);
        };
        let before = tx.total_changes();
        deliver(&legacy, RecordDisposition::ExactRedelivery);
        deliver(&no_caller, RecordDisposition::ExactRedelivery);
        let mut explicit = legacy.clone();
        explicit.caller.as_mut().unwrap().purpose = Some(UsagePurpose::VoiceMessage);
        deliver(&explicit, RecordDisposition::ExactRedelivery);
        deliver(
            &sample("legacy-no-caller", json!({"purpose":"voice_call"})),
            RecordDisposition::ExactRedelivery,
        );
        assert_eq!(
            tx.total_changes(),
            before,
            "legacy replay changed first content"
        );

        let mut changed_owner = explicit.clone();
        changed_owner.caller.as_mut().unwrap().agent_id = Some("different".into());
        deliver(&changed_owner, RecordDisposition::QuarantinedRedelivery);
        let mut changed_device = explicit.clone();
        changed_device
            .caller
            .as_mut()
            .unwrap()
            .device
            .as_mut()
            .unwrap()
            .pairing_id = "other".into();
        deliver(&changed_device, RecordDisposition::QuarantinedRedelivery);
        let mut changed_measurement = explicit;
        changed_measurement.measurements[0].quantity = "91".into();
        deliver(
            &changed_measurement,
            RecordDisposition::QuarantinedRedelivery,
        );
        assert_eq!(
            tx.total_changes(),
            before + 3,
            "only contradictions should be written"
        );

        deliver(&sample("new", Value::Null), RecordDisposition::Recorded);
        deliver(
            &sample("new", json!({"purpose":"voice_call"})),
            RecordDisposition::QuarantinedRedelivery,
        );
        let mut ordinary = sample("ordinary", Value::Null);
        ordinary.principal = "operator".into();
        deliver(&ordinary, RecordDisposition::Recorded);
        ordinary.caller = Some(UsageCaller::new(None, None).with_purpose(UsagePurpose::VoiceCall));
        deliver(&ordinary, RecordDisposition::QuarantinedRedelivery);

        let saved: Vec<(String, Option<String>)> = tx
            .prepare(
                "SELECT e.producer_ref,c.purpose FROM media_caller c
                       JOIN usage_event e USING(event_key) ORDER BY e.producer_ref",
            )
            .unwrap()
            .query_map([], |r| Ok((r.get(0)?, r.get(1)?)))
            .unwrap()
            .collect::<rusqlite::Result<_>>()
            .unwrap();
        assert_eq!(saved, [("legacy".into(), None)]);
    }
}
