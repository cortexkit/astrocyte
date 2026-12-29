//! Keep the payer evidence that belongs to a carried call, but not the source cursor.

use astrocyte_core::ingest::carry::RecordedCall;
use rusqlite::{params, Connection, OptionalExtension, Transaction};

use super::{call_references, mirror, sql, Record, RunLink, ROWLESS_PRODUCER};

pub(crate) struct Payer {
    record: Record,
    incarnation: String,
    identities: Vec<String>,
}

impl Payer {
    pub(crate) fn for_call(
        db: &Connection,
        call: &RecordedCall,
        boundary: i64,
    ) -> rusqlite::Result<Vec<Self>> {
        let request = &call.request;
        if request.runner.as_deref() != Some("thalamus") {
            return Ok(Vec::new());
        }
        let reference = &request.producer_ref;
        // A row-less call can have a payer even when the producer never supplied
        // a run link. A model fallback adds a numeric suffix to the attempt ID.
        let rowless = request.producer == ROWLESS_PRODUCER;
        let base = reference.rsplit_once('#').map(|(base, _)| base);
        let mut payers = db.prepare_cached(
            "SELECT seq,attempt_id,harness,session,request_kind,step_ref,recorded_at_ms,
                    provider,model,charge_basis,auth_selection,account_ref,outcome,
                    provider_request_id,provider_response_id,usage_json,admission_id,
                     paid_credits,provider_paid_credits,sign_in_provider,sign_in_method,
                    incarnation,l.turn_id,l.run_id
             FROM thalamus_payer_record p LEFT JOIN thalamus_payer_run_link l USING(attempt_id)
             WHERE p.attempt_id IN (
                 SELECT attempt_id FROM thalamus_payer_call_identity WHERE event_id=?1
                 UNION SELECT attempt_id FROM thalamus_payer_record WHERE ?2 AND attempt_id IN (?3,?4)
             ) ORDER BY seq,attempt_id",
        )?.query_map(params![call.event_id,rowless,reference,base], |row| {
            let mut record = Record::from_row(row)?;
            let turn: Option<String> = row.get(22)?;
            record.run_link = turn.map(|turn_id| {
                Ok::<_, rusqlite::Error>(RunLink { turn_id, run_id: row.get(23)? })
            }).transpose()?;
            Ok(Self { record, incarnation: row.get(21)?, identities: Vec::new() })
        })?.collect::<rusqlite::Result<Vec<_>>>()?;
        let mut linked = db.prepare_cached(
            "SELECT e.event_id FROM thalamus_payer_call_identity i JOIN usage_event e USING(event_id)
             WHERE i.attempt_id=?1 AND e.event_key>?2 AND e.runner='thalamus'",
        )?;
        for payer in &mut payers {
            let r = &payer.record;
            payer.identities = linked
                .query_map(params![r.attempt_id, boundary], |row| row.get(0))?
                .collect::<rusqlite::Result<_>>()?;
        }
        payers.retain(|payer| {
            let r = &payer.record;
            payer.identities.contains(&call.event_id)
                || rowless
                    && call_references(
                        &r.attempt_id,
                        (&r.harness, &r.session),
                        &r.request_kind,
                        r.step_ref.as_deref(),
                        r.usage_json.as_deref(),
                        &r.model,
                    )
                    .iter()
                    .any(|(producer, lineage, reference)| {
                        *producer == request.producer
                            && *lineage == request.producer_lineage.as_deref()
                            && *reference == request.producer_ref
                    })
        });
        Ok(payers)
    }

    pub(crate) fn record(&self, tx: &Transaction<'_>) -> Result<(), String> {
        let attempt = &self.record.attempt_id;
        mirror(tx, &self.incarnation, &self.record)?;
        if let Some(link) = &self.record.run_link {
            let prior: Option<i64> = tx
                .prepare_cached("SELECT 1 FROM thalamus_payer_run_link WHERE attempt_id=?1")
                .map_err(sql)?
                .query_row([attempt], |row| row.get(0))
                .optional()
                .map_err(sql)?;
            if prior.is_none() {
                let mut insert = tx.prepare_cached(
                    "INSERT INTO thalamus_payer_call_identity(attempt_id,event_id) VALUES (?1,?2)",
                ).map_err(sql)?;
                for event in &self.identities {
                    insert.execute(params![attempt, event]).map_err(sql)?;
                }
                tx.prepare_cached(
                    "INSERT INTO thalamus_payer_run_link(attempt_id,turn_id,run_id) VALUES (?1,?2,?3)",
                ).map_err(sql)?.execute(params![attempt, link.turn_id, link.run_id]).map_err(sql)?;
                astrocyte_core::step_feed::revise_payer_run_link(
                    tx,
                    crate::state::now_ms(),
                    attempt,
                )
                .map_err(sql)?;
            }
        }
        Ok(())
    }
}
