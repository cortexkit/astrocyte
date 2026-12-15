use astrocyte_core::{broca, ingest};
use rusqlite::{params, OptionalExtension};

use super::{BrocaFact, BrocaSource, PullError, SourceClient, SourceCursor, BROCA_SOURCE_KEY};
use crate::state::SharedState;

impl BrocaSource {
    pub(super) fn backfill_scope_page(
        &self,
        state: &SharedState,
        limit: u32,
    ) -> Result<usize, PullError> {
        let pending = state
            .with_conn(|conn| {
                conn.query_row(
                    "SELECT r.lineage,r.consumed_ordinal,
                            CASE WHEN b.lineage=r.lineage THEN b.ordinal ELSE 0 END
                     FROM source_runtime r LEFT JOIN broca_scope_backfill b ON b.id=1
                     WHERE r.source_key=?1 AND r.lineage IS NOT NULL
                       AND r.consumed_ordinal IS NOT NULL AND b.done IS NOT 1",
                    [BROCA_SOURCE_KEY],
                    |row| {
                        Ok((
                            SourceCursor {
                                lineage: row.get(0)?,
                                ordinal: row.get(1)?,
                            },
                            row.get::<_, i64>(2)?,
                        ))
                    },
                )
                .optional()
                .map_err(|error| error.to_string())
            })
            .map_err(PullError::Store)?;
        let Some((target, start)) = pending else {
            return Ok(0);
        };

        // Read only on the Broca connection, and release it before opening the
        // Astrocyte transaction. Gaps in the retained export need no ledger work.
        let page = self.pull(
            Some(SourceCursor {
                lineage: target.lineage.clone(),
                ordinal: start,
            }),
            limit,
        )?;
        self.refuse_regression(Some(&target), &page)?;
        if page.cursor.lineage != target.lineage {
            // The file changed between the normal drain and this read. Wait
            // until the reader commits a cursor on that lineage.
            return Ok(0);
        }
        let through = page.cursor.ordinal.min(target.ordinal);
        state
            .ordered_tail_write(|tx| {
                let mut recorded = 0;
                for (ordinal, fact) in page.broca_facts.iter().take_while(|(n, _)| *n <= through) {
                    let (id, kind, stamp) = fact.scope();
                    if stamp.agent_id.is_none()
                        && stamp.agent_run_id.is_none()
                        && stamp.flow_id.is_none()
                    {
                        continue;
                    }
                    // The export cursor includes rejected deliveries too. A
                    // fact ID alone does not prove its scope belongs to the call.
                    let agrees = match fact {
                        BrocaFact::Event(event, _, _) => {
                            restates_before_basis_correction(tx, event)
                        }
                        BrocaFact::Attempt(attempt, _) => {
                            broca::restates_recorded_attempt(tx, attempt)
                        }
                        BrocaFact::MarkedSegment(_, _) => Ok(false),
                    }
                    .map_err(|error| format!("compare BROCA delivery at {ordinal}: {error:?}"))?;
                    if !agrees {
                        continue;
                    }
                    recorded += broca::record_scope_in_tx(tx, id, kind, stamp)
                        .map_err(|error| format!("backfill BROCA scope at {ordinal}: {error:?}"))?;
                }
                tx.execute(
                    "INSERT INTO broca_scope_backfill VALUES(1,?1,?2,?3)
                     ON CONFLICT(id) DO UPDATE SET lineage=excluded.lineage,
                         ordinal=excluded.ordinal,done=excluded.done",
                    params![target.lineage, through, through == target.ordinal],
                )
                .map_err(|error| error.to_string())?;
                Ok((recorded, recorded != 0))
            })
            .map_err(PullError::Store)
    }
}

/// Whether a retained BROCA delivery restates the event it recorded, judged
/// against the charge basis the event was recorded with.
///
/// `spend.basis.correct` overwrites `usage_event.charge_basis`, so the
/// original delivery no longer matches the event's current basis. The scope
/// stamp is attribution only and never changes money, so an operator's
/// correction must not keep the call from its agent, run and flow scope. Calls
/// with a decision row already retain the original producer basis. For other
/// calls, only a `basis_correction` charge justifies comparing this way.
/// The basis in force before the first correction survives only on a
/// `priced_charge` row written before that correction. When no such row exists
/// (the event was corrected before it was priced, or was never priced because
/// its basis was unknown), that basis was never recorded, and the charge basis
/// is left out of the comparison. The delivery cannot match on the corrected
/// basis alone; every other field must still match.
fn restates_before_basis_correction(
    tx: &rusqlite::Transaction<'_>,
    event: &ingest::EventRecordRequest,
) -> Result<bool, ingest::IngestError> {
    let corrected = tx
        .query_row(
            "SELECT e.charge_basis,(
                 SELECT pc.charge_basis FROM priced_charge pc
                 WHERE pc.event_key=e.event_key AND pc.origin<>'basis_correction'
                   AND pc.pricing_generation<(
                       SELECT MIN(first.pricing_generation) FROM priced_charge first
                       WHERE first.event_key=e.event_key AND first.origin='basis_correction')
                 ORDER BY pc.pricing_generation,pc.charge_key LIMIT 1)
             FROM usage_event e
             WHERE e.producer=?1 AND e.producer_lineage IS ?2 AND e.producer_ref=?3
               AND NOT EXISTS (SELECT 1 FROM charge_basis_decision d WHERE d.event_key=e.event_key)
               AND EXISTS (SELECT 1 FROM priced_charge pc
                           WHERE pc.event_key=e.event_key AND pc.origin='basis_correction')",
            params![event.producer, event.producer_lineage, event.producer_ref],
            |row| Ok((row.get::<_, String>(0)?, row.get::<_, Option<String>>(1)?)),
        )
        .optional()?;
    let Some((current, original)) = corrected else {
        return ingest::restates_recorded_event(tx, event);
    };
    if original.is_some_and(|original| original != event.charge_basis.as_str()) {
        return Ok(false);
    }
    let Some(current) = astrocyte_core::fact::ChargeBasis::parse(&current) else {
        return Ok(false);
    };
    // Use the stored basis on both sides so this check compares the other fields.
    let mut at_current_basis = event.clone();
    at_current_basis.charge_basis = current;
    ingest::restates_recorded_event(tx, &at_current_basis)
}
