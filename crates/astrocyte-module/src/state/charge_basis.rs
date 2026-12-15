use astrocyte_core::{
    charge_basis::{credential_sign_in_method, DecisionInputs},
    ingest::{
        record_event_with_facts_in_tx, DeliveryPath, EventRecordOutcome, EventRecordRequest,
        IngestError,
    },
    media::MediaEvidence,
};
use rusqlite::Transaction;

use super::SharedState;

impl SharedState {
    pub(crate) fn record_credential_event_in_tx(
        &self,
        tx: &Transaction<'_>,
        event: &EventRecordRequest,
        at: i64,
        delivery: DeliveryPath,
    ) -> Result<EventRecordOutcome, IngestError> {
        self.record_call_in_tx(
            tx,
            event,
            at,
            delivery,
            None,
            credential_sign_in_method(event),
        )
    }

    pub(crate) fn record_call_in_tx(
        &self,
        tx: &Transaction<'_>,
        event: &EventRecordRequest,
        at: i64,
        delivery: DeliveryPath,
        media: Option<&MediaEvidence>,
        method: Option<&str>,
    ) -> Result<EventRecordOutcome, IngestError> {
        let pair = event.provider.as_deref().zip(method);
        let snapshot = pair.and_then(|_| self.charge_basis_cache().snapshot());
        let inputs = pair.map(|(provider, method)| DecisionInputs {
            method,
            setting: self
                .0
                .desired
                .read()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .config
                .charge_basis
                .get(provider, method),
            facts: snapshot.as_ref().map(|(_, facts)| facts.as_ref()),
        });
        record_event_with_facts_in_tx(tx, event, at, delivery, media, inputs)
    }
}
