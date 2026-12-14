use astrocyte_core::{
    charge_basis::{credential_sign_in_method, record_shadow_in_tx},
    ingest::{EventRecordOutcome, EventRecordRequest, RecordDisposition},
};
use rusqlite::Transaction;

use super::SharedState;

impl SharedState {
    pub(crate) fn record_credential_charge_basis_in_tx(
        &self,
        tx: &Transaction<'_>,
        outcome: &EventRecordOutcome,
        event: &EventRecordRequest,
    ) -> rusqlite::Result<()> {
        self.record_charge_basis_in_tx(tx, outcome, event, credential_sign_in_method(event))
    }

    pub(crate) fn record_charge_basis_in_tx(
        &self,
        tx: &Transaction<'_>,
        outcome: &EventRecordOutcome,
        event: &EventRecordRequest,
        method: Option<&str>,
    ) -> rusqlite::Result<()> {
        let (RecordDisposition::Recorded, Some(provider), Some(method)) =
            (&outcome.disposition, event.provider.as_deref(), method)
        else {
            return Ok(());
        };
        let setting = self
            .0
            .desired
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .config
            .charge_basis
            .get(provider, method);
        let snapshot = self.charge_basis_cache().snapshot();
        record_shadow_in_tx(
            tx,
            outcome,
            event,
            method,
            setting,
            snapshot.as_ref().map(|(_, facts)| facts.as_ref()),
        )
    }
}
