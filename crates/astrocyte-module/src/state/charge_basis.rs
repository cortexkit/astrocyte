use std::collections::BTreeMap;

use astrocyte_core::{
    charge_basis::{credential_sign_in_method, paying_credential, DecisionInputs, VaultBasis},
    ingest::{
        record_event_with_facts_in_tx, DeliveryPath, EventRecordOutcome, EventRecordRequest,
        IngestError,
    },
    media::MediaEvidence,
};
use rusqlite::Transaction;

use super::SharedState;

impl SharedState {
    pub(crate) fn replace_vault_charge_bases(&self, answers: BTreeMap<String, VaultBasis>) {
        *self.0.vault_charge_bases.write().unwrap() = answers;
    }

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
        let vault = paying_credential(event)
            .and_then(|id| self.0.vault_charge_bases.read().unwrap().get(id).copied());
        let method = method.or_else(|| vault.and_then(|_| credential_sign_in_method(event)));
        let snapshot = method
            .filter(|_| vault.is_none() && event.provider.is_some())
            .and_then(|_| self.charge_basis_cache().snapshot());
        let inputs = method.map(|method| DecisionInputs {
            method,
            vault,
            facts: snapshot.as_ref().map(|(_, facts)| facts.as_ref()),
        });
        record_event_with_facts_in_tx(tx, event, at, delivery, media, inputs)
    }
}
