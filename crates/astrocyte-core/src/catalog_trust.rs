//! The trust under which the store's cached Model Catalog copies were read.
//!
//! The Model Catalog names each period of trust with an opaque id. The rate
//! timelines and charge-basis facts cached here are valid only for the period
//! they were read in, so the id is stored in the same database and changes in
//! the same transaction that drops them. Recorded calls and charges are
//! history and are never touched.

use fusiform_protocol::CatalogTrustState;
use rusqlite::{params, Connection, Transaction};

use crate::ingest::stored_value_error;

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct HeldTrust {
    /// The id the cached copies were read under, or `None` when they came from
    /// a catalog that served no trust ids.
    pub id: Option<String>,
    /// The last state the catalog reported, or `None` if it never reported one.
    pub last_state: Option<CatalogTrustState>,
}

fn state_name(state: CatalogTrustState) -> &'static str {
    match state {
        CatalogTrustState::Verified => "verified",
        CatalogTrustState::Withdrawn => "withdrawn",
        CatalogTrustState::FirstReleasePending => "first_release_pending",
    }
}

pub fn load(conn: &Connection) -> rusqlite::Result<HeldTrust> {
    conn.query_row(
        "SELECT held_id,last_state FROM catalog_trust_state WHERE id=1",
        [],
        |row| {
            let last_state = row
                .get::<_, Option<String>>(1)?
                .map(|name| match name.as_str() {
                    "verified" => Ok(CatalogTrustState::Verified),
                    "withdrawn" => Ok(CatalogTrustState::Withdrawn),
                    "first_release_pending" => Ok(CatalogTrustState::FirstReleasePending),
                    _ => Err(stored_value_error(
                        1,
                        "catalog_trust_state.last_state",
                        &name,
                    )),
                })
                .transpose()?;
            Ok(HeldTrust {
                id: row.get(0)?,
                last_state,
            })
        },
    )
}

/// Record the trust without touching the cached copies, which it still covers.
pub fn save_in_tx(tx: &Transaction<'_>, trust: &HeldTrust) -> rusqlite::Result<()> {
    tx.execute(
        "UPDATE catalog_trust_state SET held_id=?1,last_state=?2 WHERE id=1",
        params![trust.id, trust.last_state.map(state_name)],
    )?;
    Ok(())
}

/// Drop every cached catalog copy, retire the vault answers derived from it, and
/// hold `trust` for what is read next.
///
/// The known models stay listed as unread, so the ordinary fill fetches their
/// timelines again. Publishing an unread model always revalues its hours, even
/// if the rates come back unchanged. Until then, an hour rebuilt for another
/// reason counts as not yet valued.
pub fn refresh_in_tx(tx: &Transaction<'_>, trust: &HeldTrust) -> rusqlite::Result<()> {
    tx.execute("DELETE FROM rate_era", [])?;
    tx.execute(
        "UPDATE rate_model SET catalog_version=NULL,reference_provider=NULL,
             reference_model=NULL,last_error=NULL",
        [],
    )?;
    // The charge-basis cache holds both the (provider, sign-in method) rules
    // and the dated plan rules.
    tx.execute("DELETE FROM charge_basis_cache", [])?;
    crate::charge_basis::retire_vault_answers_in_tx(tx)?;
    save_in_tx(tx, trust)
}
