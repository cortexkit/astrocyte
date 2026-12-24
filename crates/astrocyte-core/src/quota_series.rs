//! The three kinds of quota series, and where each one's readings are stored.
//!
//! A reading belongs to an account as a whole, to a sign-in without an account
//! identity, or to one person of an account that several people share. Each
//! kind has a table of its own. All SQL that must work for every kind takes
//! its table and columns from here.

/// Which table a quota series is stored in, and so what its key means.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) enum SeriesKind {
    Account,
    Credential,
    /// One person of an account, stored only while the quota source reports
    /// several people for that account.
    Person,
}

impl SeriesKind {
    pub(crate) const ALL: [Self; 3] = [Self::Account, Self::Credential, Self::Person];

    pub(crate) fn table_and_identity(self) -> (&'static str, &'static str) {
        match self {
            Self::Account => ("window_sample", "account_ref"),
            Self::Credential => ("credential_window_sample", "credential_ref"),
            Self::Person => ("person_window_sample", "account_ref"),
        }
    }

    /// The `credential` value of this kind in the reset periods and retention
    /// cursors. There a person's rows differ from the account's only by a
    /// `person_id` that isn't empty.
    pub(crate) fn credential(self) -> bool {
        self == Self::Credential
    }

    /// SQL for the person of a row: the column, or the empty string that the
    /// kinds without a person have in its place.
    pub(crate) fn person(self) -> &'static str {
        match self {
            Self::Person => "person_id",
            Self::Account | Self::Credential => "''",
        }
    }

    /// The primary key's columns before the time, for ORDER BY and row values.
    pub(crate) fn key_columns(self) -> &'static str {
        match self {
            Self::Account => "provider,account_ref,pool_key",
            Self::Credential => "provider,credential_ref,pool_key",
            Self::Person => "provider,account_ref,person_id,pool_key",
        }
    }
}

/// The login of one quota series: an account, a sign-in, or a person of an
/// account.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) struct SeriesLogin {
    pub kind: SeriesKind,
    /// The account or the credential.
    pub identity: String,
    /// Empty unless the kind is `Person`.
    pub person: String,
}
