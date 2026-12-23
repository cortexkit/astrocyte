//! Provider names that OpenCode gives to paid accounts.
//!
//! When a subscription of a vendor is configured beside a paid key of the same
//! vendor, OpenCode sends the paid key's calls under a name of its own, such as
//! `google-platform`. The Model Catalog knows only the vendor's name, so the
//! OpenCode readers record that one. Calls recorded before the readers did so
//! keep OpenCode's name, because recorded calls are never rewritten.

/// The ledger's producer name for every OpenCode call.
const PRODUCER: &str = "opencode";

/// OpenCode's name for a paid account, and the vendor's name.
const PAID_ACCOUNTS: [(&str, &str); 3] = [
    ("anthropic-platform", "anthropic"),
    ("google-platform", "google"),
    ("openai-platform", "openai"),
];

/// The provider to record for a call that OpenCode names `provider`.
pub fn vendor(provider: String) -> String {
    PAID_ACCOUNTS
        .iter()
        .find(|(paid, _)| *paid == provider)
        .map_or(provider, |(_, vendor)| (*vendor).to_owned())
}

/// The other name under which an earlier OpenCode call of `provider` can be
/// recorded. `None` for calls of other producers and for other providers.
pub fn earlier_name(producer: &str, provider: Option<&str>) -> Option<&'static str> {
    PAID_ACCOUNTS
        .iter()
        .find(|(_, vendor)| producer == PRODUCER && Some(*vendor) == provider)
        .map(|(paid, _)| *paid)
}
