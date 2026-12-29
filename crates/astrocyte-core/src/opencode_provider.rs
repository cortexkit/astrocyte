//! Provider names that OpenCode and Pi give to paid accounts.
//!
//! When a subscription of a vendor is configured beside a paid key of the same
//! vendor, both send the paid key's calls under a name of its own, such as
//! `openai-platform`. Their chats and Thalamus's payer records hold that name. The
//! Model Catalog knows only the vendor's, so without a translation no such call
//! has a price or counts toward a spending limit. The readers therefore record the
//! vendor's name. Calls recorded before they did so keep the other one, because
//! recorded calls are never rewritten.

/// The ledger's producer names for calls that can carry such a name. Thalamus's
/// own are the calls that only a payer record knows.
const PRODUCERS: [&str; 3] = ["opencode", "pi", "thalamus-harness"];

/// The name for a paid account, and the vendor's name.
const PAID_ACCOUNTS: [(&str, &str); 3] = [
    ("anthropic-platform", "anthropic"),
    ("google-platform", "google"),
    ("openai-platform", "openai"),
];

/// The provider to record for a call whose chat or payer record names `provider`.
pub fn vendor(provider: String) -> String {
    let name = vendor_name(&provider);
    if name == provider {
        provider
    } else {
        name.to_owned()
    }
}

/// The vendor's name, borrowing the original name if it is not an alias.
pub(crate) fn vendor_name(provider: &str) -> &str {
    PAID_ACCOUNTS
        .iter()
        .find(|(paid, _)| *paid == provider)
        .map_or(provider, |(_, vendor)| *vendor)
}

/// The other name under which an earlier call of `provider` can be recorded.
/// `None` for calls of other producers and for other providers.
pub fn earlier_name(producer: &str, provider: Option<&str>) -> Option<&'static str> {
    PAID_ACCOUNTS
        .iter()
        .find(|(_, vendor)| PRODUCERS.contains(&producer) && Some(*vendor) == provider)
        .map(|(paid, _)| *paid)
}
