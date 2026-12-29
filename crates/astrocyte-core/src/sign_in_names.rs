//! Provider names that apps give to a subscription's sign-in.
//!
//! Pi, Oh My Pi, OpenCode and Goose can use a subscription of a vendor beside its
//! paid API. They list the subscription as a provider of its own, such as
//! `openai-codex` for ChatGPT, and that name stands in their session files. The
//! Model Catalog knows only the vendor's names, so without a translation these
//! calls have no list price. The ledger keeps the recorded name.

/// The recorded provider and the catalog's.
pub(crate) const SIGN_INS: [(&str, &str); 9] = [
    ("openai-codex", "openai"),
    ("chatgpt_codex", "openai"),
    ("kimi-coding", "kimi-code-plan-global"),
    ("kimi-code", "kimi-code-plan-global"),
    ("kimi-for-coding", "kimi-code-plan-global"),
    ("xai-oauth", "xai"),
    ("google-antigravity", "google"),
    ("antigravity", "google"),
    ("google-gemini-cli", "google"),
];

/// The catalog's provider for a recorded one: the vendor for a sign-in's name,
/// else the name itself.
pub fn catalog_provider(recorded: &str) -> &str {
    SIGN_INS
        .iter()
        .find(|(name, _)| *name == recorded)
        .map_or(recorded, |(_, provider)| *provider)
}

/// The names under which a call's plan can stand: the recorded one, then the
/// vendor's. The Vault names a plan's vendor, but a plan set by hand can carry
/// the name that an app gives to its sign-in, and comes first then.
pub(crate) fn plan_providers(recorded: &str) -> impl Iterator<Item = &str> {
    let vendor = catalog_provider(recorded);
    std::iter::once(recorded).chain((vendor != recorded).then_some(vendor))
}

/// The names under which the calls of a vendor's plan can be recorded: the vendor's
/// own, then those that apps give to its sign-in. The reverse of
/// [`plan_providers`].
pub(crate) fn call_providers(vendor: &str) -> impl Iterator<Item = &str> {
    std::iter::once(vendor).chain(
        SIGN_INS
            .iter()
            .filter(move |(_, provider)| *provider == vendor)
            .map(|(name, _)| *name),
    )
}

/// The catalog's provider and model for a call that names a sign-in. `None` when
/// the catalog has the recorded names themselves.
pub(crate) fn catalog_model(provider: &str, model: &str) -> Option<(String, String)> {
    // The price of a web search on Kimi's plan stands under the sign-in's name.
    if (provider, model) == ("kimi-for-coding", "search") {
        return None;
    }
    let vendor = catalog_provider(provider);
    // Google serves the same models to its API and to Antigravity at different
    // prices, so the catalog marks Antigravity's.
    let antigravity = matches!(provider, "google-antigravity" | "antigravity");
    let model = if antigravity && !model.starts_with("antigravity-") {
        format!("antigravity-{model}")
    } else {
        model.to_owned()
    };
    (vendor != provider).then(|| (vendor.to_owned(), model))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_sign_in_name_leads_to_the_vendors_model() {
        for (recorded, catalog) in [
            (
                ("openai-codex", "gpt-6.2-sol"),
                Some(("openai", "gpt-6.2-sol")),
            ),
            (("chatgpt_codex", "gpt-5.5"), Some(("openai", "gpt-5.5"))),
            (("kimi-coding", "k3"), Some(("kimi-code-plan-global", "k3"))),
            (("kimi-code", "k3"), Some(("kimi-code-plan-global", "k3"))),
            (
                ("kimi-for-coding", "k3"),
                Some(("kimi-code-plan-global", "k3")),
            ),
            (("kimi-for-coding", "search"), None),
            (("xai-oauth", "grok-5"), Some(("xai", "grok-5"))),
            (
                ("google-antigravity", "gemini-4-neon-high"),
                Some(("google", "antigravity-gemini-4-neon-high")),
            ),
            (
                ("google-antigravity", "antigravity-gemini-3.8-flash"),
                Some(("google", "antigravity-gemini-3.8-flash")),
            ),
            (
                ("google-gemini-cli", "gemini-3-pro"),
                Some(("google", "gemini-3-pro")),
            ),
            (
                ("antigravity", "gemini-4-neon"),
                Some(("google", "antigravity-gemini-4-neon")),
            ),
            (("openai", "gpt-6.2-sol"), None),
            (("some-gateway", "gpt-6.2-sol"), None),
        ] {
            let found = catalog_model(recorded.0, recorded.1);
            let found = found.as_ref().map(|(p, m)| (p.as_str(), m.as_str()));
            assert_eq!(found, catalog, "{recorded:?}");
        }
        assert_eq!(catalog_provider("antigravity"), "google");
        assert_eq!(catalog_provider("anthropic"), "anthropic");
    }
}
