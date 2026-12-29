//! Pi, Oh My Pi, OpenCode and Goose record a subscription's sign-in as a
//! provider of its own, while the Vault names the plan's vendor.

use super::*;
use crate::{
    report::{load_subscriptions, SubscriptionMatches},
    subscription::covering_plan,
};

/// The provider and key of the plan that pays a call, by each of the three
/// readers: charges, the subscription report and the hourly fees.
fn found(
    conn: &Connection,
    (provider, account, payer): (&str, Option<&str>, Option<&str>),
) -> [Option<(String, String)>; 3] {
    let charged = covering_plan(conn, provider, account, payer, 150)
        .unwrap()
        .map(|(_, plan)| (plan.provider, plan.account_ref));
    let accounts = load_subscriptions(conn, PlanLedger::Account).unwrap();
    let credentials = load_subscriptions(conn, PlanLedger::Credential).unwrap();
    let matches = SubscriptionMatches::new(conn, &accounts, &credentials).unwrap();
    let reported = matches
        .find(provider, account, payer, 150)
        .map(|found| (found.plan.provider.clone(), found.plan.plan_ref.clone()));
    let valued = PlanBook::load(conn)
        .unwrap()
        .matching(provider, account, payer, 150)
        .record
        .map(|id| (id.provider, id.identity));
    [charged, reported, valued]
}

#[test]
fn a_call_under_a_sign_in_name_finds_the_plan_of_its_vendor_in_every_reader() {
    let conn = crate::test_support::conn();
    conn.execute_batch(
        "INSERT INTO account_subscription VALUES
            ('shared','openai','vendor',20000,'USD',2,'month',5,NULL,NULL),
            ('own','openai','vendor',20000,'USD',2,'month',5,NULL,NULL),
            ('own','openai-codex','by hand',10000,'USD',2,'month',5,NULL,NULL);
         INSERT INTO credential_subscription(credential_ref,provider,plan_name,recurring_cost_minor,
            currency,amount_exponent,period,effective_from_ms,operator)
         VALUES ('antigravity:work','google','google/pro',2000,'USD',2,'month',5,'vault'),
            ('antigravity:work','google-antigravity','by hand',1000,'USD',2,'month',5,NULL);
         INSERT INTO vault_plan_history(credential_id,provider,account_id,source,effective_from_ms,observed_at_ms)
         VALUES ('antigravity:work','google','google-account','detected',5,5);",
    )
    .unwrap();
    for (call, plan) in [
        (("openai", Some("shared"), None), Some(("openai", "shared"))),
        (
            ("openai-codex", Some("shared"), Some("chatgpt:openai")),
            Some(("openai", "shared")),
        ),
        (
            ("chatgpt_codex", Some("shared"), None),
            Some(("openai", "shared")),
        ),
        // A plan that a person set under the recorded name comes first.
        (
            ("openai-codex", Some("own"), None),
            Some(("openai-codex", "own")),
        ),
        (("openai", Some("own"), None), Some(("openai", "own"))),
        // Through the paying sign-in, and through the account's only one.
        (
            (
                "antigravity",
                Some("google-account"),
                Some("antigravity:work"),
            ),
            Some(("google", "antigravity:work")),
        ),
        // For a call that names its account, only the Vault's plan of a sign-in counts.
        (
            (
                "google-antigravity",
                Some("google-account"),
                Some("antigravity:work"),
            ),
            Some(("google", "antigravity:work")),
        ),
        (
            ("google-antigravity", Some("google-account"), None),
            Some(("google", "antigravity:work")),
        ),
        (
            ("google-antigravity", None, Some("antigravity:work")),
            Some(("google-antigravity", "antigravity:work")),
        ),
        (("openai-codex", Some("other"), None), None),
        (("elsewhere", Some("shared"), None), None),
    ] {
        let plan = plan.map(|(provider, key)| (provider.to_owned(), key.to_owned()));
        assert_eq!(
            found(&conn, call),
            [plan.clone(), plan.clone(), plan],
            "{call:?}"
        );
    }
}
