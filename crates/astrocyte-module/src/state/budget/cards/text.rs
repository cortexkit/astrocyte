//! What an ordinary spending card says: its title, its sentences before the question,
//! and its facts.

use super::*;

pub(super) struct CardText {
    pub(super) title: &'static str,
    pub(super) sentences: String,
    pub(super) facts: Vec<Value>,
}

/// The text that a card is always sent with. Whether it has a saved balance decides,
/// and that doesn't change after the card is made.
pub(super) fn card_text(card: &BudgetCard) -> Result<CardText, &'static str> {
    let balance = card
        .filing_request
        .as_ref()
        .and_then(|request| request.balance);
    match balance {
        Some(balance) => balance_text(card, balance),
        None => reached_text(card),
    }
}

fn fact(label: impl Into<String>, value: impl Into<String>) -> Value {
    json!({"label": label.into(), "value": value.into()})
}

/// Whose limit it is, as a sentence starts and as a fact is labelled.
fn owner_words(scope: &str) -> (&'static str, &'static str) {
    match scope {
        "overall" => ("Your", "Overall"),
        "sign_in" => ("This sign-in's", "Sign-in"),
        "project" => ("This project's", "Project"),
        _ => ("This Fonso's", "Fonso"),
    }
}

fn limit_sentence(scope: &str, period: &str, limit: i64, counted: i64) -> String {
    let whose = owner_words(scope).0;
    let (cap, adjective) = (usd(limit), period_adjective(period));
    let left = room_left(limit, counted);
    if left > 0 {
        let left = usd(left);
        format!("{whose} {cap} {adjective} limit has {left} left after reservations.")
    } else {
        format!("{whose} {cap} {adjective} limit is used up.")
    }
}

fn room_left(limit: i64, counted: i64) -> i64 {
    limit.saturating_sub(counted).max(0)
}

/// A request can cross a limit that still has room, and part of what is counted may be
/// reserved and never spent. So the card says how much is left, and keeps what was paid
/// apart from the rest.
fn balance_text(card: &BudgetCard, balance: CardBalance) -> Result<CardText, &'static str> {
    let key = &card.limit;
    let (limit_label, paid_label) = match key.period_kind.as_str() {
        "day" => ("Daily limit", "Paid today"),
        _ => ("Monthly limit", "Paid this month"),
    };
    let mut sentences = limit_sentence(
        &key.scope,
        &key.period_kind,
        key.limit_nanos,
        card.counted_nanos,
    );
    let price_fact = if let Some(estimate) = card.estimate().map(usd) {
        sentences.push_str(&format!(" This request could cost {estimate}."));
        fact("Estimated request cost", estimate)
    } else {
        sentences.push_str(" The price of this request isn't known.");
        fact("Price", "Not known")
    };
    if let Some(increase) = balance.increase_nanos.map(usd) {
        sentences.push_str(&format!(
            " Including the earlier reservation, this would add {increase} to the total."
        ));
    }
    let mut facts = vec![
        fact(limit_label, usd(key.limit_nanos)),
        fact(paid_label, usd(balance.paid_nanos)),
        fact("Reserved", usd(balance.held_nanos)),
        fact("Estimated, price pending", usd(balance.estimated_nanos)),
        price_fact,
    ];
    for limit in &card.further_limits {
        let (cap, counted) = further_amounts(limit)?;
        let scope = limit["scope"].as_str().unwrap_or_default();
        let period = limit["period"].as_str().unwrap_or_default();
        sentences.push(' ');
        sentences.push_str(&limit_sentence(scope, period, cap, counted));
        facts.push(fact(
            format!(
                "{} {} limit",
                owner_words(scope).1,
                period_adjective(period)
            ),
            format!(
                "{} limit, {} counted, {} left",
                usd(cap),
                usd(counted),
                usd(room_left(cap, counted))
            ),
        ));
    }
    Ok(CardText {
        title: "Spending limit",
        sentences,
        facts,
    })
}

fn further_amounts(limit: &Value) -> Result<(i64, i64), &'static str> {
    let amount = |member| {
        super::super::media::saved_limit_amount(limit, member)
            .ok_or("Saved budget card has a limit without its amounts.")
    };
    Ok((amount("limit_nanos")?, amount("spent_nanos")?))
}

/// The text of cards saved without a balance. Approvals may already have such a card,
/// and one ID must never be sent with a different body, so this text can't change.
fn reached_text(card: &BudgetCard) -> Result<CardText, &'static str> {
    let limit = usd(card.limit.limit_nanos);
    let adjective = period_adjective(&card.limit.period_kind);
    let (limit_label, spent_label) = match adjective {
        "daily" => ("Daily limit", "Spent today"),
        _ => ("Monthly limit", "Spent this month"),
    };
    let reached = match card.limit.scope.as_str() {
        "overall" => format!("Your {limit} {adjective} limit is reached."),
        "sign_in" => format!("This sign-in reached its {limit} {adjective} limit."),
        "project" => format!("This project reached its {limit} {adjective} limit."),
        _ => format!("This Fonso reached its {limit} {adjective} limit."),
    };
    let (need, need_fact) = match card.estimate().map(usd) {
        Some(more) => (
            format!("This needs about {more} more."),
            fact("This needs about", more),
        ),
        None => (
            "The price of this request isn't known.".to_owned(),
            fact("Price", "Not known"),
        ),
    };
    let mut facts = vec![
        fact(limit_label, limit),
        fact(spent_label, usd(card.counted_nanos)),
        need_fact,
    ];
    let mut sentences = format!("{reached} {need}");
    for limit in &card.further_limits {
        let (cap, spent) = further_amounts(limit)?;
        let (cap, spent) = (usd(cap), usd(spent));
        let adjective = period_adjective(limit["period"].as_str().unwrap_or_default());
        let (whose, scope) = match limit["scope"].as_str() {
            Some("overall") => ("your", "Overall"),
            Some("sign_in") => ("this sign-in's", "Sign-in"),
            Some("project") => ("this project's", "Project"),
            _ => ("this Fonso's", "Fonso"),
        };
        sentences.push_str(&format!(" It also passes {whose} {cap} {adjective} limit."));
        facts.push(fact(
            format!("{scope} {adjective} limit"),
            format!("{cap} limit, {spent} spent"),
        ));
    }
    Ok(CardText {
        title: "Spending limit reached",
        sentences,
        facts,
    })
}
