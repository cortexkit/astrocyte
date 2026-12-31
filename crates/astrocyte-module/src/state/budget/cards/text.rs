//! What an ordinary spending card says: its title, its sentences before the question,
//! and its facts.

use super::*;
use astrocyte_core::budget_holds::store::RunQuestion;
use astrocyte_core::verdict::run_offer::{offer, Offer};

/// Reject a damaged snapshot rather than silently making it an ordinary card
/// or showing an amount other than the one the original check established.
pub(super) fn valid_run(card: &BudgetCard, q: &RunQuestion) -> bool {
    let Some(request) = &card.filing_request else {
        return false;
    };
    let Some(estimate) = card.estimate().filter(|n| *n > 0) else {
        return false;
    };
    let (Ok(limit), Ok(counted), Ok(estimate)) = (
        u64::try_from(card.limit.limit_nanos),
        u64::try_from(card.counted_nanos),
        u64::try_from(estimate),
    ) else {
        return false;
    };
    if limit == 0
        || !card.require_presence
        || !card.further_limits.is_empty()
        || !matches!(card.limit.period_kind.as_str(), "day" | "month")
        || !matches!(
            card.limit.scope.as_str(),
            "overall" | "alfonso" | "project" | "sign_in"
        )
        || card.credential_id.as_deref().is_none_or(str::is_empty)
        || card.named_run().is_none_or(|(run, computer)| {
            run.run_id != q.run_id
                || computer != q.computer
                || !can_ask_for(&request.spender_module, &run)
        })
        || card.saved_run_reset() != Some(q.resets_at_ms)
        || request.wording.is_some()
        || !request
            .balance
            .is_some_and(|b| b.accounts_for(card.counted_nanos))
        || card
            .media_context
            .as_ref()
            .is_some_and(|c| c.terms.is_media() || c.terms.covers_run())
        || q.run_id.is_empty()
        || q.run_id.chars().count() > 512
        || subc_protocol::MachineId::parse(&q.computer).is_err()
        || q.resets_at_ms <= card.created_at_ms
        || card.created_at_ms < card.limit.period_start_ms
        || q.projected_nanos <= limit
        || q.projected_nanos > cortexkit_role_budget::MAX_NANOS
        || q.run_counted_nanos > counted
    {
        return false;
    }
    match offer(
        limit,
        counted,
        q.run_counted_nanos,
        q.projected_nanos,
        estimate,
    ) {
        Offer::Once { extra } => !q.reusable && q.extra_nanos == extra,
        Offer::Run(terms) => q.reusable && q.extra_nanos == terms.extra(),
    }
}

/// The admission check compares the total to the higher of the frozen limit
/// and the frozen count, plus the extra. No check accepts a larger wire amount.
pub(super) fn ceiling(card: &BudgetCard, q: &RunQuestion) -> Option<i64> {
    let start = u64::try_from(card.limit.limit_nanos.max(card.counted_nanos)).ok()?;
    let ceiling = start
        .checked_add(q.extra_nanos)?
        .min(cortexkit_role_budget::MAX_NANOS);
    i64::try_from(ceiling).ok()
}

pub(super) fn describe_run(
    card: &BudgetCard,
    q: &RunQuestion,
    params: &mut Value,
) -> Result<(), &'static str> {
    if !valid_run(card, q) {
        return Err("Invalid saved run approval.");
    }
    let money = CardMoney::for_card(card);
    let extra = money.usd(
        i64::try_from(q.extra_nanos).map_err(|_| "Invalid approval amount.")?,
        money.run_total(),
    );
    let limit = &card.limit;
    let mut prompt = limit_sentence(
        &limit.scope,
        &limit.period_kind,
        limit.limit_nanos,
        card.counted_nanos,
        card,
    );
    let step = money.usd(card.estimated_nanos, Direction::Up);
    prompt.push_str(&format!(" The next step could cost {step}."));
    if let Some(increase) = card
        .filing_request
        .as_ref()
        .and_then(|r| r.balance)
        .and_then(|b| b.increase_nanos)
    {
        prompt.push_str(&reservation(card, increase));
    }
    let period = if limit.period_kind == "day" {
        "today"
    } else {
        "this month"
    };
    let facts = params["facts"]
        .as_array_mut()
        .ok_or("Missing spending facts.")?;
    let cost = facts.last_mut().ok_or("Missing estimated step cost.")?;
    *cost = fact("Estimated step cost", step);
    if !original(card) {
        let above = if card.counted_nanos > limit.limit_nanos {
            format!("above {}", money.usd(card.counted_nanos, money.run_total()))
        } else {
            "over the limit".to_owned()
        };
        let (subject, label) = if q.reusable {
            ("run", "Extra for this run only")
        } else {
            ("step", "Extra for this step only")
        };
        facts.push(fact(label, &extra));
        facts.push(fact(
            format!("Approval ceiling {period}"),
            money.usd(
                ceiling(card, q).ok_or("Invalid approval ceiling.")?,
                money.run_total(),
            ),
        ));
        if q.reusable {
            params["options"][0] = json!({"id":ALLOW_RUN,"label":format!("Allow up to {extra} {above}"),"effect":"grant"});
        }
        let title = format!("Allow this {subject} up to {extra} {above}?");
        params["title"] = json!(title);
        params["prompt"] = json!(format!("{prompt} {title}"));
        return Ok(());
    }
    let above = if card.counted_nanos > limit.limit_nanos {
        format!(
            "above the current total of {}",
            money.usd(card.counted_nanos, money.run_total())
        )
    } else {
        "over the limit".to_owned()
    };
    if q.reusable {
        facts.push(fact("Extra for this run only", &extra));
        prompt.push_str(&format!(
            " Allow this run to go up to {extra} {above} {period}?"
        ));
        params["title"] = json!(format!("Allow up to {extra} extra for this run?"));
        params["options"][0] =
            json!({"id":ALLOW_RUN,"label":format!("Allow up to {extra} extra"),"effect":"grant"});
    } else {
        facts.push(fact("Extra for this step only", &extra));
        prompt.push_str(&format!(" Allow only this step, {extra} {above} {period}?"));
        params["title"] = json!(format!("Allow {extra} extra for this step?"));
    }
    params["prompt"] = json!(prompt);
    if card.explain_no_answer {
        params["no_answer"] = json!("The step stays blocked without approval.");
    }
    Ok(())
}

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

fn reservation(card: &BudgetCard, increase: i64) -> String {
    let increase = CardMoney::for_card(card).usd(increase, Direction::Up);
    if original(card) {
        format!(" Including the earlier reservation, this would add {increase} to the total.")
    } else {
        format!(
            " Counting the earlier reservation for this work, the total would rise by {increase}."
        )
    }
}

fn limit_sentence(
    scope: &str,
    period: &str,
    limit: i64,
    counted: i64,
    card: &BudgetCard,
) -> String {
    let money = CardMoney::for_card(card);
    let original = original(card);
    let whose = owner_words(scope).0;
    let (cap, adjective) = (money.usd(limit, Direction::Exact), period_adjective(period));
    let left = room_left(limit, counted);
    if left > 0 {
        let left = money.usd(left, Direction::Down);
        if original {
            format!("{whose} {cap} {adjective} limit has {left} left after reservations.")
        } else {
            format!("{whose} {cap} {adjective} limit has {left} left, counting reservations.")
        }
    } else if counted > limit && !original {
        let when = if period == "day" {
            "Today's"
        } else {
            "This month's"
        };
        let counted = money.usd(counted, Direction::Up);
        format!("{whose} {adjective} limit is {cap}. {when} total is already {counted}, including reservations.")
    } else {
        format!("{whose} {cap} {adjective} limit is used up.")
    }
}

pub(super) fn room_left(limit: i64, counted: i64) -> i64 {
    limit.saturating_sub(counted).max(0)
}

/// A request can cross a limit that still has room, and part of what is counted may be
/// reserved and never spent. So the card says how much is left, and keeps what was paid
/// apart from the rest.
fn balance_text(card: &BudgetCard, balance: CardBalance) -> Result<CardText, &'static str> {
    let money = CardMoney::for_card(card);
    let key = &card.limit;
    let (limit_label, paid_label) = match key.period_kind.as_str() {
        "day" => ("Daily limit", "Paid today"),
        _ => ("Monthly limit", "Paid this month"),
    };
    let limit_label = if original(card) {
        limit_label.to_owned()
    } else {
        format!(
            "{} {} limit",
            owner_words(&key.scope).1,
            period_adjective(&key.period_kind)
        )
    };
    let mut sentences = limit_sentence(
        &key.scope,
        &key.period_kind,
        key.limit_nanos,
        card.counted_nanos,
        card,
    );
    let price_fact = if let Some(estimate) = card.estimate() {
        let estimate = money.usd(estimate, Direction::Up);
        sentences.push_str(&format!(" This request could cost {estimate}."));
        fact("Estimated request cost", estimate)
    } else {
        sentences.push_str(" The price of this request isn't known.");
        fact("Price", "Not known")
    };
    if let Some(increase) = balance.increase_nanos {
        sentences.push_str(&reservation(card, increase));
    }
    let mut facts = vec![
        fact(limit_label, money.usd(key.limit_nanos, Direction::Exact)),
        fact(paid_label, money.usd(balance.paid_nanos, Direction::Up)),
        fact("Reserved", money.usd(balance.held_nanos, Direction::Up)),
        fact(
            "Estimated, price pending",
            money.usd(balance.estimated_nanos, Direction::Up),
        ),
        price_fact,
    ];
    for limit in &card.further_limits {
        let (cap, counted) = further_amounts(limit)?;
        let scope = limit["scope"].as_str().unwrap_or_default();
        let period = limit["period"].as_str().unwrap_or_default();
        sentences.push(' ');
        sentences.push_str(&limit_sentence(scope, period, cap, counted, card));
        facts.push(fact(
            format!(
                "{} {} limit",
                owner_words(scope).1,
                period_adjective(period)
            ),
            format!(
                "{} limit, {} counted, {} left",
                money.usd(cap, Direction::Exact),
                money.usd(counted, Direction::Up),
                money.usd(room_left(cap, counted), Direction::Down)
            ),
        ));
    }
    Ok(CardText {
        title: if original(card) {
            "Spending limit"
        } else {
            "Allow this request to exceed a spending limit?"
        },
        sentences,
        facts,
    })
}

pub(super) fn further_amounts(limit: &Value) -> Result<(i64, i64), &'static str> {
    let amount = |member| {
        super::super::media::saved_limit_amount(limit, member)
            .ok_or("Saved budget card has a limit without its amounts.")
    };
    Ok((amount("limit_nanos")?, amount("spent_nanos")?))
}

/// Keep the wording of cards without a saved balance, independently of money formatting.
fn reached_text(card: &BudgetCard) -> Result<CardText, &'static str> {
    let money = CardMoney::for_card(card);
    let limit = money.usd(card.limit.limit_nanos, Direction::Exact);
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
    let (need, need_fact) = match card.estimate().map(|nanos| money.usd(nanos, Direction::Up)) {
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
        fact(spent_label, money.usd(card.counted_nanos, Direction::Up)),
        need_fact,
    ];
    let mut sentences = format!("{reached} {need}");
    for limit in &card.further_limits {
        let (cap, spent) = further_amounts(limit)?;
        let cap = money.usd(cap, Direction::Exact);
        let spent = money.usd(spent, Direction::Up);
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
