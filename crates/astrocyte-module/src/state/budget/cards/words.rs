//! Translation facts for the English approval filing, from the same saved card.

use std::collections::BTreeMap;

use astrocyte_core::budget_holds::store::{BudgetCard, CardBalance, CardWaitWording, RunQuestion};
use cortexkit_causes::{Phrase, Text, Value as WordValue};
use cortexkit_role_budget::MAX_NANOS;
use serde::Serialize;
use serde_json::Value;

use super::super::media;
use super::{text, ALLOW, ALLOW_RUN, DENY};

const MAX_WORDS_BYTES: usize = 262_144;

/// A card gets a complete translation or keeps all of its English text.
pub(super) fn project(card: &BudgetCard) -> Option<Value> {
    let request = card.filing_request.as_ref()?;
    if request.run.is_damaged() {
        return None;
    }
    if media::saved_card_media(card).ok()?.is_some() {
        return None;
    }
    ordinary_words(
        card,
        request.balance?,
        request.wording,
        request.run.as_ref(),
    )?
    .checked_json()
}

#[derive(Serialize)]
struct Words {
    title: Text,
    prompt: Text,
    target: Label,
    facts: Vec<Fact>,
    options: BTreeMap<&'static str, Label>,
    #[serde(skip_serializing_if = "Option::is_none")]
    no_answer: Option<Text>,
}

#[derive(Serialize)]
struct Label {
    label: Text,
}

#[derive(Serialize)]
struct Fact {
    label: Text,
    value: Text,
}

impl Words {
    fn new(
        title: Text,
        sentences: Vec<Text>,
        facts: Vec<Fact>,
        allow: (&'static str, Text),
        no_answer: Option<Text>,
    ) -> Self {
        Self {
            title,
            prompt: Text::joined("sentences", sentences),
            target: Label {
                label: bare("tracker"),
            },
            facts,
            options: BTreeMap::from([
                (allow.0, Label { label: allow.1 }),
                (
                    DENY,
                    Label {
                        label: bare("deny"),
                    },
                ),
            ]),
            no_answer,
        }
    }

    fn checked_json(&self) -> Option<Value> {
        for text in [&self.title, &self.prompt, &self.target.label]
            .into_iter()
            .chain(self.no_answer.iter())
            .chain(
                self.facts
                    .iter()
                    .flat_map(|fact| [&fact.label, &fact.value]),
            )
            .chain(self.options.values().map(|option| &option.label))
        {
            text.check().ok()?;
        }
        let json = serde_json::to_value(self).ok()?;
        (serde_json::to_vec(&json).ok()?.len() <= MAX_WORDS_BYTES).then_some(json)
    }
}

fn phrase(code: &str, values: impl IntoIterator<Item = (&'static str, WordValue)>) -> Text {
    Text::Phrase(values.into_iter().fold(
        Phrase::new(code).with_module("astrocyte"),
        |phrase, (key, value)| phrase.with_value(key, value),
    ))
}

fn bare(code: &str) -> Text {
    phrase(code, [])
}

fn money(nanos: impl TryInto<u64>) -> Option<WordValue> {
    let nanos = nanos.try_into().ok()?;
    (nanos <= MAX_NANOS).then(|| WordValue::money(nanos, "USD"))
}

fn amount(code: &str, value: WordValue) -> Text {
    phrase(code, [("amount", value)])
}

fn fact(label: &str, value: Text) -> Fact {
    Fact {
        label: bare(label),
        value,
    }
}

fn one_time() -> (&'static str, Text) {
    (ALLOW, bare("allow_once"))
}

fn choice(value: &str, allowed: &[&str]) -> Option<WordValue> {
    allowed.contains(&value).then(|| WordValue::choice(value))
}

fn scope(value: &str) -> Option<WordValue> {
    choice(value, &["overall", "sign_in", "project", "alfonso"])
}

fn period(value: &str) -> Option<WordValue> {
    choice(value, &["day", "month"])
}

struct OrdinaryLimit {
    scope: WordValue,
    period: WordValue,
    cap: WordValue,
    counted: WordValue,
    left: WordValue,
    has_room: bool,
}

impl OrdinaryLimit {
    fn new(scope_name: &str, period_name: &str, cap: i64, counted: i64) -> Option<Self> {
        Some(Self {
            scope: scope(scope_name)?,
            period: period(period_name)?,
            cap: money(cap)?,
            counted: money(counted)?,
            left: money(text::room_left(cap, counted))?,
            has_room: cap > counted,
        })
    }

    fn sentence(&self) -> Text {
        let base = [
            ("scope", self.scope.clone()),
            ("limit", self.cap.clone()),
            ("period", self.period.clone()),
        ];
        if self.has_room {
            phrase(
                "limit_remaining",
                base.into_iter().chain([("left", self.left.clone())]),
            )
        } else {
            phrase("limit_used", base)
        }
    }

    fn further_fact(self) -> Fact {
        Fact {
            label: phrase(
                "other_limit",
                [("scope", self.scope), ("period", self.period)],
            ),
            value: phrase(
                "limit_balance",
                [
                    ("limit", self.cap),
                    ("counted", self.counted),
                    ("left", self.left),
                ],
            ),
        }
    }
}

fn ordinary_words(
    card: &BudgetCard,
    balance: CardBalance,
    wording: Option<CardWaitWording>,
    run: Option<&RunQuestion>,
) -> Option<Words> {
    if run.is_some_and(|run| !text::valid_run(card, run)) {
        return None;
    }
    let key = &card.limit;
    let limit = OrdinaryLimit::new(
        &key.scope,
        &key.period_kind,
        key.limit_nanos,
        card.counted_nanos,
    )?;
    let (limit_label, paid_label) = if key.period_kind == "day" {
        ("daily_limit", "paid_today")
    } else {
        ("monthly_limit", "paid_month")
    };
    let mut sentences = vec![limit.sentence()];
    let mut facts = vec![
        fact(limit_label, amount("amount", limit.cap)),
        fact(paid_label, amount("amount", money(balance.paid_nanos)?)),
        fact("reserved", amount("amount", money(balance.held_nanos)?)),
        fact(
            "pending_price",
            amount("amount", money(balance.estimated_nanos)?),
        ),
    ];
    let blocked = if let Some(estimate) = card.estimate() {
        let (cost, label) = if run.is_some() {
            ("step_cost", "estimated_step")
        } else {
            ("request_cost", "estimated_request")
        };
        let estimate = money(estimate)?;
        sentences.push(amount(cost, estimate.clone()));
        facts.push(fact(label, amount("amount", estimate)));
        "blocked_over"
    } else {
        sentences.push(bare("price_unknown"));
        facts.push(fact("price", bare("not_known")));
        if balance.increase_nanos.is_some() {
            "blocked_request"
        } else {
            "blocked_at"
        }
    };
    if let Some(increase) = balance.increase_nanos {
        if increase <= card.estimate().unwrap_or_default() {
            return None;
        }
        sentences.push(amount("add_with_reservation", money(increase)?));
    }
    for row in &card.further_limits {
        let (cap, counted) = text::further_amounts(row).ok()?;
        let further = OrdinaryLimit::new(
            row["scope"].as_str()?,
            row["period"].as_str()?,
            cap,
            counted,
        )?;
        sentences.push(further.sentence());
        facts.push(further.further_fact());
    }
    let (title, allow, blocked) = if let Some(run) = run {
        let extra = money(run.extra_nanos)?;
        let question = [("extra", extra.clone()), ("period", limit.period)];
        let (title, above_limit, above_total, label, allow) = if run.reusable {
            (
                "run_title",
                "run_above_limit",
                "run_above_total",
                "extra_run",
                (ALLOW_RUN, phrase("allow_run", [("extra", extra.clone())])),
            )
        } else {
            (
                "step_title",
                "step_above_limit",
                "step_above_total",
                "extra_step",
                one_time(),
            )
        };
        sentences.push(if card.counted_nanos > key.limit_nanos {
            phrase(
                above_total,
                question.into_iter().chain([("total", limit.counted)]),
            )
        } else {
            phrase(above_limit, question)
        });
        facts.push(fact(label, amount("amount", extra.clone())));
        (phrase(title, [("extra", extra)]), allow, "blocked_step")
    } else {
        match wording {
            Some(CardWaitWording::SearchV1) => {
                sentences.extend([bare("allow_search"), bare("resume_search")])
            }
            None => sentences.push(bare("ask_once")),
        }
        (bare("spending_limit"), one_time(), blocked)
    };
    Some(Words::new(
        title,
        sentences,
        facts,
        allow,
        card.explain_no_answer.then(|| bare(blocked)),
    ))
}

#[cfg(test)]
mod tests;
