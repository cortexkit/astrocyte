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
    if super::original(card) || request.run.is_damaged() {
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
    comparison: std::cmp::Ordering,
}

impl OrdinaryLimit {
    fn new(scope_name: &str, period_name: &str, cap: i64, counted: i64) -> Option<Self> {
        Some(Self {
            scope: scope(scope_name)?,
            period: period(period_name)?,
            cap: money(cap)?,
            counted: money(counted)?,
            left: money(text::room_left(cap, counted))?,
            comparison: counted.cmp(&cap),
        })
    }

    fn sentences(&self, out: &mut Vec<Text>) {
        let base = [
            ("scope", self.scope.clone()),
            ("limit", self.cap.clone()),
            ("period", self.period.clone()),
        ];
        match self.comparison {
            std::cmp::Ordering::Less => out.push(phrase(
                "limit_remaining",
                base.into_iter().chain([("left", self.left.clone())]),
            )),
            std::cmp::Ordering::Equal => out.push(phrase("limit_used", base)),
            std::cmp::Ordering::Greater => {
                out.push(phrase("limit_amount", base));
                out.push(phrase(
                    "already_counted",
                    [
                        ("period", self.period.clone()),
                        ("total", self.counted.clone()),
                    ],
                ));
            }
        }
    }

    fn label(&self) -> Text {
        phrase(
            "other_limit",
            [
                ("scope", self.scope.clone()),
                ("period", self.period.clone()),
            ],
        )
    }

    fn further_fact(self) -> Fact {
        Fact {
            label: self.label(),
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
    let paid_label = if key.period_kind == "day" {
        "paid_today"
    } else {
        "paid_month"
    };
    let mut sentences = Vec::new();
    limit.sentences(&mut sentences);
    let mut facts = vec![
        Fact {
            label: limit.label(),
            value: amount("amount", limit.cap),
        },
        fact(paid_label, amount("amount", money(balance.paid_nanos)?)),
        fact("reserved", amount("amount", money(balance.held_nanos)?)),
        fact(
            "pending_price",
            amount("amount", money(balance.estimated_nanos)?),
        ),
    ];
    if let Some(estimate) = card.estimate() {
        let (cost, label) = if run.is_some() {
            ("step_cost", "estimated_step")
        } else {
            ("request_cost", "estimated_request")
        };
        let estimate = money(estimate)?;
        sentences.push(amount(cost, estimate.clone()));
        facts.push(fact(label, amount("amount", estimate)));
    } else {
        sentences.push(bare("price_unknown"));
        facts.push(fact("price", bare("not_known")));
    }
    if let Some(increase) = balance.increase_nanos {
        if increase <= card.estimate().unwrap_or_default() {
            return None;
        }
        sentences.push(amount("restored_reservation", money(increase)?));
    }
    for row in &card.further_limits {
        let (cap, counted) = text::further_amounts(row).ok()?;
        let further = OrdinaryLimit::new(
            row["scope"].as_str()?,
            row["period"].as_str()?,
            cap,
            counted,
        )?;
        further.sentences(&mut sentences);
        facts.push(further.further_fact());
    }
    let (title, allow) = if let Some(run) = run {
        let extra = money(run.extra_nanos)?;
        let above = card.counted_nanos > key.limit_nanos;
        let terms = |over_limit, above_total| {
            if above {
                phrase(
                    above_total,
                    [("extra", extra.clone()), ("total", limit.counted.clone())],
                )
            } else {
                phrase(over_limit, [("extra", extra.clone())])
            }
        };
        let (title, label, allow) = if run.reusable {
            (
                terms("run_over_limit", "run_from_total"),
                "extra_run",
                (ALLOW_RUN, terms("allow_over_limit", "allow_from_total")),
            )
        } else {
            (
                terms("step_over_limit", "step_from_total"),
                "extra_step",
                one_time(),
            )
        };
        sentences.push(title.clone());
        facts.push(fact(label, amount("amount", extra)));
        facts.push(Fact {
            label: phrase("approval_ceiling", [("period", limit.period)]),
            value: amount("amount", money(text::ceiling(card, run)?)?),
        });
        (title, allow)
    } else {
        match wording {
            Some(CardWaitWording::SearchV1) => {
                sentences.extend([bare("search_waiting"), bare("search_resume")])
            }
            None => sentences.push(bare("ask_once")),
        }
        (bare("request_title"), one_time())
    };
    Some(Words::new(
        title,
        sentences,
        facts,
        allow,
        card.explain_no_answer.then(|| bare("blocked_request")),
    ))
}

#[cfg(test)]
mod tests;
