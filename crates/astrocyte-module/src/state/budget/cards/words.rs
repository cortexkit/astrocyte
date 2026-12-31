//! Translation facts for the English approval filing, from the same saved card.

use std::collections::BTreeMap;

use astrocyte_core::budget_holds::{
    store::{BudgetCard, CardBalance, CardWaitWording, RunQuestion},
    MediaDetails,
};
use cortexkit_causes::{Phrase, Text, Value as WordValue};
use cortexkit_role_budget::{OutputFacts, MAX_NANOS};
use serde::{Deserialize, Serialize};
use serde_json::Value;

use super::super::media;
use super::{text, CardMoney, Direction, ALLOW, ALLOW_RUN, DENY};

const MAX_WORDS_BYTES: usize = 262_144;

/// A card gets a complete translation or keeps all of its English text.
pub(super) fn project(card: &BudgetCard) -> Option<Value> {
    let request = card.filing_request.as_ref()?;
    if super::original(card) || request.run.is_damaged() {
        return None;
    }
    if let Some(context) = media::saved_card_media(card).ok()? {
        return media_words(card, &context, context.terms.media.as_ref()?)?.checked_json();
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

fn money(display: CardMoney, nanos: impl TryInto<i64>, direction: Direction) -> Option<WordValue> {
    let nanos = nanos.try_into().ok()?;
    if u64::try_from(nanos).ok()? > MAX_NANOS {
        return None;
    }
    let nanos = u64::try_from(display.nanos(nanos, direction)).ok()?;
    Some(WordValue::money(nanos, "USD"))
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
    fn new(
        display: CardMoney,
        scope_name: &str,
        period_name: &str,
        cap: i64,
        counted: i64,
    ) -> Option<Self> {
        Some(Self {
            scope: scope(scope_name)?,
            period: period(period_name)?,
            cap: money(display, cap, Direction::Exact)?,
            counted: money(display, counted, Direction::Up)?,
            left: money(display, text::room_left(cap, counted), Direction::Down)?,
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

fn media_words(
    card: &BudgetCard,
    context: &media::SavedMedia,
    media: &MediaDetails,
) -> Option<Words> {
    let display = CardMoney::for_card(card);
    let output = OutputFacts::deserialize(context.terms.output_facts.as_deref()?).ok()?;
    let (make, output) = media_output(&media.kind, output)?;
    let estimate = context.terms.est_cost_nanos?;
    let cost = money(display, estimate, Direction::Up)?;
    let (cost_sentence, cost_fact) = match context.terms.max_cost_nanos {
        Some(max) if max > estimate => {
            let values = [
                ("estimate", cost),
                ("reserve", money(display, max, Direction::Up)?),
            ];
            (
                phrase("media_reservation", values.clone()),
                phrase("media_cost", values),
            )
        }
        _ => (amount("request_cost", cost.clone()), amount("amount", cost)),
    };
    let reason = bare(super::media_reason_text(context).1);
    let mut facts = vec![
        fact("output", output),
        fact("provider", Text::AsWritten),
        fact("model", Text::AsWritten),
        fact("cost", cost_fact),
        fact("need_approval", reason.clone()),
    ];
    for row in &context.crossed_media {
        let scope = choice(
            row.scope.as_str(),
            &["overall", "project", "alfonso", "workspace"],
        )?;
        let kind = choice(
            row.covers.as_str(),
            &[
                "media",
                "image",
                "video",
                "speech",
                "transcription",
                "music",
            ],
        )?;
        facts.push(media_balance(
            display,
            phrase("media_allowance", [("media_scope", scope), ("kind", kind)]),
            row.limit_nanos,
            row.remaining_nanos,
        )?);
    }
    for row in &context.crossed_ordinary {
        let scope = scope(row.terms.scope.as_str())?;
        let period = period(row.terms.period.as_str())?;
        facts.push(media_balance(
            display,
            phrase("media_limit", [("scope", scope), ("period", period)]),
            row.terms.limit_nanos,
            row.remaining_nanos,
        )?);
    }
    Some(Words::new(
        bare("media_title"),
        vec![make, cost_sentence, reason, bare("ask_once")],
        facts,
        one_time(),
        card.explain_no_answer.then(|| bare("blocked_request")),
    ))
}

fn media_balance(display: CardMoney, label: Text, limit: u64, remaining: u64) -> Option<Fact> {
    Some(Fact {
        label,
        value: phrase(
            "media_balance",
            [
                ("limit", money(display, limit, Direction::Exact)?),
                ("left", money(display, remaining, Direction::Down)?),
            ],
        ),
    })
}

fn media_output(kind: &str, output: OutputFacts) -> Option<(Text, Text)> {
    let count = |code, n| phrase(code, [("count", WordValue::count(n))]);
    let (make, units) = match kind {
        "image" => (count("make_images", output.count?), "images"),
        "video" => (count("make_videos", output.count?), "videos"),
        "music" => (count("make_music", output.count?), "music_pieces"),
        "speech" => (bare("make_speech"), "speech_clips"),
        "transcription" if output.duration_ms.is_some() => (bare("make_transcript"), "transcripts"),
        _ => return None,
    };
    let mut parts = Vec::new();
    if let Some(n) = output.count {
        parts.push(count(units, n));
    }
    if let Some(ms) = output.duration_ms {
        // The producer rounds the English description up to whole seconds.
        let rounded_ms = ms.div_ceil(1000) * 1000;
        parts.push(phrase(
            "media_length",
            [("duration", WordValue::duration(rounded_ms))],
        ));
    }
    if let Some(n) = output.characters {
        parts.push(count("spoken_characters", n));
    }
    if let (Some(width), Some(height)) = (output.width, output.height) {
        parts.push(phrase(
            "media_size",
            [
                ("width", WordValue::count(width)),
                ("height", WordValue::count(height)),
            ],
        ));
    }
    if let Some(format) = output.format {
        parts.push(Text::written(format));
    }
    (!parts.is_empty()).then(|| (make, Text::joined("commas", parts)))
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
    let display = CardMoney::for_card(card);
    let cost_money = |nanos| money(display, nanos, Direction::Up);
    let key = &card.limit;
    let limit = OrdinaryLimit::new(
        display,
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
        fact(
            paid_label,
            amount("amount", cost_money(balance.paid_nanos)?),
        ),
        fact(
            "reserved",
            amount("amount", cost_money(balance.held_nanos)?),
        ),
        fact(
            "pending_price",
            amount("amount", cost_money(balance.estimated_nanos)?),
        ),
    ];
    if let Some(estimate) = card.estimate() {
        let (cost, label) = if run.is_some() {
            ("step_cost", "estimated_step")
        } else {
            ("request_cost", "estimated_request")
        };
        let estimate = cost_money(estimate)?;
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
        sentences.push(amount("restored_reservation", cost_money(increase)?));
    }
    for row in &card.further_limits {
        let (cap, counted) = text::further_amounts(row).ok()?;
        let further = OrdinaryLimit::new(
            display,
            row["scope"].as_str()?,
            row["period"].as_str()?,
            cap,
            counted,
        )?;
        further.sentences(&mut sentences);
        facts.push(further.further_fact());
    }
    let (title, allow) = if let Some(run) = run {
        let extra = money(display, run.extra_nanos, display.run_total())?;
        let total = if card.counted_nanos > key.limit_nanos {
            Some(money(display, card.counted_nanos, display.run_total())?)
        } else {
            None
        };
        let terms = |over_limit, above_total| {
            if let Some(total) = &total {
                phrase(
                    above_total,
                    [("extra", extra.clone()), ("total", total.clone())],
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
            value: amount(
                "amount",
                money(display, text::ceiling(card, run)?, display.run_total())?,
            ),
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
