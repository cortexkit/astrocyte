//! Typed values in the English spending questions. The apps translate the
//! whole question or use its original text. None of these phrases grants permission.

use cortexkit_causes::{As, PhraseDefinition, ValueSpec, ValueType};

pub(super) fn definitions() -> Vec<PhraseDefinition> {
    let scope = || ValueSpec::choice("scope", ["overall", "sign_in", "project", "alfonso"]);
    let media_scope = || {
        ValueSpec::choice(
            "media_scope",
            ["overall", "project", "alfonso", "workspace"],
        )
    };
    let period = || ValueSpec::choice("period", ["day", "month"]);
    let kind = || {
        ValueSpec::choice(
            "kind",
            [
                "media",
                "image",
                "video",
                "speech",
                "transcription",
                "music",
            ],
        )
    };
    let money = |name| ValueSpec::new(name, ValueType::Money);
    let count = |name| ValueSpec::new(name, ValueType::Count);
    vec![
        PhraseDefinition::new(
            "add_with_reservation",
            As::SENTENCE,
            "Including the earlier reservation, this would add {amount} to the total.",
        )
        .with_values([money("amount")])
        .retired(),
        PhraseDefinition::new(
            "allow_from_total",
            As::BUTTON,
            "Allow up to {extra} above {total}",
        )
        .with_values([money("extra"), money("total")]),
        PhraseDefinition::new("allow_once", As::BUTTON, "Allow once"),
        PhraseDefinition::new(
            "allow_over_limit",
            As::BUTTON,
            "Allow up to {extra} over the limit",
        )
        .with_values([money("extra")]),
        PhraseDefinition::new("allow_run", As::BUTTON, "Allow up to {extra} extra")
            .with_values([money("extra")])
            .retired(),
        PhraseDefinition::new("allow_search", As::SENTENCE, "Allow once runs this search.")
            .retired(),
        PhraseDefinition::new(
            "already_counted",
            As::SENTENCE,
            "{period} total is already {total}, including reservations.",
        )
        .with_values([period(), money("total")]),
        PhraseDefinition::new("amount", As::VALUE, "{amount}").with_values([money("amount")]),
        PhraseDefinition::new("approval_ceiling", As::LABEL, "Approval ceiling {period}")
            .with_values([period()]),
        PhraseDefinition::new("ask_once", As::SENTENCE, "Allow it once?"),
        PhraseDefinition::new(
            "blocked_at",
            As::SENTENCE,
            "The spend stays blocked while the limit is reached.",
        )
        .retired(),
        PhraseDefinition::new(
            "blocked_media",
            As::SENTENCE,
            "The media request stays blocked without approval.",
        )
        .retired(),
        PhraseDefinition::new(
            "blocked_over",
            As::SENTENCE,
            "The spend stays blocked while it exceeds the limit.",
        )
        .retired(),
        PhraseDefinition::new(
            "blocked_request",
            As::SENTENCE,
            "The request stays blocked without approval.",
        ),
        PhraseDefinition::new(
            "blocked_step",
            As::SENTENCE,
            "The step stays blocked without approval.",
        )
        .retired(),
        PhraseDefinition::new("cost", As::LABEL, "Cost"),
        PhraseDefinition::new("daily_limit", As::LABEL, "Daily limit").retired(),
        PhraseDefinition::new("deny", As::BUTTON, "Don't allow"),
        PhraseDefinition::new("estimated_request", As::LABEL, "Estimated request cost"),
        PhraseDefinition::new("estimated_step", As::LABEL, "Estimated step cost"),
        PhraseDefinition::new(
            "exceeds_allowance",
            As::SENTENCE,
            "This would exceed a media allowance.",
        ),
        PhraseDefinition::new(
            "exceeds_limit",
            As::SENTENCE,
            "This would exceed a spending limit.",
        ),
        PhraseDefinition::new("extra_run", As::LABEL, "Extra for this run only"),
        PhraseDefinition::new("extra_step", As::LABEL, "Extra for this step only"),
        PhraseDefinition::new("images", As::VALUE, "{count} images").with_values([count("count")]),
        PhraseDefinition::new(
            "limit_amount",
            As::SENTENCE,
            "{scope} {period} limit is {limit}.",
        )
        .with_values([money("limit"), period(), scope()]),
        PhraseDefinition::new(
            "limit_balance",
            As::VALUE,
            "{limit} limit, {counted} counted, {left} left",
        )
        .with_values([money("counted"), money("left"), money("limit")]),
        PhraseDefinition::new(
            "limit_remaining",
            As::SENTENCE,
            "{scope} {limit} {period} limit has {left} left, counting reservations.",
        )
        .with_values([money("left"), money("limit"), period(), scope()]),
        PhraseDefinition::new(
            "limit_used",
            As::SENTENCE,
            "{scope} {limit} {period} limit is used up.",
        )
        .with_values([money("limit"), period(), scope()]),
        PhraseDefinition::new("make_for", As::SENTENCE, "Make {output} for {amount}?")
            .with_values([money("amount"), ValueSpec::new("output", ValueType::Name)])
            .retired(),
        PhraseDefinition::new("make_images", As::SENTENCE, "Make {count} images?")
            .with_values([count("count")]),
        PhraseDefinition::new("make_music", As::SENTENCE, "Make {count} pieces of music?")
            .with_values([count("count")]),
        PhraseDefinition::new("make_output", As::SENTENCE, "Make {output}?")
            .with_values([ValueSpec::new("output", ValueType::Name)])
            .retired(),
        PhraseDefinition::new("make_speech", As::SENTENCE, "Turn the text into speech?"),
        PhraseDefinition::new(
            "make_transcript",
            As::SENTENCE,
            "Write down what is said in the recording?",
        ),
        PhraseDefinition::new("make_videos", As::SENTENCE, "Make {count} videos?")
            .with_values([count("count")]),
        PhraseDefinition::new(
            "media_allowance",
            As::LABEL,
            "{media_scope} {kind} allowance",
        )
        .with_values([kind(), media_scope()]),
        PhraseDefinition::new("media_balance", As::VALUE, "{limit} limit, {left} left")
            .with_values([money("left"), money("limit")]),
        PhraseDefinition::new(
            "media_cost",
            As::VALUE,
            "Estimated {estimate}, {reserve} to reserve",
        )
        .with_values([money("estimate"), money("reserve")]),
        PhraseDefinition::new("media_length", As::VALUE, "{duration}")
            .with_values([ValueSpec::new("duration", ValueType::Duration)]),
        PhraseDefinition::new("media_limit", As::LABEL, "{scope} {period} limit")
            .with_values([period(), scope()]),
        PhraseDefinition::new(
            "media_reservation",
            As::SENTENCE,
            "Estimated cost {estimate}, {reserve} to reserve.",
        )
        .with_values([money("estimate"), money("reserve")]),
        PhraseDefinition::new("media_size", As::VALUE, "{width} × {height}")
            .with_values([count("width"), count("height")]),
        PhraseDefinition::new("media_title", As::TITLE, "Allow spending for media?"),
        PhraseDefinition::new("model", As::LABEL, "Model"),
        PhraseDefinition::new("monthly_limit", As::LABEL, "Monthly limit").retired(),
        PhraseDefinition::new("music_pieces", As::VALUE, "{count} pieces of music")
            .with_values([count("count")]),
        PhraseDefinition::new("need_approval", As::LABEL, "Why approval is needed"),
        PhraseDefinition::new("no_allowance", As::SENTENCE, "No allowance set."),
        PhraseDefinition::new("not_known", As::VALUE, "Not known"),
        PhraseDefinition::new("other_limit", As::LABEL, "{scope} {period} limit")
            .with_values([period(), scope()]),
        PhraseDefinition::new("output", As::LABEL, "Output"),
        PhraseDefinition::new("paid_month", As::LABEL, "Paid this month"),
        PhraseDefinition::new("paid_today", As::LABEL, "Paid today"),
        PhraseDefinition::new("pending_price", As::LABEL, "Estimated, price pending"),
        PhraseDefinition::new("price", As::LABEL, "Price"),
        PhraseDefinition::new(
            "price_unknown",
            As::SENTENCE,
            "The price of this request isn't known.",
        ),
        PhraseDefinition::new("provider", As::LABEL, "Provider"),
        PhraseDefinition::new(
            "request_cost",
            As::SENTENCE,
            "This request could cost {amount}.",
        )
        .with_values([money("amount")]),
        PhraseDefinition::new(
            "request_title",
            As::TITLE,
            "Allow this request to exceed a spending limit?",
        ),
        PhraseDefinition::new("reserved", As::LABEL, "Reserved"),
        PhraseDefinition::new(
            "restored_reservation",
            As::SENTENCE,
            "Counting the earlier reservation for this work, the total would rise by {amount}.",
        )
        .with_values([money("amount")]),
        PhraseDefinition::new(
            "resume_search",
            As::SENTENCE,
            "If the agent has stopped waiting, it runs when the agent resumes it.",
        )
        .retired(),
        PhraseDefinition::new("rule_asks", As::SENTENCE, "A media rule requires approval."),
        PhraseDefinition::new(
            "run_above_limit",
            As::SENTENCE,
            "Allow this run to go up to {extra} over the limit {period}?",
        )
        .with_values([money("extra"), period()])
        .retired(),
        PhraseDefinition::new(
            "run_above_total",
            As::SENTENCE,
            "Allow this run to go up to {extra} above the current total of {total} {period}?",
        )
        .with_values([money("extra"), period(), money("total")])
        .retired(),
        PhraseDefinition::new(
            "run_from_total",
            As::TITLE,
            "Allow this run up to {extra} above {total}?",
        )
        .with_values([money("extra"), money("total")]),
        PhraseDefinition::new(
            "run_over_limit",
            As::TITLE,
            "Allow this run up to {extra} over the limit?",
        )
        .with_values([money("extra")]),
        PhraseDefinition::new(
            "run_title",
            As::TITLE,
            "Allow up to {extra} extra for this run?",
        )
        .with_values([money("extra")])
        .retired(),
        PhraseDefinition::new(
            "search_resume",
            As::SENTENCE,
            "Otherwise, that program must resume the same search.",
        ),
        PhraseDefinition::new(
            "search_waiting",
            As::SENTENCE,
            "“Allow once” runs this search if the program that requested it is still waiting.",
        ),
        PhraseDefinition::new("spending_limit", As::TITLE, "Spending limit").retired(),
        PhraseDefinition::new("speech_clips", As::VALUE, "{count} speech clips")
            .with_values([count("count")]),
        PhraseDefinition::new("spoken_characters", As::VALUE, "{count} characters")
            .with_values([count("count")]),
        PhraseDefinition::new(
            "step_above_limit",
            As::SENTENCE,
            "Allow only this step, {extra} over the limit {period}?",
        )
        .with_values([money("extra"), period()])
        .retired(),
        PhraseDefinition::new(
            "step_above_total",
            As::SENTENCE,
            "Allow only this step, {extra} above the current total of {total} {period}?",
        )
        .with_values([money("extra"), period(), money("total")])
        .retired(),
        PhraseDefinition::new(
            "step_cost",
            As::SENTENCE,
            "The next step could cost {amount}.",
        )
        .with_values([money("amount")]),
        PhraseDefinition::new(
            "step_from_total",
            As::TITLE,
            "Allow this step up to {extra} above {total}?",
        )
        .with_values([money("extra"), money("total")]),
        PhraseDefinition::new(
            "step_over_limit",
            As::TITLE,
            "Allow this step up to {extra} over the limit?",
        )
        .with_values([money("extra")]),
        PhraseDefinition::new(
            "step_title",
            As::TITLE,
            "Allow {extra} extra for this step?",
        )
        .with_values([money("extra")])
        .retired(),
        PhraseDefinition::new("tracker", As::LABEL, "Spending Tracker"),
        PhraseDefinition::new("transcripts", As::VALUE, "{count} transcripts")
            .with_values([count("count")]),
        PhraseDefinition::new("videos", As::VALUE, "{count} videos").with_values([count("count")]),
    ]
}
