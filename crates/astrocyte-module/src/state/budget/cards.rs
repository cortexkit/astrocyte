use std::collections::BTreeMap;
use std::future::Future;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, Weak};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use astrocyte_core::budget_holds::store::{
    BudgetCard, CardBalance, CardFilingRequest, CardFormat, CardWaitWording, LimitKey,
};
use astrocyte_core::budget_holds::{HoldOwner, MediaDetails, RunIdentity, ROUTING_MODULE};
use cortexkit_role_budget::{Mode, SpendLimit, Verdict};
use serde::Deserialize;
use serde_json::{json, Value};
use subc_client_rs::{CallError, RouteHandle, SubcConsumer};
use subc_protocol::RouteTarget;
use tokio::sync::Mutex as AsyncMutex;

pub(super) use super::media::names_limit;
use super::{
    admission::Ask, media::SavedMedia, mirror::limit_key, now_ms, BudgetPeriods, SharedState,
};
use crate::config::AtLimit;
use crate::peer_exchange::{self, PeerAccess};

mod money;
mod settlement;
mod text;
mod withdrawal;
mod words;

use money::{CardMoney, Direction};
pub(super) use settlement::expired_run_question;
use settlement::{same_pending_question, PeerUpdate};

#[derive(Default)]
pub(super) struct Gates(Mutex<BTreeMap<String, Weak<AsyncMutex<()>>>>);

impl Gates {
    fn for_card(&self, id: &str) -> Arc<AsyncMutex<()>> {
        let mut gates = self
            .0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if let Some(gate) = gates.get(id).and_then(Weak::upgrade) {
            return gate;
        }
        gates.retain(|_, gate| gate.strong_count() != 0);
        let gate = Arc::new(AsyncMutex::new(()));
        gates.insert(id.into(), Arc::downgrade(&gate));
        gate
    }
}

pub(super) const REQUESTER: &str = "card-requester-astrocyte/v1";
const PRESENCE: &str = "consent-card-picks/v1";
const NO_ANSWER: &str = "card-no-answer/v1";
const WORDS: &str = "card-words/v1";
const GET_BY_KEY: &str = "consent-get-by-key/v1";
const PEER: &str = "cingulate";
const ALLOW: &str = "allow_once";
const ALLOW_RUN: &str = "allow_run";
const DENY: &str = "deny";
const PEER_TIMEOUT: Duration = Duration::from_secs(2);
const POLL_INTERVAL: Duration = Duration::from_secs(2);
/// How long Approvals keeps a card open.
const CARD_LIFETIME_MS: i64 = 24 * 60 * 60 * 1_000;

#[derive(Clone, Copy, Debug, Default)]
pub(super) struct Capabilities {
    presence: bool,
    no_answer: bool,
    words: bool,
}

impl Capabilities {
    pub(super) fn format(self) -> CardFormat {
        if self.words {
            CardFormat::Translatable
        } else {
            CardFormat::English
        }
    }

    fn from_catalog(modules: &[subc_client_rs::CatalogEntry]) -> Option<Self> {
        let cingulate = modules
            .iter()
            .find(|module| module.module_id == PEER && module.is_running() && module.ready)?;
        let provides = &cingulate.capabilities.as_ref()?.provides;
        let has = |name| provides.iter().any(|claim| claim == name);
        has(REQUESTER).then(|| Self {
            presence: has(PRESENCE),
            no_answer: has(NO_ANSWER),
            words: has(WORDS) && has(GET_BY_KEY),
        })
    }

    fn can_file(self, card: &BudgetCard) -> bool {
        (!card.require_presence || self.presence) && (!card.explain_no_answer || self.no_answer)
    }
}

pub(super) fn finish_media_draft(
    card: &mut BudgetCard,
    context: SavedMedia,
    capabilities: Capabilities,
) {
    // Keep the advertised presence requirement only for cards whose approval
    // passes a limit or an allowance, also when a rule asks each time anyway.
    // Filing and settlement use the saved flag.
    card.require_presence &=
        !(context.crossed_media.is_empty() && context.crossed_ordinary.is_empty());
    card.media_context = Some(context.into_storage());
    if capabilities.words && words::project(card).is_some() {
        if let Some(request) = &mut card.filing_request {
            request.format = CardFormat::Translatable;
        }
    }
}

pub(super) fn new_card(
    request: &Ask,
    owner: &HoldOwner,
    placement: String,
    key: LimitKey,
    limit: &SpendLimit,
    capabilities: Capabilities,
    now: i64,
) -> BudgetCard {
    let mut card = draft(
        request,
        owner,
        placement,
        (key, limit.spent_nanos),
        capabilities,
        now,
    );
    card.held_nanos = limit.held_nanos;
    card
}

pub(super) fn draft(
    request: &Ask,
    owner: &HoldOwner,
    placement: String,
    (key, counted): (LimitKey, u64),
    capabilities: Capabilities,
    now: i64,
) -> BudgetCard {
    static NEXT: AtomicU64 = AtomicU64::new(0);
    let sequence = NEXT.fetch_add(1, Ordering::Relaxed);
    let stamp = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_nanos();
    let pid = std::process::id();
    BudgetCard {
        card_id: format!("budget-{stamp:x}-{pid:x}-{sequence:x}"),
        request_id: request.request_id.clone(),
        hold_request_id: placement,
        hold_id: request.hold_id.clone(),
        limit: key,
        further_limits: Vec::new(),
        // The budget request decoder bounds both estimate and maximum at 2^53 - 1 nanos.
        // The column can't be null, so an unknown price is stored as zero here and
        // as a missing estimate in the card's saved terms; read `BudgetCard::estimate`.
        estimated_nanos: i64::try_from(request.estimate.unwrap_or_default())
            .expect("budget wire amounts fit in i64"),
        // The limit verdict's counted spend is bounded by the same budget/v1 wire maximum.
        counted_nanos: i64::try_from(counted).expect("budget wire amounts fit in i64"),
        held_nanos: None,
        agent_id: owner.agent_id.clone(),
        project_id: owner.project_id.clone(),
        credential_id: request.credential_id.clone(),
        created_at_ms: now,
        sent_state: "unsent".into(),
        state: "pending".into(),
        answered_at_ms: None,
        require_presence: capabilities.presence,
        explain_no_answer: capabilities.no_answer,
        elicitation_id: None,
        card_expires_at_ms: None,
        media_context: None,
        filing_request: None,
        proof: Default::default(),
    }
}

pub(super) fn filing_request(request: &Ask, spender: &str) -> CardFilingRequest {
    use cortexkit_role_budget::Kind;
    CardFilingRequest {
        spender_module: spender.into(),
        format: CardFormat::English,
        round_money: true,
        round_run_total: true,
        // Only searches wait on their card and resume today. A connector
        // spender doesn't, so its card must not promise that it runs later.
        wording: match request.kind {
            Kind::Search => Some(CardWaitWording::SearchV1),
            _ => None,
        },
        balance: None,
        run: Default::default(),
    }
}

pub(super) fn pending(card: &BudgetCard, mut limit: SpendLimit) -> Verdict {
    if let Ok(counted) = u64::try_from(card.counted_nanos) {
        limit.spent_nanos = counted;
    }
    limit.held_nanos = card.held_nanos;
    Verdict::Pending {
        card_id: card.card_id.clone(),
        limit,
    }
}

/// Whether a card's approval passes all of these limits, because the card named each
/// of them to the person.
pub(super) fn names_limits(
    card: &BudgetCard,
    crossed: &[SpendLimit],
    periods: BudgetPeriods,
) -> bool {
    crossed.iter().all(|limit| {
        limit_key(limit, periods) == card.limit || names_limit(&card.further_limits, limit)
    })
}

pub(super) fn refused(state: &str) -> bool {
    matches!(state, "denied" | "dismissed" | "timed_out")
}

fn period_adjective(period: &str) -> &'static str {
    match period {
        "day" => "daily",
        _ => "monthly",
    }
}

pub(super) fn filing(card: &BudgetCard) -> Result<Value, &'static str> {
    let media = super::media::saved_card_media(card)?;
    if media.is_some() && run_question(card).is_some() {
        return Err("Media approval cannot authorize a run.");
    }
    // The phone's approval list and its notification show only the prompt, so
    // the prompt itself names the limits that the request would pass and says what
    // the request could cost, or that its price isn't known. The tracker knows ids,
    // not display names, and the apps draw facts as plain text, so the sentence and
    // the facts stay in words and the ids go in `scope`, which Cingulate serves to
    // the apps unchanged for them to turn into names. `scope` is display data only:
    // Cingulate grants nothing from it, and the card's subject stays this module.
    let text = text::card_text(card)?;
    let mut scope = if media.is_some() {
        json!({"spend_kind": "media"})
    } else {
        json!({"spend_kind": "limit", "limit": card.limit.scope})
    };
    if let Some(agent_id) = &card.agent_id {
        scope["agent_id"] = json!(agent_id);
    }
    match card.limit.scope.as_str() {
        "project" => scope["project_id"] = json!(card.limit.scope_id),
        "sign_in" => scope["credential_id"] = json!(card.limit.scope_id),
        _ => {}
    }
    let question = match card.filing_request.as_ref().and_then(|request| request.wording) {
        Some(CardWaitWording::SearchV1) if original(card) => "Allow once runs this search. If the agent has stopped waiting, it runs when the agent resumes it.",
        Some(CardWaitWording::SearchV1) => "“Allow once” runs this search if the program that requested it is still waiting. Otherwise, that program must resume the same search.",
        None => "Allow it once?",
    };
    let mut params = json!({
        "kind": "consent",
        "title": text.title,
        "prompt": format!("{} {question}", text.sentences),
        "target": {"kind": "spend", "label": "Spending Tracker"},
        "facts": text.facts,
        "scope": scope,
        "args_digest": card.card_id,
        "dedup_key": card.card_id,
        "requester_ref": card.card_id,
        "options": [
            {"id": ALLOW, "label": "Allow once", "effect": "grant"},
            {"id": DENY, "label": "Don't allow", "effect": "decline"},
        ],
        "default": DENY,
        "urgency": "normal",
        "material_damage": true,
        "on_expiry": "deny",
        "late_execution": "execute",
        "expires_in_ms": CARD_LIFETIME_MS,
    });
    if card.require_presence {
        params["require_presence"] = json!(true);
    }
    if card.explain_no_answer {
        params["no_answer"] = json!(if !original(card) {
            "The request stays blocked without approval."
        } else if card.estimate().is_some() {
            "The spend stays blocked while it exceeds the limit."
        } else {
            "The spend stays blocked while the limit is reached."
        });
    }
    if let Some(context) = media {
        let media = context
            .terms
            .media
            .as_ref()
            .ok_or("Saved Fonso media card has no Fonso media details.")?;
        describe_media(card, &context, media, &mut params)?;
    } else if let Some(question) = run_question(card) {
        text::describe_run(card, question, &mut params)?;
    } else if card.explain_no_answer
        && card.estimate().is_none()
        && card
            .filing_request
            .as_ref()
            .and_then(|r| r.balance)
            .is_some_and(|b| b.increase_nanos.is_some())
    {
        params["no_answer"] = json!("The request stays blocked without approval.");
    }
    if uses_words(card) {
        if let Some(words) = words::project(card) {
            params["words"] = words;
        }
    }
    Ok(params)
}

fn original(card: &BudgetCard) -> bool {
    card.filing_request
        .as_ref()
        .is_none_or(|r| r.format == CardFormat::Original)
}

fn uses_words(card: &BudgetCard) -> bool {
    card.filing_request
        .as_ref()
        .is_some_and(|request| request.format == CardFormat::Translatable)
}

fn run_question(card: &BudgetCard) -> Option<&astrocyte_core::budget_holds::store::RunQuestion> {
    card.filing_request.as_ref()?.run.as_ref()
}

/// A runner asks for its own runs. Routing asks for the run of either runner.
fn can_ask_for(module: &str, run: &RunIdentity) -> bool {
    module == run.runner.as_str() || module == ROUTING_MODULE
}

pub(super) fn damaged_saved_authority(card: &BudgetCard) -> bool {
    use astrocyte_core::budget_holds::store::{CardProof, CardTarget};

    let proof = card.proof.as_ref();
    if card.proof.is_damaged()
        || proof.is_some_and(CardProof::is_damaged)
        || card
            .filing_request
            .as_ref()
            .is_some_and(|request| request.run.is_damaged())
    {
        return true;
    }
    let question = run_question(card);
    if question.is_some_and(|q| !text::valid_run(card, q)) {
        return true;
    }
    let mark = proof.and_then(|proof| proof.run_mark.as_ref());
    let for_routing = card.names_run_for_routing();
    if mark.is_some_and(|mark| {
        // A runner's own question already says whose run it is.
        (question.is_some() && !for_routing)
            || subc_protocol::MachineId::parse(&mark.computer).is_err()
            || card
                .filing_request
                .as_ref()
                .is_none_or(|request| !can_ask_for(&request.spender_module, &mark.run))
    }) || (card.first_use().is_some()
        && (card.state != "approved" || !question.is_some_and(|q| q.reusable)))
    {
        return true;
    }
    let terms = proof.and_then(|proof| proof.request_terms.as_ref());
    if for_routing
        && (terms.and_then(|terms| terms.placed_for.as_ref()) != mark.map(|mark| &mark.run)
            || !matches!(
                proof.and_then(|proof| proof.target.as_ref()),
                Some(CardTarget::New { .. })
            ))
    {
        return true;
    }
    let strict = terms
        .and_then(|terms| terms.placement.as_ref())
        .is_some_and(|placement| placement.strict);
    match proof.and_then(|proof| proof.target.as_ref()) {
        Some(CardTarget::Existing { placement, .. }) => {
            strict
                || placement.request_id != card.hold_request_id
                || card.hold_id.as_ref() != Some(&placement.hold_id)
        }
        Some(CardTarget::New { .. }) => card.request_id != card.hold_request_id,
        None => strict || mark.is_some() || question.is_some(),
    }
}

fn describe_media(
    card: &BudgetCard,
    context: &SavedMedia,
    media: &MediaDetails,
    params: &mut Value,
) -> Result<(), &'static str> {
    // The request decoder bounds both costs at 2^53 - 1 nanos. Stored terms
    // must still convert safely if the card was edited after admission.
    let money = CardMoney::for_card(card);
    let display = |amount, direction| {
        i64::try_from(amount)
            .map(|nanos| money.usd(nanos, direction))
            .map_err(|_| "Saved media card has an invalid request cost.")
    };
    let estimated_nanos = context
        .terms
        .est_cost_nanos
        .ok_or("Saved media card has no request cost.")?;
    let estimate = display(estimated_nanos, Direction::Up)?;
    let maximum = context
        .terms
        .max_cost_nanos
        .filter(|&nanos| nanos > estimated_nanos)
        .map(|nanos| display(nanos, Direction::Up))
        .transpose()?;
    let (reason, _) = media_reason_text(context);
    params["title"] = json!(if original(card) {
        "Approve media spending"
    } else {
        "Allow spending for media?"
    });
    let output = &media.output;
    let (prompt, cost) = if let Some(maximum) = maximum {
        (
            format!("Make {output}? Estimated cost {estimate}, {maximum} to reserve. {reason} Allow it once?"),
            format!("Estimated {estimate}, {maximum} to reserve"),
        )
    } else {
        (
            format!("Make {output} for {estimate}? {reason} Allow it once?"),
            estimate,
        )
    };
    params["prompt"] = json!(prompt);
    let mut facts = vec![
        json!({"label":"Output", "value":media.output}),
        json!({"label":"Provider", "value":media.provider}),
        json!({"label":"Model", "value":media.model}),
        json!({"label":"Cost", "value":cost}),
        json!({"label":"Why approval is needed", "value":reason}),
    ];
    let scope_label = |scope: &str| match scope {
        "alfonso" => "Fonso",
        "project" => "Project",
        "workspace" => "Workspace",
        "sign_in" => "Sign-in",
        _ => "Overall",
    };
    let mut crossing_fact = |label: String, cap, left| -> Result<(), &'static str> {
        let cap = display(cap, Direction::Exact)?;
        let left = display(left, Direction::Down)?;
        facts.push(json!({"label":label, "value":format!("{cap} limit, {left} left")}));
        Ok(())
    };
    for row in &context.crossed_media {
        let scope = scope_label(row.scope.as_str());
        let kind = row.covers.as_str();
        crossing_fact(
            format!("{scope} {kind} allowance"),
            row.limit_nanos,
            row.remaining_nanos,
        )?;
    }
    for row in &context.crossed_ordinary {
        let scope = scope_label(row.terms.scope.as_str());
        let period = row.terms.period.as_str();
        let period = match period {
            _ if original(card) => period,
            "day" | "month" => period_adjective(period),
            _ => return Err("Saved media card has an invalid spending period."),
        };
        crossing_fact(
            format!("{scope} {period} limit"),
            row.terms.limit_nanos,
            row.remaining_nanos,
        )?;
    }
    params["facts"] = json!(facts);
    let scope = &mut params["scope"];
    scope["request_id"] = json!(card.request_id);
    if let Some(project_id) = &card.project_id {
        scope["project_id"] = json!(project_id);
    }
    if let Some(workspace_id) = &context.terms.workspace_id {
        scope["workspace_id"] = json!(workspace_id);
    }
    scope["media"] = media_scope(context, media);
    if card.explain_no_answer && original(card) {
        params["no_answer"] = json!("The media request stays blocked without approval.");
    }
    Ok(())
}

fn media_reason_text(context: &SavedMedia) -> (&'static str, &'static str) {
    match &context.rule {
        Some(rule) if rule.default == Some(true) => ("No allowance set.", "no_allowance"),
        Some(rule) if rule.mode == Mode::Ask => ("A media rule requires approval.", "rule_asks"),
        Some(_) => ("This would exceed a media allowance.", "exceeds_allowance"),
        None => ("This would exceed a spending limit.", "exceeds_limit"),
    }
}

fn media_approval_reason(context: &SavedMedia) -> &'static str {
    match (context.rule_id.as_deref(), context.rule.as_ref()) {
        (None, Some(rule)) if rule.default == Some(true) => "default_ask",
        (Some(_), Some(rule)) if rule.mode == Mode::Ask => "rule_ask",
        _ if !context.crossed_media.is_empty() => "allowance",
        _ => "limit",
    }
}

fn media_scope(context: &SavedMedia, media: &MediaDetails) -> Value {
    let allowances: Vec<_> = context
        .crossed_media
        .iter()
        .map(|row| {
            let mut allowance = json!({
                "rule_id": row.rule_id,
                "scope": row.scope,
                "covers": row.covers,
                "period": row.period,
                "limit_nanos": row.limit_nanos,
                "remaining_nanos": row.remaining_nanos,
            });
            if let Some(id) = &row.id {
                allowance["id"] = json!(id);
            }
            allowance
        })
        .collect();
    let limits: Vec<_> = context
        .crossed_ordinary
        .iter()
        .map(|row| {
            let mut limit = json!({
                "scope": row.terms.scope, "period": row.terms.period, "limit_nanos": row.terms.limit_nanos,
                "spent_nanos": row.spent_nanos, "remaining_nanos": row.remaining_nanos,
                "resets_at_ms": row.terms.resets_at_ms,
            });
            if let Some(id) = &row.terms.id {
                limit["id"] = json!(id);
            }
            limit
        })
        .collect();
    let mut scope = json!({
        "kind": media.kind,
        "use": media.usage,
        "provider": media.provider,
        "model": media.model,
        "output": media.output,
        "reason": media_approval_reason(context),
        "est_cost_nanos": context.terms.est_cost_nanos,
        "currency": "USD",
        "allowances": allowances,
        "limits": limits,
    });
    if let Some(maximum) = context.terms.max_cost_nanos {
        scope["max_cost_nanos"] = json!(maximum);
    }
    if let Some((id, rule)) = context.rule_id.as_ref().zip(context.rule.as_ref()) {
        scope["rule_id"] = json!(id);
        scope["rule"] = json!(rule);
    }
    scope
}

#[derive(Deserialize)]
struct Envelope<T> {
    result: T,
}

#[derive(Deserialize)]
struct Filed {
    elicitation_id: String,
}

#[derive(Deserialize)]
struct Records {
    records: Vec<ConsentRecord>,
    continuation: Option<i64>,
}

#[derive(Deserialize)]
struct ConsentRecord {
    elicitation_id: String,
    state: String,
    kind: Option<String>,
    requester_ref: Option<String>,
    answered_choice_id: Option<String>,
    presence: Option<String>,
    expires_at_ms: Option<u64>,
}

impl ConsentRecord {
    fn is_for(&self, card: &BudgetCard) -> bool {
        self.requester_ref.as_deref() == Some(&card.card_id)
            && self.kind.as_deref() == Some("consent")
            && !self.elicitation_id.is_empty()
            && card
                .elicitation_id
                .as_ref()
                .is_none_or(|id| id == &self.elicitation_id)
    }

    fn outcome(&self, card: &BudgetCard) -> Option<&'static str> {
        if !self.is_for(card) {
            return None;
        }
        let grant = match run_question(card) {
            Some(question) if text::valid_run(card, question) => {
                if question.reusable {
                    ALLOW_RUN
                } else {
                    ALLOW
                }
            }
            Some(_) => return None,
            None => ALLOW,
        };
        match self.state.as_str() {
            "answered"
                if self.answered_choice_id.as_deref() == Some(grant)
                    && (!card.require_presence || self.presence.as_deref() == Some("verified")) =>
            {
                Some("approved")
            }
            "answered" => Some("denied"),
            "withdrawn" => Some("abandoned"),
            "dismissed" => Some("dismissed"),
            "expired" => Some("timed_out"),
            _ => None,
        }
    }
}

enum Unavailable {
    InvalidCard,
    RejectedWords,
    MissingCard,
    Peer,
}

trait ConsentPeer {
    fn call(
        &self,
        method: &str,
        params: Value,
    ) -> impl Future<Output = Result<Vec<u8>, Unavailable>> + Send;
}

struct Route<'a> {
    consumer: &'a SubcConsumer,
    handle: &'a RouteHandle,
}

impl ConsentPeer for Route<'_> {
    async fn call(&self, method: &str, params: Value) -> Result<Vec<u8>, Unavailable> {
        let body = serde_json::to_vec(&json!({"method": method, "params": params}))
            .map_err(|_| Unavailable::Peer)?;
        match tokio::time::timeout(
            PEER_TIMEOUT,
            self.consumer
                .request(self.handle, body, peer_exchange::options(PEER_TIMEOUT)),
        )
        .await
        {
            Ok(Ok(reply)) => Ok(reply),
            Ok(Err(CallError::Module(error)))
                if method == "consent.request"
                    && error.code == "elicitation_invalid_request"
                    && params.get("words").is_some() =>
            {
                Err(Unavailable::RejectedWords)
            }
            Ok(Err(CallError::Module(error)))
                if is_missing_card(&error.code)
                    && (params.get("dedup_key").is_none()
                        || error.code == "elicitation_not_found") =>
            {
                Err(Unavailable::MissingCard)
            }
            _ => Err(Unavailable::Peer),
        }
    }
}

/// Cingulate refuses an id it doesn't hold for this requester with the same code
/// it uses for another requester's card, so it can't tell the two apart for us.
/// The Tracker only asks about ids Cingulate returned on its own route, so
/// either code means the card is gone.
fn is_missing_card(code: &str) -> bool {
    matches!(code, "elicitation_not_found" | "elicitation_not_owner")
}

/// What Approvals offers, or `None` while it isn't running. This is asked every
/// two seconds, so it asks for that one module: the list of all modules is
/// hundreds of kilobytes, and the daemon builds it anew for each request.
async fn read_capabilities(consumer: &SubcConsumer) -> Result<Option<Capabilities>, Unavailable> {
    let catalog = tokio::time::timeout(PEER_TIMEOUT, consumer.catalog_snapshot(Some(PEER)))
        .await
        .map_err(|_| Unavailable::Peer)?
        .map_err(|_| Unavailable::Peer)?;
    Ok(Capabilities::from_catalog(&catalog.modules))
}

async fn open_card_route(consumer: &SubcConsumer) -> Result<RouteHandle, Unavailable> {
    tokio::time::timeout(
        PEER_TIMEOUT,
        peer_exchange::open_route(
            consumer,
            RouteTarget::ManagementSurface {
                module_id: PEER.into(),
            },
            "budget-cards",
            peer_exchange::options(PEER_TIMEOUT),
        ),
    )
    .await
    .map_err(|_| Unavailable::Peer)?
    .map_err(|_| Unavailable::Peer)
}

async fn call<T: serde::de::DeserializeOwned>(
    peer: &impl ConsentPeer,
    method: &str,
    params: Value,
) -> Result<T, Unavailable> {
    let reply = peer.call(method, params).await?;
    serde_json::from_slice::<Envelope<T>>(&reply)
        .map(|envelope| envelope.result)
        .map_err(|_| Unavailable::Peer)
}

async fn recovered(
    peer: &impl ConsentPeer,
    card: &BudgetCard,
) -> Result<Option<PeerUpdate>, Unavailable> {
    tokio::time::timeout(PEER_TIMEOUT, async {
        let mut since = 0;
        loop {
            let page: Records = call(peer, "consent.answers", json!({"since": since})).await?;
            if let Some(answer) = page
                .records
                .into_iter()
                .find_map(|record| PeerUpdate::answer(card, record))
            {
                return Ok(Some(answer));
            }
            match page.continuation {
                None => return Ok(None),
                Some(next) if next > since => since = next,
                Some(_) => return Err(Unavailable::Peer),
            }
        }
    })
    .await
    .map_err(|_| Unavailable::Peer)?
}

impl SharedState {
    // The local Approvals service cannot tell which computer issued a saved
    // ID. Wait for this computer's identity before contacting it about a run.
    fn can_contact_approval(&self, card: &BudgetCard) -> bool {
        if !card.names_run() {
            return true;
        }
        let published = self
            .0
            .budget
            .published
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        card.named_run()
            .is_some_and(|(_, saved)| published.fleet.own().is_some_and(|id| id.as_str() == saved))
    }

    fn card_enabled(&self, card: &BudgetCard) -> bool {
        super::media::is_alfonso_card(card)
            || self
                .0
                .desired
                .read()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .config
                .spend_limits
                .at_limit
                == AtLimit::Card
    }

    /// Discover the serving requester capability and recover or poll durable cards.
    /// The serving loop owns and cancels this future when the module stops.
    pub async fn run_budget_cards(&self) {
        let mut consumer = None;
        loop {
            // Even with no rules and ordinary limits set to refuse, Fonso media needs cards.
            if self.card_tick(&mut consumer).await.is_err() {
                consumer = None;
                self.publish_card_capabilities(None);
            }
            tokio::time::sleep(POLL_INTERVAL).await;
        }
    }

    pub(super) fn publish_card_capabilities(&self, capabilities: Option<Capabilities>) {
        let mut published = self
            .0
            .budget
            .published
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if published.ledger.is_closed() {
            return;
        }
        published.card_capabilities = capabilities;
        if capabilities.is_some() {
            published.card_unavailable = false;
        }
    }

    async fn card_tick(&self, consumer: &mut Option<SubcConsumer>) -> Result<(), Unavailable> {
        // The HELLO_ACK hook checks for a copied ledger before enabling peer access.
        if !self.quota_bus().hello_acked() {
            return Ok(());
        }
        if consumer.is_none() {
            let access: PeerAccess = self.peer_access().ok_or(Unavailable::Peer)?;
            *consumer = Some(
                access
                    .connect(PEER_TIMEOUT)
                    .await
                    .map_err(|_| Unavailable::Peer)?,
            );
        }
        let subc = consumer.as_ref().expect("consumer was just connected");
        let capabilities = read_capabilities(subc).await?;
        self.publish_card_capabilities(capabilities);
        if capabilities.is_none() {
            return Ok(());
        }
        let cards = self.pending_card_work(now_ms);
        let abandoned = self.cards_to_take_back(now_ms());
        if !cards.is_empty() || !abandoned.is_empty() {
            let handle = open_card_route(subc).await?;
            // A route handle cannot resend after Cingulate is replaced. Recheck
            // the catalog after opening so the capability observation covers the bind.
            let capabilities = read_capabilities(subc).await?;
            self.publish_card_capabilities(capabilities);
            let Some(capabilities) = capabilities else {
                return Ok(());
            };
            let route = Route {
                consumer: subc,
                handle: &handle,
            };
            self.take_back_cards(&route, abandoned, now_ms()).await;
            self.poll_budget_cards(&route, capabilities, cards, now_ms)
                .await;
        }
        Ok(())
    }

    fn pending_card_work(&self, clock: impl FnOnce() -> i64) -> Vec<BudgetCard> {
        let desired = self
            .0
            .desired
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let mut published = self
            .0
            .budget
            .published
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if published.ledger.is_closed() {
            return Vec::new();
        }
        let now = clock();
        published.retire_obsolete_run_cards(&desired.config.spend_limits, now);
        published.ledger.expire_run_questions(now);
        let Some(periods) = BudgetPeriods::at(now, published.zone.zone()) else {
            return Vec::new();
        };
        published.ledger.abandon_ended_cards(periods, now);
        published.ledger.durable_pending_cards().cloned().collect()
    }

    /// A card is put aside here when its limit was raised, its day ended or its run
    /// was stopped. Approvals doesn't know that and would show it for up to a day.
    fn cards_to_take_back(&self, now: i64) -> Vec<BudgetCard> {
        self.with_open_budget_ledger(|ledger| {
            ledger
                .unanswered_abandoned_cards()
                .filter(|card| card.elicitation_id.is_some())
                .filter(|card| now.saturating_sub(card.created_at_ms) < CARD_LIFETIME_MS)
                .cloned()
                .collect()
        })
        .unwrap_or_default()
    }

    /// Withdraw each card, or try again at the next check. An answer that came first
    /// changes nothing: nobody waits for it any more.
    async fn take_back_cards(&self, peer: &impl ConsentPeer, cards: Vec<BudgetCard>, now: i64) {
        for card in cards {
            let gate = self.0.budget.card_gates.for_card(&card.card_id);
            let _guard = gate.lock().await;
            if !self.can_contact_approval(&card) {
                continue;
            }
            let id = card
                .elicitation_id
                .as_deref()
                .expect("only filed cards are taken back");
            if withdrawal::withdraw_peer_card(peer, &card, id)
                .await
                .is_err()
            {
                continue;
            }
            let mut done = card.clone();
            settle(&mut done, "abandoned", now);
            self.with_open_budget_ledger(|ledger| {
                if ledger.cards().get(&card.card_id) == Some(&card) {
                    ledger.stage_card(done, now);
                }
            });
        }
    }

    async fn poll_budget_cards(
        &self,
        peer: &impl ConsentPeer,
        capabilities: Capabilities,
        cards: Vec<BudgetCard>,
        clock: impl Fn() -> i64,
    ) {
        let round_now = clock();
        for card in cards {
            let gate = self.0.budget.card_gates.for_card(&card.card_id);
            let _guard = gate.lock().await;
            if !self.can_contact_approval(&card)
                || !self.card_enabled(&card)
                || !self.is_current_card(&card, &clock)
            {
                continue;
            }
            let update = if let Some(id) = &card.elicitation_id {
                match call::<ConsentRecord>(peer, "consent.get", json!({"elicitation_id": id}))
                    .await
                {
                    Ok(record) => PeerUpdate::poll(&card, record),
                    Err(Unavailable::MissingCard) => PeerUpdate::outcome("timed_out"),
                    _ => PeerUpdate::default(),
                }
            } else if capabilities.can_file(&card) {
                match self
                    .file_or_recover_card(peer, &card, capabilities, &clock)
                    .await
                {
                    Ok(update) => update,
                    Err(Unavailable::RejectedWords) => PeerUpdate::english(),
                    Err(_) => PeerUpdate::unknown(),
                }
            } else {
                PeerUpdate::default()
            };
            self.apply_peer_update(&card, update, round_now, &clock, true);
        }
    }

    async fn file_or_recover_card(
        &self,
        peer: &impl ConsentPeer,
        card: &BudgetCard,
        capabilities: Capabilities,
        clock: &impl Fn() -> i64,
    ) -> Result<PeerUpdate, Unavailable> {
        // Even a durable "unsent" row may have reached Cingulate before a crash.
        if uses_words(card) {
            let fresh = self
                .with_open_budget_ledger(|ledger| ledger.never_attempted_card(&card.card_id))
                .ok_or(Unavailable::Peer)?;
            if !fresh {
                if let Some(record) = by_key(peer, card).await? {
                    return PeerUpdate::recovered(card, record).ok_or(Unavailable::Peer);
                }
            }
            if !capabilities.words {
                // A restart is not proof of rejection. Only an untouched draft
                // can switch to English without a definite refusal.
                return Ok(if fresh {
                    PeerUpdate::english()
                } else {
                    PeerUpdate::default()
                });
            }
        } else if let Some(answer) = recovered(peer, card).await? {
            return Ok(answer);
        }
        if !self.card_enabled(card) {
            return Ok(PeerUpdate::default());
        }
        let Some(filed) = self.send_card(peer, card, clock).await? else {
            return Ok(PeerUpdate::default());
        };
        // Cingulate deduplicates pending cards only. A settlement between the lookup
        // and refile can leave a second visible card. Prefer the earlier answer before
        // tracking the new id so that the extra card cannot change the first decision.
        if let Some(mut answer) = recovered(peer, card).await? {
            if !card.names_run() {
                answer.note_filed(filed.elicitation_id);
            }
            return Ok(answer);
        }
        Ok(PeerUpdate::filed(filed.elicitation_id))
    }

    async fn send_card(
        &self,
        peer: &impl ConsentPeer,
        card: &BudgetCard,
        clock: &impl Fn() -> i64,
    ) -> Result<Option<Filed>, Unavailable> {
        let params = filing(card).map_err(|error| {
            tracing::error!(card_id = %card.card_id, error, "Could not file saved budget card");
            Unavailable::InvalidCard
        })?;
        let current = self.with_open_budget_ledger(|ledger| {
            if card.names_run() {
                ledger.expire_run_request(&card.request_id, clock());
            }
            if !ledger
                .pending_peer_card(&card.request_id)
                .is_some_and(|current| same_pending_question(current, card))
            {
                return false;
            }
            ledger.note_card_send_attempt(&card.card_id);
            true
        });
        if current == Some(true) {
            call(peer, "consent.request", params).await.map(Some)
        } else {
            Ok(None)
        }
    }
}

fn settle(card: &mut BudgetCard, outcome: &str, now: i64) {
    card.state = outcome.into();
    card.answered_at_ms = Some(now);
    card.sent_state = "sent".into();
}

#[cfg(feature = "test-support")]
mod test_peer;

/// Retry a lost reply only if Approvals confirms it has no record for this
/// card's deduplication key. An unreadable answer proves nothing.
async fn by_key(
    peer: &impl ConsentPeer,
    card: &BudgetCard,
) -> Result<Option<ConsentRecord>, Unavailable> {
    match call::<ConsentRecord>(peer, "consent.get", json!({"dedup_key":card.card_id})).await {
        Ok(record) if record.is_for(card) => Ok(Some(record)),
        Err(Unavailable::MissingCard) => Ok(None),
        _ => Err(Unavailable::Peer),
    }
}
#[cfg(test)]
pub(super) mod tests;
