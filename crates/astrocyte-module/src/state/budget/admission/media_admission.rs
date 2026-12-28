use std::ops::ControlFlow;

use super::*;
use crate::config::MediaRuleMode;
use astrocyte_core::budget_holds::store::LimitKey;
use cortexkit_role_budget::{MediaRule as WireRule, UNAVAILABLE};
use serde_json::json;

impl Published {
    pub(super) fn media_verdict(
        &mut self,
        settings: &SpendLimits,
        mut request: Ask,
        mut terms: RequestTerms,
        spender: &str,
        now: i64,
    ) -> VerdictResult {
        let approved = self.ledger.active_card(&request.request_id).cloned();
        let mut named = None;
        if let Some(card) = &approved {
            let context = card
                .media_context
                .as_ref()
                .ok_or_else(|| malformed("media"))?;
            if card.state != "approved" {
                return card_reply(card, context);
            }
            request.agent_id.clone_from(&card.agent_id);
            request.project_id.clone_from(&card.project_id);
            named = named_beside_card(&request, card);
            request.credential_id.clone_from(&card.credential_id);
        }
        let owner = HoldOwner {
            agent_id: request.agent_id.clone(),
            project_id: request.project_id.clone(),
            credential_id: request.credential_id.clone(),
        };
        // An approved request is checked like a new one, because other spending can
        // have used the room since its card was shown. The retry repeats the reviewed
        // costs, so its estimate is the reviewed one. A refusal leaves the card
        // approved for a later retry.
        let ordinary = match self.ordinary_crossings(settings, &request, &owner, spender, now) {
            ControlFlow::Continue(crossed) => crossed,
            ControlFlow::Break(refusal) => return Ok(refusal),
        };
        let periods = BudgetPeriods::at(now, self.zone.zone());
        let totals = self.current_totals(now);

        let kind = terms
            .alfonso_kind()
            .ok_or_else(|| internal("Missing Fonso media details for a media verdict.".into()))?;
        let matching =
            media::matching(&settings.media, &owner, terms.workspace_id.as_deref(), kind);
        let deciding = matching.first().copied();
        let reservation = self
            .matched
            .get(&request.request_id)
            .copied()
            .unwrap_or_default()
            .reservation_for(i128::from(self.billed_estimate(&request, now).0))
            .map_err(internal)?;
        let mut crossed_media = Vec::new();
        for rule in matching
            .into_iter()
            .filter(|rule| matches!(rule.mode, MediaRuleMode::Limit(_)))
        {
            let Some(totals) = totals else {
                return if request.can_wait {
                    Ok(wait_for_spending())
                } else {
                    Err(internal("Media spending totals are not current.".into()))
                };
            };
            let periods = totals.periods;
            let row = self.media_row(rule, periods, now).map_err(internal)?;
            if row.crosses(reservation) {
                crossed_media.push(row);
            }
        }
        let outgrown = match approved {
            // An approval also answers a rule that asks each time, even if the rule
            // was made after the card.
            Some(card) if names_crossed(&card, &crossed_media, &ordinary) => {
                return self
                    .grant_with_named_key(
                        settings,
                        request,
                        named,
                        owner,
                        None,
                        Some(card),
                        Some(terms),
                        spender,
                        now,
                    )
                    .map_err(internal);
            }
            // The card said nothing about one of these limits and may not have asked
            // for the device check that passing one needs. A new card does both.
            card => card,
        };
        let media_approval =
            if deciding.is_none_or(|rule| matches!(rule.mode, MediaRuleMode::Ask(_))) {
                Some((
                    deciding.map(|rule| rule.id.as_str()),
                    media::ask_rule(deciding),
                ))
            } else {
                crossed_media
                    .first()
                    .map(|row| (Some(row.rule_id), row.rule.clone()))
            };
        if media_approval.is_none() && ordinary.is_empty() {
            return self
                .grant_increment(request, owner, None, None, Some(terms), now)
                .map_err(internal);
        }

        let Some(capabilities) = self.card_capabilities else {
            self.card_unavailable = true;
            return Err((
                UNAVAILABLE.into(),
                "Media spending approval is unavailable.".into(),
            ));
        };
        let ordinary_card = ordinary
            .first()
            .filter(|_| media_approval.is_none())
            .map(|limit| {
                periods.map(|periods| (limit, periods)).ok_or_else(|| {
                    internal("Missing period bounds for a spending limit card.".into())
                })
            })
            .transpose()?;
        let mut card = if let Some((limit, periods)) = ordinary_card {
            cards::new_card(
                &request,
                &owner,
                request.request_id.clone(),
                limit_key(limit, periods),
                limit,
                capabilities,
                now,
            )
        } else {
            // Legacy key columns are constrained to ordinary limits. Media cards
            // use their saved rule and crossed limits instead of this unused key.
            let key = LimitKey {
                scope: "overall".into(),
                scope_id: "overall".into(),
                period_kind: "day".into(),
                period_start_ms: 0,
                limit_nanos: 0,
            };
            cards::draft(
                &request,
                &owner,
                request.request_id.clone(),
                (key, 0),
                capabilities,
                now,
            )
        };
        // Only the card's copy of the terms carries display facts. A replacement
        // question keeps the first facts, even if a retry supplies new ones.
        terms.output_facts = match outgrown.as_ref() {
            Some(card) => card
                .media_context
                .as_ref()
                .and_then(|context| context.terms.output_facts.clone()),
            None => request
                .media
                .as_ref()
                .and_then(|media| media.output_facts.as_deref())
                .and_then(|facts| serde_json::to_value(facts).ok())
                .map(Box::new),
        };
        let context = CardContext {
            terms,
            rule_id: media_approval
                .as_ref()
                .and_then(|(id, _)| id.map(str::to_owned)),
            rule: media_approval.map(|(_, rule)| json!(rule)),
            crossed_media: crossed_media
                .iter()
                .map(|row| {
                    // The row keeps the start of a one-off allowance, which tells it
                    // from one that was started again. The card's scope leaves it out.
                    let mut value = json!(row);
                    value["remaining_nanos"] = json!(row.remaining());
                    value
                })
                .collect(),
            crossed_ordinary: ordinary
                .iter()
                .map(|limit| {
                    let mut row = json!(limit);
                    row["remaining_nanos"] =
                        json!(limit.limit_nanos.saturating_sub(limit.spent_nanos));
                    row
                })
                .collect(),
        };
        let reply = card_reply(&card, &context)?;
        card.filing_request = Some(cards::filing_request(&request, spender));
        cards::finish_media_draft(&mut card, context, capabilities);
        if let Some(outgrown) = outgrown {
            self.ledger.abandon_card(outgrown, now);
        }
        self.ledger.stage_card(card.clone(), now);
        if let Some((limit, periods)) = ordinary_card {
            self.record_media_ordinary(
                cards::pending(&card, limit.clone()),
                periods,
                &request,
                spender,
                &owner,
                now,
            );
        }
        Ok(reply)
    }

    /// A media provider with several sign-ins asks before one of them is chosen, and
    /// repeats its question with the chosen one before it sends anything. The hold
    /// passed every other limit when it was placed, so only the limits of this
    /// sign-in are left to check. After a refusal the provider gives the hold back.
    pub(super) fn name_media_sign_in(
        &mut self,
        settings: &SpendLimits,
        mut request: Ask,
        credential_id: String,
        spender: &str,
        now: i64,
    ) -> Result<Verdict, String> {
        let hold = self
            .ledger
            .holds
            .by_request(&request.request_id)
            .ok_or("the repeated media request has no hold")?;
        let owner = hold.owner().clone();
        let terms = hold.placement_terms();
        request.estimate = terms.map_or_else(
            || hold.original_estimate(&request.request_id),
            |terms| terms.max_cost_nanos.or(terms.est_cost_nanos),
        );
        request.hold_id = None;
        request.credential_id = Some(credential_id.clone());
        if let Some(refusal) =
            self.media_key_refusal(settings, &request, &credential_id, &owner, spender, now)?
        {
            return Ok(refusal);
        }
        let (billed, grant) = self.billed_estimate(&request, now);
        self.ledger.holds.name_sign_in(
            &request.request_id,
            &credential_id,
            i64::try_from(billed).map_err(|error| error.to_string())?,
            grant,
        );
        self.ledger.stage_hold(&request.request_id, now);
        self.ledger
            .holds
            .by_request(&request.request_id)
            .map(granted)
            .ok_or_else(|| "the renamed hold is gone".into())
    }

    /// Grant a request whose card may stand for another sign-in than the one it
    /// names now. The approval passes only the limits that its card named, so those
    /// of the named sign-in are checked first. If one refuses, nothing is held and
    /// the card stays approved, so a retry can name another sign-in.
    #[allow(clippy::too_many_arguments)]
    pub(super) fn grant_with_named_key(
        &mut self,
        settings: &SpendLimits,
        mut request: Ask,
        named: Option<String>,
        owner: HoldOwner,
        hold_id: Option<String>,
        active: Option<BudgetCard>,
        terms: Option<RequestTerms>,
        spender: &str,
        now: i64,
    ) -> Result<Verdict, String> {
        if let Some(credential_id) = named {
            request.credential_id = Some(credential_id.clone());
            if let Some(refusal) =
                self.media_key_refusal(settings, &request, &credential_id, &owner, spender, now)?
            {
                return Ok(refusal);
            }
        }
        self.grant_increment(request, owner, hold_id, active, terms, now)
    }

    /// Check a media request against the limits of one sign-in only. Crossing one is
    /// a refusal even where limits ask: the order has its approval, and the provider
    /// can't keep the sign-in reserved until a person answers.
    fn media_key_refusal(
        &mut self,
        settings: &SpendLimits,
        request: &Ask,
        credential_id: &str,
        owner: &HoldOwner,
        spender: &str,
        now: i64,
    ) -> Result<Option<Verdict>, String> {
        let mut limits = configured_limits(settings, owner, BTreeSet::from([credential_id]));
        limits.retain(|limit| matches!(limit.scope, Scope::SignIn(_)));
        let crossed = match self.crossings_of(&limits, settings, request, owner, spender, now) {
            ControlFlow::Break(refusal) => return Ok(Some(refusal)),
            ControlFlow::Continue(crossed) => crossed,
        };
        let Some(limit) = crossed.into_iter().next() else {
            return Ok(None);
        };
        let periods = self
            .current_totals(now)
            .ok_or("the limits were checked without current totals")?
            .periods;
        let refusal = Verdict::Refuse { limit };
        Ok(Some(self.record_media_ordinary(
            refusal, periods, request, spender, owner, now,
        )))
    }

    /// Check a request against the ordinary spending limits. Continues with the
    /// limits it crosses when crossing one asks for approval, and with none when
    /// it fits. Breaks with the refusal to return otherwise.
    fn ordinary_crossings(
        &mut self,
        settings: &SpendLimits,
        request: &Ask,
        owner: &HoldOwner,
        spender: &str,
        now: i64,
    ) -> ControlFlow<Verdict, Vec<SpendLimit>> {
        let sign_ins = request.credential_id.as_deref().into_iter().collect();
        let limits = configured_limits(settings, owner, sign_ins);
        self.crossings_of(&limits, settings, request, owner, spender, now)
    }

    /// [`Self::ordinary_crossings`] for these limits only.
    fn crossings_of(
        &mut self,
        limits: &[ConfiguredLimit],
        settings: &SpendLimits,
        request: &Ask,
        owner: &HoldOwner,
        spender: &str,
        now: i64,
    ) -> ControlFlow<Verdict, Vec<SpendLimit>> {
        let Some(first) = limits.first().filter(|_| request.estimate != Some(0)) else {
            return ControlFlow::Continue(Vec::new());
        };
        let periods = BudgetPeriods::at(now, self.zone.zone());
        if settings.when_unreachable == WhenUnreachable::Stop && !self.fleet.synced(now) {
            let spent = periods.map_or(0, |periods| {
                self.counted_for_unsynced_refusal(first, periods, now)
            });
            return ControlFlow::Break(refuse_totals_unsynced(first.wire(periods, spent)));
        }
        let Some(totals) = self.current_totals(now) else {
            return ControlFlow::Break(request.unsettled(first.wire(periods, 0)));
        };
        let current = totals.periods;
        let limit = match self.crossings(totals, limits, None, &BTreeSet::new(), request, now) {
            Ok(crossed) if crossed.unfileable() => first.wire(Some(current), crossed.first_counted),
            Ok(crossed) if settings.at_limit == AtLimit::Card => {
                return ControlFlow::Continue(
                    crossed
                        .limits
                        .into_iter()
                        .map(|entry| entry.limit)
                        .collect(),
                );
            }
            Ok(crossed) => match crossed.limits.into_iter().next() {
                Some(entry) => entry.limit,
                None => return ControlFlow::Continue(Vec::new()),
            },
            Err(limit) => *limit,
        };
        let refusal = Verdict::Refuse { limit };
        ControlFlow::Break(
            self.record_media_ordinary(refusal, current, request, spender, owner, now),
        )
    }

    fn record_media_ordinary(
        &mut self,
        verdict: Verdict,
        periods: BudgetPeriods,
        request: &Ask,
        spender: &str,
        owner: &HoldOwner,
        now: i64,
    ) -> Verdict {
        self.ledger.stage_verdict_event(
            &verdict,
            periods,
            &request.request_id,
            spender,
            owner,
            now,
        );
        verdict
    }
}

/// The sign-in that a media request names now, if its card has another one or none.
/// A provider can choose its sign-in while the card is open, or change it because
/// the first one ran out meanwhile.
pub(super) fn named_beside_card(request: &Ask, card: &BudgetCard) -> Option<String> {
    request
        .credential_id
        .clone()
        .filter(|_| request.kind == Kind::Media && card.hold_id.is_none())
        .filter(|id| card.credential_id.as_ref() != Some(id))
}

/// Whether the card named each of these allowances and limits to the person.
fn names_crossed(
    card: &BudgetCard,
    allowances: &[media::RuleStatus<'_>],
    limits: &[SpendLimit],
) -> bool {
    card.media_context.as_ref().is_some_and(|context| {
        allowances
            .iter()
            .all(|row| cards::names_allowance(&context.crossed_media, &json!(row)))
            && limits
                .iter()
                .all(|limit| cards::names_limit(&context.crossed_ordinary, limit))
    })
}

fn card_reply(card: &BudgetCard, context: &CardContext) -> VerdictResult {
    let pending = card.state == "pending";
    let card_id = card.card_id.clone();
    let invalid =
        |error: serde_json::Error| internal(format!("Invalid saved budget card: {error}"));
    if let Some(rule) = &context.rule {
        let rule: WireRule = serde_json::from_value(rule.clone()).map_err(invalid)?;
        return Ok(if pending {
            Verdict::Ask { rule, card_id }
        } else {
            Verdict::Declined { rule, card_id }
        });
    }
    let limit = context
        .crossed_ordinary
        .first()
        .ok_or_else(|| internal("Saved budget card has no limit.".into()))?;
    let mut limit: SpendLimit = serde_json::from_value(limit.clone()).map_err(invalid)?;
    Ok(if pending {
        Verdict::Pending { limit, card_id }
    } else {
        // The saved split was for the pending request, not the current holds.
        limit.held_nanos = None;
        Verdict::Refuse { limit }
    })
}
