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
        terms: RequestTerms,
        spender: &str,
        now: i64,
    ) -> VerdictResult {
        let mut outgrown = None;
        if let Some(card) = self.ledger.active_card(&request.request_id).cloned() {
            let context = card
                .media_context
                .as_ref()
                .ok_or_else(|| malformed("media"))?;
            if card.state != "approved" {
                return card_reply(&card, context);
            }
            let owner = HoldOwner {
                agent_id: card.agent_id.clone(),
                project_id: card.project_id.clone(),
                credential_id: card.credential_id.clone(),
            };
            request.credential_id.clone_from(&owner.credential_id);
            // Other spending can have used the room since the card was shown. The
            // retry repeats the reviewed costs, so its estimate is the reviewed one.
            // A refusal leaves the card approved for a later retry.
            match self.ordinary_crossings(settings, &request, &owner, spender, now) {
                ControlFlow::Break(refusal) => return Ok(refusal),
                ControlFlow::Continue(crossed) if names_limits(context, &crossed) => {
                    let terms = context.terms.clone();
                    return self
                        .grant_increment(request, owner, None, Some(card), Some(terms), now)
                        .map_err(internal);
                }
                // The card said nothing about this limit and may not have asked for
                // the device check that passing one needs. A new card does both.
                ControlFlow::Continue(_) => outgrown = Some(card),
            }
        }

        let owner = HoldOwner {
            agent_id: request.agent_id.clone(),
            project_id: request.project_id.clone(),
            credential_id: request.credential_id.clone(),
        };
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
            let periods = totals
                .ok_or_else(|| internal("Media spending totals are not current.".into()))?
                .periods;
            let row = self.media_row(rule, periods, now).map_err(internal)?;
            if row.crosses(reservation) {
                crossed_media.push(row);
            }
        }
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
        let context = CardContext {
            terms,
            rule_id: media_approval
                .as_ref()
                .and_then(|(id, _)| id.map(str::to_owned)),
            rule: media_approval.map(|(_, rule)| json!(rule)),
            crossed_media: crossed_media
                .iter()
                .map(|row| {
                    let mut value = json!(row);
                    // Status rows carry the one-off start; card scopes leave it out.
                    if let Some(object) = value.as_object_mut() {
                        object.remove("since_ms");
                    }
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
        cards::record_filing_request(&mut card, &request, spender);
        cards::finish_media_draft(&mut card, context);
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
    /// sign-in are left to check. Crossing one is a refusal even where limits ask:
    /// the order has its approval, and the provider can't keep the sign-in reserved
    /// until a person answers. The provider then gives the hold back.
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
        request.estimate = hold.original_estimate(&request.request_id);
        request.credential_id = Some(credential_id.clone());
        let mut limits =
            configured_limits(settings, &owner, BTreeSet::from([credential_id.as_str()]));
        limits.retain(|limit| matches!(limit.scope, Scope::SignIn(_)));
        let crossed = match self.crossings_of(&limits, settings, &request, &owner, spender, now) {
            ControlFlow::Break(refusal) => return Ok(refusal),
            ControlFlow::Continue(crossed) => crossed,
        };
        if let Some(limit) = crossed.into_iter().next() {
            let periods = self
                .current_totals(now)
                .ok_or("the limits were checked without current totals")?
                .periods;
            let refusal = Verdict::Refuse { limit };
            return Ok(self.record_media_ordinary(refusal, periods, &request, spender, &owner, now));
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
            return ControlFlow::Break(Verdict::Refuse {
                limit: first.wire(periods, 0),
            });
        };
        let current = totals.periods;
        let limit = match self.crossings(totals, limits, None, &BTreeSet::new(), request, now) {
            Ok(crossed) if settings.at_limit == AtLimit::Card => {
                return ControlFlow::Continue(crossed);
            }
            Ok(crossed) => match crossed.into_iter().next() {
                Some(limit) => limit,
                None => return ControlFlow::Continue(Vec::new()),
            },
            Err(limit) => limit,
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

/// Whether the card named each of these limits to the person, with the same amount
/// and for the same day or month.
fn names_limits(context: &CardContext, crossed: &[SpendLimit]) -> bool {
    crossed.iter().all(|limit| {
        let limit = json!(limit);
        context.crossed_ordinary.iter().any(|named| {
            ["scope", "id", "period", "limit_nanos", "resets_at_ms"]
                .into_iter()
                .all(|member| named.get(member) == limit.get(member))
        })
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
    let limit: SpendLimit = serde_json::from_value(limit.clone()).map_err(invalid)?;
    Ok(if pending {
        Verdict::Pending { limit, card_id }
    } else {
        Verdict::Refuse { limit }
    })
}
