use super::*;
use crate::config::MediaRuleMode;
use astrocyte_core::budget_holds::store::LimitKey;
use cortexkit_role_budget::{MediaRule as WireRule, UNAVAILABLE};
use serde_json::json;

impl Published {
    pub(super) fn media_verdict(
        &mut self,
        settings: &SpendLimits,
        mut request: VerdictRequest,
        terms: RequestTerms,
        spender: &str,
        now: i64,
    ) -> VerdictResult {
        if let Some(card) = self.ledger.active_card(&request.request_id).cloned() {
            let context = card
                .media_context
                .as_ref()
                .ok_or_else(|| malformed("media"))?;
            if card.state == "approved" {
                let owner = HoldOwner {
                    agent_id: card.agent_id.clone(),
                    project_id: card.project_id.clone(),
                    credential_id: card.credential_id.clone(),
                };
                request.credential_id.clone_from(&owner.credential_id);
                let terms = context.terms.clone();
                return self
                    .grant_increment(request, owner, None, Some(card), Some(terms), now)
                    .map_err(internal);
            }
            return card_reply(&card, context);
        }

        let owner = HoldOwner {
            agent_id: request.agent_id.clone(),
            project_id: request.project_id.clone(),
            credential_id: request.credential_id.clone(),
        };
        let sign_ins = request.credential_id.as_deref().into_iter().collect();
        let ordinary_limits = configured_limits(settings, &owner, sign_ins);
        let periods = BudgetPeriods::at(now, self.zone.zone());
        let totals = self
            .totals
            .as_deref()
            .filter(|totals| Some(totals.periods) == periods);
        let ordinary = if let Some(first) = ordinary_limits
            .first()
            .filter(|_| request.est_cost_nanos != 0)
        {
            if settings.when_unreachable == WhenUnreachable::Stop && !self.fleet.synced(now) {
                let spent = periods.map_or(0, |periods| {
                    self.counted_for_unsynced_refusal(first, periods, now)
                });
                return Ok(refuse_totals_unsynced(first.wire(periods, spent)));
            }
            let Some(totals) = totals else {
                return Ok(Verdict::Refuse {
                    limit: first.wire(periods, 0),
                });
            };
            let projected = self.crossings(
                totals,
                &ordinary_limits,
                None,
                &BTreeSet::new(),
                &request,
                now,
            );
            match projected {
                Ok(limits) if settings.at_limit == AtLimit::Card => limits,
                Ok(limits) => {
                    if let Some(limit) = limits.into_iter().next() {
                        return Ok(self.record_media_ordinary(
                            Verdict::Refuse { limit },
                            totals.periods,
                            &request,
                            spender,
                            &owner,
                            now,
                        ));
                    }
                    Vec::new()
                }
                Err(limit) => {
                    return Ok(self.record_media_ordinary(
                        Verdict::Refuse { limit },
                        totals.periods,
                        &request,
                        spender,
                        &owner,
                        now,
                    ))
                }
            }
        } else {
            Vec::new()
        };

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
            .reservation_for(i128::from(
                self.allowance_estimate(
                    request.credential_id.as_deref(),
                    request.est_cost_nanos,
                    now,
                )
                .0,
            ))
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

    fn record_media_ordinary(
        &mut self,
        verdict: Verdict,
        periods: BudgetPeriods,
        request: &VerdictRequest,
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
