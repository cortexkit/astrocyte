use super::*;

struct WithdrawRoute<'a> {
    state: &'a SharedState,
    route: tokio::sync::OnceCell<(SubcConsumer, RouteHandle)>,
}

impl ConsentPeer for WithdrawRoute<'_> {
    async fn call(&self, method: &str, params: Value) -> Result<Vec<u8>, Unavailable> {
        let (consumer, handle) = self
            .route
            .get_or_try_init(|| async {
                let access = self.state.peer_access().ok_or(Unavailable::Peer)?;
                let consumer = access
                    .connect(PEER_TIMEOUT)
                    .await
                    .map_err(|_| Unavailable::Peer)?;
                let handle = open_card_route(&consumer).await?;
                Ok((consumer, handle))
            })
            .await?;
        Route { consumer, handle }.call(method, params).await
    }
}

impl SharedState {
    pub(crate) async fn budget_withdraw(
        &self,
        request_id: &str,
        spender: &str,
    ) -> Result<bool, String> {
        let peer = WithdrawRoute {
            state: self,
            route: tokio::sync::OnceCell::new(),
        };
        self.withdraw_card_using(request_id, spender, &peer, now_ms())
            .await
    }

    pub(super) async fn withdraw_card_using(
        &self,
        request_id: &str,
        spender: &str,
        peer: &impl ConsentPeer,
        now: i64,
    ) -> Result<bool, String> {
        self.withdraw_card(request_id, spender, peer, now)
            .await
            .map_err(|_| "Spending approval could not be withdrawn.".into())
    }

    async fn withdraw_card(
        &self,
        request_id: &str,
        spender: &str,
        peer: &impl ConsentPeer,
        now: i64,
    ) -> Result<bool, Unavailable> {
        let owned_pending = |card: &&BudgetCard| {
            card.state == "pending"
                && card
                    .filing_request
                    .as_ref()
                    .is_some_and(|request| request.spender_module == spender)
        };
        let Some(card_id) = self.with_budget_ledger(|ledger, _, _| {
            ledger
                .active_card(request_id)
                .filter(owned_pending)
                .map(|card| card.card_id.clone())
        }) else {
            return Ok(false);
        };
        let gate = self.0.budget.card_gates.for_card(&card_id);
        let _guard = gate.lock().await;
        let Some((card, never_sent)) = self.with_budget_ledger(|ledger, _, _| {
            ledger
                .active_card(request_id)
                .filter(owned_pending)
                .filter(|card| card.card_id == card_id)
                .map(|card| (card.clone(), ledger.never_attempted_card(&card_id)))
        }) else {
            return Ok(false);
        };

        let mut updated = card.clone();
        let (outcome, withdrawn) = if let Some(id) = &card.elicitation_id {
            withdraw_peer_card(peer, &card, id).await?
        } else if never_sent {
            // The poller shares the gate and has not sent this draft. There is no peer card to cancel.
            ("abandoned", true)
        } else if uses_words(&card) {
            match by_key(peer, &card).await? {
                None => ("abandoned", true),
                Some(record) => {
                    let result = if let Some(outcome) = record.outcome(&card) {
                        (outcome, false)
                    } else if record.state == "pending" {
                        withdraw_peer_card(peer, &card, &record.elicitation_id).await?
                    } else {
                        return Err(Unavailable::Peer);
                    };
                    updated.elicitation_id = Some(record.elicitation_id);
                    result
                }
            }
        } else if let Some(outcome) = recovered(peer, &card).await? {
            (outcome, false)
        } else {
            // A crash or lost reply can leave a pending peer record without a saved id.
            // Resending the identical draft returns that id through Cingulate's deduplication.
            let filed = self.send_card(peer, &card).await?;
            let id = filed.elicitation_id;
            let prior = recovered(peer, &card).await?;
            let result = withdraw_peer_card(peer, &card, &id).await?;
            updated.elicitation_id = Some(id);
            prior.map_or(result, |outcome| (outcome, false))
        };
        settle(&mut updated, outcome, now);
        self.with_budget_ledger(|ledger, _, _| {
            // A budget settings change or a hold release can abandon the card during the call.
            if ledger.active_card(request_id) == Some(&card) {
                ledger.stage_card(updated, now);
            }
        });
        Ok(withdrawn)
    }
}

pub(super) async fn withdraw_peer_card(
    peer: &impl ConsentPeer,
    card: &BudgetCard,
    id: &str,
) -> Result<(&'static str, bool), Unavailable> {
    match call::<ConsentRecord>(peer, "consent.withdraw", json!({"elicitation_id": id})).await {
        Ok(record) if record.elicitation_id == id => record
            .outcome(card)
            .map(|outcome| (outcome, record.state == "withdrawn"))
            .ok_or(Unavailable::Peer),
        Err(Unavailable::MissingCard) => Ok(("timed_out", false)),
        Err(error) => Err(error),
        Ok(_) => Err(Unavailable::Peer),
    }
}
