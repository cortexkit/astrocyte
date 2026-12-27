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
        self.withdraw_card_using_clock(request_id, spender, &peer, now_ms)
            .await
    }

    #[cfg(test)]
    pub(super) async fn withdraw_card_using(
        &self,
        request_id: &str,
        spender: &str,
        peer: &impl ConsentPeer,
        now: i64,
    ) -> Result<bool, String> {
        self.withdraw_card_using_clock(request_id, spender, peer, || now)
            .await
    }

    async fn withdraw_card_using_clock(
        &self,
        request_id: &str,
        spender: &str,
        peer: &impl ConsentPeer,
        clock: impl Fn() -> i64,
    ) -> Result<bool, String> {
        self.withdraw_card(request_id, spender, peer, clock)
            .await
            .map_err(|_| "Spending approval could not be withdrawn.".into())
    }

    async fn withdraw_card(
        &self,
        request_id: &str,
        spender: &str,
        peer: &impl ConsentPeer,
        clock: impl Fn() -> i64,
    ) -> Result<bool, Unavailable> {
        let ordinary_now = clock();
        let owned_pending = |card: &&BudgetCard| {
            card.state == "pending"
                && card
                    .filing_request
                    .as_ref()
                    .is_some_and(|request| request.spender_module == spender)
        };
        let Some(Some(card_id)) = self.with_open_budget_ledger(|ledger| {
            ledger.expire_run_request(request_id, clock());
            ledger
                .pending_peer_card(request_id)
                .filter(owned_pending)
                .map(|card| card.card_id.clone())
        }) else {
            return Ok(false);
        };
        let gate = self.0.budget.card_gates.for_card(&card_id);
        let _guard = gate.lock().await;
        let Some(Some((card, never_sent))) = self.with_open_budget_ledger(|ledger| {
            ledger.expire_run_request(request_id, clock());
            ledger
                .pending_peer_card(request_id)
                .filter(owned_pending)
                .filter(|card| card.card_id == card_id)
                .map(|card| (card.clone(), ledger.never_attempted_card(&card_id)))
        }) else {
            return Ok(false);
        };

        if !self.can_contact_approval(&card) {
            return Ok(false);
        }
        let (update, withdrawn) = if let Some(id) = &card.elicitation_id {
            withdraw_peer_card(peer, &card, id).await?
        } else if never_sent {
            // The poller shares the gate and has not sent this draft. There is no peer card to cancel.
            (PeerUpdate::outcome("abandoned"), true)
        } else if uses_words(&card) {
            match by_key(peer, &card).await? {
                None => (PeerUpdate::outcome("abandoned"), true),
                Some(record) if record.state == "pending" => {
                    let id = record.elicitation_id;
                    let (mut update, withdrawn) = withdraw_peer_card(peer, &card, &id).await?;
                    update.note_filed(id);
                    (update, withdrawn)
                }
                Some(record) => (
                    PeerUpdate::recovered(&card, record).ok_or(Unavailable::Peer)?,
                    false,
                ),
            }
        } else if let Some(answer) = recovered(peer, &card).await? {
            (answer, false)
        } else {
            // A crash or lost reply can leave a pending peer record without a saved id.
            // Resending the identical draft returns that id through Cingulate's deduplication.
            let Some(filed) = self.send_card(peer, &card, &clock).await? else {
                return Ok(false);
            };
            let id = filed.elicitation_id;
            let prior = recovered(peer, &card).await?;
            let result = withdraw_peer_card(peer, &card, &id).await;
            match prior {
                Some(answer) if card.names_run() => (answer, false),
                prior => {
                    let (update, withdrawn) = result?;
                    let withdrawn = withdrawn && prior.is_none();
                    let mut update = prior.unwrap_or(update);
                    update.note_filed(id);
                    (update, withdrawn)
                }
            }
        };
        self.apply_peer_update(&card, update, ordinary_now, &clock, false);
        Ok(withdrawn)
    }
}

pub(super) async fn withdraw_peer_card(
    peer: &impl ConsentPeer,
    card: &BudgetCard,
    id: &str,
) -> Result<(PeerUpdate, bool), Unavailable> {
    match call::<ConsentRecord>(peer, "consent.withdraw", json!({"elicitation_id": id})).await {
        Ok(record) if record.elicitation_id == id => {
            let withdrawn = record.state == "withdrawn";
            PeerUpdate::answer(card, record)
                .map(|update| (update, withdrawn))
                .ok_or(Unavailable::Peer)
        }
        Err(Unavailable::MissingCard) => Ok((PeerUpdate::outcome("timed_out"), false)),
        Err(error) => Err(error),
        Ok(_) => Err(Unavailable::Peer),
    }
}
