use super::{now_ms, Capabilities, ConsentPeer, SharedState, Unavailable};
use serde_json::{json, Value};

struct TestPeer<F>(F);

impl<F: Fn(&str, Value) -> Value + Sync> ConsentPeer for TestPeer<F> {
    async fn call(&self, method: &str, params: Value) -> Result<Vec<u8>, Unavailable> {
        Ok(serde_json::to_vec(&json!({"result": self.0(method, params)})).unwrap())
    }
}

const CAPABILITIES: Capabilities = Capabilities {
    presence: true,
    no_answer: true,
    words: false,
};

impl SharedState {
    /// Advertise a synthetic consent peer for a served test that drives its own polls.
    pub fn enable_budget_test_peer(&self) {
        self.publish_card_capabilities(Some(CAPABILITIES));
    }

    /// Poll one durable question through production filing and settlement.
    pub async fn poll_budget_test_peer(
        &self,
        card_id: &str,
        reply: impl Fn(&str, Value) -> Value + Sync,
    ) {
        self.flush_budget_mirror().unwrap();
        let card = self
            .pending_card_work(now_ms)
            .into_iter()
            .find(|card| card.card_id == card_id)
            .expect("the served request's card should be durable and pending");
        self.poll_budget_cards(&TestPeer(reply), CAPABILITIES, vec![card], now_ms)
            .await;
        self.flush_budget_mirror().unwrap();
    }
}
