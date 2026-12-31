use std::collections::BTreeMap;
use std::sync::Mutex;

use super::*;
use crate::ops::{dispatch_with_clock, OP_BUDGET_RELEASE, OP_VERDICT};
use crate::state::{leased_test_state, test_state};
use astrocyte_core::budget_holds::{store, RequestTerms};

mod approval_vectors;
mod balance;
mod card_never;
mod copy_restore;
mod key_search;
mod named_limits;
mod run_card;
mod run_estimate;
mod saved_terms;
mod switch_keys;
mod withdrawal;
mod words_delivery;

const FIRST_OF_MONTH: i64 = 1_767_225_600_000;
const FORTY_MINUTES: i64 = 40 * 60_000;
const ONE_DOLLAR: u64 = 1_000_000_000;

fn limits(state: &SharedState, day: u64, month: u64) {
    state.0.desired.write().unwrap().config.spend_limits = serde_json::from_value(json!({
        "overall": {"day_usd": day, "month_usd": month}, "at_limit": "card"
    }))
    .unwrap();
}

fn prepare(state: &SharedState, day: u64, month: u64) {
    limits(state, day, month);
    state.reconcile_budget_at(
        FIRST_OF_MONTH,
        super::super::BudgetTimezone::Local("UTC".parse().unwrap()),
    );
    state.publish_card_capabilities(Some(full_capabilities()));
}

fn request(id: &str, dollars: u64, hold: Option<&str>) -> Value {
    let mut request = json!({"request_id": id, "est_cost_nanos": dollars * ONE_DOLLAR,
        "kind": "model", "agent_id": "sage", "credential_id": "original"});
    if let Some(hold) = hold {
        request["hold_id"] = json!(hold);
    }
    request
}

fn verdict(state: &SharedState, request: Value, now: i64) -> Value {
    dispatch_with_clock(state, OP_VERDICT, request, || now).unwrap()
}

fn pending_id(reply: &Value) -> &str {
    assert_eq!(reply["decision"], "pending", "{reply}");
    reply["card_id"].as_str().unwrap()
}

async fn tick(state: &SharedState, peer: &Fake, now: i64) {
    tick_with_capabilities(state, peer, full_capabilities(), now).await;
}

async fn tick_with_capabilities(
    state: &SharedState,
    peer: &Fake,
    capabilities: Capabilities,
    now: i64,
) {
    let cards = state.pending_card_work(|| now);
    let abandoned = state.cards_to_take_back(now);
    state.take_back_cards(peer, abandoned, now).await;
    state
        .poll_budget_cards(peer, capabilities, cards, || now)
        .await;
}

async fn flush_and_file(state: &SharedState, peer: &Fake, now: i64) {
    assert!(state.flush_budget_mirror().unwrap());
    tick(state, peer, now).await;
    assert!(state.flush_budget_mirror().unwrap());
}

pub(in crate::state::budget) async fn approve_once(state: &SharedState, id: &str, now: i64) {
    answer_once(state, id, now, ALLOW, true).await;
}

pub(in crate::state::budget) async fn approve_once_without_presence(
    state: &SharedState,
    id: &str,
    now: i64,
) {
    answer_once(state, id, now, ALLOW, false).await;
}

pub(in crate::state::budget) async fn deny_once(state: &SharedState, id: &str, now: i64) {
    answer_once(state, id, now, DENY, true).await;
}

pub(in crate::state::budget) async fn withdraw_pending(
    state: &SharedState,
    request_id: &str,
    card_id: &str,
    spender: &str,
    now: i64,
) {
    let peer = Fake::default();
    tick(state, &peer, now).await;
    assert!(state.flush_budget_mirror().unwrap());
    state.reload_budget().unwrap();
    let reply = crate::ops::dispatch_budget_withdraw(json!({"request_id":request_id}), |id| {
        let peer = &peer;
        async move { state.withdraw_card_using(&id, spender, peer, now).await }
    })
    .await
    .unwrap();
    assert_eq!(reply, json!({"withdrawn":true}));
    let rows = peer.0.lock().unwrap();
    assert_eq!(rows.filings.len(), 1);
    assert_eq!(rows.records[card_id]["state"], "withdrawn");
}

pub(in crate::state::budget) fn capabilities_with_presence(presence: bool) -> Capabilities {
    Capabilities {
        presence,
        ..Capabilities::default()
    }
}

pub(in crate::state::budget) fn full_capabilities() -> Capabilities {
    Capabilities {
        presence: true,
        no_answer: true,
        words: false,
    }
}

/// File the waiting cards and return the bodies that Approvals got.
pub(in crate::state::budget) async fn filed(state: &SharedState, now: i64) -> Vec<Value> {
    filed_with_capabilities(state, full_capabilities(), now).await
}

pub(in crate::state::budget) fn words_capabilities() -> Capabilities {
    Capabilities {
        words: true,
        ..full_capabilities()
    }
}

pub(in crate::state::budget) async fn filed_with_capabilities(
    state: &SharedState,
    capabilities: Capabilities,
    now: i64,
) -> Vec<Value> {
    let peer = Fake::default();
    while state.flush_budget_mirror().unwrap() {}
    tick_with_capabilities(state, &peer, capabilities, now).await;
    let rows = peer.0.into_inner().unwrap();
    rows.filings
}

pub(in crate::state::budget) async fn approve_once_with_words(
    state: &SharedState,
    id: &str,
    now: i64,
) {
    answer_once_with_capabilities(state, id, now, ALLOW, true, words_capabilities()).await;
}

/// Make a saved card one from before cards saved a balance.
fn remove_saved_balance(state: &SharedState, card: &str) {
    change_saved(
        state,
        card,
        "json_remove(media_context,'$.filing_request.balance','$.filing_request.format',
            '$.filing_request.round_money','$.filing_request.round_run_total')",
    );
}

fn change_saved(state: &SharedState, card: &str, change: &str) {
    while state.flush_budget_mirror().unwrap() {}
    state
        .ordered_write(|tx| {
            let changed = tx
                .execute(
                    &format!("UPDATE budget_card SET media_context={change} WHERE card_id=?1"),
                    [card],
                )
                .map_err(|error| error.to_string())?;
            assert_eq!(changed, 1);
            Ok(((), true))
        })
        .unwrap();
    state.reload_budget().unwrap();
}

async fn answer_once(state: &SharedState, id: &str, now: i64, choice: &str, verified: bool) {
    answer_once_with_capabilities(state, id, now, choice, verified, full_capabilities()).await;
}

async fn answer_once_with_capabilities(
    state: &SharedState,
    id: &str,
    now: i64,
    choice: &str,
    verified: bool,
    capabilities: Capabilities,
) {
    let peer = Fake::default();
    state.flush_budget_mirror().unwrap();
    tick_with_capabilities(state, &peer, capabilities, now).await;
    assert!(state.flush_budget_mirror().unwrap());
    peer.answer(id, "answered", Some(choice), verified);
    tick_with_capabilities(state, &peer, capabilities, now).await;
}

#[tokio::test]
async fn budget_zero_retry_keeps_a_paid_step_pending_after_restart() {
    retry_paid_step(None, "pending").await;
}

#[tokio::test]
async fn budget_zero_retry_keeps_a_denied_step_refused_after_restart() {
    retry_paid_step(Some(DENY), "refuse").await;
}

#[tokio::test]
async fn budget_zero_retry_reserves_the_approved_step_price_after_restart() {
    retry_paid_step(Some(ALLOW), "allow").await;
}

async fn retry_paid_step(choice: Option<&str>, expected: &str) {
    use crate::ops::budget_verdict_for_module_with_clock;

    let dir = tempfile::tempdir().unwrap();
    let peer = Fake::default();
    let open = || {
        let state = leased_test_state(&dir);
        prepare(&state, 1, 10);
        state
    };
    let ask = |state: &SharedState, params: &Value, at| {
        budget_verdict_for_module_with_clock(state, params, "broca", || at).unwrap()
    };
    let now = FIRST_OF_MONTH;
    let state = open();
    assert_eq!(
        verdict(&state, request("prior", 1, None), now)["decision"],
        "allow"
    );
    let lookup = json!({"kind":"model", "request_id":"run", "credential_id":"example-key", "est_cost_nanos":0});
    let placed = ask(&state, &lookup, now + 1);
    let hold = placed["hold_id"].as_str().unwrap();
    let mut step = json!({"kind":"model", "request_id":"step", "credential_id":"example-key",
        "hold_id":hold, "est_cost_nanos":40_000});
    let pending = ask(&state, &step, now + 2);
    let id = pending_id(&pending);
    flush_and_file(&state, &peer, now + 3).await;
    if let Some(choice) = choice {
        peer.answer(id, "answered", Some(choice), true);
        tick(&state, &peer, now + 4).await;
        assert!(state.flush_budget_mirror().unwrap());
    }
    drop(state);

    // Recovering the placement is not permission for its paid step. Even if
    // the runner has lost the price, the step still has its own saved terms.
    let state = open();
    assert_eq!(ask(&state, &lookup, now + 5)["hold_id"], hold);
    step["est_cost_nanos"] = json!(0);
    let reply = ask(&state, &step, now + 6);
    assert_eq!(reply["decision"], expected, "{reply}");
    if choice.is_none() {
        assert_eq!(pending_id(&reply), id);
        assert_eq!(reply["approval"]["elicitation_id"], "el_1");
    }
    state.flush_budget_mirror().unwrap();
    drop(state);

    let state = open();
    state.with_budget_ledger(|ledger, _, _| {
        assert_eq!(ledger.cards().len(), 1);
        assert_eq!(ledger.cards()[id].estimate(), Some(40_000));
        let granted = ledger.holds.by_increment("step");
        if choice == Some(ALLOW) {
            let granted = granted.unwrap();
            assert_eq!(granted.hold_id(), hold);
            assert_eq!(granted.original_estimate("step"), Some(40_000));
            assert_eq!(granted.reservation(Default::default()).unwrap(), 40_000);
        } else {
            assert!(granted.is_none());
            assert_eq!(ledger.active_card("step").unwrap().card_id, id);
        }
    });
    assert_eq!(peer.0.lock().unwrap().filings.len(), 1);
}

#[derive(Default)]
struct Fake(Mutex<FakeRows>);

#[derive(Default)]
struct FakeRows {
    records: BTreeMap<String, Value>,
    filings: Vec<Value>,
    calls: Vec<(String, Value)>,
    lose_next_reply: bool,
    reject_words: bool,
    first_page_empty: bool,
}

impl Fake {
    fn answer(&self, id: &str, state: &str, choice: Option<&str>, verified: bool) {
        let mut rows = self.0.lock().unwrap();
        let record = rows.records.get_mut(id).unwrap();
        record["state"] = json!(state);
        record["answered_choice_id"] = json!(choice);
        if verified {
            record["presence"] = json!("verified");
        }
    }
}

impl ConsentPeer for Fake {
    async fn call(&self, method: &str, params: Value) -> Result<Vec<u8>, Unavailable> {
        let mut rows = self.0.lock().unwrap();
        rows.calls.push((method.into(), params.clone()));
        let reply = match method {
            "consent.request" => {
                assert_eq!(params["kind"], "consent");
                assert_eq!(params["dedup_key"], params["requester_ref"]);
                rows.filings.push(params.clone());
                if rows.reject_words && params.get("words").is_some() {
                    return Err(Unavailable::RejectedWords);
                }
                let id = params["dedup_key"].as_str().unwrap();
                let peer_id = format!("el_{}", rows.filings.len());
                let record = rows.records.entry(id.to_owned()).or_insert_with(|| json!({
                    "elicitation_id": peer_id, "kind": "consent", "requester_ref": id, "state": "pending"
                }));
                let reply = json!({"elicitation_id":record["elicitation_id"]});
                if std::mem::take(&mut rows.lose_next_reply) {
                    return Err(Unavailable::Peer);
                }
                reply
            }
            "consent.get" if params.get("dedup_key").is_some() => rows
                .records
                .get(params["dedup_key"].as_str().unwrap())
                .ok_or(Unavailable::MissingCard)?
                .clone(),
            "consent.get" => rows
                .records
                .values()
                .find(|record| record["elicitation_id"] == params["elicitation_id"])
                .ok_or(Unavailable::MissingCard)?
                .clone(),
            "consent.withdraw" => {
                assert_eq!(params.as_object().unwrap().len(), 1);
                let record = rows
                    .records
                    .values_mut()
                    .find(|record| record["elicitation_id"] == params["elicitation_id"])
                    .ok_or(Unavailable::MissingCard)?;
                if record["state"] == "pending" {
                    record["state"] = json!("withdrawn");
                    record["settled_at_ms"] = json!(FIRST_OF_MONTH + 10_000);
                    record.as_object_mut().unwrap().remove("answered_choice_id");
                }
                record.clone()
            }
            "consent.answers" if rows.first_page_empty && params["since"] == 0 => {
                json!({"records": [], "continuation": 1})
            }
            "consent.answers" => {
                let records: Vec<_> = rows
                    .records
                    .values()
                    .filter(|record| {
                        matches!(
                            record["state"].as_str(),
                            Some("answered" | "expired" | "withdrawn")
                        )
                    })
                    .collect();
                json!({"records": records})
            }
            _ => panic!("unexpected Cingulate method: {method}"),
        };
        Ok(serde_json::to_vec(&json!({"result": reply})).unwrap())
    }
}

fn media_approval_context(rule_id: Option<&str>, rule: Option<Value>) -> SavedMedia {
    SavedMedia {
        terms: RequestTerms {
            media: None,
            est_cost_nanos: Some(0),
            max_cost_nanos: None,
            workspace_id: None,
            est_covers: None,
            stack_media: false,
            ..RequestTerms::default()
        },
        rule_id: rule_id.map(str::to_owned),
        rule: rule.map(|rule| serde_json::from_value(rule).unwrap()),
        crossed_media: vec![],
        crossed_ordinary: vec![],
    }
}

fn crossed_overall_allowance() -> crate::state::budget::media::SavedAllowance {
    serde_json::from_value(
        json!({"rule_id":"overall-video", "scope":"overall", "covers":"video",
        "period":"once", "limit_nanos":ONE_DOLLAR, "remaining_nanos":0,
        "since_ms":FIRST_OF_MONTH}),
    )
    .unwrap()
}

fn crossed_overall_limit() -> crate::state::budget::media::SavedOrdinary {
    serde_json::from_value(
        json!({"scope":"overall", "period":"day", "limit_nanos":ONE_DOLLAR,
        "spent_nanos":ONE_DOLLAR, "remaining_nanos":0, "resets_at_ms":FIRST_OF_MONTH + 86_400_000}),
    )
    .unwrap()
}

#[test]
fn budget_media_card_reason_default_ask() {
    let rule = json!({"scope":"overall", "covers":"media", "mode":"ask", "default":true});
    let context = media_approval_context(None, Some(rule));
    assert_eq!(media_approval_reason(&context), "default_ask");
}

#[test]
fn budget_media_card_reason_rule_ask_even_with_a_crossed_allowance() {
    let rule = json!({"scope":"project", "id":"project", "covers":"video", "mode":"ask"});
    let mut context = media_approval_context(Some("project-video"), Some(rule));
    context.crossed_media = vec![crossed_overall_allowance()];
    assert_eq!(media_approval_reason(&context), "rule_ask");
}

#[test]
fn budget_media_card_reason_allowance() {
    let rule = json!({"scope":"overall", "covers":"video", "mode":"limit", "period":"once",
        "limit_nanos":ONE_DOLLAR, "spent_nanos":ONE_DOLLAR});
    let mut context = media_approval_context(Some("overall-video"), Some(rule));
    context.crossed_media = vec![crossed_overall_allowance()];
    context.crossed_ordinary = vec![crossed_overall_limit()];
    assert_eq!(media_approval_reason(&context), "allowance");
}

#[test]
fn budget_media_card_reason_limit() {
    let mut context = media_approval_context(None, None);
    context.crossed_ordinary = vec![crossed_overall_limit()];
    assert_eq!(media_approval_reason(&context), "limit");
}

#[tokio::test]
async fn budget_media_card_files_typed_scope_from_pre_upgrade_context_after_reload() {
    let temp = tempfile::tempdir().unwrap();
    let state = leased_test_state(&temp);
    let settings = |state: &SharedState, mode: Value| {
        state.0.desired.write().unwrap().config.spend_limits = serde_json::from_value(json!({
            "overall": {"day_usd": 1}, "at_limit": "card",
            "media": [{"id":"project-video", "scope":{"project":"project"},
                "kind":"video", "mode":mode}]
        }))
        .unwrap();
        state.reconcile_budget_at(
            FIRST_OF_MONTH,
            super::super::BudgetTimezone::Local("UTC".parse().unwrap()),
        );
        state.publish_card_capabilities(Some(Capabilities::default()));
    };
    settings(
        &state,
        json!({"limit":1, "period":"once", "since_ms":FIRST_OF_MONTH}),
    );
    let media = json!({"kind":"video", "use":"alfonso", "provider":"Provider A",
        "model":"Model B", "output":"one 10-second video"});
    let reply = verdict(
        &state,
        json!({"request_id":"older-media", "kind":"media", "agent_id":"sage",
            "project_id":"project", "est_cost_nanos":1_120_000_000_u64,
            "max_cost_nanos":1_680_000_000_u64, "media":media}),
        FIRST_OF_MONTH,
    );
    assert_eq!(reply["decision"], "ask");
    let id = reply["card_id"].as_str().unwrap();
    assert!(state.flush_budget_mirror().unwrap());
    state.ordered_write(|tx| {
        let changed = tx.execute(
            "UPDATE budget_card SET media_context=json_remove(media_context,'$.filing_request') WHERE card_id=?1",
            [id],
        ).map_err(|error| error.to_string())?;
        assert_eq!(changed, 1);
        Ok(((), true))
    }).unwrap();
    // The old context has neither filing metadata nor a saved copy of the peer request.
    let saved: String = state
        .with_conn(|conn| {
            conn.query_row(
                "SELECT media_context FROM budget_card WHERE card_id=?1",
                [id],
                |row| row.get(0),
            )
            .map_err(|error| error.to_string())
        })
        .unwrap();
    let saved: Value = serde_json::from_str(&saved).unwrap();
    assert_eq!(
        saved
            .as_object()
            .unwrap()
            .keys()
            .cloned()
            .collect::<Vec<_>>(),
        [
            "crossed_media",
            "crossed_ordinary",
            "rule",
            "rule_id",
            "terms"
        ]
    );
    drop(state);

    let state = leased_test_state(&temp);
    settings(&state, json!("ask"));
    let peer = Fake::default();
    tick(&state, &peer, FIRST_OF_MONTH).await;
    let rows = peer.0.lock().unwrap();
    assert_eq!(rows.filings.len(), 1);
    let filed = &rows.filings[0];
    assert_eq!(filed["args_digest"], id);
    assert_eq!(filed["dedup_key"], id);
    assert_eq!(
        filed["scope"],
        json!({
            "agent_id":"sage", "project_id":"project", "request_id":"older-media",
            "spend_kind":"media", "media":{
                "kind":"video", "use":"alfonso", "provider":"Provider A", "model":"Model B",
                "output":"one 10-second video", "reason":"allowance", "rule_id":"project-video",
                "rule":{"scope":"project", "id":"project", "covers":"video", "mode":"limit",
                    "period":"once", "limit_nanos":ONE_DOLLAR, "spent_nanos":0},
                "est_cost_nanos":1_120_000_000_u64, "max_cost_nanos":1_680_000_000_u64, "currency":"USD",
                "allowances":[{"rule_id":"project-video", "scope":"project", "id":"project",
                    "covers":"video", "period":"once", "limit_nanos":ONE_DOLLAR, "remaining_nanos":ONE_DOLLAR}],
                "limits":[{"scope":"overall", "period":"day", "limit_nanos":ONE_DOLLAR, "spent_nanos":0,
                    "remaining_nanos":ONE_DOLLAR, "resets_at_ms":FIRST_OF_MONTH + 86_400_000}]
            }
        })
    );
    assert_eq!(filed["scope"]["media"]["rule"], reply["rule"]);
}

/// A saved crossing without its remaining amount must not be shown as "$0.00
/// left". Its card isn't filed and its request is refused, while another card
/// saved beside it is filed as usual.
#[tokio::test]
async fn budget_media_card_with_a_damaged_saved_limit_is_refused_and_not_filed() {
    for crossed in ["crossed_media", "crossed_ordinary"] {
        let state = test_state();
        state.0.desired.write().unwrap().config.spend_limits = serde_json::from_value(json!({
            "overall": {"day_usd": 1}, "at_limit": "card",
            "media": [{"id":"project-video", "scope":{"project":"project"}, "kind":"video",
                "mode":{"limit":1, "period":"once", "since_ms":FIRST_OF_MONTH}}]
        }))
        .unwrap();
        state.reconcile_budget_at(
            FIRST_OF_MONTH,
            super::super::BudgetTimezone::Local("UTC".parse().unwrap()),
        );
        state.publish_card_capabilities(Some(Capabilities::default()));
        let media = |id: &str| {
            json!({"request_id":id, "kind":"media", "agent_id":"sage", "project_id":"project",
                "est_cost_nanos":2 * ONE_DOLLAR, "media":{"kind":"video", "use":"alfonso",
                    "provider":"Provider A", "model":"Model B", "output":"one video"}})
        };
        assert_eq!(
            verdict(&state, media("damaged"), FIRST_OF_MONTH)["decision"],
            "ask"
        );
        let healthy = verdict(&state, media("healthy"), FIRST_OF_MONTH);
        assert_eq!(healthy["decision"], "ask");
        assert!(state.flush_budget_mirror().unwrap());
        state
            .ordered_write(|tx| {
                let changed = tx
                    .execute(
                        "UPDATE budget_card SET media_context=json_remove(media_context,?1)
                         WHERE request_id='damaged' AND json_type(media_context,?1) IS NOT NULL",
                        [format!("$.{crossed}[0].remaining_nanos")],
                    )
                    .map_err(|error| error.to_string())?;
                assert_eq!(changed, 1, "{crossed}");
                Ok(((), true))
            })
            .unwrap();
        state.reload_budget().unwrap();

        let peer = Fake::default();
        tick(&state, &peer, FIRST_OF_MONTH).await;
        let filed: Vec<_> = peer
            .0
            .lock()
            .unwrap()
            .filings
            .iter()
            .map(|filing| filing["dedup_key"].clone())
            .collect();
        assert_eq!(filed, [healthy["card_id"].clone()], "{crossed}");

        let refused = dispatch_with_clock(&state, OP_VERDICT, media("damaged"), || FIRST_OF_MONTH);
        assert_eq!(refused.unwrap_err().0, "internal", "{crossed}");
        let waiting = verdict(&state, media("healthy"), FIRST_OF_MONTH);
        assert_eq!(waiting["decision"], "ask");
        assert_eq!(waiting["card_id"], healthy["card_id"]);
        state.with_budget_ledger(|ledger, _, _| {
            assert_eq!(ledger.cards().len(), 2);
            assert!(ledger.holds.by_request("damaged").is_none());
        });
    }
}

#[tokio::test]
async fn budget_card_persists_before_filing_and_recovers_after_restart_before_send() {
    let temp = tempfile::tempdir().unwrap();
    let state = leased_test_state(&temp);
    prepare(&state, 1, 10);
    let peer = Fake::default();
    let pending = verdict(&state, request("over", 2, None), FIRST_OF_MONTH);
    let id = pending_id(&pending);
    assert_eq!(
        verdict(&state, request("over", 200, None), FIRST_OF_MONTH),
        pending
    );
    tick(&state, &peer, FIRST_OF_MONTH).await;
    assert!(peer.0.lock().unwrap().filings.is_empty());
    assert!(state.flush_budget_mirror().unwrap());
    drop(state);

    let state = leased_test_state(&temp);
    prepare(&state, 1, 10);
    tick(&state, &peer, FIRST_OF_MONTH).await;
    assert!(state.flush_budget_mirror().unwrap());
    {
        let rows = peer.0.lock().unwrap();
        assert_eq!(rows.filings.len(), 1);
        assert_eq!(rows.filings[0]["dedup_key"], id);
        assert_eq!(rows.filings[0]["scope"]["agent_id"], "sage");
        assert_eq!(rows.filings[0]["facts"][4]["value"], "$2.00");
    }
    peer.answer(id, "answered", Some(ALLOW), true);
    let late = FIRST_OF_MONTH + FORTY_MINUTES;
    tick(&state, &peer, late).await;
    assert!(state.flush_budget_mirror().unwrap());
    state.with_budget_ledger(|ledger, _, _| assert!(ledger.holds.by_increment("over").is_none()));
    drop(state);

    let state = leased_test_state(&temp);
    prepare(&state, 1, 10);
    let mut retry = request("over", 200, None);
    retry["agent_id"] = json!("different");
    retry["credential_id"] = json!("different");
    let allowed = verdict(&state, retry, late);
    assert_eq!(allowed["decision"], "allow");
    assert!(allowed.get("approval").is_none());
    assert_eq!(allowed["hold_expires_at_ms"], late + 30 * 60_000);
    state.with_budget_ledger(|ledger, _, _| {
        let hold = ledger.holds.by_increment("over").unwrap();
        assert_eq!(hold.owner().agent_id.as_deref(), Some("sage"));
        assert_eq!(hold.owner().credential_id.as_deref(), Some("original"));
        assert_eq!(
            hold.reservation_after(Default::default(), 0).unwrap(),
            2_000_000_000
        );
    });
    assert_eq!(peer.0.lock().unwrap().records.len(), 1);
}

#[tokio::test]
async fn budget_card_resends_unknown_pending_with_same_id_and_recovers_unknown_answers() {
    let state = test_state();
    prepare(&state, 1, 10);
    let peer = Fake::default();
    let now = FIRST_OF_MONTH;
    for (request_id, answer_before_retry) in
        [("pending-unknown", false), ("answered-unknown", true)]
    {
        let pending = verdict(&state, request(request_id, 2, None), now);
        let id = pending_id(&pending);
        assert!(state.flush_budget_mirror().unwrap());
        let before = peer.0.lock().unwrap().filings.len();
        peer.0.lock().unwrap().lose_next_reply = true;
        tick(&state, &peer, now).await;
        assert!(state.flush_budget_mirror().unwrap());
        state.reload_budget().unwrap();
        if answer_before_retry {
            peer.answer(id, "answered", Some(DENY), false);
            peer.0.lock().unwrap().first_page_empty = true;
        }
        tick(&state, &peer, now).await;
        assert!(state.flush_budget_mirror().unwrap());
        let rows = peer.0.lock().unwrap();
        assert_eq!(
            rows.records
                .values()
                .filter(|row| row["requester_ref"] == id)
                .count(),
            1
        );
        assert_eq!(rows.filings[before]["dedup_key"], id);
        if answer_before_retry {
            assert_eq!(rows.filings.len(), before + 1);
            let refused = verdict(&state, request(request_id, 2, None), now);
            assert_eq!(refused["decision"], "refuse");
            assert!(refused.get("approval").is_none());
        } else {
            assert_eq!(rows.filings.len(), before + 2);
            assert_eq!(rows.filings[before], rows.filings[before + 1]);
            let mut filed = pending.clone();
            filed["approval"] = json!({"elicitation_id":rows.records[id]["elicitation_id"]});
            assert_eq!(verdict(&state, request(request_id, 2, None), now), filed);
        }
    }
}

#[tokio::test]
async fn budget_card_step_waits_for_the_answer_even_when_another_reservation_expires() {
    expiring_reservation(false).await;
}

#[tokio::test]
async fn budget_card_step_stays_denied_when_another_reservation_expires() {
    expiring_reservation(true).await;
}

async fn expiring_reservation(deny_before_expiry: bool) {
    let now = FIRST_OF_MONTH;
    let dir = tempfile::tempdir().unwrap();
    let state = leased_test_state(&dir);
    prepare(&state, 1, 10);
    let peer = Fake::default();
    let prior = verdict(&state, request("other", 1, None), now);
    assert_eq!(prior["decision"], "allow");
    // At minute 40 the other reservation is gone, but this run's is still open.
    let start = now + FORTY_MINUTES / 2;
    let placed = verdict(&state, request("run", 0, None), start);
    let step = request("step", 1, Some(placed["hold_id"].as_str().unwrap()));
    let pending = verdict(&state, step.clone(), start + 1);
    let id = pending_id(&pending);
    flush_and_file(&state, &peer, start + 2).await;
    let later = now + FORTY_MINUTES;
    let recheck = if deny_before_expiry { start + 3 } else { later };
    assert_eq!(pending_id(&verdict(&state, step.clone(), recheck)), id);
    peer.answer(id, "answered", Some(DENY), false);
    tick(&state, &peer, recheck + 1).await;
    assert!(state.flush_budget_mirror().unwrap());
    drop(state);

    let state = leased_test_state(&dir);
    prepare(&state, 1, 10);
    let refused = verdict(&state, step, later + 2);
    assert_eq!(refused["decision"], "refuse");
    assert_eq!(refused["limit"]["spent_nanos"], 0);
    state.with_budget_ledger(|ledger, _, _| {
        assert_eq!(ledger.cards()[id].state, "denied");
        assert!(ledger.holds.by_increment("step").is_none());
    });
    let distinct = verdict(&state, request("independent", 1, None), later + 3);
    assert_eq!(distinct["decision"], "allow");
}

#[tokio::test]
async fn budget_card_denial_dismissal_expiry_and_missing_presence_refuse_after_reload() {
    let state = test_state();
    prepare(&state, 1, 10);
    let peer = Fake::default();
    let now = FIRST_OF_MONTH;
    for (id, status, choice, stored_status) in [
        ("denial", "answered", Some(DENY), "denied"),
        ("dismissal", "dismissed", None, "dismissed"),
        ("expiry", "expired", None, "timed_out"),
        ("no-presence", "answered", Some(ALLOW), "denied"),
    ] {
        let reply = verdict(&state, request(id, 2, None), now);
        let card = pending_id(&reply);
        assert!(state.flush_budget_mirror().unwrap());
        tick(&state, &peer, now).await;
        assert!(state.flush_budget_mirror().unwrap());
        peer.answer(card, status, choice, false);
        tick(&state, &peer, now).await;
        assert!(state.flush_budget_mirror().unwrap());
        state.reload_budget().unwrap();
        let refused = verdict(&state, request(id, 2, None), now);
        assert_eq!(refused["decision"], "refuse");
        assert!(refused.get("approval").is_none());
        // Only a no ends the work that asked. Without an answer it waits for room.
        let expected = (stored_status == "denied").then(|| json!("declined"));
        assert_eq!(refused["limit"].get("reason"), expected.as_ref(), "{id}");
        let mut without_card = request(id, 2, None);
        without_card["card"] = json!("never");
        assert_eq!(verdict(&state, without_card, now), refused);
        assert_eq!(verdict(&state, request(id, 1, None), now), refused);
        state.with_budget_ledger(|ledger, _, _| {
            assert_eq!(ledger.cards()[card].state, stored_status);
            assert!(ledger.holds.by_increment(id).is_none());
        });
    }
    assert_eq!(peer.0.lock().unwrap().filings.len(), 4);
    let fits = verdict(&state, request("distinct-request", 1, None), now);
    assert_eq!(fits["decision"], "allow");
    assert!(fits["hold_id"].is_string());
}

#[tokio::test]
async fn budget_card_challenge_changes_and_release_ignore_late_answers() {
    let state = test_state();
    prepare(&state, 1, 10);
    let peer = Fake::default();
    let now = FIRST_OF_MONTH;
    let placement = verdict(&state, request("run", 1, None), now);
    let hold = placement["hold_id"].as_str().unwrap();
    let increment = request("extension", 2, Some(hold));
    let first = verdict(&state, increment.clone(), now);
    assert_eq!(first["limit"]["period"], "day");
    let day = pending_id(&first);
    assert!(state.flush_budget_mirror().unwrap());
    tick(&state, &peer, now).await;

    limits(&state, 10, 1);
    let mut originally_filed = first.clone();
    originally_filed["approval"] = json!({"elicitation_id":"el_1"});
    assert_eq!(verdict(&state, increment.clone(), now), originally_filed);
    assert!(state.flush_budget_mirror().unwrap());
    peer.answer(day, "answered", Some(ALLOW), true);
    tick(&state, &peer, now).await;
    let second = verdict(&state, increment.clone(), now);
    assert_eq!(second["limit"]["period"], "month");
    assert!(second.get("approval").is_none());
    let month = pending_id(&second);
    assert_ne!(day, month);
    assert!(state.flush_budget_mirror().unwrap());
    tick(&state, &peer, now).await;
    assert!(state.flush_budget_mirror().unwrap());
    let mut filed = second.clone();
    filed["approval"] = json!({"elicitation_id":"el_2"});
    assert_eq!(verdict(&state, increment.clone(), now), filed);

    peer.answer(month, "answered", Some(DENY), false);
    tick(&state, &peer, now).await;
    let refused = verdict(&state, increment.clone(), now);
    assert_eq!(refused["decision"], "refuse");
    assert_eq!(refused["limit"]["reason"], "declined");
    // Another step of the same work wasn't refused by the person.
    let mut other = request("other", 2, Some(hold));
    other["card"] = json!("never");
    let other = verdict(&state, other, now);
    assert_eq!(other["decision"], "refuse");
    assert!(other["limit"].get("reason").is_none());
    limits(&state, 10, 2);
    let third = verdict(&state, increment.clone(), now);
    let changed = pending_id(&third);
    assert_ne!(month, changed);
    assert_eq!(third["limit"]["limit_nanos"], 2 * ONE_DOLLAR);
    assert!(state.flush_budget_mirror().unwrap());
    tick(&state, &peer, now).await;
    assert_eq!(
        dispatch_with_clock(&state, OP_BUDGET_RELEASE, json!({"hold_id": hold}), || now).unwrap(),
        json!({"released": true})
    );
    assert!(state.flush_budget_mirror().unwrap());
    peer.answer(changed, "answered", Some(ALLOW), true);
    tick(&state, &peer, now).await;
    let fourth = verdict(&state, increment.clone(), now);
    assert_ne!(pending_id(&fourth), changed);
    state.with_budget_ledger(|ledger, _, _| {
        for id in [day, month, changed] {
            assert_eq!(ledger.cards()[id].state, "abandoned");
        }
        assert!(ledger.holds.by_increment("extension").is_none());
    });
    assert!(state.flush_budget_mirror().unwrap());
    tick(&state, &peer, now).await;
    assert!(state.flush_budget_mirror().unwrap());
    peer.answer(pending_id(&fourth), "answered", Some(ALLOW), true);
    let late = now + FORTY_MINUTES;
    tick(&state, &peer, late).await;
    let granted = verdict(&state, increment, late);
    assert_eq!(granted["hold_id"], hold);
    assert_eq!(granted["hold_expires_at_ms"], late + 30 * 60_000);
}

#[tokio::test]
async fn budget_limit_events_keep_both_day_and_month_cards_after_rechecking_approval() {
    let state = test_state();
    prepare(&state, 1, 10);
    let request = request("run", 2, None);
    let day = verdict(&state, request.clone(), FIRST_OF_MONTH);
    assert_eq!(day["limit"]["period"], "day");
    assert_eq!(
        state.with_budget_ledger(|ledger, _, _| ledger.events().len()),
        1
    );

    limits(&state, 10, 1);
    assert_eq!(verdict(&state, request.clone(), FIRST_OF_MONTH), day);
    approve_once(&state, pending_id(&day), FIRST_OF_MONTH).await;
    let month = verdict(&state, request.clone(), FIRST_OF_MONTH);
    assert_eq!(month["limit"]["period"], "month");
    assert_ne!(pending_id(&day), pending_id(&month));
    assert_eq!(verdict(&state, request, FIRST_OF_MONTH), month);
    assert!(state.flush_budget_mirror().unwrap());

    let rows = state
        .with_conn(|conn| store::load_events(conn).map_err(|error| error.to_string()))
        .unwrap();
    assert_eq!(rows.len(), 2);
    for ((_, event), (reply, period)) in rows.iter().zip([(&day, "day"), (&month, "month")]) {
        assert_eq!(event.limit.period_kind, period);
        assert_eq!(event.limit.period_start_ms, FIRST_OF_MONTH);
        assert_eq!(event.limit.scope_id, "overall");
        assert_eq!(event.decision, "pending");
        assert_eq!(event.card_id.as_deref(), Some(pending_id(reply)));
    }
}

/// Both looks at the catalog in one check name Approvals, and a reply without it
/// means that no approvals are available.
#[tokio::test]
async fn budget_card_check_asks_the_daemon_for_approvals_only() {
    use crate::test_support::{fake_daemon, read_peer_request, HANG_GUARD};
    use subc_protocol::{Flags, Frame, FrameType, Priority};
    use subc_transport::{auth::authenticate_server, write_frame};
    use tokio::io::AsyncWriteExt;

    let (listener, path, connection) = fake_daemon("budget-cards", 51, 52);
    let listener = tokio::net::TcpListener::from_std(listener).unwrap();
    let (stop, mut stopped) = tokio::sync::oneshot::channel::<()>();
    let asked = Arc::new(Mutex::new(Vec::new()));
    let received = asked.clone();
    let fake = tokio::spawn(async move {
        let (mut stream, _) = listener.accept().await.unwrap();
        authenticate_server(
            &mut stream,
            &connection.key,
            &connection.daemon_id,
            &connection.daemon_ver,
            HANG_GUARD,
        )
        .await
        .unwrap();
        loop {
            let request = tokio::select! {
                _ = &mut stopped => break,
                request = read_peer_request(&mut stream) => request.unwrap(),
            };
            let body: Value = serde_json::from_slice(&request.body).unwrap();
            let reply = if body["op"] == "catalog.list" {
                let earlier = {
                    let mut received = received.lock().unwrap();
                    received.push(body);
                    received.len() - 1
                };
                // Approvals stops after the first check.
                let modules = if earlier < 2 {
                    json!([{"module_id": PEER, "state": "running", "roles": [], "control_ops": [],
                        "capabilities": {"provides": [REQUESTER]}}])
                } else {
                    json!([])
                };
                json!({"op":"catalog.list", "generation":1, "modules":modules, "subc_ops":[]})
            } else if body["op"] == "route.open" {
                json!({"op":"route.open", "route_channel":7, "route_epoch":1})
            } else if body["method"] == "consent.answers" {
                json!({"result":{"records":[]}})
            } else {
                assert_eq!(body["method"], "consent.request");
                json!({"result":{"elicitation_id":"el_1"}})
            };
            let frame = Frame::build(
                FrameType::Response,
                Flags::new(false, Priority::Passive, false),
                request.header.channel,
                request.header.epoch,
                request.header.corr,
                serde_json::to_vec(&reply).unwrap(),
            )
            .unwrap();
            write_frame(&mut stream, &frame).await.unwrap();
            stream.flush().await.unwrap();
        }
    });

    let state = test_state();
    prepare(&state, 100, 100);
    state.publish_card_capabilities(Some(Capabilities::default()));
    // A media request that no rule covers waits for approval on any day.
    let reply = verdict(
        &state,
        json!({"request_id":"video", "kind":"media", "agent_id":"sage",
            "est_cost_nanos":ONE_DOLLAR, "media":{"kind":"video", "use":"alfonso",
                "provider":"Provider A", "model":"Model B", "output":"one video"}}),
        FIRST_OF_MONTH,
    );
    assert_eq!(reply["decision"], "ask");
    assert!(state.flush_budget_mirror().unwrap());
    state.publish_card_capabilities(None);
    let available = || {
        let published = state.0.budget.published.read().unwrap();
        published.card_capabilities.is_some()
    };

    let mut consumer = Some(
        PeerAccess::Fixture(path.clone())
            .connect(HANG_GUARD)
            .await
            .unwrap(),
    );
    // Even a connected consumer waits until the daemon acknowledges the module.
    assert!(state.card_tick(&mut consumer).await.is_ok());
    assert!(!available());
    assert!(asked.lock().unwrap().is_empty());
    state.acknowledge_module_hello();
    assert!(state.card_tick(&mut consumer).await.is_ok());
    assert!(available());
    state.with_budget_ledger(|ledger, _, _| {
        let card = &ledger.cards()[reply["card_id"].as_str().unwrap()];
        assert_eq!(card.elicitation_id.as_deref(), Some("el_1"));
    });
    assert!(state.card_tick(&mut consumer).await.is_ok());
    assert!(!available());
    let one_module = json!({"op":"catalog.list", "module_id":PEER});
    assert_eq!(*asked.lock().unwrap(), vec![one_module; 3]);

    stop.send(()).unwrap();
    tokio::time::timeout(HANG_GUARD, fake)
        .await
        .unwrap()
        .unwrap();
    std::fs::remove_file(path).unwrap();
}

#[test]
fn budget_card_uses_cingulate_catalog_and_published_card_samples() {
    macro_rules! sample {
        ($file:literal) => {
            include_bytes!(concat!(
                env!("CARGO_MANIFEST_DIR"),
                "/test-vectors/cingulate-budget-consent/",
                $file
            ))
        };
    }
    let advertised = |module: &str, state: &str, provides: &[&str]| {
        serde_json::from_value::<Vec<subc_client_rs::CatalogEntry>>(json!([{
            "module_id": module, "state": state, "roles": [], "control_ops": [],
            "capabilities": {"provides": provides}
        }]))
        .unwrap()
    };
    assert!(Capabilities::from_catalog(&advertised("other", "running", &[REQUESTER])).is_none());
    assert!(Capabilities::from_catalog(&advertised(PEER, "stopped", &[REQUESTER])).is_none());
    assert!(Capabilities::from_catalog(&advertised(PEER, "running", &[NO_ANSWER])).is_none());
    let bare = Capabilities::from_catalog(&advertised(PEER, "running", &[REQUESTER])).unwrap();
    for (claims, expected) in [
        (vec![REQUESTER, WORDS], false),
        (vec![REQUESTER, GET_BY_KEY], false),
        (vec![REQUESTER, WORDS, GET_BY_KEY], true),
    ] {
        assert_eq!(
            Capabilities::from_catalog(&advertised(PEER, "running", &claims))
                .unwrap()
                .words,
            expected
        );
    }
    let full = Capabilities::from_catalog(&advertised(
        PEER,
        "running",
        &[REQUESTER, PRESENCE, NO_ANSWER],
    ))
    .unwrap();

    let state = test_state();
    prepare(&state, 1, 10);
    state.publish_card_capabilities(Some(bare));
    let bare_reply = verdict(&state, request("bare", 2, None), FIRST_OF_MONTH);
    state.publish_card_capabilities(Some(full));
    let full_reply = verdict(&state, request("full", 2, None), FIRST_OF_MONTH);
    let (bare_body, full_body) = state.with_budget_ledger(|ledger, _, _| {
        (
            filing(&ledger.cards()[pending_id(&bare_reply)]).unwrap(),
            filing(&ledger.cards()[pending_id(&full_reply)]).unwrap(),
        )
    });
    assert!(bare_body.get("require_presence").is_none());
    assert!(bare_body.get("no_answer").is_none());
    assert_eq!(full_body["require_presence"], true);

    let request_sample: Value = serde_json::from_slice(sample!("file-request.json")).unwrap();
    let filed: Envelope<Filed> = serde_json::from_slice(sample!("file-reply.json")).unwrap();
    let get_sample: Envelope<ConsentRecord> =
        serde_json::from_slice(sample!("requester-get-reply.json")).unwrap();
    assert_eq!(request_sample["method"], "consent.request");
    assert_eq!(
        filed.result.elicitation_id,
        get_sample.result.elicitation_id
    );
    assert_eq!(get_sample.result.state, "pending");
    assert!(full_body["no_answer"].is_string());
    for key in [
        "no_answer",
        "title",
        "prompt",
        "target",
        "options",
        "default",
        "on_expiry",
    ] {
        assert_eq!(
            std::mem::discriminant(&full_body[key]),
            std::mem::discriminant(&request_sample["params"][key]),
            "{key}"
        );
    }
    let bad: Value =
        serde_json::from_slice(sample!("dry-run-text-on-consent-request.json")).unwrap();
    let refusal: Value =
        serde_json::from_slice(sample!("dry-run-text-on-consent-reply.json")).unwrap();
    assert_eq!(refusal["code"], "elicitation_invalid_request");
    assert_eq!(full_body["kind"], bad["params"]["kind"]);
    for field in ["source", "dry_run_text"] {
        assert!(full_body.get(field).is_none());
    }
    assert!(full_body["facts"].is_array());
}

#[tokio::test]
async fn budget_card_denial_does_not_latch_across_a_mode_or_period_change() {
    let state = test_state();
    prepare(&state, 1, 10);
    let peer = Fake::default();
    let now = FIRST_OF_MONTH;
    let params = request("over", 2, None);
    let first = verdict(&state, params.clone(), now);
    assert!(state.flush_budget_mirror().unwrap());
    tick(&state, &peer, now).await;
    assert!(state.flush_budget_mirror().unwrap());
    peer.answer(pending_id(&first), "answered", Some(DENY), false);
    tick(&state, &peer, now).await;
    assert_eq!(verdict(&state, params.clone(), now)["decision"], "refuse");
    let mut disabled = state.desired_config();
    disabled.spend_limits.at_limit = AtLimit::Refuse;
    state.publish_desired(disabled, state.desired_generation());
    limits(&state, 1, 10);
    state.publish_card_capabilities(Some(Capabilities::default()));
    let second = verdict(&state, params.clone(), now);
    assert_ne!(pending_id(&first), pending_id(&second));

    let tomorrow = now + 86_400_000;
    state.reconcile_budget_at(
        tomorrow,
        super::super::BudgetTimezone::Local("UTC".parse().unwrap()),
    );
    tick(&state, &peer, tomorrow).await;
    let third = verdict(&state, params, tomorrow);
    assert_ne!(pending_id(&second), pending_id(&third));
}

#[test]
fn budget_card_consent_requests_match_pinned_vectors() {
    // Build the exact Cingulate `consent.request` envelope through the
    // production card builder, so a change to the text of these earlier cards
    // fails the test: Approvals may still have one and must get the same body.
    // Both cards use the synthetic Fonso `alfa`, project `project` and
    // request `run-1`; the random card id is replaced with `example-card`
    // so the pinned files stay deterministic.
    fn consent_envelope(settings: Value) -> Value {
        let state = test_state();
        state.0.desired.write().unwrap().config.spend_limits =
            serde_json::from_value(settings).unwrap();
        state.reconcile_budget_at(
            FIRST_OF_MONTH,
            super::super::BudgetTimezone::Local("UTC".parse().unwrap()),
        );
        // Live Cingulate advertises presence and no-answer handling.
        state.publish_card_capabilities(Some(full_capabilities()));
        let params = json!({
            "request_id": "run-1",
            "est_cost_nanos": 2 * ONE_DOLLAR,
            "kind": "model",
            "agent_id": "alfa",
            "project_id": "project",
        });
        let reply = verdict(&state, params, FIRST_OF_MONTH);
        let card_id = pending_id(&reply);
        // The published cards are ones from before cards saved a balance.
        remove_saved_balance(&state, card_id);
        let mut body =
            state.with_budget_ledger(|ledger, _, _| filing(&ledger.cards()[card_id]).unwrap());
        for key in ["args_digest", "dedup_key", "requester_ref"] {
            body[key] = json!("example-card");
        }
        assert_eq!(body["require_presence"], true);
        assert_eq!(
            body["no_answer"],
            "The spend stays blocked while it exceeds the limit."
        );
        json!({"method": "consent.request", "params": body})
    }

    // Export the cards with the other budget-owner vectors, or compare the
    // current cards and their historical forms against the published bytes.
    fn check_pinned(name: &str, body: &Value) {
        let bytes = format!("{}\n", serde_json::to_string_pretty(body).unwrap());
        if let Some(output) = std::env::var_os("ASTROCYTE_WRITE_BUDGET_OWNER_VECTORS") {
            let output = std::path::PathBuf::from(output);
            std::fs::create_dir_all(&output).unwrap();
            std::fs::write(output.join(format!("{name}.json")), &bytes).unwrap();
            return;
        }
        let root = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("test-vectors");
        let file = format!("{name}.json");
        assert_eq!(
            std::fs::read(root.join("budget-owner-v1.5").join(&file)).unwrap(),
            bytes.as_bytes(),
            "{name} (budget-owner-v1.5)"
        );
        // The v1.4 and v1.3 cards use the former partner name in the prompt.
        let mut legacy = body.clone();
        if let Some(rest) = body["params"]["prompt"]
            .as_str()
            .unwrap()
            .strip_prefix("This Fonso ")
        {
            legacy["params"]["prompt"] = json!(format!("This Alfonso {rest}"));
        }
        let legacy_bytes = format!("{}\n", serde_json::to_string_pretty(&legacy).unwrap());
        for set in ["budget-owner-v1.4", "budget-owner-v1.3"] {
            assert_eq!(
                std::fs::read(root.join(set).join(&file)).unwrap(),
                legacy_bytes.as_bytes(),
                "{name} ({set})"
            );
        }
        // budget-owner-v1.3 pins the discriminator; only that field is absent
        // from the published v1 card.
        legacy["params"]["scope"]
            .as_object_mut()
            .unwrap()
            .remove("spend_kind");
        let legacy_bytes = format!("{}\n", serde_json::to_string_pretty(&legacy).unwrap());
        assert_eq!(
            std::fs::read(root.join("budget-owner-v1").join(file)).unwrap(),
            legacy_bytes.as_bytes(),
            "{name}"
        );
    }

    let alfonso = consent_envelope(json!({
        "alfonso": {"alfa": {"day_usd": 1}},
        "overall": {"day_usd": 10, "month_usd": 30},
        "at_limit": "card"
    }));
    assert_eq!(alfonso["params"]["scope"]["agent_id"], "alfa");
    assert_eq!(
        alfonso["params"]["prompt"],
        "This Fonso reached its $1.00 daily limit. This needs about $2.00 more. Allow it once?"
    );
    check_pinned("card-consent-request", &alfonso);

    let overall = consent_envelope(json!({
        "overall": {"day_usd": 10, "month_usd": 1},
        "at_limit": "card"
    }));
    assert_eq!(overall["params"]["scope"]["agent_id"], "alfa");
    assert_eq!(
        overall["params"]["prompt"],
        "Your $1.00 monthly limit is reached. This needs about $2.00 more. Allow it once?"
    );
    check_pinned("card-consent-request-overall", &overall);
}

#[test]
fn budget_card_words_name_the_crossed_limit_per_scope() {
    // The prompt is all the phone shows in its approval list, so each scope
    // must say which limit it is, how much is left and what the request could cost.
    // The apps draw facts as plain text, so facts stay in words and the ids
    // the apps turn into names travel in `scope`.
    fn card_text(
        settings: Value,
        credential: Option<&str>,
    ) -> (String, Vec<(String, String)>, Value) {
        let state = test_state();
        state.0.desired.write().unwrap().config.spend_limits =
            serde_json::from_value(settings).unwrap();
        state.reconcile_budget_at(
            FIRST_OF_MONTH,
            super::super::BudgetTimezone::Local("UTC".parse().unwrap()),
        );
        state.publish_card_capabilities(Some(full_capabilities()));
        let mut params = json!({
            "request_id": "run-1",
            "est_cost_nanos": 2 * ONE_DOLLAR,
            "kind": "model",
            "agent_id": "alfa",
            "project_id": "project",
        });
        if let Some(credential) = credential {
            params["credential_id"] = json!(credential);
        }
        let reply = verdict(&state, params, FIRST_OF_MONTH);
        let card_id = pending_id(&reply);
        let body =
            state.with_budget_ledger(|ledger, _, _| filing(&ledger.cards()[card_id]).unwrap());
        let facts = body["facts"]
            .as_array()
            .unwrap()
            .iter()
            .map(|fact| {
                (
                    fact["label"].as_str().unwrap().to_owned(),
                    fact["value"].as_str().unwrap().to_owned(),
                )
            })
            .collect();
        (
            body["prompt"].as_str().unwrap().to_owned(),
            facts,
            body["scope"].clone(),
        )
    }
    fn pairs(expected: &[(&str, &str)]) -> Vec<(String, String)> {
        expected
            .iter()
            .map(|(label, value)| ((*label).to_owned(), (*value).to_owned()))
            .collect()
    }

    let (prompt, facts, scope) = card_text(
        json!({"alfonso": {"alfa": {"month_usd": 1}}, "at_limit": "card"}),
        None,
    );
    assert_eq!(
        scope,
        json!({"spend_kind": "limit", "limit": "alfonso", "agent_id": "alfa"})
    );
    assert_eq!(
        prompt,
        "This Fonso's $1.00 monthly limit has $1.00 left, counting reservations. This request could cost $2.00. Allow it once?"
    );
    assert_eq!(
        facts,
        pairs(&[
            ("Fonso monthly limit", "$1.00"),
            ("Paid this month", "$0.00"),
            ("Reserved", "$0.00"),
            ("Estimated, price pending", "$0.00"),
            ("Estimated request cost", "$2.00"),
        ])
    );

    let (prompt, facts, scope) = card_text(
        json!({"project": {"project": {"day_usd": 1}}, "at_limit": "card"}),
        None,
    );
    assert_eq!(
        scope,
        json!({"spend_kind": "limit", "limit": "project", "agent_id": "alfa", "project_id": "project"})
    );
    assert_eq!(
        prompt,
        "This project's $1.00 daily limit has $1.00 left, counting reservations. This request could cost $2.00. Allow it once?"
    );
    assert_eq!(
        facts,
        pairs(&[
            ("Project daily limit", "$1.00"),
            ("Paid today", "$0.00"),
            ("Reserved", "$0.00"),
            ("Estimated, price pending", "$0.00"),
            ("Estimated request cost", "$2.00"),
        ])
    );

    let (prompt, facts, scope) = card_text(
        json!({"sign_in": {"apikey:openai": {"month_usd": 1}}, "at_limit": "card"}),
        Some("apikey:openai"),
    );
    assert_eq!(
        scope,
        json!({"spend_kind": "limit", "limit": "sign_in", "agent_id": "alfa", "credential_id": "apikey:openai"})
    );
    assert_eq!(
        prompt,
        "This sign-in's $1.00 monthly limit has $1.00 left, counting reservations. This request could cost $2.00. Allow it once?"
    );
    assert_eq!(
        facts,
        pairs(&[
            ("Sign-in monthly limit", "$1.00"),
            ("Paid this month", "$0.00"),
            ("Reserved", "$0.00"),
            ("Estimated, price pending", "$0.00"),
            ("Estimated request cost", "$2.00"),
        ])
    );

    let (prompt, facts, scope) =
        card_text(json!({"overall": {"day_usd": 1}, "at_limit": "card"}), None);
    assert_eq!(
        scope,
        json!({"spend_kind": "limit", "limit": "overall", "agent_id": "alfa"})
    );
    assert_eq!(
        prompt,
        "Your $1.00 daily limit has $1.00 left, counting reservations. This request could cost $2.00. Allow it once?"
    );
    assert_eq!(
        facts,
        pairs(&[
            ("Overall daily limit", "$1.00"),
            ("Paid today", "$0.00"),
            ("Reserved", "$0.00"),
            ("Estimated, price pending", "$0.00"),
            ("Estimated request cost", "$2.00"),
        ])
    );
}
