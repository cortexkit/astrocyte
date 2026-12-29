use super::*;
use crate::ops::OP_LIMITS_STATUS;

const ESTIMATE: u64 = 1_120_000_000;
const MAXIMUM: u64 = 1_680_000_000;
const QUARTER: u64 = 250_000_000;
const TOMORROW: i64 = FIRST_OF_MONTH + 86_400_000;

fn configure(state: &SharedState, since_ms: i64, month: Option<u64>) {
    let mut limits = json!({
        "overall": {"day_usd":1}, "at_limit":"card",
        "media":[{"id":"project-video", "scope":{"project":"project"}, "kind":"video",
            "mode":{"limit":1, "period":"once", "since_ms":since_ms}}]
    });
    if let Some(month) = month {
        limits["overall"]["month_usd"] = json!(month);
    }
    state.0.desired.write().unwrap().config.spend_limits = serde_json::from_value(limits).unwrap();
    state.reconcile_budget_at(
        FIRST_OF_MONTH,
        crate::state::budget::BudgetTimezone::Local("UTC".parse().unwrap()),
    );
    state.publish_card_capabilities(Some(Capabilities {
        presence: true,
        no_answer: true,
        words: false,
    }));
}

fn media_request(id: &str) -> Value {
    json!({"request_id":id, "kind":"media", "agent_id":"sage", "project_id":"project",
        "est_cost_nanos":ESTIMATE, "max_cost_nanos":MAXIMUM,
        "media":{"kind":"video", "use":"alfonso", "provider":"Provider A",
            "model":"Model B", "output":"one 10-second video"}})
}

fn deciding_rule() -> Value {
    json!({"scope":"project", "id":"project", "covers":"video", "mode":"limit",
        "period":"once", "limit_nanos":ONE_DOLLAR, "spent_nanos":0})
}

fn old_context() -> Value {
    json!({
        "terms": {
            "media":{"kind":"video", "use":"alfonso", "provider":"Provider A",
                "model":"Model B", "output":"one 10-second video"},
            "est_cost_nanos":ESTIMATE, "max_cost_nanos":MAXIMUM, "workspace_id":null
        },
        "rule_id":"project-video", "rule":deciding_rule(),
        "crossed_media":[{"scope":"project", "id":"project", "covers":"video", "mode":"limit",
            "period":"once", "limit_nanos":ONE_DOLLAR, "spent_nanos":0, "rule_id":"project-video",
            "since_ms":FIRST_OF_MONTH, "remaining_nanos":ONE_DOLLAR,
            "priced_nanos":0, "held_nanos":0, "estimated_nanos":0, "reached":false,
            "future_status_detail":{"remaining_nanos":0, "id":"other-project"}}],
        "crossed_ordinary":[{"scope":"overall", "period":"day", "limit_nanos":ONE_DOLLAR,
            "spent_nanos":QUARTER, "held_nanos":QUARTER, "remaining_nanos":3 * QUARTER,
            "resets_at_ms":TOMORROW}]
    })
}

fn install_old_context(state: &SharedState, id: &str, context: &Value) {
    assert!(state.flush_budget_mirror().unwrap());
    state
        .ordered_write(|tx| {
            let changed = tx
                .execute(
                    "UPDATE budget_card SET media_context=?1 WHERE card_id=?2",
                    [context.to_string().as_str(), id],
                )
                .map_err(|error| error.to_string())?;
            assert_eq!(changed, 1);
            Ok(((), true))
        })
        .unwrap();
    state.reload_budget().unwrap();
}

fn filing_for(state: &SharedState, id: &str) -> Value {
    state.with_budget_ledger(|ledger, _, _| filing(&ledger.cards()[id]).unwrap())
}

fn assert_apps(filed: &Value, id: &str, request_id: &str, format: CardFormat) {
    let (title, no_answer, ordinary_label) = if format == CardFormat::Original {
        (
            "Approve media spending",
            "The media request stays blocked without approval.",
            "Overall day limit",
        )
    } else {
        (
            "Allow spending for media?",
            "The request stays blocked without approval.",
            "Overall daily limit",
        )
    };
    assert_eq!(filed["title"], title);
    assert_eq!(filed["prompt"], "Make one 10-second video? Estimated cost $1.12, $1.68 to reserve. This would exceed a media allowance. Allow it once?");
    assert_eq!(filed["require_presence"], true);
    assert_eq!(filed["no_answer"], no_answer);
    assert_eq!(filed["args_digest"], id);
    assert_eq!(filed["dedup_key"], id);
    assert_eq!(filed["requester_ref"], id);
    assert_eq!(
        filed["facts"],
        json!([
            {"label":"Output", "value":"one 10-second video"},
            {"label":"Provider", "value":"Provider A"},
            {"label":"Model", "value":"Model B"},
            {"label":"Cost", "value":"Estimated $1.12, $1.68 to reserve"},
            {"label":"Why approval is needed", "value":"This would exceed a media allowance."},
            {"label":"Project video allowance", "value":"$1.00 limit, $1.00 left"},
            {"label":ordinary_label, "value":"$1.00 limit, $0.75 left"}
        ])
    );
    assert_eq!(
        filed["scope"],
        json!({
            "agent_id":"sage", "project_id":"project", "request_id":request_id, "spend_kind":"media",
            "media":{"kind":"video", "use":"alfonso", "provider":"Provider A", "model":"Model B",
                "output":"one 10-second video", "reason":"allowance", "rule_id":"project-video",
                "rule":deciding_rule(), "est_cost_nanos":ESTIMATE, "max_cost_nanos":MAXIMUM, "currency":"USD",
                "allowances":[{"rule_id":"project-video", "scope":"project", "id":"project", "covers":"video",
                    "period":"once", "limit_nanos":ONE_DOLLAR, "remaining_nanos":ONE_DOLLAR}],
                "limits":[{"scope":"overall", "period":"day", "limit_nanos":ONE_DOLLAR,
                    "spent_nanos":QUARTER, "remaining_nanos":3 * QUARTER, "resets_at_ms":TOMORROW}]}
        })
    );
    assert_eq!(
        filed
            .as_object()
            .unwrap()
            .keys()
            .map(String::as_str)
            .collect::<Vec<_>>(),
        [
            "args_digest",
            "dedup_key",
            "default",
            "expires_in_ms",
            "facts",
            "kind",
            "late_execution",
            "material_damage",
            "no_answer",
            "on_expiry",
            "options",
            "prompt",
            "requester_ref",
            "require_presence",
            "scope",
            "target",
            "title",
            "urgency"
        ]
    );
}

fn with_prior_hold() -> SharedState {
    let state = test_state();
    configure(&state, FIRST_OF_MONTH, None);
    let prior = json!({"request_id":"prior", "est_cost_nanos":QUARTER,
        "kind":"model", "agent_id":"sage"});
    assert_eq!(verdict(&state, prior, FIRST_OF_MONTH)["decision"], "allow");
    state
}

#[tokio::test]
async fn budget_saved_terms_legacy_examples_keep_their_scope_and_retry_decision() {
    for (case, expected) in [
        ("verified", "allow"),
        ("unverified", "declined"),
        ("new start", "ask"),
        ("added limit", "ask"),
        ("missing start", "ask"),
        ("null start", "ask"),
        ("null ordinary id", "ask"),
    ] {
        let state = with_prior_hold();
        let request = media_request("older-video");
        let ask = verdict(&state, request.clone(), FIRST_OF_MONTH);
        let id = ask["card_id"].as_str().unwrap();
        assert_eq!(
            ask,
            json!({"decision":"ask", "card_id":id, "rule":deciding_rule()})
        );
        assert_apps(
            &filing_for(&state, id),
            id,
            "older-video",
            CardFormat::English,
        );

        let mut context = old_context();
        if case == "missing start" {
            context["crossed_media"][0]
                .as_object_mut()
                .unwrap()
                .remove("since_ms");
        }
        if case == "null start" {
            context["crossed_media"][0]["since_ms"] = Value::Null;
        }
        if case == "null ordinary id" {
            context["crossed_ordinary"][0]["id"] = Value::Null;
        }
        install_old_context(&state, id, &context);
        assert_eq!(verdict(&state, request.clone(), FIRST_OF_MONTH), ask);
        let mut filed = filing_for(&state, id);
        if case == "null ordinary id" {
            assert_eq!(
                filed["scope"]["media"]["limits"][0]
                    .as_object_mut()
                    .unwrap()
                    .remove("id"),
                Some(Value::Null)
            );
        }
        assert_apps(&filed, id, "older-video", CardFormat::Original);

        if case == "new start" {
            configure(&state, FIRST_OF_MONTH - 1, None);
        }
        if case == "added limit" {
            configure(&state, FIRST_OF_MONTH, Some(1));
        }
        let peer = Fake::default();
        tick(&state, &peer, FIRST_OF_MONTH).await;
        assert!(state.flush_budget_mirror().unwrap());
        peer.answer(id, "answered", Some(ALLOW), case != "unverified");
        tick(&state, &peer, FIRST_OF_MONTH).await;
        assert!(state.flush_budget_mirror().unwrap());
        state.reload_budget().unwrap();

        let retry = verdict(&state, request.clone(), FIRST_OF_MONTH);
        assert_eq!(retry["decision"], expected, "{case}: {retry}");
        match expected {
            "allow" => {
                assert_eq!(retry["hold_expires_at_ms"], FIRST_OF_MONTH + 30 * 60_000);
                assert_eq!(retry.as_object().unwrap().len(), 3);
                state.with_budget_ledger(|ledger, _, _| {
                    let hold = ledger.holds.by_request("older-video").unwrap();
                    assert_eq!(retry["hold_id"], hold.hold_id());
                    assert_eq!(hold.original_estimate("older-video"), Some(MAXIMUM));
                    let terms = hold.placement_terms().unwrap();
                    assert_eq!(terms.est_cost_nanos, Some(ESTIMATE));
                    assert_eq!(terms.max_cost_nanos, Some(MAXIMUM));
                });
                assert!(state.flush_budget_mirror().unwrap());
                state.reload_budget().unwrap();
                assert_eq!(verdict(&state, request, FIRST_OF_MONTH), retry);
                let status =
                    dispatch_with_clock(&state, OP_LIMITS_STATUS, json!({}), || FIRST_OF_MONTH)
                        .unwrap();
                assert_eq!(status["media"][0]["covers"], "video");
                assert_eq!(status["media"][0]["held_nanos"], MAXIMUM);
                assert_eq!(status["media"][0]["spent_nanos"], MAXIMUM);
            }
            "declined" => assert_eq!(
                retry,
                json!({"decision":"declined", "card_id":id,
                "rule":deciding_rule(), "approval":{"elicitation_id":"el_1"}})
            ),
            _ => {
                assert_ne!(retry["card_id"], id);
                assert_eq!(retry["rule"], deciding_rule());
                let new_id = retry["card_id"].as_str().unwrap();
                let filed = filing_for(&state, new_id);
                assert_eq!(filed["require_presence"], true);
                if case == "added limit" {
                    let limits = filed["scope"]["media"]["limits"].as_array().unwrap();
                    assert_eq!(limits.len(), 2);
                    assert_eq!(limits[1]["period"], "month");
                }
                state.with_budget_ledger(|ledger, _, _| {
                    assert_eq!(ledger.cards()[id].state, "abandoned");
                    assert!(ledger.holds.by_request("older-video").is_none());
                });
            }
        }
    }
}

#[test]
fn budget_saved_terms_budgets_media_status_keeps_the_spend_breakdown() {
    let state = with_prior_hold();
    assert_eq!(
        verdict(&state, media_request("new-video"), FIRST_OF_MONTH)["decision"],
        "ask"
    );
    let status =
        dispatch_with_clock(&state, OP_LIMITS_STATUS, json!({}), || FIRST_OF_MONTH).unwrap();
    assert_eq!(
        status["media"],
        json!([{
            "rule_id":"project-video", "scope":"project", "id":"project", "covers":"video", "mode":"limit",
            "period":"once", "limit_nanos":ONE_DOLLAR, "spent_nanos":0, "since_ms":FIRST_OF_MONTH,
            "priced_nanos":0, "held_nanos":0, "estimated_nanos":0, "reached":false, "by_computer":{}
        }])
    );
}

#[test]
fn budget_saved_terms_new_rows_store_only_approval_terms() {
    let state = with_prior_hold();
    let ask = verdict(&state, media_request("new-video"), FIRST_OF_MONTH);
    let id = ask["card_id"].as_str().unwrap();
    assert_apps(
        &filing_for(&state, id),
        id,
        "new-video",
        CardFormat::English,
    );
    assert!(state.flush_budget_mirror().unwrap());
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
    assert_eq!(saved["rule"], deciding_rule());
    assert_eq!(
        saved["crossed_media"],
        json!([{
            "rule_id":"project-video", "scope":"project", "id":"project", "covers":"video",
            "period":"once", "limit_nanos":ONE_DOLLAR, "remaining_nanos":ONE_DOLLAR,
            "since_ms":FIRST_OF_MONTH
        }])
    );
    assert_eq!(
        saved["crossed_ordinary"],
        json!([{
            "scope":"overall", "period":"day", "limit_nanos":ONE_DOLLAR,
            "spent_nanos":QUARTER, "held_nanos":QUARTER, "remaining_nanos":3 * QUARTER,
            "resets_at_ms":TOMORROW
        }])
    );
}

#[tokio::test]
async fn budget_saved_terms_extra_fields_do_not_escape_or_change_approval() {
    let state = with_prior_hold();
    let request = media_request("extra-fields");
    let ask = verdict(&state, request.clone(), FIRST_OF_MONTH);
    let id = ask["card_id"].as_str().unwrap();
    let mut context = old_context();
    context["crossed_ordinary"][0]["future_status_detail"] = json!({"id":"other-project"});
    context["rule"]["by_computer"] = json!({"example": {"spent_nanos":0}});
    install_old_context(&state, id, &context);
    assert_eq!(verdict(&state, request.clone(), FIRST_OF_MONTH), ask);
    assert_apps(
        &filing_for(&state, id),
        id,
        "extra-fields",
        CardFormat::Original,
    );
    approve_once(&state, id, FIRST_OF_MONTH).await;
    assert_eq!(
        verdict(&state, request, FIRST_OF_MONTH)["decision"],
        "allow"
    );
}

#[tokio::test]
async fn budget_saved_terms_unreadable_crossings_do_not_affect_other_cards() {
    for (group, field, invalid) in [
        ("crossed_media", "remaining_nanos", Some(json!(-1))),
        ("crossed_media", "rule_id", None),
        ("crossed_ordinary", "spent_nanos", None),
        ("crossed_ordinary", "resets_at_ms", Some(Value::Null)),
    ] {
        let state = with_prior_hold();
        let damaged = media_request("broken");
        let healthy = verdict(&state, media_request("healthy"), FIRST_OF_MONTH);
        let ask = verdict(&state, damaged.clone(), FIRST_OF_MONTH);
        let id = ask["card_id"].as_str().unwrap();
        let mut context = old_context();
        if let Some(invalid) = invalid {
            context[group][0][field] = invalid;
        } else {
            context[group][0]
                .as_object_mut()
                .unwrap()
                .remove(field)
                .unwrap();
        }
        install_old_context(&state, id, &context);

        let peer = Fake::default();
        tick(&state, &peer, FIRST_OF_MONTH).await;
        let rows = peer.0.lock().unwrap();
        assert_eq!(rows.filings.len(), 1, "{group}.{field}");
        assert_eq!(rows.filings[0]["dedup_key"], healthy["card_id"]);
        drop(rows);

        let refusal = dispatch_with_clock(&state, OP_VERDICT, damaged, || FIRST_OF_MONTH);
        assert_eq!(refusal.unwrap_err().0, "internal", "{group}.{field}");
        state.with_budget_ledger(|ledger, _, _| {
            assert!(ledger.holds.by_request("broken").is_none());
        });
    }
}

#[tokio::test]
async fn budget_saved_terms_ordinary_crossing_replays_pending_and_refuse() {
    let state = with_prior_hold();
    configure(&state, FIRST_OF_MONTH, None);
    state.0.desired.write().unwrap().config.spend_limits.media = serde_json::from_value(json!([
        {"id":"project-video", "scope":{"project":"project"}, "kind":"video",
            "mode":{"limit":5, "period":"once", "since_ms":FIRST_OF_MONTH}}
    ]))
    .unwrap();
    let request = media_request("ordinary-crossing");
    let pending = verdict(&state, request.clone(), FIRST_OF_MONTH);
    let id = pending_id(&pending);
    let limit = json!({"scope":"overall", "period":"day", "limit_nanos":ONE_DOLLAR,
        "spent_nanos":QUARTER, "resets_at_ms":TOMORROW});
    assert_eq!(
        pending,
        json!({"decision":"pending", "card_id":id, "limit":limit})
    );

    let mut context = old_context();
    context["rule"] = Value::Null;
    context["rule_id"] = Value::Null;
    context["crossed_media"] = json!([]);
    install_old_context(&state, id, &context);
    assert_eq!(verdict(&state, request.clone(), FIRST_OF_MONTH), pending);
    let mut legacy_pending = pending.clone();
    legacy_pending["limit"]["held_nanos"] = json!(QUARTER);
    let ask = cortexkit_role_budget::decode_verdict_ask(&request).unwrap();
    let internal = state
        .budget_verdict(ask, "unknown", FIRST_OF_MONTH)
        .unwrap();
    assert_eq!(serde_json::to_value(internal).unwrap(), legacy_pending);

    let peer = Fake::default();
    tick(&state, &peer, FIRST_OF_MONTH).await;
    assert!(state.flush_budget_mirror().unwrap());
    peer.answer(id, "answered", Some(DENY), true);
    tick(&state, &peer, FIRST_OF_MONTH).await;
    assert!(state.flush_budget_mirror().unwrap());
    state.reload_budget().unwrap();
    assert_eq!(
        verdict(&state, request, FIRST_OF_MONTH),
        json!({"decision":"refuse", "limit":{
            "scope":"overall", "period":"day", "limit_nanos":ONE_DOLLAR, "spent_nanos":QUARTER,
            "resets_at_ms":TOMORROW
        }})
    );
}
