use super::*;
use astrocyte_core::budget_holds::store::{load_cards, load_holds, BudgetCard};

const MACHINE: &str = "00000000000000000000000000000001";
const BROCA: u16 = 5;
const THALAMUS: u16 = 6;
const ROUTING: u16 = 7;

struct Routes {
    stream: TcpStream,
    serving: tokio::task::JoinHandle<Result<(), SubcModuleError>>,
    corr: u64,
}

impl Routes {
    async fn open(state: &Arc<SharedState>) -> Self {
        state.enable_budget_test_peer();
        astrocyte_module::hydrate_startup(state);
        let daemon = FakeDaemon::start().await;
        let handler = AstrocyteHandler {
            confirmation_required: false,
            module_id: DEFAULT_MODULE_ID.into(),
            state: Arc::clone(state),
            routes: RouteBinds::default(),
            connection_end: Arc::new(Mutex::new(None)),
            subscriptions_stopping: tokio::sync::watch::channel(false).0,
            shutdown: None,
        };
        // Drive the real routes but poll the synthetic consent peer explicitly.
        let config_path = daemon.config.connection_file_path.clone();
        let serving = tokio::spawn(async move {
            ServeOptions::default()
                .serve_with(&config_path, manifest(DEFAULT_MODULE_ID), handler)
                .await
        });
        let (mut stream, hello) = daemon.accept().await;
        assert!(hello
            .manifest
            .capabilities
            .unwrap()
            .provides
            .iter()
            .any(|cap| { cap == cortexkit_role_budget::BUDGET_RUN_APPROVAL_CAPABILITY }));
        let mut ack: ModuleHelloAckBody = serde_json::from_slice(&hello_ack().body).unwrap();
        ack.machine_id = Some(MACHINE.into());
        send(
            &mut stream,
            Frame::build(
                FrameType::HelloAck,
                Flags::new(false, Priority::Passive, false),
                0,
                0,
                1,
                serde_json::to_vec(&ack).unwrap(),
            )
            .unwrap(),
        )
        .await;
        for (channel, module, harness) in [
            (BROCA, "broca", "thalamus-harness"),
            (THALAMUS, "thalamus-harness", "broca"),
            (ROUTING, "striatum", "broca"),
        ] {
            bind_as(
                &mut stream,
                channel,
                u64::from(channel),
                Principal::Reserved {
                    module_id: module.into(),
                },
                harness,
            )
            .await;
        }
        Self {
            stream,
            serving,
            corr: 10,
        }
    }

    async fn send(&mut self, channel: u16, method: &str, params: Value) -> u64 {
        self.corr += 1;
        send(
            &mut self.stream,
            request_frame(channel, self.corr, method, params),
        )
        .await;
        self.corr
    }

    async fn call(&mut self, channel: u16, method: &str, params: Value) -> Value {
        let corr = self.send(channel, method, params).await;
        answer_of(&frame_for(&mut self.stream, channel, corr).await)
    }

    async fn verdict(&mut self, channel: u16, params: Value) -> Value {
        self.call(channel, ops::OP_VERDICT, params).await
    }

    async fn race(&mut self, a: (u16, Value), b: (u16, Value)) -> (Value, Value) {
        let a_corr = self.send(a.0, ops::OP_VERDICT, a.1).await;
        let b_corr = self.send(b.0, ops::OP_VERDICT, b.1).await;
        let mut replies = [None, None];
        while replies.iter().any(Option::is_none) {
            let frame = next_frame(&mut self.stream).await;
            let reply = match (frame.header.channel, frame.header.corr) {
                key if key == (a.0, a_corr) => &mut replies[0],
                key if key == (b.0, b_corr) => &mut replies[1],
                _ => continue,
            };
            assert!(reply.replace(answer_of(&frame)).is_none());
        }
        let [a, b] = replies;
        (a.unwrap(), b.unwrap())
    }

    async fn close(self) {
        drop(self.stream);
        tokio::time::timeout(HANG_GUARD, self.serving)
            .await
            .expect("the served routes did not close at EOF")
            .unwrap()
            .unwrap();
    }
}

fn step(id: &str, quote: u64, hold: Option<&str>) -> Value {
    let mut params = json!({"request_id":id, "kind":"model", "est_cost_nanos":quote,
        "credential_id":"a", "run_id":"opaque run id"});
    if let Some(hold) = hold {
        params["hold_id"] = json!(hold);
    }
    params
}

fn stored_card(state: &SharedState, id: &str) -> BudgetCard {
    state
        .with_conn(|conn| load_cards(conn).map_err(|error| error.to_string()))
        .unwrap()
        .into_iter()
        .find(|card| card.card_id == id)
        .unwrap()
}

async fn approve(state: &SharedState, id: &str) {
    const ELICITATION: &str = "el_run_test";
    let filed = Mutex::new(None);
    state
        .poll_budget_test_peer(id, |method, params| match method {
            "consent.answers" => json!({"records":[]}),
            "consent.request" => {
                assert_eq!(params["dedup_key"], id);
                assert_eq!(params["requester_ref"], id);
                let choices: Vec<_> = params["options"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .map(|option| option["id"].as_str().unwrap())
                    .collect();
                assert_eq!(choices, ["allow_run", "deny"]);
                assert!(filed.lock().unwrap().replace(params).is_none());
                json!({"elicitation_id":ELICITATION})
            }
            _ => panic!("unexpected call while filing: {method}"),
        })
        .await;
    assert!(filed.into_inner().unwrap().is_some());
    state
        .poll_budget_test_peer(id, |method, params| {
            assert_eq!(method, "consent.get");
            assert_eq!(params, json!({"elicitation_id":ELICITATION}));
            json!({"elicitation_id":ELICITATION, "requester_ref":id, "kind":"consent",
            "state":"answered", "answered_choice_id":"allow_run", "presence":"verified"})
        })
        .await;
    let answer = stored_card(state, id);
    assert_eq!(answer.state, "approved");
    assert_eq!(answer.elicitation_id.as_deref(), Some(ELICITATION));
    assert!(answer.first_use().is_none());
}

fn configured_store(path: &str) -> Arc<SharedState> {
    let state = open_state_at_store(path).unwrap();
    managed_settings::apply(
        &state,
        json!({
            "spend_limits":{"overall":{"month_usd":5}, "at_limit":"card"}
        }),
    )
    .unwrap();
    state
}

fn hold_id(reply: &Value) -> &str {
    assert_eq!(reply["decision"], "allow", "{reply}");
    assert!(reply.get("approval").is_none());
    reply["hold_id"].as_str().unwrap()
}

fn assert_no_card_refusal(reply: &Value) {
    assert_eq!(reply["decision"], "refuse", "{reply}");
    assert_eq!(reply["limit"]["scope"], "overall");
    assert!(reply.get("card_id").is_none());
    assert!(reply.get("elicitation_id").is_none());
    assert!(reply["limit"].get("held_nanos").is_none());
}

#[tokio::test(flavor = "multi_thread")]
async fn budget_run_approval_serves_concurrent_questions_claims_and_pause_retries() {
    for runner in [BROCA, THALAMUS] {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("budget.db");
        let path = path.to_str().unwrap();
        let state = configured_store(path);
        let mut routes = Routes::open(&state).await;
        let placed = routes
            .verdict(
                ROUTING,
                json!({"request_id":"placement", "kind":"model",
            "est_cost_nanos":4_900_000_000_u64, "credential_id":"a", "strict_placement":true}),
            )
            .await;
        let hold = hold_id(&placed);
        let unpriced = json!({"request_id":"unpriced", "kind":"model", "hold_id":hold,
            "credential_id":"a", "run_id":"opaque run id", "card":"never"});
        let unpriced = routes.verdict(runner, unpriced).await;
        assert_eq!(hold_id(&unpriced), hold);
        let a = step("step-a", 200_000_000, Some(hold));
        let mut b = step("step-b", 200_000_000, Some(hold));
        b["credential_id"] = json!("b");
        let (ar, br) = routes.race((runner, a.clone()), (runner, b.clone())).await;
        let (pending, blocked, ask, second) = if ar["decision"] == "pending" {
            (ar, br, a, b)
        } else {
            (br, ar, b, a)
        };
        assert_eq!(pending["decision"], "pending");
        assert_no_card_refusal(&blocked);
        let id = pending["card_id"].as_str().unwrap();
        approve(&state, id).await;
        let saved = stored_card(&state, id);
        assert_eq!(saved.counted_nanos, 4_900_000_000);
        assert_eq!(saved.estimated_nanos, 200_000_000);
        let question = saved.filing_request.as_ref().unwrap().run.as_ref().unwrap();
        assert_eq!(question.extra_nanos, 2_000_000_000);
        assert_eq!(question.projected_nanos, 5_100_000_000);
        assert_eq!(
            saved.filing_request.as_ref().unwrap().spender_module,
            if runner == BROCA {
                "broca"
            } else {
                "thalamus-harness"
            }
        );
        assert_no_card_refusal(&routes.verdict(runner, second).await);
        routes.close().await;
        state.close_budget_ledger(true).unwrap();
        drop(state);

        let state = open_state_at_store(path).unwrap();
        assert_eq!(stored_card(&state, id), saved);
        let mut routes = Routes::open(&state).await;
        if runner == BROCA {
            let located = routes
                .verdict(
                    runner,
                    json!({"request_id":"placement", "kind":"model",
                "est_cost_nanos":0, "card":"never"}),
                )
                .await;
            assert_eq!(located, unpriced);
        }
        let (claim, replay) = routes
            .race((runner, ask.clone()), (runner, ask.clone()))
            .await;
        assert_eq!(hold_id(&claim), hold);
        assert_eq!(claim, replay);

        let mut exact = step("exact", 1_900_000_000, Some(hold));
        exact["credential_id"] = ask["credential_id"].clone();
        exact["card"] = json!("never");
        assert_eq!(hold_id(&routes.verdict(runner, exact.clone()).await), hold);
        let mut excess = exact;
        excess["request_id"] = json!("excess");
        excess["est_cost_nanos"] = json!(1);
        assert_no_card_refusal(&routes.verdict(runner, excess).await);
        routes.close().await;
        state.close_budget_ledger(true).unwrap();
        drop(state);

        let state = open_state_at_store(path).unwrap();
        let retired = stored_card(&state, id);
        assert_eq!(retired.state, "abandoned");
        assert!(retired.first_use().is_some());
        assert_eq!(retired.estimated_nanos, saved.estimated_nanos);
        assert_eq!(retired.counted_nanos, saved.counted_nanos);
        let holds = state
            .with_conn(|conn| load_holds(conn).map_err(|error| error.to_string()))
            .unwrap();
        let original = holds.by_hold_id(hold).unwrap();
        assert_eq!(original.original_estimate("placement"), Some(4_900_000_000));
        assert_eq!(
            original.original_estimate(ask["request_id"].as_str().unwrap()),
            Some(200_000_000)
        );
        assert_eq!(original.original_estimate("exact"), Some(1_900_000_000));
        assert!(holds.by_increment("excess").is_none());
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn budget_run_approval_serves_terminal_release_only_for_the_attested_runner() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("budget.db");
    let path = path.to_str().unwrap();
    let state = configured_store(path);
    let mut routes = Routes::open(&state).await;
    let mut ask = step("first", 5_100_000_000, None);
    ask["agent_id"] = json!("owner");
    let pending = routes.verdict(BROCA, ask.clone()).await;
    assert_eq!(pending["decision"], "pending");
    let id = pending["card_id"].as_str().unwrap();
    approve(&state, id).await;
    let taken = routes.verdict(BROCA, ask).await;
    let hold = hold_id(&taken);

    let fake_end = json!({"hold_id":"not-a-hold", "ended_run_id":"opaque run id"});
    for channel in [THALAMUS, ROUTING] {
        assert_eq!(
            routes
                .call(channel, ops::OP_BUDGET_RELEASE, fake_end.clone())
                .await,
            json!({"released":false})
        );
    }
    let malformed = routes
        .send(
            BROCA,
            ops::OP_BUDGET_RELEASE,
            json!({"hold_id":hold, "ended_run_id":null}),
        )
        .await;
    let reply = frame_for(&mut routes.stream, BROCA, malformed).await;
    assert_eq!(refusal_code_of(&reply), "malformed");
    let refusal: ErrorBody = serde_json::from_slice(&reply.body).unwrap();
    assert_eq!(refusal.detail, Some(json!({"field":"ended_run_id"})));

    let mut bad_owner = step("wrong-owner", 1, Some(hold));
    bad_owner["agent_id"] = json!("different-owner");
    bad_owner["card"] = json!("never");
    assert_no_card_refusal(&routes.verdict(BROCA, bad_owner.clone()).await);
    bad_owner.as_object_mut().unwrap().remove("agent_id");
    assert_no_card_refusal(&routes.verdict(ROUTING, bad_owner).await);

    let mut reuse = step("reuse", 1, Some(hold));
    reuse["card"] = json!("never");
    assert_eq!(hold_id(&routes.verdict(BROCA, reuse).await), hold);
    let held_again = routes.verdict(BROCA, step("reuse", 1, Some(hold))).await;
    assert_eq!(hold_id(&held_again), hold);
    assert_eq!(
        routes.call(BROCA, ops::OP_BUDGET_RELEASE, fake_end).await,
        json!({"released":false})
    );
    let mut after = step("after-end", 1, Some(hold));
    after["card"] = json!("never");
    assert_no_card_refusal(&routes.verdict(BROCA, after.clone()).await);
    routes.close().await;
    state.close_budget_ledger(true).unwrap();
    drop(state);

    let state = open_state_at_store(path).unwrap();
    assert_eq!(stored_card(&state, id).state, "abandoned");
    let holds = state
        .with_conn(|conn| load_holds(conn).map_err(|error| error.to_string()))
        .unwrap();
    assert!(!holds.by_hold_id(hold).unwrap().is_released());
    assert_eq!(
        holds.by_hold_id(hold).unwrap().original_estimate("reuse"),
        Some(1)
    );
    assert!(holds.by_increment("after-end").is_none());
    let mut routes = Routes::open(&state).await;
    assert_no_card_refusal(&routes.verdict(BROCA, after).await);
    routes.close().await;
}
