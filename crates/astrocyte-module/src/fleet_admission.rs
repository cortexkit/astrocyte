//! Admission for fleet reads and their single-hop computer share.

use std::collections::BTreeMap;

use serde_json::{json, Map, Value};
use subc_protocol::scope::FederatedPeerClass;

use super::{ops, refusal, HandlerOutcome, Principal, RouteBind, RouteBindRequest};
use astrocyte_module::state::SharedState;

fn is_callosum(principal: Option<&Principal>) -> bool {
    matches!(principal, Some(Principal::Reserved { module_id }) if module_id == "callosum")
}

/// Callosum checks device grants before opening a relay. When the daemon
/// supplies a device class, it must agree with Callosum's route label.
pub(super) fn paired_device(bind: &RouteBindRequest) -> Option<FederatedPeerClass> {
    if !is_callosum(bind.principal.as_ref()) {
        return None;
    }
    let (kind, id) = bind.identity.harness.split_once(':')?;
    let class = match kind {
        "fed-app" => FederatedPeerClass::App,
        "fed-phone" => FederatedPeerClass::Phone,
        _ => return None,
    };
    let peer = bind
        .scope
        .as_ref()
        .and_then(|s| s.attributes.federated.as_ref());
    (!id.is_empty() && peer.is_none_or(|p| p.peer_class == class)).then_some(class)
}

pub(super) fn refuse_device_read(method: &str, route: &RouteBind) -> Option<HandlerOutcome> {
    if !is_callosum(route.principal.as_ref()) {
        return None;
    }
    let required = match method {
        ops::OP_STEPS_SUMMARY | ops::OP_STEPS_HOSTS | ops::OP_FIRST_RECORDED
            if route.paired_device != Some(FederatedPeerClass::App) =>
        {
            "a paired desktop"
        }
        ops::OP_STEPS_CONTEXT if route.paired_device.is_none() => "a paired phone or desktop",
        _ => return None,
    };
    Some(refusal(
        "not_permitted",
        format!("{method} requires {required} on a relay"),
    ))
}

pub(super) fn is_computer_peer(bind: &RouteBindRequest) -> bool {
    is_callosum(bind.principal.as_ref())
        && bind.identity.harness.starts_with("fed-computer:")
        && bind
            .scope
            .as_ref()
            .and_then(|stamp| stamp.attributes.federated.as_ref())
            .is_some_and(|peer| peer.peer_class == FederatedPeerClass::Computer)
}

/// Whether either fact Connected Devices puts on a route says the caller is
/// another computer: the scope's `peer_class` or the `fed-computer:` harness.
/// Unlike `is_computer_peer`, one fact is enough, so a route that names a
/// computer in only one place is still confined to the share.
pub(super) fn is_from_computer(bind: &RouteBindRequest) -> bool {
    bind.identity.harness.starts_with("fed-computer:")
        || bind
            .scope
            .as_ref()
            .and_then(|stamp| stamp.attributes.federated.as_ref())
            .is_some_and(|peer| peer.peer_class == FederatedPeerClass::Computer)
}

pub(super) fn refuse_share_route(method: &str, route: &RouteBind) -> Option<HandlerOutcome> {
    (method == ops::OP_SHARE_READ && (!route.is_computer_peer || route.flow.is_some())).then(|| {
        refusal(
            "not_permitted",
            "Spending figures are shared only with paired computers outside flows".into(),
        )
    })
}

/// Another computer is offered only the spending-figures share. Connected
/// Devices exposes nothing else to it, but the Tracker refuses every other
/// operation itself, before its params are decoded, so a relay that offered
/// more could still not read the ledger, open a watch or write.
pub(super) fn refuse_computer_route(method: &str, route: &RouteBind) -> Option<HandlerOutcome> {
    (route.is_from_computer && method != ops::OP_SHARE_READ).then(|| {
        refusal(
            "not_permitted",
            format!("{method} is not served to another computer; it may read only the shared spending figures"),
        )
    })
}

pub(super) fn dispatch_share_read(state: &SharedState, params: Value) -> HandlerOutcome {
    tokio::task::block_in_place(|| ops::share_read::dispatch_routed(state, params))
}

fn requests_fleet(method: &str, params: &Value) -> bool {
    params.get("computers").and_then(Value::as_str) == Some("fleet")
        && match method {
            ops::OP_REPORT | ops::OP_QUOTA_HISTORY => true,
            // A Runs request without `v: 2` is refused for its version later.
            ops::OP_RUNS_LIST | ops::OP_RUNS_DETAIL => {
                params.get("v").and_then(Value::as_u64) == Some(2)
            }
            _ => false,
        }
}

pub(super) fn refuse_relay_fleet(
    method: &str,
    params: &Value,
    route: &RouteBind,
) -> Option<HandlerOutcome> {
    // Use the same paired phone and app admission as Runs. Peer computers must not fan out.
    (is_callosum(route.principal.as_ref())
        && !route.may_read_feed
        && requests_fleet(method, params))
    .then(|| {
        refusal(
            "not_permitted",
            "Fleet reads on relay routes are served only to paired apps and phones".into(),
        )
    })
}

pub(super) fn refuse_flow_fleet(
    method: &str,
    params: &Value,
    route: &RouteBind,
) -> Option<HandlerOutcome> {
    (route.flow.is_some() && requests_fleet(method, params)).then(|| {
        refusal(
            "not_permitted",
            "Fleet reads are not served to flow routes".into(),
        )
    })
}

pub(super) fn peer_sharing_declaration() -> BTreeMap<String, Map<String, Value>> {
    BTreeMap::from([(
        "peer-sharing/v1".into(),
        Map::from_iter([(
            "shares".into(),
            json!([{
                "id": "spending-figures",
                "label": "See this computer's spending figures for combined Analytics",
                "operations": [ops::OP_SHARE_READ],
                "peer_classes": [FederatedPeerClass::Computer]
            }]),
        )]),
    )])
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        serve_module,
        test_support::{test_state, HANG_GUARD},
        tests::{
            control_request, hello_ack, next_frame, route_frame, send, FakeDaemon, IdleRefresher,
        },
        LoopEnd, ModuleConfig, ModuleError, DEFAULT_MODULE_ID,
    };
    use std::{future::pending, sync::Arc};
    use subc_protocol::{
        manifest::validate_role_declarations_value,
        scope::{FederatedAttributes, ScopeAttributes, ScopeKind, ScopeStamp},
        session::ModuleControlRequest,
        BindIdentity, ErrorBody, Frame, FrameType, ModuleHelloAckBody, RouteTarget,
    };
    use tokio::{net::TcpStream, task::JoinHandle, time::timeout};

    mod first_recorded;
    mod phone_samples;
    mod route_bind_samples;
    mod shared_credit;

    #[tokio::test(flavor = "multi_thread")]
    async fn removed_overview_is_an_unknown_method_on_app_and_phone_routes() {
        let mut route = ServingRoute::start().await;
        let app = format!("fed-app:{PEER_FINGERPRINT}");
        let phone = format!("fed-phone:{PEER_FINGERPRINT}");
        route.bind(5, Principal::Direct, "local", None, false).await;
        route
            .bind(
                6,
                reserved("callosum"),
                &app,
                Some(FederatedPeerClass::App),
                false,
            )
            .await;
        route
            .bind(
                7,
                reserved("callosum"),
                &phone,
                Some(FederatedPeerClass::Phone),
                false,
            )
            .await;
        let params = json!({
            "timezone":"UTC", "grain":"day", "split":"model", "lists":[],
            "current":{"from_ms":4,"to_ms":5,"compare_to_ms":5},
            "previous":{"from_ms":2,"to_ms":3,"compare_to_ms":2},
        });
        for channel in [5, 6, 7] {
            let reply = route.call(channel, "spend.overview", &params).await;
            assert_refused(&reply, "unknown_method", &format!("channel {channel}"));
        }
        route.finish().await;
    }

    const LOCAL_BOX: &str = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb";
    // The peer computer's fingerprint as Connected Devices stamps it on a
    // relayed share route (from its `fleet-share-relay-v1` samples).
    const PEER_FINGERPRINT: &str = "d19bf3f082782c87b783fe7134698aef";
    const PEER_BOX: &str = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";

    struct ServingRoute {
        stream: TcpStream,
        task: JoinHandle<Result<LoopEnd, ModuleError>>,
        _daemon: FakeDaemon,
        _refresher: IdleRefresher,
    }

    impl ServingRoute {
        async fn start() -> Self {
            Self::start_with(test_state(), LOCAL_BOX).await
        }

        async fn start_with(state: SharedState, machine_id: &str) -> Self {
            let daemon = FakeDaemon::start().await;
            let config = ModuleConfig {
                connection_file_path: daemon.config.connection_file_path.clone(),
                module_id: daemon.config.module_id.clone(),
            };
            let refresher = IdleRefresher::new();
            let starter = refresher.starter();
            let state = Arc::new(state);
            let task = tokio::spawn(async move {
                serve_module(&config, state, starter, pending::<()>()).await
            });
            let (mut stream, _) = daemon.accept().await;
            let ack = hello_ack();
            let mut body: ModuleHelloAckBody = serde_json::from_slice(&ack.body).unwrap();
            body.machine_id = Some(machine_id.into());
            send(
                &mut stream,
                Frame::build(
                    ack.header.ty,
                    ack.header.flags,
                    ack.header.channel,
                    ack.header.epoch,
                    ack.header.corr,
                    serde_json::to_vec(&body).unwrap(),
                )
                .unwrap(),
            )
            .await;
            Self {
                stream,
                task,
                _daemon: daemon,
                _refresher: refresher,
            }
        }

        async fn bind(
            &mut self,
            channel: u16,
            principal: Principal,
            harness: &str,
            peer_class: Option<FederatedPeerClass>,
            flow: bool,
        ) {
            let federated = peer_class.map(|class| {
                let mut facts = FederatedAttributes::new(
                    class,
                    PEER_FINGERPRINT.into(),
                    "pair:1".into(),
                    "Paired device".into(),
                )
                .with_origin_principal(Some(reserved(
                    if class == FederatedPeerClass::Computer {
                        "astrocyte"
                    } else {
                        "prefrontal"
                    },
                )));
                if class != FederatedPeerClass::Phone {
                    facts.peer_box_id = Some(PEER_BOX.into());
                }
                facts
            });
            let scope = (federated.is_some() || flow).then(|| {
                let (owner, kind) = if federated.is_some() {
                    (reserved("callosum"), ScopeKind::Federated)
                } else {
                    (reserved("prefrontal"), ScopeKind::Worker)
                };
                ScopeStamp::new(owner, format!("scope:{channel}"), 1, kind)
                    .with_attributes(
                        ScopeAttributes::new()
                            .with_federated(federated)
                            .with_flow_id(flow.then(|| "flow-1".into())),
                    )
                    .with_owner_authorized(true)
            });
            let body = serde_json::to_vec(&ModuleControlRequest::RouteBind {
                route_channel: channel,
                epoch: 1,
                target: RouteTarget::ManagementSurface {
                    module_id: DEFAULT_MODULE_ID.into(),
                },
                identity: BindIdentity::new(harness, "session"),
                principal: Some(principal),
                consumer_capabilities: None,
                role_versions: None,
                admission_facts: None,
                scope,
                call_mode: None,
            })
            .unwrap();
            let corr = u64::from(channel);
            send(&mut self.stream, control_request(corr, body)).await;
            let reply = self.reply(0, corr).await;
            assert_eq!(reply.header.ty, FrameType::Response, "route.bind refused");
        }

        async fn reply(&mut self, channel: u16, corr: u64) -> Frame {
            timeout(HANG_GUARD, async {
                loop {
                    let frame = next_frame(&mut self.stream).await;
                    if frame.header.channel == channel && frame.header.corr == corr {
                        return frame;
                    }
                }
            })
            .await
            .expect("no reply on the request's route")
        }

        async fn raw(&mut self, channel: u16, body: &[u8]) -> Frame {
            let corr = 100;
            send(
                &mut self.stream,
                route_frame(FrameType::Request, channel, 1, corr, body.to_vec()),
            )
            .await;
            self.reply(channel, corr).await
        }

        async fn call(&mut self, channel: u16, method: &str, params: &Value) -> Frame {
            self.raw(
                channel,
                &serde_json::to_vec(&json!({"method": method, "params": params})).unwrap(),
            )
            .await
        }

        async fn finish(self) {
            drop(self.stream);
            let _ = timeout(HANG_GUARD, self.task)
                .await
                .expect("serving did not end after the test closed its connection")
                .unwrap();
        }
    }

    fn reserved(module_id: &str) -> Principal {
        Principal::Reserved {
            module_id: module_id.into(),
        }
    }

    fn assert_refused(reply: &Frame, code: &str, context: &str) {
        assert_eq!(reply.header.ty, FrameType::Error, "{context}");
        let error: ErrorBody = serde_json::from_slice(&reply.body).unwrap();
        assert_eq!(error.code, code, "{context}: {}", error.message);
    }

    fn public_reads() -> [(&'static str, Value); 4] {
        [
            (
                ops::OP_REPORT,
                json!({"grouping":[],"grain":"day","timezone":"UTC"}),
            ),
            (
                ops::OP_QUOTA_HISTORY,
                json!({"from_ms":0,"to_ms":300,"grain":"hour"}),
            ),
            (ops::OP_RUNS_LIST, json!({"v":2,"from_ms":0,"to_ms":300})),
            (
                ops::OP_RUNS_DETAIL,
                json!({"v":2,"key":{"computer":LOCAL_BOX,"kind":"run","id":{"runner":"broca","run_id":"run"}}}),
            ),
        ]
    }

    async fn assert_fleet_runs_need_v2(route: &mut ServingRoute, channel: u16) {
        for (method, mut params) in [
            (ops::OP_RUNS_LIST, json!({"from_ms":0,"to_ms":300})),
            (
                ops::OP_RUNS_DETAIL,
                json!({"key":{"kind":"session","harness":"pi","session":"fixture"}}),
            ),
        ] {
            params["computers"] = json!("fleet");
            let reply = route.call(channel, method, &params).await;
            assert_refused(&reply, "invalid_request", method);
            params["v"] = json!(1);
            let reply = route.call(channel, method, &params).await;
            assert_refused(&reply, "invalid_request", method);
        }
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn compact_reads_require_a_desktop_on_a_relay() {
        use FederatedPeerClass::{App, Phone};
        let mut route = ServingRoute::start().await;
        let app = format!("fed-app:{PEER_FINGERPRINT}");
        let phone = format!("fed-phone:{PEER_FINGERPRINT}");
        for (channel, harness, class, allowed) in [
            (5, app.as_str(), Some(App), true),
            (6, app.as_str(), None, true),
            (7, phone.as_str(), Some(Phone), false),
            (8, phone.as_str(), Some(App), false),
            (9, app.as_str(), Some(Phone), false),
            (10, "fed-app:", None, false),
        ] {
            route
                .bind(channel, reserved("callosum"), harness, class, false)
                .await;
            for (method, params) in [
                (ops::OP_STEPS_SUMMARY, json!({"sessions":["chat"]})),
                (ops::OP_STEPS_HOSTS, json!({"session":"chat"})),
            ] {
                let reply = route.call(channel, method, &params).await;
                if allowed {
                    assert_eq!(reply.header.ty, FrameType::Response);
                } else {
                    assert_refused(&reply, "not_permitted", method);
                }
            }
        }
        route.finish().await;
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn context_read_checks_the_pair_and_rejects_flow_routes() {
        use FederatedPeerClass::{App, Computer, Phone};
        let mut route = ServingRoute::start().await;
        let app = format!("fed-app:{PEER_FINGERPRINT}");
        let phone = format!("fed-phone:{PEER_FINGERPRINT}");
        let peer = format!("fed-computer:{PEER_FINGERPRINT}");
        let relay = || reserved("callosum");
        let refused = Some("not_permitted");
        for (channel, principal, harness, class, flow, error) in [
            (5, Principal::Direct, "local", None, false, None),
            (6, relay(), &app, Some(App), false, None),
            (7, relay(), &phone, Some(Phone), false, None),
            (8, relay(), &phone, None, false, None),
            (9, relay(), &phone, Some(App), false, refused),
            (10, relay(), &app, Some(Phone), false, refused),
            (11, relay(), "fed-phone:", None, false, refused),
            (12, relay(), &peer, Some(Computer), false, refused),
            (13, reserved("prefrontal"), &app, None, false, refused),
            (
                14,
                relay(),
                &app,
                Some(App),
                true,
                Some("flow_scopes_unsupported"),
            ),
            (15, relay(), "fed-sim:simulator", None, false, refused),
        ] {
            route.bind(channel, principal, harness, class, flow).await;
            let reply = route
                .call(
                    channel,
                    ops::OP_STEPS_CONTEXT,
                    &json!({"harness":"pi","session":"chat"}),
                )
                .await;
            if let Some(code) = error {
                assert_refused(&reply, code, harness);
            } else {
                assert_eq!(reply.header.ty, FrameType::Response);
                let body: Value = serde_json::from_slice(&reply.body).unwrap();
                assert_eq!(body["result"]["steps"], json!([]));
                assert!(body["result"]["through"]
                    .as_str()
                    .is_some_and(|s| !s.is_empty()));
            }
        }
        route.finish().await;
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn share_read_requires_a_computer_peer_before_decoding() {
        use FederatedPeerClass::{App, Computer, Phone};

        let mut route = ServingRoute::start().await;
        let computer = format!("fed-computer:{PEER_FINGERPRINT}");
        let app = format!("fed-app:{PEER_FINGERPRINT}");
        let phone = format!("fed-phone:{PEER_FINGERPRINT}");
        let part = json!({"v":1,"part":"quota","from_ms":0,"to_ms":300,"grain":"hour"});
        let duplicate_params = br#"{"method":"spend.share.read","params":{"v":1,"v":1}}"#;
        for (channel, principal, harness, class, flow) in [
            (5, reserved("callosum"), phone.as_str(), Some(Phone), false),
            (6, reserved("callosum"), app.as_str(), Some(App), false),
            (7, reserved("prefrontal"), &computer, Some(Computer), false),
            (8, reserved("callosum"), &app, Some(Computer), false),
            (9, reserved("callosum"), &computer, Some(App), false),
            (10, reserved("callosum"), &computer, None, false),
            (11, reserved("callosum"), &computer, Some(Computer), true),
            (12, Principal::Direct, "local", None, false),
        ] {
            let context = format!("{principal:?} {harness} class {class:?} flow {flow}");
            route.bind(channel, principal, harness, class, flow).await;
            let reply = route.call(channel, ops::OP_SHARE_READ, &part).await;
            assert_refused(&reply, "not_permitted", &context);
            let reply = route.raw(channel, duplicate_params).await;
            assert_refused(&reply, "not_permitted", &context);
        }

        route
            .bind(13, reserved("callosum"), &computer, Some(Computer), false)
            .await;
        let reply = route.call(13, ops::OP_SHARE_READ, &part).await;
        assert_eq!(reply.header.ty, FrameType::Response);
        let body: Value = serde_json::from_slice(&reply.body).unwrap();
        assert_eq!(
            body,
            json!({"result":{"windows":[],"earliest_sample_ms":null}})
        );
        for computers in ["this", "fleet"] {
            let mut wrong = part.clone();
            wrong["computers"] = json!(computers);
            let reply = route.call(13, ops::OP_SHARE_READ, &wrong).await;
            assert_refused(
                &reply,
                "malformed",
                "a share part cannot itself select computers",
            );
        }
        route.finish().await;
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn fleet_reads_are_refused_on_computer_and_other_relay_routes() {
        let mut route = ServingRoute::start().await;
        for (channel, peer, class) in [
            (5, "computer", Some(FederatedPeerClass::Computer)),
            (6, "sim", None),
        ] {
            route
                .bind(
                    channel,
                    reserved("callosum"),
                    &format!("fed-{peer}:{PEER_FINGERPRINT}"),
                    class,
                    false,
                )
                .await;
            for (method, mut params) in public_reads() {
                params["computers"] = json!("fleet");
                let reply = route.call(channel, method, &params).await;
                assert_refused(&reply, "not_permitted", &format!("{peer}: {method}"));
            }
        }
        route.finish().await;
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn flow_operations_keep_flow_and_runs_principal_precedence() {
        let mut route = ServingRoute::start().await;
        route.bind(5, Principal::Direct, "local", None, true).await;
        route
            .bind(
                7,
                reserved("callosum"),
                &format!("fed-phone:{PEER_FINGERPRINT}"),
                Some(FederatedPeerClass::Phone),
                true,
            )
            .await;
        for channel in [5, 7] {
            for (method, mut params) in public_reads() {
                params["computers"] = json!("fleet");
                let reply = route.call(channel, method, &params).await;
                let code = if method == ops::OP_QUOTA_HISTORY {
                    "flow_scopes_unsupported"
                } else {
                    "not_permitted"
                };
                assert_refused(&reply, code, method);
            }
        }
        assert_fleet_runs_need_v2(&mut route, 5).await;

        let mut params = json!({"v":2,"from_ms":0,"to_ms":300});
        let absent = route.call(5, ops::OP_RUNS_LIST, &params).await;
        params["computers"] = json!("this");
        let this = route.call(5, ops::OP_RUNS_LIST, &params).await;
        assert_eq!(this.header.ty, FrameType::Response);
        assert_eq!(this.body, absent.body);

        route
            .bind(6, reserved("prefrontal"), "worker", None, true)
            .await;
        params["computers"] = json!("fleet");
        let reply = route.call(6, ops::OP_RUNS_LIST, &params).await;
        assert_refused(
            &reply,
            "not_permitted",
            "the Runs principal gate runs first",
        );
        let error: ErrorBody = serde_json::from_slice(&reply.body).unwrap();
        assert!(error.message.contains("only to local apps"), "{error:?}");
        route.finish().await;
    }

    #[test]
    fn manifest_declares_the_computer_only_spending_figures_share() {
        let wire = serde_json::to_value(crate::manifest(DEFAULT_MODULE_ID)).unwrap();
        let declarations = &wire["role_declarations"];
        validate_role_declarations_value(Some(declarations)).unwrap();
        assert_eq!(
            declarations,
            &json!({"peer-sharing/v1":{"shares":[{
                "id":"spending-figures",
                "label":"See this computer's spending figures for combined Analytics",
                "operations":["spend.share.read"],
                "peer_classes":["computer"]
            }]}})
        );
        assert!(
            wire["provider_declarations"]["callosum"]["phone_operations"]
                .as_array()
                .unwrap()
                .iter()
                .all(|operation| operation["name"] != "spend.share.read")
        );
    }
}
