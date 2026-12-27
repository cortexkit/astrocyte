use super::{fixture::*, parity::*, *};

#[derive(Clone, Copy, Debug)]
enum ReplyMode {
    Unchanged,
    MissingEnvelopeMember,
    PlainPart,
    DamagedBody,
    ExtraEnvelopeMember,
    Array,
    Omit(usize),
    ExtraSlot,
    RepeatSlot,
    ReorderSlots,
    Selection,
    Origin,
    Clock,
    Span,
    StartEdge,
    EndEdge,
    MissingKey,
    ExtraKeyOnCompare,
    RepeatRow,
    RepeatTotal,
    Date,
    MissingCoverage,
    UnexpectedCoverage,
    Record,
    Period,
    PartWeight,
    RowWeight,
    UnrenderableTotal,
    OlderBuild,
    Oversized,
    EmptyUsage,
}

impl ReplyMode {
    fn overview(self, mut reply: Value) -> Reply {
        let response = match self {
            Self::MissingEnvelopeMember => json!({}),
            Self::PlainPart => serde_json::to_value(unpack(&reply)).unwrap(),
            Self::DamagedBody => {
                let encoded = reply["overview_v1"].as_str().unwrap();
                json!({"overview_v1":format!("!{encoded}")})
            }
            Self::ExtraEnvelopeMember => {
                reply["now_ms"] = json!(NOW);
                reply
            }
            Self::Array => json!([reply["overview_v1"]]),
            Self::OlderBuild => {
                return Reply::Refusal("malformed", "share_part_unsupported: unknown part")
            }
            Self::Oversized => return oversized(),
            Self::EmptyUsage => unreachable!("only the ordinary controls change allowance usage"),
            _ => self.change_parts(reply),
        };
        Reply::Result(response)
    }

    fn change_parts(self, reply: Value) -> Value {
        let mut response = serde_json::to_value(unpack(&reply)).unwrap();
        let report = |slot| format!("/reports/{slot}/report");
        match self {
            Self::Omit(index) => {
                response["reports"].as_array_mut().unwrap().remove(index);
            }
            Self::ExtraSlot => {
                let mut extra = response["reports"][3].clone();
                extra["slot"] = json!("harness");
                response["reports"].as_array_mut().unwrap().push(extra);
            }
            Self::RepeatSlot => response["reports"][1] = response["reports"][0].clone(),
            Self::ReorderSlots => response["reports"].as_array_mut().unwrap().swap(0, 1),
            Self::Selection => response["selection"]["lists"] = json!(["model", "provider"]),
            Self::Origin => response["selection"]["where"]["origin"] = json!(["unmanaged"]),
            Self::Clock => response["now_ms"] = json!(NOW - 1),
            Self::Span => bump(&mut response["reports"][4]["report"]["fee_span"]["end_ms"]),
            Self::StartEdge => {
                bump(&mut response["reports"][0]["report"]["rows"][0]["bucket_start_ms"])
            }
            Self::EndEdge => {
                bump(&mut response["reports"][4]["report"]["rows"][0]["bucket_end_ms"])
            }
            Self::MissingKey => remove(&mut response["reports"][0]["report"]["rows"][0], "alfonso"),
            Self::ExtraKeyOnCompare => {
                response["reports"][2]["report"]["rows"][0]["model"] = Value::Null
            }
            Self::RepeatRow => repeat(&mut response["reports"][4]["report"]["rows"]),
            Self::RepeatTotal => repeat(&mut response["reports"][4]["report"]["totals"]),
            Self::Date => bump(&mut response["reports"][4]["report"]["first_recorded_ms"]),
            Self::MissingCoverage => remove(
                &mut response["reports"][0]["report"],
                "attribution_coverage",
            ),
            Self::UnexpectedCoverage => {
                response["reports"][2]["report"]["attribution_coverage"] =
                    json!({"attributed_calls":0, "unattributed_calls":0})
            }
            Self::Record => replace(
                &mut response,
                &format!("{}/records/0/identity", report(0)),
                json!("not-the-plan-key"),
            ),
            Self::Period => replace(
                &mut response,
                &format!("{}/records/0/period", report(0)),
                json!("fortnight"),
            ),
            Self::PartWeight => replace(
                &mut response,
                &format!("{}/weights/0/numerator", report(0)),
                json!("-1"),
            ),
            Self::RowWeight => {
                let rows = response["reports"][0]["report"]["rows"]
                    .as_array_mut()
                    .unwrap();
                let weighted = rows
                    .iter_mut()
                    .find(|row| !row["weights"].as_array().unwrap().is_empty())
                    .unwrap();
                replace(weighted, "/weights/0/numerator", json!("-1"));
            }
            Self::UnrenderableTotal => replace(
                &mut response,
                &format!("{}/totals/0/list_value/numerator", report(0)),
                json!(i128::MAX.to_string()),
            ),
            Self::Unchanged => {
                let provider_rows = response["reports"][3]["report"]["rows"].as_array().unwrap();
                for day in [CURRENT, CURRENT + DAY] {
                    assert!(provider_rows.iter().any(|row| row["bucket_start_ms"] == day
                        && row["provider"] == "anthropic"
                        && row["currency"] == "USD"));
                }
                return reply;
            }
            _ => unreachable!("{self:?} does not change the report parts"),
        }
        let part = serde_json::from_value(response).unwrap();
        pack(&part)
    }
}

fn bump(value: &mut Value) {
    *value = json!(value.as_i64().unwrap() + 1);
}

fn replace(value: &mut Value, pointer: &str, with: Value) {
    *value
        .pointer_mut(pointer)
        .unwrap_or_else(|| panic!("missing fixture field {pointer}")) = with;
}

fn remove(value: &mut Value, field: &str) {
    value.as_object_mut().unwrap().remove(field).unwrap();
}

fn repeat(value: &mut Value) {
    let entries = value.as_array_mut().unwrap();
    entries.push(entries[0].clone());
}

fn oversized() -> Reply {
    use subc_client_rs::HandlerOutcome;

    // The encoder caps its output below the route limit, so supply an oversized wire result.
    let response = json!({"overview_v1":"A".repeat(subc_protocol::MAX_DELIVERED_FRAME_LEN)});
    let method = ops::OP_SHARE_READ;
    let outcome = crate::route_reply::finish(
        method,
        crate::route_reply::from_dispatch(method, Ok(response)),
    );
    let HandlerOutcome::ErrorWithDetail {
        code,
        message,
        detail,
    } = outcome
    else {
        panic!("oversized overview share must be refused");
    };
    assert_eq!(code, "reply_too_large");
    assert!(detail["reply_bytes"].as_u64().unwrap() > detail["limit_bytes"].as_u64().unwrap());
    Reply::RoutedError(subc_protocol::ErrorBody::new(code, message).with_detail(detail))
}

#[test]
fn overview_fleet_keeps_healthy_computers_when_a_compact_reply_is_invalid() {
    let local = state(LOCAL);
    let peer = state(OWNER);
    let healthy = state(OTHER);
    seed(&peer, false);
    allowance_vectors::seed_metered(&healthy, false, 3_000_000, "broca");

    let mode = Arc::new(Mutex::new(ReplyMode::MissingEnvelopeMember));
    let setting = mode.clone();
    let daemon = Daemon::start(move |target, call| {
        let peer = peer.clone();
        let healthy = healthy.clone();
        let mode = *setting.lock().unwrap();
        async move {
            if open(&call) {
                return Reply::Invalid;
            }
            if target == "callosum" {
                return roster(vec![
                    computer(OWNER, "owner", json!("Peer"), true, true),
                    computer(OTHER, "healthy", json!("Healthy"), true, true),
                ]);
            }
            let params = call["params"].clone();
            assert_eq!(params["part"], "overview");
            match target.as_str() {
                "fed:owner:astrocyte" => mode.overview(serve(peer, params).await),
                "fed:healthy:astrocyte" => Reply::Result(serve(healthy, params).await),
                _ => panic!("unexpected target {target}"),
            }
        }
    });
    daemon.install(&local);

    for bad_reply in [
        ReplyMode::MissingEnvelopeMember,
        ReplyMode::PlainPart,
        ReplyMode::DamagedBody,
        ReplyMode::ExtraEnvelopeMember,
        ReplyMode::Array,
        ReplyMode::Selection,
        ReplyMode::Clock,
    ] {
        *mode.lock().unwrap() = bad_reply;
        let reply = read(&local, params()).unwrap();
        assert_eq!(
            reply["computers"],
            json!([
                {"computer":LOCAL,"name":null,"included":true},
                {"computer":OWNER,"name":"Peer","included":false,"reason":"error"},
                {"computer":OTHER,"name":"Healthy","included":true}
            ]),
            "{bad_reply:?}"
        );
        assert_eq!(
            reply["current"]["rows"][0]["events_total"], 1,
            "{bad_reply:?}"
        );
        assert_eq!(
            reply["current"]["totals"][0]["total_nanos"], 3_000_000,
            "{bad_reply:?}"
        );
    }
}

#[test]
fn overview_fleet_excludes_the_whole_peer_after_a_bad_share_and_keeps_its_allowance_usage() {
    let local = state(LOCAL);
    let peer = state(OWNER);
    seed_computers(&local, Some("0.01"), &["local"], false);
    seed_computers(&peer, None, &["peer"], false);
    record_synced_usage(&local);

    let mode = Arc::new(Mutex::new(ReplyMode::Unchanged));
    let setting = mode.clone();
    let empty = state(OTHER);
    let daemon = Daemon::start(move |target, call| {
        let peer = peer.clone();
        let empty = empty.clone();
        let mode = *setting.lock().unwrap();
        async move {
            if open(&call) {
                return Reply::Invalid;
            }
            if target == "callosum" {
                return peer_roster();
            }
            assert_eq!(target, "fed:owner:astrocyte");
            let params = call["params"].clone();
            match params["part"].as_str().unwrap() {
                "report" => Reply::Refusal("internal", "ordinary report share refused"),
                "overview" => mode.overview(serve(peer, params).await),
                "allowance_usage" => Reply::Result(
                    serve(
                        if matches!(mode, ReplyMode::EmptyUsage) {
                            empty
                        } else {
                            peer
                        },
                        params,
                    )
                    .await,
                ),
                part => panic!("unexpected share part {part}"),
            }
        }
    });
    daemon.install(&local);
    let input = selection("alfonso");
    let control = Ordinary::read(&local, &input);
    assert_eq!(
        currency_total(&control.current, "USD")["allowance_credit"]["nanos"],
        5_000_000
    );

    // If even a complete live usage answer were discarded, local credit would
    // differ. A complete answer with no usage takes precedence over the last
    // synchronized allowance usage.
    *mode.lock().unwrap() = ReplyMode::EmptyUsage;
    let without_usage = Ordinary::read(&local, &input);
    assert_eq!(
        currency_total(&without_usage.current, "USD")["allowance_credit"]["nanos"],
        6_000_000
    );

    *mode.lock().unwrap() = ReplyMode::Unchanged;
    let included = read(&local, input.clone()).unwrap();
    assert_eq!(remote_entry(&included)["included"], true);
    assert_eq!(included["first_recorded_ms"], NOVEMBER + HOUR);
    assert!(included["current"]["rows"]
        .as_array()
        .unwrap()
        .iter()
        .any(|row| row.get("alfonso") == Some(&Value::Null) && row["currency"] == "EUR"));
    assert!(included["current"]["rows"]
        .as_array()
        .unwrap()
        .iter()
        .any(|row| row["events_total"] == 6 && row["currency"] == "USD"));
    assert_ne!(
        included["current"]["attribution_coverage"],
        control.current["attribution_coverage"]
    );

    // The local computer's $0.006 shares a $0.01 allowance equally with this
    // peer. Spending $0.005 before the window leaves a local-only ledger the
    // same net rows as the ordinary fleet read, without needing a peer to rank changes.
    let local_control = state(LOCAL);
    seed_computers(&local_control, Some("0.01"), &["local"], false);
    seed_prior_usage(&local_control);
    let comparison = control.comparisons(&local_control, &input);
    for (mutation, reason) in [
        (ReplyMode::Omit(1), "error"),
        (ReplyMode::Omit(2), "error"),
        (ReplyMode::ExtraSlot, "error"),
        (ReplyMode::RepeatSlot, "error"),
        (ReplyMode::ReorderSlots, "error"),
        (ReplyMode::Selection, "error"),
        (ReplyMode::Origin, "error"),
        (ReplyMode::Clock, "error"),
        (ReplyMode::Span, "error"),
        (ReplyMode::StartEdge, "error"),
        (ReplyMode::EndEdge, "error"),
        (ReplyMode::MissingKey, "error"),
        (ReplyMode::ExtraKeyOnCompare, "error"),
        (ReplyMode::RepeatRow, "error"),
        (ReplyMode::RepeatTotal, "error"),
        (ReplyMode::Date, "error"),
        (ReplyMode::MissingCoverage, "error"),
        (ReplyMode::UnexpectedCoverage, "error"),
        (ReplyMode::Record, "error"),
        (ReplyMode::Period, "error"),
        (ReplyMode::PartWeight, "error"),
        (ReplyMode::RowWeight, "error"),
        (ReplyMode::UnrenderableTotal, "error"),
        (ReplyMode::OlderBuild, "older_build"),
        (ReplyMode::Oversized, "error"),
    ] {
        *mode.lock().unwrap() = mutation;
        let actual =
            read(&local, input.clone()).unwrap_or_else(|err| panic!("{mutation:?}: {err:?}"));
        assert_eq!(
            actual["computers"],
            json!([
                {"computer":LOCAL,"name":null,"included":true},
                {"computer":OWNER,"name":"Peer","included":false,"reason":reason}
            ]),
            "{mutation:?}"
        );
        control.check(&actual, "alfonso");
        assert_eq!(actual["changes"], comparison["changes"], "{mutation:?}");
    }
}
