use super::*;

fn request(computer: &str, run: &str) -> Value {
    let mut params = detail(computer, run);
    params.as_object_mut().unwrap().remove("limit");
    params["view"] = json!("summary");
    params
}

#[test]
fn runs_summary_fleet_uses_only_the_chosen_owner_and_keeps_old_refusals() {
    let peer = state(OWNER);
    seed_run(&peer, "peer-run", 20);
    let daemon = Daemon::start(move |target, message| {
        let peer = peer.clone();
        async move {
            if open(&message) {
                return Reply::Invalid;
            }
            if target == "callosum" {
                return roster(vec![
                    computer(OWNER, "owner", json!("Owner"), true, true),
                    computer(OTHER, "other", json!("Other"), true, true),
                ]);
            }
            assert_eq!(target, "fed:owner:astrocyte");
            assert_eq!(message["method"], ops::OP_SHARE_READ);
            let params = message["params"].clone();
            assert_eq!(params["part"], "runs_detail");
            assert_eq!(params["view"], "summary");
            assert!(params.get("limit").is_none());
            assert!(params.get("after").is_none());
            match params["key"]["id"]["run_id"].as_str().unwrap() {
                "gone" => Reply::Refusal("not_found", "owner says no such run"),
                "older" => Reply::Refusal("unknown_method", "owner predates Runs"),
                _ => dispatch_share_read(&peer, params).into(),
            }
        }
    });
    let local = state(LOCAL);
    seed_run(&local, "local-run", 30);
    daemon.install(&local);
    let own = run(&local, ops::OP_RUNS_DETAIL, request(LOCAL, "local-run")).unwrap();
    assert_eq!(daemon.requests().len(), 1, "local owner only needs roster");
    let remote = run(&local, ops::OP_RUNS_DETAIL, request(OWNER, "peer-run")).unwrap();
    assert_eq!(
        daemon.requests().len(),
        2,
        "remote owner got one detail request"
    );
    for (reply, selected) in [(own, LOCAL), (remote, OWNER)] {
        assert_eq!(reply["row"]["key"]["computer"], selected);
        assert_eq!(
            reply["whole_pricing"],
            json!({"calls":1,"unpriced_measurements":0,"pending_measurements":1})
        );
        assert_eq!(reply["computers"].as_array().unwrap().len(), 3);
        assert_eq!(reply.as_object().unwrap().len(), 4);
    }
    assert_eq!(
        run(&local, ops::OP_RUNS_DETAIL, request(OWNER, "gone")).unwrap_err(),
        ("not_found".into(), "owner says no such run".into())
    );
    let older = run(&local, ops::OP_RUNS_DETAIL, request(OWNER, "older")).unwrap_err();
    assert_eq!(older.0, "computer_unavailable");
    assert!(older.1.ends_with("older_build"));
}

#[test]
fn runs_summary_fleet_refuses_missing_invalid_or_mismatched_owner_replies() {
    let peer = state(OWNER);
    seed_run(&peer, "peer-run", 20);
    let mut share = request(OWNER, "peer-run");
    share.as_object_mut().unwrap().remove("computers");
    share["v"] = json!(1);
    share["part"] = json!("runs_detail");
    share["now_ms"] = json!(500);
    let summary = dispatch_share_read(&peer, share.clone()).unwrap();
    share.as_object_mut().unwrap().remove("view");
    let page = dispatch_share_read(&peer, share).unwrap();
    let mut invalid = vec![page];
    for member in ["calls", "unpriced_measurements", "pending_measurements"] {
        let mut missing = summary.clone();
        missing["whole_pricing"]
            .as_object_mut()
            .unwrap()
            .remove(member);
        invalid.push(missing);
        for value in [json!(-1), json!(1.5), Value::Null] {
            let mut bad = summary.clone();
            bad["whole_pricing"][member] = value;
            invalid.push(bad);
        }
    }
    for member in ["items", "next"] {
        let mut bad = summary.clone();
        bad[member] = Value::Null;
        invalid.push(bad);
    }
    let mut wrong_calls = summary.clone();
    wrong_calls["whole_pricing"]["calls"] = json!(0);
    invalid.push(wrong_calls);
    let mut wrong_key = summary.clone();
    wrong_key["row"]["key"]["id"]["run_id"] = json!("different-run");
    invalid.push(wrong_key);
    let mut wrong_version = summary.clone();
    wrong_version["v"] = json!(1);
    invalid.push(wrong_version);
    let count = invalid.len();
    let mut hybrid = summary.clone();
    hybrid["items"] = json!([]);
    invalid.extend([summary, hybrid]);
    let index = AtomicUsize::new(0);
    let daemon = Daemon::start(move |target, message| {
        let reply = if open(&message) {
            Reply::Invalid
        } else if target == "callosum" {
            roster(vec![computer(OWNER, "owner", Value::Null, true, true)])
        } else {
            assert_eq!(target, "fed:owner:astrocyte");
            Reply::Result(invalid[index.fetch_add(1, Ordering::SeqCst)].clone())
        };
        async { reply }
    });
    let local = state(LOCAL);
    daemon.install(&local);
    for index in 0..count + 2 {
        let params = if index < count {
            request(OWNER, "peer-run")
        } else {
            detail(OWNER, "peer-run")
        };
        let refusal = run(&local, ops::OP_RUNS_DETAIL, params).unwrap_err();
        assert_eq!(refusal.0, "computer_unavailable", "reply {index}");
        assert!(refusal.1.ends_with("error"), "reply {index}: {refusal:?}");
    }
    assert_eq!(daemon.requests().len(), count + 3);
}
