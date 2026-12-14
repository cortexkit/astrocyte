use std::{collections::BTreeMap, fmt::Write as _, path::PathBuf};

use sha2::{Digest, Sha256};

use super::*;

fn settings_sample() -> Value {
    json!({"spend_limits":{
        "overall":{"month_usd":100},
        "media":[
            rule("agent-videos",json!({"alfonso":AGENT}),"video",once(2,NOW)),
            rule("project-media",json!({"project":PROJECT}),"all",json!({"limit":3,"period":"month"})),
            rule("workspace-images",json!({"workspace":WORKSPACE}),"image",json!({"limit":6,"period":"day"})),
            rule("speech",json!({"overall":true}),"speech",json!("ask")),
            rule("transcription",json!({"overall":true}),"transcription",json!("ask")),
            rule("music",json!({"overall":true}),"music",json!("ask")),
        ]
    }})
}

fn card_sample(state: &SharedState, reply: &mut Value) -> Value {
    let id = reply["card_id"].as_str().unwrap();
    let mut card = state.with_budget_ledger(|ledger, _, _| ledger.cards()[id].clone());
    card.card_id = "example-card".into();
    reply["card_id"] = json!(card.card_id);
    cards::filing(&card).unwrap()
}

fn body(id: &str, usage: &str) -> Value {
    let mut body = request(id, usage, 1_120_000_000);
    body["max_cost_nanos"] = json!(1_680_000_000_u64);
    body["media"]["output"] = json!("one 10-second video");
    body
}

fn samples() -> BTreeMap<&'static str, Value> {
    let state = prepared_with_presence(true);
    let mut default = verdict(&state, body("example-default", "alfonso"), NOW);
    let default_card = card_sample(&state, &mut default);
    settings(
        &state,
        json!({"media":[rule("ask-videos",json!({"project":PROJECT}),"video",json!("ask"))]}),
    );
    let mut rule = verdict(&state, body("example-rule", "alfonso"), NOW);
    let rule_card = card_sample(&state, &mut rule);

    let sample = settings_sample();
    settings(&state, sample["spend_limits"].clone());
    placement(&state, "example-placement", WORKSPACE, NOW);
    let mut allow = verdict(&state, body("example-allowed", "alfonso"), NOW);
    assert!(allow["hold_id"].is_string());
    allow["hold_id"] = json!("example-hold");
    state.reset_budget_watch_clock_for_test();
    let status = status(&state, NOW);
    let check = check(&state, Some(PROJECT), NOW);
    assert_eq!(
        check["media"]["video"]["limits"][0]["remaining_nanos"],
        320_000_000
    );

    let mut crossing = sample["spend_limits"].clone();
    crossing["at_limit"] = json!("card");
    crossing["overall"]["day_usd"] = json!(2);
    settings(&state, crossing);
    let mut exhausted = verdict(&state, body("example-exhausted", "alfonso"), NOW);
    let exhausted_card = card_sample(&state, &mut exhausted);
    assert_eq!(
        exhausted_card["scope"]["media"]["allowances"]
            .as_array()
            .unwrap()
            .len(),
        2
    );
    assert_eq!(
        exhausted_card["scope"]["media"]["limits"]
            .as_array()
            .unwrap()
            .len(),
        1
    );

    settings(
        &state,
        json!({"overall":{"day_usd":2},"media":sample["spend_limits"]["media"]}),
    );
    let ordinary = verdict(&state, body("example-ordinary", "alfonso"), NOW);
    assert_eq!(ordinary["decision"], "refuse");
    settings(&state, sample["spend_limits"].clone());
    let mut stack = verdict(&state, body("example-stack", "stack"), NOW);
    assert!(stack["hold_id"].is_string());
    stack["hold_id"] = json!("example-stack-hold");

    BTreeMap::from([
        ("settings.json", sample),
        ("status.reply.json", status),
        ("media-check.reply.json", check),
        ("default-ask.reply.json", default),
        ("rule-ask.reply.json", rule),
        ("allowance-allow.reply.json", allow),
        ("allowance-exhausted.reply.json", exhausted),
        ("ordinary-limit.reply.json", ordinary),
        ("stack.reply.json", stack),
        ("default-ask.card.json", default_card),
        ("rule-ask.card.json", rule_card),
        ("allowance-exhausted.card.json", exhausted_card),
    ])
}

fn additional_samples() -> BTreeMap<&'static str, Value> {
    let state = prepared_with_presence(true);
    state.reset_budget_watch_clock_for_test();
    let default_status = status(&state, NOW);
    let default_check = check(&state, Some(PROJECT), NOW);
    settings(
        &state,
        json!({"media":[rule("video-review",json!({"overall":true}),"video",json!("ask"))]}),
    );
    state.reset_budget_watch_clock_for_test();
    let rule_status = status(&state, NOW);
    let rule_check = check(&state, Some(PROJECT), NOW);

    settings(
        &state,
        json!({"at_limit":"card", "overall":{"day_usd":1},
            "media":[rule("agent-videos",json!({"alfonso":AGENT}),"video",once(2,NOW))]}),
    );
    let mut request = body("example-limit-only", "alfonso");
    request.as_object_mut().unwrap().remove("max_cost_nanos");
    let mut limit = verdict(&state, request, NOW);
    assert_eq!(limit["decision"], "pending");
    let limit_card = card_sample(&state, &mut limit);
    BTreeMap::from([
        ("default-ask.status.reply.json", default_status),
        ("default-ask.media-check.reply.json", default_check),
        ("rule-ask.status.reply.json", rule_status),
        ("rule-ask.media-check.reply.json", rule_check),
        ("ordinary-limit-only.reply.json", limit),
        ("ordinary-limit-only.card.json", limit_card),
    ])
}

fn scoped_limit_samples() -> BTreeMap<&'static str, Value> {
    let state = prepared_with_presence(true);
    settings(
        &state,
        json!({"at_limit":"card", "project":{PROJECT:{"day_usd":1}},
        "media":[rule("agent-videos",json!({"alfonso":AGENT}),"video",once(2,NOW))]}),
    );
    placement(&state, "scoped-placement", WORKSPACE, NOW);
    let mut request = body("example-scoped-limit", "alfonso");
    request["max_cost_nanos"] = request["est_cost_nanos"].clone();
    let mut reply = verdict(&state, request, NOW);
    assert_eq!(reply["decision"], "pending");
    let card = card_sample(&state, &mut reply);
    assert_eq!(card["scope"]["workspace_id"], WORKSPACE);
    assert_eq!(card["scope"]["media"]["reason"], "limit");
    assert_eq!(card["scope"]["media"]["limits"][0]["scope"], "project");
    assert_eq!(card["scope"]["media"]["limits"][0]["id"], PROJECT);
    BTreeMap::from([
        ("scoped-limit.reply.json", reply),
        ("scoped-limit.card.json", card),
    ])
}

// budget-media-v1.4 advertises presence and changes the variable-price prompt.
// Keep checking all other fields against the earlier published filings.
fn v1_3_samples(samples: &BTreeMap<&'static str, Value>) -> BTreeMap<&'static str, Value> {
    let mut old = samples.clone();
    for (name, filing) in &mut old {
        if !name.ends_with(".card.json") {
            continue;
        }
        let media = &filing["scope"]["media"];
        if matches!(media["reason"].as_str(), Some("allowance" | "limit")) {
            filing.as_object_mut().unwrap().remove("require_presence");
        }
        let cost = filing["facts"]
            .as_array()
            .unwrap()
            .iter()
            .find(|fact| fact["label"] == "Cost")
            .unwrap()["value"]
            .as_str()
            .unwrap();
        if let Some(reservation) = cost.strip_prefix("Estimated ") {
            let output = filing["scope"]["media"]["output"].as_str().unwrap();
            let prefix = format!("Make {output}? Estimated cost {reservation}. ");
            let rest = filing["prompt"]
                .as_str()
                .unwrap()
                .strip_prefix(&prefix)
                .unwrap();
            filing["prompt"] = json!(format!("Make {output} for {cost}? {rest}"));
        }
    }
    old
}

// budget-media-v1.3 pins the estimate and reservation cost fact.
fn old_card_wording(filing: &mut Value) {
    let facts = filing["facts"].as_array_mut().unwrap();
    let index = facts
        .iter()
        .position(|fact| fact["label"] == "Cost")
        .unwrap();
    let cost = facts[index]["value"].as_str().unwrap().to_owned();
    let (estimate, maximum) = if let Some(range) = cost.strip_prefix("Estimated ") {
        let (estimate, reserve) = range.split_once(", ").unwrap();
        (estimate, Some(reserve.strip_suffix(" to reserve").unwrap()))
    } else {
        (cost.as_str(), None)
    };
    facts[index] = json!({"label":"Estimated cost", "value":estimate});
    if let Some(maximum) = maximum {
        let reason = facts
            .iter()
            .position(|fact| fact["label"] == "Why approval is needed")
            .unwrap();
        facts.insert(reason + 1, json!({"label":"Maximum cost", "value":maximum}));
    }
    let old_cost = maximum.map_or_else(
        || format!("about {estimate}"),
        |maximum| format!("about {estimate}, up to {maximum}"),
    );
    filing["prompt"] = json!(filing["prompt"].as_str().unwrap().replace(&cost, &old_cost));
}

// budget-media-v1.5 adds `since_ms` to `once` status rows. Published sets stay
// byte-identical, so comparators for v1 through v1.4 strip exactly that member
// before comparing.
fn strip_since_ms(value: &mut Value) {
    match value {
        Value::Object(map) => {
            if map.contains_key("rule_id") {
                map.remove("since_ms");
            }
            for child in map.values_mut() {
                strip_since_ms(child);
            }
        }
        Value::Array(items) => {
            for child in items {
                strip_since_ms(child);
            }
        }
        _ => {}
    }
}

fn without_since_ms<'a>(samples: &BTreeMap<&'a str, Value>) -> BTreeMap<&'a str, Value> {
    let mut old = samples.clone();
    for value in old.values_mut() {
        strip_since_ms(value);
    }
    old
}

fn check_vectors(
    dir: &std::path::Path,
    export: Option<&std::path::Path>,
    samples: &BTreeMap<&str, Value>,
    legacy: bool,
) {
    if let Some(output) = export {
        std::fs::create_dir_all(output).unwrap();
    }
    let check_or_export = |name, bytes: &[u8]| {
        if let Some(output) = export {
            std::fs::write(output.join(name), bytes).unwrap();
        } else {
            assert_eq!(std::fs::read(dir.join(name)).unwrap(), bytes, "{name}");
        }
    };
    let mut hashes = String::new();
    for name in if legacy {
        &["README.md"][..]
    } else {
        &["README.md", "SOURCE.md"]
    } {
        let contents = std::fs::read(dir.join(name)).unwrap();
        writeln!(hashes, "{:x}  {name}", Sha256::digest(contents)).unwrap();
    }
    for (&name, value) in samples {
        let old;
        let value = if legacy && name.ends_with(".card.json") {
            // budget-media-v1.1 pins the current card scope. Keep checking every
            // other filing field against the published v1 card.
            let pinned: Value =
                serde_json::from_slice(&std::fs::read(dir.join(name)).unwrap()).unwrap();
            let mut filing = value.clone();
            filing["scope"] = pinned["scope"].clone();
            old_card_wording(&mut filing);
            old = filing;
            &old
        } else {
            value
        };
        let mut bytes = serde_json::to_vec_pretty(value).unwrap();
        bytes.push(b'\n');
        writeln!(hashes, "{:x}  {name}", Sha256::digest(&bytes)).unwrap();
        check_or_export(name, &bytes);
    }
    check_or_export("SHA256SUMS", hashes.as_bytes());
}

// The v1.1 pins predate the explicit empty `media` member on the no-rule
// status reply (replacement set: budget-media-v1.2). The v1.1 files stay
// byte-identical, so this drops only that member before comparing.
fn check_vectors_without_empty_media(dir: &std::path::Path, samples: &BTreeMap<&str, Value>) {
    let sums = std::fs::read_to_string(dir.join("SHA256SUMS")).unwrap();
    for line in sums.lines() {
        let (expected, name) = line.split_once("  ").unwrap();
        let bytes = std::fs::read(dir.join(name)).unwrap();
        assert_eq!(format!("{:x}", Sha256::digest(&bytes)), expected, "{name}");
    }
    for (&name, value) in samples {
        let pinned: Value =
            serde_json::from_slice(&std::fs::read(dir.join(name)).unwrap()).unwrap();
        let mut live = value.clone();
        if name.ends_with(".card.json") {
            old_card_wording(&mut live);
        }
        if live.get("media") == Some(&json!([])) {
            live.as_object_mut().unwrap().remove("media");
        }
        assert_eq!(live, pinned, "{name}");
    }
}

// budget-media-v1.3 changes only card wording in the older v1.2 cases.
fn check_vectors_old_wording(dir: &std::path::Path, samples: &BTreeMap<&str, Value>) {
    let mut old = samples.clone();
    for (name, value) in &mut old {
        if name.ends_with(".card.json") {
            old_card_wording(value);
        }
    }
    check_vectors(dir, None, &old, false);
}

#[test]
fn media_rules_vectors_match_the_served_replies_settings_and_cards() {
    let root = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("test-vectors");
    let export = std::env::var_os("ASTROCYTE_WRITE_MEDIA_VECTORS").map(PathBuf::from);
    let mut samples = samples();
    let additional = additional_samples();
    let scoped = scoped_limit_samples();
    if export.is_none() {
        let mut old = without_since_ms(&v1_3_samples(&samples));
        check_vectors(&root.join("budget-media-v1"), None, &old, true);
        old.extend(without_since_ms(&v1_3_samples(&additional)));
        check_vectors_old_wording(&root.join("budget-media-v1.2"), &old);
        check_vectors_without_empty_media(&root.join("budget-media-v1.1"), &old);
        old.extend(without_since_ms(&v1_3_samples(&scoped)));
        check_vectors(&root.join("budget-media-v1.3"), None, &old, false);
    }
    samples.extend(additional);
    samples.extend(scoped);
    if export.is_none() {
        check_vectors(
            &root.join("budget-media-v1.4"),
            None,
            &without_since_ms(&samples),
            false,
        );
        check_vectors(&root.join("budget-media-v1.5"), None, &samples, false);
    } else {
        check_vectors(
            &root.join("budget-media-v1.5"),
            export.as_deref(),
            &samples,
            false,
        );
    }
}
