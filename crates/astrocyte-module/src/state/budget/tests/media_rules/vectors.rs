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
    let state = prepared();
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
        exhausted_card["scope"]["crossed_media"]
            .as_array()
            .unwrap()
            .len(),
        2
    );
    assert_eq!(
        exhausted_card["scope"]["crossed_ordinary"]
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

#[test]
fn media_rules_vectors_match_the_served_replies_settings_and_cards() {
    let dir = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("test-vectors/budget-media-v1");
    let export = std::env::var_os("ASTROCYTE_WRITE_MEDIA_VECTORS").map(PathBuf::from);
    if let Some(output) = &export {
        std::fs::create_dir_all(output).unwrap();
    }
    let check_or_export = |name, bytes: &[u8]| {
        if let Some(output) = &export {
            std::fs::write(output.join(name), bytes).unwrap();
        } else {
            assert_eq!(std::fs::read(dir.join(name)).unwrap(), bytes, "{name}");
        }
    };
    let mut hashes = String::new();
    let readme = std::fs::read(dir.join("README.md")).unwrap();
    writeln!(hashes, "{:x}  README.md", Sha256::digest(readme)).unwrap();
    for (name, value) in samples() {
        let mut bytes = serde_json::to_vec_pretty(&value).unwrap();
        bytes.push(b'\n');
        writeln!(hashes, "{:x}  {name}", Sha256::digest(&bytes)).unwrap();
        check_or_export(name, &bytes);
    }
    check_or_export("SHA256SUMS", hashes.as_bytes());
}
