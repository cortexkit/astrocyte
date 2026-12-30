use std::{collections::BTreeSet, fmt::Write as _, path::Path};

use cortexkit_causes::{CauseList, Text};
use sha2::{Digest, Sha256};

use super::*;

const VECTORS: &str = concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/test-vectors/spending-media-words-v1"
);
const ROUNDING_VECTORS: &str = concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/test-vectors/spending-media-words-v2"
);
const SIGN_IN: &str = "fixture-sign-in";

fn ready(state: &SharedState) {
    state.reconcile_budget_at(NOW, zone("UTC"));
    state.publish_card_capabilities(Some(cards::tests::words_capabilities()));
}

fn producer(name: &str) -> Value {
    let path = Path::new(VECTORS)
        .join("producer")
        .join(format!("{name}.json"));
    let mut envelope: Value = serde_json::from_slice(&std::fs::read(path).unwrap()).unwrap();
    assert_eq!(envelope["method"], OP_VERDICT);
    envelope["params"].take()
}

fn video(estimate: u64) -> Value {
    let mut body = request("video-question", "alfonso", estimate);
    body["media"]["output_facts"] = json!({"count":1, "duration_ms":4000});
    body["media"]["output"] = json!("1 video, 4 s");
    body
}

async fn file(state: &SharedState, body: Value) -> Value {
    let reply = verdict(state, body, NOW);
    assert!(
        matches!(reply["decision"].as_str(), Some("ask" | "pending")),
        "{reply}"
    );
    let [mut filed]: [Value; 1] =
        cards::tests::filed_with_capabilities(state, cards::tests::words_capabilities(), NOW)
            .await
            .try_into()
            .expect("one filed card");
    for member in ["args_digest", "dedup_key", "requester_ref"] {
        assert_eq!(filed[member], reply["card_id"]);
        filed[member] = json!("example-card");
    }
    filed
}

fn phrase(code: &str, values: Value) -> Value {
    let mut phrase = json!({"module":"astrocyte", "code":code});
    if !values.is_null() {
        phrase["values"] = values;
    }
    phrase
}

fn output(card: &Value) -> &Value {
    let value = &card["words"]["facts"][0]["value"];
    assert_eq!(value["join"], "commas");
    &value["of"]
}

fn no_output_facts(mut body: Value) -> Value {
    body["media"]
        .as_object_mut()
        .unwrap()
        .remove("output_facts");
    body
}

async fn example(body: Value, limits: Value) -> Value {
    let state = test_state();
    ready(&state);
    settings(&state, limits);
    file(&state, body).await
}

fn validate_words(card: &Value, used: &mut BTreeSet<String>) {
    let list = CauseList::parse(include_str!(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/test-vectors/causes-astrocyte.json"
    )))
    .unwrap();
    let words = &card["words"];
    let facts = words["facts"].as_array().unwrap();
    assert_eq!(facts.len(), card["facts"].as_array().unwrap().len());
    assert_eq!(facts[1]["value"], "as_written");
    assert_eq!(facts[2]["value"], "as_written");
    assert_eq!(
        words.get("no_answer").is_some(),
        card.get("no_answer").is_some()
    );
    let options = words["options"].as_object().unwrap();
    assert_eq!(options.len(), card["options"].as_array().unwrap().len());
    for option in card["options"].as_array().unwrap() {
        assert!(options[option["id"].as_str().unwrap()]["label"].is_object());
    }
    for value in [&words["title"], &words["prompt"], &words["target"]["label"]]
        .into_iter()
        .chain(words.get("no_answer"))
        .chain(facts.iter().flat_map(|row| [&row["label"], &row["value"]]))
        .chain(options.values().map(|option| &option["label"]))
    {
        let text = Text::from_json(value).unwrap();
        assert_eq!(list.allows_text(&text).unwrap(), 0, "foreign phrase");
        used.extend(text.phrases().map(|phrase| phrase.code.to_string()));
    }
}

fn allowance(id: &str, scope: Value, kind: &str, dollars: u64) -> Value {
    rule(id, scope, kind, once(dollars, NOW))
}

fn upper_limit(scope: &str) -> Value {
    let limit = json!({"day_usd":1});
    match scope {
        "overall" => json!({"overall":limit}),
        "project" => json!({"project":{PROJECT:limit}}),
        "alfonso" => json!({"alfonso":{AGENT:limit}}),
        "sign_in" => json!({"sign_in":{SIGN_IN:limit}}),
        _ => unreachable!(),
    }
}

fn limits_only() -> Value {
    json!({"at_limit":"card", "media":[allowance("fits", json!({"overall":true}), "all", 5)]})
}

fn merge(into: &mut Value, from: Value) {
    into.as_object_mut()
        .unwrap()
        .extend(from.as_object().unwrap().clone());
}

#[tokio::test]
async fn media_words_published_filings_match() {
    let vectors = Path::new(VECTORS);
    let export = std::env::var_os("ASTROCYTE_MEDIA_WORDS_OUTPUT");
    let export = export.as_deref().map(Path::new);
    if let Some(dir) = export {
        std::fs::create_dir_all(dir).unwrap();
    }
    let check = |file: &str, bytes: &[u8]| {
        if let Some(dir) = export {
            std::fs::write(dir.join(file), bytes).unwrap();
        } else {
            assert_eq!(std::fs::read(vectors.join(file)).unwrap(), bytes, "{file}");
        }
    };
    let mut music = video(DOLLAR);
    music["media"]["kind"] = json!("music");
    music["media"]["output"] = json!("2 pieces of music");
    music["media"]["output_facts"] = json!({"count":2});

    let mut transcript = producer("transcription");
    transcript["media"]["output_facts"]["count"] = json!(1);
    transcript["est_cost_nanos"] = json!(2 * DOLLAR);
    transcript["max_cost_nanos"] = json!(3 * DOLLAR);
    let mut cap = limits_only();
    merge(&mut cap, upper_limit("project"));

    let mut hashes = String::new();
    for name in ["README.md", "producer/SHA256SUMS"] {
        let contents = std::fs::read(vectors.join(name)).unwrap();
        writeln!(hashes, "{:x}  {name}", Sha256::digest(contents)).unwrap();
    }
    let sample_names = ["image", "video", "speech", "transcription", "image-legacy"];
    for name in sample_names {
        let file = format!("producer/{name}.json");
        let contents = std::fs::read(vectors.join(&file)).unwrap();
        writeln!(hashes, "{:x}  {file}", Sha256::digest(contents)).unwrap();
    }
    let samples = sample_names
        .map(|name| (name, producer(name), json!({})))
        .into_iter()
        .chain([
            ("music", music, json!({})),
            (
                "allowances",
                transcript,
                json!({"media":[
                    allowance("all", json!({"overall":true}), "all", 1),
                    allowance("transcript", json!({"project":"fixture-project"}), "transcription", 1)
                ]}),
            ),
            ("limit", video(2 * DOLLAR), cap),
        ]);
    let mut used = BTreeSet::new();
    for (name, body, limits) in samples {
        let english = example(no_output_facts(body.clone()), limits.clone()).await;
        let card = example(body, limits).await;
        if name == "transcription" {
            assert_eq!(card["facts"][0]["value"], "1 transcript, 2 s of audio");
            assert_eq!(
                output(&card),
                &json!([phrase("media_length", json!({"duration":2000}))])
            );
        }
        if name == "image-legacy" {
            assert!(card.get("words").is_none());
        } else {
            validate_words(&card, &mut used);
        }
        let mut without_words = card.clone();
        without_words.as_object_mut().unwrap().remove("words");
        assert_eq!(
            without_words, english,
            "{name}: all English fields and scope"
        );
        let mut bytes = serde_json::to_vec_pretty(&card).unwrap();
        bytes.push(b'\n');
        let file = format!("{name}.card.json");
        if name == "transcription" {
            let rounded = Path::new(ROUNDING_VECTORS);
            let readme = std::fs::read(rounded.join("README.md")).unwrap();
            let sums = format!(
                "{:x}  README.md\n{:x}  {file}\n",
                Sha256::digest(readme),
                Sha256::digest(&bytes),
            );
            for (name, bytes) in [(&*file, bytes.as_slice()), ("SHA256SUMS", sums.as_bytes())] {
                if let Some(dir) = export {
                    let version = dir.join("spending-media-words-v2");
                    std::fs::create_dir_all(&version).unwrap();
                    std::fs::write(version.join(name), bytes).unwrap();
                } else {
                    assert_eq!(std::fs::read(rounded.join(name)).unwrap(), bytes, "{name}");
                }
            }
            // The first edition still includes the exact card in its checksum list.
            bytes = std::fs::read(vectors.join(&file)).unwrap();
        }
        writeln!(hashes, "{:x}  {file}", Sha256::digest(&bytes)).unwrap();
        check(&file, &bytes);
    }
    for code in [
        "make_images",
        "make_videos",
        "make_music",
        "make_speech",
        "make_transcript",
        "images",
        "videos",
        "music_pieces",
        "speech_clips",
        "transcripts",
        "media_length",
        "spoken_characters",
        "media_size",
    ] {
        assert!(used.contains(code), "no card used {code}");
    }
    check("SHA256SUMS", hashes.as_bytes());
}

#[tokio::test]
async fn media_words_round_prices_and_room_without_changing_producer_text_or_scope() {
    let state = test_state();
    ready(&state);
    settings(
        &state,
        json!({
            "overall":{"day_usd":1}, "at_limit":"card",
            "media":[allowance("low", json!({"overall":true}), "video", 1)],
        }),
    );
    let left = 9_950_001;
    let mut earlier = video(DOLLAR - left);
    earlier["request_id"] = json!("earlier");
    assert_eq!(verdict(&state, earlier, NOW)["decision"], "allow");

    let mut body = video(9_960_000);
    body["max_cost_nanos"] = json!(10_000_001);
    // The producer's description is opaque, even when it contains a price.
    body["media"]["output"] = json!("1 video with a $0.004976 prop");
    let card = file(&state, body).await;
    assert_eq!(card["facts"][0]["value"], "1 video with a $0.004976 prop");
    assert_eq!(
        card["facts"][3]["value"],
        "Estimated $0.01, $0.02 to reserve"
    );
    assert!(card["prompt"].as_str().unwrap().starts_with(
        "Make 1 video with a $0.004976 prop? Estimated cost $0.01, $0.02 to reserve."
    ));
    let media = &card["scope"]["media"];
    assert_eq!(media["est_cost_nanos"], 9_960_000);
    assert_eq!(media["max_cost_nanos"], 10_000_001);
    assert_eq!(media["output"], "1 video with a $0.004976 prop");
    assert_eq!(media["allowances"][0]["remaining_nanos"], left);
    assert_eq!(media["limits"][0]["remaining_nanos"], left);
    let words = &card["words"];
    let cost = &words["facts"][3]["value"]["values"];
    assert_eq!(cost["estimate"]["nanos"], 10_000_000);
    assert_eq!(cost["reserve"]["nanos"], 20_000_000);
    for index in [5, 6] {
        assert_eq!(card["facts"][index]["value"], "$1.00 limit, $0.0099 left");
        assert_eq!(
            words["facts"][index]["value"]["values"]["left"]["nanos"],
            9_900_000
        );
    }
}

#[tokio::test]
async fn media_words_keep_the_first_facts_on_repeat_and_restart() {
    let home = tempfile::tempdir().unwrap();
    let state = leased_test_state(&home);
    ready(&state);
    let body = video(DOLLAR);
    let reply = verdict(&state, body.clone(), NOW);
    let id = reply["card_id"].as_str().unwrap();
    let filing = |state: &SharedState| {
        state.with_budget_ledger(|ledger, _, _| cards::filing(&ledger.cards()[id]).unwrap())
    };
    let first = filing(&state);
    assert_eq!(output(&first)[0], phrase("videos", json!({"count":1})));
    let mut retry = body;
    retry["media"]["output_facts"] = json!({"count":3, "duration_ms":8000, "format":"video/webm"});
    assert_eq!(verdict(&state, retry.clone(), NOW), reply);
    assert_eq!(filing(&state), first);
    assert!(state.flush_budget_mirror().unwrap());
    drop(state);

    let state = leased_test_state(&home);
    ready(&state);
    assert_eq!(verdict(&state, retry.clone(), NOW), reply);
    assert_eq!(filing(&state), first);
    retry["media"]["output"] = json!("another video");
    assert_eq!(
        dispatch_with_clock(&state, OP_VERDICT, retry, || NOW),
        Err(("malformed".into(), "media".into()))
    );
    assert_eq!(filing(&state), first);
}

#[tokio::test]
async fn media_words_file_english_without_the_capability_and_keep_it_after_restart() {
    let home = tempfile::tempdir().unwrap();
    let state = leased_test_state(&home);
    state.reconcile_budget_at(NOW, zone("UTC"));
    state.publish_card_capabilities(Some(cards::tests::full_capabilities()));
    let body = video(DOLLAR);
    let ask = verdict(&state, body.clone(), NOW);
    assert_eq!(ask["decision"], "ask");
    let [english]: [Value; 1] = cards::tests::filed(&state, NOW)
        .await
        .try_into()
        .expect("one filing without the words capability");
    assert_eq!(english["dedup_key"], ask["card_id"]);
    assert_eq!(english["title"], "Allow spending for media?");
    assert_eq!(english["facts"][0]["value"], "1 video, 4 s");
    assert!(english.get("words").is_none());

    // Restart before saving the filing receipt. The Tracker must send the saved question again.
    drop(state);
    let state = leased_test_state(&home);
    ready(&state);
    assert_eq!(verdict(&state, body, NOW), ask);
    let refiled =
        cards::tests::filed_with_capabilities(&state, cards::tests::words_capabilities(), NOW)
            .await;
    assert_eq!(refiled, [english]);
}

#[tokio::test]
async fn media_words_keep_the_first_facts_when_a_new_limit_needs_another_question() {
    let state = test_state();
    ready(&state);
    settings(&state, json!({"overall":{"day_usd":1}, "at_limit":"card"}));
    let mut body = video(DOLLAR);
    let ask = verdict(&state, body.clone(), NOW);
    assert_eq!(ask["decision"], "ask");
    let first_id = ask["card_id"].as_str().unwrap();
    let first =
        state.with_budget_ledger(|ledger, _, _| cards::filing(&ledger.cards()[first_id]).unwrap());
    assert_eq!(first["scope"]["media"]["limits"], json!([]));
    assert_eq!(output(&first)[0], phrase("videos", json!({"count":1})));
    cards::tests::approve_once_with_words(&state, first_id, NOW).await;
    assert_still_approved(&state, "video-question", first_id);

    // A media hold uses the room that the first card had no need to name.
    let earlier = verdict(&state, request("earlier", "stack", DOLLAR), NOW);
    assert_eq!(earlier["decision"], "allow");
    body["media"]["output_facts"] = json!({"count":3, "duration_ms":8000, "format":"video/webm"});
    let again = verdict(&state, body, NOW);
    assert_eq!(again["decision"], "ask");
    assert_ne!(again["card_id"], ask["card_id"]);
    state.with_budget_ledger(|ledger, _, _| {
        assert_eq!(ledger.cards()[first_id].state, "abandoned");
        assert!(ledger.holds.by_request("video-question").is_none());
    });
    let [replacement]: [Value; 1] =
        cards::tests::filed_with_capabilities(&state, cards::tests::words_capabilities(), NOW)
            .await
            .try_into()
            .expect("one replacement filing");
    assert_eq!(replacement["dedup_key"], again["card_id"]);
    assert_eq!(replacement["require_presence"], true);
    let [limit] = replacement["scope"]["media"]["limits"]
        .as_array()
        .unwrap()
        .as_slice()
    else {
        panic!("expected one new limit: {replacement}");
    };
    assert_eq!(limit["scope"], "overall");
    assert_eq!(limit["remaining_nanos"], 0);
    assert_eq!(output(&replacement), output(&first));
    assert_eq!(
        replacement["words"]["prompt"]["of"][0],
        first["words"]["prompt"]["of"][0]
    );
}

#[tokio::test]
async fn media_words_drop_invalid_members_and_keep_an_incomplete_card_in_english() {
    for (kind, facts) in [
        ("video", json!(null)),
        ("video", json!({"duration_ms":4000})),
        ("video", json!({"count":-1, "duration_ms":4000})),
        ("video", json!({"count":9_007_199_254_740_992_u64})),
        ("speech", json!({"format":"audio/wav\n"})),
        ("transcription", json!({"count":1})),
    ] {
        let mut body = video(DOLLAR);
        body["media"]["kind"] = json!(kind);
        body["media"]["output_facts"] = facts;
        let card = example(body.clone(), json!({})).await;
        let english = example(no_output_facts(body), json!({})).await;
        assert_eq!(card, english, "{kind}");
        assert!(card.get("words").is_none());
    }

    let mut body = video(DOLLAR);
    body["media"]["output_facts"] = json!({
        "count":1, "duration_ms":"not a number", "width":800,
        "format":"video/mp4\n", "later_measurement":123,
    });
    let card = example(body, json!({})).await;
    assert_eq!(
        output(&card),
        &json!([phrase("videos", json!({"count":1}))])
    );
}

#[test]
fn media_words_do_not_translate_an_original_card_or_an_unknown_saved_kind() {
    use astrocyte_core::budget_holds::store::CardFormat;

    let state = test_state();
    ready(&state);
    let reply = verdict(&state, video(DOLLAR), NOW);
    let id = reply["card_id"].as_str().unwrap();
    let card = state.with_budget_ledger(|ledger, _, _| ledger.cards()[id].clone());
    for original in [true, false] {
        let mut card = card.clone();
        if original {
            card.filing_request.as_mut().unwrap().format = CardFormat::Original;
        } else {
            card.media_context
                .as_mut()
                .unwrap()
                .terms
                .media
                .as_mut()
                .unwrap()
                .kind = "future".into();
        }
        let filed = cards::filing(&card).unwrap();
        card.media_context.as_mut().unwrap().terms.output_facts = None;
        assert_eq!(filed, cards::filing(&card).unwrap());
        assert!(filed.get("words").is_none());
        if original {
            assert_eq!(filed["title"], "Approve media spending");
        } else {
            assert_eq!(filed["scope"]["media"]["kind"], "future");
        }
    }
}

#[tokio::test]
async fn media_words_reuse_the_reason_and_show_cost_or_estimate_and_reservation() {
    let mut limit = limits_only();
    merge(&mut limit, upper_limit("overall"));
    for (reason, limits, max) in [
        ("no_allowance", json!({}), None),
        (
            "rule_asks",
            json!({"media":[rule("ask", json!({"overall":true}), "video", json!("ask"))]}),
            Some(2 * DOLLAR),
        ),
        (
            "exceeds_allowance",
            json!({"media":[allowance("low", json!({"overall":true}), "video", 1)]}),
            Some(3 * DOLLAR),
        ),
        ("exceeds_limit", limit, None),
    ] {
        let mut body = video(2 * DOLLAR);
        if let Some(max) = max {
            body["max_cost_nanos"] = json!(max);
        }
        let card = example(body, limits).await;
        validate_words(&card, &mut BTreeSet::new());
        let words = &card["words"];
        assert_eq!(words["prompt"]["of"][2], phrase(reason, Value::Null));
        assert_eq!(words["facts"][4]["value"], words["prompt"]["of"][2]);
        let amount = json!({"nanos":2 * DOLLAR, "currency":"USD"});
        let (prompt, row) = if max == Some(3 * DOLLAR) {
            let range =
                json!({"estimate":amount, "reserve":{"nanos":3 * DOLLAR, "currency":"USD"}});
            (
                phrase("media_reservation", range.clone()),
                phrase("media_cost", range),
            )
        } else {
            let amount = json!({"amount":amount});
            (
                phrase("request_cost", amount.clone()),
                phrase("amount", amount),
            )
        };
        assert_eq!(words["prompt"]["of"][1], prompt);
        assert_eq!(words["facts"][3]["value"], row);
    }
}

#[tokio::test]
async fn media_words_name_each_allowance_kind_and_scope() {
    let rows = [
        ("overall", json!({"overall":true}), "all", "media", "video"),
        (
            "alfonso",
            json!({"alfonso":AGENT}),
            "image",
            "image",
            "image",
        ),
        (
            "project",
            json!({"project":PROJECT}),
            "video",
            "video",
            "video",
        ),
        (
            "workspace",
            json!({"workspace":WORKSPACE}),
            "speech",
            "speech",
            "speech",
        ),
        (
            "overall",
            json!({"overall":true}),
            "transcription",
            "transcription",
            "transcription",
        ),
        (
            "overall",
            json!({"overall":true}),
            "music",
            "music",
            "music",
        ),
    ];
    for (scope, settings_scope, kind, wire_kind, request_kind) in rows {
        let state = test_state();
        ready(&state);
        placement(&state, "placement", WORKSPACE, NOW);
        settings(
            &state,
            json!({"media":[allowance("only", settings_scope, kind, 1)]}),
        );
        let mut body = video(2 * DOLLAR);
        body["media"]["kind"] = json!(request_kind);
        body["media"]["output"] = json!(format!("One {request_kind}, 4 s"));
        let card = file(&state, body).await;
        assert_eq!(card["scope"]["media"]["reason"], "allowance");
        assert_eq!(
            card["words"]["facts"][5]["label"],
            phrase(
                "media_allowance",
                json!({"media_scope":scope, "kind":wire_kind})
            )
        );
        assert_eq!(card["words"]["facts"][5]["value"], room(DOLLAR, DOLLAR));
        assert_eq!(card["words"]["facts"].as_array().unwrap().len(), 6);
    }
}

fn room(cap: u64, remaining: u64) -> Value {
    phrase(
        "media_balance",
        json!({
            "limit":{"nanos":cap, "currency":"USD"},
            "left":{"nanos":remaining, "currency":"USD"},
        }),
    )
}

#[tokio::test]
async fn media_words_distinguish_the_limit_from_the_room_left() {
    let state = test_state();
    ready(&state);
    settings(
        &state,
        json!({"overall":{"day_usd":3}, "at_limit":"card", "media":[
            allowance("video", json!({"overall":true}), "video", 2)
        ]}),
    );
    let mut earlier = video(DOLLAR);
    earlier["request_id"] = json!("earlier");
    assert_eq!(verdict(&state, earlier, NOW)["decision"], "allow");

    let card = file(&state, video(3 * DOLLAR)).await;
    let media = &card["scope"]["media"];
    let words = card["words"]["facts"].as_array().unwrap();
    assert_eq!(words.len(), 7);
    for (row, fact, cap, left) in [
        (&media["allowances"], &words[5], 2 * DOLLAR, DOLLAR),
        (&media["limits"], &words[6], 3 * DOLLAR, 2 * DOLLAR),
    ] {
        let [row] = row.as_array().unwrap().as_slice() else {
            panic!("expected one balance row: {row}");
        };
        let scope_cap = row["limit_nanos"].as_u64().unwrap();
        let scope_left = row["remaining_nanos"].as_u64().unwrap();
        assert_eq!((scope_cap, scope_left), (cap, left));
        assert_eq!(fact["value"], room(scope_cap, scope_left));
    }
}

#[tokio::test]
async fn media_words_keep_ordinary_limits_in_filed_row_order() {
    let scopes = ["overall", "project", "alfonso", "sign_in"];
    for choice in scopes.map(Some).into_iter().chain([None]) {
        let mut limits = limits_only();
        let expected = choice.map_or(4, |_| 1);
        for scope in scopes
            .into_iter()
            .filter(|scope| choice.is_none_or(|one| one == *scope))
        {
            merge(&mut limits, upper_limit(scope));
        }
        if choice.is_none() {
            limits["media"] = json!([
                allowance("overall", json!({"overall":true}), "video", 1),
                allowance("project", json!({"project":PROJECT}), "all", 1),
            ]);
        }
        let mut body = video(2 * DOLLAR);
        body["credential_id"] = json!(SIGN_IN);
        let card = example(body, limits).await;
        let media = &card["scope"]["media"];
        let ordinary = media["limits"].as_array().unwrap();
        let allowances = media["allowances"].as_array().unwrap();
        let words = card["words"]["facts"].as_array().unwrap();
        assert_eq!(ordinary.len(), expected);
        assert_eq!(allowances.len(), if choice.is_none() { 2 } else { 0 });
        assert_eq!(words.len(), 5 + allowances.len() + expected);
        for (row, facts) in allowances.iter().zip(&words[5..]) {
            assert_eq!(
                facts["label"],
                phrase(
                    "media_allowance",
                    json!({"media_scope":row["scope"], "kind":row["covers"]})
                )
            );
        }
        for (row, facts) in ordinary.iter().zip(&words[5 + allowances.len()..]) {
            if let Some(scope) = choice {
                assert_eq!(row["scope"], scope);
            }
            assert_eq!(
                facts["label"],
                phrase("media_limit", json!({"scope":row["scope"], "period":"day"}))
            );
            assert_eq!(facts["value"], room(DOLLAR, DOLLAR));
        }
    }
}

#[tokio::test]
async fn media_words_and_legacy_cards_grant_the_same_reservation() {
    let mut body = video(DOLLAR);
    body["max_cost_nanos"] = json!(2 * DOLLAR);
    let mut replies = Vec::new();
    for request in [body.clone(), no_output_facts(body)] {
        let state = test_state();
        ready(&state);
        settings(&state, json!({"overall":{"day_usd":5}}));
        let pending = verdict(&state, request.clone(), NOW);
        let id = pending["card_id"].as_str().unwrap();
        cards::tests::approve_once_with_words(&state, id, NOW).await;
        let mut granted = verdict(&state, request.clone(), NOW);
        assert_eq!(granted["decision"], "allow");
        assert_eq!(
            verdict(&state, no_output_facts(request.clone()), NOW),
            granted
        );
        assert_eq!(overall_held(&state, NOW), 2 * DOLLAR);
        let request_id = request["request_id"].as_str().unwrap();
        state.with_budget_ledger(|ledger, _, _| {
            let hold = ledger.holds.by_request(request_id).unwrap();
            let terms = hold.terms(request_id).unwrap();
            assert_eq!(terms.est_cost_nanos, Some(DOLLAR));
            assert_eq!(terms.max_cost_nanos, Some(2 * DOLLAR));
            assert!(terms.output_facts.is_none());
        });
        assert!(granted["hold_id"].is_string());
        granted["hold_id"] = json!("example-hold");
        replies.push(granted);
    }
    assert_eq!(replies[0], replies[1]);
}
