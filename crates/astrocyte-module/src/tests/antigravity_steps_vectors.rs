//! Published replies of the four step reads for one Antigravity chat, served by
//! the operations' own handlers and compared with the files byte for byte.

use std::fmt::Write as _;
use std::path::Path;

use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use subc_client_rs::HandlerOutcome;

use super::antigravity_steps::{main_request, notice, title_request, Chat, Request};
use super::antigravity_steps::{AT, HARNESS, SESSION};
use crate::ops::{dispatch, OP_CACHE_SESSIONS, OP_CACHE_STEPS, OP_STEPS_READ, OP_STEPS_SUBSCRIBE};

const DIR: &str = concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/test-vectors/usage-cache-steps-antigravity-v1"
);

#[tokio::test]
async fn antigravity_step_samples_are_the_served_bytes() {
    let chat = Chat::new();
    chat.add_turn_columns();
    let filter = json!({"harness": HARNESS, "session": SESSION});
    let notice = notice(&chat.state, filter.clone(), || {
        chat.record(&[
            Request {
                run: Some("run_example_turn_a"),
                ..main_request("ag-attempt-1", AT, 2_000, 40_000)
            },
            Request {
                run: Some("run_example_turn_a"),
                ..title_request("ag-attempt-title", AT + 1_000)
            },
            Request {
                run: Some("run_example_turn_a"),
                outcome: "failed",
                usage: json!({}),
                ..main_request("ag-attempt-2", AT + 60_000, 0, 0)
            },
            Request {
                run: Some("run_example_turn_b"),
                ..main_request("ag-attempt-3", AT + 120_000, 33_000, 10_500)
            },
        ]);
    })
    .await;
    let since = json!({"since_ms": AT});
    let result = |op: &str, params: &Value| {
        let result = dispatch(&chat.state, op, params.clone()).unwrap();
        serde_json::to_vec(&json!({"result": result})).unwrap()
    };
    let HandlerOutcome::Response(read) =
        crate::step_feed::read_outcome(&chat.state, filter.clone())
    else {
        panic!("the feed read was refused");
    };
    let frames = [
        (
            "reply-cache-steps.json",
            OP_CACHE_STEPS,
            &filter,
            result(OP_CACHE_STEPS, &filter),
            "The chat's history. The first step has nothing to be compared with, the failed one reports no counts, and the third read back 10,500 of the 42,000 tokens the first left in the cache.",
        ),
        (
            "reply-cache-sessions.json",
            OP_CACHE_SESSIONS,
            &since,
            result(OP_CACHE_SESSIONS, &since),
            "The chat's summary: three steps, one of them a lost cache.",
        ),
        (
            "reply-steps-read.json",
            OP_STEPS_READ,
            &filter,
            read,
            "The same three steps in the live feed.",
        ),
        (
            "notice-steps-subscribe.json",
            OP_STEPS_SUBSCRIBE,
            &filter,
            notice,
            "The notice the chat's subscriber gets when the steps are recorded.",
        ),
    ];

    for (file, _, _, bytes, _) in &frames {
        let text = std::str::from_utf8(bytes).unwrap();
        assert!(!text.contains("title"), "{file} serves the title: {text}");
    }
    let history: Value = serde_json::from_slice(&frames[0].3).unwrap();
    let verdicts = history["result"]["steps"]
        .as_array()
        .unwrap()
        .iter()
        .map(|step| step["verdict"].as_str().unwrap())
        .collect::<Vec<_>>();
    assert_eq!(verdicts, ["cold_start", "unknown", "bust"]);

    let regenerate = std::env::var_os("ASTROCYTE_REGENERATE_ANTIGRAVITY_STEPS").is_some();
    if regenerate {
        std::fs::create_dir_all(DIR).unwrap();
    }
    let save = |file: &str, bytes: &[u8]| {
        let path = Path::new(DIR).join(file);
        if regenerate {
            std::fs::write(path, bytes).unwrap();
        } else {
            assert_eq!(std::fs::read(path).unwrap(), bytes, "{file}");
        }
    };
    let mut sums = String::new();
    let mut table = String::new();
    for (file, op, params, bytes, shows) in &frames {
        let hash = format!("{:x}", Sha256::digest(bytes));
        writeln!(sums, "{hash}  {file}").unwrap();
        writeln!(
            table,
            "| `{file}` | `{op}` `{params}` | {shows} | `{hash}` |"
        )
        .unwrap();
        save(file, bytes);
    }
    save("SHA256SUMS", sums.as_bytes());
    save("README.md", readme(&table).as_bytes());
}

fn readme(table: &str) -> String {
    format!(
        "# Antigravity steps v1\n\n\
         What astrocyte's four step reads serve for one Antigravity chat: the exact bytes of\n\
         the handlers, over a store the test fills through the payer source. All names, times\n\
         and counts are invented.\n\n\
         The chat sent three main requests and, after the first, a request for a title. The\n\
         title is recorded and paid for, but it is no step of the chat: it appears in no file,\n\
         and the third step is compared with the first one, not with the title's small prompt.\n\
         The failed request reports no counts, so they are left out. Its `prompt` of 0 is the\n\
         sum of nothing, and it is no dropped prompt. No step has a `cache_write`, because\n\
         Antigravity reports none. A step's `step_ref` is the id of its request, and `finish`\n\
         is the request's outcome.\n\n\
         | File | Request | Shows | SHA-256 |\n| --- | --- | --- | --- |\n{table}\n\
         Regenerate with `ASTROCYTE_REGENERATE_ANTIGRAVITY_STEPS=1 cargo test --workspace\n\
         --locked --lib antigravity_step_samples`. Without the switch the test compares every\n\
         file, this one included. Once the set is tagged its bytes stay as they are, and a\n\
         change gets a new folder.\n"
    )
}
