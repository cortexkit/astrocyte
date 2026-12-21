//! Turn keys served by the live feed and cache history handlers.

use std::{fmt::Write as _, path::Path, sync::atomic::AtomicBool};

use astrocyte_core::attribution::{self, Page, Publisher};
use cortexkit_bus_naming::AccountNames;
use rusqlite::{params, Connection};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use subc_client_rs::{async_trait, HandlerOutcome};

use crate::refresher::harness_drain::HarnessSource;
use crate::refresher::thalamus_payer_source::ThalamusPayerSource;
use crate::state::{test_state, SharedState};
use crate::step_feed::{record_steps_for_test, TestStep};
use crate::test_support::thalamus_payer::{insert_recorded_row, open_store};

const AT: i64 = 4_000_000_000_000;
const SESSION: &str = "ses_synthetic_turn_samples";
const TURN_A: &str = "run_synthetic_turn_a";
const TURN_B: &str = "run_synthetic_turn_b";
const MODEL_TURN: &str = "run-sid-SyntheticTurn";
const ANTIGRAVITY_TURN: &str = "run_synthetic_antigravity";
const DIR: &str = concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/test-vectors/usage-steps-turn-v1"
);

fn runner(state: &SharedState, runner: &str, harness: &str, step: &str, run: &str, at: i64) {
    let names = AccountNames::derive("box_feed").unwrap();
    let (subject, body) = crate::runner_steps::test_event(&names, "minimal", runner, |body| {
        body["harness"] = json!(harness);
        if runner != "broca" && harness != "antigravity" {
            body["harness_step_ref"] = json!(step);
        }
        body["attempt_id"] = json!(step);
        body["run_id"] = json!(run);
        body["session"] = json!(SESSION);
        body["started_at_ms"] = json!(at);
        body["finished_at_ms"] = json!(at + 1);
    });
    crate::runner_steps::admit(state, &subject, &body);
}

fn file(state: &SharedState, step: &str, at: i64) {
    record_steps_for_test(
        state,
        "pi",
        &[TestStep {
            occurred_at_ms: at,
            ..TestStep::now(SESSION, step)
        }],
        false,
    )
    .unwrap();
}

fn payer_v2(store: &Connection) {
    store
        .execute_batch(
            "ALTER TABLE payer_record ADD COLUMN admission_id TEXT;
             ALTER TABLE payer_record ADD COLUMN turn_id TEXT;
             ALTER TABLE payer_record ADD COLUMN run_id TEXT;
             UPDATE payer_meta SET value='2' WHERE key='schema_version';",
        )
        .unwrap();
}

fn payer_call(store: &Connection, step: &str, turn: &str, at: i64) {
    insert_recorded_row(
        store,
        &json!({"attempt_id":format!("attempt_{step}"), "harness":"pi", "session":SESSION,
               "request_kind":"main", "step_ref":step, "recorded_at_ms":at,
               "provider":"anthropic", "model":"model", "auth_selection":"synthetic-login"}),
    );
    store
        .execute(
            "UPDATE payer_record SET turn_id=?2,run_id=?3 WHERE step_ref=?1",
            params![step, format!("turn_{turn}"), turn],
        )
        .unwrap();
}

fn drain(state: &SharedState, source: &ThalamusPayerSource) {
    source
        .drain_for_health(state, AT, &AtomicBool::new(false))
        .unwrap();
}

fn assign_job(state: &SharedState) {
    let page = Page {
        facts: vec![json!({
            "fact_id":"synthetic-turn-samples-job",
            "subject":{"kind":"session", "runner":"thalamus-harness", "harness":"pi", "session":SESSION},
            "effective_from_ms":AT - 1, "recorded_at_ms":AT - 1, "workload":"mason",
            "job":{"kind":"worker", "id":"bg_synthetic_turn_samples"},
        })],
        through: json!(0),
        next: None,
    };
    state
        .ordered_write(|tx| {
            let changed = attribution::commit_page(tx, Publisher::Prefrontal, None, &page, AT)?;
            assert!(changed);
            Ok(((), changed))
        })
        .unwrap();
}

fn cache(state: &SharedState) -> Value {
    crate::ops::dispatch(
        state,
        crate::ops::OP_CACHE_STEPS,
        json!({"harness":"pi", "session":SESSION}),
    )
    .unwrap()
}

fn feed(state: &SharedState, params: Value) -> Value {
    let HandlerOutcome::Response(reply) = crate::step_feed::read_outcome(state, params) else {
        panic!("feed read refused");
    };
    serde_json::from_slice::<Value>(&reply).unwrap()["result"].clone()
}

fn row<'a>(page: &'a Value, list: &str, step: &str) -> &'a Value {
    page[list]
        .as_array()
        .unwrap()
        .iter()
        .find(|row| row["step_ref"] == step)
        .unwrap_or_else(|| panic!("{step} is not in {list}: {page}"))
}

#[test]
fn step_turn_served_vectors_match_real_handlers() {
    let state = test_state();
    let home = tempfile::tempdir().unwrap();
    let store = open_store(home.path());
    let source = ThalamusPayerSource::from_data_home(home.path().to_owned());
    payer_v2(&store);
    assign_job(&state);

    runner(&state, "thalamus-harness", "pi", "first", TURN_A, AT);
    let runner_feed = feed(&state, json!({}));
    let runner_cache = cache(&state);
    let first = row(&runner_feed, "rows", "first");
    assert_eq!(first["source"], "runner");
    assert_eq!(first["run_id"], TURN_A);
    assert_eq!(runner_cache["steps"], json!([]));

    // Two turns of the same job and session have distinct run keys.
    for (step, turn, at) in [
        ("first", TURN_A, AT),
        ("second", TURN_A, AT + 1),
        ("third", TURN_B, AT + 2),
    ] {
        payer_call(&store, step, turn, at);
    }
    drain(&state, &source);
    for (step, at) in [
        ("first", AT),
        ("second", AT + 1),
        ("third", AT + 2),
        ("late", AT + 3),
        ("local", AT + 4),
    ] {
        file(&state, step, at);
    }

    runner(&state, "broca", "pi", "model-step", MODEL_TURN, AT + 5);
    runner(
        &state,
        "thalamus-harness",
        "antigravity",
        "ag-attempt",
        ANTIGRAVITY_TURN,
        AT + 6,
    );
    let file_feed = feed(&state, json!({}));
    let file_cache = cache(&state);
    for (step, turn) in [("first", TURN_A), ("second", TURN_A), ("third", TURN_B)] {
        let served = row(&file_feed, "rows", step);
        assert_eq!(served["source"], "file");
        assert_eq!(served["run_id"], turn, "feed: {step}");
        assert_eq!(
            row(&file_cache, "steps", step)["run_id"],
            turn,
            "cache: {step}"
        );
    }
    assert_ne!(row(&file_feed, "rows", "first")["cursor"], first["cursor"]);
    for (step, turn) in [("model-step", MODEL_TURN), ("ag-attempt", ANTIGRAVITY_TURN)] {
        let served = row(&file_feed, "rows", step);
        assert_eq!(served["source"], "runner");
        assert_eq!(served["run_id"], turn);
    }
    for step in ["late", "local"] {
        assert!(row(&file_feed, "rows", step).get("run_id").is_none());
        assert!(row(&file_cache, "steps", step).get("run_id").is_none());
    }

    payer_call(&store, "late", TURN_B, AT + 3);
    drain(&state, &source);
    let late_feed = feed(&state, json!({"after":file_feed["through"]}));
    let late_cache = cache(&state);
    assert_eq!(late_feed["rows"].as_array().unwrap().len(), 1);
    let revised = row(&late_feed, "rows", "late");
    assert_eq!(revised["run_id"], TURN_B);
    assert_ne!(revised["cursor"], row(&file_feed, "rows", "late")["cursor"]);
    let mut before = row(&file_cache, "steps", "late").clone();
    before["run_id"] = json!(TURN_B);
    assert_eq!(row(&late_cache, "steps", "late"), &before);

    state.rebuild_recent_steps();
    let query = serde_json::from_value::<astrocyte_core::cache_diagnostics::CacheStepsRequest>(
        json!({"harness":"pi", "session":SESSION}),
    )
    .unwrap()
    .validate()
    .unwrap();
    assert!(state.recent_steps_answer(&query).is_some());
    assert_eq!(cache(&state), late_cache);

    save_vectors([
        ("01-runner-feed.json", runner_feed),
        ("02-runner-cache.json", runner_cache),
        ("03-file-feed.json", file_feed),
        ("04-file-cache.json", file_cache),
        ("05-late-link-feed.json", late_feed),
        ("06-late-link-cache.json", late_cache),
    ]);
}

#[test]
fn step_turn_legacy_file_row_gets_the_stored_key_at_read_time() {
    let state = test_state();
    let home = tempfile::tempdir().unwrap();
    let store = open_store(home.path());
    let source = ThalamusPayerSource::from_data_home(home.path().to_owned());
    payer_v2(&store);
    payer_call(&store, "legacy", TURN_A, AT);
    drain(&state, &source);
    file(&state, "legacy", AT);
    // Put an immutable row in the old format at the end of the feed. Its
    // ledger call and payer link are already present, and no refresh runs.
    state
        .with_conn(|conn| {
            conn.execute(
                "INSERT INTO step_feed(harness,step_ref,source,session,committed_at_ms,row_json)
             SELECT harness,step_ref,source,session,committed_at_ms,json_remove(row_json,'$.run_id')
             FROM step_feed WHERE step_ref='legacy' ORDER BY feed_cursor DESC LIMIT 1",
                [],
            )
            .map_err(|error| error.to_string())?;
            Ok(())
        })
        .unwrap();
    let page = feed(&state, json!({"harness":"pi", "session":SESSION}));
    assert_eq!(row(&page, "rows", "legacy")["cursor"], page["through"]);
    assert_eq!(row(&page, "rows", "legacy")["run_id"], TURN_A);
    assert_eq!(row(&cache(&state), "steps", "legacy")["run_id"], TURN_A);
}

#[tokio::test]
async fn step_turn_late_payer_link_notifies_and_overrides_the_runner_key() {
    use crate::{step_feed::NoticeSink, test_support::HANG_GUARD};
    use tokio::sync::{mpsc, watch};

    struct Sink(mpsc::UnboundedSender<Value>);

    #[async_trait]
    impl NoticeSink for Sink {
        async fn emit(&self, notice: Vec<u8>) -> Result<(), String> {
            self.0
                .send(serde_json::from_slice(&notice).unwrap())
                .map_err(|error| error.to_string())
        }

        async fn ended(&self) {
            std::future::pending::<()>().await;
        }
    }

    let state = test_state();
    let home = tempfile::tempdir().unwrap();
    let store = open_store(home.path());
    let source = ThalamusPayerSource::from_data_home(home.path().to_owned());
    payer_v2(&store);
    runner(&state, "thalamus-harness", "pi", "late", TURN_A, AT);
    let params = json!({"harness":"pi", "session":SESSION});
    let runner_page = feed(&state, params.clone());
    assert_eq!(row(&runner_page, "rows", "late")["run_id"], TURN_A);
    file(&state, "late", AT);
    let before = feed(&state, params.clone());
    assert!(row(&before, "rows", "late").get("run_id").is_none());

    let (sent, mut notices) = mpsc::unbounded_channel();
    let sink = Sink(sent);
    let (stop, stopping) = watch::channel(false);
    let stream = crate::step_feed::subscribe(&state, params, &sink, stopping);
    tokio::pin!(stream);
    tokio::select! {
        biased;
        outcome = &mut stream => panic!("subscription ended before the link committed: {outcome:?}"),
        () = async {
            assert_eq!(state.step_feed().open_subscriptions(), 1);
            payer_call(&store, "late", TURN_B, AT);
            drain(&state, &source);
            let notice = tokio::time::timeout(HANG_GUARD, notices.recv()).await.unwrap().unwrap();
            let after = feed(&state, json!({"after":before["through"]}));
            let revised = row(&after, "rows", "late");
            assert_ne!(before["through"], notice["through"]);
            assert_eq!(revised["cursor"], notice["through"]);
            assert_eq!(revised["source"], "file");
            assert_eq!(revised["run_id"], TURN_B);
            assert_eq!(row(&cache(&state), "steps", "late")["run_id"], TURN_B);
            // Replaying the same payer snapshot must not publish the turn again.
            drain(&state, &source);
            assert_eq!(feed(&state, json!({"after":after["through"]}))["rows"], json!([]));
        } => {}
    }
    stop.send(true).unwrap();
    assert!(matches!(
        tokio::time::timeout(HANG_GUARD, stream).await.unwrap(),
        HandlerOutcome::Streamed
    ));
}

fn save_vectors(frames: [(&str, Value); 6]) {
    let regenerate = std::env::var_os("ASTROCYTE_REGENERATE_STEP_TURNS").is_some();
    if regenerate {
        std::fs::create_dir_all(DIR).unwrap();
    }
    let save = |file, bytes: &[u8]| {
        let path = Path::new(DIR).join(file);
        if regenerate {
            std::fs::write(path, bytes).unwrap();
        } else {
            assert_eq!(std::fs::read(path).unwrap(), bytes, "{file}");
        }
    };
    let mut sums = String::new();
    let mut table = String::new();
    for (file, result) in frames {
        let mut bytes = serde_json::to_vec_pretty(&json!({"result":result})).unwrap();
        bytes.push(b'\n');
        let hash = format!("{:x}", Sha256::digest(&bytes));
        writeln!(sums, "{hash}  {file}").unwrap();
        writeln!(table, "| `{file}` | `{hash}` |").unwrap();
        save(file, &bytes);
    }
    save("SHA256SUMS", sums.as_bytes());
    save(
        "README.md",
        format!(
            "# Usage step turns v1\n\n\
         Synthetic replies from `usage.steps.read` and `usage.cache.steps`. All identities,\n\
         times and counts are invented. The first pair shows a runner row before its file\n\
         arrives, with no cache history yet. The second shows its file replacement, two\n\
         steps sharing a turn, a different turn of the same job, and two keyless steps.\n\
         The last feed page reads `after` the second feed reply's `through`: the late\n\
         payer link revises one file row, while its cache cursor is unchanged. The other\n\
         keyless step comes from a local file and stays keyless.\n\n\
         `run_id` is the recorded turn, not the job or billing group. Model Runner and\n\
         Antigravity turns come from runner rows only; cache history covers only file\n\
         harnesses. Feed and cache cursors are separate.\n\n\
         Regenerate this unpublished set with `ASTROCYTE_REGENERATE_STEP_TURNS=1 cargo test\n\
         --workspace --locked step_turn_served_vectors_match_real_handlers`.\n\n\
         | File | SHA-256 |\n| --- | --- |\n{table}"
        )
        .as_bytes(),
    );
}
