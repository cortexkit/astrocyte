//! A Model Runner step that a subscription pays from bought credit asks first. Its
//! covered steps ask nothing, although their facts name the same run and sign-in.

use super::*;
use astrocyte_core::charge_basis::{VaultBasis, VaultBasisSource};
use astrocyte_core::fact::ChargeBasis;

const KIND: SignInKind = SignInKind {
    provider: "openai",
    method: "chatgpt",
    model: "gpt-fixture",
};
/// Replaces the samples' `example-subscription`. The price of bought credit is found by
/// the provider and the sign-in method, and both are read from names of this form.
const SUBSCRIPTION: &str = "chatgpt:openai:example";
const TOKEN_NANOS: i64 = 3_000;
const CENT: i64 = 10_000_000;
const SCOPES: [(&str, Option<&str>); 4] = [
    ("overall", None),
    ("alfonso", Some("example-alfonso")),
    ("project", Some("example-project")),
    ("sign_in", Some(SUBSCRIPTION)),
];

fn questions(name: &str) -> Vec<Value> {
    let path = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("test-vectors/broca-paid-extras-v1")
        .join(format!("{name}.request.json"));
    let list: Vec<Value> = serde_json::from_str(&std::fs::read_to_string(path).unwrap()).unwrap();
    list.into_iter()
        .map(|question| {
            assert_eq!(question["method"], OP_VERDICT);
            let mut params = question["params"].clone();
            assert_eq!(params["credential_id"], "example-subscription");
            params["credential_id"] = json!(SUBSCRIPTION);
            params
        })
        .collect()
}

struct Run {
    directory: tempfile::TempDir,
    state: SharedState,
    peer: Option<CatalogPeer>,
    id: String,
    settings: Value,
    facts: i64,
}

impl Run {
    fn path(&self) -> PathBuf {
        self.directory.path().join("run-index.db")
    }

    fn new(id: &str, settings: Value) -> Self {
        let directory = tempfile::tempdir().unwrap();
        model_runner::create_store(&directory.path().join("run-index.db"), "questions", 1);
        let state = leased_test_state(&directory);
        let peer = Some(KIND.catalog(&state));
        let run = Self {
            directory,
            state,
            peer,
            id: id.into(),
            settings,
            facts: 0,
        };
        run.configure();
        run.status(NOW);
        run
    }

    fn configure(&self) {
        self.state.replace_vault_charge_bases(
            [(
                SUBSCRIPTION.to_owned(),
                VaultBasis {
                    basis: ChargeBasis::SubscriptionIncluded,
                    source: Some(VaultBasisSource::Plan),
                },
            )]
            .into(),
        );
        limits(&self.state, self.settings.clone());
    }

    fn status(&self, now: i64) -> Value {
        budget_status(&self.state, now)
    }

    fn ask(&self, question: &Value, now: i64) -> Value {
        budget_verdict_for_module_with_clock(&self.state, question, "broca", || now).unwrap()
    }

    /// One answered step, called at `at` and read at `read`.
    fn bill(&mut self, step: i64, paid: bool, tokens: i64, at: i64, read: i64) {
        let mut fact = KIND.attempt(step, "fixture-account", paid, None);
        fact.as_object_mut().unwrap().remove("admission_id");
        fact["run_id"] = json!(self.id);
        fact["auth_selection"] = json!(SUBSCRIPTION);
        fact["resolved_credential_id"] = json!(SUBSCRIPTION);
        fact["usage_by_model"][0]["usage"]["input_tokens"] = json!(tokens);
        fact["sent_at_ms"] = json!(at);
        fact["recorded_at_ms"] = json!(at + 1);
        self.facts += 1;
        append(&self.path(), self.facts, &fact);
        rusqlite::Connection::open(self.path())
            .unwrap()
            .execute(
                "UPDATE export_facts SET run_id=?1 WHERE export_seq=?2",
                rusqlite::params![self.id, self.facts],
            )
            .unwrap();
        self.read(1, read);
    }

    fn read(&self, expected: usize, now: i64) {
        let source = model_runner::source(&self.path());
        let drained = drain_once(&self.state, &source, BROCA_SOURCE_KEY, 100, now).unwrap();
        assert_eq!(drained.events_recorded, expected, "{drained:?}");
        assert_eq!(drained.quarantined_redeliveries, 0);
        run_pricing_pass(&self.state, now, &AtomicBool::new(false)).unwrap();
    }

    /// The same amounts stand in every limit that the question names.
    fn expect(&self, context: &str, spent: i64, held: i64, now: i64) {
        let status = self.status(now);
        for (scope, key) in SCOPES {
            let row = key.map_or(&status[scope], |key| &status[scope][key]);
            assert_eq!(
                (&row["day"]["priced_nanos"], &row["day"]["held_nanos"]),
                (&json!(spent), &json!(held)),
                "{context}: {scope} {row}"
            );
        }
    }

    fn restart(mut self, reread: bool) -> Self {
        self.state.flush_budget_mirror().unwrap();
        drop(self.state);
        if let Some(peer) = self.peer.take() {
            let _ = peer.finish();
        }
        if reread {
            rusqlite::Connection::open(self.directory.path().join("run-index.db"))
                .unwrap()
                .execute("UPDATE export_meta SET source_epoch=source_epoch+1", [])
                .unwrap();
        }
        self.state = leased_test_state(&self.directory);
        crate::hydrate_startup(&self.state);
        self.peer = Some(KIND.catalog(&self.state));
        self.configure();
        self
    }
}

fn every_limit() -> Value {
    json!({
        "overall":{"day_usd":1}, "alfonso":{"example-alfonso":{"day_usd":1}},
        "project":{"example-project":{"day_usd":1}}, "sign_in":{(SUBSCRIPTION):{"day_usd":1}},
        "time_zone":"UTC", "at_limit":"refuse"
    })
}

#[test]
fn a_covered_step_of_model_runner_asks_nothing() {
    assert!(questions("01-covered-step").is_empty());
}

#[test]
fn a_credit_paid_step_counts_in_every_limit_that_its_question_names() {
    let question = questions("02-paid-step").remove(0);
    let id = question["request_id"].as_str().unwrap();
    let estimate = question["est_cost_nanos"].as_i64().unwrap();
    for (scope, key) in SCOPES {
        // One limit of a cent at a time, so the refusal below is this one's.
        let limit = json!({"day_usd":0.01});
        let row = key.map_or_else(|| limit.clone(), |key| json!({(key):limit}));
        let mut run = Run::new(
            id,
            json!({(scope):row, "time_zone":"UTC", "at_limit":"refuse"}),
        );
        hold(&run.ask(&question, NOW + 1));

        let mut next = question.clone();
        next["request_id"] = json!("another-run");
        next["est_cost_nanos"] = json!(CENT - estimate + 1);
        let refused = run.ask(&next, NOW + 2);
        assert_eq!(refused["decision"], "refuse", "{scope}: {refused}");
        assert_eq!(refused["limit"]["scope"], scope, "{refused}");
        assert_eq!(refused["limit"]["spent_nanos"], estimate, "{refused}");

        // The bill replaces the estimate, and the limit goes by it.
        run.bill(1, true, 20, NOW + 3, NOW + 4);
        run.status(NOW + 4);
        next["est_cost_nanos"] = json!(CENT - 20 * TOKEN_NANOS + 1);
        next["request_id"] = json!("a-third-run");
        let refused = run.ask(&next, NOW + 5);
        assert_eq!(refused["decision"], "refuse", "{scope}: {refused}");
        assert_eq!(refused["limit"]["spent_nanos"], 20 * TOKEN_NANOS);
        next["est_cost_nanos"] = json!(CENT - 20 * TOKEN_NANOS);
        next["request_id"] = json!("a-fourth-run");
        hold(&run.ask(&next, NOW + 6));
    }
}

#[test]
fn covered_steps_neither_need_nor_move_the_hold_of_a_credit_paid_step() {
    let question = questions("03-covered-to-paid").remove(0);
    let id = question["request_id"].as_str().unwrap();
    let estimate = question["est_cost_nanos"].as_i64().unwrap();
    let mut run = Run::new(id, every_limit());
    run.bill(1, false, 1_000_000, NOW + 1, NOW + 2);
    run.expect("a covered step", 0, 0, NOW + 3);

    let hold_id = hold(&run.ask(&question, NOW + 20)).to_owned();
    run.expect("the first paid step asks", 0, estimate, NOW + 21);
    run.bill(2, false, 1_000_000, NOW + 10, NOW + 22);
    run.expect("a covered step billed late", 0, estimate, NOW + 23);
    run = run.restart(false);
    run.expect("after a restart", 0, estimate, NOW + 24);
    run.bill(3, true, 8, NOW + 25, NOW + 26);
    run.expect("the paid step is billed", 8 * TOKEN_NANOS, 0, NOW + 27);
    run.bill(4, false, 1_000_000, NOW + 28, NOW + 29);
    run.expect("a covered step after it", 8 * TOKEN_NANOS, 0, NOW + 30);

    let mut step = question.clone();
    step["request_id"] = json!(format!("{id}:step-6"));
    step["hold_id"] = json!(hold_id);
    step["est_cost_nanos"] = json!(30_000);
    assert_eq!(hold(&run.ask(&step, NOW + 50)), hold_id);
    run.expect("the next paid step asks", 8 * TOKEN_NANOS, 30_000, NOW + 51);
    run.bill(5, false, 1_000_000, NOW + 40, NOW + 52);
    run.bill(7, false, 1_000_000, NOW + 53, NOW + 54);
    run.expect("covered steps around it", 8 * TOKEN_NANOS, 30_000, NOW + 55);
    run.bill(6, true, 10, NOW + 56, NOW + 57);
    run.expect(
        "the second paid step is billed",
        18 * TOKEN_NANOS,
        0,
        NOW + 58,
    );

    for (reread, recorded) in [(false, 0), (true, 7)] {
        run = run.restart(reread);
        run.read(recorded, NOW + 60);
        run.expect("read again", 18 * TOKEN_NANOS, 0, NOW + 61);
    }
}

#[test]
fn an_unused_hold_ends_at_once_although_the_run_had_covered_steps() {
    let question = questions("03-covered-to-paid").remove(0);
    let id = question["request_id"].as_str().unwrap();
    let estimate = question["est_cost_nanos"].as_i64().unwrap();
    // The bill of the covered step can arrive before or after the question.
    for billed_late in [false, true] {
        let mut run = Run::new(id, every_limit());
        if !billed_late {
            run.bill(1, false, 1_000_000, NOW + 1, NOW + 2);
        }
        let hold_id = hold(&run.ask(&question, NOW + 20)).to_owned();
        if billed_late {
            run.bill(1, false, 1_000_000, NOW + 1, NOW + 21);
        }
        run.expect("asked", 0, estimate, NOW + 21);
        let released = dispatch_with_clock(
            &run.state,
            OP_BUDGET_RELEASE,
            json!({"hold_id":hold_id,"nothing_sent":true}),
            || NOW + 22,
        )
        .unwrap();
        assert_eq!(released, json!({"released":true}));
        let context = format!("given back unused, covered step billed late: {billed_late}");
        run.expect(&context, 0, 0, NOW + 23);
    }
}
