use serde_json::{json, Value};
use sha2::{Digest, Sha256};

use crate::state::SharedState;

pub(crate) const PI: &str =
    include_str!("../test-vectors/thalamus-moved-session-billing-roots-v1/pi-roots.json");
pub(crate) const CLAUDE: &str =
    include_str!("../test-vectors/thalamus-moved-session-billing-roots-v1/claude-code-roots.json");
pub(crate) const OPENCODE: &str =
    include_str!("../test-vectors/thalamus-moved-session-billing-roots-v1/opencode2-roots.json");

#[test]
fn moved_session_root_vectors_match_thalamus_checksums() {
    for (name, sample, digest) in [
        (
            "Pi",
            PI,
            "f9c9e0d7071ea1fe1c2ad5c2785be9b998e19cd239bc419c88bf6cc3a29bc26a",
        ),
        (
            "Claude Code",
            CLAUDE,
            "3beed8b41fa5f4e79ee69cd6e2cf0da0dc783f2e973cffd7e4801bcd1b664dec",
        ),
        (
            "OpenCode 2",
            OPENCODE,
            "7fb8c952e80ea2742971766b6b18e37c4ec2566a2f1966583f340068e738946f",
        ),
    ] {
        assert_eq!(
            format!("{:x}", Sha256::digest(sample.as_bytes())),
            digest,
            "{name}"
        );
    }
}

pub(crate) fn root(sample: &str) -> Value {
    serde_json::from_str::<Value>(sample).unwrap()["roots"][0].clone()
}

pub(crate) fn pad_copied_prefix(mut prefix: String, root: &Value) -> String {
    let cutoff = usize::try_from(root["imported_through_bytes"].as_u64().unwrap()).unwrap();
    assert_eq!(prefix.pop(), Some('\n'));
    prefix.push_str(&" ".repeat(cutoff - prefix.len() - 1));
    prefix.push('\n');
    assert_eq!(prefix.len(), cutoff);
    prefix
}

pub(crate) fn feed(state: &SharedState) -> Vec<Value> {
    crate::ops::dispatch(state, crate::ops::OP_STEPS_READ, json!({})).unwrap()["rows"]
        .as_array()
        .unwrap()
        .clone()
}

pub(crate) fn cutoff_refusals(state: &SharedState, source: &str) -> Vec<String> {
    state
        .with_conn(|conn| {
            let mut query = conn
                .prepare("SELECT reason FROM set_aside_record WHERE source_key=?1")
                .unwrap();
            Ok(query
                .query_map([source], |r| r.get(0))
                .unwrap()
                .collect::<rusqlite::Result<_>>()
                .unwrap())
        })
        .unwrap()
}
