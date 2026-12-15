# Source and regeneration

The recorder in `crates/astrocyte-module/src/runs_vectors/v2_4.rs` uses
synthetic IDs and fresh stores. It runs the v2.3 cases again, records lifecycle
bodies in the normal ledger, and drains Model Runner attempts from a synthetic
export store. Each response comes from the real `usage.runs.detail` dispatch
with `v: 2` and the run or job key shown in the response.

From the repository root, run:

```sh
ASTROCYTE_EXPORT_RUNS_V2_VECTORS=1 cargo test --workspace --locked runs_v2_vectors_v2_4 -- --nocapture
```

Each `VECTOR` line gives `dir`, `name` and the exact `content` string. Write the
UTF-8 bytes of `content` to `test-vectors/<dir>/<name>` under
`crates/astrocyte-module`, without adding a newline. Re-run the test with the
export flag unset to verify the checked-in bytes and checksums. The JSON files
shared with v2.3 must match the published bytes; do not edit the v2.3 set.
