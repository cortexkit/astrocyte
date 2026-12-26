# Source and regeneration

The recorder in `crates/astrocyte-module/src/runs_vectors/v2_5.rs` uses synthetic
IDs and fresh stores. It records lifecycle events and priced calls in the normal
ledger, one for each computer, and an allowance for the key in the first. The other
computers answer through a fake daemon, which passes each request to the real
`spend.share.read` of that computer. Each response comes from the real
`usage.runs.list`, `usage.runs.rows` or `usage.runs.detail` dispatch with `v: 2`.
The recorder compares the totals with those of `spend.report` for the same range.

From the repository root, run:

```sh
ASTROCYTE_EXPORT_RUNS_V2_VECTORS=1 cargo test --workspace --locked runs_v2_vectors_v2_5 -- --nocapture
```

Each `VECTOR` line gives `dir`, `name` and the exact `content` string. Write the
UTF-8 bytes of `content` to `test-vectors/<dir>/<name>` under
`crates/astrocyte-module`, without adding a newline. Re-run the test with the
export flag unset to verify the checked-in bytes and checksums.
