# Source and regeneration

The v2.2 test uses the same recorder and synthetic requests as
[usage-runs-v2.1](../usage-runs-v2.1/SOURCE.md). The recorder opens fresh migrated
stores, drains the Runs projection and valuation for closed periods, and calls
the real Runs read dispatch. Only `totals.deduced` changed: it omits unspread
fees, which remain in `totals.unspread_fees`.

From the repository root, run:

```sh
ASTROCYTE_EXPORT_RUNS_V2_VECTORS=1 cargo test --workspace --locked runs_v2_vectors_v2_2 -- --nocapture
```

Each `VECTOR` line gives `dir`, `name` and the exact `content` string. Write the
UTF-8 bytes of `content` to `test-vectors/<dir>/<name>` under
`crates/astrocyte-module`, without adding a newline. Re-run the test with the
export flag unset to verify the checked-in bytes and checksums.
