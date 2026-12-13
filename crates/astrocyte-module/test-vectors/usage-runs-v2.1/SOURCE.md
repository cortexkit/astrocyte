# Source and regeneration

`runs_v2_vectors_v2_1_match_real_dispatch_and_sha256sums` opens fresh migrated
stores and uses synthetic IDs, a fixed machine ID and fixed clocks. It records
the lifecycle and ledger inputs, drains the Runs projection and valuation, and
calls the real Runs read dispatch.

## Requests

All requests use `v: 2`. The money examples use `[from_ms, to_ms) =
[0, 172800000)`, the first two UTC days of January 1970. A $200 monthly plan has
one covered call on day one and no calls on day two, so the first day's fee is
allocated to the paid job and the second day's fee is unspread. The job also
has a metered USD call, separate from the calls on the multi-currency run.
The covered call records cache writes with separate 5-minute and 1-hour units.

`rows-money.json` refreshes the list's two keys with the same range. Both job
detail requests use the listed job's key, the same range and `limit: 1`.
The continuation passes the first page's `next` as `after`. The Model Runner
detail uses the standalone run's key and the same range without a page limit.

The two Thalamus details use the turn key and omit the range. One reads the
turn before any payer link; the other reads it after two payer calls are
linked. Both host fields come from the earlier call's payer row. Its native
harness string differs from the Tracker's runner harness name.

`list-diagnostics.json` uses the same range as the money examples in a separate
store. The Model Runner call lacks attempt evidence, so it uses the base input
rate without testing the catalog's context tier. The catalog has no output
rate. A context summary and a Thalamus call without a payer link supply the
`not_a_run` and `recorded_before_run_data` groups, respectively. Attribution
facts supply the run's project, workspace, Alfonso, workload and task.

## Reproduce the bytes

```sh
ASTROCYTE_EXPORT_RUNS_V2_VECTORS=1 cargo test --workspace --locked runs_v2_vectors_v2_1 -- --nocapture
```

Each `VECTOR` line gives `dir`, `name` and the exact `content` string. Write the
UTF-8 bytes of `content` to `test-vectors/<dir>/<name>` under
`crates/astrocyte-module`, without adding a newline. Re-run the test with the
export flag unset to verify the checked-in bytes and checksums.
