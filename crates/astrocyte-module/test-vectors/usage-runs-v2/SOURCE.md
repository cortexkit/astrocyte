# Source and regeneration

`runs_v2_vectors_match_real_dispatch_and_sha256sums` opens fresh migrated stores,
commits lifecycle and ledger inputs, and dispatches list, rows and detail with a
fixed clock and synthetic machine ID. The job facts come from the checked-in
[Mason follow-up](../attribution-facts-v2/mason-follow-up.json) and
[worker retry](../attribution-facts-v2/worker-retry.json) publisher samples.
All other events, payer links, charges and facts are synthetic. A Pi call is
linked through a payer attempt, not a Thalamus lifecycle event.

## Requests

List and rows requests use `v: 2` and `[from_ms, to_ms) = [0, 250)` unless the
case notes otherwise. Lists default to showing only managed usage; enable
`include_unmanaged: true` for `list-with-unmanaged.json`.

The two `where` examples are:

```json
{"work":[{"workload":"mason"},{"workload":"sidekick","task":"prefrontal.sidekick.gather"}]}
```

```json
{"runner":[{"runner":"broca"},{"runner":"thalamus","harness":"pi"}]}
```

For `rows-work-left.json`, add `"status":["running"]` to the work filter and
refresh the keys returned before the Mason job succeeds. For
`rows-runner-left.json`, add `"alfonso":[null,"sample-head"]` to the runner
filter and refresh the keys returned before the Pi turn changes owners. Each
refresh uses the same range and filters that selected its keys.

Both detail requests use the Mason job's key. `detail-range.json` adds
`"from_ms":112,"to_ms":125`, leaving the item list unchanged. Both paging
requests use `limit: 2`; the continuation supplies the first page's `next`
as `after` after the late job link and the late start commit. The mismatched
cursor case instead changes `include_unmanaged` to `true`. The late-start rows
request sends the first page's two keys with the original range and filters.
The bad range spans 31 days plus one millisecond. The key-count refusal repeats
one valid key 201 times; the malformed-key refusal sends a BROCA `run_id` of `""`.

## Reproduce the bytes

```sh
ASTROCYTE_EXPORT_RUNS_V2_VECTORS=1 cargo test --workspace --locked runs_v2_vectors -- --nocapture
```

Each `VECTOR` line contains `dir`, `name` and the exact `content` string. Write
the UTF-8 bytes of `content` to `test-vectors/<dir>/<name>` under
`crates/astrocyte-module`, without adding a newline. Re-run the test with the
export flag unset to verify the checked-in files and checksums.
