# plans-table-v1

Synthetic request and reply vectors for the Plans table view of
`spend.multiplier.report`: `{"from_ms":…,"to_ms":…,"view":"table"}`. Every
reply comes from real `ops::dispatch` on an isolated, migrated store against a
real read connection. Successful replies also pass through the route reply
adapter (`route_reply::from_dispatch`), and refusals are serialized as the
route's `ErrorBody`. All provider names, plan keys, model names, account
references, pool keys and amounts are invented; no real store, account, email
or spending record is used.

Each `<case>.json` file is compact JSON followed by a newline:
`{"request":{"method":"spend.multiplier.report","params":{…}},"reply":{"result":{"latest":[…],"series":[…]}}}`.
`refusals.json` is compact JSON followed by a newline with shape
`{"cases":[{"request":{"method":"spend.multiplier.report","params":{…}},"error":{…}},…]}`
where `error` is the wire error body (`code`, `message` and any other members
`ErrorBody` serializes).

| File | Contract case |
|---|---|
| `table.json` | Wide-range `view: "table"` over a store with four claude pool heads (one subset pool with a two-model `pool_models` list and `low_resolution: true`, one missing-list placeholder with null `multiplier`, `fee_multiplier` and `pool_models`, one ineligible `all` pool with null `multiplier` but numeric `fee_multiplier`), plus codex and antigravity heads. `series` holds the matching heads, the reconciled correction of yesterday's head, a retired pool's earlier daily point that has no current head, a legacy-only key, a legacy null-`plan` row and a legacy opaque key. Legacy rows for pools with scoped history, superseded rows and `pool_retired` rows are absent. |
| `table-narrow-range.json` | One-millisecond range `[yesterday, yesterday + 1)` (`interval_end_ms` lower bound inclusive, upper bound exclusive). `latest` is byte-identical to `table.json`'s `latest`; `series` keeps only rows ending in the narrow range. |
| `full-omitted-view.json` | The wide range without `view`: today's full diagnostic, unchanged, including `last_eligible`, `pool_id`, `interval_end_ms`, `routing_eligible`, `accounts_included` and calibration fields that the table omits. |
| `plans-table-244.json` | Target-scale `view: "table"` reply: 9 `latest` heads across three providers and 244 `series` points (including a daily point for a pool with no current head and a corrected historical head). Its exact wire reply body is under 60,000 bytes while its full diagnostic is more than four times larger. |
| `refusals.json` | Request and wire error pairs: `view: null`, `view: "full"`, an unknown `view` string, non-string `view`, an extra unknown member beside `view: "table"` and a missing `to_ms` are all refused `malformed`; empty, inverted and negative ranges with `view: "table"` are refused `invalid_range` exactly as without `view`. |

For `view: "table"`, the reply object has exactly `latest` and `series`. Each
`latest` row has exactly `quota_provider`, `plan`, `window_pool_key`,
`pool_scope`, `pool_models`, `window_minutes`, `fee_paid_nanos`,
`fee_multiplier`, `multiplier`, `low_resolution`, `eligibility_reasons`. Each
`series` row has exactly `quota_provider`, `plan`, `window_pool_key`,
`pool_scope`, `observation_day`, `fee_multiplier`. Values, units, floating-point
precision, types and explicit nulls match the full report member for member
(`low_resolution` is a boolean, `fee_paid_nanos` integer nanos, ratios JSON
numbers or null). Rows never contain `last_eligible`, `pool_id` or account
evidence, and `window_pool_key` keeps the stored spelling. Series order is the
full report's `(interval_end_ms, quota_provider, plan, window_pool_key)` order
even though `interval_end_ms` is not served in table rows.

The advertised params schema is closed (`additionalProperties: false`) with
required `from_ms` and `to_ms` and optional `"view": {"enum": ["table"]}`. The
full diagnostic and internal callers that pass `MultiplierReportRequest` to
`multiplier_report` directly are unchanged.

`plans_table_vectors_pin_real_dispatch_and_checksums` checks every file byte,
every `SHA256SUMS` entry, row parity against projecting the full report, schema
parity and the 60,000-byte bound. `SHA256SUMS` covers the five JSON files and
this README, not itself. This set is a synthetic contract fixture set, not a
tagged public release vector set.

To regenerate on a build server into an untracked writable directory, then copy
the files into `crates/astrocyte-module/test-vectors/plans-table-v1/`:

```sh
ASTROCYTE_EXPORT_PLANS_TABLE_VECTORS=/absolute/untracked/dir cargo test --workspace --locked plans_table_vectors_pin_real_dispatch_and_checksums
```

Run the same test without the environment variable to verify the pinned bytes
and checksums.
