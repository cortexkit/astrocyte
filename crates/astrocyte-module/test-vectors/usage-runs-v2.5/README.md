# usage-runs-v2.5

Synthetic response bodies for Runs requests with `v: 2`, for a key that has a free
amount every month. It adds to [usage-runs-v2.2](../usage-runs-v2.2/README.md) and
[usage-runs-v2.4](../usage-runs-v2.4/README.md), whose replies are unchanged: without
such a key, `cost` stays the recorded price and `totals.allowance_credit` is absent.
Each body is compact JSON with a `result` member and no final newline.

In every reply `cost` is what is billed after the free amount, and `deduced` counts
that billed cost. `list_value` is still the full price. `totals.allowance_credit` is
the free part of the range, with the shape and meaning it has in `spend.report`.

The key has USD 0.01 a month for free. All computers use it on two days of January
2025. This computer's run costs USD 0.004 on the first day and USD 0.005000001 on
the second, and a call without a run costs USD 0.003 on the second. The other
computer's run costs USD 0.003 on the first day and USD 0.003000001 on the second.

| File | Contract case |
|---|---|
| `list-allowance.json` | This computer alone: the first day is free, and the second is billed in part. The run and the earlier call add up to `totals.cost`. |
| `rows-allowance.json` | Refresh of the run from the same range, with the same row and totals. |
| `detail-allowance.json` | The run with a range of only the first day: `range` costs USD 0 and `whole` doesn't. |
| `list-allowance-fleet.json` | All computers: they share the one free amount, so more of the second day is billed. A computer with an older version, which can't apply the free amount in Runs, is left out as `older_build`. |
| `detail-allowance-fleet.json` | The other computer's run, with the same `whole` as in the fleet list. |

`SHA256SUMS` covers the JSON bodies, this README and [SOURCE.md](SOURCE.md).
