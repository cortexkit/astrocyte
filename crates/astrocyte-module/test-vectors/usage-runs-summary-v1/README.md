# usage-runs-summary-v1

Synthetic `usage.runs.detail` requests and replies using `v: 2`. Each case
contains `method`, `params`, and either `result` or `error`. The files are compact
JSON with no final newline.

| File | Contract case |
|---|---|
| `local.json` | This computer: the ordinary page followed by a summary under the same date selection. A call outside the selected day has an observed zero and a pending billed measurement. The row still applies this computer's allowance. |
| `fleet.json` | The other computer's page followed by its summary, both read through fleet. The row is fee-free and uses allowance fractions shared across the computers. |
| `refusals.json` | Explicit null `limit` with the summary view, a half range, an unknown view, and a summary for a fleet key with no known owner. |

`SHA256SUMS` covers the JSON cases, this README and [SOURCE.md](SOURCE.md).
