# usage-runs-v2.2

Synthetic response bodies for Runs requests with `v: 2`. This sample set
repeats all cases from [usage-runs-v2.1](../usage-runs-v2.1/README.md). The only
reply change is that `totals.deduced` excludes plan fees not allocated to calls;
those fees still appear in `totals.unspread_fees`. Each body is compact JSON
with a `result` member and no final newline.

| File | Contract case |
|---|---|
| `list-money.json` | A job with recorded USD cost, split cache-write tokens, allocated fee and deduced spend; a standalone run with two recorded currencies; totals with unspread fees |
| `rows-money.json` | Refresh of both keys from the same range, including the same rows and totals |
| `detail-job-first.json` | The job's two member locators, the list row's figures, and the first call page with `next` |
| `detail-job-next.json` | The second member's call on the final detail page |
| `detail-model-runner.json` | A standalone Model Runner run with `run_id`, `session_ref`, `session` and cost in EUR and USD |
| `detail-thalamus.json` | A Thalamus turn with exact payer `host_session` and `host_harness` alongside its bound `session_ref` |
| `detail-thalamus-no-payer.json` | The turn before the payer link is available, with neither host locator member |
| `list-diagnostics.json` | An attributed run with a missing output rate and an untested context tier; totals with one earlier call per reason |

`SHA256SUMS` covers the JSON bodies, this README and [SOURCE.md](SOURCE.md).
