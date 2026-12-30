# A placement that names its run (`budget-run-approval-placement/v1`)

These exchanges use the Spending Tracker's served `budget.verdict`. AI Model
Routing (`striatum`) asks for the hold of a run that Model Runner (`broca`) takes.
The $5 daily limit is already used up by other work, and reaching a limit asks
the person. All IDs are synthetic: `example-card` and `example-hold` stand for the
generated ones.

| File | Scenario |
| --- | --- |
| `placement-pending.json` | The question names the run. One card offers up to $1 for the whole run. |
| `placement-pending-filed.json` | The same question again, after Approvals got the card. |
| `placement-another-run.json` | A strict repeat that names another run gets `placement_mismatch`, and the approval stays unused. |
| `placement-allowed.json` | The same question after the person allowed the run. |
| `second-step-allowed.json` | The run's second step names `run_id` and the hold. It is allowed without another card. |
| `placement-unpriced-pending.json` | The first step has no price. This card asks for one request, not for the run. |
| `malformed-another-module.json` | Only AI Model Routing may name the run of a hold it places. |
| `malformed-beside-run-id.json` | `run` never stands beside `run_id`. |
| `malformed-beside-hold-id.json` | `run` never stands on an extension. |
| `malformed-beside-est-covers.json` | `run` never stands beside an estimate for the whole run. |
| `malformed-without-credential.json` | `run` needs the sign-in that pays. |
| `malformed-kind.json` | `run` stands on model requests only. |
| `malformed-without-runner.json` | `run` needs both of its members. |

To regenerate these exchanges and `SHA256SUMS` from the handler:

```sh
ASTROCYTE_WRITE_BUDGET_RUN_PLACEMENT_VECTORS=crates/astrocyte-module/test-vectors/budget-run-placement-v1 \
  cargo test --workspace --locked placement_run_v1_served_vectors
```
