# Hold extensions without an estimate (`budget-unpriced-extend/v1`)

These exchanges use the Spending Tracker's served budget operations. The
examples start with a $5 daily limit and use `example-hold` in place of the
generated hold ID. A step has its own request ID, but usage still matches the
hold's placement request ID.

| File | Scenario |
| --- | --- |
| `unpriced-step.json` | A step with an unknown price extends a hold that already reserves $2. |
| `priced-step.json` | A $1 step extends a hold placed without an estimate. |
| `repeat.json` | Repeating the unpriced step returns the same hold and changes nothing. |
| `refuse-at-limit.json` | The existing hold already counts $5, so the step is refused. |
| `malformed-added-estimate.json` | The repeat of an unpriced step cannot add an estimate. |
| `status-mixed-expired.json` | A mixed hold expires without a report; status counts one unknown-cost request and no money. |

`unpriced-step.json` replaces the historical `malformed-hold-id.json` sample
in [budget-unpriced-v1](../budget-unpriced-v1/README.md). Implementations that
only advertise `budget-unpriced/v1` still refuse `hold_id` in an unpriced request.

To regenerate these exchanges and `SHA256SUMS` from the handlers:

```sh
ASTROCYTE_WRITE_BUDGET_UNPRICED_EXTEND_VECTORS=crates/astrocyte-module/test-vectors/budget-unpriced-extend-v1 \
  cargo test --workspace --locked budget_unpriced_extend_v1_served_vectors
```
