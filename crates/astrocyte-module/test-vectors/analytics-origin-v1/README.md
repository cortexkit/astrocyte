# Analytics origin samples

These are synthetic `spend.report` and `spend.share.read` requests. The ledger
has two calls on the same UTC day and model: a CortexKit call at 70 ms and a
runner-less Pi call at 35 ms. The allowance sample asks about a credential that
has no eligible usage. No real usage, sign-ins or charges are included.

| File | Contents | SHA-256 |
|---|---|---|
| `cases.json` | Public and peer params with selected result fields (JSON pointers) or exact refusal code and message | `9c16cbbd7f7270b51fb0e152785cab686cd10052b9019a6426c61c7fadd78137` |

The original `report` and `report-null-bound` requests in the pinned
[`share-read-v1`](../share-read-v1/README.md) set are refused by current peers
with `share_part_unsupported: report requires where.origin`. The null-bound
case with an explicit origin still reaches the check for a top-level null.
