# API keys whose payer nobody knows (`budget-unknown-payer/v1`)

These are synthetic `spend.limits.status` exchanges. The replies come from the
real status handler, after recorded calls, an hourly summary rebuild and the
background count. The keys are made up.

| Sample | Meaning |
| --- | --- |
| `one-key.json` | Neither the Credential Vault nor the Model Catalog says how `apikey:nano-gpt` is paid. This month it had 12 calls, which no limit counts. |
| `two-keys.json` | A second key, `apikey:my-provider:work`, had 3 calls. The key with the most calls comes first. |
| `none.json` | No such key was used this month, so `unknown_payer` is absent. It is never an empty array or null. |

Each sample also has one call through the sign-in `oauth:my-provider:login`. A
plan covers a sign-in's calls, so it is never listed, even when the plan is not
known.

Verify the pinned bytes with `sha256sum --check SHA256SUMS`. To regenerate the
samples in place, run
`ASTROCYTE_WRITE_BUDGET_UNKNOWN_PAYER_VECTORS=1 cargo test --workspace --locked budget_unknown_payer_v1_served_vectors`.
