# Vault plan start dates

These are real `credential.list_scoped` credential rows, with identity members
trimmed, no `account_id`, and a neutral label in the Antigravity `id`. Their
JSON bytes are pinned, followed by one LF. They contain no secrets. The listing
test supplies account IDs,
`serves: []` and `operations: ["list"]` in a reply carrying the category list
grant; the pinned client requires those listing envelope members.

| File | Tier | Start (UTC) | SHA-256 |
| --- | --- | --- | --- |
| `antigravity.json` | `ultra_5x` | 2026-09-11T00:00Z | `39ec01b4ecdb81f641b6a97837bee0e5f4db68663b1886260bc412c51f441cdf` |
| `chatgpt.json` | `pro_500` | 2026-11-08T00:00Z | `ddd973b88156204114105ce16d886573f0d855f62b0662d8c48f10df9395e300` |

`vault_since_vector_records_subscription_start_not_observation` applies both
rows through the vault stage and asserts the stored history timestamps. Run
`sha256sum -c SHA256SUMS` from this directory to verify the files.
