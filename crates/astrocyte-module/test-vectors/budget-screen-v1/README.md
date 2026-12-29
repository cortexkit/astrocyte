# Budgets and Sign-ins screen reads, v1

`exchanges.json` contains synthetic management request and reply bodies in the
order below. The replies come from the operation dispatcher, with a fixed
clock and synthetic machine, scope and credential IDs. `SHA256SUMS` pins the
readable sample bytes.

| Request | What the reply shows |
|---|---|
| `spend.limits.status {}` | The full reference: scoped and overall computer breakdowns, a stale peer and an unreadable peer, a media rule, an allowance and an unknown payer. |
| `spend.limits.status {"view":"budgets"}` | The same snapshot without scoped day and month computer breakdowns. Overall, computers, media and warnings are unchanged. |
| `spend.limits.status {"view":"sign_ins"}` | The same snapshot's sign-in months and allowances, plus the shared overview and warnings. |
| `spend.limits.status {"view":"period"}` | Only the zone and month reset; Madrid changes its clock before this reset. |
| `spend.limits.events {"newest":true,"limit":2}` | The newest two retained events, ordered by cursor despite a gap and reversed timestamps. |

The compact JSON reply bodies (including the `result` envelope, without
pretty-printing) are 3,795 bytes for full status, 2,577 for Budgets, 1,638 for
Sign-ins, and 91 for Period. These are byte counts, not network or UI timings.

Run `cargo test --workspace --locked spend_limits_reads_vectors_pin_the_full_reply_and_the_compact_views`
to compare the dispatcher replies and their checksum with the samples. To
regenerate them, first set `ASTROCYTE_WRITE_BUDGET_SCREEN_VECTORS` to this
directory's absolute path.
