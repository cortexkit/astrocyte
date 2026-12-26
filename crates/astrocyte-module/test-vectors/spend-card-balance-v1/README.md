# Spending cards that show the room left (`spend-card-balance-v1`)

Each file holds a synthetic `budget.verdict` request, the reply of the real
handler, and the `consent.request` that the Spending Tracker files for the card.
The daemon supplies the spender principal at route bind, outside the request
params. Card and hold IDs are fixed examples; callers use the IDs from real
replies. Money in the frames is in integer USD nanodollars, and the card text shows
the same amounts exactly.

Replies still leave `held_nanos` out of `limit`: older Model Runners refuse a
verdict with a member they don't know.

| Sample | Meaning |
| --- | --- |
| `remaining.json` | The $5.00 daily limit has $2.80 counted, $1.00 paid and $1.80 reserved. A $4.00 request would pass it, and the card says that $2.20 is left. |
| `used-up.json` | The whole $5.00 is paid. |
| `unpriced.json` | The limit is used up and the spender can't know the price of the request. |
| `search.json` | A search. The card says that it runs even if the agent has stopped waiting. |
| `sign-in.json`, `project.json`, `fonso.json` | The limit of one sign-in, one project and one Fonso. `remaining.json` has the limit for all spending. |
| `several-limits.json` | The request passes four limits. The card names each with what is left of it. |
| `fleet.json` | Another computer reported paid, reserved and estimated spend, and this one has some of each too. The card shows the sums. |
| `restored-run.json` | A step of a run whose reservation has ended brings that reservation back, so it adds more than its own estimate. |

The earlier card text is pinned by `budget-owner-v1.5`, `budget-card-wait-v1` and
`budget-unpriced-v1`. A card saved before the Spending Tracker kept this split is
still filed with that text.

Verify the pinned bytes with `sha256sum --check SHA256SUMS`. To regenerate the
samples, set `ASTROCYTE_WRITE_SPEND_CARD_BALANCE_VECTORS` to a writable output
directory, run `cargo test --workspace --locked spend_card_balance_v1_served_vectors`,
and copy the generated JSON and `SHA256SUMS` here.
