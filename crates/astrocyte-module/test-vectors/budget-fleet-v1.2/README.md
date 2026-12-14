# Spending Tracker fleet spend limit samples (v1.2)

These are synthetic `spend.limits.status` and `budget.verdict` reply bodies and
one fleet spend totals record. See [SOURCE.md](SOURCE.md) to regenerate them.

Compared with `budget-fleet-v1.1`, only the four status replies change: with
no media rules configured they now carry the explicit empty `media` member
(`"media": []`), so a Tracker with no media rules is distinguishable from one
without media support. The `budget-fleet-v1` and `budget-fleet-v1.1` examples
remain unchanged.

| File | Scenario |
| --- | --- |
| `status-local.reply.json` | This computer has $5 priced and $2 held. No other computer is known. |
| `status-in-period.reply.json` | A named computer adds $2 priced, $1 held and $1 estimated to both periods. An unnamed computer counts with zero spend. |
| `status-limits-differ.reply.json` | The named computer reports different limits but its spend still counts. |
| `status-stale-rollover.reply.json` | The old day is absent from `by_computer` for each peer. The stale records still count for the matching month. |
| `verdict-stop-unsynced.reply.json` | A paid request under a limit refuses with `limit.reason: "totals_unsynced"`, without creating a card or event. |
| `verdict-keep-going-stale.reply.json` | The last known totals still count, and a request that fits is allowed. |
| `totals-record.json` | This computer's record includes its name, period starts and settings fingerprint. |

`SHA256SUMS` checks the exact file bytes, including the reply envelopes.
