# Spending Tracker fleet spend limit samples

These are synthetic `spend.limits.status` and `budget.verdict` reply bodies and
one version 1 fleet spend totals record. The bus transport is not needed to
replay the samples. See [SOURCE.md](SOURCE.md) to regenerate them.

| File | Scenario |
| --- | --- |
| `status-local.reply.json` | This computer has $5 priced and $2 held. No other computer is known. |
| `status-in-period.reply.json` | One computer adds $2 priced, $1 held and $1 estimated to both periods. |
| `status-limits-differ.reply.json` | The other computer reports different limits but its spend still counts. |
| `status-stale-rollover.reply.json` | The other computer's record is stale. Its day no longer counts, but its month still does. |
| `verdict-stop-unsynced.reply.json` | A paid request under a limit refuses before the first full sync, without creating a card or event. |
| `verdict-keep-going-stale.reply.json` | The last known totals still count, and a request that fits is allowed. |
| `totals-record.json` | This computer's version 1 record includes the current period starts and settings fingerprint. |

`SHA256SUMS` checks the exact file bytes, including the reply envelopes.
