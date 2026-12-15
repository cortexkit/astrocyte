# Spending Tracker fleet spend limit samples (v1.3)

These synthetic `spend.limits.status` and `budget.verdict` reply bodies are
accompanied by examples of fleet totals records. Status names each computer's
time zone and shows which computers count toward a media allowance.

| File | Scenario |
| --- | --- |
| `status-local.reply.json` | This computer has $5 priced and $2 held. No other computer is known. |
| `status-in-period.reply.json` | One computer adds $4 across priced, held and estimated amounts. An unnamed computer counts with zero spend. |
| `status-limits-differ.reply.json` | A computer reports different limits but its spend still counts in the matching periods. |
| `status-stale-rollover.reply.json` | The peers are stale. Their old day does not count, but their matching month does. |
| `status-shared-zone.reply.json` | Studio Desk and Workshop Desk share `Europe/Madrid`. Both count toward the same day limits and media allowance. |
| `status-zone-mismatch.reply.json` | New York Desk uses `America/New_York`. It reports `limits_match: false` and contributes nothing; only the two Madrid computers count toward the day allowance. |
| `verdict-stop-unsynced.reply.json` | A paid request under an ordinary limit is refused because the totals are unsynced, without creating a card or event. |
| `verdict-keep-going-stale.reply.json` | The last known totals still count, and a request that fits is allowed. |
| `totals-record.json` | An older v1 record without `media`. It still decodes, and the same scenario produces the same bytes. |
| `totals-media-record.json` | Studio Desk's record with its local media spend, without any peer's amounts. |

`SHA256SUMS` checks the exact file bytes. See [SOURCE.md](SOURCE.md) to regenerate them.
