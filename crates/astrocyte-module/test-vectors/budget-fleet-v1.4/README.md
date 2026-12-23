# Spending Tracker fleet spend limit samples (v1.4)

`spend.limits.status` now says what another computer has set differently. Each
entry of `computers`, except this computer's own, has an optional `differs`
list. The records come from the publisher's own code; names and limits are made up.

| File | `differs` of Workshop Desk |
| --- | --- |
| `status-same.reply.json` | `[]`: nothing differs, and `limits_match` is true. |
| `status-amounts-differ.reply.json` | `limits`: the daily limit is $1,000 here and $500 there. It has no values, because several limits can differ. |
| `status-at-limit-differs.reply.json` | `at_limit`: this computer asks (`card`), the other one refuses (`refuse`). |
| `status-when-unreachable-differs.reply.json` | `when_unreachable`: `keep_going` here, `stop` there. |
| `status-time-zone-differs.reply.json` | `time_zone`: `Europe/Madrid` here, `Europe/London` there. |
| `status-several-differ.reply.json` | All four, always in this order. |
| `status-unknown-choice.reply.json` | `at_limit` with a value of a later version. Leave such an entry out. |
| `status-older-tracker.reply.json` | Absent: the other computer's Spending Tracker is too old to say. `limits_match` is false. |
| `totals-record.json` | No reply: what a computer publishes for the others, with the new `settings` member. |

A reader must expect other names in `what`, too. When `limits_match` is false
and `differs` is absent or holds nothing that the reader knows, it can only say
that something differs.

`SHA256SUMS` checks the exact file bytes. See [SOURCE.md](SOURCE.md) to regenerate them.
