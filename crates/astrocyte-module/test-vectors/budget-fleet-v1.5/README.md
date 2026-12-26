# Spending Tracker fleet spend limit samples (v1.5)

A computer now also publishes the spend of every project, sign-in and Fonso that has no
limit there. Before, `by_computer` could show zero for a computer that had spent on
such a scope. The members of the replies and of the record are the same as in
[v1.3](../budget-fleet-v1.3/README.md) and [v1.4](../budget-fleet-v1.4/README.md).
Names and amounts are made up.

| File | Scenario |
| --- | --- |
| `status-shared-zone.reply.json` | Studio Desk ($2 held) and Workshop Desk ($3 held) share `Europe/Madrid`. No limit names the project or the Fonso, and both rows still count both computers. |
| `status-zone-mismatch.reply.json` | New York Desk ($8 held) joins with `America/New_York`. Its day and month start at other moments, so it counts nowhere. |
| `totals-media-record.json` | No reply: what Studio Desk publishes, with its project and its Fonso. |

A computer with an older Spending Tracker still sends only the scopes that have a limit
there. The replies up to v1.3 and in `budget-media-v1.7` show what that gives.

`SHA256SUMS` checks the exact file bytes. See [SOURCE.md](SOURCE.md) to regenerate them.
