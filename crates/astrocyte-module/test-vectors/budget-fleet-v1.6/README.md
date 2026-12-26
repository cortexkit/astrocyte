# Spending Tracker fleet spend limit samples (v1.6)

`spend.limits.status` now also lists another computer whose last totals record this
version can't read. The usual reason is that one of the two needs an update. The entry
of `computers` has no new member, but one can now be absent. The set also shows that
what a computer had reserved stops counting 30 minutes after its last record. Names and
amounts are made up.

| File | Scenario |
| --- | --- |
| `status-unreadable-computer.reply.json` | No record of the second computer could ever be read. Its entry has no `time_zone`, no `name` and no `differs`. `stale` is true, `written_at_ms` is the time when its record first arrived here, and it is in no `by_computer`. |
| `status-unreadable-after-a-readable-record.reply.json` | Workshop Desk had spent $3 when its record could last be read. The entry is about that record, and its amounts still count. `stale` is true although the record is only a minute old. |
| `status-sleeping-computer.reply.json` | The records of the other computers are 16 hours old, and a new day has begun. Workshop Desk had $2 priced, $1 estimated and $1 held. The month still counts the first two, and `held_nanos` is 0. In `status-stale-rollover.reply.json` of v1.3, the same moment still counts the $1. |

What a reader may conclude:

- An absent `time_zone` means that nothing is known about this computer except that it
  exists. What it spent is unknown, not zero, so the totals can be too low.
- `limits_match: true` then only means that no difference is known.
- `stale: true` still means that the amounts of this computer are out of date.

With `when_unreachable: "stop"`, limited requests are refused with the reason
`totals_unsynced` as long as such a record counts: until a readable one arrives, its key
is deleted, or 32 days have passed.

The other members are as in [v1.5](../budget-fleet-v1.5/README.md) and
[v1.4](../budget-fleet-v1.4/README.md). `SHA256SUMS` checks the exact file bytes. See
[SOURCE.md](SOURCE.md) to regenerate them.
