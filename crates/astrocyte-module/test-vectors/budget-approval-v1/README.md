# Spending Tracker Approvals card links (`budget-approval-v1`)

These are synthetic `budget.verdict` requests and served replies. Spender
principals are shown beside requests; the daemon supplies them when it sets up
the route, not in the params. The budget owner's `card_id` identifies the same
card across repeats. Use `approval.elicitation_id` to link to the person's
card, and do not send a link before `approval` is present.

| Sample | Meaning |
| --- | --- |
| `limit-pending-before-filing.json` | A request crosses the $1.00 daily limit. Its `pending` verdict has no `approval` before filing. |
| `limit-pending-filed.json` | The same request returns the same card after Approvals accepts it, now with `approval`. |
| `media-ask-filed.json` | An `ask` verdict for a filed media card includes `approval`. |
| `media-declined-filed.json` | After the person denies the media request, a repeat returns `declined` and keeps the same IDs. |

Verify the pinned bytes with `sha256sum --check SHA256SUMS`. See
[SOURCE.md](SOURCE.md) for regeneration.
