# Spending Tracker budget owner (`budget-owner-v1.4`)

These are synthetic UTF-8 JSON frame bodies for the `astrocyte` management
surface. Requests have a `method` and `params`; unary replies carry a `result`.
The subscribe notice is a stream frame body, not a unary reply. Money is in
integer USD nanodollars and times are Unix milliseconds. The scenario starts
at noon UTC on January 1 with no limits; the configured limits and clock then
change as shown below. Hold, card and event IDs and status revisions are
replaced with fixed example values; use the actual IDs returned by the owner.
The fixture runs without a daemon route stamp, so events show `unknown` for
`spender_module` instead of the module ID Astrocyte receives on a live route.

The two `consent.request` examples add `scope.spend_kind: "limit"`. Their
other fields and the operation and stream examples are unchanged from
`budget-owner-v1`.

Compared with `budget-owner-v1.3`, only the two status replies
(`status-day-one`, `status-crossed`) change: with no media rules configured
they now carry the explicit empty `media` member (`"media": []`), so a
Tracker with no media rules is distinguishable from one without media
support. The `budget-owner-v1` through `budget-owner-v1.3` examples remain
unchanged.

| Request/reply pair | Meaning |
| --- | --- |
| `allow-no-hold` | No limit applies. The owner returns allow but reserves nothing. |
| `zero-estimate` | After a limit is configured, a zero estimate can open a hold even before reconciliation. |
| `retry-no-hold` | The same request, once limits apply, places a hold for $7. |
| `repeat-allow` | A repeated placement returns the same hold and adds nothing. |
| `status-day-one` | The read shows the reservation on the first day of the month, before any crossing. |
| `extend` | A new step adds $2 to the hold. |
| `repeat-extension` | Repeating the step returns the same hold and does not add another $2. |
| `refuse` | A $2 request crosses a $10 day limit with $9 already held. |
| `pending` | With the day limit at $11 and card mode enabled, a $3 request waits on a card. |
| `repeat-pending` | The same request returns the same pending card. |
| `status-crossed` | After the second crossing, status shows the day limit reached, although only $9 is held. |
| `events` | The committed refusal and pending events can be read from the initial cursor. |
| `subscribe` | The initial notice carries the current status revision and committed event cursor. |
| `release` | The owner releases the original hold, subject to its two-minute grace period. |
| `retry-refuse` | After grace, a retry of the refused request now fits and places a hold. |
| `pushed-report` | Usage links by the placement's `budget_request_id`; `owner` supplies independent ownership fields. |
| `card-consent-request` | The Tracker files a card for `run-1` crossing the Alfonso `alfa` day limit, with full card capabilities. |
| `card-consent-request-overall` | The Tracker files a card for `run-1` crossing the overall month limit, with full card capabilities. |

From this directory, verify the bytes with `sha256sum --check SHA256SUMS`.
See [SOURCE.md](SOURCE.md) for regeneration.
