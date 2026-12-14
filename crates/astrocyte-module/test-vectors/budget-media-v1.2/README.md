# Alfonso media budget examples (`budget-media-v1.2`)

These examples use synthetic agents, projects, workspaces, holds and cards.
The card filing payloads now identify media via `scope.spend_kind` and carry
typed request facts, rule snapshots and crossed limits in `scope.media`.
The `budget-media-v1` and `budget-media-v1.1` examples remain unchanged.

Compared with `budget-media-v1.1`, only `default-ask.status.reply.json`
changes: the no-rule status reply now carries the explicit empty `media`
member (`"media": []`), so a Tracker with no media rules is distinguishable
from one without media support.

| Files | Scenario |
| --- | --- |
| `settings.json` | All four scopes, all kinds, ask, and daily, monthly and one-off allowances. |
| `status.reply.json`, `media-check.reply.json` | Allowance totals after a hold and the media check's decision for each kind. |
| `default-ask.status.reply.json`, `default-ask.media-check.reply.json` | No configured media rules. |
| `rule-ask.status.reply.json`, `rule-ask.media-check.reply.json` | One explicit overall video ask rule, `video-review`. |
| `default-ask.reply.json`, `default-ask.card.json` | No rule covers the request, so the card does not name a rule. |
| `rule-ask.reply.json`, `rule-ask.card.json` | The project's video rule asks; the card carries the saved rule. |
| `allowance-allow.reply.json` | The request fits all limits; Astrocyte reserves the maximum. |
| `allowance-exhausted.reply.json`, `allowance-exhausted.card.json` | The card describes the saved rule, two crossed media allowances and a crossed ordinary limit. |
| `ordinary-limit.reply.json` | The ordinary limit refuses even though media allowances would also be crossed. |
| `ordinary-limit-only.reply.json`, `ordinary-limit-only.card.json` | A media request without a maximum crosses only an ordinary limit. The card has `reason: "limit"` and does not name a media rule. |
| `stack.reply.json` | Stack use ignores the media allowances and gets an ordinary hold. |

From this directory, verify the bytes with `sha256sum --check SHA256SUMS`.
See [SOURCE.md](SOURCE.md) for regeneration.
