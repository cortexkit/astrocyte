# Fonso media budget examples (`budget-media-v1.7`)

Compared with [v1.6](../budget-media-v1.6/README.md), the partner is now called
Fonso (a long-lived AI partner) in the card's allowance label. No shape change.

Media allowances count spend across computers that share the same rule and
counting window. Status includes the amount per computer. Media checks and
cards use the same totals without adding the per-computer breakdown to their
media allowance rows. The card scope keeps the same keys as the
[v1.5 examples](../budget-media-v1.5/README.md).

| Files | Scenario |
| --- | --- |
| `settings.json` | Media rules at all four scopes. |
| `status.reply.json`, `media-check.reply.json` | Allowance totals after a hold on each of two computers. |
| `status-zone-mismatch.reply.json` | Studio Desk and Workshop Desk share `Europe/Madrid` and both count toward the day allowance. New York Desk uses `America/New_York`, so its row reports `limits_match: false` and it contributes nothing. This is the same reply as in the fleet set. |
| `default-ask.status.reply.json`, `default-ask.media-check.reply.json`, `default-ask.reply.json`, `default-ask.card.json` | No media rule covers the request; approval does not require presence. |
| `rule-ask.status.reply.json`, `rule-ask.media-check.reply.json`, `rule-ask.reply.json`, `rule-ask.card.json` | An explicit video rule asks; approval does not require presence. |
| `allowance-allow.reply.json` | The request fits; Astrocyte reserves the maximum. |
| `allowance-exhausted.reply.json`, `allowance-exhausted.card.json` | Fleet totals bring the request over media allowances and an ordinary limit. Approval requires presence. |
| `ordinary-limit.reply.json` | An ordinary limit refuses the request. |
| `ordinary-limit-only.reply.json`, `ordinary-limit-only.card.json` | Only an ordinary limit crosses, without a maximum; approval requires presence. |
| `scoped-limit.reply.json`, `scoped-limit.card.json` | A project limit crosses; maximum equals estimate and the workspace is resolved. Approval requires presence. |
| `stack.reply.json` | Stack use ignores media allowances. |

`SHA256SUMS` checks the exact file bytes. See [SOURCE.md](SOURCE.md) to regenerate them.
