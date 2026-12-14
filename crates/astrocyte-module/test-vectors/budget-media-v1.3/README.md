# Alfonso media budget examples (`budget-media-v1.3`)

These synthetic examples include all cases from `budget-media-v1.2`. The
published earlier sets remain unchanged. Media card prompts and cost facts now
show the estimate alone when the maximum is absent or equal, and describe a
higher maximum as the amount to reserve, not a billing cap.

| Files | Scenario |
| --- | --- |
| `settings.json` | Media rules at all four scopes. |
| `status.reply.json`, `media-check.reply.json` | Allowance totals after a hold and media decisions. |
| `default-ask.status.reply.json`, `default-ask.media-check.reply.json`, `default-ask.reply.json`, `default-ask.card.json` | No media rule covers the request. |
| `rule-ask.status.reply.json`, `rule-ask.media-check.reply.json`, `rule-ask.reply.json`, `rule-ask.card.json` | An explicit video rule asks. |
| `allowance-allow.reply.json` | The request fits; Astrocyte reserves the maximum. |
| `allowance-exhausted.reply.json`, `allowance-exhausted.card.json` | Crossed media allowances and an ordinary limit. |
| `ordinary-limit.reply.json` | An ordinary limit refuses the request. |
| `ordinary-limit-only.reply.json`, `ordinary-limit-only.card.json` | Only an ordinary limit crosses, without a maximum. |
| `scoped-limit.reply.json`, `scoped-limit.card.json` | A project limit crosses; maximum equals estimate and the workspace is resolved. |
| `stack.reply.json` | Stack use ignores media allowances. |

From this directory, verify the bytes with `sha256sum --check SHA256SUMS`.
See [SOURCE.md](SOURCE.md) for regeneration.
