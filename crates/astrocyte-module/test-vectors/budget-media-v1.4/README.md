# Alfonso media budget examples (`budget-media-v1.4`)

These synthetic examples include all cases from `budget-media-v1.3`. Cards
with an `allowance` or `limit` reason require presence when Cingulate
advertises that capability. Default and explicit asks do not. The v1.1–v1.3
examples were generated without the presence capability, so their filings omit
`require_presence` even where live filings would have included it.

When the maximum exceeds the estimate, the prompt now asks what to make in
its own sentence, then gives the estimate and the amount to reserve. Fixed-price
prompts and the `Cost` fact are unchanged. The published earlier sets remain
unchanged.

| Files | Scenario |
| --- | --- |
| `settings.json` | Media rules at all four scopes. |
| `status.reply.json`, `media-check.reply.json` | Allowance totals after a hold and media decisions. |
| `default-ask.status.reply.json`, `default-ask.media-check.reply.json`, `default-ask.reply.json`, `default-ask.card.json` | No media rule covers the request; approval does not require presence. |
| `rule-ask.status.reply.json`, `rule-ask.media-check.reply.json`, `rule-ask.reply.json`, `rule-ask.card.json` | An explicit video rule asks; approval does not require presence. |
| `allowance-allow.reply.json` | The request fits; Astrocyte reserves the maximum. |
| `allowance-exhausted.reply.json`, `allowance-exhausted.card.json` | Crossed media allowances and an ordinary limit; approval requires presence. |
| `ordinary-limit.reply.json` | An ordinary limit refuses the request. |
| `ordinary-limit-only.reply.json`, `ordinary-limit-only.card.json` | Only an ordinary limit crosses, without a maximum; approval requires presence. |
| `scoped-limit.reply.json`, `scoped-limit.card.json` | A project limit crosses; maximum equals estimate and the workspace is resolved. Approval requires presence. |
| `stack.reply.json` | Stack use ignores media allowances. |

From this directory, verify the bytes with `sha256sum --check SHA256SUMS`.
See [SOURCE.md](SOURCE.md) for regeneration.
