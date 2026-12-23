# Attempts at the new service levels

Usage facts of single attempts, as Model Runner 0.4.279 exports them. The provider's replies are
stand-ins; everything else runs through the real admission, request, reply reader and export. The
model, prices and level ids are Model Catalog's published DeepSeek row for `fireworks-ai`.

| File | The reply |
|---|---|
| `fireworks-{flex,spot,ultrafast}-attempt.json` | names the level's own model id, no `service_tier` |
| `fireworks-spot-both-reports-attempt.json` | names the level's id and also says `service_tier: "priority"` |
| `fireworks-spot-retried-attempts.json` | two attempts: a refusal that names the level's id and an unknown tier, then an answer from another model id |
| `{google,openai}-unnamed-attempt.json` | the sender named no level: neither `service_tier_requested` nor `service_tier_applied` |
| `{google,openai}-standard-attempt.json` | the sender named Standard: only `service_tier_requested` |
| the other `google-*`, `openai-*` | say the level in the body or in the reply's own field |

No real request went to Fireworks at these levels.
