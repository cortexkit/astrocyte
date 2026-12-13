# Alfonso media budget examples (`budget-media/v1`)

The examples use synthetic agents, projects, workspaces, holds and cards. The
cards show an estimated $1.12 with a maximum of $1.68 for one 10-second video.

| Files | Scenario |
| --- | --- |
| `settings.json` | All four scopes, all kinds, ask, and daily, monthly and one-off allowances. |
| `status.reply.json`, `media-check.reply.json` | Allowance totals after a hold and the media check's decision for each kind. |
| `default-ask.reply.json`, `default-ask.card.json` | No rule covers the request. |
| `rule-ask.reply.json`, `rule-ask.card.json` | The project's video rule asks. |
| `allowance-allow.reply.json` | The request fits all limits; Astrocyte reserves the maximum. |
| `allowance-exhausted.reply.json`, `allowance-exhausted.card.json` | One card describes the two media allowances and the ordinary limit this request would cross. |
| `ordinary-limit.reply.json` | The ordinary limit refuses even though media allowances would also be crossed. |
| `stack.reply.json` | Stack use ignores the media allowances and gets an ordinary hold. |

`media_rules_vectors_match_the_served_replies_settings_and_cards` generates these
examples from operation dispatch and the card builder. To regenerate, set
`ASTROCYTE_WRITE_MEDIA_VECTORS` to an output directory and run that test. Verify
the pinned bytes with `sha256sum --check SHA256SUMS` from this directory.
