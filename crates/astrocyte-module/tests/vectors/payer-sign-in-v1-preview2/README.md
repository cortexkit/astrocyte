# Sign-in evidence for a paid attempt

Synthetic SQLite reader preview, not production writer evidence. This is a private copy of the `payer-paid-credits-v1` fixture with four synthetic charges, an independent store identity, and two nullable TEXT columns in `payer_record`. `payer_meta.schema_version` stays `2`. Do not use the preview as a migration baseline.

| Attempt | sign_in_provider | sign_in_method | auth_selection |
|---|---|---|---|
| preview-both | openai | chatgpt | chatgpt:openai:example |
| preview-provider-only | openai | NULL | chatgpt:openai:example |
| preview-neither | NULL | NULL | chatgpt:openai:example |
| preview-older-name | openai | chatgpt | legacy-plan-example |

All four have `paid_credits = 1`, `provider = openai`, and different attempt IDs. The last row has neither provider nor method in its credential name. Absent evidence stays SQL NULL. A reader must not use the new fields as part of the attempt identity.

This second preview corrects `preview-both` and `preview-older-name`. All four are `main` attempts with `usage_json` set to SQL NULL: the transcript supplies their token counts. Use a fresh reader database or the new store incarnation so the first preview's rejected rows are not mistaken for these rows.
