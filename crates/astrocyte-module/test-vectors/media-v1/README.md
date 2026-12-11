# Voice and Media spending-limit samples

These are unmodified synthetic fixtures from the published `cortexkit-role-media`
0.1.15 crate, under `test-vectors/media-v1/`.

| File | Meaning |
| --- | --- |
| `budget-usage.json` | Usage record carrying the owner request ID. |
| `realtime-spend-limit.json` | Terminal event and answer for a spend-limit refusal; neither is a usage record. |

Verify the bytes with `sha256sum --check SHA256SUMS` from this directory.
