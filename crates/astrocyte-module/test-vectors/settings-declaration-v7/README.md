# Spending Tracker settings declaration (v7)

Compared with [v6](../settings-declaration-v6/README.md), two descriptions of
`harness_ingest` changed. `enabled` turns off only the histories that AI apps
keep themselves, so CortexKit's own calls still count toward spending limits.
Types, defaults and marks are unchanged.

| File | Scenario |
| --- | --- |
| `schema.json` | The settings schema with the new descriptions. |

`SHA256SUMS` pins the exact bytes. See [SOURCE.md](SOURCE.md) to regenerate them.
