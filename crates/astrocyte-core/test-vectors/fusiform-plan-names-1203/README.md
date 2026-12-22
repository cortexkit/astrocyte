# Fusiform plan names (3 December 2026)

Two `plan.prices` replies from Fusiform's plan-names build, copied byte for
byte from Model Catalog's reader samples. Rows carry two new optional members:
`name` (the vendor's current plan name, such as "Ultra" for
`anthropic/max_20x`) and `provider_name` (the catalog's provider name).

| File | Rows | With `name` | Quota pools |
| --- | --- | --- | --- |
| `all-providers.json` | 14 | 10 | 7 |
| `anthropic.json` (provider filter) | 3 | 3 | 1 |

Astrocyte prices plans by key and never reads these names. The test only
proves that its pinned `fusiform-protocol` still decodes the whole reply.

On 22 December 2026 the evidence texts of the measured plan values were
shortened with the Model Catalog's own script. Values, keys, dates and
formatting are as captured; `SHA256SUMS` pins the shortened files.
