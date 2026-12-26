# spend-multiplier-replaced-limit-v1

A provider replaces a plan's weekly limit by a monthly one. The new limit needs
some days of readings before it has a value of its own. Until then its row in
`spend.multiplier.report` carries the old limit's last good value.

| File | Content |
|---|---|
| `report-before.json` | The report on the last day of the weekly limit, pool `primary`. |
| `report-after.json` | The report a day later. `latest` has one row, pool `kimi-monthly`, with `routing_eligible: false`. Its `last_eligible` is the weekly limit's value, and `last_eligible.pool_id` names that pool. |
| `bus-keys.json` | The change in the `astrocyte.multiplier` bucket: the key that is deleted, and the key that is put after it. |
| `kv-put.json` | The exact value under the new key, the same row as in `latest`. |

`last_eligible.pool_id` is there only while the value belongs to another pool.
Once the new limit has an eligible day of its own, `last_eligible` describes
that day and the member is gone. `outside_hours` is described in
`spend-multiplier-report-v4`.

The data is synthetic; no figure says anything about a real plan. The files come
from the real report and a real NATS server. To write them again:

```sh
ASTROCYTE_REQUIRE_NATS_SERVER=1 ASTROCYTE_EXPORT_REPLACED_LIMIT_VECTORS=<folder> cargo test -p astrocyte-module --lib --locked multiplier_replaced_limit_vectors
```
