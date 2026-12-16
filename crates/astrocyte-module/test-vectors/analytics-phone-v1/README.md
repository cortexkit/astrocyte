# Analytics phone-route samples v1

`cases.json` contains synthetic requests and replies captured from the Spending
Tracker's serving handler over a `reserved:callosum` route with a `fed-phone:`
harness. The fake daemon forwards fleet share requests to another Tracker's
`fed-computer:` route. Each Tracker has one synthetic run. All times, identities
and amounts are fixture values.

| Operation | What the sample shows |
| --- | --- |
| `spend.report` | A fleet report that includes an event from each computer. |
| `spend.quota.history` | A fleet quota bucket from the peer computer. |
| `spend.multiplier.report` | An empty report when no observations have been recorded. |
| `usage.runs.list` | A v2 fleet list with both computers' runs. |
| `usage.runs.rows` | A v2 refresh of the local run. |
| `usage.runs.detail` | A v2 fleet lookup of the peer run. |
| `usage.runs.subscribe` | One v2 `StreamData` notice after a committed change. |

Each `reply` is the response body. The watch exchange names its frame type as
`reply_type: "stream_data"`; the other six are unary responses.
`SHA256SUMS` pins the JSON and this README.

The test `analytics_phone_samples_match_served_handlers_and_sha256sums`
replays the exchanges through the real serve and bind handlers. To generate
the files, run the same test with `ASTROCYTE_EXPORT_PHONE_SAMPLES` set to a
writable output directory on the test machine.
