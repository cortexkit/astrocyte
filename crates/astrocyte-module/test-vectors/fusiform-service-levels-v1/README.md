# Fusiform service-level replay vectors

These are byte-for-byte copies of Model Catalog captures. The Tracker replays
the replies over its Fusiform client to verify that they decode. The full
capture was generated from Model Catalog commit `eb345ed5`.

| File | Source and coverage | SHA-256 |
| --- | --- | --- |
| `cases.json` | Fireworks DeepSeek Flash 1214 base row and its Spot twin | `37470b88877755cff8a30a49437e33f132417aa598f4a56b106f300c7dab3e08` |
| `served-payloads.json` | 164 `catalog.get`, 9 `catalog.history`, 5 `catalog.status`, and 11 `plan.prices` successful replies; 5 intentional `catalog.get` refusals | `c1fe91014dc7c773914a595cdf6f51de01a08e842d9c26106cd2efbaf5ef8cc1` |

The full capture also includes model grading, decommissioning, and other
quality operations that the Tracker does not call. Run `shasum -a 256 -c
SHA256SUMS` from this directory to verify the copies.

On 22 December 2026 the evidence texts of the measured plan values were
shortened with the Model Catalog's own script. Values, keys, dates and
formatting are as captured; `SHA256SUMS` pins the shortened files.
