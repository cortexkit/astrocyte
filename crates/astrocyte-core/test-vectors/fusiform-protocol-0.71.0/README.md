# Optional purchased-credit rate plan-price vector

`plan-prices.json` is the exact `response` object value of the case
`plan.prices — every curated row` in `crates/fusiform-module/fixtures/served-payloads.json`
of the fusiform repository (cortexkit/fusiform) at commit `08af2b0`. That build
served the protocol 0.71.0 shape with a Kimi Allegro `fast` tier entry that has
no `credit_rate`. It was withdrawn before placement, so the entry is absent at
the later commit that published 0.71.0. The source artifact has SHA-256
`f8e20727ad654d987a9168a74c3fb85e984fadbec0e374687d8c5d0501c231ed`.
The enclosing case and request are not included. Whitespace within the response
object is unchanged, and there is no added final newline. `SHA256SUMS` pins the
captured bytes.

| File | SHA-256 | Expected price |
| --- | --- | --- |
| `plan-prices.json` | `6e46f10cdf2953dedd8ca192e7fdb6cb72b1be9ac40148e56d04d985195f7c70` | Kimi Allegro is $99/month; its `fast` tier states 2× included usage but no purchased-credit rate. |

The test decodes all 13 rows through the plan-price source and resolves Allegro's
fee through the multiplier. A day's paid fee is 3,300,000,000 nanodollars, and 10%
of its weekly quota is valued at 2,310,000,000 nanodollars. Missing `credit_rate`
means the vendor states no purchased-credit rate; it does not erase the plan fee
or establish a zero rate.

On 22 December 2026 the evidence texts of the measured plan values were
shortened with the Model Catalog's own script. Values, keys, dates and
formatting are as captured; `SHA256SUMS` pins the shortened files.
