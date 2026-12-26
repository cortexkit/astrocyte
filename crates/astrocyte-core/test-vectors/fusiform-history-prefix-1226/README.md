# Rate histories with and without price windows

The Model Catalog's owner recorded these `catalog.history` replies from the
running program on 2026-12-26 and handed them over. Each answers a request with
`fact_prefix: "rate."` and `served: true`, as the rate cache asks. The files are
unchanged; `SHA256SUMS` pins their bytes. They decode as `fusiform-protocol
=0.111.0`'s `HistoryResponse`.

| File | Coverage |
| --- | --- |
| `deepseek--deepseek-flash.json` | Window rates with both of DeepSeek's dated definitions. The model has prices only from 2026-09-10 16:27 UTC, later than the start of either definition. |
| `openai--gpt-6.2-sol.json` | A model without window rates, whose reply has no `time_windows` member |

The tests are in `crates/astrocyte-core/src/rate_era/tests/price_windows.rs`.
