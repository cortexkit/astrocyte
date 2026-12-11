# Matching paid media usage to budget holds

Each `*.requests.jsonl` line is one complete management request body from
Colliculus, in send order. The JSON objects keep their emitted bytes except
for substituting stable values for the minted IDs. The `*.usage.json` files
are terminal feed records from the same work, with generated IDs normalized.

| Files | Budget and usage path |
| --- | --- |
| `job.*` | A held batch job was sent; its initial verdict request and terminal usage share the same minted ID. There is no minute extension or release. |
| `unsent-job.requests.jsonl` | A different held batch job was cancelled before send, so Colliculus asks for a verdict and then releases its hold. There is no usage record. |
| `stream.*`, `call.*` | Live work asks at the start, extends with the hold ID and a `:minute-1` suffix, and releases on end. Usage carries the initial request ID, **not** the extension ID. |

Match `budget_request_id` in usage to `params.request_id` in the initial
`budget.verdict` request. The `hold_id` in extensions and releases comes from
the owner's allow reply. A caller's `job_id`, `stream_id`, or `call_id` is not
the budget match key. The estimates reserve spend; priced measurements are
what Astrocyte later uses to count actual spend.
