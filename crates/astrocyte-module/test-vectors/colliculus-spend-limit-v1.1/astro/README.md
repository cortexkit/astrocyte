# Matching paid media usage to budget holds

Each `*.requests.jsonl` line is one complete management request body from
Colliculus, in send order. The JSON objects keep their emitted bytes except
for substituting stable values for the minted IDs. The `*.usage.json` files
are terminal feed records from the same work, with generated IDs normalized.

| Files | Budget and usage path |
| --- | --- |
| `job.*` | A held batch job was sent; its initial verdict request and terminal usage share the same minted ID. There is no minute extension or release. |
| `two-keys-room.requests.jsonl` | The provider account has two keys, so the first question names none. Routing then chooses one, and the same question is asked again with `credential_id`. There is room, and the job is sent. The first answer had no hold, so the one in the second answer counts. |
| `two-keys-no-room.requests.jsonl` | The same, but the chosen key has no room. Nothing is sent, and the hold of the first answer is released. |
| `unsent-job.requests.jsonl` | A different held batch job was cancelled before send, so Colliculus asks for a verdict and then releases its hold. There is no usage record. |
| `stream.*`, `call.*` | Live work asks at the start, extends with the hold ID and a `:minute-1` suffix, and releases on end. Usage carries the initial request ID, **not** the extension ID. |

A first question names the key (`credential_id`) if the provider account has only
one that can be used, as in `job.*`, `stream.*` and `call.*`. It isn't repeated then.
A repeat has the same `request_id` and members as the first question, and
`credential_id` besides.

Match `budget_request_id` in usage to `params.request_id` in the initial
`budget.verdict` request. The `hold_id` in extensions and releases comes from
the owner's allow reply. A caller's `job_id`, `stream_id`, or `call_id` is not
the budget match key. The estimates reserve spend; priced measurements are
what Astrocyte later uses to count actual spend.
