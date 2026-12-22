# Antigravity steps v1

What astrocyte's four step reads serve for one Antigravity chat: the exact bytes of
the handlers, over a store the test fills through the payer source. All names, times
and counts are invented.

The chat sent three main requests and, after the first, a request for a title. The
title is recorded and paid for, but it is no step of the chat: it appears in no file,
and the third step is compared with the first one, not with the title's small prompt.
The failed request reports no counts, so they are left out. Its `prompt` of 0 is the
sum of nothing, and it is no dropped prompt. No step has a `cache_write`, because
Antigravity reports none. A step's `step_ref` is the id of its request, and `finish`
is the request's outcome.

| File | Request | Shows | SHA-256 |
| --- | --- | --- | --- |
| `reply-cache-steps.json` | `usage.cache.steps` `{"harness":"antigravity","session":"ag-chat-example"}` | The chat's history. The first step has nothing to be compared with, the failed one reports no counts, and the third read back 10,500 of the 42,000 tokens the first left in the cache. | `b8f48054f3be76da9fa9d274ae35134429a6af22670524e33fd757e47d0af3c9` |
| `reply-cache-sessions.json` | `usage.cache.sessions` `{"since_ms":4000000000000}` | The chat's summary: three steps, one of them a lost cache. | `f44fcc7aa8b854478922d6f3d24b8469e6d60087e92d04acad93bf11edc9c6a9` |
| `reply-steps-read.json` | `usage.steps.read` `{"harness":"antigravity","session":"ag-chat-example"}` | The same three steps in the live feed. | `51802233f1b8ccb8f1ce4a4ab7b722cc18c2899b53b0b323b13926f0f0a0f227` |
| `notice-steps-subscribe.json` | `usage.steps.subscribe` `{"harness":"antigravity","session":"ag-chat-example"}` | The notice the chat's subscriber gets when the steps are recorded. | `22bc9c206b368dacf23afe64cb5217ec5d2ea48b41aed90a74d3397ebfb6dca2` |

Regenerate with `ASTROCYTE_REGENERATE_ANTIGRAVITY_STEPS=1 cargo test --workspace
--locked --lib antigravity_step_samples`. Without the switch the test compares every
file, this one included. Once the set is tagged its bytes stay as they are, and a
change gets a new folder.
