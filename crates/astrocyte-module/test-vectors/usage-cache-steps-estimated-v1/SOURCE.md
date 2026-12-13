# Source and regeneration

`cache_steps_estimated_vectors_match_dispatch` starts with the captured record
of a stopped OpenCode model call in `../thalamus-stopped-steps-v1/opencode2.json`.
Thalamus records the call's usage, outcome and payer identity alongside the
OpenCode transcript. The stopped replay passes those estimates and a host
message without a finish reason through the real readers. The completed replay
changes the outcome to success, removes the usage from the payer record, and
supplies reported counts and a finish reason in the host message. Each replay
uses a fresh test store and sends the same request through the real handler.

```sh
ASTROCYTE_PRINT_CACHE_ESTIMATE_VECTORS=1 cargo test --workspace --locked cache_steps_estimated_vectors_match_dispatch -- --nocapture
```

Copy the JSON after each reply filename into that file, without a trailing
newline, and copy the two digest lines to `SHA256SUMS`. With the environment
variable unset, the test compares the checked-in reply bytes and checksums to
the regenerated ones.
