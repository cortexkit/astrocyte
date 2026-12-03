# Payer rows for Anthropic Auth 2.18 refusal fallback

This is the shape of Anthropic Auth's next release, which adds a `fallback` member to
the billing reports of a refusal fallback: the host request ID, the send's role, who
fell back and why, the requested model, and on answers the cause and credit, and on
round steps the round. The released 2.18.0 sends none of it; what it produces is in
`payer-refusal-fallback-2.18.0-v1`.

Each real-host JSON file pairs all `payer_record` columns with the transcript a real host
stored while a test reporter replayed the Anthropic Auth fixture reports in order.
The reporters do not run the auth plug-in or send live traffic. The loopback
Anthropic stream returns only the reply visible to the host. The host transcript
and payer rows both use the provider ID `anthropic`, as they do on live hosts.

- **Source model:** The model the host asked for (`claude-opus-5-5`).
- **Target model:** The fallback model the plug-in retried on after a refusal (`claude-opus-4-8`).
- **Credited retry:** A retry that carried the credit token issued with the refusal.
- **Round step:** A later request served on the fallback model in the same refusal round.

For both hosts, in the credited retry and the later round step, the transcript
still names the source model, while the joined payer row's `model` names the
target model that served the request. The attempt that got HTTP 400 has unknown
usage, not zero usage. Payer rows are listed by store sequence (`seq`), which
need not follow the order of the attempts. The JSON copies decode the host's
nested `data` JSON but leave the payer's SQL `usage_json` as text or null.

| File | Case and host | Contents and recording test |
| --- | --- | --- |
| `oc2/credited-retry.json` | OpenCode 2.4.3, credited retry and round | Three payer rows plus session messages and parts from `real_opencode2_records_payer_refusal_fallback`. |
| `oc2/credited-retry-interleaved.json` | Queue test, retry reply stored before the refused attempt reports | Three payer rows from `opencode_credited_refusal_keeps_usage_when_the_retry_joined_first`; join against the transcript in `oc2/credited-retry.json`. |
| `oc2/refused-no-retry.json` | OpenCode 2.4.3, refusal with no retry answer | Two payer rows plus session messages and parts from `real_opencode2_records_payer_refusal_fallback`. |
| `oc2/plain-steps.json` | OpenCode 2.4.3, ordinary client step | One payer row plus session messages and parts from `real_opencode2_records_payer_refusal_fallback`. |
| `pi/credited-retry.json` | Pi 1.7.0, credited retry and round | Three payer rows plus journal entries from `real_pi_records_payer_refusal_fallback`. |
| `pi/refused-no-retry.json` | Pi 1.7.0, refusal with no retry answer | Two payer rows plus journal entries from `real_pi_records_payer_refusal_fallback`. |
| `pi/plain-steps.json` | Pi 1.7.0, ordinary client step | One payer row plus journal entries from `real_pi_records_payer_refusal_fallback`. |

The real host's test scratch and checkout paths are replaced with `/scratch`
and `/repo`. The report IDs are the input fixture's synthetic IDs. Host-generated
IDs and times are retained so the payer row and transcript can be joined using
the same values the readers see. `SHA256SUMS` pins the exact committed bytes,
including this README; verify it with `sha256sum -c SHA256SUMS` from this folder.

Only `oc2/credited-retry-interleaved.json` shows the retry report, its stored
reply, and then the refused attempt's report arriving in that order. The queue
test reuses the real OpenCode transcript and writes to a private payer store
with a fixed test clock. The refused send keeps its usage as a
`resend_first_attempt` without a `step_ref`; the retry and round step still join.

To re-record, stage OpenCode 2.4.3 and Pi 1.7.0 as in the repository's real-host
test guide, and set `THALAMUS_TEST_HOLDER_IMAGE` to the holder with `test-support`.
Set `THALAMUS_PAYER_REFUSAL_SAMPLES` to an output directory other than this one; the
captures are written to a folder named like this one inside it.
The recorders check the published checksums before writing fresh captures:

```sh
cargo nextest run --locked -p thalamus-harness-module --features test-support --lib \
  --run-ignored only -E 'test(/real_(opencode2|pi)_records_payer_refusal_fallback/)'
```

With the same output switch, re-record the interleaved payer rows without a host:

```sh
cargo nextest run --locked -p thalamus-harness-module --features test-support --lib \
  -E 'test(=runner::store::payer_queue::tests::opencode_credited_refusal_keeps_usage_when_the_retry_joined_first)'
```

The capture tests validate the joins and usage, not that two real runs reuse generated
IDs or timestamps. Publish a new version instead of replacing these pinned files.
