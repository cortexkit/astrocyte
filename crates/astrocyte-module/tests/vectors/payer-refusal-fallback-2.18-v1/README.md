# Payer rows for Anthropic Auth 2.18 refusal fallback

Each JSON file pairs all `payer_record` columns with the transcript a real host
stored while a test reporter replayed the Anthropic Auth fixture reports in order.
The reporters do not run the auth plug-in or send live traffic. The loopback
Anthropic stream returns only the reply visible to the host: the target answer
and round reply, the surfaced source refusal, or an ordinary source answer. The
requested host model stays `claude-opus-5-5`; the payer row's `model` is the
reported serving model. In both hosts' credited retry and round, the transcript
still names the source and the joined payer row names `claude-opus-4-8`. The
400 attempt has unknown usage, not zero usage. The JSON copies decode the host's
nested `data` JSON but leave the payer's SQL `usage_json` as text or null.

| File | Case and host | Contents and recording test |
| --- | --- | --- |
| `oc2/credited-retry.json` | OpenCode 2.4.3, credited retry and round | Three payer rows plus session messages and parts from `real_opencode2_records_payer_refusal_fallback`. |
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

To re-record, stage OpenCode 2.4.3 and Pi 1.7.0 as in the repository's real-host
test guide, and set `THALAMUS_TEST_HOLDER_IMAGE` to the holder with `test-support`.
Set `THALAMUS_PAYER_REFUSAL_SAMPLES` to an output directory other than this one.
The recorders check the published checksums before writing fresh captures:

```sh
cargo nextest run --locked -p thalamus-harness-module --features test-support --lib \
  --run-ignored only -E 'test(/real_(opencode2|pi)_records_payer_refusal_fallback/)'
```

The capture tests validate the joins and usage, not that two real runs reuse generated
IDs or timestamps. Publish a new version instead of replacing these pinned files.
