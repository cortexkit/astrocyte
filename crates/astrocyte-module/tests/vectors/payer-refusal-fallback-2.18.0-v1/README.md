# Payer rows for Anthropic Auth 2.18.0 refusal fallback

This is what the released Anthropic Auth 2.18.0 produces. Its billing reports carry no
`fallback` member: no host request ID, no role, no cause, no credit flag and no
round. The report fixtures in `tests/fixtures/payer-refusal-2.18.0/` are the
reports of `payer-refusal-fallback-2.18-v2` with `fallback` removed and nothing
else changed. That set shows the shape of Anthropic Auth's next release.

In 2.18.0 a refusal round reports like this:

- The refused send and its in-step retry carry the host's own billing fields
  unchanged. The refused send keeps the host's `attempt` (1 here). The retry gets
  that number plus 1, plus 1 more for each further target tried, and always a
  fresh `attempt_id`.
- Each report names the model that send used: the requested model for the refused
  send, the fallback target for the retry. The refused send's `outcome` is
  `completed`. No member marks it as refused.
- A later round step is an ordinary report whose `model` differs from the model
  the host asked for.
- The refused send is reported before the retry is sent. The retry is reported when
  its own response finishes; a retry that fails before any response reports
  `outcome: "failed"` at once.

Each real-host JSON file pairs all `payer_record` columns with the transcript a real host
stored while a test reporter replayed the 2.18.0 fixture reports in order.
The reporters do not run the auth plug-in or send live traffic. The loopback
Anthropic stream returns only the reply visible to the host. The host transcript
and payer rows both use the provider ID `anthropic`, as they do on live hosts.

- **Source model:** The model the host asked for (`claude-opus-5-5`).
- **Target model:** The fallback model the plug-in retried on after a refusal (`claude-opus-4-8`).
- **Retry:** The send on the target model in the same step as the refusal. The
  case keeps the name `credited-retry` from the v2 set; 2.18.0 doesn't report the credit.
- **Round step:** A later request served on the target model in the same refusal
  round, the second turn of `credited-retry`.

With the reports arriving in the order they are sent, the payer rows have the same kinds,
joins and usage as the v2 set. The send that got the refusal is a
`resend_first_attempt` with its own usage when the retry's reply is stored, and the
`main` row of the stored refusal when the retry failed. In the retry and the later
round step, the transcript still names the source model, while the joined payer row's
`model` names the target model that served the request. The retry that got HTTP 400 has
unknown usage, not zero usage. Payer rows are listed by store sequence (`seq`). The JSON
copies decode the host's nested `data` JSON but leave the payer's SQL `usage_json` as
text or null.

| File | Case and host | Contents and recording test |
| --- | --- | --- |
| `oc2/credited-retry.json` | OpenCode 2.4.3, retry and round | Three payer rows plus session messages and parts from `real_opencode2_records_payer_refusal_fallback_2_18_0`. |
| `oc2/refused-no-retry.json` | OpenCode 2.4.3, refusal with no retry answer | Two payer rows plus session messages and parts from `real_opencode2_records_payer_refusal_fallback_2_18_0`. |
| `oc2/plain-steps.json` | OpenCode 2.4.3, ordinary client step | One payer row plus session messages and parts from `real_opencode2_records_payer_refusal_fallback_2_18_0`. |
| `pi/credited-retry.json` | Pi 1.7.0, retry and round | Three payer rows plus journal entries from `real_pi_records_payer_refusal_fallback_2_18_0`. |
| `pi/refused-no-retry.json` | Pi 1.7.0, refusal with no retry answer | Two payer rows plus journal entries from `real_pi_records_payer_refusal_fallback_2_18_0`. |
| `pi/plain-steps.json` | Pi 1.7.0, ordinary client step | One payer row plus journal entries from `real_pi_records_payer_refusal_fallback_2_18_0`. |

The real host's test scratch and checkout paths are replaced with `/scratch`
and `/repo`. The report IDs are the input fixture's synthetic IDs. Host-generated
IDs and times are retained so the payer row and transcript can be joined using
the same values the readers see. `SHA256SUMS` pins the exact committed bytes,
including this README; verify it with `sha256sum -c SHA256SUMS` from this folder.

To re-record, stage OpenCode 2.4.3 and Pi 1.7.0 as in the repository's real-host
test guide, and set `THALAMUS_TEST_HOLDER_IMAGE` to the holder with `test-support`.
Set `THALAMUS_PAYER_REFUSAL_SAMPLES` to an output directory other than this one; the
captures are written to a folder named like this one inside it.
The recorders check the published checksums before writing fresh captures:

```sh
cargo nextest run --locked -p thalamus-harness-module --features test-support --lib \
  --run-ignored only -E 'test(/real_(opencode2|pi)_records_payer_refusal_fallback_2_18_0/)'
```

The capture tests validate the joins and usage, not that two real runs reuse generated
IDs or timestamps. Publish a new version instead of replacing these pinned files.
