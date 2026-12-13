# Stopped-step usage v1

These are inputs for readers of llm-runner 0.10.25's `step.finished.v1` and
Thalamus's stopped-step payer records. They came from real pinned hosts on
Linux, with a loopback model service and a Thalamus `test-support` build. No
live provider or installation was used.

| File | What happened |
|---|---|
| `claude-code.json` | Claude Code 2.1.346 kept the partial reply. The gateway kept reported input and both cache-write lifetimes; output and reasoning were estimated. Run usage also includes the completed retry, which didn't report a cache-write split. |
| `opencode2.json` | OpenCode 2.5.1 stored an aborted reply with no reported counts. The runner estimated input from the preceding completed step and appended entries, and output from the stored reply. |
| `pi.json` | Pi 1.10.0 cancelled a native Anthropic reply. Pi kept the input count from `message_start`; only output was estimated. |
| `before-reply.json` | OpenCode 2.5.1 stored the cancellation before the provider began its reply. There were no reported counters or estimates. The test did not submit a payer report. |
| `claude-reconciliation.json` | Store-level supplement: a report that arrives first joins by request id; a journal entry that arrives first joins by provider message id. An unmatched report settles at the queue deadline with only gateway counters. |

`step_finished` is the published event body, `run_usage` is the `usage` member
of `run.status`, and `payer_row` is a row of `payer_record` when there was one.
`payer_row.usage_json` is a string, as it is in SQLite. The payer row's `session`
is the host's session id, which may differ from the runner session id in the event.
Runtime-generated host ids and attempt ids were replaced where needed, and
timestamps were rebased while preserving elapsed times. Join keys were changed
together. The account and credential labels are from the stand-in service.
No prompts, responses, tool arguments, local paths, or credentials are included.

OpenCode and Pi use their native model transports here. The tests submit a
synthetic payer identity, without adding any provider usage. The separate
Claude reconciliation cases are from the payer-report queue's store tests, not additional
host captures; their `payer_row` omits SQLite columns the queue hasn't assigned.

Use the ignored real-host tests whose names contain `stopped_usage` to capture
the records again; see the Linux host setup in the repository's worker guide.
They print the JSON after `STOPPED_USAGE_SAMPLE <case>`. Check the published
files with `sha256sum -c SHA256SUMS` from this directory.

Astrocyte and Striatum must both decode the nonempty `estimated` field before
Thalamus emits it in shipping builds. Astrocyte must also price the stopped
`main` row from `usage_json` in preference to the native host counters. A field
absent from an event or payer envelope is not a reported zero. A stopped-only
run has `steps: 0`, and a stopped step whose reply began contributes to
`stopped_steps`, not `steps`.
