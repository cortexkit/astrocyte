# thalamus-run-references-v1

Exact `turn_ended.v1` bodies from Thalamus's in-process runner and publisher at
`a0fdd1e72b7c493a93b195adfd5d398f19d0ef87`. The real hosts ran against loopback
stand-in models: OpenCode 2.5.1, Pi 1.10.0, and Claude Code 2.1.346. No daemon or
installed session store was used.

| File | Recorded ending |
| --- | --- |
| `opencode2-turn-ended.json` | Second turn of a two-turn OpenCode 2 chat. |
| `pi-turn-ended.json` | Second turn of a two-turn Pi chat. The reply reference is the journal entry id, not its streaming id. |
| `claude-code-turn-ended.json` | Second turn of a two-turn Claude Code chat. |
| `opencode2-turn-ended-no-reply.json` | A separate OpenCode 2 run whose model request was refused. The prompt was stored, but no `first_reply` qualified. |

The three successful cases compare the bound `session` and both message ids against
the route and its `session.read` response, and check `first_reply` against the
run's first `step.finished` hint. The bodies are unmodified; they contain references,
not chat content. `SHA256SUMS` covers every other file in this directory.

To record a new set, stage the pinned hosts and holder image as in the repository's
worker guide. Set `THALAMUS_RUN_REFERENCES_DIR` to an empty writable directory and run:

```sh
cargo nextest run --locked -p thalamus-harness-module --features test-support \
  --lib --run-ignored only --no-fail-fast \
  -E 'test(/turn_ended_run_references_match_session_read$/)'
```
