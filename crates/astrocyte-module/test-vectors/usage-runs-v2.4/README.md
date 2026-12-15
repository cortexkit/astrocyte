# usage-runs-v2.4

Synthetic `usage.runs.detail` responses for requests with `v: 2`. This set
keeps every response from v2.3 and adds examples where the chat differs from
the billing session or some reply references are missing. Each response is
compact JSON with a `result` member and no final newline.

| File | What it shows |
|---|---|
| `detail-opencode2.json` | The chat and message IDs come from OpenCode 2, while the call is billed under the `opencode` harness. |
| `detail-pi.json` | Pi chat and journal entry IDs. |
| `detail-claude-code.json` | Claude Code chat, start entry, and API reply ID. |
| `detail-model-runner-head.json` | A retried step has two call items. Only the attempt that stored the reply has its ID. A later step has an earlier timestamp; step order still determines the first reply. |
| `detail-model-runner-summary.json` | The summary's system entry and the user start entry are distinct. The run has no reply. |
| `detail-model-runner-long-session.json` | The start body omits a long session name; the recorded header supplies it. |
| `detail-model-runner-old.json` | An older run has no chat or message references in either the start body or header. |
| `detail-opencode2-old-file.json` | A file-read call has a stored reply ID even though its run has no chat reference. |
| `detail-thalamus-payer-only.json` | A billing-only call has no reply ID. |
| `detail-job.json` | A job has separate transcript references for its Model Runner and Pi runs. |
| `detail-opencode2-summary-chat.json` | The OpenCode 2 summary chat has a different session ID from the `opencode` billing host. The first reply matches both the call's step reference and its reply ID. |
| `detail-thalamus-failed-no-mids.json` | A failed turn has a chat but neither a start nor a first reply ID. |
| `detail-thalamus-failed-start-only.json` | A failed turn has a chat and a start ID but no first reply ID. |
| `detail-model-runner-start-only.json` | A run records a chat and a start ID. Its only attempt failed, so neither the run nor the call has a reply ID. |
| `detail-model-runner-first-row-no-reply.json` | The first call item is a failed attempt with no reply ID. The next item is the served attempt, whose reply ID matches the run's first reply ID. |

`SHA256SUMS` covers the JSON bodies, this README and [SOURCE.md](SOURCE.md).
