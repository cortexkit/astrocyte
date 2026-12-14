# usage-runs-v2.3

Synthetic `usage.runs.detail` responses for requests with `v: 2`. These
examples supplement the earlier Runs vectors with exact stored chat and
message references. Each body is compact JSON with a `result` member and no
final newline.

| File | Contract case |
|---|---|
| `detail-opencode2.json` | OpenCode 2 chat and message IDs; the payer's harness is still `opencode` |
| `detail-pi.json` | Pi chat and journal entry IDs |
| `detail-claude-code.json` | Claude Code chat, start entry and API reply ID |
| `detail-model-runner-head.json` | A retried step has two call items. Only the attempt that stored the reply has its ID. A later step has an earlier timestamp; step order still determines the first reply. |
| `detail-model-runner-summary.json` | The summary's system entry and the user start entry are distinct. The run has no reply. |
| `detail-model-runner-long-session.json` | The start body omits a long session name; the recorded header supplies it. |
| `detail-model-runner-old.json` | A start body and header without any chat or message references |
| `detail-opencode2-old-file.json` | A file-read call has a stored reply ID even though its run has no chat reference. |
| `detail-thalamus-payer-only.json` | A payer-only call has no reply ID. |
| `detail-job.json` | A job with independent Model Runner and Pi member locators |

`SHA256SUMS` covers the JSON bodies, this README and [SOURCE.md](SOURCE.md).
