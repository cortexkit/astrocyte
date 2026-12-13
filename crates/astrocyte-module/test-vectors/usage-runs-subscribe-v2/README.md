# usage-runs-subscribe-v2

Synthetic request and `StreamData` bodies for `usage.runs.subscribe` with
`v: 2`. The JSON files are the exact compact wire bodies, without a final newline.

| File | Contract case |
|---|---|
| `request.json` | Open the v2 watch |
| `notice.json` | A committed lifecycle event advances `revision` without any call or charge |

The cursor is an opaque change token, not a resume or paging cursor. The v1
notice remains [cursor-only](../usage-runs-subscribe-v1/notice.json).
`SHA256SUMS` covers the JSON files, this README and [SOURCE.md](SOURCE.md).
