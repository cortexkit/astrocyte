# `usage.cache.steps` estimated counter reply vectors

Both files are exact reply bodies from the real handler, containing one
OpenCode step per reply. See [SOURCE.md](SOURCE.md) for the two replays. Both
use the request:

```json
{"method":"usage.cache.steps","params":{"harness":"opencode","session":"ses_00000000000000000000000000000001"}}
```

| File | Case |
|---|---|
| `reply-estimated.json` | A stopped step with `estimated: ["input", "output"]`. |
| `reply-reported.json` | A completed step with reported counts and no `estimated` member. |

`SHA256SUMS` records the hashes of the published reply bodies.
