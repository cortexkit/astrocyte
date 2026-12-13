# Broca run lifecycle intake fixtures

These two files are unmodified copies of the `broca-run-lifecycle-events-v1`
contract samples, captured at Model Runner source commit `f8bf96e8d`. The rig
replayed a completed turn and a cancelled turn through the runner's session and
outbox, then fetched each body on the owning session. `run_event_get.jcs`
contains the exact bytes whose SHA-256 is in `claim_check.sha256`.

| File | Scenario | SHA-256 |
| --- | --- | --- |
| `completed.json` | Completed turn (`seq` 3 and 12) | `0e346a8360243607bcda2391b61c6335cf1a7c70088b0561f40b3f5b6aaa28ae` |
| `cancelled.json` | Caller-cancelled turn (`seq` 14 and 19) | `626c00d3c6cdb96c6ff88dea0e7faf26c877eece9fc8f52dc2369ed5eec3e875` |
