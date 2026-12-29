# `usage.steps.hosts` wire examples

`step_hosts_wire_exchange` generates these examples through operation dispatch
against a synthetic ledger. It checks the reply bytes and the digest below.
To regenerate the examples, run that test with `ASTROCYTE_REGENERATE_STEP_HOSTS`
set to a writable output filename.

The managed example includes OpenCode history that is no longer live. The
unmanaged example returns only the standalone host. A quiet session has two
empty lists and still returns the current feed cursor. The other cases show
request refusals.

| File | SHA-256 |
|---|---|
| `cases.json` | `c4720a3a7965580582f94fee93ca20447d573bd6c80a4458f436f1b0c910ff10` |
