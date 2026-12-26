# Attribution join inputs, version 1

`claude-roots.json` uses invented session IDs in the format that the
Third-Party Harnesses module writes for Claude Code. The runner library
computes `session_ref` from the runner, harness and `owner_session`, not
Claude Code's UUID. Both the reference and the UUID must point to the same
owner. `SHA256SUMS` pins the bytes.
