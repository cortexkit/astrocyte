# Claude Code keep-warm payer row

This `payer_record` row comes from Thalamus's Claude Code keep-warm intake. The
warm is recorded against the native Claude Code session ID, with `request_kind`
set to `keep_warm` and both `step_ref` and `provider_response_id` null. The row
reports subscription-included usage: 3 input tokens, 100,000 cached input
tokens, and explicit zeros for output and cache writes. `usage_json` is a
string, as it is in the payer store.

Astrocyte replays the row through the payer reader to check billing,
attribution and replay deduplication. Separate test cases add cache-write
lifetime splits in memory or shift the recorded timestamp to place the warm
between two steps. The pinned sample is unchanged.

`SHA256SUMS` pins the JSON bytes, including the trailing newline. Verify it from
this directory with `shasum -a 256 -c SHA256SUMS`.

| File | SHA-256 |
| --- | --- |
| `claude-code-keep-warm-payer-row.json` | `76fc2a318ba4cf9b363b0bd67fad641dc5abdc8eee1b9c5dfdd80458b8e3e09b` |
