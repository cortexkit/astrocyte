# Model Runner sign-in samples

These are synthetic records supplied by Model Runner. The supplied
`SHA256SUMS` covers the original JSONL files, which are copied unchanged.
Each pair contains one segment summary followed by the billed attempt.

| Sample | Does the mark count? | Reason |
| --- | --- | --- |
| `sign-in-both.jsonl` | Yes | Both stated members identify a ChatGPT sign-in. |
| `sign-in-custom.jsonl` | Yes | The statement identifies an older name as a ChatGPT sign-in. |
| `sign-in-provider.jsonl` | No | The provider is stated, but neither the statement nor the name gives a method. |
| `sign-in-replaced.jsonl` | Yes | The statement describes `example-before`, the recorded paying credential, not `example-pool`, the routing name. |
| `sign-in-unknown.jsonl` | No | Neither the statement nor the name provides the sign-in facts. |
| `sign-in-unproven.jsonl` | No | Neither the statement nor the name provides the sign-in facts. |
