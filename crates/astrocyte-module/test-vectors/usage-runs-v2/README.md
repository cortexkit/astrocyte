# usage-runs-v2

Synthetic response bodies for the v2 Runs reads. Success bodies have a `result`
member; refusals have an `error` member. The files are compact JSON with no final
newline. See [SOURCE.md](SOURCE.md) for request parameters and regeneration.

| File | Contract case |
|---|---|
| `list-with-unmanaged.json` | Three execution rows, earlier calls by reason, and one unmanaged Codex call in its own group |
| `list-without-unmanaged.json` | The same three execution rows and earlier calls, with the unmanaged group omitted |
| `list-work-filter.json` | Mason or Sidekick › gather: two rows. The follow-up shares Mason's row, one call is covered by plan, and the Sidekick job has no calls yet. |
| `list-runner-filter.json` | Model Runner or Pi: two rows, including a Thalamus turn with a payer-derived start |
| `rows-work-left.json` | With the work example scoped to Running, the succeeded Mason job is in `left` and the Sidekick row remains |
| `rows-runner-left.json` | With the runner example scoped to the selected Alfonso or unassigned, the reattributed Pi turn is in `left` and the Mason row remains |
| `detail-whole.json` | Both Mason calls and whole-execution figures; no `range` figures |
| `detail-range.json` | The same two items, but a range containing only the follow-up call |
| `list-worker-retry.json` | Failed worker and successful retry, with separate job keys |
| `list-first-page.json` | A page with an opaque `next` and an ended run whose start is missing |
| `list-next-page-retired.json` | A late link groups two runs from either side of the cursor; both keys retire and the replacement appears on this page |
| `rows-late-start.json` | Refresh of the first page: one retired key and an end timestamp earlier than the now-known start, with the original sort time |
| `list-range-too-large.json` | A range over 31 days |
| `list-mismatched-cursor.json` | A cursor reused after `include_unmanaged` changed |
| `rows-too-many-keys.json` | A request with 201 keys |
| `rows-malformed-key.json` | A key with an empty Model Runner run handle |

`SHA256SUMS` covers the JSON bodies, this README and `SOURCE.md`. The v1 list and
detail bodies remain in [usage-runs-v1](../usage-runs-v1/README.md).
