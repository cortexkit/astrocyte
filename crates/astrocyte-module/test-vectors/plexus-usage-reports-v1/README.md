# Plexus usage report replay

These are the exact JSON request bodies received by a supervised stand-in Spending Tracker in `search_budget::live_daemon_web_search_budget_verdicts_attribution_and_outages`, not bodies reconstructed from logs. They use synthetic accounts and a loopback vendor fixture. Replay the files as UTF-8 request bodies; `shasum -a 256 -c SHA256SUMS` checks the captured bytes.

| File | Scenario |
| --- | --- |
| `search-no-owner-1.request.json`, `search-no-owner-2.request.json` | Exa searches sent while no `budget/v1` owner was running. The queue sent the reports after owner registration. No hold link; the result count is `observed`. |
| `search-held.request.json` | A paid Exa search after a verdict placed a hold. Routing priced the request but not the results, so the raw result count is `observed`. The request names the verdict's request ID and carries the worker route's Alfonso and project. |
| `search-held-per-result.request.json` | The same vendor fixture with a test routing price that also sets `output.per_result`. The raw result count is now `billed`. Both held searches count two vendor entries even though the user received only one usable result. |
| `connector-invoke.request.json` | A credentialed Exa connector invoke, with one request measurement and no hold link. Its app key is `exa_rest`, distinct from the search route's provider `exa`. |

These are ingest requests only. To verify a hold link on a replay, first place a hold under the held request's `budget_request_id`. Replay the identical request twice to check that the owner returns `recorded` followed by `exact_redelivery`. The bodies contain no rates, amounts, query strings or credential data.

Capture command, with the destination directory already created:

```sh
PLEXUS_CAPTURE_USAGE_REPORTS="$PWD/usage-captures-run" \
  cargo test --locked -p plexus-module --test conformance search_budget::
```
