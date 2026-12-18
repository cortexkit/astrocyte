# Search usage reports v1

These samples are the request bodies a supervised Service Connections process
sends to the Spending Tracker's `spend.event.ingest` method. Each search row is
a real `web_search` tool call through the production search chain: routing
selects the provider and model, the real backend dispatches through its reviewed
REST catalog, the usage outbox drains through `UsageDrain`, and the daemon route
delivers the frame to the Tracker stand-in. There is one row for every provider
in `SEARCH_ROUTES`, the complete set the chain can select today.

Exa contents and find-similar are separate live callers of raw `invoke` with
`op = "call"`. That facade branch uses `invoke_held_with_usage`; plugin tool
calls use `invoke_held` and do not emit these reports. No generic-invoke search
rows are included for the `web_search` providers.

The test uses synthetic credentials and local vendor stand-ins. It checks the
literal frame's provider, model, credential, measurements, and absence of
`charge_basis` before normalizing only the random `producer_ref` and wall-clock
`occurred_at_ms`, as the existing session-search samples do. A provider id that
falls back to an app key such as `brave_rest` fails the check and stops
regeneration. Each JSON file is one compact request body plus a trailing
newline. `SHA256SUMS` covers every request body and this README.

`web_search` rows contain one **billed** `request` measurement with
`quantity_units = 1` and one **observed** `result` measurement with
`quantity_units = 1`; both use `quantity_exponent = 0`. The routing stand-in
prices requests but not results. Raw-invoke rows contain only the billed request
measurement.

| Provider / live path | Provider id sent | Model sent | `auth_selection` form (synthetic) | Unit and quantities |
| --- | --- | --- | --- | --- |
| Exa / `web_search` | `exa` | `search` | `apikey:exa` | `request`: 1 billed; `result`: 1 observed |
| Tavily / `web_search` | `tavily` | `search` | `apikey:tavily` | `request`: 1 billed; `result`: 1 observed |
| Brave / `web_search` | `brave` | `web-search` | `apikey:brave` | `request`: 1 billed; `result`: 1 observed |
| DeepSeek / `web_search` | `deepseek` | `search` | `apikey:deepseek` | `request`: 1 billed; `result`: 1 observed |
| Kimi / `web_search` | `kimi-for-coding` | `search` | `apikey:kimi-for-coding` | `request`: 1 billed; `result`: 1 observed |
| Ollama / `web_search` | `ollama-cloud` | `web-search` | `apikey:ollama-cloud` | `request`: 1 billed; `result`: 1 observed |
| Exa contents / raw `invoke` | `exa` | `contents` | `apikey:exa` | `request`: 1 billed |
| Exa find-similar / raw `invoke` | `exa` | `find-similar` | `apikey:exa` | `request`: 1 billed |

Firecrawl, Jina, Kagi, Parallel, Perplexity, SearXNG, Synthetic, TinyFish, and
Z.AI have backends but no `SEARCH_ROUTES` row today, so the production chain
cannot select them and a `web_search` usage sample cannot be recorded for them.

## Regenerate

```sh
PLEXUS_REGENERATE_SEARCH_USAGE_REPORTS=1 \
  cargo test --locked -p plexus-module --test conformance \
  search_budget::usage_reports::
```

Without the environment variable, the same test compares every captured body,
the exact folder contents, and `SHA256SUMS` with the pinned files.
