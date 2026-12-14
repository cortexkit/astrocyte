# Service Connections session search samples

Copied from Plexus tag `session-search-v1`, commit
`628dc63e984807ade7ec9e2f738cf9939b2c217c`, directory
`crates/plexus-module/tests/fixtures/session-search-v1/`.

The upstream `SHA256SUMS` SHA-256 is
`c7519c201c68718479fd7aa36c7f5ea66e66afffc7066f945c4153db7514c588`.
Only the four Spending Tracker requests are copied; the manifest also lists other upstream files.
The recorded usage is unheld: the stand-in verdict did not return a hold, so the
report omits `budget_request_id` even though `producer_ref` matches the request ID.
