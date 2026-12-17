# Analytics monthly allowance v1

These are synthetic `spend.report` requests and replies from the local and fleet
handlers. Both computers incurred USD 0.006 at list price on the same key and
shared-zone day. The key has a USD 0.01 monthly allowance. One old fleet peer is
left out because it cannot answer the allowance usage part.

| File | Purpose |
| --- | --- |
| `local-report.json` | Local usage only: USD 0.006 list value and credit, zero billed. |
| `fleet-report.json` | Union of the included computers: USD 0.012 list value, USD 0.010 credit and USD 0.002 billed. |
| `SHA256SUMS` | SHA-256 digests of the two JSON samples. |

The ignored `allowance_write_report_samples` test generates the samples and
checksums using the real handlers. `allowance_local_and_fleet_report_samples_match_handlers`
compares the checked-in bytes to those handlers.
