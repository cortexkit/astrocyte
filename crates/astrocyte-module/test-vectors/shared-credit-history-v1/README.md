# Shared monthly credit history v1

These are synthetic app requests and replies from the served operations. The
computer IDs, run IDs and recorded usage are fixtures, not authentic data.
Each example includes the method and parameters; `paged-runs.json` and
`disputed-runs.json` contain both requests and replies in walk order.

| File | Purpose |
| --- | --- |
| `empty-report.json` | Both computers participate in the read, but the selected range is empty and `credit_warnings` is `[]`. |
| `disputed-overview.json` | Both computers used the same key; one has no historical setting. The USD 0.012 recorded cost stays billed and January reports one disputed key. |
| `incomplete-computer.json` | An older computer cannot answer the calendar request, so it is excluded; the included computer still has zero billed cost and no warning. |
| `multi-month-report.json` | A key changes units and then loses its credit. An unrelated credit still applies and disputes in January and February produce two month entries. |
| `paged-runs.json` | One run per page, the same totals and empty warnings on both pages, and the same opt-in choice repeated with the returned cursor. |
| `disputed-runs.json` | The same two pages, but one computer has no historical setting. The USD 0.012 recorded cost stays billed, and both pages repeat the warning for January. |
| `SHA256SUMS` | SHA-256 digests of the six JSON samples. |

The ignored `shared_credit_write_served_samples` test generates the samples
and checksums using the real dispatch operations. The
`shared_credit_served_samples_match_handlers` test regenerates them in memory
and compares their bytes to the checked-in files.
