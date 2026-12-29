# Paid extras v1

These are synthetic `request`/`reply` exchanges from the real read dispatch,
using the ledger in [ledger.json](ledger.json) and a frozen UTC clock. See
[SOURCE.md](SOURCE.md) for provenance. The status examples use the fixture
clock as the value of the opaque `status_revision`; the test checks the actual
token is an unsigned integer before comparing the rest of the response.

| Files | Shows |
|---|---|
| `spend-report.json`, `attributed-report.json` | Local range rows and currency totals, with and without attribution grouping. The refund lowers the adjusted row to −4,000,000 nanos without changing its 41,000,000-nanos subset. |
| `runs-list.json`, `runs-rows.json`, `runs-detail.json` | The same calls as a run, a rows refresh and detail limited to the current day. The earlier confirmed call stays in `whole`, not `range`; the EUR call keeps its item flags but adds nothing to the USD subset. |
| `budget-status.json` | Day and month scopes with a 59,000,000-nanodollar unresolved reservation fallback, separate from 102,000,000 nanos of estimated paid extras. |
| `fleet-spend-report.json`, `fleet-attributed-report.json`, `fleet-runs-list.json`, `fleet-budget-status.json` | The same reads with a second computer sharing one priced extra and one with no measurements. |

Run the replay with
`cargo test --workspace --locked paid_extras_v1_vectors_match_real_dispatch_and_sha256sums`.
It checks the exact exchanges and `SHA256SUMS`, independently checks amounts,
counts and flags, and compares the ordinary fields against an unmarked replay.
