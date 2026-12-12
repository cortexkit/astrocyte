# Sample source and regeneration

The IDs, settings, spend and timestamps are synthetic. The test starts on
2 January 2026 in UTC with a $12 daily and $30 monthly overall limit. It seeds
one $5 metered charge and opens a $2 hold through `budget.verdict`. It feeds the
other computer's record through the strict fleet decoder, changes its
fingerprint, and moves the fixture clock past the next UTC midnight. The test
invokes the real operation dispatch for replies and uses the same local record
writer that the transport will call for the totals record.

Run the exporter from the workspace with the normal build directory:

```sh
ASTROCYTE_WRITE_FLEET_VECTORS="$PWD/fleet-vector-export" \
  cargo test --workspace --locked budget_fleet_vectors_match_real_dispatch_and_sha256sums
```

Copy the exported files into this directory. Without the export setting, the
test compares every reply and record byte and verifies `SHA256SUMS`.
