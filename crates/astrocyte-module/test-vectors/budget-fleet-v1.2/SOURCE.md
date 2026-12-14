# Sample source and regeneration

The IDs, settings, names, spend and timestamps are synthetic. The test starts
on 2 January 2026 in UTC with a $12 daily and $30 monthly overall limit. It
seeds one $5 charge, opens a $2 hold through `budget.verdict`, feeds both peer
records through the strict decoder, changes one fingerprint and moves its clock
past the next UTC midnight. Replies use the real operation dispatch. The
record uses the same builder and encoder as the hub publisher. Compared with
`budget-fleet-v1.1`, only the four status replies change: with no media rules
configured they now carry the explicit empty `media` member.

```sh
ASTROCYTE_WRITE_FLEET_VECTORS="$PWD/fleet-vector-export" \
  cargo test --workspace --locked budget_fleet_vectors_match_real_dispatch_and_sha256sums
```

Copy the exported files into this directory. Without the export setting, the
test compares every reply and record byte and verifies `SHA256SUMS`.
