# Sample source and regeneration

The fleet vector test sends verdict and status requests through dispatch and
encodes fleet records using the publisher's record builder.

```sh
ASTROCYTE_WRITE_FLEET_VECTORS="$PWD/fleet-vector-export" \
  cargo test --workspace --locked budget_fleet_vectors_match_real_dispatch_and_sha256sums
```

Copy the exported JSON and `SHA256SUMS` into this directory. Without the export
setting the test compares them byte for byte and still checks the earlier sets.
