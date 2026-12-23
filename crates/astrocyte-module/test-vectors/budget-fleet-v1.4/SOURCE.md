# Sample source and regeneration

The test publishes one computer's record, has the other one read it, and asks
for the status through dispatch.

```sh
ASTROCYTE_WRITE_FLEET_VECTORS="$PWD/fleet-vector-export" \
  cargo test -p astrocyte-module --lib --locked budget_fleet_differs_vectors_match_real_dispatch_and_sha256sums
```

Copy the exported JSON and `SHA256SUMS` into this directory. Without the export
setting the test compares them byte for byte.
