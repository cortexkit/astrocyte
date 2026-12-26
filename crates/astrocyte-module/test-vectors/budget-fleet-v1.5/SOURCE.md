# Sample source and regeneration

Three computers each hold a media request and publish their records. The first one reads
the others' records and is asked for the status through dispatch.

```sh
ASTROCYTE_WRITE_FLEET_VECTORS="$PWD/fleet-vector-export" \
  cargo test -p astrocyte-module --lib --locked budget_fleet_scope_vectors_match_real_dispatch_and_sha256sums
```

Copy the exported JSON and `SHA256SUMS` into this directory. Without
`ASTROCYTE_WRITE_FLEET_VECTORS` the test writes nothing and compares this
directory with what it builds, byte for byte.
