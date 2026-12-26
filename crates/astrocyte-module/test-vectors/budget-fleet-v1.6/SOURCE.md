# Sample source and regeneration

The test has one computer publish its record, changes the version in it, has the other
computer read it, and asks for the status through dispatch.

```sh
ASTROCYTE_WRITE_FLEET_VECTORS="$PWD/fleet-vector-export" \
  cargo test -p astrocyte-module --lib --locked budget_fleet_unreadable_vectors_match_real_dispatch_and_sha256sums
```

Copy the exported JSON and `SHA256SUMS` into this directory. Without
`ASTROCYTE_WRITE_FLEET_VECTORS` the test writes nothing and compares this
directory with what it builds, byte for byte.
