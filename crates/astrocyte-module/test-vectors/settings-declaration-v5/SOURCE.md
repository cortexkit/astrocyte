# Sample source and regeneration

The test calls the settings declaration builder with fleet sharing marked on.
It omits the enclosing request's machine-specific configuration path.

```sh
ASTROCYTE_WRITE_SETTINGS_VECTORS="$PWD/settings-vector-export" \
  cargo test --workspace --locked settings_declaration_vectors_match_served_schema
```

Copy the exported files into this directory. Without the export setting, the
test compares the generated schema and checksums byte for byte.
