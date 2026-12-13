# Sample source and regeneration

The test takes the schema from the production settings declaration builder.
It omits the enclosing request's machine-specific configuration path.

```sh
ASTROCYTE_WRITE_SETTINGS_VECTORS="$PWD/settings-vector-export" \
  cargo test --workspace --locked settings_declaration_vectors_match_served_schema
```

Copy the exported files into this directory. Without the export setting, the
test compares the generated schema and checksums byte for byte.
