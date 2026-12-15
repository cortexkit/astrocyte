# Sample source and regeneration

The media vector test uses the real settings decoder, admission and read
handlers, and card filing code. The zone mismatch uses the fleet sample's
three-computer scenario.

```sh
ASTROCYTE_WRITE_MEDIA_VECTORS="$PWD/media-vector-export" \
  cargo test --workspace --locked media_rules_vectors_match_the_served_replies_settings_and_cards
```

Copy the exported JSON and `SHA256SUMS` into this directory. Without the export
setting the test compares them byte for byte and still checks the earlier sets.
