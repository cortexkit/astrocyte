# Source of the examples

`media_rules_vectors_match_the_served_replies_settings_and_cards` generates
these JSON bodies from operation dispatch and the `consent.request` card
builder. Compared with `budget-media-v1.4`, `once` status and media-check rows
add `since_ms` (the rule's saved start); `day`, `month` and `ask` rows are
unchanged, and verdict rules and card scopes never carry it. The v1.4
comparator ignores exactly that member.

To regenerate, set `ASTROCYTE_WRITE_MEDIA_VECTORS` to a writable output
directory and run `cargo test --workspace --locked media_rules_vectors_match_the_served_replies_settings_and_cards`.
The generator writes the JSON and `SHA256SUMS` using the checked-in README and
source note.
