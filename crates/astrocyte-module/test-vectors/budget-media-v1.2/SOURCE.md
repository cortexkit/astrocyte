# Source of the examples

`media_rules_vectors_match_the_served_replies_settings_and_cards` generates
these JSON bodies from operation dispatch and the `consent.request` card
builder. Compared with `budget-media-v1`, the existing card examples change
only in `scope`. The extra examples show default and explicit ask reads and
an approval triggered only by an ordinary spending limit. Compared with
`budget-media-v1.1`, only the no-rule status reply changes: it now carries
the explicit empty `media` member.

To regenerate, set `ASTROCYTE_WRITE_MEDIA_VECTORS` to a writable output
directory and run `cargo test --workspace --locked media_rules_vectors_match_the_served_replies_settings_and_cards`.
The generator writes the JSON and `SHA256SUMS` using the checked-in README and
source note.
