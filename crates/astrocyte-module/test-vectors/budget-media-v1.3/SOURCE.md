# Source of the examples

`media_rules_vectors_match_the_served_replies_settings_and_cards` generates
these JSON bodies from operation dispatch and the `consent.request` card
builder. Compared with `budget-media-v1.2`, media card prompts and cost facts
use the new estimate and reservation wording, and the scoped-limit case adds
a crossed project limit and an equal estimate and maximum.

To regenerate, set `ASTROCYTE_WRITE_MEDIA_VECTORS` to a writable output
directory and run `cargo test --workspace --locked media_rules_vectors_match_the_served_replies_settings_and_cards`.
The generator writes the JSON and `SHA256SUMS` using the checked-in README and
source note.
