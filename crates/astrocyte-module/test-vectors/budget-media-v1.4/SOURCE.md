# Source of the examples

`media_rules_vectors_match_the_served_replies_settings_and_cards` generates
these JSON bodies from operation dispatch and the `consent.request` card
builder. Compared with `budget-media-v1.3`, the generator advertises Cingulate's
presence capability to show which reasons require presence. The variable-price
prompt now separates the request from the estimate and reservation; the
fixed-price prompt and cost facts are unchanged.

To regenerate, set `ASTROCYTE_WRITE_MEDIA_VECTORS` to a writable output
directory and run `cargo test --workspace --locked media_rules_vectors_match_the_served_replies_settings_and_cards`.
The generator writes the JSON and `SHA256SUMS` using the checked-in README and
source note.
