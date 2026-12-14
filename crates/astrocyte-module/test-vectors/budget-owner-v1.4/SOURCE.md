# Source of the examples

The operation and stream examples come from
`budget_owner_v1_samples_round_trip_through_dispatch`. The two card envelopes
come from `budget_card_consent_requests_match_pinned_vectors` and differ from
`budget-owner-v1` only by `scope.spend_kind: "limit"`. Compared with
`budget-owner-v1.3`, only the two status replies change: with no media rules
configured they now carry the explicit empty `media` member.

To regenerate, set `ASTROCYTE_WRITE_BUDGET_OWNER_VECTORS` to a writable output
directory and run both tests with `cargo test --workspace --locked <test-name>`.
After copying the generated JSON into this directory, run
`sha256sum README.md SOURCE.md *.json > SHA256SUMS` with `LC_ALL=C`.
