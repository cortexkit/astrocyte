# Source of the examples

`budget_card_wait_v1_served_vectors` drives budget dispatch and records the
filing the card poller sends to a fake Approvals peer. It also checks the
served reply envelope and replaces generated IDs with fixed example IDs.

To regenerate, set `ASTROCYTE_WRITE_BUDGET_CARD_WAIT_VECTORS` to a writable
output directory and run:

```sh
cargo test --workspace --locked budget_card_wait_v1_served_vectors
```

Copy the JSON and `SHA256SUMS` from the output directory into this directory.
