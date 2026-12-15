# Source of the examples

`budget_approval_v1_served_vectors` drives budget dispatch and the card poller
against a fake Approvals peer. It checks the replies with the budget contract
decoder and replaces generated Spending Tracker card IDs with fixed example IDs.

To regenerate, set `ASTROCYTE_WRITE_BUDGET_APPROVAL_VECTORS` to a writable
output directory and run:

```sh
cargo test --workspace --locked budget_approval_v1_served_vectors
```

Copy the JSON and `SHA256SUMS` from the output directory into this directory.
