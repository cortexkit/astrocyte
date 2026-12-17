# Allowances in spend limits, v1

`exchanges.json` holds three synthetic exchanges from the real handlers. A
`budget.verdict` wholly covered by the free units still grants a hold. After
metered use crosses the allowance, `spend.limits.status` shows the billed
month and the consumed sign-in allowance, and another verdict hits the limit.
The granted hold ID is normalized to `example-hold`, and the status revision is
normalized to the fixture clock so it does not depend on boot time.

Regenerate on the Linux build server with
`ASTROCYTE_WRITE_ALLOWANCE_VECTORS=1 cargo test --workspace --locked --lib budget_allowance_vectors_from_dispatch`.
Run the same test without that variable to verify the samples and `SHA256SUMS`.
