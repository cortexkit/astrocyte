# Monthly allowance reads, v1

`exchanges.json` is one synthetic `allowance.left` request and the real handler's
reply. It shows a per-request allowance, an unknown credential, a setting with
a unit the provider does not bill, and a USD allowance with sub-cent usage. The
other computer is known but has no compatible usage record.

Regenerate on the Linux build server with
`ASTROCYTE_WRITE_ALLOWANCE_VECTORS=1 cargo test --workspace --locked --lib allowance_left_vectors_from_dispatch`.
Run the same test without that variable to verify the sample and `SHA256SUMS`.
