# Monthly charge allowance — handler samples v1

These are inert test-store recordings from the vault route handlers. They do
not include keys, enrollment tokens, signed envelopes or credential material.

- `admin.json`: v3 `operator.op` set and clear, invalid allowance refusals (on
  both carriers), a Careful `operator.confirm`, and the Desktop `connectors.list`
  row served after a set.
- `scoped.json`: a `credential.list_scoped` row and the `auth.watch_scoped`
  `STREAM_DATA` notice triggered by adding only the allowance. The notice's
  `view` covers the listed row; its random process `epoch` is normalized to zero.
- `SHA256SUMS`: the checksums of the two recordings.

Regenerate on the Linux build server:

```sh
CK_EMIT_CHARGE_ALLOWANCE_V1=1 cargo test --locked -p credentials-module \
  --features test-support --bin ck-claustrum charge_allowance_sample_ -- --test-threads=1
```

Run the same command without `CK_EMIT_CHARGE_ALLOWANCE_V1` to verify the pinned
bytes and checksums. The `charge-basis-v1` and `charge-basis-v1.1` samples are
unchanged.
