# Local identity read vectors (v1)

`cases.json` is generated from callosum's production `callosum.identity_read`
reply builder. Each case has a name, the local management `request`, and the
`reply` the handler serves. The request is always
`{"method":"callosum.identity_read","params":{}}`; any local caller may use
this local-only operation, and it is never federated, even when an expose
list names it. Every key is synthetic and deterministic, so regeneration is
byte-identical.

- `with_account_name`: the signed account device list names this computer, so
  the reply carries `account_name`. The stored name holds an invisible
  character, and the served name shows the display-filtered form, the same
  value `callosum.devices_read` serves as `self.account_name`.
- `without_account_name`: the list names only another device, so this
  computer is unlisted and the reply omits the member. The member is never
  `null`, never an empty string, and never the fingerprint.
- `after_rename`: the same list carrying a new name for this computer, as
  after a rename; the next read reflects the new name.

Generate a copy in an output directory from the repository root:

```sh
IDENTITY_READ_VECTOR_OUTPUT="$PWD/vector-output" cargo test --locked -p fed-module --lib devices_read::tests::identity_read_vectors_match_production -- --exact
```

The same test, without the environment variable, checks the committed file
byte-for-byte. These files are produced here, not vendored from another repo.
`SHA256SUMS` and `scan-vendored-ids.py` pin the published corpus for
downstream consumers; update both after regeneration.
