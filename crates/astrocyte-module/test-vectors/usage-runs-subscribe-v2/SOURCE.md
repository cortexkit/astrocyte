# Source and regeneration

`runs_subscribe_v2_vectors_match_stream_data_and_sha256sums` opens a Direct
route over a stand-in daemon and sends a v2 request with the subscription flag.
After the real handler registers the watch, the test commits a synthetic Model
Runner start to a fresh store through the writer that wakes subscribers. It
captures the actual `StreamData` body; no call or charge is added.

```sh
ASTROCYTE_EXPORT_RUNS_V2_VECTORS=1 cargo test --workspace --locked runs_subscribe_v2_vectors -- --nocapture
```

Each `VECTOR` line contains `dir`, `name` and the exact `content` string. Write
the UTF-8 bytes of `content` to `test-vectors/<dir>/<name>` under
`crates/astrocyte-module`, without adding a newline. Re-run the test with the
export flag unset to verify the checked-in files and checksums.
