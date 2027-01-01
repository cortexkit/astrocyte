# Worker folders in `spend.report`

These are complete synthetic requests and replies for a January 2025 ledger.
The main repository has two checkouts; one has calls on two days. The ledger
also has a checkout whose repository is not recorded and a call without any
folder. The fleet adds a current computer and excludes an older computer that
does not recognise `worker_folders`.

| File | Contents | SHA-256 |
|---|---|---|
| `month-range.json` | January as one bucket with distinct checkout counts | `0ede2783848dfbf8e87e7f47852e5d289d63e5b2020c93ee5ccf29a42d5f19be` |
| `month-by-day.json` | The same month as calendar day buckets | `0bc9a538adcadec2ac76aa50ce364953ee2856b3884e51bbc029b30b3fe3966c` |
| `pressed-repository.json` | The report after selecting the repository row | `f9a9d440dc8992f669cb13605ee2767f394a307486745a7bfb0dd22d667a6517` |
| `unknown-repository.json` | The report after selecting the unknown-repository row | `c074ee7124ebf95a7ab04da0fdd703f2f9171c1ef3ecfceea3058e0423bbc0e8` |
| `fleet-older-peer.json` | A folded fleet month with an older computer excluded | `bc3bc77b711f80427baf5c719fc598646231d10d09c9ee19b3c0046843b3acd0` |
| `legacy-range.json` | The same local month without opting in to folding | `cf4ff4cedeb86f39c1685fbd0330e8e68a8271b440290e8f9df919d55f401b92` |
| `packed-share.json` | A folded `spend.share.read` request and its Zstandard-packed result | `b0ad270bc1370ed30bf91443a3c1f0ef2afb9765829f1ec121f951cf2ff3a478` |

`SHA256SUMS` records the checksum of each exact JSON file. Regenerate the
vectors and checksums with:

```sh
cargo test --locked -p astrocyte-module --lib worker_folders_write_samples -- --ignored
```

On a build server, set `ASTROCYTE_WRITE_REPORT_WORKER_FOLDERS_VECTORS` to a
writable output folder and copy the verified files back into this directory.
