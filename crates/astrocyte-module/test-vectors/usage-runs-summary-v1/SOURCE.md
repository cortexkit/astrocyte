# Synthetic source

The `runs_summary_vectors_match_dispatch_and_sha256sums` test seeds two temporary
stores with the synthetic allowance and ledger calls used by
[usage-runs-v2.5](../usage-runs-v2.5/README.md). It adds one synthetic call to each
run on the second day. All cases go through `usage.runs.detail` dispatch. The
fleet cases use an in-process fake peer service that runs the real `runs_detail`
share handler against the owner store. No live data or service is used.

To regenerate these cases, run
`ASTROCYTE_EXPORT_RUNS_V2_VECTORS=1 cargo test --workspace --locked runs_summary_vectors_match_dispatch_and_sha256sums -- --nocapture`
on the build server. Each `VECTOR` line gives a file name and its exact `content`
string, including the checksum file.
