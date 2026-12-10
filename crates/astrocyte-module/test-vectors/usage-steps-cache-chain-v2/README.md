# Usage step feed cache chain v2

Synthetic samples from astrocyte's `usage.steps.read` handler. The first reply
shows a runner row with a continued chain. In the second reply, its file row
keeps that chain, a late runner event has re-emitted a different file row
with an `expired` chain report, and a file-only step has no report. All
identities, timestamps and counts are invented.

Regenerate the files with `ASTROCYTE_REGENERATE_CACHE_CHAIN_V2=1 cargo test
--workspace --locked cache_chain_v2_published_vectors_match_real_step_feed_handlers`,
but only before the set is tagged and shared. Readers pin these bytes, so once
the set is shared a change goes in a new versioned folder instead.
The ordinary test compares the samples, SHA256SUMS and this README byte for byte.

| File | SHA-256 |
| --- | --- |
| `reply-feed-read-runner.json` | `d4451646d52a37542acb727eb3cdda68c1ee9ecb48328d181d013f1d45cfa25e` |
| `reply-feed-read-files.json` | `0abfd8a0fdfac3a949f93fd6511744219c6a9cfd7b0f71fe0c6a51ed4a513419` |
