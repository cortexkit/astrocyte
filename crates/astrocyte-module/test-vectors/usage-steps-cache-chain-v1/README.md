# Usage step feed cache chain v1

Synthetic samples from astrocyte's `usage.steps.read` and `usage.steps.subscribe`
handlers after admitting llm-runner 0.10.7 step events. The read shows a continued
chain, `expired`, `first_request`, a non-continuation with no reason, and a step
with no chain report. The coalesced notice contains only the newest committed
cursor (`through`). All identities, timestamps and counts are invented.

Regenerate an unpublished set with `ASTROCYTE_REGENERATE_CACHE_CHAIN=1 cargo test
--workspace --locked cache_chain_published_vectors_match_real_step_feed_handlers`.
The ordinary test compares the samples, SHA256SUMS and this table byte for byte.

| File | SHA-256 |
| --- | --- |
| `reply-feed-read.json` | `e89586eb56197b5e3ee47232292167c70838c82a0f24cdd61511fc94eb121b8a` |
| `notice-feed-subscribe.json` | `6afd987a5465dca3cca1a3dc15e763e97460147bd30917a4b0c0fdc4ab1ae626` |
