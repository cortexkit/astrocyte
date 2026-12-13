# Prefrontal job fact replies

These are byte-for-byte copies of Prefrontal's frozen `attribution-facts-v2`
samples from its unscoped `attribution.read` handler. The samples
normalize generated fact IDs and times and retain the original cursors and links.
`SHA256SUMS` records the upstream fixture digests.

With `job_facts: true`, the replies cover a Mason worker's follow-up, an Athena
review seat's attempt, the parallel lanes of one Sidekick request, and a retried
worker. Without the flag, the reply omits job subjects but still contains the
member links and advances the cursor across the omitted facts.
