# Output speed v1

Synthetic samples from Astrocyte's `usage.speed.read` handler, after its real intake
of runner step events. All names, times and counts are invented. Each reply has
the windows of the last minute, five minutes and hour.

- `reply-busy-hour.json`: several models, one of them also at the `ultrafast`
level, and a step that reported no output (`steps_without_output`). The runner
of `sample-cloud` reports no writing time, so that row's
`answer_tokens_per_second` is measured over whole steps.
- `reply-quiet-minute.json`: nothing in the last minute of a busy hour. Its
figures are zero because nothing was produced, and `live` is true.
- `reply-just-started.json`: 25 seconds after a start, before the readers have
caught up. `covered_ms` is smaller than every window.
- `reply-not-live.json`: the Tracker is not receiving runners' events. Nothing
is covered, so there is no `tokens_per_second`; apps show nothing.

Regenerate the files with `ASTROCYTE_REGENERATE_USAGE_SPEED=1 cargo test
--workspace --locked usage_speed_samples_match_the_real_handler`, but only before
the set is tagged and shared. Readers pin these bytes, so once the set is shared
a change goes in a new versioned folder instead. The ordinary test compares the
samples, SHA256SUMS and this README byte for byte.

| File | SHA-256 |
| --- | --- |
| `reply-busy-hour.json` | `e09dcdd31869ca3c75178e47dbda12694dc943db53e57ccbfe87edcc9095e20d` |
| `reply-quiet-minute.json` | `967ba8ab48a12f08155cc02d57675496b87ac62f5198b460f1908fbfa8988d06` |
| `reply-just-started.json` | `6bdecda1a445f504079177b9ca31bed803cf872e674b270796df29ac5cbf6b64` |
| `reply-not-live.json` | `442f51b21ac10ad4f8c140a4d03ff996efa649f27b3250d9132fd28d484d7cce` |
