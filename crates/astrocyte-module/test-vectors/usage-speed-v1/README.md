# Output speed v1

Synthetic samples from Astrocyte's `usage.speed.read` handler, after its real intake
of runner step events. All names, times and counts are invented. Each reply has
the windows of the last minute, five minutes and hour.

- `reply-busy-hour.json`: several models, one of them also at the `ultrafast`
level, and a step that reported no output (`steps_without_output`). The steps
of `sample-tools` and `sample-tools-timed` ran in OpenCode, whose steps include
their tools' time. The events of `sample-tools` lack `sent_to_last_content_ms`,
so its `answer_tokens_per_second` is absent and `answers_measured` is 0. The
events of `sample-tools-timed` have it. Those of `sample-code` lack it too, but
ran in Pi, so the steps' durations are used.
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
| `reply-busy-hour.json` | `f87de83d71d6ddab4aacaae0b472b40b91825d27f96a707bc92620bf714b8cb7` |
| `reply-quiet-minute.json` | `24872a3184ecd6a5d9ef66a01fee60ca744591c109719d50922143189f8da162` |
| `reply-just-started.json` | `7eb3b6a0d694808b4790a6be6f08067479f8f44d585e0293e9ff8e520de072f0` |
| `reply-not-live.json` | `442f51b21ac10ad4f8c140a4d03ff996efa649f27b3250d9132fd28d484d7cce` |
