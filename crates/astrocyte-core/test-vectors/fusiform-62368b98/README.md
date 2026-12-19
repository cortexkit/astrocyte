# Time-of-day price window vectors

Each JSON file is the exact object value of one case in
`crates/fusiform-module/fixtures/served-payloads.json` in the fusiform
repository at commit `62368b98` (golden file sha256
`ec73d1e922520f4570c2495880a30218aff108b43b209df4b0adbf806c4bfcbc`), served
under fusiform-protocol 0.107.0. The enclosing case name and comma are not part
of the object, whitespace within it is unchanged, and there is no final
newline. `SHA256SUMS` pins each file.

| File | Fusiform case | What astrocyte checks with it |
| --- | --- | --- |
| `deepseek-before-first-schedule.json` | `catalog.get — time windows: DeepSeek before its first schedule` | base rates, no `time_windows`: a call before 2026-08-16 16:00 UTC prices at base, a later call with no definition in force stays `rate_time_banded` |
| `deepseek-saturday-every-day.json` | `catalog.get — time windows: DeepSeek on Saturday 2026-09-05 02:00Z, every-day schedule` | the first schedule alone: Saturday 02:00 UTC is peak |
| `deepseek-saturday-weekday.json` | `catalog.get — time windows: DeepSeek on Saturday 2026-09-12 02:00Z, weekday schedule` | both schedules: Saturday 02:00 UTC is off-peak under the weekday one |
| `deepseek-peak-both-schedules.json` | `catalog.get — time windows: DeepSeek peak rates and both schedules` | peak and off-peak hours in both schedules, the holiday exceptions, the multiplier check and the requeue of refused calls |
| `ollama-cloud-deepseek-rows.json` | `catalog.get — time windows: Ollama Cloud scoped to its DeepSeek rows` | a window that lists models: the DeepSeek row is peak, Kimi stays at base |
| `deepseek-history-peak-input.json` | `catalog.history — time windows: DeepSeek peak input rate from its first schedule` | `catalog.history` decodes with source `time_window` and both definitions |
| `catalog-status.json` | `catalog.status` | `catalog.status` decodes and lists `rate.<role>.window.<name>` |

The tests are in `crates/astrocyte-core/src/pricing/time_window_tests.rs` and
`crates/astrocyte-module/src/refresher/time_window_requeue_tests.rs`.
