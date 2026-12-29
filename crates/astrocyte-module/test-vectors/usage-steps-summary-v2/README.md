# Small step bars v2

Requests and replies from the Spending Tracker. All identifiers, times and counts are invented.

Regenerate this unpublished set with `ASTROCYTE_REGENERATE_STEP_BARS_V2=1 cargo test
--workspace --locked step_bars_v2_match_full_rows_and_served_vectors`.

| File | What it shows | SHA-256 |
| --- | --- | --- |
| `summary.json` | The startup chart, with a file replacement, two turns, a fast request served at standard, and a bar with no new fields. | `0cd45981cdf637f186e343c81b9661fb1736d832360debec94a9b9c0eeb2d07b` |
| `changes.json` | The same bars from the change feed. The runner-only bar has a cause other than `view_changed`, so it does not carry its view version. | `3ac6bd0416d813b9bedf38bc7e4845ba0684f0892ccac590fd5af89820ae4dde` |
| `history.json` | The newest two history bars, oldest first. Use the first bar's history cursor to read back. | `2f2838694f1396731cd5865762e4c3699ce42de222cc4f3da106516d9e90da70` |
| `history-older.json` | The preceding two bars, using `before_cursor` from the newer page. | `2200ec8c08607816bb37ddc4e9c7ef3e30ee28d1f59a70b276face14b65ad641` |
| `refusals.json` | Out-of-range versions, unknown views, a nonnumeric version and a version on a full read. | `f56887947435b54c8c83499258018dbe17dcae8a1fac6b3ccc788c419354eddf` |
