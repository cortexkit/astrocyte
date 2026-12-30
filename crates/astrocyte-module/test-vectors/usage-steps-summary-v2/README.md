# Small step bars v2

Requests and replies from the Spending Tracker. All identifiers, times and counts are invented.

The Tracker lists the capability `usage-steps-summary/v2` when it serves all three:
`usage.steps.summary` and `usage.steps.read` (`view: "changes"`) with `version: 2`,
and `usage.cache.steps` with `view: "bars"`.

Regenerate this unpublished set with `ASTROCYTE_REGENERATE_STEP_BARS_V2=1 cargo test
--workspace --locked step_bars_v2_match_full_rows_and_served_vectors`.

| File | What it shows | SHA-256 |
| --- | --- | --- |
| `summary.json` | The startup chart, with a file replacement, two turns, a fast request served at standard, and a bar with no new fields. | `ff5d9507426b78f30f2ef27e2fad3de6ea2b1a1bc4cfc9cafb205b758ce5eb98` |
| `changes.json` | The same bars from the change feed. The runner-only bar has a cause other than `view_changed`, so it does not carry its view version. | `aaa10ca0cb9f38e683250ec41e09161d2d75c38e6d1e74106771c9e5f36ad3fd` |
| `history.json` | The newest two history bars, oldest first. Use the first bar's history cursor to read back. | `2f2838694f1396731cd5865762e4c3699ce42de222cc4f3da106516d9e90da70` |
| `history-older.json` | The preceding two bars, using `before_cursor` from the newer page. | `2200ec8c08607816bb37ddc4e9c7ef3e30ee28d1f59a70b276face14b65ad641` |
| `refusals.json` | Out-of-range versions, unknown views, a nonnumeric version and a version on a full read. | `f56887947435b54c8c83499258018dbe17dcae8a1fac6b3ccc788c419354eddf` |
