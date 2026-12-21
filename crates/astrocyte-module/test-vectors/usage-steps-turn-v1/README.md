# Usage step turns v1

Synthetic replies from `usage.steps.read` and `usage.cache.steps`. All identities,
times and counts are invented. The first pair shows a runner row before its file
arrives, with no cache history yet. The second shows its file replacement, two
steps sharing a turn, a different turn of the same job, and two keyless steps.
The last feed page reads `after` the second feed reply's `through`: the late
payer link revises one file row, while its cache cursor is unchanged. The other
keyless step comes from a local file and stays keyless.

`run_id` is the recorded turn, not the job or billing group. Model Runner and
Antigravity turns come from runner rows only; cache history covers only file
harnesses. Feed and cache cursors are separate.

Regenerate this unpublished set with `ASTROCYTE_REGENERATE_STEP_TURNS=1 cargo test
--workspace --locked step_turn_served_vectors_match_real_handlers`.

| File | SHA-256 |
| --- | --- |
| `01-runner-feed.json` | `af333b3a84928ada8c46ccd750be29a7fe02dd7835d2d5d4fc1922541995c4d7` |
| `02-runner-cache.json` | `8032e1464ae41d3d19bff7b184556e60d539c426a1233b6c45d6fabb47f69d98` |
| `03-file-feed.json` | `a5fa872a8a1db496d7fd4c19a1861b6ebce80ba252ce5dfff23dea076486177b` |
| `04-file-cache.json` | `8ed69a46a10264037c3b9ad6e804157724e5afc8f7f58f639ad99c070711b63c` |
| `05-late-link-feed.json` | `47162daee691d3e3d2b0ca47af5a899601058c3d09b1118877270e50aaa46177` |
| `06-late-link-cache.json` | `3f316973030aec01badf711169114124a2050371277526447fc089182a59a66b` |
