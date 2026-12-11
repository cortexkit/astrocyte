# Route budget requests (`budget/v1`)

These are the exact `budget/v1` owner bodies routing sends, captured through
the real admission and continuation handlers with a fake `budget/v1` owner.
Each `*.request.json` is the frame body routing sent (`{method, params}`);
each `*.reply.json` is the stand-in owner's inner reply (the `result` payload
the owner returns; on the wire it travels as `{"result": ...}`).

Replay the pairs in filename order. All ids are synthetic. The stamped
`agent_id` (`fixture-head-agent`) and `project_id` (`fixture-project`) come
from the head scope the route was bound under, not from the request body.
`credential_id` names the paid login the allocator chose
(`credential-1` for the single-login admissions `01`--`04`; the continuations
`05`--`06` propose the spare `credential-2`). `est_cost_nanos` is `195072000`
in every verdict, from the budget estimate rules for
`example-subscription/model-c` with `initial_input_bytes` 4096 (1024
input tokens at the fallback catalog rate plus the output reserve).

- `01-admission-allow`: admission `sample-admission-allow` is allowed; the
  owner mints `sample-hold-allow`.
- `02-admission-refuse`: admission `sample-admission-refuse` is refused; the
  limit is scope `overall`, period `day`.
- `03-admission-pending`: admission `sample-admission-pending` opens card
  `sample-card-pending`.
- `04-admission-pending-recheck`: the same admission id re-asks the card's
  exact question (byte-identical to `03`); the owner now allows with
  `sample-hold-pending`.
- `05-continuation-extend`: run `sample-run-extend` already holds
  `sample-hold-extend`, so the paid continuation sends that `hold_id` with
  `request_id` `sample-run-extend:continue-1` (the owner must echo this
  minted hold, not the original admission id). The stand-in refuses, so the
  run stays paused.
- `06-continuation-fresh`: run `sample-run-fresh` has no known hold, so the
  paid continuation reuses the run's original admission id with no `hold_id`
  and opens card `sample-card-fresh`.
- `07-release-moved-login`: the commit pass moved to a different paid login,
  so routing releases the first hold `sample-hold-moved` and does not admit.
  The owner replies `{"released":true}`.

From this directory, verify the bodies with `sha256sum --check SHA256SUMS`.
