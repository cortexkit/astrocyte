# `plan.prices` charge-basis samples

These are complete response objects rendered by the actual route against a fixture store, not manually assembled wire examples.

- `current.json`: unfiltered current read with production curation. It shows the full `charge_basis` and `plan_charge_basis` timelines. The ChatGPT Plus price row carries `subscription_included`, while Ollama Free has no per-row claim.
- `before-entries.json`: unfiltered dated read one millisecond before the first production charge-basis entries. Both timeline arrays are empty, and no price row has a charge basis.
- `synthetic-at-transition.json`: prices are filtered to OpenAI, but `plan_charge_basis` includes Anthropic Pro and both ChatGPT Plus entries. The old ChatGPT Plus value ends exactly when `subscription_included` starts. The synthetic provider's `oauth` pair shows the same transition in `charge_basis`; OpenAI + `oauth` is deliberately unlisted (unknown).
- `synthetic-before-transition.json`: the same request one millisecond earlier. ChatGPT Plus is `metered_api` in this synthetic era. Neither timeline shows the successor or gives the older entry an `until_ms` yet.

From the repository root, regenerate with `CHARGE_BASIS_SAMPLE_DIR="$PWD/.cortexkit/internal-docs/research/charge-basis-samples" cargo test --locked -p fusiform-module --test it golden_payload::write_charge_basis_samples -- --ignored`, then hash the four JSON files as listed in `SHA256SUMS`.

On 22 December 2026 the evidence texts of the measured plan values were
shortened with the Model Catalog's own script. Values, keys, dates and
formatting are as captured; `SHA256SUMS` pins the shortened files.
