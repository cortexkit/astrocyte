# `plan.prices` charge-basis samples

These are complete response objects rendered by the actual route against a fixture store, not manually assembled wire examples.

- `current.json`: unfiltered current read with production charge-basis curation. It shows the full sign-in pair timeline, `subscription_included` on consumer plans such as ChatGPT Plus, and no plan-level field on Ollama Free.
- `before-entries.json`: unfiltered dated read one millisecond before the first production charge-basis entries. Both the plan fields and the pair entries are absent; plan prices remain independent of charge basis.
- `synthetic-at-transition.json`: provider-filtered to OpenAI's plan prices. The synthetic ChatGPT Plus claim is now `subscription_included`. The full charge-basis timeline still includes both dates for the synthetic provider's `oauth` pair. OpenAI + `oauth` is deliberately absent (unknown). The old pair value ends at the new one's start and carries `review_by_ms`.
- `synthetic-before-transition.json`: the same request one millisecond earlier. ChatGPT Plus is `metered_api` in this synthetic era. The pair successor and the older pair entry's `until_ms` are both absent.

From the repository root, regenerate with `CHARGE_BASIS_SAMPLE_DIR="$PWD/.cortexkit/internal-docs/research/charge-basis-samples" cargo test --locked -p fusiform-module --test it golden_payload::write_charge_basis_samples -- --ignored`, then hash the four JSON files as listed in `SHA256SUMS`.

On 22 December 2026 the evidence texts of the measured plan values were
shortened with the Model Catalog's own script. Values, keys, dates and
formatting are as captured; `SHA256SUMS` pins the shortened files.
