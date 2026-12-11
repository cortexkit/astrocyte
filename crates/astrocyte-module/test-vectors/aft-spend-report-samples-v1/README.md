# AFT spend report samples v1

Each file contains the exact `spend.event.ingest` envelope captured from AFT's reporter. The providers are fixture servers; `agent_sample` and `project_sample` are synthetic IDs.

- `openai-embedding-query.request.json`: OpenAI query embedding with reported tokens, agent ID, and project ID.
- `voyage-rerank-query.request.json`: Voyage `rerank-2.5` with reported tokens, agent ID, and project ID.
- `openai-embedding-background-fill.request.json`: OpenAI background embedding with reported tokens and a project ID, but no agent ID.
- `embedding-no-usage.request.json`: The provider replied successfully without usage; both quantity fields are omitted.
- `embedding-outcome-unknown.request.json`: The provider read the request but did not answer before the timeout; both quantity fields are omitted.
- `other-endpoint-embedding.request.json`: An OpenAI-compatible endpoint at a non-catalog hostname, reported as `embeddings.example.net`.

Verify with `sha256sum --check SHA256SUMS` from this directory.

To regenerate, run `AFT_SPEND_SAMPLES_DIR="$PWD/.cortexkit/internal-docs/contract-ref/aft-spend-report-samples-v1" cargo test -p aft-index --lib -- spend_usage_generate_replay_samples --ignored` from the checkout root, then run `sha256sum *.request.json > SHA256SUMS` in the output directory.
