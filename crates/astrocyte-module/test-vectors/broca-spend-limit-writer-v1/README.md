# Model Runner budget requests

Each `.request.json` is the exact body received by the stand-in budget owner on its management route, including the method and params envelope. Its `.reply.json` is the exact body the stand-in sent back. The files omit the transport frame header; the bodies are not reformatted and have no added newline. All identities are synthetic. The local daemon supplies the session's agent (`agent_id`) and `project_id`; the runner opens the budget route under its own module principal.

Replay the pairs in numeric order against a fresh budget owner configured with an applicable limit. Without a limit, the first ask allows the step but opens no hold to extend. The stand-in returns the synthetic hold ID shown below.

| Pair | Meaning |
| --- | --- |
| `01-open-hold` | `budget.verdict` opens `example-hold` under `example-budget-run` with an estimate of zero. |
| `02-step-one-extension` | The first step extends `example-hold` under `example-budget-run:step-1` with its priced estimate. |
| `03-step-two-extension` | After the first tool result is durable, the runner requests an extension under `example-budget-run:step-2`. |
| `04-recover-hold` | The run is cut after the extension is answered, before the second model send. The runner reopens the run-id hold with a zero estimate. |
| `05-step-two-retry` | The second-step verdict, byte-identical to `03-step-two-extension`. |
| `06-release` | The run has a durable terminal; the runner sends `budget.release` for `example-hold`. |

To regenerate the request and reply bodies and their manifest:

```sh
nice -n 10 env CARGO_INCREMENTAL=0 \
  BROCA_BUDGET_REQUEST_SAMPLE_DIR="$PWD/.cortexkit/internal-docs/samples/budget-requests-v1" \
  cargo nextest run --locked -p broca-module-serve --bin ck-broca \
  -E 'test(=executor::tests::budget_request_samples::budget_requests_replay_exact_wire_samples_after_a_dispatch_cut)'
```
