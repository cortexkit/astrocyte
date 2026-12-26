# Route whole-run estimate (`budget-run-estimate/v1`)

`whole-run.request.json` is the exact body Striatum's `route.account_for`
handler sent to a synthetic owner that declared `budget-run-estimate/v1`.
Its linked selection had an estimated task cost of $0.003. Routing asks for
that amount as a whole-run estimate when placing the hold; the request does
not name an existing hold. All ids are synthetic. The test daemon supplies the
agent and project when binding the route, not in the caller's request body.
The repeat after `pending` sends identical bytes.

Source: `whole_run_estimate_wire_matches_vector_and_pending_repeat` in
`crates/striatum-module/src/routing_v1/conformance_tests/budget_tests/budget_request_vectors_tests.rs`.
The test captures the outgoing frame from the real handler, not a reconstruction
from an expected JSON object. Set `UPDATE_ROUTE_BUDGET_RUN_ESTIMATE_VECTORS=1`
when running the test to regenerate the recorded bytes and `SHA256SUMS`.
