# Stopped-step usage samples v1.1

These are synthetic loopback-provider runs captured from the integration tests. Every
`model_attempt` fact uses the frozen `oauth:anthropic:acct-1` selection and has
`charge_basis: "subscription_included"`. Compare the counters and `estimated` arrays
across each set. Attempt numbers in `step.finished.v1` are one-based; attempt numbers in
`model_attempt` are zero-based. The `attempt_id` is the same in both.

- `cancel-text` and `cancel-arguments`: run cancellation after partial text or arguments.
  The terminal logical step has a stopped `StepEnd`. `step.finished.v1` has no assistant
  message ID, and `run.result` reports zero completed steps and one stopped step.
- `interrupt`: a graceful restart cut after Anthropic `message_start`. Input and cache read
  are provider-reported; no output arrived. The live event is sent at the cut, and the sample
  reads the cut's `model_attempt` after its resend closes the run. There is no stopped
  `StepEnd` because the logical step stayed open for its resend.
- `hard-crash`: a crash cut and its completed resend. The cut export fact carries only
  estimated input and has no `sent_at_ms`; there is no `step.finished.v1` for the cut.
  The run result includes the cut's input and the resend's measured usage. Only the resend
  closes the logical step.
- `completed-bytes.*.canonical.json`: the same completed step on the reader and writer.
  The snapshots compare the exact `Attempt` and `StepEnd` record bodies (hex), compact event
  body and compact model-attempt fact after substituting only per-run identities, clocks and
  the runner-salted tool/system digests. Both snapshots keep the same frozen selection.

Verify the payload files in this directory with `shasum -a 256 -c SHA256SUMS`.

## Routing boundary

System One's `route.report` can carry `usage.input_tokens`, `usage.output_tokens`,
`usage.cost_usd` calculated from the reported counters, and the optional `usage.run_id`.
It does not read session spend or its estimates. `route.account_observe` (including
`attempt` and `run_finished`) carries no token-use counters; it can echo provider
rate-limit headers verbatim. The durable `route_fact.v1` fallback carries the same
observation params. The model-attempt facts sampled here are for spend export, not routing.
