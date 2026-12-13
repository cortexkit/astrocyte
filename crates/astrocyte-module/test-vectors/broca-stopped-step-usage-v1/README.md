# Stopped-step usage samples

These are synthetic loopback-provider runs captured from the integration tests. Compare the
counter values and `estimated` arrays across each set. Attempt numbers in `step.finished.v1`
are one-based; attempt numbers in `model_attempt` are zero-based. The `attempt_id` is the
same in both.

- `cancel-text` and `cancel-arguments`: run cancellation after partial text or arguments.
  The terminal logical step has a stopped `StepEnd`. `step.finished.v1` has no assistant
  message ID, and `run.result` reports zero completed steps and one stopped step.
- `interrupt`: a graceful restart cut after Anthropic `message_start`. Input and cache read
  are reported, not estimated. No output arrived. The physical attempt is recorded but the
  logical step stays open for its resend, so there is no stopped `StepEnd` for this cut.
- `hard-crash`: a crash cut and its completed resend. The cut export fact carries only
  estimated input and has no `sent_at_ms`; there is no `step.finished.v1` for the cut.
  The run result includes the cut's input and the resend's measured usage. Only the resend
  closes the logical step.
- `completed-bytes.*.canonical.json`: the same completed step on the reader and writer.
  The snapshots compare the exact `Attempt` and `StepEnd` record bodies (hex), compact
  event body and compact model-attempt fact after substituting only per-run identities,
  clocks and the runner-salted tool/system digests. The files are byte-identical.

Verify the payload files in this directory with `shasum -a 256 -c SHA256SUMS`.
