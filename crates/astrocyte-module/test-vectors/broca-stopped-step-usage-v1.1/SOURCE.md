# BROCA stopped-step usage samples v1.1

These are the BROCA synthetic loopback-provider captures supplied for the stopped-step
usage contract (`cortexkit-role-llm-runner` 0.10.25 §14.3). The payloads, checksum
manifest and accompanying README are pinned without changes. The SHA-256 of
`SHA256SUMS` is `53a1fbd3dac88741180af47ee66c370da076f4adc10416a376f7390ee044a99f`.

Every `model_attempt` fact carries the frozen `oauth:anthropic:acct-1` selection with
`charge_basis: "subscription_included"`, so the tests replay the captured facts
verbatim with no synthetic stamp. BROCA also supplied the real
`interrupt.model_attempt.json`, which shares its `attempt_id` with
`interrupt.step.finished.v1.json` and carries measured input and cache-read counters
with no `estimated` marks. The tests derive no synthetic attempt.
