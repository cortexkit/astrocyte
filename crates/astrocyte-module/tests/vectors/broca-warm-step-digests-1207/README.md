# Model Runner keep-warm step digests

Three recorded `step.finished.v1` bodies from Model Runner (broca commit
`308c30d66`, 7 Dec 2026), with a synthetic session. `real-step.json` is a
completed step. `warm-before.json` is the keep-warm that repeated it, as sent
before the fix: no `tools_digest`, `system_digest` or `view_version`.
`warm-after.json` is the same warm after the fix, carrying the three facts of
the request it resent, equal to the real step's. `SHA256SUMS` is the
producer's, unmodified.
