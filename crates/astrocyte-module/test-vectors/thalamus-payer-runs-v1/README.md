# Thalamus payer runs v1

`payer-turns.json` is the frozen `thalamus-payer-runs-v1` sample (SHA-256
`3826437858075f0f34513ac652dae813890a9d165f40afa46f8245c1e2bc6019`). It captures
one Pi head attempt and two OpenCode worker attempts. The worker's native payer
session differs from the runner's session. Both worker attempts share one turn.

The payer reader tests replay the captured SQLite rows. The event bodies supply
the expected turn IDs; the tests do not ingest them as runner events.
