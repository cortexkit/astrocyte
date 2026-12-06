# Thalamus Claude Code cache hints

These are six recorded (re-recorded 6 Dec, every report now carries `warming`) `step.finished.v1` bodies from `thalamus-harness` for
Claude Code. The producer's `SHA256SUMS` is unmodified; its own SHA-256 is
`364a39b337e84624f5a0ce7aaf6941ee887c588850b351c32c78ebde2f53039b`.
The runner test decodes the captured bytes and moves only their timestamps
into the retained feed window when replaying them through live admission.

| File | `cache.ttl_ms` | `cache.warming` | SHA-256 |
| --- | ---: | --- | --- |
| `ttl-default.json` | 300000 | `on: false` | `6fd87bceb251c33fd6d17c586d943e3d46ffc56b959fc31005ce7955c2732d58` |
| `ttl-long.json` | 3600000 | `on: false` | `547fc9487da71c0320d08d9577287e992e521913b83b6d7d9bd65693ea65a112` |
| `ttl-none.json` | omitted | omitted | `7341010d0c9fb8d0434c7502f8442af2df9d8935274218095916cdc6f893055b` |
| `warming-on.json` | 3600000 | `on: true` | `4344097ff43bbe9474e3d9bc6647455cad15f1cf1477146ab9a52d67c388108a` |
| `warming-resumed.json` | 3600000 | `on: true` | `02929081bef377c80e827d29b2aed4e2b2a89e422086d7fbafd2104a2d303ad4` |
| `warming-stopped.json` | 3600000 | `on: false`, `stop_reason: "count-cap"` | `2c56a762abdb394c35dd88350bc0750d67fee3e00de7b6ccc328e4907f86d441` |
