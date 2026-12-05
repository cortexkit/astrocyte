# Thalamus Claude Code cache hints

These are six recorded `step.finished.v1` bodies from `thalamus-harness` for
Claude Code. The producer's `SHA256SUMS` is unmodified; its own SHA-256 is
`c6ed303396e051128fdfe2d60966625a697fa18eb0b2ec2c78f4b3190ed4dcc4`.
The runner test decodes the captured bytes and moves only their timestamps
into the retained feed window when replaying them through live admission.

| File | `cache.ttl_ms` | `cache.warming` | SHA-256 |
| --- | ---: | --- | --- |
| `ttl-default.json` | 300000 | omitted | `12575507dc403f5e693c41dcfd36ce067dbeac3e43aaed569d9f2e35fe6367ec` |
| `ttl-long.json` | 3600000 | omitted | `53df71c25fc428aa93246fa4a98cb1e828eef75a35ee4d49be83712c5e9ff358` |
| `ttl-none.json` | omitted | omitted | `7341010d0c9fb8d0434c7502f8442af2df9d8935274218095916cdc6f893055b` |
| `warming-on.json` | 3600000 | `on: true` | `4344097ff43bbe9474e3d9bc6647455cad15f1cf1477146ab9a52d67c388108a` |
| `warming-resumed.json` | 3600000 | `on: true` | `02929081bef377c80e827d29b2aed4e2b2a89e422086d7fbafd2104a2d303ad4` |
| `warming-stopped.json` | 3600000 | `on: false`, `stop_reason: "count-cap"` | `2c56a762abdb394c35dd88350bc0750d67fee3e00de7b6ccc328e4907f86d441` |
