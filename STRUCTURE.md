# Codebase Structure

A Cargo workspace of three crates. `ARCHITECTURE.md` explains how they work
together; this file says where code lives.

## Repository

```text
crates/
  astrocyte-core/     ledger domain logic and the SQLite schema
  astrocyte-module/   the ck-astrocyte binary, peer clients and source mappings
  astrocyte-readers/  harness session-store parsers
docs/                 public contracts, data model and operator guides
scripts/              local and CI gates, train push tooling
.github/workflows/    CI (ci.yml): checks, lints and tests on Linux and Windows
```

Internal records live in the ignored `.cortexkit/` folder, which tracks only
`WORKER.md`, the worker guide.

## `crates/astrocyte-core/src`

- `store.rs`: `MIGRATIONS`, connection setup and `migrate_store`.
- `fact.rs`: call and measurement identity.
- `ingest.rs`: recording calls in one transaction, redelivery and quarantine,
  chargeability settlement, adjustments and charge-basis correction.
- `pricing.rs`: pricing one measurement, and resolve-then-commit repricing.
- `catalog_client.rs`: the fusiform catalog boundary; `catalog_trust.rs`: its trust.
- `media.rs`: maps colliculus usage records into calls without rounding.
- `attempt_usage.rs`: decodes shared attempt usage without inventing counts.
- `subscription.rs`: effective-dated ledger plans and coverage.
- `vault_plan.rs` keeps immutable tier history and reconciles
  vault-owned ledger plans.
- `valuation.rs`: one call's API list value; `rate_era.rs`: dated rates;
  `sign_in_names.rs`: vendors of sign-ins.
- `multiplier.rs`: multiplier observations and reports. `multiplier/pools.rs`
  plans quota coverage; `multiplier/clean.rs` finds clean
  account-hours; `multiplier/calibration.rs` holds the stability checks.
- `statement.rs`, `statement_import.rs`, `reconcile.rs`: vendor statements, CSV
  import and statement-to-ledger reconciliation.
- `report.rs`: the read model behind the spend reports, coverage and explain.
  `report/hourly.rs` maintains the hourly summaries and finished-day spans;
  `report/hourly/valuation/` holds list value, fees and deduced cost.
- `execution.rs` owns the Runs projection and reads; `runs.rs` holds their shared types
  and detail items.
- `quota_history.rs`: UTC quota charts and finished-hour folds.
- `cache_diagnostics.rs`: harness steps per session and their cache verdicts.
- `step_feed.rs`: the live step feed table, retention and paged read.
- `capacity.rs`: insula quota windows, readings and freshness.
- `verdict.rs`: `budget.verdict`.
- `budget_hours.rs`: hourly spend. `budget_fleet.rs`: saved peer totals and
  ledger computer history.
- `money.rs`: signed nanodollar arithmetic with one rounding site.
- `canon.rs`: canonical JSON and SHA-256 hashing for identity.
- `test_support.rs`: shared test fixtures.

## `crates/astrocyte-module/src`

A library shared by two binaries: `main.rs` (`ck-astrocyte`) and the tool
`bin/spend_drive.rs` (calls one operation over a connection file).

- `main.rs`: startup, `--version`, `--check-config`, `--manifest`, `doctor`,
  serving and route-level refusals.
- `doctor.rs`: read-only store checks.
- `ops.rs`: `PUBLIC_OPERATION_NAMES` and `dispatch`.
- `ops/decode.rs`: typed request decoding.
- `state.rs`: shared state, write ordering and health. `set_aside_watch.rs` counts
  unread records. `state/budget/fleet/persist.rs` loads and saves peer totals.
- `config.rs`: closed config decoding and `INGEST_SOURCES`.
- `refresher.rs` runs full ticks and quick reads between them. File sources
  share `refresher/harness_drain.rs`.
- Harness sources, one per source key: `claude_code_source.rs`, `codex_source.rs`,
  `opencode_source.rs`, `opencode_v2_source.rs`, `pi_source.rs`,
  `gemini_source.rs`, `goose_source.rs`, `omp_source.rs`, `kimi_source.rs`.
  All OpenCode stores share `refresher/opencode_follow.rs`.
  `jsonl_schedule.rs` schedules quiet-file tail checks.
  `refresher/file_history.rs` saves metadata to skip unchanged files.
- Declared folders: `declared_roots.rs` (roots, containment and atomic acks),
  `claude_thalamus_source.rs`, `pi_thalamus_source.rs` and
  `opencode_thalamus_source.rs`. `harness_paths.rs` resolves every harness path.
- `broca_source.rs`, `wire_map.rs`: BROCA's `run-index.db` reader and fact mapping.
- `colliculus_source.rs`: the colliculus media usage feed.
- `thalamus_payer_source.rs` mirrors payer facts and records row-less calls;
  `thalamus_payer_join.rs` holds the transcript payer wait queues.
- `fusiform_client.rs`, `qta_client.rs`, `peer_exchange.rs`: the fusiform and
  insula clients and their shared framing. `capacity_map.rs` maps quota answers.
- `quota_events.rs`, `quota_bus_client.rs`: insula's quota events over the
  bus, with polling failover. `runner_steps.rs`
  admits live runner step events into the step feed.
- `vault_source.rs` reads vault metadata and watch notices outside recording
  transactions, then applies plan changes on full ticks.
- `recent_steps.rs`: recent steps in memory. `speed.rs`: output speed.
- `step_feed.rs` serves the step feed. `run_events.rs`, `run_status.rs` and
  `runs_feed.rs`: Runs v2 intake, status and watches.
- `test_support.rs`: fixtures. `build.rs` stamps the source revision and lockfile
  digest into the binary.

## `crates/astrocyte-readers/src`

- `sessions/`: one parser per harness: `claudecode.rs`, `codex.rs` (with
  `codex_archive.rs` for compressed rollouts), `opencode.rs`, `opencode_v2.rs`,
  `opencode_rows.rs`, `opencode_schema.rs`, `pi.rs`, `gemini.rs`, `goose.rs`, `omp.rs`, `kimi.rs`,
  `kimi_code.rs`.
- Shared reader parts: `sessions/jsonl_resume.rs` (resumable JSONL reads),
  `sessions/sqlite_read.rs` (read-only snapshot opens), `sessions/roles.rs`
  (token roles), `sessions/lenient.rs` (diagnostic-only fields),
  `sessions/utils.rs` and `sessions/mod.rs`.
- `provider_identity.rs`, `file_identity.rs`, `sqlite_uri.rs`, `read_io.rs`:
  provider names, opened-file identity, read-only SQLite URIs and read counters.

Most parsers are adapted from tokscale; see `THIRD-PARTY-NOTICES.md`.

## Tests and vectors

Unit tests sit beside the code, integration tests in `tests/`. Tests
regenerate served vectors in `crates/astrocyte-module/test-vectors/`.

## Scripts

- `scripts/gate.sh` runs CI's local checks and, outside fast mode, its remote suites.
- `scripts/check_doc_references.py`: checks every path, identifier, table and
  operation named in the two overview docs, and their size ceiling.
- `scripts/fmt-check.sh`, `scripts/check-path-deps.py`, `scripts/check-file-sizes.py`,
  `scripts/check-cortexkit-layout.sh`, `scripts/check_train_preconditions.py`:
  formatting, no outside path dependencies, files under 5,000 lines, no
  internal `.cortexkit/` file tracked, CI fit for trains.
- `scripts/train-push.sh`, `scripts/watch-ci.sh`, `scripts/lib/`: landing on
  master through CI.
- `scripts/release.sh`, `scripts/release-ci-gate.sh`, `scripts/release/`:
  release driver, exact-commit CI gate, packaging and verification.
- `.github/workflows/release.yml`: builds the packages; a tag publishes the tested ones.

## Docs

- Contracts: `docs/module-surface.md` (every operation), `docs/money-ingest.md`,
  `docs/thalamus-claude-code-sessions-contract.md`,
  `docs/thalamus-opencode-sessions-contract.md`.
- How it works: `docs/data-model.md`, `docs/harness-readers.md`,
  `docs/subscription-multiplier.md`.
- Operators: `docs/configuration.md`, `docs/operations.md` and the example
  `docs/prod-config/astrocyte-v2.jsonc`.

## Where new code goes

- **Schema:** append to `MIGRATIONS` in `store.rs`, put SQL in `store/migrations/`
  and set `stores` from `STORE_CHAIN.needed()`. Never edit an applied step.
- **A served operation:** its logic in `astrocyte-core`, its name in
  `PUBLIC_OPERATION_NAMES` and `dispatch`, and its contract in
  `docs/module-surface.md`.
- **A harness:** the parser in `astrocyte-readers`, the source in
  `astrocyte-module` on `harness_drain`, and its key in `config::INGEST_SOURCES`.
- **A peer client:** in `astrocyte-module`, with every module it calls declared in
  the manifest.
