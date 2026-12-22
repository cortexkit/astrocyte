# Architecture

Astrocyte (`ck-astrocyte`) records local AI usage and prices it in nanodollars
against fusiform. It serves spend and usage diagnostics over subc.
`budget.verdict` enforces spend limits using local and in-memory fleet totals.
`STRUCTURE.md` maps the files; `docs/` holds the contracts.

## Rules the design keeps

- **Append-only.** Runtime writes never delete or rewrite recorded facts. A
  correction appends a new charge generation.
- **Absent is not zero.** An unreported count stays unknown, and an unpriced
  quantity stays unpriced with a reason.
- **Stable identity.** `fact.rs` hashes the producer, lineage and verbatim
  producer reference. Re-reading a store records nothing twice.
- **One pricer.** Producers send usage, never cost, so reports cannot disagree
  with the ledger.
- **One bad record never stops a source.** It is set aside as evidence with its
  location and reason, and reading continues.
- **No peer blocks startup or ends the process.** Work that needs a peer waits.
- **Per-tick cost follows new work.** Readers tail what changed; whole-history
  checks run daily.

## Terms

- **Call (event):** one model request or media job, a row in `usage_event`.
- **Measurement:** one quantity of one role on a call, such as input tokens.
- **Charge:** the price of one measurement. The head is the newest generation;
  repricing appends a head naming its predecessor.
- **Charge basis:** `metered_api` prices at list rates; `subscription_included` is
  covered when a ledger plan is in force; an unknown basis stays unpriced.
- **Source:** a place usage is read from, with its own key, cursor and health.
- **Work class:** who the work was for, verbatim from the producer.

## Crates

- `astrocyte-core`: identity, ingest, pricing, subscriptions, statements,
  reconciliation, reports, runs, cache diagnostics, the multiplier and the SQLite
  schema. It has no subc dependency.
- `astrocyte-module`: the `ck-astrocyte` binary: serving, configuration, the
  refresher loop, peer clients and the mapping from each source into the ledger.
- `astrocyte-readers`: parsers for harness session stores (Claude Code, Codex,
  OpenCode 1 and 2, Pi, Gemini CLI, Goose, Oh My Pi, Kimi CLI) and provider name
  normalisation.

## Durable state

The leased SQLite store uses WAL, FULL synchronization and foreign keys, with a
5000 ms busy timeout. `store.rs` owns `MIGRATIONS`, now at version 106; an older
binary refuses a newer store. Immutable-table triggers reject rewrites even
through `INSERT OR REPLACE`. Internal row IDs are not exposed. The
[data model](docs/data-model.md#tables) describes the tables.

## Where usage comes from

- **Harness stores.** One reader per harness reads its session files or database
  read-only; see [harness readers](docs/harness-readers.md).
- **BROCA.** `drain_once` reads pages of `export_facts` from BROCA's `run-index.db`
  past a cursor, refuses a cursor that moves backwards, and commits facts and
  cursor together. BROCA plans to replace this with an acknowledged billing feed.
- **Declared folders.** THALAMUS lists its private sessions in roots files, read as
  `claude-code-thalamus`, `pi-thalamus` and `opencode-thalamus`. Each entry
  must resolve to its exact expected path. After commit astrocyte acknowledges
  reads (or serves a watermark through `watermark.get`), and only then may
  THALAMUS delete a folder. See the
  [Claude Code](docs/thalamus-claude-code-sessions-contract.md),
  [Pi](docs/thalamus-pi-sessions-contract.md) and
  [OpenCode](docs/thalamus-opencode-sessions-contract.md) contracts.
- **THALAMUS payers.** `thalamus-payer` mirrors the harness's payer store before
  transcripts read. It attributes their calls, records requests absent from
  transcripts and joins the session watermark. See the
  [payer contract](docs/thalamus-payer-records-contract.md).
- **Colliculus.** Media usage arrives through colliculus's feed (`usage.read`),
  each page committed with its cursor before `usage.ack`. A missing colliculus
  module leaves health untouched.
- **Push.** Peers call `spend.event.ingest`, `spend.correction.ingest` and
  `spend.chargeability.settle`; see [retry rules](docs/money-ingest.md).

Every source writes `usage_event`, `measurement` and `chargeability_transition`.
A call recorded again with identical content writes nothing; different content
is quarantined. Set-aside records go to `set_aside_record` in the same
transaction as the good calls and the cursor, and coverage counts them.

## Refresher loop

`start_refresher` runs one OS thread. A full tick runs every 30 seconds:

1. Connect to fusiform after registration and learn its history boundary from
   `catalog.status`. Until then, pricing waits and calls stay queued.
2. Drain every source that `harness_ingest` allows. An excluded source is not read
   and loses its `source_runtime` row, like an absent one.
3. Read insula quota: commit queued quota events, and call `usage.get` when the
   event stream cannot be trusted or the freshness horizon is near.
4. Price queued calls (`run_pricing_walk`), bounded per tick by time and count.
5. Spend up to two seconds on the daily pricing-queue check.

Then the loop rebuilds dirty summary hours for up to 1.5 seconds and runs the
multiplier stage. Between full ticks it applies quota events every 250 ms and,
every two seconds (`FAST_LANE_INTERVAL`), a fast lane: BROCA and the harness
readers except Goose tail only what changed. Fast cycles commit nothing when
idle and never count as a drain. A summary backlog keeps rebuilding between ticks.

The bus reader thread holds a local ckbus credential, opened with the launch secret
already given to the daemon. It reads insula's per-account quota notices from
astrocyte's durable, fetches each body through `events_get`, checks its digest
and acknowledges only after commit. A gap, new epoch, bad digest or missing body
asks for a full `usage.get`, which also runs at least every ten minutes, and on
every tick while events are not flowing. The same reader follows runners' live
`step.finished.v1` events into the step feed, never into the ledger.
On the same thread, a separate attested hub connection publishes local spend
totals under the machine ID in the hub's spend totals bucket. It publishes at
most once a second and refreshes unchanged totals within a minute. A KV watch
feeds other computers' records into memory, with 30-second direct reads as a
backstop. Spend verdicts never contact the hub.

## Pricing

New calls use the paying credential's latest Vault basis if known, then dated
catalog facts for the login's plan or sign-in method, else unknown. With a cold
catalog cache, the producer's basis stands if the Vault has no answer. Later
changes do not re-decide recorded calls.

While the Model Catalog's [trust](docs/data-model.md#catalog-trust) is withdrawn
or cannot be checked, recording goes on, but pricing, rate reads and new multiplier days wait. Only a person's
Vault override decides a basis; other decisions are deferred until trust returns.
A new trust period drops every cached catalog copy.

Pricing uses dated catalog rates and records the fact or refusal. Reasoning
uses the output rate only when the catalog allows it and no variant is selected.
Unknown basis yields no charge rows. `spend.event.reprice` and
`spend.basis.correct` append charge-chain entries. See the [data model](docs/data-model.md#money).

## Hourly summaries

Reports combine clean hourly summaries with base rows for dirty or split hours
in one snapshot. Triggers mark changed hours
dirty; rebuilds publish only unchanged hours. Per-call rows stay authoritative.
A daily audit requeues differing hours.
Details: [data model](docs/data-model.md#hourly-summaries).

`spend.report` values usage from dated rates and ledger plans, not recorded prices.
Runs v2 combines Model Runner events, payer links and job facts into executions.
The [data model](docs/data-model.md#execution-projection-for-runs-v2) covers
paging, status and attribution.

A budget thread keeps metered spend in memory by UTC hour, re-reads only changed
hours and checks them hourly. See
[spend-limit totals](docs/data-model.md#spend-limit-totals).

## Subscription multiplier

The multiplier records clean login-hour API list value per quota point over a
trailing week, per UTC day, provider, plan and pool, using dated vault plans.
It retries missing days for a week and appends recomputations. Rates come from
`rate_era.rs`, a cache of Fusiform's `catalog.history` filled outside transactions.
See [subscription multiplier](docs/subscription-multiplier.md).

## Cache diagnostics and the step feed

Cache diagnostics report session summaries and step verdicts, including
dropped prompts. `usage.cache.sessions` reads the store; only
`usage.cache.steps` can answer from memory (`recent_steps.rs`) when it covers
the window. The live step feed keeps a day of normalised steps in `step_feed`,
merging recorded steps with runner announcements; a recorded row always wins.
Subscribers get notices with the latest feed cursor and fetch rows themselves.
Only local apps and the person's phones and desktops via Callosum may read it.

## Serving and write ordering

The `subc-client-rs` serve helper owns the daemon connection and runs requests
concurrently. `SharedState` holds one writer and two pooled read-only
connections. `ordered_write` (refresher) and `ordered_op_write` (served writes)
serialize each write under one lock, then refresh the in-memory freshness
copy that health reads; network and file I/O happen before the lock.
`with_read_op` gives each served read its own snapshot, so a long report
blocks neither a short read nor ingest.

Direct ledger writes have a daemon confirmation gate, off until release; enabling
it refuses writes wherever the deployed daemon cannot confirm the person.
A flow's route may call only the manifest's `flow_operations`, where run
reads keep their principal checks; all other operations are refused
`flow_scopes_unsupported` before dispatch. Declaring scope-federated/v1
gives relayed routes a peer class; another computer's route (class `computer`
or a `fed-computer:` harness) may call only `spend.share.read`. Only
`thalamus-harness` may call `watermark.get`. A write panic, stopped refresher
or handler panic exits 1 so the supervisor restarts the module.

## Configuration

The daemon owns [Spending Tracker settings](docs/configuration.md). Astrocyte
starts from the stored generation or defaults without waiting for the daemon
to deliver settings. It commits changed views live; a refused view leaves the
current settings intact and degrades health. The multiplier reads no settings.
Offline commands include `--check-config` and `doctor`.

## Served operations

Dispatch and the manifest share `PUBLIC_OPERATION_NAMES` in `ops.rs`.

Reads:
- spend: `spend.report`, `spend.subscription.report`,
  `spend.workclass.report`, `spend.ledger.coverage`, `spend.charge.explain`,
  `spend.reconcile`, `spend.quota.history`;
- multiplier: `spend.multiplier.report`, `spend.multiplier.pace`;
- usage: `usage.cache.sessions`, `usage.cache.steps`, `usage.runs.list`,
  `usage.runs.rows`, `usage.runs.detail`, `usage.runs.subscribe`,
  `usage.steps.read`, `usage.steps.subscribe`;
- `watermark.get`, THALAMUS's read watermark.

Writes: `budget.verdict`, `budget.release`, `budget.withdraw`,
`spend.event.ingest`, `spend.correction.ingest`,
`spend.chargeability.settle`, `spend.statement.import`,
`spend.subscription.set`, `spend.subscription.close`, and three operator
corrections: `spend.event.reprice`, `spend.basis.correct` and
`spend.multiplier.recompute`.

The [module surface](docs/module-surface.md) lists the peer calls.

## Health

Health reads the in-memory projection, not the store. Degraded configuration,
a failed projection refresh or source drain, or no successful drain for a source
within four poll intervals degrades health. Colliculus goes stale after 20
minutes while the bus reader is attached. Quota freshness, multiplier retries
and catalog trust are reported without changing health status.
