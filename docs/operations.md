# Operations

This guide covers the operator acts that change the ledger: declaring and
closing subscriptions, repricing an event, correcting its charge basis, and
recomputing a multiplier day. Each section says what the act writes, how to
verify it, and how to reverse it. Several of these acts are one-way; each
section says so. The operations and their refusal codes are specified in the
[module surface](module-surface.md); the tables are in the
[data model](data-model.md).

## 1. The management client

`spend_drive` calls one served operation and prints the reply. Build it from
this repository:

```sh
cargo build --locked -p astrocyte-module --bin spend_drive
```

Run it with the subc connection file the operator's clients use, the
operation name and its params as one JSON object:

```sh
target/debug/spend_drive <connection-file> <operation> '<json params>'
```

| Exit | Meaning | Output |
|---|---|---|
| 0 | The operation succeeded. | The reply as one JSON line on stdout. |
| 1 | The module refused, the transport failed, or the call timed out. Ledger write calls have a 300-second deadline; other calls have 15 seconds. | `<code>: <message>` on stderr; a transport failure has code `transport`. |
| 2 | Wrong argument count, or the params are not valid JSON. | A usage line on stderr. |

Every write asks the person at the computer to verify it's them, one question per
write, and is refused after five minutes without an answer.

`spend_drive` never retries. A timeout means the outcome of a write is
unknown: check with the verification step below before sending it again.
Tests: `refusal_exits_nonzero_with_code_and_message_on_stderr`,
`stale_correlation_reply_is_ignored_before_real_refusal`.

The verification steps also read the ledger directly. Open it read-only,
never for writing:

```sh
sqlite3 'file:<data home>/cortexkit/astrocyte/store.db?mode=ro'
```

A charge's current head is the row no other row supersedes. This query lists
an event's heads:

```sql
SELECT role, unit, outcome, charge_basis, charge_nanos, unpriced_reason, origin
FROM priced_charge pc
WHERE pc.event_key = (SELECT event_key FROM usage_event WHERE event_id = '<event_id>')
  AND NOT EXISTS (SELECT 1 FROM priced_charge child WHERE child.supersedes = pc.charge_key);
```

The `spend.charge.explain` request takes `event_id`. Within that event,
`(role, unit, pricing_generation)` identifies a charge. Replies no longer contain
`charge_id`; `supersedes` is the predecessor's pricing generation, or null for an
original. Local integer keys are never returned and must not be used as durable
external identities.

### Offline schema-23 rebuild

Stop all readers and writers, retain a rollback backup and reserve space for old
and new tables, the journal and a later VACUUM output (allow at least 50 GiB for a
10 GiB ledger). The new binary applies each pending migration in its own
transaction: first through 22 with FK enforcement on, then the schema-23 rebuild.
The migration checks that every child event reference and predecessor belongs to
the right event/measurement.
Orphaned event references, missing/cross-measurement predecessors, rebuilt FK
violations or row-count mismatches abort the rebuild with the failed check's name,
leaving schema 22 intact.
Foreign keys are suspended only on the startup writer during migration 23;
rebuilt-table FK checks run before commit, and enforcement is restored on success,
error or unwinding. Run SQLite integrity and whole-store FK checks offline before
and after the maintenance window. The rebuild retains event digests and all ledger
history but removes charge digests.
After the migration commits, stop the binary and run `VACUUM` on the offline store;
VACUUM is not part of the migration. Check row counts, current heads, head money,
`PRAGMA foreign_key_check` and `PRAGMA integrity_check` before restarting service.
Take a new full backup baseline: rebuilds and VACUUM relocate pages. Keep the old
file and matching binary for rollback; old binaries cannot read schema 23.

### Schema 116 budget placement and restart evidence

The regular startup migration adds columns and indexes without rewriting
existing facts. Holds saved before the upgrade retain their identity with
incarnation zero, and older event links do not prove an incarnation. Existing
learned run ends remain available to their current readers but are not marked
as checked for warm segments. The new clean-close row starts without proof;
upgrading the store does not mark its previous shutdown as clean.

### SQLite log and temporary files

The writer automatically checkpoints after the write-ahead log reaches 16,000
pages (about 63 MiB at 4 KiB per page). This combines more writes to the same
pages without changing the flush on every commit. A commit that triggers a
checkpoint can take longer, and crash recovery can have more log to replay.
The 64 MiB size limit still applies when SQLite restarts a checkpointed log.
It is not a cap on active log contents: a large transaction or a reader holding
an old snapshot can still make the log grow past it. Stop the daemon and close
other connections before using offline tools on the ledger.

The store's writer keeps SQLite statement journals in memory, so ledger writes go
only to the store directory. Two kinds of SQLite work still use SQLite's
temporary directory: the report reader, when a large sort or grouping spills,
and the OpenCode reader, which queries OpenCode's own database. On Linux and
macOS, SQLite picks that directory from `SQLITE_TMPDIR`, then `TMPDIR`, then
`/var/tmp`; on Windows, from the system temporary path. It does not follow the
store's location. On Linux and macOS, set `SQLITE_TMPDIR` in the module's
environment to keep that work on another drive.

### Statement import files

Create `<data home>/cortexkit/astrocyte/statements` before importing a vendor
statement; astrocyte does not create it. Put the CSV in that folder and pass its
name as `path`, for example `"path":"january.csv"` in
`spend.statement.import`. An absolute path is accepted only when it resolves to
a file inside the same folder. Astrocyte resolves the folder, every symlink in
the requested path, and the final file before opening it. A path that resolves
outside is refused with `statement_outside_import_folder`; a missing folder or
file is `statement_source`.

## 2. Subscriptions

A subscription plan makes events with charge basis `subscription_included`
for its `(provider, account_ref)` price as `covered` at zero while the plan is
in force. Without a plan in force they stay unpriced with
`no_subscription_in_force`.

### Declare a plan

```sh
spend_drive <connection-file> spend.subscription.set '{"account_ref":"<account>","provider":"anthropic","plan_name":"max","recurring_cost_minor":20000,"currency":"USD","amount_exponent":2,"period":"month","effective_from":<unix ms>}'
```

This inserts an `account_subscription` row and bounds any open plan for the
same key at `effective_from`. If `effective_from` is in the past, the reply
has `backdated: true` and a `coverage_notice`. The refresher then reprices,
a bounded number per tick, every unpriced head with reason
`no_subscription_in_force` whose event falls inside the plan's range.

Verify:

- `spend.subscription.report` with `{}` lists the plan.
- `spend.charge.explain` with `{"event_id": "<event_id>"}` for a covered
  event shows `covered` heads at zero, origin `pricing_pass`.
- `spend.ledger.coverage` with `{}`: `unpriced_events_by_reason` for
  `no_subscription_in_force` falls as the backfill drains.

Tests: `declaring_a_plan_reprices_the_event_it_covers_to_covered_at_zero`,
`coverage_backfill_runs_after_a_plan_write_and_not_on_a_quiet_tick`.

### Close a plan

```sh
spend_drive <connection-file> spend.subscription.close '{"account_ref":"<account>","provider":"anthropic","effective_to":<unix ms>}'
```

This sets the open plan's `effective_to`. Events after that instant stop
resolving to covered. Verify with `spend.subscription.report`. Test:
`closing_a_plan_bounds_it_and_later_events_stop_resolving_to_covered`.

### Reversing: coverage is one-way

Plans cannot be deleted or reopened, and a closed plan's end cannot move. A
covered head is a priced head, and neither the backfill nor
`spend.event.reprice` re-resolves priced heads. So:

- Closing or superseding a plan does not uncover any event it already
  covered, including events after `effective_to` that were priced while the
  plan was open. Test:
  `an_event_covered_before_the_close_stays_covered_afterwards`.
- A plan declared by mistake can be bounded with `spend.subscription.close`
  (at any instant after its `effective_from`), and a corrected plan declared
  from that instant onward. Events the mistaken plan covered stay covered.
- To uncover a specific event, correct its charge basis (section 4), which
  prices every measurement again under the new basis.

## 3. Reprice an event

```sh
spend_drive <connection-file> spend.event.reprice '{"event_id":"<event_id>"}'
```

This re-resolves every measurement whose head is unpriced or missing,
against the catalog or the subscription in force, and appends new heads with
origin `operator_reprice`. Priced and covered heads are kept; the reply
counts `measurements_repriced` and `measurements_preserved`. Use it after the
cause of an unpriced reason is fixed: a catalog that was not configured, a
model the catalog has since added. The refresher reprices queued events by
itself; this act is for one event now.

A reprice uses only the catalog's price for the event's own time. If the catalog
still has no row at that time, the reprice records `no_catalog_coverage` again.
The refresher can also retry when the catalog
[adds a price for that time](data-model.md#prices-the-catalog-adds-later). Test:
`an_operators_reprice_leaves_calls_before_the_dated_price_unpriced`.

Verify with `spend.charge.explain` or the head query in section 1: each
measurement's charge marked `current: true` has the new outcome and origin
`operator_reprice`. `already_priced` means
every head is already priced or covered and nothing was written. Test:
`op_event_reprice_routes_subscription_included_through_coverage`.

Reversing: one-way. A priced head is never returned to unpriced, and the
superseded rows stay in the chain. To change the money on a priced event,
append an adjustment with `spend.correction.ingest` (see
[money ingest](money-ingest.md)) or correct its basis.

## 4. Correct an event's charge basis

A matching Thalamus payer row can supply a harness call's charge basis when
the call is recorded. A harness event without a known basis is recorded as
`unknown` and stays unpriced until its basis is known. When the operator knows
how such a call was paid:

```sh
spend_drive <connection-file> spend.basis.correct '{"event_id":"<event_id>","corrected_basis":"metered_api","reason":"<why>"}'
```

`corrected_basis` is `metered_api`, `subscription_included` or `unknown`.
This advances the event's `pricing_generation`, changes its `charge_basis`,
and appends a new head for every billed measurement with origin `basis_correction`,
replacing priced and covered heads too. `basis_unchanged` means the event
already has that basis.

Verify with `spend.charge.explain`: `event.charge_basis` is the new basis and
every head has origin `basis_correction`. Tests:
`basis_correction_supersedes_every_head_preserving_every_prior_column`,
`basis_correction_op_reaches_all_three_arms`.

Reversing: correct the basis back with another `spend.basis.correct`. That
is a new correction, priced against the catalog and plans as they are now;
the earlier heads stay in the chain as history. The event's currency, once
set, never changes, so a correction whose new price is in another currency is
refused `catalog_currency_mismatch` without a write.

## 5. Recompute a multiplier day

The daily multiplier stage records a set of observations for each quota
provider and UTC day. The set can be empty. To recompute a day using stored
readings and dated catalog facts, for example after a correction to the
catalog's pool coverage or plan price:

```sh
spend_drive <connection-file> spend.multiplier.recompute '{"observation_day":"2026-10-01","quota_provider":"claude"}'
```

Omit `quota_provider` to recompute all providers with readings in the interval
or a provider-day marker on or before the requested day, in one transaction.
Each new observation replaces the current head for its plan and pool on that
day, or starts a chain if no head exists. Heads for pools that drop out are
retired. Recompute accepts only completed intervals. It needs dated Fusiform
plan prices when there are candidate pools, but it can commit an empty set
without Fusiform when there are none. A day with readings and no vault plan
history yet is refused with `vault_plans_pending` instead.

Verify with `spend.multiplier.report` over a range that includes the day:
`series` shows the current pool observations, not the retired ones. For each
change, the recompute reply's `observation_id` and `supersedes` identify the
appended row and any replaced row. Test:
`a_recompute_supersedes_the_day_and_the_report_serves_it`.

Reversing: one-way. A superseded row can never become the head again. A later
recompute appends new rows rather than restoring old heads. The daily stage
can also replace observations automatically after a source backlog clears.

## 6. Check ledger coverage

```sh
spend_drive <connection-file> spend.ledger.coverage '{}'
```

This read writes nothing. It reports how many events are unpriced or
undated, unpriced counts by reason for events and for measurements, records
set aside per source, ingest freshness, rate staleness and capacity state.
Use it before and after each act above to confirm the change moved the count
you expected. There is nothing to reverse.

After the first read, a restart checks chat-file metadata and reads only files
without a matching mark. Goose resumes from its saved position if the anchor
rows still match. A deleted cache or an interrupted write may cause another
read, but does not change calls already recorded in the ledger.

## 7. Read health

`ck health astrocyte` shows one sentence about the most important problem, if there
is one. `ck health astrocyte --verbose` shows them all as `degradedReason`.

For the first ten minutes after a start, only problems that keep the module from
doing its work make the status `degraded`: unreadable records, refused settings, or
spending limits that can't be brought up to date. Histories that aren't read again
yet, an app whose records can't be read, and modules that aren't up yet are named
while the status stays `ok`. `ck upgrade` waits three minutes for a healthy module
and then takes an update back, and reading long histories again can take longer.
Test: `a_start_does_not_degrade_health_until_its_time_is_up`.

If the computer's clock ran ahead and was set back, times from before lie in the
future. A regular read or the next try to reach a module is then due at once, and a
source or quota reading with such a time counts as late until its next successful
read. Tests: `a_time_in_the_future_is_due`,
`a_clock_set_back_does_not_put_off_the_regular_read`,
`a_clock_set_back_does_not_put_off_the_next_try_of_an_absent_program`,
`vault_plans_are_compared_again_after_the_clock_was_set_back`,
`a_success_dated_after_now_is_late_like_an_old_one`.

## 8. Going back to an earlier version

Since 0.1.1 a store records which schema step a build must know; every step
through 125 is required. Startup and `ck doctor` use that record to check newer
stores. So 0.1.2 refuses a store of 0.1.3, 0.1.1 one of 0.1.2, and 0.1.0, which does not read the
record, refuses any store newer than 109. `ck upgrade --undo` and automatic
rollback still restore the copy made before the update. The Tracker reads each source again from its saved
position. It cannot recover:

- calls of chats whose files were deleted in between. Third-Party Harnesses deletes
  the files of a finished job after about an hour, once the Spending Tracker has read
  them, and the records of who paid as well;
- media, web searches and embeddings, because their sender serves an acknowledged
  record once;
- quota readings, which leaves a gap in what a subscription is worth.

Spending limits don't count what is missing, here and on the person's other
computers. So more can be spent this day and month than the limit says.

The copy also restores the reservations and approval cards that the Tracker
knew about before the update. It can check those cards again. A card first
filed after the update can still be in Approvals even though the Tracker no
longer knows about it. If the same request comes in again, the Tracker may
ask again. Check whether the job already ran before approving a repeat. An
approval for a whole run that was given after the update is forgotten.

## When startup reports a damaged ledger

The Spending Tracker still answers health checks, but it does not record spending
or check limits. `ck doctor` names the folder and, from CortexKit 0.25.68 on, the
commands for the next steps. To start over, stop the Tracker,
move its whole data folder (the folder containing `store.db`) aside to keep the
original files, then start the Tracker again. It creates a new ledger when none
is present.

`ck restore` refuses to put a backup over an unreadable ledger. When it detects
damage, it names the data folder. Stop the Tracker, move that whole folder
aside to keep the original files, then run `ck restore` again. Leave the ledger
absent for the restore rather than starting the Tracker first. If the restore
cannot read the ledger for another reason, it still refuses but does not tell
you to move the folder aside.

## 9. Restoring from a backup, and taking it back

`ck` restores the ledger through this program (`"how": "command"` in the release
manifest). A restore stops before any change if this computer has spending records of
its own, or if they can't be read. The check that decides runs after all modules have
stopped. `--replace` can't override it.

The program copies the ledger from the backup, checks it, and only then moves the old
files into the undo folder. The first start takes the copy over: it updates the
schema, retires spending cards that were open in the backup, and notes the last call
of the backup in `restore_takeover`.

Taking a restore back puts the old files in place again and moves the restored ledger
into `taken-back/` in the undo folder. Spending recorded since the restore isn't
lost: the undo leaves `undone.json` beside the store, and the next start counts those
calls again that no source can offer a second time. These are the calls that a module
sent once, such as memory work and web searches, and those of Third-Party Harnesses.
All others are read again from their sources. Until this is done, spending limits
answer that earlier charges are still being counted. What a person entered since the
restore, such as statements and corrections, goes with it.

If the ledger in `taken-back/` can't be read, the module says so in `ck health`, tries
again at every start, and refuses another restore, because spending is missing here.
Two causes need a person:

- The undo folder is gone. Then the spending can't be counted any more. Stop the
  module, delete `undone.json` and start it again.
- The program was updated between the undo and the next start, so the ledger has an
  older schema. Take the update back with `ck upgrade --undo`, which also puts the
  store back, let the earlier version start once, and update again.

Tests: `restore_command_real_first_start_and_refresher_carry_post_restore_calls_only_once`,
`restore_undo_import_holds_limits_until_the_carried_calls_are_counted`,
`restore_undo_import_failure_keeps_the_marker_and_releases_budget_readiness`.
