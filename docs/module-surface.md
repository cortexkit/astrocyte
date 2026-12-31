# Module surface

This is the contract for the operations `ck-astrocyte` serves and the
operations it calls on peer modules. The source of truth is
`crates/astrocyte-module/src/ops.rs`. See the [data model](data-model.md) for
the tables these operations read and write.

## Offline diagnostics

The module advertises `doctor/v1` in `capabilities.provides`. `ck doctor`
runs `ck-astrocyte doctor check --json` directly. The full command,
`ck-astrocyte doctor check --full --json`, adds a SQLite integrity check.
Both commands run before logging or any daemon connection
and find the store under `XDG_DATA_HOME`. They read it only while nobody has it in
use, which they ask the operating system before and after: otherwise they report
`store.in_use`, or `store.not_checked` if it can't be read without changing a file.
A write-ahead log (WAL) that a stopped module left behind is read with the store.
They check the recorded Spending Tracker schema, and on Linux and macOS the
permissions. Neither command changes files or offers fixes.

`ck-astrocyte doctor manifest` prints the embedded log-template manifest
without opening the store.

The service's `health.check` reply keeps the English summary and diagnostic
detail. When the Tracker reports a problem, it also sends `causes` for apps
to translate. These codes and values come from the same in-memory snapshot,
not from parsing the diagnostic text. With no problem the field is absent.

## 1. Transport

astrocyte runs under subc, the subconscious daemon, which supervises local
modules and routes requests between them. It displays as "Spending Tracker" and
serves one management surface under module id `astrocyte`. A
client opens a route with target `{"kind": "management_surface", "module_id":
"astrocyte"}` and sends a request body `{"method": <operation>, "params":
<object>}` on that route. `spend_drive` is a client that does exactly this;
see [operations](operations.md).

- A success is a Response frame whose body is `{"result": <reply>}`.
- A refusal is an Error frame whose body is `{"code": <code>, "message":
  <text>}`. `code` is a closed string from this document; `message` is for
  people and is not a stable interface except for the `share_part_unsupported`
  prefix on `spend.share.read`.
- A body that does not decode as `{method, params}` is refused
  `invalid_request`.
- A request/reply read under `spend.*` or `usage.*`, or a call to
  `budget.verdict` or `watermark.get`, refuses `reply_too_large` if its reply
  would exceed the daemon's frame limit. The Error's `detail` carries
  `reply_bytes` and `limit_bytes` for the encoded body (including the `result`
  wrapper on success, excluding the frame header), plus `rows` when the result
  has a `rows` array. The body limit is 4,194,283 bytes. The caller must narrow
  the request; the watch subscriptions are not subject to this read check.
  Test: `read_reply_uses_exact_body_size_and_keeps_refusal_code`.
- A reply larger than the daemon delivers (4 MiB, counting the 21-byte
  frame header) that reaches the transport is replaced by `frame_too_large` whose `detail` is
  `{"size": <reply bytes>, "limit": <limit>}`, on the request's own route and
  correlation id. Test:
  `oversized_route_reply_is_refused_frame_too_large_on_its_own_correlation`.
- A read whose caller stops waiting is stopped too, and gives its read
  connection back. The caller's cancellation, the end of its route or an
  unannounced end of the daemon connection interrupts the running SQLite
  statement, or the wait for a free read connection. A fleet read starts
  no further round of questions then. A caller that cancelled
  and still listens gets `cancelled`. Ledger writes and budget operations are
  never stopped this way. A caller that stops waiting without cancelling or
  closing its route is not noticed, because a request carries no deadline.
  Tests: `an_abandoned_report_frees_its_read_connection` and
  `a_cancelled_ledger_write_still_completes`.
- A request whose handler panics is refused `internal`, and the module then
  stops with a non-zero exit, because a panic may have left shared state
  broken. Test: `handler_panic_replies_before_serving_ends_with_nonzero_exit`.
- A write panic or a stopped refresher also ends the module with exit code 1,
  so the supervisor restarts it; requests that fail meanwhile still get an
  `internal` reply. When the daemon closes the connection (EOF) or says
  GOODBYE, the module exits 0. On Unix, SIGTERM stops the module cleanly and
  then re-raises the signal.
- A route opened by an approved flow (work that runs for its owner without
  the owner present) may call exactly these reads: `spend.limits.status`, `allowance.left`, `spend.limits.media_check`,
  `spend.report`, `spend.subscription.report`, `spend.workclass.report`,
  `spend.ledger.coverage`, `spend.charge.explain`, `spend.reconcile`,
  `spend.multiplier.report`, `spend.multiplier.pace`, `usage.cache.sessions`,
  `usage.cache.steps`, `usage.runs.list`, `usage.runs.rows` and `usage.runs.detail`.
  The manifest declares `flow-scopes/v1` and names these in `flow_operations`;
  the same list controls dispatch. Run reads retain their principal checks on
  flow routes.
- Except for the budget operations and `spend.share.read`, every other operation on a flow route
  is refused `flow_scopes_unsupported` before dispatch, including every ledger
  write and the principal-checked reads
  `usage.steps.subscribe`, `usage.steps.read`, `usage.steps.summary`,
  `usage.steps.hosts`, `usage.steps.context`, `usage.speed.read`, `usage.runs.subscribe` and `watermark.get`.
  Without a flow, the step feed and the output speed admit only
  local apps and Callosum phones and desktops, and `watermark.get` admits only `thalamus-harness`. `budget.verdict`,
  `budget.release`, `budget.withdraw` and `spend.share.read` refuse flows with
  `not_permitted`. Tests:
  `manifest_provides_flow_scopes_and_exact_read_operations`,
  `a_flow_stamped_subscription_report_is_advertised_and_served`,
  `a_flow_stamped_route_may_call_only_declared_operations`,
  `a_flow_stamped_feed_read_is_refused_before_dispatch`,
  `a_flow_stamped_speed_read_is_refused_before_dispatch`,
  `a_flow_stamped_watermark_read_is_refused_before_dispatch` and
  `a_flow_stamped_runs_read_keeps_principal_checks`.

The manifest advertises the operation list and a versioned params schema per
operation (`operation_schemas`, `OPERATION_SCHEMA_VERSION` = 2). Every params
object is closed (`additionalProperties: false`). A field is required exactly
when the request type has no default for it. Optional fields can be omitted,
but only nullable fields accept explicit `null`. For example, `spend.report`
defaults an omitted `where` to an empty object, and `spend.event.ingest`
defaults omitted `measurements` to an empty array. Neither field accepts `null`.
Integer bounds are the Rust type's range. Tests:
`operation_surface_is_set_equal_to_the_versioned_artifact`,
`every_operation_schema_agrees_with_its_decoder`.

## 2. Operations

`PUBLIC_OPERATION_NAMES` is the closed list. An unknown method is refused
`unknown_method`. Ledger writes are serialized through one writer. Reads that
query the store use a snapshot on a read-only connection and neither wait for
nor block ingest. `usage.speed.read` answers from memory alone. Budget admission, release and withdrawal change in-memory state and
persist it asynchronously.
Test: `every_operation_name_reaches_its_own_handler`.

| Operation | Kind | Request fields (required unless marked `?`) |
|---|---|---|
| `budget.verdict` | admission | `request_id`, `kind`, `est_cost_nanos?`, `max_cost_nanos?`, `agent_id?`, `project_id?`, `credential_id?`, `decision_id?`, `hold_id?`, `media?`, `card?`, `est_covers?`, `strict_placement?`, `run_id?`, `run?` |
| `budget.release` | admission | `hold_id`, `ended_run_id?`, `nothing_sent?` |
| `budget.withdraw` | admission | `request_id` |
 | `spend.limits.status` | read | `view?` |
 | `allowance.left` | read | 1–64 `credentials` |
 | `spend.limits.media_check` | read | `agent_id`, `project_id?` |
| `spend.limits.events` | read | `after?` or `newest: true`, `limit?` |
| `spend.limits.subscribe` | read, watch | none |
| `spend.report` | read | `grouping` (string array), `grain`, `timezone`; optional paired `from_ms`/`to_ms`, `where`, `computers`, `credit_history` |
| `spend.first_recorded` | read | `computers?` (`this` or `fleet`), `origin?` (`cortexkit` or `unmanaged`) |
| `spend.overview` | read | `timezone`, `current`, `previous`, `grain`, `split`, `lists`; optional `where`, `computers`, `compare_grain`, `credit_history` |
| `spend.share.read` | peer read | `v: 1`, `part` and fields per part (see §4.6) |
| `spend.subscription.report` | read | none |
| `spend.workclass.report` | read | none |
| `spend.ledger.coverage` | read | none |
| `spend.charge.explain` | read | `event_id` |
| `spend.reconcile` | read | `statement_id` |
| `spend.multiplier.report` | read | `from_ms`, `to_ms`, `view?` |
| `spend.multiplier.pace` | read | `quota_provider`, `from_ms`, `to_ms`, `plan?`, `pool?` |
| `usage.cache.sessions` | read | `origin?`, `since_ms?`, `harness?`, `limit?` |
| `usage.cache.steps` | read | `origin?`, `harness`, `session`, `limit?`, `after_cursor?` or `before_cursor?`, `view?:"bars"` |
| `usage.runs.list` | read | `v: 2`, `from_ms`, `to_ms`, `where?`, `include_unmanaged?`, `limit?`, `after?`, `computers?`, `credit_history?` |
| `usage.runs.rows` | read | `v: 2`, `keys`, `from_ms`, `to_ms`, `where?`, `include_unmanaged?` |
| `usage.runs.detail` | read | `v: 2`, `key`, `computers?`, `credit_history?`, `limit?`, `after?`; optional `from_ms` and `to_ms` together. `view: "summary"` replaces both page members. |
| `usage.runs.subscribe` | read, watch | `v: 2` |
| `spend.quota.history` | read | `from_ms`, `to_ms`, `grain`, `quota_providers?`, `computers?` |
| `usage.steps.subscribe` | read, watch | `harness?`, `session?` |
| `usage.steps.read` | read | `origin?`, `after?`, `limit?`, `harness?`, `session?`; or `view:"changes"`, `after`, `until?`, `limit?`, `version?` |
| `usage.steps.summary` | read | `sessions`, `limit?`, `version?` |
| `usage.steps.hosts` | read | `session`, `origin?` |
| `usage.steps.context` | read | `harness`, `session`, `origin?`, `limit?`, `before?` |
| `usage.speed.read` | read | none |
| `watermark.get` | read | none |
| `restore.here` | read | none |
| `spend.event.ingest` | write | see §3.1 |
| `spend.correction.ingest` | write | see §3.2 |
| `spend.chargeability.settle` | write | `event_id`, `to_state`, `reason` |
| `spend.statement.import` | write | `path`, `provider`, `account_ref`, `period_start`, `period_end`, `amount_exponent`, `currency` |
| `spend.subscription.set` | write | `account_ref`, `provider`, `plan_name`, `recurring_cost_minor`, `currency`, `amount_exponent`, `period`, `effective_from` |
| `spend.subscription.close` | write | `account_ref`, `provider`, `effective_to` |
| `spend.event.reprice` | write | `event_id` |
| `spend.basis.correct` | write | `event_id`, `corrected_basis`, `reason` |
| `spend.multiplier.recompute` | write | `observation_day`, `quota_provider?` |

`restore.here {}` is a read for an unscoped, direct caller on this computer.
It returns `{"here_now":[]}` if the destination has no spending history.
Otherwise it adds `"refused":{"code":"spending_history_here","values":{}}`.
If the store cannot be checked, the code is `here_unreadable`. When SQLite
reports damage, the reply also includes a `store_damaged` cause from `astrocyte`
in the `disk` group. Its `folder` value is the absolute path to the data folder
containing `store.db`. Other unreadable stores do not get this cause. Both
refusal codes stop the restore. An empty answer is not permission to replace a
store: the restore command must check again with the modules stopped, before
anything changes.

With the Tracker stopped, `restore --here` checks the local store read-only.
It and the restore exchange steps report the same cause if the destination
ledger is damaged.
When `ck` supplies `--run <id>`, the program asks the local service for the
confirmed destination. It refuses an unconfirmed step (`run_unknown`) or a
missing destination (`no_destination`) rather than checking a different store.
Only `ck` places or undoes a copy. The Tracker accepts no folder argument.

Times are Unix milliseconds. Money is signed integer nanounits of the named
currency (`*_nanos`); `*_minor` amounts are minor units scaled by
`amount_exponent` (0 to 9).

## 3. Write operations

Every request that fails to decode (a missing or unknown field, a wrong type,
a value outside an enum) is refused `malformed`. Store failures are
`internal`. A refusal writes nothing. Test:
`malformed_operation_is_a_refusal_without_a_write`.

All nine writes above need the person's confirmation through the daemon. The
manifest's `confirm_operations` lists only the three the person can undo in the
app with another write (`spend.subscription.set`, `spend.subscription.close`,
`spend.multiplier.recompute`), so the daemon may run those for the trusted
desktop app without a prompt. The six that append to recorded spending always
prompt. No config, environment or feature switch turns this off: a program that
could lower the recorded spending could turn such a switch off as well. Test:
`ledger_confirmation_is_on_in_the_shipped_program`.

Ledger writes are accepted only from this computer: from a local program
(`Principal::Direct`) or a module's own route. A route that Connected Devices
relays for a phone or another computer, and a caller the daemon couldn't
identify, are refused `not_permitted` before anybody is asked. Test:
`ledger_confirmation_relayed_and_unidentified_writes_are_refused`.

Only a `Principal::Direct` caller is asked, once for each
in-flight write. The deployed daemon chooses its OS presence provider.
Module-route calls and the refresher never prompt; flow routes keep their
existing `flow_scopes_unsupported` refusal. The prompt says in words what the
write changes ("add a plan that you pay for: …"), and waits outside the lock that serializes ledger writes and outside the
store transaction. Callers must allow at least 300 seconds for the person's
response. A confirmation is never cached or retried: any refusal or failure
returns `operator_confirmation_refused` without dispatching or changing the
store. The message says why in one sentence, for example that the account has no
password to confirm with. It never repeats the daemon's own message. Any
confirmation error refuses the write, on every platform, for example on a Linux
computer whose daemon has no way to ask the person; there is no platform bypass.

The command-line client `spend_drive` allows 300 seconds for these writes; its reads and authentication
retain their 15-second deadlines.

### 3.1 `spend.event.ingest`

Records one usage event pushed by a peer. Required: `producer` and
`producer_ref`. Optional strings: `producer_lineage`, `prior_event_ref`,
`harness`, `project_root`, `session`, `run_ref`, `work_class`,
`terminal_status`, `vendor_request_id`, `provider`, `model`, `account_ref`,
`auth_selection`, `budget_request_id`. Optional integers: `occurred_at_ms`, `emitted_at_ms`,
`attempt_ordinal`. `measurements` defaults to empty; each item has `role`,
`unit`, `kind`, `source` and optional `quantity_units`, `quantity_exponent`.
A `project_root` that begins with a Windows drive is stored with the drive letter
in upper case, and redelivery ignores the case of that letter.

`charge_basis` is optional: `metered_api`, `subscription_included` or
`unknown`. Omission records `unknown` as the producer basis. For a new call,
the Tracker uses the paying credential's latest Vault answer, if known. Without
that answer, it uses dated catalog facts (the paying login's plan, then the
provider and sign-in method), then `unknown`. The producer's basis stands if
the catalog cache is cold or the call lacks a provider or sign-in method for the
catalog lookup. Redelivery compares the producer basis, not the decision.

After budget admission, set `budget_request_id` to the request ID that placed
the hold, not an extension ID or the returned `hold_id`. The optional `owner`
object carries `agent_id` and/or `project_id`, both optional strings, from the
pusher's daemon route stamp. Omit fields the pusher does not know. The hold's
recorded owner takes precedence; for each dimension
without a hold owner, the pushed stamp takes precedence over producer owner and
attribution facts.

Stamps and any hold link are recorded in the ingest transaction without
changing the event payload or identity. For an otherwise identical redelivery,
omitted stamps or the same stamps are accepted as duplicates; conflicting
stamps on an already stamped event return `quarantined_redelivery`. Adding
stamps on redelivery of an unstamped event is a duplicate and does not change
ownership or create a link.

Reply: `event_id`, `disposition`, `transitions_written`,
`quarantine_evidence_written`, `waiting_for_target`. `disposition` is one of:

| Disposition | Meaning |
|---|---|
| `recorded` | A new event. Astrocyte queues it for pricing only if its charge basis is known and at least one billed measurement has no current charge (a charge row that no newer charge replaces). |
| `exact_redelivery` | The identity exists with the same payload. Nothing changes except one `redelivery_log` row. |
| `quarantined_redelivery` | The identity exists with a different payload. The stored event is kept; the incoming payload goes to `rejected_delivery`. |

Refusal `malformed`: empty `producer` or `producer_ref`, an empty
`prior_event_ref`, a measurement with an empty field, a quantity with only one
of its two parts, negative units, an exponent outside -9..0, or two
measurements with the same `(role, unit)`. Tests:
`exact_redelivery_is_an_order_independent_content_noop_and_logs_occurrence`,
`same_identity_different_payload_is_quarantined_without_overwrite`.

### 3.2 `spend.correction.ingest`

Appends a signed money adjustment to an event. Required: `correction_id` (1 to
128 UTF-8 bytes), `event_id`, `currency`, `amount_nanos`, `reason`
(`write_off`, `vendor_restatement`, `our_repricing`, `refund`, `goodwill`),
`occurred_at_ms` (at least 0). Optional: `note`. Reply: `adjustment_id`,
`origin` (`correction_ingest`). The retry rules are in
[money ingest](money-ingest.md).

| Code | Condition |
|---|---|
| `malformed` | An empty or oversized `correction_id`, an empty `event_id` or `currency`, or a negative time. |
| `correction_id_reused` | The key exists with different content. |
| `not_found` | No event has `event_id`. |
| `undated_target` | The event has no `occurred_at_ms`. |
| `unpriced_target` | The event has no currency yet: it has never been priced. |
| `currency_mismatch` | `currency` differs from the event's. |
| `write_off_requires_pricing` | `reason` is `write_off`; write-offs are not accepted yet. |

Tests: `correction_ingest_requires_key_and_replays_without_moving_money`,
`correction_key_conflicting_content_is_refused_without_moving_money`.

### 3.3 `spend.chargeability.settle`

Settles whether an event is chargeable, once. `to_state` is `billed`,
`written_off` or `unbillable`. Reply: `event_id`, `to_state`.

| Code | Condition |
|---|---|
| `malformed` | An empty `event_id` or `reason`. |
| `operator_cannot_bill` | `to_state` is `billed`; only a later record or a statement can bill. |
| `not_found` | No event has `event_id`. |
| `already_settled` | The event already has a transition. |
| `unpriced_target` | The event has no currency. |

Tests: `operator_cannot_mark_candidate_billed_without_effect`,
`settlement_is_terminal_and_current_state_comes_from_history`.

### 3.4 `spend.statement.import`

Imports a vendor statement CSV from `path` and matches its lines against the
ledger. The import folder is `statements/` beside astrocyte's `store.db`; create
it before importing. A relative `path` resolves inside that folder. The folder
and the requested file are each fully resolved, including all symlinks, and the
resolved file must remain inside the resolved folder. The file is read, parsed and
checked before the write transaction, so a large or malformed file doesn't hold
up other writes. Reply: `statement_id`, `import_id`, `content_outcome`
(`created` or `no_op`), `lines_created`, `lines_skipped`, `matching`.

| Code | Condition |
|---|---|
| `invalid_request` | `path` is not a regular file, or is over 64 MiB. |
| `statement_outside_import_folder` | The resolved file is outside the resolved import folder. |
| `statement_source` | The import folder or file is missing, or the file cannot be read. |
| `malformed` | A line or field does not parse. |
| `invalid_period` | `period_start` is not before `period_end`. |
| `line_outside_period` | A line falls outside the declared period. |
| `statement_currency_mismatch` | A line's currency differs from `currency`. |
| `conflicting_reimport` | A line already imported has different content. |
| `amount_out_of_range` | An amount cannot be represented in nanounits. |
| `settlement_act_refused` | A settlement the import makes is refused. |

Tests: `statement_import_refuses_a_directory_without_importing`,
`statement_import_refuses_files_over_64_mib_without_importing`,
`statement_import_refuses_fifo_without_waiting_for_a_writer`,
`safeguard_statement_import_reads_relative_name_inside_folder`,
`safeguard_statement_import_refuses_parent_escape`,
`safeguard_statement_import_refuses_absolute_path_outside`,
`safeguard_statement_import_refuses_file_symlink_outside`,
`safeguard_statement_import_refuses_folder_symlink_outside`.

### 3.5 `spend.subscription.set` and `spend.subscription.close`

`spend.subscription.set` declares a plan for `(provider, account_ref)` from `effective_from`,
bounding any open plan for that key at the same instant. `period` is `month`
or `year`; `currency` is three uppercase letters. Its reply is the plan's
fields plus `backdated` (`effective_from` is before the call) and
`coverage_notice` (the one-way notice text when backdated, else `null`).

`spend.subscription.close` bounds the open plan at `effective_to`. Its reply is `subscription`,
`coverage_is_one_way` (always `true`) and `coverage_notice`.

| Code | Operation | Condition |
|---|---|---|
| `malformed` | both | An empty field, a negative cost or time, `amount_exponent` above 9, or a non-canonical currency. |
| `recurring_cost_out_of_range` | set | The cost cannot be represented in nanounits. |
| `overlapping_effective_range` | set | An open plan starts at or after `effective_from`, or a closed plan ends after it. |
| `no_open_subscription` | close | No open plan exists for the key. |
| `close_before_effective_from` | close | `effective_to` is at or before the open plan's start. |

Coverage is one-way: closing or superseding a plan never uncovers an event the
plan already priced as covered. See [operations](operations.md#2-subscriptions). Tests:
`subscription_set_reply_carries_the_one_way_notice_only_when_backdated`,
`storage_update_and_delete_guards_preserve_subscription_history`.

### 3.6 `spend.event.reprice` and `spend.basis.correct`

`spend.event.reprice` re-resolves an event's billed measurements whose current
head is unpriced or missing, and keeps priced and covered heads.
`spend.basis.correct` changes the event's charge basis to `corrected_basis` and
appends a new head for every billed measurement, replacing any existing head.
Both resolve against the catalog (or the subscription in force) before the write
transaction, then re-check that nothing moved. Reply: `event_id`,
`pricing_generation`, `measurements_repriced`, `measurements_preserved`.
A catalog that cannot answer gives `internal` and nothing is written, so the same
request can succeed later. The same holds for a call paid with plan credit while
the catalog's [credit billing rules](data-model.md#schema-119-credit-marks-on-plan-sign-in-calls)
have not been read.

| Code | Condition |
|---|---|
| `malformed` | An empty `event_id`, or (correction) a blank `reason`. |
| `not_found` | No event has `event_id`. |
| `basis_unchanged` | (correction) `corrected_basis` equals the current basis. |
| `no_measurements_to_price` | The event has no billed measurements, including events with only `observed` measurements. |
| `already_priced` | (reprice) Every billed measurement already has a priced or covered head. |
| `pricing_superseded` | Another pricing act committed between resolve and commit. |
| `subscription_coverage_superseded` | The subscription in force changed between resolve and commit. |
| `catalog_currency_mismatch` | A resolved price's currency differs from the event's currency or from another measurement's. |

Tests: `op_event_reprice_routes_subscription_included_through_coverage`,
`basis_correction_op_refusals_write_no_charges`,
`basis_correction_op_reaches_all_three_arms`,
`missing_reprice_event_preserves_not_found_and_writes_nothing`.

### 3.7 `spend.multiplier.recompute`

Recomputes the seven days ending at `observation_day` (`YYYY-MM-DD`) at 00:00Z.
The interval must already have ended.
Name a `quota_provider` or omit it to recompute providers with readings in
that interval or a provider-day marker on or before the requested day. A
marker qualifies even when it has no observations. Each new row supersedes its
own provider/plan/pool head for the day or starts a chain if none exists. For a
pool that drops out, recompute appends a `pool_retired` row: the old head no
longer appears in the report. Pre-migration chains are not superseded.
All rows and provider-day records commit in one transaction or none does.
For provider-days with a measurable pool, recompute reads the other computers'
inputs before the write transaction, with one three-second deadline per computer.
If discovery says there is no fleet or Connected Devices is switched off
(see [Fleet reads](#fleet-reads)), recompute measures locally. Otherwise,
until two hours after the interval ended,
it refuses requests with incomplete inputs; after that bound it measures from
the computers that answered in full and records missing inputs
in `source_backlog` on measurable pools only. An incomplete reply from a
computer contributes nothing, including any dirty slices it reported.
If a provider-day marker or pool head changed while recompute read its inputs,
Astrocyte rereads local inputs once but reuses the remote inputs, including the
first attempt's `snapshot_at_ms`, provider set and cuts. There is no second
remote fetch.
Reply: `{"recomputed": [{quota_provider, plan, observation_day,
observation_id, supersedes, multiplier, fee_multiplier}]}`.

| Code | Condition |
|---|---|
| `malformed` | `observation_day` is not a date. |
| `invalid_range` | The requested interval has not ended. |
| `unknown_quota_provider` | The named provider has no readings, observations or provider-day record, or no providers qualify when the name is omitted. |
| `provider_day_changed` | Both attempts found a changed provider-day marker or pool head, or the retry needs a provider or cut not covered by the first attempt's remote inputs. Nothing is written. |
| `vault_plans_pending` | The provider-day has quota readings but no vault plan history has arrived yet. |
| `catalog_unavailable` | A catalog read was needed, but no Fusiform catalog is connected or the call failed. |
| `plan_prices_unavailable` | Plan prices were needed and could not be read. |
| `rate_fact_unrecognized` | The catalog served a rate this build cannot read. |
| `source_reads_pending` | A pool may be measurable, but a tracked source is stale or has backlog, a required computer is missing or has pending slices, or discovery failed transiently, and two hours have not passed since the interval ended. Nothing is written, even when recomputing an existing day. |
| `arithmetic_out_of_range` | An exact computation overflowed. |

Tests: `a_recompute_supersedes_the_day_and_the_report_serves_it`,
`recompute_creates_a_missing_day_without_supersedes_and_refuses_unknown_provider`.

## 4. Read operations

Reads never write. A refusal on a read is one of the codes below.

### Fleet reads

`spend.report`, `spend.first_recorded`, `spend.overview`, `spend.quota.history`,
`usage.runs.list` and `usage.runs.detail` accept `computers: "this"` or `computers: "fleet"`.
Omitting `computers` is the same as `"this"`: the reply is byte-for-byte the
local reply, and no discovery or peer request runs. `"fleet"` needs this
computer's attested box ID and a successful Connected Devices roster. If
either is unavailable the read refuses `fleet_unavailable`; a successful
roster with no other participating computers still gives a fleet reply.
Local apps can request `"fleet"`, as can Callosum's paired desktop app routes
(`fed-app:`). Paired phone routes (`fed-phone:`) can also request `"fleet"` for
the reads they can call, which do not include `spend.first_recorded` or
`spend.overview`. Other `reserved:callosum` relay routes, including
`fed-computer:` share routes, get `not_permitted` before discovery. Where an
operation already admits flows, flow routes can still read `"this"` but get
`not_permitted` for `"fleet"`. For exact request and reply samples, see
[analytics-fleet-v1](../crates/astrocyte-module/test-vectors/analytics-fleet-v1/README.md).
Additional exclusion and pagination samples are in [analytics-fleet-v1.1](../crates/astrocyte-module/test-vectors/analytics-fleet-v1.1/README.md).
The [analytics-phone-v1](../crates/astrocyte-module/test-vectors/analytics-phone-v1/README.md)
samples show all seven Analytics operations on a phone route.

A fleet reply adds `computers`, with this computer first and the rest in
ascending box ID order. Each entry has `computer` (box ID), `name` (null if
unknown) and `included`. Excluded entries carry a `reason`; `offline` can also
carry `away_since_ms` from discovery. Operations below describe their other
optional entry fields. Discovery uses a one-second deadline and caches only
successes, for up to 30 seconds. `unknown_module`, `not_permitted` and
`fed_not_authorized` at discovery mean there is no fleet. Older Connected
Devices builds return `fed_not_authorized` because they do not admit the Tracker
to discovery.

When the daemon refuses `route.open` to Connected Devices with `target_unavailable`,
`detail.state: "disabled"`, `detail.expected_back: false` and no `detail.reason`,
sharing is switched off. Only subscription measurement treats this like no
fleet. Fleet reports remain unavailable and the Tracker keeps the computers
it knows about for shared allowances. An update, a restore, a timeout, a
malformed reply or another discovery failure with no valid cached roster is
transient. Peer reads run in parallel. Each batch has a three-second deadline
including route open, except that `spend.overview` uses a single 15-second
deadline across discovery and all share phases. If a share reply is oversized, its
computer is excluded with `reason: "error"`. If the merged fleet reply is
oversized, the read refuses `reply_too_large` rather than truncating it or
dropping a successful computer.

| Reason | What it means |
|---|---|
| `not_shared` | The computer's list of modules has no astrocyte, the share is off (`fed_not_exposed`), or the computer is absent from a later roster in a Runs walk. |
| `offline` | The roster reports it unreachable, or the peer or its module is unavailable (`fed_peer_away` or `unknown_module`). |
| `busy` | The peer refused `fed_busy`. |
| `timeout` | The computer's deadline passed. |
| `older_build` | The peer refused `unknown_method`, `malformed` with a message starting `share_part_unsupported`, a share member that its version doesn't know, or `invalid_grouping` for `where.origin`. |
| `error` | The peer replied with undecodable data or another error, including `reply_too_large` or `not_permitted`, or it refused `fed_not_exposed` while Connected Devices doesn't know its modules yet. |

 `modules_known: false` means the list is not ready. Without that field an empty
 list can also mean the computer shares nothing. The Tracker waits for two
 fresh, reachable empty listings at least two minutes apart before reporting
 `not_shared`. A failed discovery or offline listing restarts that wait.

 ### Shared monthly credit history

 `spend.report`, `spend.overview`, `usage.runs.list` and `usage.runs.detail`
 (including `view: "summary"`) accept `credit_history: "shared"` only with
 `computers: "fleet"`. Send the member only when the Tracker lists
 `shared-credit-history/v1` in `capabilities.provides`, and show the warnings
 that come with the reply. Omit it for the existing calculation and reply shape.
 Explicit `null`, other values and this-computer reads cannot opt in. A read of
 Unmanaged usage alone can, but credit never applies to that usage: its figures
 stay the same and its warnings are empty. Runs list can still include Unmanaged
 usage with `include_unmanaged: true`. That usage stays in the totals at its
 recorded cost, does not create run rows and does not affect credit or warnings.

 An opted-in reply always contains `credit_warnings`, an array sorted by the
 asking Tracker's spending-calendar month. Each entry is `{month: "YYYY-MM",
 keys: N}`, where `N` is the positive number of distinct disputed recorded key
 references with priced metered usage in the selected figures. Those figures
 keep the recorded charge without credit for the affected keys and months. For
 Overview, either selected window can witness a dispute. Runs detail uses the
 whole run on every page and in the summary. Runs list uses the selected range
 totals on every page, plus the whole figures of the runs returned on that page.
 A clean or empty selection has `credit_warnings: []`. The array never
 identifies credentials, accounts, calls, or computers, and does not change
 how unavailable computers are reported.

 The Tracker reads each computer's credit history before its figures. A call that
a computer records in between is in the figures but not in the history, so its
cost can be credited beyond the month's amount. The next read is right again;
recorded charges and spending limits don't use this figure.

Send the same `credit_history` choice on every page of a Runs walk. The cursor
 does not remember it: each page uses its own request and the current cached
 roster for credit, even when a newly paired computer is not part of the walk.

 If the local calendar, the combined history plan or a required outbound
 request exceeds its size bounds, the read refuses `credit_history_too_large`
 with the message "The monthly credit history is too large to combine." No
 partial reply is returned and the Tracker does not fall back to the previous
 calculation. A peer with invalid or oversized evidence is excluded instead.

 See the [shared credit history samples](../crates/astrocyte-module/test-vectors/shared-credit-history-v1/README.md)
 for exact served requests and replies using synthetic records, including a
 dispute, an incomplete computer and a two-page Runs walk.

### Paid extras in served figures

`paid_extras` is an optional object with `nanos`, `estimated_nanos`, `calls`,
`estimated_calls` and `unpriced_calls`, all present together when the subset
is reported. It counts metered calls with [paid plan credit evidence](data-model.md#paid-extras-in-reports).
An estimated payer or a priced measurement with an estimated price makes the
call estimated; an incomplete billed total makes it unpriced. A call can
count in both. Estimated money is the part of the recorded charges with an
estimated payer or price, not a sum of the two kinds of estimate.

Both amounts are signed 64-bit integers in the reply, with
`0 <= estimated_nanos <= nanos`. Counts are unsigned 64-bit integers. The
object is omitted when `calls` is zero. When calls exist, `nanos` can be zero
even if none of the calls has a price. Check `unpriced_calls` before treating
zero as a complete amount.

| Reply | Where the optional object appears |
|---|---|
| `spend.report` | Each `totals` and `rows` entry and each computer's `totals` entries. |
| `usage.runs.list`, `usage.runs.rows` | Each row's `whole` and `range`, the same figures for each of its `models`, `totals`, and each `totals.earlier_calls` entry. |
| `usage.runs.detail` | `row.whole` and `row.range`, and the same figures for each of `row.models`. Qualifying `items` instead have `paid_extra: {payer_is_estimated, price_is_estimated}`. Both flags can be false. |
| `spend.limits.status` | `day` and `month` on `overall` and each `alfonso`, `project` and `sign_in` row, including each period's `by_computer` entries. The `budgets` and `sign_ins` views keep the subset on the periods they return. |

Spend reports use the enclosing figure's currency. Runs and Budgets aggregates
count USD or currency-less calls only; a currency-less call contributes no
priced money. Runs detail items can have flags even when their calls are
unpriced or in a currency other than USD.

`nanos` and `estimated_nanos` in the object are recorded before adjustments
and allowances. They can exceed the net total: never subtract the subset from
a net total or add it again. Budgets' period-level `estimated_nanos` is a
reservation fallback for unresolved usage, separate from the billed estimate
inside `paid_extras`. The Budgets object is a known subtotal, so absence does
not prove there were no extras. It does not select or create scope rows:
Overall may count a call that no other row shows. It is not part of admission
or `spend.limits.media_check`.

### Spending and other reads

- `spend.first_recorded` reads only when the first dated call in the selected
  population occurred. `origin` defaults to `cortexkit`; `unmanaged` selects
  unmanaged harness calls. `computers` defaults to `this`. Unknown members,
  explicit nulls and values other than the listed selections are `malformed`.
  The reply omits `first_recorded_ms` if there is no dated call and preserves
  zero and negative dates. Only `fleet` returns `computers`, with the usual
  inclusion and reason fields and no report figures. It takes the earliest date
  from this computer and peers answering the `first_recorded` share for the same
  origin. A peer with an explicit null date is still included; an invalid reply
  or unsupported part is not an empty store and never falls back to a report.
  The local read uses the same first date as `spend.report` for that origin,
  independent of the report's range. The public operation is available locally
  and to paired desktop apps with `spend.report` permission through Callosum,
  never to phones, flows or peer computers. See
  [first-recorded-v1](../crates/astrocyte-module/test-vectors/first-recorded-v1/README.md).

- `spend.overview` reads the current split chart, leading changes, and whole-period
  breakdowns for one selection. Its two required windows each have `from_ms`,
  `to_ms` and `compare_to_ms`; the cutoffs affect only changes. An optional
  `compare_grain` adds the ungrouped previous chart. The operation has the same
  population default and filter syntax as `spend.report`. A fleet reply includes
  only computers that contributed to every result and uses the same `computers`
  fields as `spend.first_recorded`. When `computers` is `fleet`, the list of
  computers, their allowance usage and their charts share one 15-second deadline
  for remote work. Discovery still has its own shorter limit. A known offline
  computer does not delay a reply. A computer that misses the deadline has
  `included: false` and `reason: "timeout"`. Local reporting and returning the
  combined result to the app can take additional time. Other reads keep their
  own deadlines. A complete allowance usage reply still
  affects the shared allowance if that computer fails to return its Overview
  figures. Only `current.totals` includes `paid_extras`, when present, for
  each currency including null. It is part of the cost, not an additional fee.
  The operation is available to local desktop
  apps and through Callosum to paired desktops with `spend.report` permission,
  never to phones, flows or peer computers. Clients must not call `spend.overview`
  unless `capabilities.provides` includes `spend-overview/v1`. See the
  [Overview samples](../crates/astrocyte-module/test-vectors/spend-overview-v1/README.md).

- `spend.report`, served to local apps and to paired phones and desktop apps
  through Callosum: `totals`, `rows`, `undated`, `ingest_freshness`,
  `rate_staleness`, and `hierarchy_resolution` (`unavailable`) when grouped by
  `project`. `grouping` names are `provider`, `model`, `account`,
  `auth_selection`, `charge_basis`, `work_class`, `project`, `producer`, `runner`,
  `harness`, `plan`, `plan_account`, `alfonso`, `parent_alfonso`, `workload`,
  `project_id` and `workspace`; `grain` is
  `hour`, `day`, `week`, `month` or `range`; `timezone` is an IANA name. Refusals:
  `invalid_grouping` (unknown or repeated), `invalid_grain`,
  `invalid_timezone`. Test: `spend_report_refusal_keeps_its_code`.
  Event exclusion reasons in spend, work-class and ledger coverage include
  `observed_only` when a producer reported readings but no billed quantity.

  Optional `from_ms` and `to_ms` must be supplied together, with `from_ms < to_ms`,
  or the read refuses `invalid_range`. They select a half-open interval widened
  outward to whole buckets. Without them, day/week/month/range cover all history as
  before. Day buckets begin at the first existing instant of the local date;
  weeks begin Monday, and months begin on the first local date of the month.
  Day ranges are limited to 400 days after widening. Week/month requests are
  limited to 400 days before widening, with widening permitted to add less than
  one week/month bucket on each side. A supplied span over 400 days is always
  `range_too_large`. These limits use elapsed 24-hour days, not local-date counts.
  Hour buckets are UTC hours regardless of timezone, including across daylight
  saving transitions. Hour requires an explicit range and allows at most 744
  UTC buckets after widening; otherwise it refuses `range_too_large`. A 31-day
  interval with non-hour-aligned edges therefore needs shortening or alignment.
  Hour refuses `hour_timezone_unsupported` if the timezone has any offset that
  is not an integral number of UTC hours anywhere in the widened range, including
  historical second offsets and fractional-hour daylight saving offsets.

  `range` selects the same local days as `day`, with the same 400-day limit and
  grouping and filter rules. It returns one row per group and currency instead
  of one per day. With explicit bounds, all rows share the widened request
  edges. Without bounds they span the first through last local day with
  selected usage, including future-dated days if the day report shows them.
  The range has no rows if the equivalent day report has none. Counts and
  money sum the day rows, retaining their daily rounding and fee allocation.
  `deduced.by_rule_share` is never present because fees are not assigned by rule.
  `totals` and `attribution_coverage` match the equivalent day report.
  Test: `spend_report_range_matches_daily_values_across_dst`.

  For metered USD charges on a key with a monthly allowance, rows and totals
  report billed nanos. Each row groups the key's list nanos by paying credential
  and local date in the shared spending-limits zone, not the report's `timezone`.
  It multiplies each group's sum by that day's billed fraction and rounds once
  to the nearest nano, ties to even. Earlier days consume the month's allowance
  first, and calls on the day that exhausts it share the credit proportionally.
  The USD total includes `allowance_credit {currency: "USD", nanos}` when the
  credit is nonzero. `list_value` and recorded charges do not change. As with
  other figures, `range` sums the finished day rows. See the [allowance report
  samples](../crates/astrocyte-module/test-vectors/analytics-allowance-v1/README.md).

  `runner` groups calls by the recorded runner (`broca`, `thalamus` or
  `colliculus`); null means no runner was recorded. The label is recorded once,
  not derived from current session declarations.
  `harness` names the host loop: the event's harness for `thalamus-harness`
  payer rows, and its producer otherwise. A BROCA call therefore has harness
  `broca`, regardless of its event's harness field. Both dimensions support
  `where`; `{"runner":[null]}` selects calls without a runner within the
  selected origin, not unmanaged calls specifically.

  `where` is an optional object mapping any supported grouping name to a
  nonempty list of strings or JSON null. Values are ORed within each dimension,
  dimensions are ANDed, and null matches an absent dimension, not an empty
  string. Filters need not be grouping dimensions. An unknown key refuses
  `invalid_grouping`, just like an unknown grouping; an empty list refuses
  `invalid_filter`. The recognized per-run `task` dimension still refuses
  `dimension_unavailable` in grouping and where. Unknown request members remain
  `malformed`.

  `analytics-origin/v1` in `capabilities.provides` marks support for selecting
  an origin in `spend.report`, `spend.first_recorded`, `usage.cache.sessions`,
  `usage.cache.steps` and `usage.steps.read`. Check the operation grant separately.
  Never retry a refused selection without its filter: older versions can return
  both populations together.

  `where.origin` selects the population. Omit it or use `["cortexkit"]` for
  CortexKit calls; `["unmanaged"]` reports only the outside calls defined in
  [Runs](#44-runs-cost-reads). Exactly one of these strings is required when the
  filter is present; an empty list, null entry, unrecognized value or multiple
  entries refuses `invalid_filter`. Origin is not a grouping dimension or a
  root field and does not count toward grouping or filter combination limits.
  Unmanaged reports show list value and any recorded charges, including
  corrections, but no allowance credit, plan membership or plan fees. For an
  unmanaged call, `plan` is `api` if the recorded basis is metered and `none`
  otherwise. An hour not yet valued still shows `pending`.

  `first_recorded_ms` is the earliest dated call in the selected origin as an
  integer UTC millisecond timestamp, independent of the requested range and
  all other filters. It is omitted if the origin has no dated call. A fleet reply
  takes the earliest date reported by an included computer. For an unbounded
  report, the starting hour for the report and its fee span still comes from
  the first dated hour of either origin.

  `undated` and `rate_staleness` describe the selected population, so a ranged
  report's zero undated count does not claim the ledger has no undated events;
  `ingest_freshness` and `hierarchy_resolution` remain global.

  Attribution dimensions are `alfonso`, `parent_alfonso`, `workload`,
  `project_id`, `workspace` and `device`. Up to two distinct attribution dimensions may
  appear across grouping and where, with at most one of `model` or `provider`,
  whether grouped or filtered. Any other dimension combined with attribution,
  or using both model and provider, refuses `combination_unavailable`, naming
  the incompatible pair. Attribution supports the same ranges, calendar grains,
  exact quantities, recorded spend, list value and deduced cost as ordinary
  reports. Fees still use the whole unfiltered UTC day for each subscription
  pool; attribution filters select only row weights, never fee denominators.

  `project` is the folder the call ran in, as recorded in `project_root`. A
  filter on a Windows folder finds it under both cases of the drive letter,
  because calls recorded by earlier versions can have either; a report still
  shows such days as two rows. Test:
  `a_report_filter_finds_both_spellings_of_a_drive`. Its
  existing `hierarchy_resolution: "unavailable"` is unchanged. `project_id` is
  the project the publisher named for the session, run or flow. It has no
  `hierarchy_resolution` member. Combining legacy `project` with an attribution
  dimension is unavailable, not a request to translate folders into projects.

  A call joins its run fact first, then its session fact, then its flow fact.
  Session names meet through the runner's canonical reference and recorded
  aliases; runner labels are normalised for matching, not for reference
  computation. The newest unsuperseded fact supplies its owning Fonso
  (a long-lived AI partner) as `alfonso`, and its workload. `parent_alfonso`
  comes from the launching subject's own winning fact. Workspace is the
  placement of that fact's project at the call's
  occurrence time. If none of those publisher facts matches, a BROCA call can
  use the daemon scope stamp on its export. A stamped flow joins the flow's
  publisher fact. A stamped agent supplies `alfonso`, with `parent_alfonso` and
  `project_id` from the stamped run's publisher fact when known. The workload
  is `broca_session` for session segments and model attempts, and `system_one`
  for System One calls, whose export does not name an operation. No task is
  inferred. If no publisher fact matches a Colliculus call, its `caller.agent_id`
  supplies `alfonso` and its `caller.purpose` supplies `workload`: `voice_call`,
  `dictation`, `voice_message`, or `other` for an unrecognized word. The original
  word is retained as stated. When purpose is absent, the reader does not guess
  it from a call or stream ID, including for previously recorded usage. These
  labels do not establish identity or permissions.
  `device` is the paired device name, whether or not a publisher fact matched.
  Different devices with the same name share a bucket; pairing IDs and
  fingerprints never appear in the report. An older fleet peer that cannot
  answer a `device` request is left out with its failure noted, not counted as
  if its calls had no device.
  Without matching publisher or fallback evidence, all attribution values are null
  (Not attributed). A known fact may itself omit the Fonso, so a null
  `alfonso` group alone does not prove that every call lacks attribution.

  A request grouping or filtering by attribution additionally carries
  `attribution_coverage: {attributed_calls, unattributed_calls}`. These count
  dated calls in the selected range with its non-attribution filters, ignoring
  attribution filters. Their sum equals the ordinary report's dated call total
  for that population. When nonzero, `stamp_disagreement_calls` counts calls
  in the same population for which the winning publisher fact and either the
  BROCA stamp or the Colliculus caller name different agents. The publisher
  still wins. Even without a range,
  undated calls remain solely in the separate `undated` disclosure. Ordinary
  requests omit attribution coverage.
  Tests: `attribution_report_real_split_rows_keep_unattributed_and_all_metric_totals`,
  `attribution_report_randomized_groups_sum_to_ordinary_totals_with_identical_model_filters`,
  `attribution_report_filter_coverage_ignores_attribution_but_keeps_model_filter`,
  `attribution_report_voice_groups_and_filters_use_only_the_paired_name`, and
  `attribution_report_voice_device_survives_fleet_share_round_trip`.

  Each row and each currency total additionally carries `tokens` and `units`.
  Tokens have optional `input`, `output`, `reasoning`, `cache_read`,
  `cache_write`, `cache_write_5m` and `cache_write_1h` integer counts. Output
  includes reasoning using the Runs served-token rule: stored output plus stored
  reasoning, but output stays omitted when only reasoning was stated in that
  row or total. Reasoning is also a breakdown inside output. Cache write is all
  lifetimes together; the 5-minute and 1-hour fields are parts of that total.
  A role with no stated quantity is omitted, never invented as zero; a stated
  zero remains present. Exact fractional token sums are served only when they
  represent whole tokens, as on Runs reads. Counts include measurements
  regardless of pricing state or charge basis, including observed readings.
  Non-token units are a list of `{role, unit, quantity: {units, exponent}}`,
  with exact base-10 quantities and no floating-point conversion. Token-role
  measurements missing quantity are counted in optional
  `unknown_quantities: {role: count}` on the row/total. For non-token units the
  count is an optional `unknown_quantities` member on the corresponding
  `{role, unit}` entry, whose `quantity` is omitted if none was stated. A count
  with unknown measurements is a lower bound. Totals aggregate stored roles
  before applying inclusive output, so they can include reasoning whose row
  omitted output. All new figures use hourly summary quantities for clean
  hours; dirty hours and UTC hours crossed by a local bucket boundary or UTC
  offset transition use the existing ledger fallback.
  Tests: `analytics_unknown_quantities_are_not_measured_zero_on_either_path`,
  `analytics_tokens_and_exact_media_units_are_additive`,
  `analytics_widened_range_caps_and_calendar_edges`,
  `analytics_refusals_are_specific_and_read_only`. Handler samples for range
  grain and `reply_too_large` are in `crates/astrocyte-module/test-vectors/analytics-reads-v7`,
  pinned by `analytics_vectors_match_real_dispatch_and_sha256sums`.
  The published `analytics-reads-v3` through `analytics-reads-v6` sets are unchanged.

  Every row and currency total also carries `list_value`, with
  `{currency: "USD", nanos, unvalued: {measurements, tokens, by_reason},
  not_yet_valued_hours}`. It values positive measurements at the published USD
  API rates in force at each call, independently of recorded charge basis. For a
  provider that charges more in certain hours, the time of the call decides, as it
  does for recorded charges
  ([price windows](data-model.md#price-windows)). A call whose hours aren't known
  counts under `no_rate`. A price added to history changes list value only for
  calls at times that price covers.
  Exact token line values are summed before one half-even rounding to nanodollars.
  Unit-billed measurements are valued per measurement, as they would be charged.
  Unusable positive measurements each count once under `no_rate`, `refused`,
  `non_usd`, `missing_model` or `valuation_error`. `missing_model` covers every
  call the catalog cannot be asked about: one without a model, or with a model
  but no provider, for which recorded pricing says `missing_catalog_identity`.
  Such a call never holds its hour back. `tokens` counts their token
  quantities. Zero quantities do not count as unvalued. Other valued measurements
  in the same call still contribute, except that a valuation error discards the
  entire call's partial valuation. `not_yet_valued_hours` counts distinct UTC
  hours whose valuation is not current, not missing rates already fetched and
  known to be absent. List value is therefore an at-least figure. Bundled usage
  above a context threshold has no per-call prompt size: its tokens are
  **valued at the base rate; the real cost may be higher**. The optional
  `base_rate_tier_untested_tokens` counter on `list_value` counts those tokens
  and is omitted when zero, on rows and totals. `tiered_bundle` is not an
  unvalued reason.

  `plan` names the active subscription fee record's provider, including for
  a hand-recorded plan. `plan_account` is that record's account or credential.
  Calls with charge basis `metered_api` are `api`. Other calls look up fee
  records by account first, or by paying credential when there is no account,
  preferring the resolved credential to the selected credential. No active
  record gives `none`;
  more than one active record gives `pool_conflict`, still valued but never a
  fee weight. Those labels have null `plan_account`. `account_unknown` is no
  longer used. A plan with multiple quota pools still has one membership
  and its fee is counted once. Unlike the multiplier, hourly grouping uses
  fee records rather than vault plan history. Both dimensions work
  in `grouping` and `where`, including null filters. When grouping or filtering
  by either dimension, unbuilt or stale valuation hours retain recorded spend
  under `plan: "pending"`, `plan_account: null`. Otherwise their recorded rows
  are unchanged and their hours count in `not_yet_valued_hours`. A summary-dirty
  hour uses the same per-call valuer and membership resolver as the builder;
  an unfetched rate timeline leaves that hour pending. Calendar seams use the
  same bounded per-call path. These figures never change recorded spend,
  `total_nanos` or `metered_nanos`.

  Rows with USD or no recorded currency additionally carry `deduced`:
  `{currency: "USD", nanos, pending_days}`. It is recorded spend plus the row's
  exact share of USD subscription fees, rounded once half-even. Fees come only
  from account/credential plan records, prorated over UTC calendar days of the
  plan's month or year and over partial-day membership. Each record spreads
  its fee over its own calls' list value. Without positive weight the fee
  stays unspread; it is not allocated to calls lacking a matching record.
  Day denominators always cover the whole UTC day, unfiltered; row numerators
  cover only matching calls. A day is pending if it has not ended or an hour
  holding the record's calls is not current;
  pending fees are neither spread nor unspread. `pending_days` counts distinct
  pending UTC days touching the row. A dirty summary is never a built valuation
  hour even when its live row can be valued. While an hour awaits valuation,
  non-metered NULL-account summary cells without a retained resolved payer
  conservatively defer a fee spread if a credential plan could
  match. This can delay a spread until the builder reaches the hour, but cannot
  assign a fee to the wrong calls.

  Summed row `deduced` nanos match the USD total within one nanodollar per
  independently rounded row (the day rows before folding for `range`). The
  exception is a USD fee share assigned to a call whose recorded currency is
  neither USD nor null: only the USD total counts that share.

  Only the USD currency total carries `deduced` and the fee diagnostics:
  `deduced_unspread_nanos`, `deduced_non_usd_plans`, `deduced_conflict_plans`.
  Unspread fees are prorated to the report window's overlap with the plan's
  active part of each UTC day and rounded once. A filter on `plan` or
  `plan_account` restricts them to matching records; a filter on any other dimension omits
  `deduced_unspread_nanos`. Non-USD plans contribute no fee and count in
  `deduced_non_usd_plans`; records mapping to multiple pools count in
  `deduced_conflict_plans` and their USD fees go directly to unspread. Totals
  aggregate exact values and distinct pending hours/days across rows before
  rounding. Non-USD and null-currency totals carry `list_value` only. When USD
  fees exist but no USD calls match, an additional USD total has zero recorded
  spend and exposes those fees; no such entry is added without USD fees.
  With explicit dates, the fee window is the widened report window. Without
  dates, it starts at the first calendar bucket holding any dated summary hour
  and ends at the end of the bucket holding `now_ms`; with no dated hours it
  covers just that current bucket. Plans before the ledger's first bucket do
  not contribute, but fee days after its last call still do. If the ledger's
  first bucket is after the current bucket, the fee window is empty; recorded
  spend and list value are still returned. Tests:
  `report_surface_plan_grouping_filters_and_unfiltered_fee_weights`,
  `report_surface_pending_hours_preserve_recorded_spend_and_distinct_counts`,
  `report_surface_dirty_fallback_matches_built_across_five_timezones`,
  `report_surface_existing_members_are_byte_identical`,
  `report_surface_range_free_fees_cover_empty_ledger_and_days_after_last_call`,
  `report_surface_currency_totals_expose_fees_once_and_do_not_add_empty_usd`,
  `report_surface_bundle_counter_is_served_in_rows_and_totals`.

  For `computers: "fleet"`, the reply adds the [fleet entries](#fleet-reads).
  Each included entry carries `totals` (counts, quantities, `total_nanos`,
  `metered_nanos` and list value by currency), `ingest_freshness`, and
  `data_through_ms` when known (the end of its latest current summary hour,
  regardless of the report's bounds or filters). The running hour has no summary
  yet, so this can be an hour back although the figures have its calls. Deduced cost and fee diagnostics
  are not included in per-computer totals. A token count or unit quantity that only
  some computers state is the sum of theirs, and `unknown_quantities` counts the
  calls that didn't state it, as in the report of one computer (test:
  `report_fleet_adds_exact_value_and_what_only_one_computer_states`). Top-level `ingest_freshness` still
  describes this computer. The fleet adds counts, quantities, recorded spend
  and attribution coverage from the included computers, and sums exact
  list-value numerators before rounding. Per-computer list values round
  separately and can differ from the fleet sum by up to one nanounit per
  computer per currency. The same bucket, grouping and currency coalesce
  into one row before rounding; `range` folds the coalesced day rows.

  Unlike a single combined ledger, each computer matches its own calls
  against its own plan book, even when those books differ within the same day.
  The asker then reconciles overlapping records for the same sign-in and
  spreads each resolved plan's fee across the included computers' matched
  weights. A hand plan can shadow a vault plan; different vault terms are
  treated as a plan change. A sign-in and person have one subscription, so all their
  calls of a day share its fee: if a computer's own record doesn't count on that day,
  its calls go to the plan that does, first to one with the same price (test:
  `fleet_fees_the_computer_that_was_off_shares_every_days_fee`). For conflicting records involving a hand plan,
  only the canonical fee for the day counts, as unspread, and the conflict is
  reported in `deduced_conflict_plans`. A pool-day with a non-current hour
  holding pool calls on any included computer is pending for the fleet.
  Fee days are UTC even when the report buckets use another time zone. Without
  bounds, the fee window spans the included computers' fee windows, including
  days between them. Fleet Runs reads do not include plan-fee figures.

  An invalid `computers` value (including null) is `malformed`.
  A fleet request can also be refused `fleet_unavailable` or `not_permitted`
  as described under [Fleet reads](#fleet-reads).
- `spend.subscription.report` keeps `rows`, `coverage` and `ingest_freshness`.
  `rows` lists account plans only. The additive `credential_rows` lists covered
  usage of credential-keyed plans as `{provider, credential_ref,
  period_start_ms, period_end_ms, plan_cost_nanos, covered_events,
  covered_measurements, quantities}`, and the additive
  `coverage.events_covered_by_credential` counts the account-less events those
  plans cover. Such events are not counted in `coverage.events_unpriced`;
  `coverage.events_without_account` counts dated CortexKit events with no
  account. Only CortexKit calls count in coverage, covered events, covered
  measurements and quantities. A period with only unmanaged covered calls still
  has its row and fee, with zero counts and empty quantities; a period with no
  covered calls still has no row. In an hour where a plan or billing period
  changes, only the calls of the logins it affects are read from the ledger rather than the hourly
  summary (see [Rebuilding and reading](data-model.md#rebuilding-and-reading)).
  Tests: `vault_key_only_plan_covers_past_calls_by_paying_credential` and
  `credential_plan_boundaries_still_reduce_only_the_matching_seam_hours`.
  It adds optional diagnostic members; the request remains `{}`, so the params
  schema stays at version 2. `unpriced_plans` lists `{plan_key, provider,
  plan_tier, accounts}` for exact vault keys without a usable sourced price.
  `provider` and `plan_tier` retain the vault's raw spelling, and `accounts`
  contains account IDs, or vault record IDs for credential-keyed plans. The
  owner of the price catalog (the fusiform module) reads this list to find
  tiers that still need a sourced price. `unknown_plans` lists
  records without exactly one provider and a tier, with a null `plan_key`.
  `hand_vault_differences` lists `{provider, account_id, ledger_plan, vault_plan}`;
  the hand-recorded ledger interval is never changed by the vault.
  `vault_record_differences` lists disagreements between records sharing an
  account, with `provider`, `account_id`, `records`, `winning_plan` and
  `ambiguous`. The latest effective observation wins; equal-time disagreements
  have no winner and cannot change the ledger. Records include `credential_id`,
  `provider`, `account_id`, `plan_tier`, `plan_key`, `source`,
  `effective_from_ms` and `observed_at_ms`. `chatgpt_account_mismatches` lists
  `{credential_id, account_id, account_refs}` where subscription calls attributed
  to that OpenAI credential carry a different account reference. It is read from
  the hourly summaries, after a start, a plan change and once a day.
  `invalid_plan_tier_since`, omitted when empty, lists `{credential_id, reason}`
  for ignored `plan_tier_since_ms` values in the latest successful listing.
  Reasons are `not_non_negative_integer` or `after_observed_at`; affected rows
  still use the observed timestamp, or the first observation when it is absent.
  `vault_read_status` is `{status: "not_read" | "available" | "unavailable"}`,
  with a safe `reason` on failures; it is process-local and resets on restart.
  `plan_price_status` is `available` or `unavailable`, independently of the vault
  read. A failed vault read changes no recorded plans or history. Tests:
  `vault_hand_plan_is_untouched_and_difference_is_reported`,
  `vault_unpriced_raw_tier_is_reported_and_later_price_records_plan` and
  `vault_shared_account_uses_latest_record_without_tick_order_churn`.
- `spend.workclass.report`: `rows`, `producers`. Counts CortexKit calls only,
  with no origin parameter.
- `spend.ledger.coverage`: `set_aside_by_source`, `skipped_local_by_source`, `events_total`,
  `events_unpriced`, `events_undated`, `zero_measurement_events`,
  `unpriced_events_by_reason`, `unpriced_measurements_by_reason`,
  `broca_segment_usage_mismatches`, `ingest_freshness`, `rate_staleness`, `capacity`. Test:
  `open_coverage_report_does_not_stall_an_ingest_commit`.
  `skipped_local_by_source` is always a map of producer keys to counts of local
  work acknowledged without spend events; it is empty when no work was skipped.
  Test: `media_skipped_local_coverage_is_live_on_base_and_hourly_paths`.
  `broca_segment_usage_mismatches` counts marked BROCA segments for which any
  reported usage quantity differs from the sum of attempt shares naming the
  segment. The refresher checks a bounded batch per tick and waits until a
  segment has been in the ledger for more than an hour, giving its attempts
  time to arrive. It records each differing role and unit once; an unreported
  quantity is distinct from zero. A segment that starts to differ is also logged
  as a warning, because spending may be missing. This is a consistency check, not
  a pricing input. Tests: `a_total_that_differs_from_its_calls_is_logged_once`,
  `broca_late_attempt_reconciles_current_mismatch_without_erasing_evidence`.
  `catalog_trust` is present only while something waits for the Model Catalog's
  trust. `deferred_basis_calls` counts recorded calls whose charge basis is still
  to be decided. `waiting`, absent once the catalog is usable, holds the `reason`
  (`catalog_withdrawn`, `catalog_trust_unreadable` or
  `catalog_first_release_pending`) and, for a withdrawal, `since_ms` if known. The
  health metric `catalogTrust` is the same `waiting` object. See
  [catalog trust](data-model.md#catalog-trust).
  Optional `thalamus_payer` reports lifetime counts of distinct identities:
  `transcript_calls_without_payer` (timeout or queue overflow), `late_payer_rows`,
  `unmatched_main_rows`, `set_aside_payer_rows`, `owner_disagreements` (the owner
  Thalamus's roots file declares for a session differing from the owner on its
  payer session row) and `cache_split_mismatches`
  (well-formed main cache-write splits that disagree with one another or do not
  match a transcript cache-write total). These counters include explicit
  zeroes when payer coverage is present. Replays do not increase them.
  Its additive `waiting_calls_by_reader` map reports current process-local queue
  lengths by reader source key, including explicit zero after a queue drains.
  A restart clears these gauges until readers replay their transcripts; it does
  not clear the lifetime counts. Tests:
  `payer_coverage_counts_exceptions_once_and_reports_live_waits`,
  `thalamus_payer_coverage_is_live_on_base_and_hourly_paths`.
- `spend.charge.explain`: `event`, `measurements`, `adjustments`,
  `transition`. For Model Runner, Thalamus, Codex and Claude Code calls with a
  recorded non-standard mode, `mode_source` is `served` when a served speed or
  tier was reported and `requested` otherwise. A Codex call's mode is always
  `requested` and a Claude Code call's always `served`, because that is what
  their session files state. The additive `mode` member names that recorded level.
  For example, an unreported `flex` request shows `mode_source: "requested"`
  and `mode: "flex"` even though its charges use standard rates. If there is no
  non-standard mode, both members are omitted. A call priced from the base of
  its `<base>-<mode>` model name shows that mode as `requested`.
  A call with recorded credit evidence also has `plan_credit`. It contains
  `paid_credits: true` when routing selected paid credit and
  `provider_paid_credits: true` or `false` when the provider explicitly answered
  for the call. Absent markers are omitted. `payer_is_estimated` is true exactly
  when the provider answer is absent; a balance does not confirm the payer.
  A charge priced by the Model Catalog's credit billing rule has
  `catalog_entry.credit_billing`: the rule's `provider_id`, `auth_method` and
  `established_at_ms`, and `price_is_estimated`, which is true or false. The two
  estimates are independent.
  A Voice and Media call without vendor end-of-call totals, or a failed or
  cancelled job with known gaps in reported usage, shows `event.incomplete: true`.
  The Tracker declares `media-usage-incomplete/v1` to receive the job flag.
  Older readers could have acknowledged a job without it, so absence does not
  prove that the vendor reported everything. Reported counts
  are priced as given and may understate the total; missing counts are not estimated.
  Each measurement supplies `role` and `unit`; its charges are
  identified by `pricing_generation` within that measurement. A measurement
  based on an estimated count carries `estimated: true` beside `measurement` and `charges`.
  There is no `charge_id` field. `supersedes` is the predecessor's pricing generation (null
  for an original), not an integer storage key. Event IDs are unchanged and no
  local keys are served. Refusals: `malformed` (empty `event_id`), `not_found`.
- `spend.reconcile`: `statement`, `lines`, `summary`. Each line shows the last
  match attempt that was written for it, also when the computer's clock was set
  back between two imports; `attempted_at_ms` is the time that attempt recorded.
  Refusals: `malformed`, `statement_not_found`; a store failure is `store_error`.
- `spend.multiplier.report` is served to local apps and to paired phones and
  desktop apps through Callosum. Migration 68 introduced per-pool observations.
  For each quota provider, `latest` shows the
  unsuperseded, unretired pool rows of its newest recorded day, one per
  `(quota_provider, plan, pool_id)`. An empty day yields no rows for that
  provider. An unmeasured row still appears; `latest` does not fall back to
  an older day. `last_eligible`, when available, gives the newest eligible,
  unsuperseded head for the same provider, plan and pool as `{day,
  interval_end_ms, multiplier, fee_multiplier}`. This value can come from
  before migration 68, but those rows never appear in `latest` themselves.
  When a provider replaces a plan's limit, the new pool has no eligible head for
  some days. If its `pool_scope` is `all`, `last_eligible` then holds the newest
  eligible `all` head of a pool of the same plan that is no longer in `latest`,
  and an additional `pool_id` names that pool. It can come from a row without
  `outside_hours`, which can read too low.
  `series` shows unsuperseded, unretired rows with `interval_end_ms` in
  `[from_ms, to_ms)`. Historical rows appear there only for keys without pool
  observations since migration 68. Refusal: `invalid_range` (`from_ms`
  negative or not before `to_ms`).

  Omitting `view` serves this full diagnostic, unchanged, for every caller
  (local apps, paired phones and desktops, flow routes and bus callers).
  Passing `view: "table"` selects the Plans table view. It returns the same
  top-level object `{latest, series}` with exactly the same heads, ranges,
  order, legacy-key filtering and retirement and supersession filtering as
  the full report — `latest` still comes from each provider's newest recorded
  day and is independent of `from_ms` and `to_ms`, and `series` still holds
  daily points of pools that have no head in `latest`. Each row is projected
  to an exact member set:
  - `latest` rows carry `quota_provider`, `plan`, `window_pool_key`,
    `pool_scope`, `pool_models`, `window_minutes`, `fee_paid_nanos`,
    `fee_multiplier`, `multiplier`, `low_resolution` and `eligibility_reasons`.
  - `series` rows carry `quota_provider`, `plan`, `window_pool_key`,
    `pool_scope`, `observation_day` and `fee_multiplier`.

  Values, units, precision and nulls are identical to the corresponding
  member of the full row: `low_resolution` is a boolean, `fee_paid_nanos` is
  integer nanos, the multipliers are numbers or null without rounding, and
  `pool_models` is the same array or null. Table rows never carry
  `last_eligible`, `pool_id` or account evidence, and `window_pool_key` keeps
  its stored spelling. `series` keeps the full report's order by
  `(interval_end_ms, quota_provider, plan, window_pool_key)` even though
  `interval_end_ms` is not in a table row. The table is read by selecting only
  its columns, without decoding account evidence or building `last_eligible`,
  so 9 `latest` heads and 244 `series` points fit under 60 KB on the wire.

  The advertised params schema stays closed with required `from_ms` and
  `to_ms` and advertises `view` as an optional `{"enum": ["table"]}` member.
  Explicit `"view": null`, `view: "full"` or any other view name, a non-string
  `view` and any unknown field are refused `malformed` under both the decoder
  and the schema. `invalid_range` is unchanged. Synthetic request and reply
  vectors live in
  `crates/astrocyte-module/test-vectors/plans-table-v1/`. Tests:
  `plans_table_view_decoder_and_schema_parity`,
  `plans_table_live_dispatch_matches_full_projection` and
  `plans_table_vectors_pin_real_dispatch_and_checksums`.

  `pool_id` is insula's slot name (`primary`, `secondary`, `tertiary`) or
  the raw ID of an extra window, not its stored `window_pool_key`. A historical
  row can have a null `pool_id` if its stored key has no stable identity.
  `pool_scope` is `all`, `subset`, or `unknown` when there is no single stated
  scope; it is null on historical rows. `catalog_provider` is the catalog
  provider the readings agree on, or null; it is distinct from the insula
  `quota_provider`. `pool_models` is the served subset list as `provider/model`
  IDs, or null when there is no list. `pool_models_at_ms` is the day-ending
  `plan.prices` lookup instant for a subset, even if its list is missing;
  otherwise it is null. `pool_member_models` records raw IDs admitted through
  suffix removal or alias resolution; it is null if `pool_models` is null.
  `window_minutes` is the newest positive duration (the larger duration if
  readings share that instant). Named and extra windows for the same login
  and pool ID are treated as one pool.

  Reasons `scope_unstated`, `scope_changed`, `window_changed`,
  `pool_list_missing` and `pool_reading_conflict` mark rows whose ratios are
  null and whose `routing_eligible` is false. Their zero token counts, `api_nanos`,
  `subscription_nanos`, `fee_paid_nanos`, `delta_percent`, quality shares and
  usage and login counts, and empty usage and login diagnostics are
  placeholders, not measured zero usage. `pool_reading_conflict` means readings
  for the same instant disagree between aliases of the same pool. It does not
  suppress other pools. `merged_workspace` marks a row of a plan whose only
  readings mix several people, see below. `window_tie` also has null ratios and
  is ineligible, but its other measurements are computed normally. A recompute
  uses `pool_retired` to supersede a pool that dropped out of that day. Retirement
  heads are not served in `latest`, `series`, `last_eligible`, pace or the bus.

  Rows retain `routing_eligible`, `eligibility_reasons`, `clean_hours_share`,
  `saturated_share`, `gap_share`, `unpriced_share`, `unconfigured_accounts`,
  `source_backlog`, `unattributed_event_share`,
  `zero_measurement_events`, `missing_quantity_events` and the derived
  `unknown_quantity_measurements` count. Missing-quantity and no-measurement
  usage exclude account-hours; neither their counts nor their share independently
  veto a row. Retained sample adequacy and stability govern eligibility.
  Saturation keeps its separate veto. Quality shares are fractions of the
  login-hours under consideration for the row's plan and pool; unpriced
  diagnostics also include excluded hours. Historical rows retain their old
  values, including a null plan on older rows pooled across plans.
  `fee_api_nanos` is the `fee_multiplier` numerator: API list value of the
  pool's calls in every hour of the interval, where `api_nanos` covers clean
  hours only. It has no per-model split, and it's omitted on rows recorded
  before it was stored, which never means zero. The bus copy of each row
  carries it too.
  `outside_hours` is the number of login-hours that aren't clean only because a
  call of the pool's provider named neither an account nor a sign-in, for example
  one from Claude Code in a terminal. It says why a plan that is also used outside
  CortexKit has too few clean hours. These hours count in `unpriced_share` too. A
  row recorded before this was checked omits it, which doesn't mean zero. The bus
  copy carries it too. See
  [calls that name nobody](subscription-multiplier.md#calls-that-name-nobody).
  `api_nanos_by_model[].rates` may include an optional `conditional` map for
  complete token condition sets, including lifetime-only rows and combined
  lifetime, mode and context-tier rows. Its keys are rate keys with selectors
  sorted by name. It is omitted when empty; older rows decode with an empty map.
  A supported billing rule is stored at its role and condition as
  `{"state":"billed_as","key":"rate.output"}` for reasoning, or with `rate.input`
  (including its named context-tier key) for cache writes.
  For a provider that charges more in certain hours, `rates` includes an optional
  `windows` member: the catalog's `provider` and `model` whose rates these are, the
  dated `definitions` of the hours as the Model Catalog serves them, with empty
  evidence and a `review_by_ms` of 0, and the `rates` inside them by rate key. It is
  omitted for every other provider and on rows recorded before this member existed, whose values
  use base rates at all hours. `spend.multiplier.pace` values calls from these stored
  rates.
  `stability_diagnostics` adds the recorded day-block bootstrap interval/width,
  active-day count, held-out-day six-hour RMSE/R² and resampling parameters;
  older rows without calibration inputs return null there. Adequacy uses clean
  hours/points, active days and interval width, not a clean-, gap- or unknown-share floor.

  While quota arrives per person for an account that several people share, such
  as a ChatGPT workspace, each person is a login of their own. Their entries in
  `accounts_included` and `accounts_excluded` have the same `account_ref` and
  the member `person_id`; no other entry has it. When the Credential Vault
  states several people for an account whose quota arrives for the account as a
  whole, the counter mixes theirs and is left out: `accounts_excluded` then has
  `{"account_ref": …, "reason": "merged_workspace"}`, without the figures that
  other excluded entries carry, in every row of the plan. It changes neither the
  figures nor the eligibility of the plan's other logins.

  Daily measurement uses the other computers' usage where this computer has
  readings and a measurable pool. Quota movement still comes from this
  computer alone. If a required computer is missing or has pending inputs,
  or discovery failed transiently, measurement waits until the catch-up
  deadline. After the deadline it measures using only computers whose inputs
  are complete. On measurable pools, `source_backlog` then lists each missing
  computer as `computer:<box id>` or a transient discovery failure as
  `computer:discovery`. These rows are routing-ineligible, just like rows with
  a local source backlog. The refresher can replace them when the inputs are
  resolved within its seven-day look-back. A day that waits only on other
  computers is tried again after a minute, doubling up to ten minutes, not on
  every refresher pass. A retry waits for the other computers before reading
  local calls. With no fleet or with Connected Devices switched off (see
  [Fleet reads](#fleet-reads)), measurement uses local calls without a computer
  backlog. A `not_shared` or `older_build` peer does not delay a measurement;
  diagnostic pools do not gain computer backlog entries.
- `spend.multiplier.pace`: hourly usage by producer and work class, valued at
  the selected head's recorded rates without a catalog call. Optional `plan`
  and `pool` select a plan key and a `pool_id`. Candidates are eligible,
  unsuperseded pool heads ending in `[to_ms − 2 days, to_ms]`; historical and
  retirement rows do not qualify. Without `plan`, candidates spanning more
  than one plan refuse `plan_required`. Without `pool`, candidates in the
  selected plan spanning more than one pool refuse `pool_required`. A pool
  can qualify even if it is absent from the provider's newest day. The newest
  candidate of the selected plan and pool supplies the estimate; the reply
  names `plan` and `pool_id` and sets `routing_eligible: true`.

  Pace counts calls with charge basis `subscription_included` or `unknown`
  only when the login held the selected plan at the time of the call. Calls
  marked `metered_api` do not count. An `all` pool includes every qualifying
  call. A `subset` pool includes only raw `provider/model` IDs in the head's
  `pool_models` or `pool_member_models`.
  Pace cannot resolve new aliases or strip suffixes offline: a raw ID that
  only matches by such a step must already be in `pool_member_models`.
  Other refusals: `unknown_quota_provider` (no observation since migration
  68), `no_multiplier_observation` (no eligible candidate for the selection),
  `invalid_range` and `range_too_large` (over 192 aligned hours).

Absent values are `null` or omitted, never zero. A total that cannot be
priced is reported with its unpriced population, not as a smaller number.

### 4.1 Cache diagnostics

`usage.cache.sessions`, `usage.cache.steps` and `usage.steps.read` return
CortexKit usage by default (`"origin": "cortexkit"`). To see only outside usage,
send `"origin": "unmanaged"`. For example:

```json
{"origin":"unmanaged","harness":"pi","session":"example-chat","limit":50}
```

This example reads a page of one chat with `usage.cache.steps` or `usage.steps.read`.
Omit `session` to list Pi chats with `usage.cache.sessions`. Keep the same origin
when paging. To switch, start a new read without a cursor. An app can run both
inside and outside CortexKit: a file alone does not tell which one it was.
An unknown origin or a null value is refused as `malformed`.
An earlier step counts toward the next step's verdict only within the same
origin. For a chat that has both, see the [step examples](../crates/astrocyte-module/test-vectors/usage-step-origin-v1/README.md).

The two `usage.cache` operations show how much of each chat's prompt the model
reused from its cache and flag steps where that amount dropped unexpectedly.
The harnesses are `antigravity` and the producers whose events are one
model step each: `claude-code`, `codex`, `gemini`, `kimi`, `omp`, `opencode` and
`pi`. `usage.cache.steps` also serves `broca`, the chats on Model Runner. Calls
that a harness makes beside the chat are recorded under its producer too, but they
are no steps: neither operation serves them, nor do they count in a verdict. They
are the summaries OpenCode 2 asks a model for, Pi's compactions, branch summaries
and `cache_warm` requests, Oh My Pi's `model_usage` entries, such as titles, the
calls Kimi Code makes outside a turn, and those made inside a Claude Code response.

Antigravity keeps no transcript. Its steps are the `main` requests recorded from
the [payer records](thalamus-payer-records-contract.md) of third-party harnesses,
which the ledger holds under the producer `thalamus-harness`. That producer also
records Antigravity's title and compaction requests and requests of other
harnesses. None of those is served as a step or counts in a verdict. A request
split into one call per model has no single call to serve and is left out;
Antigravity reports none. Calls recorded before Antigravity was served are
served too. Synthetic replies of all four step reads for one Antigravity chat are in
`crates/astrocyte-module/test-vectors/usage-cache-steps-antigravity-v1/`.

A step of a chat on Model Runner is one recorded provider attempt with an
`attempt_id`. Without this ID its usage still counts, but there is no step
reference to show in the cache history. An attempt
split into one call per model has no single call to serve and is left out. Calls
recorded before attempts were (November 2026) are sums of whole runs. They are no
steps, count in no verdict and are not counted in `undated_steps`. Only the history
serves these attempts: the live feed gets Model Runner's rows from its step events,
which hold more, and `usage.cache.sessions` does not list its chats. Tests:
`only_whole_attempts_of_model_runner_are_steps`,
`recorded_model_runner_steps_agree_with_their_live_rows`,
`recorded_model_runner_attempts_leave_the_feed_and_the_memory_alone`.

A request that fails to decode is refused `malformed`, as everywhere
else. A request that decodes is refused with one of these codes:

| Code | Condition |
|---|---|
| `invalid_request` | `limit` is 0, `session` is empty, or `since_ms` is negative. For `usage.cache.steps` also: `before_cursor` is not the cursor of a step with a time in this harness's session, or it is used together with `after_cursor`. |
| `unknown_harness` | The operation does not serve `harness`. `usage.cache.sessions` refuses `broca`. |
| `range_too_large` | `limit` is above its maximum, or `since_ms` is more than 7 days before now. |

`usage.cache.steps` returns up to `limit` steps of one session (default 200,
maximum 1,000): the newest ones, oldest first. With `after_cursor`, only the
steps of that window whose cursor is greater are returned. The reply has
`harness`, `session`, `steps`, `earlier_steps` (whether the session has older
steps than the window) and `undated_steps` (steps without a time, which are
not placed on the timeline).

With `before_cursor`, the window is the newest `limit` steps that come before the
step with that cursor, in the order of the timeline: by time, and by recording order
for steps with the same time. To read a chat back to its start, an app passes the
`cursor` of the first step it has, for as long as `earlier_steps` is true. A step has the
same values on every page, because its verdict comes from the whole session. A step
recorded late can take a place in a page that was already read; the live feed announces it.
Test: `pages_joined_together_equal_one_read_of_the_whole_chat`. A chat on Model Runner in
three pages, one of Oh My Pi in two, and the refusals are in
`crates/astrocyte-module/test-vectors/usage-cache-steps-history-v1/`.

Use `"view":"bars"` for the same window and cursors in small form. Each step
is a version 2 summary bar with the history `cursor` and without the feed's
`source` and `order`. The reply keeps the same `harness`, `session`,
`earlier_steps` and `undated_steps`. `origin`, `limit`, `after_cursor` and
`before_cursor` work the same way. An unknown view is refused `malformed`.

Without `view`, each step has these fields:

- `cursor`, the durable cache-step cursor. It increases across harness
  events, survives restarts and is never reused.
  A late step can have a greater cursor than a step that happened after it.
- `step_ref`, the harness's own id for the step, and `occurred_at_ms`. For
  Antigravity, `step_ref` is the payer record's `attempt_id`, and
  `occurred_at_ms` is when the record was written, at the end of the request.
  For `broca`, `step_ref` is the `attempt_id`, a random id per provider attempt
  that is also the `step_ref` of the live row (section 4.2), and `occurred_at_ms`
  is when the attempt was sent.
- `run_id`, the step's recorded turn, not its job or billing group. It is
  resolved from the ledger on each read and omitted when no turn link exists,
  including for steps read only from local harness files outside a runner.
  For a Model Runner step it is the recorded run.
- `service_tier_applied`, the service level requested for the step, and
  `service_tier_served`, the level its reply was served at, resolved from the
  ledger on each read. The same rules as in section 4.2 apply. Only Claude Code
  and Model Runner steps can have `service_tier_served`; no other harness reports
  it. For Model Runner it can be `standard` where the live row has none.
- `input`, `cache_read`, `cache_write`, `output` and `reasoning`, each omitted
  when the reader did not store it. `cache_write` sums every cache lifetime
  the harness reports.
- `estimated` lists the host-harness step counters marked as estimated in the ledger
  and is omitted when none of the served counters are estimated.
- `output` includes reasoning, the fleet convention: `reasoning` is a
  breakdown inside `output`. The ledger stores the two disjoint, and a served
  row adds them: `output` is the stored output plus the stored reasoning when
  both are present, the stored output when reasoning is absent, and omitted
  when no output was stored. A count is never made up from reasoning alone.
  Some recorded Model Runner outputs still include their reasoning. It is counted once,
  by the rule that prices those calls, and such an output is omitted when it is smaller
  than its reasoning.
  Test: `served_output_includes_reasoning_on_both_reads`.
- `provider`, `model`, `finish` and `context_limit`. `finish` comes from
  OpenCode's `finish`, Pi's `stopReason`, or the stored stop reason of Claude
  Code and Oh My Pi. For Antigravity it is the request's outcome: `completed`,
  `cut` or `failed`. For Model Runner, whose attempts are recorded without a finish
  reason, it is how the attempt ended: `completed`, `cancelled`, `cut` when some
  content had arrived, or `failed`. `context_limit` comes from Codex. It is omitted for
  Model Runner; the live row has it.
- `request_body_len` is optional and is not populated by the current readers. On a prompt drop,
  `request_size` is present when both adjacent steps report body lengths:
  `smaller` when the current body is shorter, otherwise `not_smaller`.
- `prompt`, which is input plus cache read plus cache write. It is 0 for a
  request that failed or was cancelled before any count was reported.
- `retention`, `verdict` and `prompt_dropped`. `retention` is served
  unrounded: a non-negative number that may exceed 1 when a step reads more cache
  than expected, except for a response of several turns (see below).
- `cause`, omitted when there is no stored explanation. This is the feed's
  persisted rewrite cause, looked up by `(harness, step_ref)`, not a guess
  computed from ledger rows. The cause is kept forever, including after its
  evidence and live feed row expire.
- `account_ref`, `warm_up`, `view_version`, `tools_digest`, `system_digest`,
  `signed_floor`, `started_at_ms`, `finished_at_ms`, `cache_ttl_ms` and
  `cache_implicit` are the feed's event-only rewrite evidence, with the same
  meanings as in section 4.2. They are read by `(harness, step_ref)` for 30 days
  from when the step first reached the feed, independently of the live feed's
  one-day window. Each member is omitted when unknown or expired, never
  defaulted. A retained `view_changed` cause therefore includes `view_version`
  while that evidence is kept, but can outlive it.

The verdict is one of `cold_start`, `stable`, `warning`, `bust`, `full_bust`
and `unknown`. It is computed over the whole session in time order, so a
step's verdict does not depend on the page size. The rules are the Magic
Context dashboard's:

- A step without a stored cache read is `unknown`. It is also never the
  baseline the next step is compared with, and neither is a step whose `prompt`
  is 0.
- In a session where no step ever read a positive number of cached tokens,
  every step is `unknown`. Codex is the exception.
- The session's first step is `cold_start`.
- Otherwise, the step is compared with the last earlier step that reported its
  cache and has a prompt. When there is none, or that step read zero, the verdict is `stable`
  with no `retention`. Otherwise, `expected` is that step's cache read plus its
  growth, which is its cache write when positive and otherwise its uncached
  input. `retention` is this step's cache read divided by `expected`.
- For Codex, `retention` is the cache read divided by the step's own `prompt`,
  which includes the cache write if Codex reports one, as it does for calls paid
  with an API key. When `prompt` is zero, the verdict is `unknown`. Test:
  `implicit_cache_verdicts_count_written_tokens_as_not_read`.
- A Claude Code response in which the model asked for advice and then went on has
  several turns, and its counts add them up, the shared prompt once for each. They
  stay as billed, but they are no measure for the next step: that one is `stable`
  with no `retention`, and its `prompt_dropped` is false. If it reads nothing
  although the response read something, it is `full_bust` as usual. The response
  itself is compared with the step before it, and its `retention` is at most 1.
- A cache read of zero is `full_bust`. Otherwise, a `retention` of at least
  0.95 is `stable`, at least 0.80 is `warning`, and anything lower is `bust`.
- `prompt_dropped` is true when `prompt` is at least 15,000 tokens smaller than
  that earlier step's prompt. It is never true when `prompt` is 0: a request
  without a prompt was not answered, so there is nothing to compare.

The serving side keeps the newest 1,000 CortexKit steps of up to 200 sessions
active in the last 24 hours in memory. It loads them right after a start and adds each
commit's new steps after the commit. A request it can answer exactly is answered
from memory. Any other request is answered from the store, including every request
before the steps are loaded, with `before_cursor`, for `broca` or for unmanaged
usage. Both build the reply the same way. Tests:
`drained_standalone_pi_steps_are_served_from_the_store`,
`managed_pi_file_drains_keep_memory_and_cache_history_in_agreement`,
`store_steps_are_the_same_whatever_the_window`,
`prefix_cache_verdicts_cover_every_band_and_edge`,
`a_step_of_several_turns_is_no_measure_for_the_next_one`,
`the_step_after_a_response_of_several_turns_is_no_false_alarm`.

The memory window is distinct from storage retention. Recorded steps are kept
indefinitely, Model Runner's attempts included.

Sample replies, published for a client to pin its decoder against, live in
`crates/astrocyte-module/test-vectors/usage-cache-steps-v1/`, with the request
that produced each one. The step `cursor` is the cache-step cursor, a
different cursor space from the live feed's `cN` cursors: it numbers recorded
steps in their own order, so two rows with the same number in a cache read and
a feed read are not the same step. To join a session's history with
the live feed, an app matches rows by (`harness`, `step_ref`) and replaces its
stored copy of a matched step with the newer row, and never compares a
cache-step cursor with a feed cursor.

`usage.cache.sessions` returns `since_ms` (default: 24 hours ago) and
`sessions`, the harness sessions with a step at or after `since_ms`, most
recently active first. There are at most `limit` sessions (default 50, maximum
200), optionally for one `harness`. Each session has these fields:

- `harness` and `session`.
- `project_root`, from the newest step in the window that has one.
- `steps`, the number of steps in the window.
- `hit_ratio`, which is the cache reads divided by the sum of input, cache
  read and cache write. Only steps that report their cache count, and the
  field is omitted when there are none.
- `busts`, the number of steps whose verdict is `bust` or `full_bust`.
- `last_activity_ms`.
- `context_limit`, the newest positive context limit in the window.

It is always read from the store. Test:
`sessions_report_hit_ratio_busts_limit_and_activity`.

### 4.2 Live step feed (contract v1)

Apps follow cache diagnostics with a subscription that says new steps exist
and a paged read that returns them. They can start with a summary. Apps talk
only to astrocyte. Astrocyte combines the steps it reads from harness files
with the `step.finished.v1` events agent runners publish on the bus. A step a
runner announces is in the feed within seconds; billing still comes only from
the durable reads.

**Who may call.** The daemon-attested principal at route bind decides:
`Principal::Direct` (local apps on the same computer) and `reserved:callosum`
with the person's phone or desktop as the device label (`fed-phone:<fingerprint>`
or `fed-app:<fingerprint>`). Every other
principal is refused `not_permitted`, simulators (`fed-sim:`) and other
computers (`fed-computer:`) included.

Astrocyte declares `usage.cache.steps`, `usage.steps.read`, `usage.steps.context` and
`usage.steps.subscribe` to Callosum for paired phones and desktop apps, and
`usage.cache.sessions`, `usage.steps.summary`, `usage.steps.hosts` and
`usage.speed.read` for paired desktop apps only.
The summary requires access to `usage.steps.read` on the same device. The Analytics operations
in the same `phone_operations` declaration are `spend.report`,
`spend.quota.history`, `spend.multiplier.report`, `usage.runs.list`,
`usage.runs.rows`, `usage.runs.detail` and the `usage.runs.subscribe` watch.
Callosum lets paired phones and desktop apps call each of these without a
grant step. The device's access list has a switch for each, on by default.
If the reply exceeds Callosum's relay body limit, Callosum refuses it with
`fed_body_too_large` instead of truncating it.
The separate `spending-figures` share is for other computers' Spending Trackers,
not those app or phone routes.

**Cursors** are opaque strings. They are ordered by astrocyte's commits, are
stable across restarts and are never reused. Apps pass them back and never
parse or compare them. Each start of Astrocyte lifts them to the clock, and with them
the cursors of `usage.cache.steps` and `spend.limits.events` and the `revision` of
the Runs reads. So a ledger that came back from a backup gives none a second time.
Test: `a_restored_ledger_gives_no_number_a_second_time`.

**Order rule for apps.** Subscribe first and hold the notices, read history
with `usage.steps.read`, then read again from the read's `through`. After a
reconnect, read once more a few seconds later: a step that has just finished
can take a few seconds to be committed.

#### `usage.steps.subscribe`

The request is `{}` or `{"harness": "pi", "session": "session-id"}`.
Notices contain only a cursor. They cover both origins. Choose the origin when reading rows.
`harness` and `session` are optional, but must come together; one alone is
refused `invalid_request`. Unknown members are refused `malformed`.

Each notice is one StreamData frame:

```json
{"through": "c1824004"}
```

`through` is the newest committed cursor. Notices are coalesced: at most four
a second, and a notice may cover many steps or none that the caller may see.
With a session filter, a notice is sent only when a row whose own `harness`
and `session` match exactly is appended. Its `through` is the feed-wide cursor
committed with that row; later unrelated rows do not advance it, so it may be
older than the feed's newest cursor. A caller reads `after` its own last cursor
with the same filter, so this changes nothing it needs. Without a filter,
notices are unchanged.

| How it ends | Meaning |
|---|---|
| StreamEnd | Astrocyte is stopping or the route closed. Subscribe again. |
| Error `lagged`, detail `{"through": "<last notified cursor>"}` | The subscriber fell behind its queue bound. Subscribe again and read from the last cursor it holds. |
| Caller's Cancel | Ended by the caller. The caller may still receive Error `cancelled` (the daemon may drop it) and treats it as the normal end. |

Opening refusals: `not_permitted`, `subscription_capacity` (the shared limit of 16
open step and Runs subscriptions), `draining` (astrocyte is stopping), `malformed`, and
`invalid_request` (only one filter member was supplied).

#### `usage.steps.summary`

`usage-steps-summary/v1` means the Tracker implements `usage.steps.summary`,
`usage.steps.hosts` and the compact changes view below. It does not grant
access. A relay can hide an operation or omit the list of capabilities.
Do not retry a refusal as a request for all steps.

`usage-steps-summary/v2` adds version 2 bars to `usage.steps.summary` and
the changes view of `usage.steps.read`, and the `bars` view to
`usage.cache.steps`. It does not change who can call any of them.

At startup, ask once per computer for the current chats. Subscribe first.
Send `sessions` as a list of distinct nonempty session IDs, at most 200, and
optionally `limit` (steps per chat, 1–1,000, default 50). The product of
the two bounds may not exceed 10,000. The normal reply size limit applies.
An empty list returns the feed position without any chats.

`through` is the feed cursor from the same snapshot. `newest_ms`, absent on
an empty feed, is the latest occurrence time in the retained CortexKit feed,
including other sessions. Each entry of `sessions` in request order gives
`session` and the most recent `steps`, oldest first. These are positive prompts
within a day of `newest_ms`. The newest row per harness and step reference
wins before filtering. Across harnesses a file beats a runner for the same
reference, then the later first arrival wins. `occurred_at_ms` orders steps;
`order` (first feed cursor as an integer) breaks ties. Each step also gives
`harness`, `step_ref`, `source`, `prompt`, `verdict`, and `cache_read` and
`estimated` when available. `latest` gives the newest positive step's harness
and occurrence time, with the latest known model and provider together, before
combining references across harnesses. It is absent without a positive step.
`latest.order` breaks ties. If the model came from a different step,
`latest.model_at_ms` and `latest.model_order` identify its position.

Send `"version":2` to include these fields on each bar when known:

- `turn` is eight characters, the same in summary, changes and history for a
  recorded turn, without revealing its `run_id`. It is the first six bytes of
  SHA-256 over `astrocyte-turn-v1`, a zero byte and the `run_id`, encoded as
  URL-safe base64 without padding. A step without a recorded turn omits it.
- `service_tier_applied` and `service_tier_served` are the full row's values.
  Both are left out when the levels are standard or unknown. If either is
  nonstandard, the bar includes each level the full row has, even `standard`.
- `cause` is the full row's cache rewrite cause. `view_version` is included
  only for `cause:"view_changed"`, and only while the full row has it.

Omitting `version` or sending `1` keeps the original bars. Other numbers are
refused `invalid_request`; a non-number is `malformed`. Sample pages and
refusals are in `crates/astrocyte-module/test-vectors/usage-steps-summary-v2/`.

Two clocks can remove a bar:

- The Tracker keeps a row for 24 hours after committing it. `as_of_ms` is the
  Tracker's clock at the read. Refresh each chat at its `valid_until_ms`, even
  without a notice. Schedule from the difference, not from the device's clock.
- The chart covers a day ending at `newest_ms`. Refresh a chat when the start
  of that day passes its `oldest_ms`. These bounds include steps that affect
  a header or hide a competing bar. Empty chats omit both bounds.

At `newest_valid_until_ms` check the global clock again, even if the newest
step belongs to a chat off screen. If the cutoff moves backwards, the feed
becomes empty, or the Tracker's clock goes back, reload all selected chats.

Continue `usage.steps.read` from `through`, not from a notice or `order`.
Keep one position per computer. A partial refresh must not advance other
chats' positions. On an expired cursor, reload the selected chats. Use
`usage.cache.steps` for history; the summary is not a history page.

#### `usage.steps.context`

Open one chat with `{"harness":"pi","session":"session-id"}`. The default origin
is `cortexkit`; `unmanaged` selects only requests made outside CortexKit. The default page size is
200 steps. Set `limit` to an integer from 1 to 500. A paired phone or desktop
must have access to both `usage.cache.steps` and `usage.steps.read`.

The result names the `harness`, `session` and `origin`. It lists `steps` oldest
first within the newest page. Each step has a `step_ref`, `occurred_at_ms`,
`verdict`, `prompt` and `prompt_dropped`. It can also have `input`, `output`,
`cache_read`, `cache_write`, `estimated`, `retention`, `cause` and `view_version`.
A recorded step keeps its history `cursor`. A live step without a recorded
counterpart has none. A step that appears in both sources occurs only once.
`undated_steps` counts recorded steps without a time, outside the list.
If the newest step with a nonzero `prompt` precedes the opening page,
`latest_prompt` identifies it separately. Do not count it as a step on this page.

Subscribe for the pair before opening it. Every subsequent addition or
correction to the live feed has a cursor above the opening page's `through`.
Continue `usage.steps.read` after that position, even for an empty first page.
If `earlier_steps` is true, use `next` as `before` with the same pair and origin
to read older steps. That position is not a feed cursor. An older page must not
advance the live position or undo a newer change to the same `step_ref`.
On `cursor_expired`, start again with this chat only.

#### `usage.steps.hosts`

When opening one chat's detail, send `{"session":"session-id"}`. The session
must be a nonempty string. Optionally select `"origin":"unmanaged"`; the default
is `"cortexkit"`. Null, unknown members and other origin values are refused
`malformed`; an empty session is refused `invalid_request`.

```json
{"result":{"through":"c1824004","live":["broca","pi"],"history":["opencode","pi"]}}
```

`through` is the feed-wide cursor from the same read snapshot as both lists.
`live` lists the hosts with retained rows in `usage.steps.read` for this
session and origin, after newer rows have superseded older identities even
across sessions or origins. `history` lists the hosts with steps or undated
steps counted by `usage.cache.steps`. It includes steps that reported no
cache counts or had zero prompt tokens. Each list is present even when empty;
its distinct names are sorted case-sensitively and use the exact names served
by the pair reads (for example `opencode`, not `opencode2`). Fetch rows with
those same `session`, `harness` and `origin` values in the corresponding read.

This operation is not served to flows or exposed as a model tool. Paired
desktop apps need both `usage.steps.read` and `usage.cache.steps` to use it.

#### `usage.steps.read`

**Chart changes.** After a summary, send `{"view":"changes","after":"c4"}`.
This form follows all CortexKit chats. It accepts no `harness`, `session` or
`origin`. A `limit` bounds the number of feed entries examined, including
replaced and hidden ones. `rows` contains the changes in feed order with the
same fields as a summary bar, plus `session`, `committed_at_ms`, and the model
and provider when known. A zero prompt can invalidate an open detail but is
not a bar. `refresh` lists chats whose earlier rows can no longer be trusted,
for example when a step moves to another chat. Reload those that are open.
Do not drop an invalidation because the replacement is off screen.

Add `"version":2` for the same page with version 2 bar fields. If a later payer
record links an existing file step's billed call to its turn, the Tracker
announces the updated bar. An unknown view is refused `malformed`.

The first page supplies `through`, `as_of_ms` and the summary's global time
bounds if present. To finish that interval, send `after` from `next` and
`until` from the first page's `through`. Even a page with no rows can have
`next`. Stop only at `next:null`. A bounded page ends at the exact requested
`through`, omits the global bounds and does not reconstruct past states.
Keep the original bounds through the last page. Replace a chart row by its
harness and step reference; apply all pages before redrawing. The first
expiry of an incoming row is `committed_at_ms + 86,400,001`.

When a subset refresh returns a newer position, read from the previous
global position **until** the subset's position. Update the other charts only
in that interval, then resume all charts together. Invalidate affected detail
views throughout. Never compare cursor strings to decide which is newer.
For `cursor_expired`, start again from the selected summaries.

**Full steps.** Omit `view` and `until` to read complete rows.

The request is `{"after": "<cursor>", "limit": 200, "harness": "pi", "session": "session-id"}`.
All members are optional. `harness` and `session` must come together; one alone
is refused `invalid_request`. Full reads have no versions: sending `version`
is refused `invalid_request`. Unknown members are refused `malformed`.
Without `after`, the read starts at the oldest row the feed still holds. The
feed holds the rows committed in the last 24 hours. `limit` defaults to 200,
with a maximum of 1,000.
With a session filter, only rows whose own `harness` and `session` match exactly
are returned, still excluding superseded identities. `limit` bounds the rows
returned, not the unrelated rows between them. `through` remains the newest
cursor across the whole feed. `next` is the last returned row's cursor while
more matching rows exist up to `through`, and null when no matching rows remain.
A filtered page is never empty with a non-null `next`. Cursor expiry is unchanged.
The `origin` filter applies before the page limit, including on reads of one session.
An omitted `origin` selects only CortexKit steps.

Reply:

```json
{
  "rows": [
    {
      "cursor": "c1824003",
      "harness": "opencode",
      "source": "file",
      "step_ref": "msg_0a1b2c3d4e5f",
      "session": "ses_0a1b2c3d",
      "occurred_at_ms": 1792880000000,
      "provider": "anthropic",
      "model": "claude-sonnet-5",
      "input": 1200,
      "cache_read": 182000,
      "cache_write": 900,
      "output": 640,
      "reasoning": 120,
      "finish": "tool-calls",
      "prompt": 184100,
      "retention": 0.9912,
      "verdict": "stable",
      "prompt_dropped": false
    }
  ],
  "next": null,
  "through": "c1824004"
}
```

- `rows` are oldest first. `next` is the cursor to pass as `after` for the
  following page, or null when the reply reached `through`. `through` is the
  newest committed cursor.
- A row's identity is `harness` plus `step_ref`. When any field of a step
  changes (a runner-announced step recorded from its log, a finish reason that
  arrives late, or a verdict recomputed because an earlier step of its session
  arrived late), the whole row is sent again at a new cursor. The last row for
  an identity wins: apps replace, never append.

Runner rows are served: a row from a runner's `step.finished.v1` event takes
its identity from the event. When the event carries `harness_step_ref` (runner contract 14.3,
present for runners whose history is the host harness's own record),
`harness` is mapped through `cortexkit-usage-steps`' host table (`opencode2`
is served as `opencode`), and `step_ref` is `harness_step_ref`, so
astrocyte's later read of the harness store replaces the row. An unmapped
host is counted and dropped. Without `harness_step_ref`,
`harness` is the event's `runner` and `step_ref` is the event's `attempt_id`, a
random id per provider attempt. Retries reported as separate steps have their
own rows, matching astrocyte's read of that runner's durable step log. Refused
attempts listed in a step's `fallback` do not create separate runner rows. A
step with no durable record stays a live-only row with `source: "runner"`.

- `source` is `file` for a step astrocyte read from a harness store, a
  runner's durable log or Antigravity's payer records, and `runner` for a step known so far only from a
  runner's bus event.
- `harness` is `antigravity`, `claude-code`, `codex`, `gemini`, `kimi`, `omp`,
  `opencode`, `pi`, or the runner's module id (`broca`, `thalamus-harness`,
  `thalamus`).
- Required: `cursor`, `harness`, `source`, `step_ref`, `session`,
  `occurred_at_ms`, `prompt`, `verdict`, `prompt_dropped`. Steps without a time
  are not in the feed.
- Optional, omitted when unknown and never zero for unknown: `message_id`,
  `run_id`, `service_tier_applied`, `service_tier_served`, `provider`, `model`, `input`,
  `cache_read`, `cache_write`,
  `cache_write_5m`, `cache_write_1h`, `output`, `reasoning`, `estimated`, `finish`,
  `context_limit`, `request_body_len`, `retention`, `request_size`,
  `started_at_ms`, `finished_at_ms`, `account_ref`, `cache_ttl_ms`,
  `cache_implicit`, `cache_chain`, `warm_up`, `view_version`, `tools_digest`, `system_digest`,
  `signed_floor`, `cause`.
- `run_id` identifies the recorded turn, not its job or billing group. Runner
  rows keep the runner's key (a `run-sid-…` on Model Runner, a `run_…` on
  Thalamus hosts). File rows resolve their key from the ledger at read time,
  including rows already in the feed. A file row without a recorded link
  omits the member. If the file's stored link and an earlier runner row
  disagree, the file row uses the stored link.
- `service_tier_applied` is the level put on the request: `fast`, `ultrafast`,
  `priority`, `flex` or `spot`. It is left out for `standard`, for a recorded name
  outside that list, and when no level was recorded. `service_tier_served` is the
  level the provider stated in its reply, `standard` included. A provider's
  `default` is served as `standard`, and a name the contract doesn't list is kept
  as it is. It is left out when the provider stated none, and never filled from
  the applied level.
  On a Model Runner row both come from the recorded attempt whose id is the row's
  `step_ref`, so an earlier try or a refused attempt never supplies them. If the
  provider handed one request to several models, the served level is the one stated
  for the row's provider and model, and is left out if those shares disagree. The
  attempt's `served_speed` is not a served level. A file row's level is
  the mode recorded with its call. For Codex it comes from the session file and
  for a Thalamus host from the payer record, and it is the applied level. Claude
  Code states the speed of the reply, so its rows have the served level and no
  applied one. A Claude Code reply served at `standard` leaves the member out.
  Synthetic examples are in
  `crates/astrocyte-module/test-vectors/usage-steps-service-tier-v1/`.
- On a stopped step, `estimated` lists the counters the runner estimated; it is
  omitted when none are estimated, and unknown counters (including hidden
  reasoning the provider did not report) remain absent. A file row in the feed has
  the ledger's own marks, as in `usage.cache.steps`. It also keeps
  a runner's estimate if its counter is missing or matches the estimate, but never
  replaces a different recorded value or adds estimates to `usage.cache.steps`.
- `started_at_ms` and `finished_at_ms` are the event's request start and
  completion timestamps, not a reinterpretation of `occurred_at_ms`.
  `account_ref` is the runner contract's domain-separated SHA-256 reference to
  routing's admitted account and credential, never their raw ids.
  `cache_ttl_ms` is the shortest cache-breakpoint lifetime; `cache_implicit`
  is true for a cache whose lifetime cannot be proved and is never emitted
  false. `warm_up` marks a keep-warm request. Unknown is always omitted.
- `cache_chain` reports whether the runner extended the provider's server-side
  conversation chain: `{"continued": true}` or `{"continued": false}` with an
  optional `reason`. A reason matching `^[a-z0-9_]{1,64}$` is passed through
  verbatim; an invalid reason is omitted without losing `continued`. An absent
  chain report omits `cache_chain` and does not mean `continued: false`.
  A file row carries forward the step's newest cache-chain report from the feed,
  including on subsequent file-row revisions. If a runner reports the chain
  after a file row without one has arrived, the feed re-emits that file row with
  the report. A file row for a step no runner has reported a chain for omits the
  field. The report lives only in the 24-hour feed, not in durable step evidence
  or the ledger. Pinned file-row read samples are in
  `crates/astrocyte-module/test-vectors/usage-steps-cache-chain-v2/`;
  the runner-row read and subscribe samples are in
  `crates/astrocyte-module/test-vectors/usage-steps-cache-chain-v1/`.
- `view_version` is the applied compaction view (`last_prompt_view`), where
  zero means no applied view. `tools_digest` and `system_digest` are opaque
  runner-local visible-ASCII digests of provider inputs, ignoring cache
  markers. `signed_floor` is the stable entry id of the newest boundary before
  which the runner invalidates earlier signed reasoning after a prompt-prefix
  change, such as a changed tool definition.
  Event evidence is retained for 30 days from when the step first reached the
  feed and remains on the file row when a
  durable read replaces a runner row. It is never reconstructed from ledger
  rows, and repeated digests are interned rather than copied per feed emission.
- `cause` is computed by `cortexkit-usage-steps` for `warning`,
  `bust` and `full_bust`, in precedence order: `account_or_model_changed`,
  `cache_expired` (busts only), `tools_or_system_changed`, `view_changed`,
  `signed_floor_moved`, then `unexplained`. Missing facts skip comparisons.
  For expiry, Astrocyte checks the eight latest Thalamus keep-warms mirrored
  for the same harness and session with a recorded time between the previous
  step's finish and the current step's start, and uses the latest positive
  cache read as the last cache touch.
  The predecessor is the same harness/session's previous distinct step from
  the same runner, warm-ups included, ordered by request start (occurrence
  time when unknown), with first feed cursor breaking ties. Steps with no
  runner identity compare only with other such steps. Late steps and
  replacements also recompute the following step's cause. If late evidence
  changes a step's comparison runner or request start, the successor at its
  old position is rejudged as well. Changed explanations
  append a new feed row and notify subscribers through the existing cursor
  notices; subscriptions carry no row payload. Cause history is append-only
  and kept forever, independently of its evidence. `usage.cache.steps` serves
  the newest stored cause even after live feed retention expires; no cause
  means the member is omitted, not `unexplained` by default.

Synthetic samples for `usage.cache.steps` and `usage.steps.read` are pinned in
`crates/astrocyte-module/test-vectors/usage-cache-causes-v1/` with SHA256SUMS.
They cover every cause and a row without one. The strict llm-runner 0.9.6
step-event decoder accepts the optional `fallback` record; older pinned runner
events remain valid.
- `message_id` is a content-free message identifier: on a file row the host's
  own, on a runner row the one the runner serves for that message. It is
  present only when the host or runner has one and is never invented. Consumers join on `harness` plus
  `session` plus `message_id`, not on `message_id` alone: it is unique only
  within its session. `harness` plus `step_ref` remains the row identity;
  consumers must not parse `step_ref` to recover a message id, because its
  format is not promised. OpenCode 1 and 2 (including THALAMUS stores) use the
  message's `id`; Pi uses the assistant entry's `id`; Claude Code uses
  `message.id`; Gemini CLI uses the message's `id`; Kimi CLI uses
  `StatusUpdate.payload.message_id`. Codex has turn and response ids, Oh My Pi
  has entry and response ids, Kimi Code's lines have no id, and Goose is not on the feed, so none supplies a
  message id here. Pi operation entries are not messages and omit it too.
  A runner row carries the step event's `message_id` when the runner sends
  one: the id the runner serves for the assistant message the step's reply
  was placed in. A runner row without one omits it, and it is never derived
  from `step_ref` or `harness_step_ref`. A file row that replaces a runner row
  serves its own `message_id`, or none. Previously recorded
  rows are not backfilled; they remain without the member and age out of the
  24-hour feed.
- `output` includes `reasoning`, which is a breakdown inside it, as in
  section 4.1, and `cache_write` is the sum of every cache lifetime. `cache_write_5m` and
  `cache_write_1h` are present only when the source split them.
- `prompt`, `retention`, `verdict` (`cold_start`, `stable`, `warning`, `bust`,
  `full_bust`, `unknown`), `prompt_dropped` and `request_size` (`smaller`,
  `not_smaller`) follow the rules in section 4.1 exactly. They are computed
  over the step's whole session in time order. The thresholds 0.95 and 0.80
  and the 15,000-token prompt drop are part of this contract's version.
- Rows never carry prompt text, tool names or error text.

Refusals: `malformed` (undecodable, or an unknown member), `invalid_request`
(`limit` is 0, or `after` is not a cursor astrocyte issued), `range_too_large`
(`limit` above 1,000), `cursor_expired` (`after` is older than the feed holds, or
newer than its newest row because the ledger came back from a backup;
detail `{"through": "<newest cursor>"}`: reload per-session history with
`usage.cache.sessions` and `usage.cache.steps`, then read from `through`), and
`not_permitted`.

#### `usage.speed.read`

How fast CortexKit agents produce tokens: all of them together, and one answer of each
model. Outside usage never contributes. The read takes no parameters; an unknown member is refused `malformed`.
It is answered from memory, so it touches no database and waits for no write.
An app may ask every few seconds.

```json
{
  "as_of_ms": 1797950000000,
  "live": true,
  "windows": [
    {
      "window_ms": 60000,
      "covered_ms": 60000,
      "steps": 84,
      "steps_without_output": 1,
      "output_tokens": 81420,
      "tokens_per_second": 1357.0,
      "input_tokens": 9100000,
      "cached_input_tokens": 8900000,
      "models": [
        {"provider": "openai", "model": "gpt-6.2-sol", "service_tier": "ultrafast",
         "steps": 12, "output_tokens": 14000, "tokens_per_second": 233.3,
         "answer_tokens_per_second": 118.4, "answers_measured": 9}
      ]
    }
  ]
}
```

- `windows` always holds the last minute, five minutes and hour, in this order
  and with these members. The example shows only the first.
- `live` is true while Astrocyte receives runners' step events. Otherwise the
  figures would be too low, so nothing is covered then.
- `covered_ms` is how much of the window is known without a hole, counted back
  from `as_of_ms`. All other figures of the window count only that part, and
  `tokens_per_second` divides by it. With nothing covered it is absent. The
  covered time starts when Astrocyte attached to the runners' events. The time
  before that is covered too, as far back as the hour loaded at the start,
  once the Tracker has read each available store of Third-Party Harnesses
  (Claude Code, Pi, OpenCode and payer records) in a pass started after attachment.
  If none is available, coverage grows from attachment. After a long stop,
  the first minutes can still be filling in
  although they count as covered. If more than 200,000 steps fall into an hour, the oldest are
  dropped and `covered_ms` shrinks accordingly.
- One gap is not visible in `covered_ms`: a Model Runner step that ended while
  Astrocyte was not attached. No harness file holds it, so it is missing.
- A step counts whole at the moment it ended, never spread over its duration.
  It counts once, by its `harness` and `step_ref`, whether its event or its
  record arrives first. The recorded counts win, as in the step feed.
- A step without a runner event counts when it is recorded, if it happened
  less than two minutes earlier. An older one, and one from before the
  attachment, counts at its own time. So reading old history never raises the
  last minute, and steps missed during a stop fill the hour where they belong.
- `output_tokens` includes reasoning. `input_tokens` is the whole prompt, the
  step rows' `prompt`, and `cached_input_tokens` is their `cache_read`. An
  unreported count is not zero: a step without an output count is in `steps` and
  `steps_without_output`, one without a prompt adds to neither input figure, and
  one without a cache report adds to `input_tokens` only.
- Requests that only keep a cache alive (`warm_up`) are left out.
- `models` lists every model, by output tokens and then by name, so its rows add
  up to the window's totals. `provider` or `model` is absent when the step's
  record names none. `service_tier` splits a model's row when the level is known
  and isn't standard: the level the provider served if it stated one, otherwise
  the level asked for. A row without the member is standard or unknown. Runner
  events carry no level, so a step moves to its level's row once it is recorded.
- `answer_tokens_per_second` is how fast one answer is produced: the output of
  the row's answers divided by the time they took, as a ratio of sums. An
  answer's time runs from sending the request to the last content, so the wait
  for the first token is in it. That makes answers comparable whether or not
  their provider streams the reasoning, or the reply at all. Only answers of at
  least 300 output tokens with a positive time count, and stopped, failed and
  estimated steps don't. `answers_measured` is their number. With fewer than
  three, `answer_tokens_per_second` is absent.
- An answer's time is the event's `sent_to_last_content_ms`, or without it
  `finished_at_ms` minus `started_at_ms`. OpenCode steps (harness `opencode`) never
  use the second: OpenCode runs the tools inside the step, so a step's duration
  contains their time. They count only with `sent_to_last_content_ms`.
- `sent_to_last_content_ms` is not stored. Steps loaded at a start use their
  duration, and OpenCode steps loaded then are not measured. A step without a
  runner event has no time and is never measured.

The same callers as for the step feed may ask. Astrocyte offers the read to
paired desktop apps and not to phones (`phone_operations` audience `app`);
Connected Devices enforces that, because Astrocyte's own check does not tell a
phone's route from a desktop's. Refusals: `malformed` and `not_permitted`.
Synthetic samples are in `crates/astrocyte-module/test-vectors/usage-speed-v1/`.

#### How astrocyte serves the feed

- The feed is the `step_feed` table (see the [data model](data-model.md)).
  In each transaction that adds steps or changes a step's stored detail,
  astrocyte recomputes the served rows of each affected session, from the
  earliest changed step onward, and appends every row that differs from the
  newest row stored for its `harness` and `step_ref`. The rows and the steps
  commit together, and subscribers are told only once they have. If the append
  fails, the steps are recorded all the same and the next ledger commit, whatever it
  writes, appends the missing rows. A cursor is `c` followed by the row's feed position.
- A payer link recorded after its file row reached the feed can change the
  row's `run_id`. Astrocyte commits the link and a revision for the same
  `(harness, step_ref)` together, then notifies subscribers of the new feed
  cursor. This does not change the step's cache cursor. Synthetic examples are in
  `crates/astrocyte-module/test-vectors/usage-steps-turn-v1/`.
- A Model Runner attempt is usually recorded after its step was announced. The
  transaction that records it also appends a revision of the announced row with
  the attempt's service levels, and subscribers are told of the new feed cursor.
  Cache cursors don't change. A step that was standard throughout is not sent
  again, so a row without `service_tier_served` can still have been stated as
  `standard`. If the attempt was recorded first, the row has its
  levels when it is announced. Rows announced before Astrocyte served levels are
  not revised for attempts already recorded; they age out of the feed.
- A step that happened more than 24 hours before it is committed (a first
  read of old history) is not added to the feed; `usage.cache.steps` serves
  it. A row expires 24 hours after it was committed. From then on it is not
  served, and a read from a cursor before it is refused. Expired rows are
  deleted once a minute, up to 1,000 at a time, by the first commit that is due;
  after a full batch the next commit goes on. Both stop at the oldest live row,
  even when a backward wall-clock step made later cursors expire first.
- The first commit after astrocyte has registered with the daemon also appends the Antigravity steps of the last
  24 hours that have no `file` row, because calls recorded before their steps
  were served are behind the feed's position. Once they have their rows, this
  appends nothing.
- Runner rows come from the `step.finished.v1` events of the runners the bus
  naming table grants astrocyte; today those are `broca`, `thalamus-harness`
  and `thalamus`. Astrocyte follows each runner's own subject,
  `ck.<account>.live.<runner>.step.finished.v1`, with a plain subscription and
  no durable. The subscriptions share the quota reader's single
  ckbus credential and NATS connection, and they run whether or not insula is
  configured. A row is appended as soon as the event arrives, and subscribers
  are told once it is committed. Runner rows are display data only: nothing
  from an event reaches the spend ledger.
- A runner row's `prompt`, `retention`, `verdict`, `prompt_dropped` and
  `request_size` are computed by the same rules as a file row's, over the
  session's recorded steps and its other runner rows. When an event reports a
  refusal fallback, the row keeps the answering model and subtracts refused
  attempts from each token counter before computing prompt and cache diagnostics.
  A counter is omitted if the step or any refused attempt omits it. If the sum
  of refused attempts exceeds the step's counter, the row keeps the reported
  step value for that counter. A fallback without refused attempts
  (`cause: "round"`) leaves the counters unchanged. A runner's first positive
  cache read in a session can append corrected verdicts for earlier retained
  runner rows.
  An event doesn't say how many turns its counts add up, so a runner row that
  follows another runner row can show a `bust` that didn't happen, until the file
  row replaces the first one.
  `cache_write_5m` and `cache_write_1h` are sent only on runner rows.
  `output` includes `reasoning` unless the event says reasoning is outside it.
- When the feed's newest row for the identity is a file row, astrocyte drops
  the runner event, because the durable read is the step's record. When it is
  the same runner row, the event is a duplicate and is also dropped. A later
  file row for the same identity replaces a runner row. An event that does not
  decode, or whose subject names a different runner than its body, is counted
  and dropped. So is a step that finished more than 24 hours ago. If the bus is
  unavailable or refuses the subscription, astrocyte logs it once and retries,
  and no new runner rows arrive; runner rows already appended stay served
  until they expire. Quota events are not affected.
- The device label is the route's bind identity `harness`
  (`fed-phone:<fingerprint>` or `fed-app:<fingerprint>`), as Callosum stamps it; the principal must be
  `reserved:callosum` as well.
- A subscriber's queue holds 64 cursors. A subscriber whose notices are held
  up for longer than that ends `lagged`.
- The serve helper always answers a cancelled request; a cancelled
  subscription's last frame is the error `cancelled`, which the daemon may
  drop because the caller asked to stop.

Tests: `a_notice_is_sent_only_after_its_steps_commit`,
`nobody_is_told_of_steps_whose_commit_fails`,
`a_failed_feed_append_keeps_the_call_and_the_next_commit_makes_up_for_it`,
`expired_rows_are_deleted_once_a_minute_but_never_served`,
`reads_page_through_the_feed_in_commit_order`,
`a_verdict_changed_by_a_late_earlier_step_is_sent_again`,
`a_read_from_beyond_the_window_is_refused_cursor_expired`,
`the_feed_is_refused_to_simulators_computers_and_other_modules`,
`a_lagged_subscriber_releases_its_slot_while_the_sink_is_blocked`,
`a_drain_ends_every_step_subscription_before_goodbye`,
`each_runners_event_is_served_as_a_runner_row`,
`a_file_row_for_the_step_supersedes_the_runner_row`,
`a_runner_event_after_the_file_row_leaves_the_file_row_newest`,
`an_undecodable_event_is_counted_and_dropped`,
`a_runner_rows_verdict_matches_the_file_row_that_replaces_it`,
`a_runner_row_wakes_its_sessions_filtered_subscription`,
`bus_reader_without_insula_serves_runner_step_events`.

### 4.3 Read watermark (`log-read-watermark/v1`)

`watermark.get` tells a module how far astrocyte has durably read the logs
that module writes, so the module can erase logs that have been recorded.
Astrocyte declares the capability in the manifest's `capabilities.provides`.
The names and wire types are the `watermark` module of
`cortexkit-role-llm-runner` (0.7.1, contract §9.15).

- The request is `{}`; any member is refused `invalid_params`.
- Astrocyte answers for the principal the daemon attested when the route was
  bound, never for a module the request names. It forgets that principal when
  the route goes or the connection ends.
- A module principal maps to its session reader. Today the only row is
  `thalamus-harness` → `opencode-thalamus` (the
  [THALAMUS sessions contract](thalamus-opencode-sessions-contract.md) §4).
- Reply `{"watermark_ms": <u64>}`, the minimum of the stored `opencode-thalamus`
  and `thalamus-payer` pass watermarks, read in one snapshot on the
  read-only connection; `{"watermark_ms": null}` (present, not omitted)
  until both sources have committed a complete read pass since the module
  started. While it runs, the value goes back, or
  becomes null, only after the computer's clock was set back: a source whose last
  complete pass lies ahead of the clock has no watermark until its next one, and
  a full refresher tick deletes the stored row. Each payer pass uses
  its start minus 60 seconds and advances only after all mirror pages commit;
  a full pass that finds no payer store publishes the same safe empty-pass
  watermark without creating a runtime row or changing health. Fast absent-store
  checks do not advance it. When `thalamus-payer` is excluded, its component is
  ignored and the session source's value is served alone.
  Health timestamps and waiting queues do not determine this value. See the
  [payer contract](thalamus-payer-records-contract.md) §4.
- Refusal `not_a_read_source`: the caller is not in that table (a local app's
  `Direct` principal, any other module), or `harness_ingest.exclude` names its
  source.

Tests: `watermark_get_answers_thalamus_harness_as_the_crate_vectors_pin`,
`watermark_get_refuses_every_caller_astrocyte_does_not_read`,
`watermark_get_refuses_thalamus_while_its_source_is_excluded`,
`the_bind_principal_is_forgotten_when_the_route_or_connection_goes`,
`manifest_provides_the_log_read_watermark_capability`.
The minimum and rollback rules are covered by
`watermark_requires_both_committed_passes_and_serves_the_lower_value`.
A clock that was set back is covered by
`watermark_is_null_while_a_mark_lies_ahead_of_the_clock`,
`a_full_tick_deletes_marks_ahead_of_the_clock`,
`a_session_that_ended_after_the_clock_was_set_back_is_not_released_unread` and
`payer_watermark_follows_a_complete_pass_after_the_clock_was_set_back`.
Absent, excluded and newly appearing payer stores are covered by
`payer_watermark_absent_store_full_pass_serves_session_progress_without_a_lane`,
`payer_watermark_excluded_source_serves_only_session_progress` and
`payer_watermark_store_appearing_after_absence_cannot_pass_its_uncommitted_first_row`.

### 4.4 Runs cost reads

These reads serve machine-wide costs of agent runs and jobs from the ledger,
never from client-side pricing. They share the live feed's admission
check: `Principal::Direct` and reserved `callosum` routes with a `fed-phone:`
or `fed-app:` identity harness. Every other caller is refused `not_permitted` before operation-specific parameters are decoded.
The Callosum declaration exposes all three Runs reads to paired phones and
desktop apps. List and detail can select the fleet; rows reads only this
computer.
Each reply is the response frame's `result`, read from one SQLite snapshot.

List, rows, detail and subscribe requests carry `v: 2`. A list, detail or
subscribe request without `v`, or with any other version, is refused
`invalid_request` with a message that names `v: 2`. Version 1 listed sessions,
runs and flows separately and is no longer served. Its published samples are no
longer in the current tree; they remain under the Git tags `usage-runs-v1` and
`usage-runs-subscribe-v1`. Test:
`runs_requests_without_version_two_are_refused_naming_it`.

The list has one row per execution: a job with its member runs, or one standalone
run. Keys are `{computer, kind, id}`. A job ID is `{job_kind, id}` with kind
`worker`, `seat` or `sidekick`; a run ID is `{runner:"broca", run_id}` or
`{runner:"thalamus", turn_id}`. `kind` is `job` or `run` respectively. The computer and
the ID text must hold a character that isn't white space. Test:
`run_key_schema_and_decoder_agree_on_blank_text`.

List and rows take the same half-open range (at most 31 days), optional
`include_unmanaged` (default false) and `where`. Filter fields are arrays:
`alfonso`, `project_id` and `workspace` accept names or `null` for unassigned;
`work` accepts `{workload, task?}`, and `runner` accepts `{runner, harness?}`.
`status` accepts `running`, `unknown`, `succeeded`, `failed`, `stopped` and
`completed_unclassified`. Entries in one array are ORed; different filters
are ANDed. Each execution has one attribution, but a task filter can match a
member. Earlier and unmanaged calls use each call's own attribution; status
and runner filters exclude both groups.

A row matches the range when its activity span overlaps the range or one of its
calls falls inside. Filters select whole executions, not a subset of their
members or calls. `range` counts only calls in the range; `whole` counts all
calls. `no_calls: true` and `covered_by_plan_calls` distinguish no calls and
covered calls from a recorded zero. Totals include `earlier_calls` by reason
and, only with `include_unmanaged: true`, `unmanaged` by harness. `totals.deduced`
excludes plan fees not allocated to any call; those fees are reported separately
in `totals.unspread_fees`. Unmanaged
calls are never turned into execution rows. A call is unmanaged if it lacks a
runner label and its producer is `claude-code`, `codex`, `opencode`, `opencode-v2`,
`pi`, `gemini`, `goose`, `omp` or `kimi`. This can include older Thalamus calls
recorded before runner labels existed.

`cost` is what is billed, as in [`spend.report`](#spending-and-other-reads): for
a key with a monthly allowance it is the recorded price less the free part of each
local day, with the same daily fractions. `totals` includes `allowance_credit
{currency: "USD", nanos}` when that free part is nonzero, with the meaning it has
in `spend.report`. For the same range and filters, `totals.cost` matches the
CortexKit report with unmanaged hidden, and the sum of both origins when unmanaged
is shown. Only CortexKit calls use allowances or receive plan fees. Totals and
`earlier_calls` round each key's day once, as the report does. A row and its
models keep exact sums and round once, so rows can differ from the totals by a
few nanos. `whole` uses the allowances of the
months its calls are in, and an undated call stays at its recorded price. `deduced`
is the billed cost plus the share of plan fees. `list_value` and the amounts of a
detail's items stay at full price. Tests:
`allowance_runs_and_earlier_calls_add_up_to_the_spend_report`,
`allowance_free_run_costs_nothing_and_deduces_nothing`,
`allowance_run_figures_are_rounded_once`,
`allowance_whole_run_uses_the_months_of_all_its_calls`.

A row is `running` from its start until its end is known. Silence doesn't end it: a
run can wait for an approval, a build or an account's reset for days, and both runners
report every end, also after a crash. If an end event never reaches the Tracker,
the end comes from elsewhere. For a Model Runner run it is the last segment of its usage, with
its `terminal_reason` and time. For a Thalamus turn it is a later turn of the same chat
that has ended; the row is then `completed_unclassified` without `ended_at_ms`, because
nothing says how or when. An end event that arrives later replaces both. A row is
`unknown` instead of `running` if it has no start event, while the Tracker isn't
current with the runners' events, and after a week without activity. A job follows its
own start and end facts in the same way. The lifecycle reader fetches and records
Thalamus turn start and end events. A standalone Thalamus turn with linked payer calls but no
start event has `start_source: "first_call"` and cannot be `running`.
An event set aside by the lifecycle reader is lost to the projection and is
visible only as a set-aside record.

The Thalamus `transcript` locator includes `host_session` and `host_harness`
only when both are available from the same payer row. `host_harness` is the
payer's exact harness string, not the Tracker's runner harness name. A job's
`transcript.runs` uses the same locator for each Thalamus member.

In a detail, each run's transcript locator can also carry `chat` (the
runner's `harness` and `session`), `system_mid`, `start_mid` and
`first_reply_mid`. A job's detail gives each member its own references.
`chat` identifies the chat to open, independently of the payer fields
`host_harness` and `host_session`. `system_mid` is the system entry placed
before the start, `start_mid` is the entry that began the run, and
`first_reply_mid` is the first stored assistant entry. Model
Runner gives the chat and start entries in its run-start event, with a
recorded session header as a fallback, and its first reply comes from the
stored replies in step and attempt order. Third-party harnesses give the
chat, start and first reply in their turn-end event. If several applicable
lifecycle events disagree on a reference, detail omits that reference.

A detail item can carry `reply_mid`, the stored assistant entry for that call.
Retries remain separate items; an attempt that did not store a reply has no
`reply_mid`. A file-read call can have a `reply_mid` even if its run has no
`chat` yet. Unrecorded references are omitted, not `null`, and are never
inferred from timestamps or taken from the live step feed.

List returns `{v, revision, rows, retired, next?, totals}`. A cursor binds the
range and filters, including `include_unmanaged`. The fixed sort pair keeps a
late start from moving a row. Paging never repeats a key or skips one that
existed when the walk began and kept matching through its end. Rows that stop
matching are absent from later pages. Keys that retired since the walk began
and are still retired appear as `{key, replaced_by}`. To discover newly added
rows above the cursor, read the first page again.

Rows refreshes at most 200 existing `keys` and returns
`{v, revision, rows, retired, left, totals}`. Replaced keys appear in `retired`
with their replacement even if it is filtered out. Unknown keys and keys no
longer matching (for example a run that succeeded while filtered to `running`)
appear in `left`. Totals always cover the entire filtered range, as on list.
A malformed key, more than 200 keys, an unsupported version or an unknown
status is `invalid_request`. A range over 31 days is `range_too_large`.

Detail returns `{v, row, items, next?}` for the whole execution. The optional
range adds `range` figures to the row and each model without filtering items.
Without a range those figures are omitted; `whole` is always present. Detail and
list default to 50 items and allow 1–200. Continue with the same key and range
on detail or the same range and filters on list; a mismatched cursor is
`invalid_request`. Detail refuses a key with no execution as `not_found`.

With `view: "summary"`, detail returns `{v: 2, row, whole_pricing}` instead of a
call page. The row is the same under the same selection; `whole_pricing` has
three nonnegative integer counts: `calls` (equal to `row.whole.calls`),
`unpriced_measurements` and `pending_measurements`. The last two count
measurements, not calls, across every detail page in the snapshot, including
undated calls and calls outside the requested range. Observed and other
unpriced measurements count as unpriced even when the quantity is zero;
covered and priced measurements do not count as gaps. Any other state counts
as pending. A call with no measurements adds no gaps. The row remains the
source of cost and currency figures.

Omit `view` for a normal page. `view` cannot be null or any value besides
`"summary"`. A summary request cannot include `limit` or `after`, even if null.
Only ask for the summary where `usage-runs-summary/v1` is supported; it still
uses the `usage.runs.detail` grant. When opening the calls, start a new normal
detail read at its first page. Do not combine counts from an earlier summary
with the row of a different snapshot or treat an incomplete page walk as
evidence that pricing is complete.

Items are `{step_ref | segment_ref, reply_mid?, occurred_at_ms, provider, model,
measurements}`, sorted oldest first, with undated (`occurred_at_ms: null`) items
first and stable ledger order for ties. Missing provider or model identity is
`null`. `step_ref` is the verbatim producer reference also used by the feed for
step-based harnesses. The `step_ref` of a call that a harness made beside the chat
starts with `compaction:` (OpenCode 2), `pi:operation:`, `omp:operation:` or
`kimi:operation:`, or ends with `:advisor:<n>` or `:compaction:<n>` after the
reference of a Claude Code response. It is in no feed. A BROCA attempt's
`step_ref` identifies the attempt share in the ledger, not its live feed step id.
Other BROCA items carry `segment_ref`, the fact id, instead: they cover a part of
the run, so clients must not divide their cost over feed calls.

Each measurement is `{role, unit, quantity, state, amount_nanos?, currency?,
reason?}`. `quantity` is `{units, exponent}` (the exact decimal ledger quantity),
or `null` when unreported. State is `priced`, `covered`, `unpriced` or `pending`.
Only priced measurements carry amount and currency, and only unpriced
measurements carry a reason from the ledger's closed set, including `no_rate`
(the catalog's row for the model has no such rate), `no_catalog_coverage` (the
catalog had no row for the model at the time of the call), `rate_tiered` (the prompt is unknown, or it is above a
context threshold and the event can sum up several requests; one request above a
threshold is priced at that tier), `rate_inherited`, and
`stated_zero_requires_policy` (the provider states the rate as zero and none of
its own token rates for the model is above zero). An observed measurement is
`unpriced` with reason `observed_only`. A billed measurement with no charge head
is `unpriced` with reason `charge_basis_unknown` if the event's basis is unknown,
and `pending` otherwise. No charge row supersedes the one shown, so repricing
replaces figures rather than adding historical charges. Stored roles are
disjoint: `reasoning` is not part of `output` here, while token figures on rows
and totals count it in `output`, as the feed does.

List and detail accept `computers`. With `"fleet"`, both add the
[fleet entries](#fleet-reads) and can refuse `fleet_unavailable` or
`not_permitted` as described there. An invalid `computers` value (including
null) is `invalid_request`. `usage.runs.rows` and `usage.runs.subscribe` do not
have fleet forms.

Fleet list merges executions in descending start, kind and ID order, breaking
equal sort tuples by ascending box ID. Its opaque cursor binds the request
and fixes participants on page one. A computer that fails later is excluded
for the rest of the walk with its reason and page-one name. Newly discovered
computers are not added until a new walk. Whole-range totals and retirements
still include computers whose rows have been exhausted, while they are available.
The top-level `revision` is this computer's; each included entry carries the
computer's own `revision` on that page. Excluded entries omit `revision`, and
list entries never carry `data_through_ms` or per-computer totals.

Fleet detail reads only the owner named by `key.computer`, even when it is this
computer. The other entries describe discovery alone, not a read on those
computers. An unknown owner is `not_found`; a known but unavailable owner is
`computer_unavailable` with its reason in the message. An available owner's
`not_found` or `invalid_request` passes through. Detail has no `revision`,
including in its entries, and no per-computer totals or `data_through_ms`.
The owner must return the requested view. A mismatched or incomplete reply,
including a summary whose call count disagrees with its row, is
`computer_unavailable`, not a zero-count summary.

In fleet list and detail, a key's allowance is shared by all computers, as in a
fleet `spend.report`; `rows` and a list or detail without `computers` count only
this computer's usage. When there is an allowance, both first ask every computer
for its usage. A computer that doesn't give it is left out of the list, and a
detail whose owner doesn't is `computer_unavailable`. Test:
`runs_leave_out_a_computer_that_does_not_give_its_allowance_usage`.

Fleet list and detail omit fee-derived figures and pending-fee markers from rows,
models and totals, including `fee_share`, `deduced` and `totals.unspread_fees`.
Use fleet `spend.report` or a supported `spend.overview` read for fee-derived
figures across computers.

See [usage-runs-v2.2](../crates/astrocyte-module/test-vectors/usage-runs-v2.2/README.md)
for exact replies with recorded costs, allocated fees and transcript locators,
[usage-runs-v2.5](../crates/astrocyte-module/test-vectors/usage-runs-v2.5/README.md)
for a key with a monthly allowance, on one computer and on several,
and [usage-runs-v2](../crates/astrocyte-module/test-vectors/usage-runs-v2/README.md)
for filter examples and matching row counts. See
[usage-runs-summary-v1](../crates/astrocyte-module/test-vectors/usage-runs-summary-v1/README.md)
for page and summary pairs and summary refusals. The directory names identify
sample sets; requests for all of them use `v: 2`.

#### `usage.runs.subscribe`

Each StreamData body is `{cursor, revision}`. Lifecycle, attribution, membership
and status-tick changes to the execution revision send notices.
The cursor also advances when a committed call, a new or superseding
charge head (the current recorded price row for a measurement), a rebuilt
summary hour, a changed allowance of a key, or a later list price, plan or
attribution for recorded calls could change Runs reads. A replacement charge preserves the
earlier row and becomes the new head. The cursor is a change
token, not a paging or durable resume cursor; a process restart can repeat a value.
On opening or reconnecting, read `usage.runs.list`, then re-read on each notice.
Notices are coalesced to at most one per two seconds per subscriber, and an idle
ledger sends nothing. No call or price evidence is carried by a notice.

Admission is exactly the Runs reads' admission: local apps and Callosum phone
and desktop routes, not flows. The watch shares the step watch's 16 subscription slots and
held-request pool. Opening refusals are `not_permitted`, `subscription_capacity`,
`draining`, `malformed` (unknown parameters), and `invalid_request` (unsupported
version, or none). Cancellation ends with the same
`cancelled` error as the step watch; route closure and module shutdown end the
stream. A slow subscriber receives the newest coalesced token rather than a
queue of intermediate tokens. See the [synthetic request and
notice](../crates/astrocyte-module/test-vectors/usage-runs-subscribe-v2/README.md).

### 4.5 Quota history (`spend.quota.history`)

A history of the insula quota readings astrocyte has recorded, read on the
read-only connection. It makes no provider request and estimates neither usage
nor spend. Local apps and Callosum's paired phone and desktop app routes can
request it. A route opened by an approved flow (§1) may not call it.

**Request:** `{from_ms, to_ms, grain, quota_providers?, computers?}`, for example
`{"from_ms":0,"to_ms":3600000,"grain":"hour","quota_providers":["claude"]}`.
`grain` is `hour` or `day`, in UTC. The range is widened outward to whole UTC
buckets, and readings are selected in that widened half-open range. The
widened range may span at most 31 days for `hour` (744 buckets) and 400 days
for `day`; a longer one, including an exactly-31-day hourly range that doesn't
start on the hour, refuses `range_too_large`. `from_ms >= to_ms` refuses
`invalid_range`. `quota_providers` selects quota-provider names: omitted or
`null` selects all, an unknown name selects nothing, and an empty list refuses
`invalid_filter`. Decoding is closed: a missing required member, an unknown
member, a wrong type or another grain refuses `malformed`.

**Reply:**

```json
{
  "windows": [
    {
      "quota_provider": "claude",
      "account": "synthetic-account",
      "credential": null,
      "pool": "primary",
      "window_minutes": 300,
      "buckets": [{"start_ms": 0, "used_percent_max": 142.0, "samples": 3}],
      "resets": [{"at_ms": 0, "from_percent": 197.0, "to_percent": 103.0}]
    }
  ],
  "earliest_sample_ms": -1
}
```

- One window per quota provider, account or credential, person and pool that
  has readings in the selected range. An account reading has `account` set and
  `credential: null`; an account-less reading has `account: null` and its
  recorded `credential`. Windows sort by quota provider, accounts before
  credentials, then identity, person and pool; buckets and resets are in time
  order.
- `person` is present only on a window of one person's allowance in an account
  that several people share. Such an account has one window per person and pool,
  all with the same `account`. A window of the account as a whole has no
  `person`. An account can have both in one range, when its quota source changed
  between the two forms. The two are never joined: readings before and after the
  other form are separate stretches, and the change between them is no reset. A
  client that ignores the member sees several windows with one account.
- `window_minutes` is the window length on the last selected reading, or
  `null` if it wasn't recorded. It can differ from earlier readings in the
  range.
- Each bucket has a UTC-aligned `start_ms`, the highest percent read in it
  (the raw percent when insula gave one, otherwise the normalized one, as the
  subscription multiplier reads them) and the number of readings. Percents can
  exceed 100. Buckets with no reading are omitted.
- A reset is the recorded reset time moving forward past the latest reset time
  seen so far by more than ten minutes, or half the window length if shorter,
  stamped at the later reading with the previous and current percents. A percent
  drop alone is not a reset, and a reading with no reset time cannot start a
  period. A cached reading whose reset time is older than the current period's
  by more than that tolerance is excluded from both buckets and resets. The
  most recent period observed before the range supplies the starting reset
  time, and the last accepted reading supplies the previous percent. Earlier
  readings add to no bucket.
- `earliest_sample_ms` is the first recorded reading among the selected
  providers, from either table and regardless of the range, or `null` if none.
  A provider with no reading in the range can set it without appearing in
  `windows`.

For `computers: "fleet"` the reply adds the [fleet entries](#fleet-reads).
Each included entry carries `data_through_ms` when known: its latest accepted
sample across all selected providers, regardless of the interval and even if
that provider has no window in range. Entries carry no per-computer totals or
revision. `earliest_sample_ms` is the minimum non-null value from included
computers. Account and person series match as on one computer. Key-only series
from different computers match only within the same quota provider and pool and
with the same valid key proof, even if their local credential names differ. A
proof qualifies only if every accepted reading in the widened interval carries
the same value. An absent, invalid or changed proof leaves the series local to
its computer; equal local credential names alone are not evidence of a match.
If the same proof identifies several local series in the same provider and pool
on one computer, every series in that group stays separate.

Readings are never added: for a matching series the entire window, buckets and
resets come from the computer with the latest accepted reading in the widened
interval. A tie goes to the lowest box ID. Each fleet window adds `computer`,
the source's box ID, as the last sort key. Neither key proofs nor display labels
are exposed in quota history. For `"this"` the response above is unchanged.
An invalid `computers` value (including null) is `malformed`; a fleet request
can also be refused `fleet_unavailable` or `not_permitted`.

Samples, generated through the real handler and pinned by test, are in
`crates/astrocyte-module/test-vectors/analytics-quota-history-v2/`. Tests:
`quota_history_buckets_raw_percent_predecessor_resets_and_credentials`,
`quota_history_refuses_invalid_ranges_and_empty_filters`.

### 4.6 `spend.share.read`

This is a single-hop, read-only operation from one computer's Spending Tracker
to another through Connected Devices. The manifest declares it as the only
operation in the `peer-sharing/v1` share `spending-figures`, labeled
“See this computer's spending figures for combined Analytics”. Paired computers
share it automatically, and the person can turn it off per computer. The route must have principal
`reserved:callosum`, a `fed-computer:` harness and a federated scope of peer
class `computer`. A flow or any other caller (including phone and paired-app
routes) is refused `not_permitted` before the params are decoded.

The manifest declares `scope-federated/v1` in `capabilities.provides`, because
the daemon passes Connected Devices' federated scope only to a module that
declares it. Every relayed route then carries a scope, whether it comes from a
phone, a paired desktop app or a paired computer. The Tracker reads only the
scope's `peer_class` from it. Phones and desktop apps keep the access their
principal and harness give them. A route from another computer, recognised by
peer class `computer` or by a `fed-computer:` harness (either one is enough),
may call only `spend.share.read`. Every other operation on such a route,
including reads, watches, `watermark.get` and writes, is refused
`not_permitted` before its params are decoded. Connected Devices' recorded
route binds are replayed against this rule from
`crates/astrocyte-module/tests/vectors/provider-route-binds-v1/` and
`crates/astrocyte-module/tests/vectors/fleet-share-relay-v1/`. Tests:
`provider_route_bind_samples_keep_devices_and_confine_the_computer`,
`share_relay_samples_admit_only_the_share_on_computer_binds`,
`one_computer_fact_confines_a_route_to_the_share`.

Params are a flat object: `{"v":1,"part":"<tag>",…}`. Each part is closed,
accepts no `computers`, and refuses explicit null for optional members. An
unknown member or wrong field type is `malformed`. An unsupported version or
unknown part tag is `malformed` with a message starting `share_part_unsupported`.
See the [share-read-v1 schema and request vectors](../crates/astrocyte-module/test-vectors/share-read-v1/README.md).
The [origin samples](../crates/astrocyte-module/test-vectors/analytics-origin-v1/README.md)
show the current requirements for `report` and `allowance_usage`.

| Part | Request fields besides `v` and `part` | Local reply |
|---|---|---|
| `report` | Public `spend.report` fields except `computers`, plus `now_ms`. `where.origin` is required. Only CortexKit shares accept optional `allowance`. | Report figures before plan fees, exact list-value numerators, the fee span and plan records. Manually entered plans include matching account aliases. Vault plans can include the `person` for the sign-in. The reply gives whole-day and row weights, the days when each plan's valuation is not current, fetch status, and `data_through_ms` and `first_recorded_ms` when known. |
| `first_recorded` | Required `origin` (`cortexkit` or `unmanaged`). | Both `origin` (echoed) and `first_recorded_ms` (signed integer or null if no dated call) are required. No peer fan-out. The caller excludes a reply with a missing field, invalid type or wrong origin as `error`. |
| `overview` | `now_ms`, `timezone`, `where` with explicit `origin`, `current` and `previous` windows, `grain`, `split` and `lists`. Optional `compare_grain` and, for CortexKit only, `allowance` as in `report`. | Local figures before plan fee allocation, from one snapshot without peer fan-out. The reply format is internal to Spending Tracker and may change. |
| `quota` | Public `spend.quota.history` fields except `computers`. | Quota windows, with the optional `person` of [4.5](#45-quota-history-spendquotahistory), their last accepted sample times, optional `same_key` for proved key-only windows, and `earliest_sample_ms` and `data_through_ms` when known. |
| `runs_list` | V2 list fields except `v`, `computers` and `after`, plus `now_ms`, optional `position`, `first_revision`, `figures_only` and `allowance`. | Page after the optional fleet order tuple `{sort_start_ms, kind, id, computer}`, with revision, retirements and exact totals. `figures_only: true` requests figures but no rows; omission means false. `first_revision` is the baseline from the first reply. |
| `runs_detail` | V2 detail fields except `v` and `computers`, plus `now_ms` and optional `allowance`. The summary view takes neither page member. | The requested local detail variant; a key owned by another computer is `not_found`. |
| `multiplier_hours` | `provider`, `interval_start_ms`, `interval_end_ms`, `snapshot_at_ms`, optional `cuts_ms`. | Local slices by account, payer, provider, model and UTC hour or cut, with a unique alias login when known, exact usage and fee figures, diagnostics, slice state (`dirty`, `pending`, `clean`) and the calls' caught-up time. |
| `allowance_usage` | `keys` (1–64 distinct `{credential, unit}` entries), `time_zone`, `from_ms`, `to_ms` (1–14 whole local months, end exclusive) and the top-level scalar `origin: "cortexkit"`. | An object keyed by credential, with per-local-date `["YYYY-MM-DD", usage]` pairs for CortexKit usage only. Usage is an exact decimal string in the requested unit (`usd` is nanos). Keys with no usage have an empty array. |
| `allowance_calendar` | `origin: "cortexkit"`, an IANA `time_zone`, and `spans` (1–16 sorted, nonoverlapping `{first, last}` month spans, inclusive). Only a single unbounded span may omit `first`. | `{periods:[{credential,first,last}]}`. Each interval is a maximal run of requested months with a positive locally recorded setting, even if its amount or unit changes. The reply contains neither setting amounts nor usage. |
| `allowance_evidence` | `origin: "cortexkit"`, an IANA `time_zone`, `first` and `last` (1–14 whole months, inclusive), and `credentials` (1–64 distinct, nonempty recorded references). | `{months:[{month,entries}]}`. Every requested month has one entry for every requested credential, including ones with no usage. |

The quota share's `same_key` is an opaque string of 32 lowercase hex digits.
Computers compare it exactly, without changing its case. Older replies and
windows without proof omit it; account and person windows never send it.

A report share without `where.origin` is refused with `malformed` and the
message `share read params: report requires where.origin`. Its sender has the
older version, so the refusal must not start with `share_part_unsupported`,
which the sender would take for an older peer. A peer that refuses `origin` in a
report share with `invalid_grouping` is unavailable with reason `older_build`.
There is no unfiltered retry. An unmanaged report does not
ask for allowance usage, and an unmanaged share with `allowance` is `malformed`
with the message `share read params: allowance is not allowed with unmanaged origin`.

For `overview`, each window has integer `from_ms`, `to_ms` and `compare_to_ms`.
The cutoff is inside its own interval (either endpoint is allowed). `grain` and
`compare_grain` accept `hour` or `day`. `split` accepts `model`, `alfonso`,
`parent_alfonso`, `workload`, `project_id`, `workspace`, `runner`, `harness`,
`provider`, `account`, `charge_basis`, `plan` or `project`. `lists` is an ordered
array of at most four distinct names from `model`, `alfonso`, `workload`,
`project_id`, `provider` and `harness`, excluding the split. `where.origin` must
be present as a one-element array containing `cortexkit` or `unmanaged`.
Missing or null origin is `malformed`; an empty array, `[null]`, an unknown
origin name or more than one origin is `invalid_filter`. For `unmanaged`, omit
`allowance`. For either origin, a null allowance is `malformed`.
The [Overview samples](../crates/astrocyte-module/test-vectors/spend-overview-v1/README.md)
include the schema for this part's request, but not its private reply.

For `allowance_calendar` and `allowance_evidence`, months are `YYYY-MM` with
years from `0001` through `9999`. Evidence entries have `credential` and `state`.
`unused` means no eligible metered call for that month; `missing` and `removed`
distinguish no applicable setting from an explicit removal on a computer that
made calls. An `active` entry also has decimal-string `amount`, `unit`, and
`days`, a sparse array of `["YYYY-MM-DD", quantity]` pairs in the shared zone.
Quantities are positive strings in the given unit, or integer nanos for `usd`.
An active entry can have no matching quantities and return `days: []`. The
caller uses a computer's evidence only if all its requested batches succeed.
A calendar with more than 4,096 intervals is refused with
`credit_history_too_large`. A reply that exceeds the frame limit, regardless
of interval count, uses `reply_too_large` with the exact encoded body size.

The four figure parts (`report`, `overview`, `runs_list`, `runs_detail`) keep
their ordinary reply shapes when there are no disputes. If there are disputes,
the asker adds `credit_conflicts:{time_zone,pairs}`. Each pair is
`[credential,"YYYY-MM"]`, ordered by credential bytes and then month. The
nonempty array is unique and contains at most 65,536 pairs. Any accompanying
`allowance` must use the same zone and cannot give a fraction to a disputed
pair. Unmanaged-only report and Overview shares refuse `credit_conflicts`;
`runs_list` may still include Unmanaged usage at its recorded cost, without
counting it as a witness.

Only a share that requests `credit_conflicts` gets the closed reply envelope
`{figures,credit_hits}`. `figures` keeps the part's ordinary format, and
`credit_hits` lists zero-based pair indices witnessed by the returned figures.
`runs_list` also requires `row_hits`, one hit array per candidate row in row
order; its `credit_hits` covers the range totals. Every hit array may be empty
and contains only unique, in-range integer indices. The same index may appear
in separate arrays. Neither the peer envelope nor the recorded references it
indexes go to apps.

When the plan records of all computers together name two or more people for one
account, each person's plan has its own fee. The same person's plans on several
computers are still one plan, and two people's different prices are not a plan
change. A record without a `person`, from an older version, takes the person of
an overlapping record with the same credential ID, and otherwise counts as a
copy of the plan that started first. When the records name at most one person,
the member changes nothing. It never appears in a reply to an app.

For CortexKit fleet reports and Runs, the asker uses its allowance history to ask
each computer for the whole months needed to price the selected rows. A computer
that doesn't answer is excluded, as it is after a failed report read: its rows
are left out and it is listed as unavailable. If an allowance share omits
`origin`, or names a value other than the scalar `"cortexkit"`, it is refused with
`malformed`. An older peer that refuses the field as
unknown is unavailable with reason `older_build`, without an unfiltered retry.
Only totals marked `managed_usage: true` count for a report or Runs when an answer
is missing, in the same current month and unit. A live answer replaces the synced
usage and counts even when the subsequent report read fails. For past months
only live answers count. From this usage the asker
computes the keyed, per-date fractions
and sends `allowance {time_zone, fractions}` with each `report`, `runs_list` and
`runs_detail` request. An older version refuses the member in a Runs request as
unknown, so as long as a key has an allowance, that computer is left out of the
fleet Runs reads as `older_build` until it is updated. The
sparse `fractions` object maps credential to local date to `[billed, total]`,
both exact integer strings. The callee applies those fractions only to its own
calls. A call whose key and date are not listed gets no credit. Unbounded fleet
reports ask for usage from the first month of known allowance history through
the current shared-zone month, and so do Runs reads, because only a run's own
computer knows how far its calls reach back. Future-month calls are still included, at list
price. Local reports use only their own usage over their actual range.

`now_ms` is the asker's valuation clock; live run status still uses the callee's
monotonic clock. For multiplier slices the callee resolves its own dated rates
at `snapshot_at_ms`; rates are not sent in the request. Calls of an unknown
payer that name neither an account nor a sign-in get one slice per hour or cut,
provider and model, with null `account` and `payer`, the state `dirty` and empty
figures. It is never `pending`. `nameless_included: true` in the reply says that
such calls were looked for. If one counted reply lacks it, the asker's rows omit
`outside_hours`. The asker takes the hour from every login of that
provider; an older version finds no login for the slice and ignores it. The provider
and the model are as recorded, and the asker translates them. A `multiplier_hours`
interval longer than 25 hours is `malformed` with the message "multiplier hours
cover at most one day". Unmanaged calls contribute neither quota value nor plan
charges. A corrected unmanaged call that names an account or sign-in does not
exclude its hour. The provider's quota reading may include the call, so the
multiplier can read low. Older peers can still include such corrections in their
multiplier slices, and the asker cannot detect that. Exact list-value, fee-weight
and multiplier numerators travel as decimal strings. The callee does not discover or contact other
computers, forward a request, or read an outbound catalog. A part that would
exceed the frame limit refuses `reply_too_large`.

### Spend limits

Astrocyte advertises `budget/v1`, `budget-media/v1`, `media-output-facts/v1`,
`budget-card-wait/v1`, `budget-unpriced/v1`, `budget-unpriced-extend/v1`, `budget-run-estimate/v1`,
`budget-strict-placement/v1`, `budget-run-approval/v1`, `budget-run-approval-placement/v1`,
`budget-release-unused/v1` and `budget-limits-known/v1`.

On routes that name `limits-known/v1`, every `allow` includes `limits`.
`none` means the Tracker has a complete settings view and no limit or rule
could apply to this kind of spending, including on another sign-in or project.
Otherwise the answer is `set`, including while settings are unknown. A retry
uses the current settings, even if it returns an earlier reservation. Other
decisions and routes omit this field. If the Tracker stops answering, a
caller that knows it is installed and enabled waits unless its last word for
this kind was `none`. A prior refusal or open approval still stands.
See [When the owner is absent or slow](https://docs.rs/crate/cortexkit-role-budget/0.1.21/source/CONTRACT.md).

Limits count current USD charges for
CortexKit `metered_api` calls and counted reservations. Subscription-included
and unmanaged calls do not count in newly computed totals. Periods follow `spend_limits.time_zone` or, when unset, the computer's
system time zone, including daylight saving.
For each scope and period, Astrocyte adds the latest known spend from other
computers whose period started at the same moment as the local one. The names
of the time zones aren't compared, because Madrid and Paris share their
midnight and some zones have two names. A different limits
fingerprint does not exclude spend; each computer enforces its own settings.
Each computer publishes its spend for every scope that has a limit there, and for
every other scope with priced, held or estimated spend this month, because another
computer can have a limit for it. A record is smaller than 64 KiB. If the other
scopes don't all fit, the ones with the least spend this month stay out. The
computer stays synced and logs one warning with their number. Only a record that
is too large without them isn't published. Tests:
`budget_fleet_limit_set_on_one_computer_counts_what_another_spent_on_it`,
`budget_fleet_full_record_leaves_out_the_smallest_scopes_without_a_limit`.
The last known totals survive a restart and a hub change. Loading saved totals
does not count as having synced with the hub. A new totals record with
`allowance_usage` marks it with `managed_usage: true`. Live limits still count
unmarked last-known totals until refreshed, even if they include an unmanaged
correction. Missing totals are not treated as zero.
When a ledger moves, its record can include `replaces`, a list of up to eight
earlier IDs with `computer` and `until_ms`. A reader leaves another computer's
record out of totals, computer lists and missing-allowance checks when its local
ledger or a record from a different computer names that ID and `until_ms` is
at least the record's `written_at_ms`. If the old computer publishes a record
with a later timestamp, it counts again. A computer's records never go back in
time: when its clock was set back, each new record is dated one millisecond after
the last one until the clock has caught up. Readers ignore a record older than
the one they hold. Records with no earlier IDs omit
`replaces`, and a reader skips malformed entries without dropping the record.
The computers can run different versions, so a Tracker ignores members and scope
kinds that it doesn't know in another computer's totals record or
`multiplier_hours` reply. A change that an older version must not read past
needs a new `v` in the record or the request. A record that can't be read never counts
as read, see [`stop`](#admission-release-and-withdrawal). Test:
`budget_fleet_record_from_a_newer_tracker_still_counts`.
Ordinary admission reads memory only. Fonso media admission also resolves
the project's current workspace from stored placement facts. Ledger rows remain
local; fleet spend reports exchange only the report and allowance figures above.
Only reserved module principals may call
`budget.verdict`, `budget.release` and `budget.withdraw`; apps and flows are refused
`not_permitted`. Bad budget params are refused `malformed`, with the bad
member in `detail.field`.

#### Admission, release and withdrawal

`budget.verdict` requires `request_id` (1–128 printable ASCII characters,
excluding space, unique on the computer), `kind` (`model`, `media`, `search`,
`connector` or `embedding`) and `est_cost_nanos`, which is left out only when the
spender can't know the price (see [below](#requests-without-an-estimate)). Money on this surface is
integer USD nanodollars, from 0 to 2^53 − 1. Optional strings are `agent_id`
(from the spender's daemon route stamp, not its caller's request body),
`project_id`, `credential_id` (the paying sign-in), `decision_id` (for
correlation), and `hold_id` (extend an existing hold under a new `request_id`).
When present, `max_cost_nanos` must be at least `est_cost_nanos`; the maximum
becomes the amount checked and reserved.

A spender can mark a placement `"est_covers":"run"` when its estimate and
maximum cover the whole run. The first request's marker stands while its hold
or card is open, or once a call has matched the hold. The marker is invalid without an
estimate, with `hold_id` or with `media`; an unrecognized value is also invalid.
These errors are `malformed` with `detail.field: "est_covers"`. Each step extends
the hold under a new `request_id`, without the marker. Without the capability,
routing sends a first-step estimate instead. For example, a routing placement
can send `{"request_id":"example-run","kind":"model","est_cost_nanos":8000000000,"est_covers":"run"}`;
its first step sends its own estimate with the returned `hold_id`.

Only AI Model Routing, attested by the daemon as the reserved module `striatum`,
may send `"strict_placement":true`. It applies to initial `model` placements,
priced or unpriced, with no `hold_id`. Among admitted callers, another reserved
module, a different value or kind, or use on an extension gets `malformed` with
`detail.field: "strict_placement"`. The same refusal applies if `run_id` is also
present. Omit the flag for ordinary retries, including the zero-cost hold lookup
under `budget-run-estimate/v1`.

The daemon-attested modules `broca` and `thalamus-harness` can name their own
run with `run_id` on a model request with `credential_id`. The run ID is opaque,
has 1–512 characters, contains no control characters and is not a hold ID.
Eligible priced model steps can receive an approval for one request or a
reusable approval for the same machine, runner, run, sign-in, owner and limit
period. To prove its claim, a retry repeats the original request ID, its run
ID and sign-in, and supplies every field saved with the proposal, including its
target when one was given. On a known hold, omitted Fonso and project come
from its owner. Reuse never overrides another limit or bypasses a new budget
check. The reply does not say whether a reusable approval was used.

Approving a run does not reserve the whole extra amount. Each step reserves
its own quote. The amount on the card limits both the increase above the
greater of the original total and the limit, and the part of this run's
increase that is still above the limit. Another job releasing a reservation
cannot give this run a second allowance. Without the full retry, the same
runner can claim only the original request, not permission for later steps.
Another step that needs the same open question gets `refuse`, not the first
step's card. An interrupted shutdown retires outstanding run approvals.

AI Model Routing can name the run that a hold is for with
`"run":{"runner":"broca","run_id":"example-run"}`, under `budget-run-approval-placement/v1`.
`runner` is the module ID of the runner as the daemon attested it to Routing, and
`run_id` is the runner's own ID. The hold and its card then belong to that run as if
its own step had asked: the card can offer to allow the run up to an amount, and
one approval covers the placement and the run's later steps. The steps are checked as
always, and nothing in them says where the approval came from.
Only `striatum` may send `run`, on a `model` request with `credential_id` that places
a hold. It never stands beside `hold_id`, `run_id` or `est_covers`. Anything else gets
`malformed` with `detail.field: "run"`. A runner other than `broca` or
`thalamus-harness` makes an ordinary request, as without `run`. A zero estimate
with `run` never asks a person anything and uses no approval: the hold is placed, and
the run joins it at its first step that costs something.

A repeat with `strict_placement` must name the same run, or it gets
`placement_mismatch`. An ordinary repeat keeps the first request's run. If it names
another run or none, it can claim the placement alone and gives no permission for
later steps. The runner that `run` names can look the placement up as before.

The approval ends when the hold is released before the run used it, whoever
releases it and also after the hold expired, because no runner reports the end of
a run that never started. Used means that a step extended the hold, or that a call was
matched to it. A hold that merely expires doesn't end the approval: the first
step doesn't ask, so it can still be running or be billed later. Otherwise the approval
ends like one that a step was given. An expired hold reserves nothing until it is
extended again. A step that asks for a new hold instead is therefore checked without
the unbilled cost of the expired one, against a run's approval as against a limit.
Runners extend the hold, and then the expired step and the new one both count. The example exchanges are in
[`budget-run-placement-v1`](../crates/astrocyte-module/test-vectors/budget-run-placement-v1/README.md).

- `{"decision":"allow"}` permits spend without a reservation. When a hold
  is placed or extended, the reply includes `hold_id` and `hold_expires_at_ms`.
- `{"decision":"wait","retry_after_ms":1000}` means earlier local spending
  cannot yet be checked. Only a route that names `spending-unsettled/v1` gets
  this answer. It places no hold, records no limit event and neither files
  nor uses an approval. A retry checks the request again, not a stored `wait`.
  The caller keeps the same request ID, key, model, quote and run. It waits
  at most 30 seconds from the first `wait`, less if its own deadline comes
  first. No reply or restart extends that deadline or grants permission.
  Only `allow` permits spending. An unanswered approval, a denial, a placement
  mismatch and `totals_unsynced` remain distinct. Test:
  `budget_unsettled_requires_this_routes_exact_declaration`.
- `{"decision":"placement_mismatch"}` means do not spend. Only a strict request
  can get this reply. It means the request ID belongs to an extension or Fonso
  media request, or the Tracker could not prove that the relevant saved terms
  cover the retry. The reply does not change or disclose the earlier placement
  or card. For example, after a strict model placement with
  `{"request_id":"example-strict","kind":"model","credential_id":"a","est_cost_nanos":10,"strict_placement":true}`,
  a strict retry of its open hold with `credential_id: "b"` gets this reply.
- `{"decision":"refuse","limit":…}` means do not spend. The `limit` is
  the first crossed limit, with `scope` (`sign_in`, `alfonso`, `project` or
  `overall`), `id` (omitted for overall), `period` (`day` or `month`),
  `limit_nanos`, the amount already counted in `spent_nanos`, and `resets_at_ms`.
  `spent_nanos` includes open reservations and estimates for unresolved calls.
  Only on a route declaring `open-spend-limit/v1` in `consumer_capabilities`,
  a `refuse` or `pending` limit can include `held_nanos`, the reserved part of
  `spent_nanos`. Absence means the split is unavailable, not zero. A pending
  reply keeps the original split. For current amounts, read `spend.limits.status`.
  Limits are checked in that scope order (sign-ins in credential ID order),
  day before month within each scope.
  `limit.reason` is left out when the request simply doesn't fit. `totals_unsynced`
  means that the totals of other computers couldn't be checked. `declined` means that
  the person answered no to the card of this very request: end the work that
  asked, and don't wait for room under the limit. It stands on each repeat for as long as the
  limits stay as they are. A card that nobody answered gives no reason, and
  other requests of the same work don't get it. Test:
  `budget_card_denial_dismissal_expiry_and_missing_presence_refuse_after_reload`.
- `{"decision":"pending","limit":…, "card_id":…}` means do not spend yet.
  It requires `at_limit` set to `card` and Cingulate's
  `card-requester-astrocyte/v1`; without that capability Astrocyte refuses
  and reports degraded health. Retry with the same `request_id` for the card
  outcome. A retry checks the original quote, not any new amount. A pending
  repeat reports the original `spent_nanos`. An ordinary approval passes every
  limit that the card named, with the same amount and for the same day or month.
  If other spending has reached
  another limit since, the request is asked about again: `pending` with a new
  `card_id`, whose card names that limit, too. `limit` stays one limit, the first
  crossed one. Test:
  `budget_card_approval_does_not_pass_a_limit_that_it_did_not_name`.

Search cards explain that approval runs only the reviewed request,
including when the program stops waiting and later resumes it. Other cards,
connector calls included, ask the plain question, because those spenders don't
wait on a card. A retry while
the card is open does not file it again or change its content.

Optional `card` is a string with one supported value, `"never"`. When the
verdict would be `pending`, the Spending Tracker instead returns `refuse`
with the same limit and records the crossing without placing a hold or filing
a card. If the verdict would repeat a matching open card, that card is left
untouched. Other verdicts and holds are unchanged; a refusal with no card is
checked again on retry. Omit `card` to use the normal `at_limit` behavior.
Any other value, or any `card` on a `kind: "media"` request, is refused as
`malformed` with `detail.field` set to `card`. See the
[served examples](../crates/astrocyte-module/test-vectors/budget-card-never-v1/README.md).

<a id="requests-without-an-estimate"></a>
A spender that can't know the price, for example while the model list is
withdrawn, leaves `est_cost_nanos` out. The Spending Tracker never treats that as
zero:

- It checks every limit that applies as it stands. A limit is reached when its
  counted amount (priced, held and estimated, on all computers) is at or above
  its value. An earlier crossing event alone does not make it reached. A reached
  limit answers as for a request with an estimate: `refuse`, or `pending` with a
  card when `at_limit` is `card` and the request doesn't set `card: "never"`. The
  rules before the first totals and for `totals_unsynced` also apply.
- Otherwise it answers `allow`. A new hold reserves nothing. With `hold_id`,
  the step adds nothing to the reservation or free allowance units and refreshes
  the hold's expiry as for any other granted extension. Priced and unpriced
  steps can share either kind of hold; each step uses its own `request_id`.
  With no applicable limit it allows without a hold, as for a request with an
  estimate, unless a configured sign-in allowance requires one.
- Usage still matches the hold by its original `request_id`. When its usage is
  priced, that cost counts. See `unknown_cost_requests` under
  [status](#status-events-and-watch) for holds that expire with an unknown cost.
- `max_cost_nanos` or `media` beside a missing estimate, and a `null`
  estimate, are refused `malformed` with the member in `detail.field`.
- After `budget.release`, if no usage was recorded for the hold, asking again with
  the same `request_id` is checked fresh, with the sign-in, estimate, maximum and
  `est_covers` it names then. An `allow` places a new hold with a new `hold_id`.
- The same holds once the hold has expired (30 minutes after its last grant), if no
  usage was matched to it: other spending can have used its room since. A step that is
  asked again is checked and granted under the hold of its run, whose `hold_id` stays;
  what the step had reserved before isn't added again. If the answer isn't an `allow`
  with a hold, the expired hold stays known, so that a late report still finds its
  agent and project. The price of such a report counts, but doesn't use up what the
  fresh hold reserves. A hold with matched usage is returned as it is, also after it
  has expired. Tests: `budget_verdict_judges_a_request_afresh_after_its_hold_expired`,
  `budget_verdict_judges_a_step_afresh_after_its_hold_expired`,
  `budget_verdict_a_late_call_of_an_expired_hold_leaves_the_fresh_one_alone`.
- Otherwise, a valid repeat of the same `request_id` returns its hold or card
  state, also after a restart. The first estimate (including no estimate),
  maximum, coverage and sign-in stay. This also applies to a granted extension:
  the hold keeps its current expiry and nothing is added. A refusal without a
  card or an `allow` without a hold is checked fresh.
- A provider of media with several sign-ins can ask before one is chosen and
  repeat the question with its `credential_id` before it sends anything. When
  only a sign-in limit could ask for approval, an unnamed media placement still
  gets a hold. This distinguishes the late choice from a new request. If the
  hold of a `media` placement doesn't have this sign-in yet, only the limits of the
  sign-in are checked, with all that the hold reserves. If it fits, the answer is
  `allow` with the same hold, which counts toward this sign-in from then on and no
  longer toward an earlier one, and the sign-in's free units come off. If it
  doesn't fit, the answer is `refuse` with that limit, also where limits ask, and
  no card is filed: the order has its approval, and the provider can't keep the
  sign-in reserved until a person answers. The hold stays as it was until the
  provider releases it or names another sign-in. The same holds if the sign-in is
  first named with the retry after an approval, or is another one than the card had:
  the approval doesn't pass the limits of that sign-in. If one refuses, no hold is
  placed and the card stays approved, so a retry can name a sign-in that has room. For
  other kinds a repeat never changes the hold's sign-in. This exception includes
  `kind: "media"` without a `media` member, but the original request also has to
  be identified as media. If it was ordinary or an older hold that did not record
  its kind, a media repeat naming a different sign-in is `malformed` (`kind`).
  Tests:
  `media_key_named_after_the_first_question_is_held_to_its_limits`,
  `media_key_named_after_the_approval_is_held_to_its_limits`,
  `media_only_a_run_that_names_another_key_keeps_its_hold`.

See the served examples for [placements](../crates/astrocyte-module/test-vectors/budget-unpriced-v1/README.md)
and [extensions](../crates/astrocyte-module/test-vectors/budget-unpriced-extend-v1/README.md).
The older malformed examples for an estimate added on a repeat show the former
rule; a granted hold or open card now replays the original request's terms.

`card_id` is the Spending Tracker's own ID and stays the same while the card
is open. The Tracker files the card with Approvals after replying. A `pending`,
`ask` or `declined` verdict for a filed card also includes
`"approval":{"elicitation_id":"el_2842"}`. Before filing, `approval` is
absent, not `null`; it is never included on `allow` or `refuse`. To learn the
Approvals ID, repeat with the same `request_id` no more than once every two
seconds while waiting. Link to the person's card using `approval.elicitation_id`,
not `card_id`, and don't send a link until `approval` is present. See the
[served examples](../crates/astrocyte-module/test-vectors/budget-approval-v1/README.md).
When `consent.get` reports a pending card's actual expiry, Astrocyte includes it
as `card_expires_at_ms` in subsequent `pending` and `ask` replies. This deadline
survives a restart and does not change on repeat. It is absent when unknown and
on answered verdicts. The clock does not settle a card: the next verdict uses
Approvals' state, and an expired unanswered card refuses or declines the request.

For `kind: "media"`, optional `media` describes what is being made:
`kind` (`image`, `video`, `speech`, `transcription` or `music`), `use`
(`alfonso` or `stack`), `provider` and `model` (each 1–256 Unicode scalar
values), and `output` (1–200 Unicode scalar values on one line). `alfonso`
requires `agent_id` and forbids `hold_id`; no request can extend a Fonso
media hold. Stack use, including media requests without `media`, ignores media
rules. When either request carries media details, a repeat must keep the
original `media`, estimate and maximum; a changed member is `malformed`, naming
that member. Without media details the first estimate and maximum still stand,
including when the stack names a sign-in later.

For Fonso media, an ordinary refusal always wins. Otherwise a matching media
ask rule, no matching rule, or a crossed media allowance returns `ask` with
`rule` and `card_id` (not a `SpendLimit`). `rule` has `scope`, optional scope
target `id`, `covers` (`media` or one kind), and `mode` (`ask` or `limit`). A
default ask has `scope: "overall"`, `covers: "media"`, `mode: "ask"` and
`default: true`. An allowance includes `period`, `limit_nanos`, `spent_nanos`
and, except for `once`, `resets_at_ms`. If the media rules would otherwise
allow and an ordinary limit calls for approval, the verdict is `pending` and
the card still describes the media request. One card lists the crossed media
and ordinary limits. The same request ID replays that card until it is approved
(`allow` with a hold) or denied (`declined` after `ask`, `refuse` after
`pending`). Approval covers only that request; its spend still counts
toward every applicable limit. Before the first grant of an approved card, the
ordinary limits and the media allowances are checked again as for a new request,
under the settings in force then, because other spending
can have used the room since the card was shown. The approval passes the limits
that the card named, with the same amount and for the same day or month, and the
allowances that it named, with the same rule ID, amount and day, month or one-off
start. It also answers a rule that asks each time, whichever rule that is. If
another limit that asks or another allowance is crossed, the request is asked
about again: `ask` or `pending` with a new `card_id`. The new card names the
limit and asks the person to verify their identity on their device when
Approvals supports `require_presence`. A limit that refuses and `totals_unsynced` under `stop`
return `refuse` without a hold. Missing current totals return `wait` on a
route that supports it. Other routes still get `refuse` for an ordinary limit
or `internal` when only a media allowance needs the totals.
The card then stays approved, and the same request ID is allowed once there is
room. An open hold that was already granted is replayed without a check. Tests:
`media_rules_an_allowance_used_up_after_the_approval_is_asked_about`,
`media_rules_an_approval_passes_only_the_allowance_that_its_card_named`.
If approvals are unavailable when a new card is needed, the operation returns `unavailable` without placing a hold or filing a
card; the spender must not proceed without a verdict. Budget examples are in
`crates/astrocyte-module/test-vectors/budget-media-v1.1/`.

A granted placement or extension replays the same hold and its current expiry
and adds nothing, even if the limit has since been removed. Once the hold has expired
without matched usage, the request is [checked again](#requests-without-an-estimate). A refusal or an
allow without a hold is checked again on retry. A pending retry uses the same
card while it remains open. A denial, dismissal or expiry refuses repeat
requests while the terminal card remains active. A cheaper proposal can use a
new request ID. Before the first totals for the current period are available,
a limited request that needs those totals gets `wait` on a route that supports
it, otherwise `refuse`, without recording a card or event.

Under `keep_going`, stale records still count when their period starts match,
including the monthly allowance usage they report. What a record says is held stops
counting, here and in `spend.limits.status`, once the record is 30 minutes old,
because every hold has ended by then unless its computer has written again; spent and
estimated amounts go on counting. Tests:
`budget_fleet_reservations_of_a_sleeping_computer_end_after_thirty_minutes`,
`media_fleet_reservations_of_a_sleeping_computer_end_after_thirty_minutes`.
Under `stop`, a limited request with a positive estimate also refuses when this
computer has not both published its totals and read the fleet totals within the
last 60 seconds. This refusal reports the most specific applicable limit, its
fleet counted amount and `limit.reason: "totals_unsynced"`, without filing a
card or recording a crossing event. An omitted reason means `limit_reached`.
The age of another computer's record does not decide whether this computer is
synced. A record that this version can't read does (a newer `v`, an unknown time zone,
damaged content): the totals of its computer are unknown, so this computer isn't synced
until a readable record of the same computer arrives, its key is deleted, or 32 days
have passed since the record was first seen, also across restarts. Totals that were read
before go on counting, and `keep_going` checks against them. `synced_at_ms` stays the
time of the last exchange. Tests:
`budget_fleet_unreadable_record_of_another_computer_is_not_a_sync`,
`budget_fleet_unreadable_record_counts_for_a_month_across_restarts`. Without the hub, local totals remain available; only `stop` degrades
health for an unsynced fleet connection.

A paused Model Runner step looks up the **placement** ID, not its own step
ID, with `kind: "model"`, `est_cost_nanos: 0` and `card: "never"`, without a
sign-in, run or hold ID. While its question is still open or approved and
unclaimed, this lookup can return the expired hold unchanged. That reply does
not reopen the hold, claim the answer or permit the step. The runner must
repeat the original step on that hold.

A spender that lost its terms can look up an already granted ordinary hold
by `request_id` with `est_cost_nanos: 0`, without the old sign-in or marker.
A lookup never bypasses a pending or answered card and never replaces an
approved estimate with zero.
The lookup is not read-only. For cleanup, `card: "never"` prevents filing a card
and leaves a pending card open. It can still claim an approved grant. Test:
`budget_model_cleanup_neither_files_nor_consumes_a_pending_card`.
With no card or prior grant to look up, a zero estimate can place or reopen an
ordinary or stack hold even over a limit or before the first reconciliation.
If reopening a whole-run hold would restore a reservation, the limits are
checked. If no limit applies, a zero estimate allows without a hold. Later paid
extensions still have to pass the limit check.
A run's step with a zero estimate is allowed over a limit without a card when it
adds nothing there. On a sign-in that didn't count the hold yet, or on an
expired hold, it brings the hold's reservation along, so that limit is checked.
Test: `budget_run_naming_free_step_over_a_limit_asks_nobody`.

`budget.release` takes `hold_id` and returns `{"released":true}` for a known
hold or `{"released":false}` otherwise. It abandons its open cards. A runner
swapping holds omits `ended_run_id`. When the run ends, `broca` or
`thalamus-harness` can include `ended_run_id` to retire the cards and reusable
approvals for its own run, including when the hold is unknown. The field has
the same grammar as `run_id`; a malformed value does not release the hold.

A card that stops mattering without an answer is also withdrawn from Cingulate
with `consent.withdraw`: its limit changed or no longer asks, its day or month
ended, or its hold was released. If Cingulate can't be reached, that is tried
again every two seconds, also after a restart, until the card has expired there.
Test: `budget_card_that_no_longer_matters_is_taken_back`.

A hold normally expires 30 minutes after its last grant; release shortens the
remaining reservation to at most two minutes, because the bill of its last call can
still be on its way. A new granted extension can reopen a closed hold.
`"nothing_sent":true` on a release says that no request under the hold has gone to a
provider, under `budget-release-unused/v1`. The reservation then ends at once, also
if the hold was released without it before. If a call was already matched to the
hold, the release counts as an ordinary one, and a call that is recorded later is
counted as spend like any other. `false` is refused as `malformed`; leave the member out
instead. Test: `budget_release_of_an_unused_hold_frees_its_room_at_once`.

A grant's estimate stays reserved until a matched call that happened at or
after the grant has its price; a call whose price is still missing keeps its
grant and all later ones. So an estimate that was too high goes with its step and
doesn't add up over a long run. The Tracker first subtracts matched prices
from earlier estimates, with a minimum of zero, then adds the full billed
estimate for the new step. An earlier overrun cannot pay for that step.
For example, if the first step cost $4 instead of $1, the next $1 step
reserves $1. If its input costs $0.25 and its output has no price yet,
$0.75 stays reserved. The $3 overrun is not deducted again.
A late bill cannot reduce the reservation below the sum of steps granted
after the call. A live call can instead have one final bill dated at the
start that covers all its minutes. Tests:
`a_priced_call_ends_the_reservation_of_the_steps_up_to_it`,
`budget_next_step_checks_and_keeps_its_full_estimate_after_an_overrun`,
`budget_next_step_partial_price_reduces_only_its_own_reservation`,
`budget_next_step_survives_a_late_earlier_bill_but_not_its_own`.

For `est_covers: "run"`, the hold instead reserves the greater of the billed
placement estimate minus matched priced spend since placement, and the sum of
the unpriced steps' billed estimates. The placement is not a step; both amounts
are nonnegative. Older bills still count as spend, but do not use up a fresh
placement's reservation. A step can use free units already reserved by its run
for the same sign-in and allowance month; the same units are not reserved twice
or made available to other holds. Reopening does not restore expired free units.

A closed hold counts as estimated spend only while a matched metered call is
unresolved and its budget period has not ended. An expiry without a report adds no
money to any total, and a late usage report still matches the hold and counts when
priced.

`budget.withdraw` takes `request_id` and returns `{"result":{"withdrawn":true}}`
when it withdraws that spender's open approval card. A later verdict with the
same ID is checked fresh. It returns `withdrawn: false` for an unknown ID,
another spender's card, or a card that is no longer open. An approval that
settled first still stands. See the [served examples](../crates/astrocyte-module/test-vectors/budget-card-wait-v1/README.md).

For Model Runner, the run ID is the placement's `request_id`. When a run asked for
a second admission, its usage facts name the `request_id` of that placement in
`admission_id`, and only this one matches. A batch or decision call (`system_one`)
without `admission_id` counts at its price but matches no hold: it runs beside the
run's step, whose reservation must stay. Test: `budget_second_admission_a_decision_beside_the_step_leaves_its_reservation`.
With its own admission, each item reduces the batch's reservation by its
price. A single item never ends the reservation for the rest of the batch.
Test: `budget_second_admission_batch_prices_use_one_grant_in_parts`.
Astrocyte matches
Voice and Media usage and `spend.event.ingest` only by the explicit
`budget_request_id` of the initial verdict, not an extension ID or a media job,
call or stream ID. Astrocyte records the ID and any matching hold link in the
same transaction as the event; an absent or unmatched ID does not prevent
recording the event.

#### Approval cards

Astrocyte files cards with `consent.request`. Cingulate passes the card's
`scope` through unchanged to app surfaces (list, get, watch and answer).
The scope is display data; it does not grant permission. The `prompt` and
`facts` are human-readable, not fields apps need to parse.

New cards keep their English text. When Approvals supports both `card-words/v1`
and `consent-get-by-key/v1`, the Tracker can also send `words` for translation.
It supplies all the text or none. It saves the format with the question so a
retry cannot change an existing card. The English media output description stays
in `facts` and `scope.media`. A missing reply is not a rejection:
the Tracker looks up a translated filing by its original key before retrying it.
Only a definite rejection before filing or a draft never sent can switch to
English alone. The Tracker omits `no_answer` for services that do not support it.
New cards round costs, counted amounts and increases up and round the room left
down, to two decimal places or two significant digits below one cent; older
cards keep their original amounts when refiled. A run or step approval shows its
extra, the total that it starts from and its ceiling rounded up, too, so it never
allows more than the card says; the saved terms are exact. Limits stay exact, as
does any amount that would round up beyond what the translation facts can
represent.

- An ordinary card has `scope.spend_kind: "limit"`, `limit` (the scope of
  the crossed limit), `agent_id` when known, and `project_id` or `credential_id`
  for project or sign-in limits, respectively. Its title is
  `Allow this request to exceed a spending limit?` The card names every
  limit that the request passes. The first sentence of the prompt, `scope.limit`
  and the first four facts are about the first one.
  - The first sentence says what is left, as in "Your $5.00 daily limit has $2.20
    left, counting reservations.", or "Your $5.00 daily limit is used up." If
    the total already exceeds the limit, the card shows both amounts. The other
    scopes read "This sign-in's", "This project's" and "This Fonso's". What is left
    is the limit less everything counted: paid, reserved and estimated spend on all
    computers.
  - The next sentence is "This request could cost $4.00." or "The price of this
    request isn't known." When a step brings back the reservation of an ended hold,
    or first names a sign-in, it can add more than its own estimate. Then the card
    adds "Counting the earlier reservation for this work, the total would rise
    by $8.00." Approving a search runs it only if the program that requested it
    is still waiting or resumes that search.
  - Each further limit adds a sentence of the first form.
  - The facts are the limit, `Paid today` or `Paid this month`, `Reserved` (open
    holds), `Estimated, price pending` (ended holds whose reported call has no
    price yet), and `Estimated request cost`, or `Price` with `Not known`. Only
    `Paid` is money that was spent. Each further limit has one fact, such as
    `Overall monthly limit`: `$500.00 limit, $498.20 counted, $1.80 left`.

  These amounts are saved with the card when its request is checked and don't change
  afterwards. A card that replaces another one shows its own check. A card saved
  before the Spending Tracker kept the split has the title `Spending limit reached`
  and its earlier text, also when it is sent again. A pending verdict for such
  a card omits `held_nanos` even on a route that accepts it. See the
  [served examples](../crates/astrocyte-module/test-vectors/spend-card-balance-v2/README.md).
  Tests: `budget_card_names_every_limit_that_the_request_passes`,
  `budget_card_sends_the_same_body_after_a_restart_and_more_spending`.
- A run card names the run or a single step in its title. The ceiling at each
  check is the greater of the original limit and the total counted at filing,
  plus the extra shown, up to the largest amount the check can represent.
  For a $5 limit with $7 counted, `Allow up to $1.00 above $7.00` means an $8
  ceiling, not $6. A reusable answer must name `allow_run`; `allow_once` covers
  only a one-step question. These checks do not cap a later bill or spending
  on another computer.
- A media card asks `Allow spending for media?` It has
  `scope.spend_kind: "media"`, no top-level `limit`, and
  `request_id` plus the available owner IDs. `scope.workspace_id` is present
  for any reason when the request's project placement resolved a workspace at
  verdict time, and absent otherwise. A crossed workspace allowance row's
  `id` equals that workspace ID. Its `scope.media`
  gives the saved `kind`, `use`, `provider`, `model`, `output`,
  `est_cost_nanos`, optional `max_cost_nanos`, and `currency: "USD"`.
  Money is in integer USD nanodollars.

A new media card can carry `words` when `media.output_facts` supplies enough
information to describe the output. Images, videos and music need a count, and
transcriptions need a duration. The card rounds durations up to whole seconds,
as the English output description does. Unreadable facts are ignored. If the
whole card cannot be translated, it stays in English. The first request's
output facts stay with the card across retries and restarts. They do not change
`scope.media`, the amount reserved, or what an approval allows. See the
[filed examples](../crates/astrocyte-module/test-vectors/spending-media-words-v2/README.md).

When the maximum is absent or equals the estimate, the prompt reads, for
example, `Make one 10-second video for $1.12? No allowance set. Allow it once?`,
and the `Cost` fact reads `$1.12`. When the maximum exceeds the estimate, the
prompt reads `Make one 10-second video? Estimated cost $1.12, $1.68 to reserve.
No allowance set. Allow it once?`, and the `Cost` fact reads
`Estimated $1.12, $1.68 to reserve`. The reservation is not a cap on what the
vendor can bill.

`scope.media.reason` is one of:

| Reason | Why approval is needed |
| --- | --- |
| `default_ask` | No media rule matched. |
| `rule_ask` | The deciding media rule asks, whether or not a limit also crosses. |
| `allowance` | A media allowance would be crossed. |
| `limit` | Only an ordinary spending limit would be crossed. |

New cards that name a crossed allowance or limit, whatever their reason, set
`require_presence: true` when Cingulate
advertises presence support, just like ordinary spending limit cards. Without
that capability, those new cards omit the field. `default_ask` and `rule_ask`
cards that cross none do not require presence.
Approval requires a verified presence result only if the card was saved with
that requirement. Open cards keep their saved requirement.

For `rule_ask` and `allowance`, `media.rule_id` is the settings ID and
`media.rule` is the saved budget/v1 `MediaRule` from the verdict. Later settings
edits do not change that snapshot. Neither field appears for `default_ask` or
`limit`. `media.allowances` lists the saved crossed media allowances with
`rule_id`, `scope`, optional scope target `id`, `covers`, `period`,
`limit_nanos` and `remaining_nanos`. `media.limits` lists the saved crossed
ordinary limits as budget/v1 `SpendLimit` objects plus `remaining_nanos`.
Both arrays are present, including when empty. If a saved limit has lost its
`limit_nanos` or `remaining_nanos`, the card isn't filed and its request is
refused `internal`, because the card would show an amount that isn't known.

#### Status, events and watch

Local apps, Callosum's paired app and phone routes, and reserved modules such
as prefrontal may read spend limits. Of these operations, flows can call
`spend.limits.status`, `allowance.left` and `spend.limits.media_check`.

Media allowance totals count matched Fonso media usage and its reservations
across computers. Stack use and calls without a matching hold only count toward
ordinary limits. The v1 fleet record may include `media`, omitted when there
are no allowance rules. Each entry has `rule_id`, `rule_digest`,
`window_start_ms`, `priced_nanos`, `held_nanos` and `estimated_nanos`. Remote
spend counts only when the rule ID, digest and window start all match. The
digest covers scope, kind and period, including `since_ms` for one-off
allowances, but not the amount. An older record without `media` contributes no
media spend. Records are still limited to 64 KiB. When unsynced, `stop` refuses media requests covered by
an ordinary limit through the ordinary `totals_unsynced` path. Without an
ordinary limit, a media allowance checks the last known matching totals even
in `stop` mode.

- `spend.limits.status {}` returns `status_revision`, `time_zone` (the IANA name in
  use), `at_limit` (`refuse` or `card`), `when_unreachable` (`keep_going` or
  `stop`), `synced_at_ms`, `computers`, `overall`, `alfonso_default`, `alfonso`,
   `project`, `sign_in`, `media`, `unresolved_unmatched_metered_calls`, `mirror_lag_ms`
   and, only when they have something to say, `unknown_cost_requests` and
   `unknown_payer`.
   `unknown_cost_requests` counts one per hold on this computer that expired this
   calendar month with an unknown-cost placement or step and still has an unknown
   cost. A hold counts from expiry until its reported metered usage is priced,
   so the number can go down. A released hold counts only if usage was reported
   and has no price yet. The unknown part adds nothing to any money total.
   `unresolved_unmatched_metered_calls` counts this computer's metered calls that
   have no matched hold and may make this month's real amounts higher than shown:
   at least one of their measurements has no known USD amount. It covers only calls
   whose start time is in the current calendar month of `time_zone`; a call without
   a start time is not counted. A measurement that was examined and has no price
   does not count when its stated quantity is exactly zero, because nothing at any
   rate is nothing. One without a stated quantity counts, and so does one that no
   pricing pass has examined yet. A hold uses the same test for its matched calls.
   If a call is priced after the catalog adds a price for its time, the charge
   counts toward the day and month of the call.
   `unknown_payer` lists API keys whose calls cost nothing here and count toward no
   limit, because nobody has said how the key is paid. Its rules follow this list.
   `media` is always present: it lists the rules, each as the media verdict's `rule`
   plus its settings `rule_id`, and is `[]` when no rules are configured. Allowance rows also include `priced_nanos`,
    `held_nanos`, `estimated_nanos` and `reached` for the fleet, and `by_computer`
    with the same amounts per computer as ordinary limits. One-off (`once`) allowance rows also include `since_ms`,
    the saved counting start, so an editor can confirm a new start was applied; `day`, `month` and `ask`
    rows omit it. In a one-off window, a vault key's monthly credit applies to
    current-month calls only; earlier calls count at list price. Verdict rules
    and card scopes never carry `since_ms`.
  `synced_at_ms` is the last full sync time (the older of the last successful
  publish and read), or null when either has never succeeded. `computers` has
   entries with `computer`, `this`, `time_zone`, `written_at_ms`, `stale`, `limits_match`, and
  an optional `name` from Connected Devices. The local entry's `written_at_ms`
  is null until it publishes. An entry is stale after five minutes, and at once if the
  computer's last record can't be read. Another
  computer is listed for 32 days after its last record, and while a one-off media allowance still counts its use: nothing says
  that it was removed. Test:
  `budget_fleet_computer_without_a_record_for_over_a_month_is_not_listed`.
  A computer is also listed if there is only a record of it that can't be read. Its
  entry is `{computer, this: false, written_at_ms, stale: true, limits_match: true}`,
  with `written_at_ms` as the time when that record first arrived here. `time_zone` is
  absent, because it isn't known. A reader may conclude that the totals of this computer
  are unknown, not zero. The usual reason is that one of the two needs an update.
  `limits_match` only means then that no difference is known.
   `limits_match` compares the settings fingerprints, and whether the current day
   and month start and end at the same moments in both time zones. What
   happens at a limit only counts as a difference when a limit is set.
   For another computer, the optional `differs` lists what is set differently
   there, in this order: `{what: "limits"}` for the amounts, and
   `{what, here, there}` for `at_limit`, `when_unreachable` and `time_zone`,
   with this computer's value and the other one's. `time_zone` is listed by the
   same rule as for `limits_match`, not when only the names differ. `at_limit` and
   `when_unreachable` are listed only when both computers have a limit. An empty
   list means that nothing differs. The member is absent when the other
   computer's Spending Tracker is too old to publish its settings. Readers must
   expect other names and values. Media rules aren't compared. Test:
   `budget_fleet_differs_vectors_match_real_dispatch_and_sha256sums`.
  `overall` is a row; `alfonso`, `project` and `sign_in` map ids to rows. They
  cover configured limits and current-month spend, with sign-ins keyed by
  vault credential id. Each row has `day` and `month`, each with
  `priced_nanos`, `held_nanos`, `estimated_nanos`, `resets_at_ms`, `reached`
  and `limit_nanos` if set. Each period's amounts are fleet totals. Its
  `by_computer` object maps every computer counted for that period to its
  priced, held and estimated amounts, including zeros and this computer. The held
  amount of a computer whose record is 30 minutes old is zero. A
  computer missing from a period did not count for that period: its day may
  be absent while its month still matches and contributes. If the daemon does not
  supply the local machine ID, Astrocyte uses only local totals and leaves
  `computers` and `by_computer` empty. Fonso periods also have `source` (`override`,
  `default` or `none`), and `alfonso_default` gives `day_nanos` and/or
  `month_nanos` when configured. Money is unsigned integer USD nanodollars.
  `reached` means the amount counted meets the limit or a crossing event has
  already occurred for that period and limit value. `mirror_lag_ms` is the age
  of the oldest unflushed acknowledgement (zero if there is none).

  The marker for compact status views and newest events is `budget-screen/v1`
  in `capabilities.provides`. A client tries the new view only with this marker.
  It still needs permission for the operation. Without the marker, use the
  original request. A status `view` must be one of the following strings;
  `null` is malformed.

  | `view` | Result |
  |---|---|
  | `budgets` | The full status except `by_computer` is omitted from the day and month of each `alfonso`, `project` and `sign_in` row. `overall`, computer coverage, settings differences and media are unchanged. |
  | `sign_ins` | `status_revision`, `time_zone`, `synced_at_ms`, `computers`, `overall`, `sign_in`, `unknown_payer`, `unknown_cost_requests`, `unresolved_unmatched_metered_calls` and `mirror_lag_ms`, with the same optional members as the full status. Each sign-in is still keyed by credential ID and contains only `month` (without `by_computer`) and its `allowance`, if present. A missing sign-in is not zero spend. |
  | `period` | Only `{time_zone, overall: {month: {resets_at_ms}}}`, using the same clock and calendar as status without refreshing the spending snapshot. |

  Budgets and Sign-ins use the same snapshot and `status_revision` as the
  full answer. These views are for display, not for limit checks, approvals
  or account choice.
- `allowance.left` takes `credentials`, an array of 1–64 credential IDs. It
  is available to the status audience and to Service Connections
  (`reserved:plexus`). It returns `{month, time_zone, keys}` for the current
  calendar month (`YYYY-MM`) in the shared spending-limits time zone. Each
  entry has `credential`, `status` and `computers_missing` (box IDs). An
  `active` entry has `allowance: {amount, unit}` and the decimal strings
  `used` and `left` in that unit. A `unit_not_billed` entry has the allowance
  but no usage figures: the catalog confirms that the provider does not bill
  in that unit. That answer stays while the catalog can't be read, until it says
  something else or the Spending Tracker restarts. Unknown keys and keys without a metered allowance return
  `none`. Each computer publishes its own per-key daily usage for the month with
  its spend totals, so other computers' usage is counted once their records have
  synced. It then counts for the rest of the month, even when the record is stale
  or its computer's clock is ahead. `computers_missing` lists the computers whose
  usage may be incomplete: those with no matching record and those whose record
  is stale (more than five minutes old) or can't be read. A record whose month started over 32
  days ago names its computer only while that is paired. `spend.limits.status` and
  `budget.verdict` use the same usage, which is kept in memory and brought up to
  date after each recorded paid call.

  `spend.limits.status` shows billed period totals and adds `{amount, unit,
  used, left}` as `allowance` on sign-in rows for those keys. Allowances apply
  proportionally within each day, earliest days first. Charges in the ledger
  stay at list price. `budget.verdict` tests the billed estimate and reserves
  the free units. The reservation shrinks by the units the hold's linked calls
  on that key use, never below zero, and ends when the hold is released or
  expires. A call uses only units that were reserved before it: the calls of an
  earlier step, or those made before a hold was reopened, don't shrink what a
  later step reserves. Without a local price from the last 30
  days, the estimate counts in full. Holds prevent two requests to the Spending
  Tracker on one computer from reserving the same free units; they do not reserve across
  computers. While computers are syncing usage, simultaneous draws can exceed
  the allowance by what is drawn before the next sync, as for fleet limits.
- `spend.limits.media_check` takes `agent_id` and optional `project_id`.
  The reply includes `workspace_id` only if a placement resolves, and `media`
  entries keyed by `image`, `video`, `speech`, `transcription` and `music`.
  Each entry gives the deciding `mode`, either the deciding `rule_id` or
  `default: true`, and every matching allowance in `limits` (the same rows as
   status, omitting `by_computer` and adding `remaining_nanos`, never negative;
   one-off rows keep `since_ms`). `ordinary_limits` lists the
  applicable overall, Fonso and project limits. `remaining_nanos` is the limit
  minus current priced, held and estimated amounts, never less than zero. An
  earlier refusal can leave `reached` true while money is available again.
  Test: `media_check_reports_current_room_after_a_refusal_and_release`.
  Sign-in limits need the credential from the actual verdict and are not
  listed by this check. The check neither places holds nor requests cards.
- `spend.limits.events` returns `{rows, through}`. `through` is the newest
  committed cursor, even when nothing is left in retention. Each row has
  `cursor`, `at_ms`, `limit` (the budget/v1 `SpendLimit`), `decision` (`refuse`
  or `pending`), `request_id`, `spender_module`, and `card_id`, `agent_id`
  and `project_id` when present. `after` is an exclusive opaque cursor; an
  older cursor reads from the oldest retained row. The default `limit` is
  200 and the maximum is 1,000; zero or an invalid cursor returns
  `invalid_request` and a limit above the maximum returns `range_too_large`.
  The first crossing per scope, period and limit value records one event;
   events are retained for 90 days. In forward reads, page from the last row's
   `cursor`, not `through`, until caught up. `newest: true` instead returns the
   last `limit` retained rows in ascending cursor order, with `through` from the
   same snapshot. `newest` cannot be combined with `after` (even `after: null`)
   and must be omitted rather than set to `false` or `null`. A client that
   deliberately keeps only the newest window can resume forward from `through`,
   even after an empty result. A client that shows older history still needs
   the forward read until it can page back.
- `spend.limits.subscribe {}` starts with `{status_revision, events_cursor}`.
  Further frames are at least five seconds apart. A burst ends with a frame
  carrying the newest values. Changes to status, including fleet totals, can advance `status_revision`
  without advancing `events_cursor`, which only tracks committed events.
  Re-read status and page events from the cursor the client has already read;
  the watch is a trigger, not a cursor to jump to.

`unknown_payer` in `spend.limits.status` is an array of `{credential_id,
calls_this_month}`, for example `[{"credential_id": "apikey:nano-gpt",
"calls_this_month": 412}]`. It is absent when there is nothing to list, never
empty or null.

- **Which keys.** A key is listed while the Vault holds it and a new call through
  it would be recorded with the [basis `unknown`](data-model.md#charge-basis):
  neither the Vault nor the Model Catalog says how it is paid. The catalog is
  asked about the provider that the key's calls named, so a key used with several
  providers counts only the calls to those whose payer is unknown. Only Vault ids of the form
  `<method>:<provider>[:<label>]` with the method `apikey` or `gateway` are
  listed. Other sign-ins are never listed, because a plan covers them and only its
  name can be unknown. The Vault's last listing decides which keys it holds,
  whatever their category. A call through a Model Runner key pool names the pool
  instead of one of these keys, so it isn't listed.
- **When it says nothing.** The member is absent until the Vault has been read
  since the start. Answers saved by an earlier run are not enough, because they
  don't tell which keys the Vault still holds. It is also absent while no catalog
  facts are loaded or the catalog's
  [trust](data-model.md#catalog-trust) is withdrawn or can't be checked. So its
  absence doesn't prove that every payer is known.
- **What is counted.** `calls_this_month` counts this computer's calls with the
  basis `unknown` and that key as `auth_selection`, in the same month as the month
  limits. A key without such a call this month isn't listed. The list is sorted by
  calls, most first, then by id, and ends after 20 keys.
- **How far it lags.** Every reply checks again whether each key's payer is still
  unknown, so a key leaves with the first reply after the Vault or the catalog
  answers, or after a listing without the key. The counts come from the hourly
  summaries, are taken in the background at most every five minutes, and can lag.
  Hours still being rebuilt can be missing until the next count, and so can a key
  that was just added to the Vault. The running hour isn't counted until it has
  ended, so the first calls of a new key can take an hour to appear here. After a month starts or `time_zone` changes,
  the member is absent until the next count. Summaries cover whole UTC hours, so in a time zone
  with a half-hour offset the hours that the month's start and end split are left
  out.

Synthetic frame bodies for these operations and the pushed report are in
`crates/astrocyte-module/test-vectors/budget-owner-v1.5/`. Current fleet status
and verdict examples are in `crates/astrocyte-module/test-vectors/budget-fleet-v1.3/`,
and those for `differs` in `budget-fleet-v1.4/`. The scopes without a limit that
other computers spent on are in `budget-fleet-v1.5/`, and a computer whose record can't
be read, or that has been asleep, in `budget-fleet-v1.6/`.
Media card and status examples are in `crates/astrocyte-module/test-vectors/budget-media-v1.7/`.
Status examples with `unknown_payer` are in
`crates/astrocyte-module/test-vectors/budget-unknown-payer-v1/`.
Full and compact status examples and the newest event window are in
`crates/astrocyte-module/test-vectors/budget-screen-v1/`.

## 5. Calls astrocyte makes

| Peer | Route | Calls | On failure |
|---|---|---|---|
| fusiform (price catalog) | Attested `tool_provider`, module `fusiform` | `catalog.status`, `catalog.get`, `catalog.history`, `plan.prices` as `{"name", "arguments"}` tool calls | A failed pricing call writes no charge; the event stays queued and a later pass retries it. Recompute refuses. While the catalog's trust is withdrawn or can't be checked, only `catalog.status` is called. Route death and `module_reloading` are retried once within the call's deadline. |
| insula (quota) | Attested `management_surface`, module `insula` | `usage.get` with empty params; `events_get` with `event_key` and `event_name: "quota_sampled"` | Invalid or missing event bodies owe a snapshot. A failed snapshot records the attempt and keeps the last windows. Capacity is advisory and never blocks spend. |
| colliculus (media usage) | `management_surface`, module `colliculus` | `usage.read` pages and `usage.ack` after each committed page | Keep the committed cursor and retry. An absent module does not degrade health; transient route refusals (the module warming or reloading) defer the drain. `feed_not_admitted` means colliculus is not configured to let astrocyte read its usage feed; that won't fix itself, so it degrades health immediately. |
| ckbus | Attested `management_surface`, module `ckbus` | `ckbus.credential`, `ckbus.credential_renew`, `ckbus.nonce_sign` | Retain per-tick insula polling and retry with exponential backoff (250 ms to 30 s). Never fail the module or change broker topology. |
| ckbus (hub) | Attested `management_surface`, module `ckbus` | `ckbus.hub_credential`, `ckbus.hub_credential_renew`, `ckbus.nonce_sign` | Keep serving local spend and retain last known fleet records. |
| Connected Devices | Local `management_surface`, module `callosum` | `callosum.identity_read` | Publish spend totals without a computer name. |
| claustrum (credential vault) | Attested `management_surface`, module `claustrum` | `credential.list_scoped` and held `auth.watch_scoped`, with empty params | Startup never waits for the peer. Missing vault or grant changes no history or ledger plans, is logged on transition and is shown in `spend.subscription.report`. `unknown_method` on watch enables full-tick-only list polling. |
| prefrontal, basal, magic-context | Attested `management_surface` of each publisher | `attribution.read` with optional opaque `after` and page `limit` | Keep the committed cursor and health unchanged on failure; retry at the next scheduled refresh, but back off per absent publisher from one minute up to ten minutes unless a bus wake arrives first. |
| entorhinal | Attested `management_surface`, module `entorhinal` | `placement.read` with optional opaque `after` and page `limit` | The same optional-reader behavior as attribution publishers. |

Fusiform, insula and ckbus use the module's daemon connection file supplied by
the supervisor, not paths in desired configuration. Their routes use the
module's daemon-validated identity after HELLO. If Fusiform is not reachable,
events wait for pricing; if insula is not reachable, capacity remains advisory.

Claustrum uses the module's daemon connection and launch identity, as colliculus
does, under `reserved:astrocyte`'s `list` grants on the `llm-provider`,
`web-search`, `media-provider` and `embedding-provider` categories or on exact
credential IDs. The manifest declares these category grants to the vault as
`provider_declarations.claustrum`, exactly
`{"v":1,"grants":[{"category":"llm-provider","operation":"list"},{"category":"web-search","operation":"list"},{"category":"media-provider","operation":"list"},{"category":"embedding-provider","operation":"list"}]}`,
and the vault applies them when the module registers, so a new install needs
no hand-made grant. Subscription plan tiers come only from `llm-provider`
records; charge bases and allowances come from every listed record. No `read`
grant or `credential.get_scoped` call is needed. The published
`cortexkit-claustrum-client` 0.9.0 decoder and watch types validate replies;
Astrocyte's SDK consumer connections use the serving connection's claim when
launched with a registration channel, and the SDK's implicit identity on older
unbound launches. The reader
re-lists after every notice and on daily full-tick backstops. Only full ticks
record its queued observations, outside all peer calls.

Colliculus uses the module's daemon connection file while its source is ingested.
HELLO always declares Colliculus as a peer and `astrocyte-colliculus-usage-read`
as a conditional self-signal. A reload changes whether astrocyte ingests
Colliculus usage, not what the connection declares.
The signal declares that the refresher polls `usage.read` to observe the feed
on each full tick. `usage.ack` follows each committed page, up to just before an
entry that couldn't be read. For feeds with an ID, pending acknowledgments survive restart. Before retrying one, Astrocyte
reads again and checks that the feed ID matches and its head is at or beyond
the committed sequence.

The manifest always declares the four attribution publishers as service clients.
Its `self_signals` also describe each periodic read as a poller with an observe
effect: the peer call reads facts rather than mutating the publisher. With the
bus consumer attached, an attribution-fact event wakes only its publisher;
scheduled full refreshes provide an hourly polling backstop. Without the bus
consumer, full refreshes poll each publisher. Each page commits its facts and
cursor in one transaction. A publisher with more than eight pages to read yields
to the others and resumes from its saved cursor on the next full refresh or wake.
Only a returned `next` is a resume token; a terminal null keeps the request
cursor and replays that suffix next refresh. An unchanged page with no new
resume token opens no write transaction. A new resume token is saved even when
the page has only known facts or is empty. Changed
bodies for known identifiers are set aside as `fact_body_changed`, never
replaced. A workload name takes `a-z`, `0-9`, `_` and `-`. A task name also takes
dots between its parts, and `@` and `/` for the package name of a persona.
Malformed facts, other workload or task names, and subjects already
claimed by another publisher are also set aside and counted by source in
`spend.ledger.coverage`.
Known correction targets must have the same publisher and exact subject
(`project_id` for placements);
`supersedes_other_subject` distinguishes a bad correction from a malformed body.
Unknown targets are kept pending and checked on arrival, without deleting
immutable evidence.

Insula notices use `ck.{bus_account}.event.insula.quota_sampled.v1`, with no body.
Astrocyte binds its pre-existing pull durable from `cortexkit-bus-naming`'s consumer
table, fetches in batches of 32 (one-second expiry), and hashes the exact compact
`result.body` bytes against both reply and notice digests. It checks the body's
provider, optional account, epoch and sequence against the notice. In-sequence
readings update only that account (or unlabeled provider-current readings); they
have no complete-provider retirement authority. First notices, new epochs, gaps,
missing bodies or failed validation record a snapshot obligation before ack.
While the last full read named two or more people for an account, a notice's
reading is stored by its person. An in-sequence notice with a person stores
nothing and owes a snapshot when no full read has succeeded since the start, or
when that read didn't split the account although another person of it has been
seen. So does a notice without a person for an account that was split. A
complete inventory forgets the event cursors of people it no longer names.
Duplicates do not write again. Progress acks protect pending writes; final acks
follow commit or recorded recovery. A restart begins with a snapshot owed.
Queued events published at or before the start of a committed `usage.get`
snapshot cannot replace it. A complete inventory also forgets event cursors
for accounts the snapshot retires.

Healthy attachment, a current credential and a recent successful pull suppress
per-tick snapshots. The backstop is the earlier of ten minutes and the existing
capacity freshness horizon minus one cadence: normally 90 seconds. Event commits
refresh capacity sooner; empty pulls never do. Any bus failure restores per-tick
polling. Transitions are logged; health reply shapes, freshness rules, the
multiplier and `budget.verdict` are unchanged.
If only astrocyte's quota-event bus consumer cannot attach, runner steps and the
other bus paths continue on the same connection while quota falls back to polling.

broca, the coding harnesses and thalamus-harness are not called. astrocyte
reads their stores and files directly; see [harness readers](harness-readers.md).

## 6. Not guaranteed

- Standalone adjustments do not count toward limits. Status differs from
  `spend.report` by the net adjustments when comparing the same priced spend.
- A limit checks estimates, not the provider's final bill. A late bill
  without a reliable call time can settle a later step's reservation. Two
  calls with the same timestamp may be indistinguishable.
- A hold's full reservation counts toward every sign-in named by any of its
  increments, even when the money will be charged to only one sign-in.
- Thalamus-paid calls under a routing hold count both as priced spend and as
  the hold's estimate until the hold closes when the
  [Thalamus payer store](harness-readers.md#thalamus-payer-facts) is schema 1
  or the payer row has no `admission_id`.
- A pushed call dated in the future counts in that future period, not when
  received.
- Verdicts use the latest published totals, not a fresh store read. Committed
  batches are usually reflected within about a second and in-place corrections
  within 30 seconds; failed reconciliation keeps the last published totals.
- A crash loses budget acknowledgements made after the last successful flush.
- A sign-in's limit counts each call by the credential that paid. Third-Party
  Harnesses reports that credential on each attempt, so a later step on another
  sign-in cannot move an earlier charge. If the payer is not recorded, the
  Tracker uses the sign-in on the reservation. Without either, it uses the
  sign-in the producer recorded in `auth_selection`.
- A committed match link still counts under its stored owner and sign-in if a
  crash lost the hold itself. A later placement under that ID adopts the link
  and its priced spend reduces the new reservation.
- Closed holds that no longer count and whose last grant predates the previous
  month are pruned; older links are pruned too. A verdict under a pruned ID can
  place a new hold, and a late record for the pruned hold is unmatched if the
  ID has not been placed again; spenders must not reuse IDs.
- Cingulate deduplicates pending cards only. After an unknown filing outcome,
  if a card settles between lookup and refile, one extra card may be visible;
  the earlier answer wins.
- A timed-out write has an unknown outcome. Clients must not retry a write
  blindly; `spend.correction.ingest` is the one write with a retry key.
- Served writes carry no operator identity. The caller is whoever subc
  admitted to the route.

## Post-commit bus publications

Astrocyte publishes three additive views for readers moving from polling to the
fleet bus. The existing reports, `usage.steps.subscribe` notices, watermark
operation, acknowledgement files and all reader polls remain in place. Subjects
and bucket names come from `cortexkit-bus-naming`; Astrocyte reuses its existing
ckbus credential and NATS connection without changing the `m_astrocyte` durable
or its quota and runner-step readers. The module declares registration-channel
support. The SDK's serve helper adopts that channel, and its consumer connections
obtain a self claim from the serving registration owner. Calls do not supply a
per-call identity; the SDK retains its implicit identity behavior for older,
unbound launches.

Ledger changes are committed before their values are staged for publication.
Acknowledgement values are staged only after the corresponding atomic file
write succeeds, or after reading an unchanged file that already exists. Network
work runs independently of the writer, outside every store transaction. A bus
failure neither rolls back a commit nor changes module health. A fixed warning
is logged once per failure streak, without peer error text, credentials or
values. A failed publication is sent again after a delay or with the next change.
A bucket that already holds the current desired state is not opened again until
that state changes, or until the bus connection or credential session is new.
These publications are hints and mirrors, not a replacement for the ledger or a
new source of billing facts.

### Live step hint

After a commit appends rows to the live step feed, Astrocyte publishes on
`ck.{acct}.live.astrocyte.steps_committed.v1`, constructed with
`AccountNames::live_subject`. Magic-context is the registered reader. The exact
body shape is `{"cursor":"c42"}`, using the newest feed cursor, not a row or a
session name. A rollback and an unchanged feed emit nothing. There is at most
one hint in flight; commits during a send replace the pending cursor with the
newest one. The live subject is Core NATS, with no replay or offline delivery.
The existing `usage.steps.subscribe` stream is unchanged.

### Multiplier KV

The `astrocyte.multiplier` bucket is written by Astrocyte and read by Striatum.
`AccountNames::module_bucket_name("astrocyte", "multiplier")` derives its
account-specific name. Values are limited to the bucket's declared size (64 KiB
today, from `cortexkit-bus-naming`), with history 1 and no TTL.
Each key identifies one `(quota_provider, plan, pool_id)` and its value is
the whole `spend.multiplier.report` `latest` row in compact JSON. The key is
`x<provider-hex>.x<plan-hex>.x<pool-hex>`: each `x` is followed by the lowercase
hexadecimal of that component's UTF-8 bytes, even for ASCII IDs. Dots only
separate the three components. All three IDs are retained in the value; the
pool component encodes the raw `pool_id`, not `window_pool_key`. To join the
row to a served subset list, use the value's `catalog_provider` and `pool_id`.

Astrocyte reconciles the bucket to the current `latest` rows after a daily
provider-day commit, after an operator recompute and at startup. Unchanged
values are not put again. Keys absent from the new set, including old
two-part keys, are deleted even when `latest` is empty. A failed day's write
does not evict that provider's older rows; a failed report read leaves the
bucket unchanged.

Values larger than the declared size are omitted without stopping publication of other
rows. An earlier value for an omitted key is deleted rather than left stale.
The warning records the key and byte count, not the value. Astrocyte never
truncates a report row to fit. An absent key means no estimate from the bucket.

### THALAMUS read-marks KV

The `astrocyte.read-marks` bucket is written by Astrocyte and read by
thalamus-harness. Its account-specific name comes from
`AccountNames::module_bucket_name("astrocyte", "read-marks")`. Values are limited
to 256 bytes, with history 1 and no TTL.

`thalamus.watermark` holds exactly the value `watermark.get` serves:
`{"watermark_ms":123}` or `{"watermark_ms":null}`. It is staged at startup and
whenever the committed effective watermark changes, including changes in the
payer watermark that bounds session progress. `watermark.get` remains available
with its existing admission rules. When ingestion is disabled or its source is
excluded, the operation stops serving a value and the key is deleted after the
configuration commit is published, including at startup. Re-enabling the source
restores its served value after the next commit; a served null watermark remains
a key, not a deletion.

For each session in a THALAMUS acknowledgement file, the key is
`thalamus.ack.<encoded source>.<encoded session>`. Source and session ids use the
same always-prefixed UTF-8 hex rule as multiplier keys; they are never treated
as paths or as already-separated key fragments. For example, source
`pi-thalamus` and session `s/_.é` map to
`thalamus.ack.x70692d7468616c616d7573.x732f5f2ec3a9`. Its value is
`{"session":"s/_.é","source":"pi-thalamus","through_ms":123}`. The readable ids
are included so readers do not need to decode a key.

The bucket mirrors each successfully written acknowledgement file's complete
session set. Removing an entry from the file revokes its key; a failed file
write changes neither the desired puts nor the desired deletions. Unchanged
files also seed their entries when first read after startup. File writes and
all source reads continue unchanged. A value above 256 bytes is omitted and any
old key is deleted, with the same key-and-size warning policy as the multiplier
bucket. It is never truncated. A missing key is not evidence that a session is
unacknowledged until THALAMUS has switched to the bucket; during migration it
must retain its acknowledgement-file read. A missing or stale bus view must
never allow deletion that the file or `watermark.get` would not allow.
