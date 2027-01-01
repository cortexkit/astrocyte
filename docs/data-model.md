# Data model

astrocyte keeps one SQLite ledger at `<data home>/cortexkit/astrocyte/store.db`.
The schema is the `MIGRATIONS` chain in `crates/astrocyte-core/src/store.rs`, now at version 130.
A schema change appends a migration; an applied migration is never edited.
Startup and Doctor use `STORE_CHAIN` to check a newer store. It is refused
unless the store records a required version this build knows. No step is marked
harmless. See the [rollback guidance](operations.md#8-going-back-to-an-earlier-version).

Connection initialization checks JSON, triggers and partial indexes, verifies
foreign-key enforcement, and sets a 5000 ms busy timeout. The report connection
copies that timeout without running the table-creating probes.

A confirmed commit survives a power cut. On macOS a plain sync can leave the
newest commits in the drive's own cache, so the writer also flushes that cache at
each commit and checkpoint (`fullfsync`), which the shared store library sets when
it opens the store. A commit there takes a few milliseconds instead of a fraction
of one.

## Tables

| Table | Holds | Writes |
|---|---|---|
| `usage_event` | Each row records one usage event per producer reference and lineage, its admission selection (`auth_selection`), the paying credential (`resolved_credential`) when reported, and its pricing projection. | insert; three projection columns, see below |
| `charge_basis_decision` | Stores the original producer basis, the Tracker's intake decision, the sign-in method and the decision's source. Redelivery compares against the producer basis. Pricing reads the call's basis in `usage_event`, and corrections do not change this evidence. Migration 99 renames the table without changing existing rows. Migration 106 admits the sources `catalog_withdrawn`, `catalog_trust_unreadable` and `catalog_trust_changed`, which mark a [deferred decision](#catalog-trust). | insert only, once per decided event |
| `plan_credit` | Credit marks for one physical call that may have spent purchased plan credit or extra usage, keyed by `event_key` (schema 119). `paid_credits` is `0` or `1`, `provider_paid_credits` is null or `0` or `1`, and at least one marker is present (`paid_credits=1` or a non-null `provider_paid_credits`). Only calls with evidence have a row; nothing historical is backfilled. | insert only with a new marked event; update, delete and replacement refused |
| `charge_basis_cache` | Stores the last good pair and plan timelines, their catalog `rates_version`, and the UTC millisecond when the reply was read. Migration 100 leaves the table empty until a successful read. | one row, replaced only on a successful refresh; deleted when the catalog's trust period changes |
| `charge_basis_deferred` | One row per call whose decision still waits for the catalog's trust, with whether the catalog's rules may judge its sign-in method (migration 106). | A work queue: inserted with the deferred decision, deleted in the transaction that settles the call |
| `catalog_trust_state` | The trust id every cached catalog copy was read under (null for copies from a catalog that served none), and the last trust state seen (migration 106). | one row; a new id is written with the deletion of the copies, and a withdrawal is written before it is acted on |
| `vault_charge_basis_cache` | Each row keeps one credential's charge basis and its source as the last applied Vault listing stated them, with any current allowance (migration 104). `retired` marks an answer derived from the catalog in an earlier [trust period](#catalog-trust), which no longer decides calls (migration 106). | All rows are replaced when an applied listing's answers differ; a failed listing leaves them unchanged. |
| `vault_allowance_history` | Each row keeps a credential's monthly allowance `amount` and `unit`, or null for a removal, with the listing's `effective_month` in the shared spending-limits zone and `recorded_at_ms`. The month is never before that of the credential's previous row, so a change listed under a clock that runs behind leaves earlier months alone, unless that row is from a month after the newest recorded call: then a clock ran ahead, and later changes don't wait for its month. Migration 105 seeds active allowances from the saved copy's first-seen month, with timestamp zero because the copy had no listing timestamp. | Append-only, in the same transaction that saves an applied listing. Reports use the row written last among those effective at or before the reported month, so a clock that was set back doesn't revive a removed allowance. Charges and measurements stay unchanged. |
| `budget_event_stamp` | Each row keeps the request id and owner fields supplied with a pushed event, separate from the recorded facts. | insert only, once per stamped event |
| `budget_event_link` | Each row links a usage event to its budget request and carries the matched hold's agent, project and sign-in IDs independently of the hold row. New links also record the placement's incarnation. | insert once per linked event; prunable |
| `budget_hold` | Each row identifies a placement by request ID, hold ID and incarnation and records its owner, sign-in and timing. Its predecessor summary preserves evidence about earlier placements of the same request without keeping a history. | derived; updated, replaced and pruned |
| `budget_increment` | Each row records a granted placement or extension, its estimate in USD nanodollars and its sign-in. In `request_terms`, a null `est_cost_nanos` means the price was unknown and the grant reserves zero. On a new extension, `step_after_ms` excludes earlier bills and `prior_overrun_nanos` keeps the excess of matched spend over earlier estimates. Both are optional. | derived; pruned with the hold |
| `budget_card` | Each row records a limit challenge, its bound grant terms and the card's delivery and answer state. | derived; updated and pruned |
| `budget_clean_close` | One row for durable proof of a clean budget close. Migration 116 starts it without proof. | reserved for the budget startup and shutdown writes |
| `restore_takeover` | One row marking the last call in the backup and when the restored ledger took over. An undo imports only calls recorded past that boundary. | empty unless the ledger took over after a restore |
| `spend_limit_event` | Each row records the first refusal or pending decision for a scope, period and limit value, with a durable cursor. | derived; prunable |
| `budget_hour_saved` | What the [spend limits](#spend-limit-totals) keep in memory for an hour with paid calls, as JSON, with the revisions of the hour it was read at (migration 110). | derived; saved every ten minutes and at a graceful stop, deleted by trigger when a link or an owner stamp of the hour's calls changes |
| `budget_hour_saved_for` | The format, time zone with the version of its rules, and allowance units that every row of `budget_hour_saved` was computed for. | one row; replaced together with all saved hours |
| `harness_file` | Size, modification time, file identity and reader version for a chat file read to a settled end. A matching row lets a start skip the file's contents. | derived; saved with the file's calls or later, removed when the file is gone from its folder. It stays while the source is switched off or its folder is away. |
| `goose_position` | The store path, saved request and session positions with their anchor records, and session IDs to check again. | derived; replaced after a successful read. It stays while the source is switched off or its store is away. |
| `fleet_spend_record` | The last saved totals record per peer, with its receipt time. This is a copy, not evidence. | upsert on a refresher tick; delete when it no longer counts |
| `fleet_unreadable_record` | Each other computer whose last totals record this version couldn't read, with a digest of the record and the time it was first seen (migration 110). This is a copy, not evidence. | upsert on a refresher tick; delete when a readable record of that computer came or its key was deleted |
| `ledger_computer` | The computer IDs this ledger has used, keyed by when each became current. | append on a change of ID |
| `measurement` | Each row records one immutable event quantity for a role and unit. | insert only |
| `measurement_estimate` | Each row marks a call measurement as based on an estimated counter, keyed by `event_key`, `role` and `unit`. The mark is recorded with the measurement for BROCA and stopped THALAMUS payer-backed calls and compared on BROCA redelivery; pricing still uses the recorded quantity. | insert only |
| `broca_segment_evidence` | Each row preserves the fact id, run id and ingest time of a BROCA segment whose usage is billed through attempts instead. It has no ledger call. | insert only, once per fact |
| `broca_segment_measurement` | Each row preserves a marked segment's quantity in the same roles and units as ledger measurements. | insert only, once per segment, role and unit |
| `broca_attempt_detail` | Each row keeps a BROCA call's attempt identifiers, original share index, outcome and HTTP status, response counts, tier, speed, pricing mode and segment link. Usage lives in the call's ledger measurements. | insert only, once per call |
| `broca_empty_attempt` | Each row reserves the fact ID of an attempt with no eligible shares; there is no ledger event for it. | insert only, once per attempt |
| `broca_empty_attempt_conflict` | Each row preserves a distinct redelivery that would add a share to a previously all-skipped attempt. | insert only, once per contradiction |
| `broca_scope_stamp` | Each row preserves the daemon-stamped agent, agent run or flow and the BROCA export fact kind for an existing ledger call. Unstamped calls have no row. The stamp is attribution evidence, not a ledger or pricing field. | insert only, once per call; dirties the attribution hour |
| `broca_scope_backfill` | The singleton tracks how far a one-time read of retained BROCA exports has filled stamps for accepted ledger deliveries, and whether it caught up to the reader's committed cursor. Rejected or conflicting deliveries do not supply stamps. An uncorrected call requires an exact basis match. When a call has a `basis_correction` charge row, the delivery must match the basis recorded before the first correction, not the corrected basis. If no earlier basis was recorded, the backfill compares the delivery without its basis. | advances with each backfill page; stops on completion |
| `media_caller` | Each row holds caller evidence for a Colliculus ledger event: the app's stated `agent_id`, the daemon-relayed `device` as JSON, or the producer's optional `purpose` word, kept verbatim. Absent purpose stays unknown. Without a matching publisher fact the stated agent and purpose supply report attribution, never permissions. Reports use only the paired device name; pairing and fingerprint stay in the retained evidence. | insert only, once per call; dirties the attribution hour |
| `media_replay_watermark` | The last event key present when V110 added purpose. A media replay of an older event can match despite a purpose the old reader couldn't store; the original row stays unchanged and other caller evidence still has to match. | written at migration |
| `broca_segment_check_state` | The singleton stores the last segment checked against its attempt shares, plus a separate cursor and ceiling for the one-time upgrade recheck. | advances with checked batches |
| `broca_segment_mismatch` | Each row preserves a differing segment and attempt quantity (including whether each side reported it), the role and unit, and the check time. When the attempt sum exceeds the integer range, `over_range` is set and the sum is NULL. | insert only, once per segment, role and unit |
| `broca_segment_recheck` | Queues already-checked segments whose attempt shares have changed. | derived queue |
| `broca_segment_current_mismatch` | Lists the segments still differing at their most recent comparison. The original differences remain in `broca_segment_mismatch`. | derived |
| `step_detail` | Each row records the finish reason or context window a harness reader saw for one event, for cache diagnostics. `message_entries` says how many turns a Claude Code response had, if more than one. | insert only, once per event |
| `event_requested_mode` | The non-standard mode of a transcript-backed call: the served one for Claude Code, otherwise the requested one. Migration 101 leaves historical calls unchanged. | insert only with a new call |
| `step_detail_late` | Each row queues detail for a previously recorded event using an increasing ID that is not reused when the queue empties. | insert; delete completed entries in the transaction that appends to the feed and advances `step_feed_state.late_detail_high_water` |
| `step_message` | Each row records the host's own message id for a newly recorded event, for joining live feed rows within their harness and session. Old events are not backfilled. | insert only, once per event |
| `cache_step_sequence` | Each row maps a ledger event to a durable cache cursor. | insert |
| `step_span` | Earliest and latest candidate event time for one producer, session and origin. These bounds narrow history reads without deciding which events match. | a new event can extend either end |
| `cache_read_session` | Each row names a producer's session with a dated cache-read step and records the cursor of its first positive read. | derived; a measurement trigger inserts it and lowers the cursor |
| `cache_read_step` | Each row locates one dated step of a session that carries a plain cache-read measurement, zero reads included. | derived; a measurement trigger inserts it |
| `step_feed` | Each row is one emission of a served cache step for `usage.steps.read`; the newest row for a harness and step wins. | insert; rows older than 24 hours are deleted, once a minute |
| `unmanaged_feed_step` | A feed cursor whose recorded step came from an app outside CortexKit. | insert; deleted with its feed row |
| `step_feed_state` | The row records the cache cursor the feed has caught up to and the newest feed cursor retention deleted. | one row |
| `step_evidence` | Each row retains a step's runner identity, provider and model, first feed cursor, indexed live ordering and cache witnesses, and the optional runner-event facts used to explain prompt-cache rewrites (facts that only the runner's live event carries) under `(harness, step_ref)`. | upsert; bounded 30-day retention |
| `step_digest` | Each row interns one distinct tool or system digest used by retained evidence. | insert; delete after its last reference expires or changes |
| `step_cause` | Each row records a changed explanation for one step identity; the newest key wins, including a null correction to no cause. | append only; kept forever |
| `chargeability_transition` | Each row records the one terminal settlement of an event's chargeability. | insert only |
| `quarantine_evidence` | Each row preserves a referring event's quantities that contradict its target. | insert |
| `rejected_delivery` | Each row preserves a distinct redelivery payload that differs from the stored event. | insert |
| `redelivery_log` | Each row records an identical redelivery pushed by a peer. | insert |
| `adjustment` | Each row records a signed write-off, restatement, repricing, refund or goodwill adjustment. | insert |
| `priced_charge` | Each row records a charge-chain entry for a measurement and the origin of the pricing act. | insert only |
| `pricing_pending` | Each row identifies an event with a measurement that has no current charge head. | queue |
| `pricing_selection_state` | The row tracks subscription-plan generations, the last generation whose history has been repriced, and the last completed pricing queue check. | one row |
| `account_subscription` | Each row declares a hand-entered plan for an exact provider account. | insert; close once |
| `credential_subscription` | Each row declares an effective-dated Vault plan for a credential. An opening account label, when present, is separate from the key. | insert; close once |
| `vault_credential_absent` | One row per recorded sign-in that the Vault's last applied listing lacks, with the time of the first listing without it (migration 107). A copy of what the Vault says, not evidence. The migration starts with every recorded sign-in at time zero, because the store never recorded removals. | written with an applied listing; a row is deleted when a listing has the sign-in again, and a failed listing changes nothing |
| `vault_plan_history` | Each row preserves a changed Vault plan observation and, when stated, the account and person IDs that link two aliases for the credential. | insert only; unknown plans are preserved too |
| `vault_plan_seed` | The singleton marks completion of the committed config's one-time plan-history import. | insert once |
| `statement` | Each row records a vendor statement identity. | insert only |
| `statement_line` | Each row preserves immutable statement line content and its current match projection. | insert; match projection |
| `match_attempt` | Each row records a statement-line match attempt and the amounts captured for that attempt. | insert only |
| `statement_import` | Each row records CSV import provenance and its content digest for idempotency. | insert only |
| `desired_config` | The row records the committed desired-configuration generation. | one row |
| `source_runtime` | Each row records a producer's cursor, lineage, last successful drain and whether anything is left to read. A full tick writes the rows of the sources that had nothing new in one transaction; `thalamus-payer` writes its own at once, because the transcripts read after it depend on it. For OpenCode the cursor is the last row read, and the lineage its message ID. | upsert |
| `media_feed_cursor` | The row records colliculus's committed unsigned feed sequence, last seen feed id, skipped-local count and `pending_ack` flag for an identified feed. | upsert with each page or feed reset; clear the flag after acknowledgment |
| `media_job_incomplete` | A failed or cancelled job that Voice and Media identified as incomplete only on redelivery (migration 110). | append-only; one row per event |
| `media_entry_held` | Position in the current media feed of each entry that could not be read, as 20 digits, and since when. The acknowledgement stops before the oldest one for at most 30 days (migration 110). | insert with the page; delete when a later start reads the entry, when the acknowledgement passes it, or when the feed starts again |
| `thalamus_payer_cursor` | The row records the payer store incarnation, committed sequence and the separate progress of the run-link backfill. | upsert with each mirror page |
| `thalamus_payer_session` | Each row preserves the declared owner of a THALAMUS session. | insert once per harness and session |
| `thalamus_payer_record` | Each row preserves one payer attempt, including its original usage JSON, after THALAMUS deletes its copy. Schema 119 adds nullable `paid_credits` (`NULL` or `1`) and `provider_paid_credits` (`NULL`, `0` or `1`); older mirrors read null and nothing is backfilled. | insert only |
| `thalamus_payer_run_link` | Each row links a mirrored payer attempt to its turn and, when reported, its run handle. | insert only; invalidates the linked call's Runs atom hour |
| `thalamus_payer_call_identity` | Each row records a ledger event identity claimed by a payer attempt, even before that event arrives. | insert only; once the attempt's link is recorded, only for an event that isn't recorded yet (migration 110) |
| `thalamus_payer_first_seen` | Each row preserves when a transcript call first waited for its payer when its reported time was absent or in the future. | insert once per event |
| `thalamus_payer_coverage` | Each row identifies one payer coverage exception or private replay marker. The private kind `dismissed_without_counts` is keyed by the transcript's event ID: it keeps a reread from reviving a call that could not be counted and lets a later payer row be recognized as late. The private kind `claude_response_settled_early` is keyed by the response's event ID and committed with it: a reread cannot set it aside over later transcript lines once authoritative payer counts have been recorded. Neither private kind contributes to served coverage. | insert once per kind and identity |
| `set_aside_record` | Each row records an unreadable producer record by source and locator, including its reason and observation times. | upsert |
| `opencode_position` | How far each OpenCode store was read, one row per source, store and layout: the last row read, anchors that show whether it is still the same store, the calls that aren't final yet, and what the [second look](harness-readers.md#reading-an-opencode-store-once) covers next (migration 112). | upsert as a whole, with the calls that a page records; deleted when a declared store is no longer declared |
| `read_watermark` | Each row records a reader source's read watermark, the time before which everything in its declared stores is recorded. | upsert by each complete pass; delete at a start, and when the clock was set back behind it |
| `capacity_runtime` | The row records whether the capacity axis is disabled, configured but unavailable, or active. Quota events that bring no new reading move its times at most once in 30 seconds. | upsert |
| `capacity_window` | Each row records a provider account's latest QTA quota window. | upsert |
| `capacity_observation` | Each row records the latest capacity observation for an identity. | upsert |
| `capacity_provider_reading` | Each row records the latest capacity reading for a provider without account attribution. | upsert |
| `window_sample` | Each row preserves a capacity-window observation and its breakdown for a provider, account and pool. | insert; delete only under the quota retention rule |
| `multiplier_observation` | Each row records a daily subscription multiplier observation or an operator recompute that supersedes an earlier observation. | insert only |
| `multiplier_provider_day` | Records that a quota provider's complete set of multiplier observations for a UTC day was written, even if the set was empty. | insert only |
| `credential_window_sample` | Source-instant quota history for readings without an account, identified by provider, local `credential_ref` and pool. Nullable `same_key` is evidence for combining quota windows across computers, not a local series key (migration 123). | insert; delete only under the quota retention rule |
| `person_window_sample` | Source-instant quota history of one person in an account that several people share, identified by provider, account, person and pool (migration 107). An account's readings are here only while its quota source reports several people for it; see [shared accounts](#shared-accounts). | insert; delete only under the quota retention rule |
| `quota_reset_period` | Rebuildable quota history index: for each provider, account or credential, person and pool, stores each reset as a UTC epoch millisecond and the earliest reading that reported it. | insert or lower earliest instant |
| `quota_retention_cursor` | Each row records the exclusive end of the latest UTC hour thinned for one quota stream. Here and in `quota_reset_period`, `person_id` is empty for a whole account or a credential. | upsert with a completed stream-hour |
| `quota_hour` | Derived fold of a finished UTC hour, keyed by account or credential, provider, identity, pool and hour. It includes the fold state before and after the hour. | upkeep adds it; reading inserts and deletes invalidate it |
| `quota_hour_cursor` | Next hour for finished-hour upkeep of an account or credential series. | upsert after a bounded batch |
| `attribution_fact` | Each row preserves one publisher's verbatim fact and indexed subject, parent, workload, task and project evidence. | insert only; corrections append with `supersedes` |
| `job_fact` | Each row preserves a Prefrontal job fact, including its reported lifecycle and attribution in the original body. | insert only; corrections append with `supersedes` |
| `job_fact_replay` | The singleton marks the start of a replay of Agent Coordination's owner facts from the first one. Migration 118 removes it where facts were set aside for their task name, so they are read once more. | insert with the first replay page |
| `placement_fact` | Each row preserves entorhinal's dated project-to-workspace placement and verbatim fact. | insert only; corrections append with `supersedes` |
| `attribution_cursor` | Each row checkpoints one publisher's read name, opaque cursor, through position and last committed read time. | upsert with a changed committed page |
| `attribution_session_ref` | Each row files one session fact under the `session_ref` computed from its runner, harness and session, so resolution can find the fact by that name through an index. Migration 59 fills it in Rust for facts stored earlier, in the migration's own transaction. | insert only, beside its fact |
| `attribution_parent_session_ref` | Each row indexes the computed `session_ref` of a fact's session parent, so linking a parent alias invalidates cached child attribution. Migration 66 backfills the references in Rust and marks child attribution hours affected by existing computed aliases for rebuild, in the same transaction that creates the table. | insert only, beside its fact |
| `session_alias` | Each row preserves a runner/harness-qualified pair of a ledger's recorded session and another published name for it. | insert only |
| `run_event` | Each row preserves a fetched runner lifecycle event and its runner, handle, session, time and terminal evidence. The nullable `budget_run_id` column is for a Third-Party Harnesses end's header, not its execution identity. | insert only, once per event key |
| `thalamus_budget_run_late_id` | The budget run ID first reported on redelivery of an ended turn whose original event lacked it. | reserved for one late ID per turn; does not change `run_event` |
| `run_end_learned` | How a Model Runner run ended, from the last segment of its usage, while its end event is missing (migration 110). The `warm_checked` mark distinguishes segments checked not to be model warm-ups from older rows, which may have come from warm-ups. | upsert by a later segment; deleted when the end event is recorded |
| `execution_local_id` | Each row maps a local execution or runner atom's text kind and name to a positive integer. Reserved nonpositive IDs identify ungrouped call categories and population totals. | insert only; atom identity does not depend on execution membership |
| `execution_key` | Each row preserves an execution's fixed sort time, its current or retired state, and any replacement and state revision. It uses local integer IDs for both the execution and its replacement. | preserve the sort pair; update state on regrouping |
| `execution_revision` | The singleton records the revision served by Runs v2. | advances on projection and derived status changes |
| `execution` | Each row holds an execution's time bounds, last activity, liveness input and resolved attribution. Its indexes use the integer execution ID and dictionary IDs for repeated filter values. | rebuildable projection |
| `execution_start` | Each row stores a live projection row's fixed timestamp and text key, plus its integer execution ID. An unfiltered list walks the primary key backwards to produce descending list order without sorting the matching population. | Inserted or deleted with the projection row. |
| `execution_atom` | Each row ties an integer runner atom ID to its current integer execution ID and records transcript identifiers. | rebuildable projection |
| `execution_runner` | Each row indexes an execution ID and the dictionary IDs for a runner and ledger harness represented in that execution. | rebuildable projection |
| `execution_task` | Each row indexes an execution ID and the dictionary IDs for a workload and task represented in its membership. | rebuildable projection |
| `execution_input_id` | Each row interns an attribution input's source and name, even if it has no published fact yet. | insert only |
| `execution_dependency` | Each row pairs an execution and input by their integer IDs. The reverse index finds executions affected when an input changes. | rebuildable projection |
| `execution_dirty_atom` | Each row queues a run or turn for projection maintenance. | queue |
| `execution_dirty_job` | Each row queues a job for projection maintenance. | queue |
| `execution_turn_calls` | Each row summarizes the calls of a renewed Thalamus turn (migration 127). The summary starts empty on upgrade and is computed when the turn next needs renewal. If another turn also claims one of the calls, the whole turn is counted again. | rebuildable projection |
| `execution_new_call` | Each row names a call whose evidence can change a Thalamus turn's call summary. Both a new call and a late payer link can add an entry. | inserted by ledger triggers; removed when the summary is renewed |
| `summary_value` | Each row assigns an exact stored string an integer identifier, with identifier zero reserved for null. | Builders insert new values. |
| `summary_hour` | Each row records an hour's persistent revision, published revision, format, event count and time extrema. | Triggers advance revisions, and publication records a completed build. |
| `summary_dirty_hour` | Each row identifies an hour that needs a fresh reduction from base rows. | Triggers insert dirty keys, and successful publication removes them. |
| `summary_cell` | Each row holds dimension-keyed event and measurement counters, exact money sums and reason maps for one hour. | Rebuilds replace these rows. |
| `summary_quantity` | Each row holds exact quantities for a cell, role, unit and exponent, including covered population, observation counts and stated-quantity counts. | Rebuilds replace these rows. |
| `summary_money` | Each row holds current-head or adjustment contributions in their actual currency, together with a presence count. | Rebuilds replace these rows. |
| `summary_cost_frequency` | Each row counts an exact current-head value in the dated, complete, currency-known work-class sample. | Rebuilds replace these rows. |
| `summary_atom_hour` | Each row holds the revision of what an hour's calls recorded and of the run or turn each call belongs to. The hour's Runs cells are current only at this revision. | Ledger writes and payer links advance the revision. |
| `summary_audit_state` | The row records the independent audit's cursor, next start time and progress statistics. | The audit updates this row. |
| `rate_era` | Each row caches one served rate-key segment, including absent and refused intervals, separately from ledger prices. The key `requested_mode` holds the mode of a `<base>-<mode>` name that uses its base's rates, and the key `time_windows` holds the dated definitions of the provider's price windows, without their evidence. | Refresher publication replaces changed timelines. A new catalog trust period deletes them all. |
| `rate_model` | Each row records a fetched catalog version, a reference target (an alias, API twin, mode base or vendor model for a sign-in name), and whether the timeline is due for a pass over refused calls. An index finds referring names. | The refresher discovers new models incrementally, continuing between full ticks while pages of 2,000 calls are full, and re-reads them on catalog advances and after a new trust period clears every version. |
| `rate_cache_state` | The singleton records fusiform's rates version (its catalog version from a fusiform too old to serve one), cache generation, call-discovery cursor, twin configuration and the last charge key from before migration 110. | The refresher updates the cache state. The migration records the charge key once so that older refusals can be identified. |
| `rate_dirty_hour` | Each row queues an hour whose list values may have changed. | Price corrections cover the affected time span for the model and its aliases. If only prices for specific cache lifetimes changed, the Tracker skips current summaries with no cache writes that specify a lifetime. A newly read timeline, a change to its price windows or a change to the model an alias points to can affect every hour. |
| `valuation_state` | The singleton records synchronized rate, valuation-config and plan-record generations. | Valuation maintenance and plan-record triggers update it. |
| `valuation_hour` | Each row records an hour's revision, three built generations and independent valuation state. | Ledger and plan triggers invalidate hours; valuation publication completes them. |
| `valuation_cell` | Each row splits a summary key by plan member and subscription ledger record, retaining recorded counters, quantities and currency sums alongside the cell's list value and unvalued reasons. The list value is stored unrounded, in the valuer's numerator units (`ListValue` in `valuation.rs`), and is rounded to whole nanodollars only when a report serves it. | Valuation rebuilds replace these rows without changing spend summaries. |
| `attribution_hour` | Each row tracks an independent attribution revision and completion marks for that revision and the existing summary/valuation hour revisions. The paid-call projection records both the summary and attribution revisions and the exact parts of a split hour. | Builders publish completion marks; attribution changes can invalidate only these projections. An allowance time-zone change invalidates paid marks only for hours whose parts change. |
| `attribution_cell` | Each row aggregates an hour, currency, attribution tuple, provider and model, retaining counters, exact quantities with presence counts, recorded currency sums and the exact metered subtotal before charge bases are combined. | The summary pass replaces these rows from its existing ledger read. |
| `attribution_valuation_cell` | Each row adds the plan member and immutable plan record to an attribution key and retains the recorded payload, exact list numerator and unvalued reasons. | The valuation pass replaces these rows from its existing ledger read. |
| `paid_call_cell` | Each row totals the nonzero recorded USD charges of CortexKit metered calls by payer and attribution cell key, for a whole UTC hour or one part of an hour cut by local midnight. Amounts are exact integer text. | The summary pass fills these rows for all paying keys. A changed summary or attribution revision makes them stale. |
| `paid_key_usage` | Each row totals the allowance quantity by payer and unit for the same parts as `paid_call_cell`. This includes USD and measured units, even for keys with no allowance. | The summary pass fills these rows alongside `paid_call_cell`, under the same completion marks. |
| `attribution_span` | Each row identifies the exact endpoints of a finished run of whole hours within one UTC day and one local day, or a part of an hour cut by local midnight. The calendar uses the computer's allowance time zone and can include hours with no calls. | Inserting an attribution hour or updating its attribution or valuation revision clears the span's built mark. |
| `attribution_span_cell` | Each row holds recorded and list-value inputs by the attribution valuation key without the hour. A run of whole hours merges current hourly rows; a partial hour uses the report's per-call reduction over the exact interval. | The summary pass publishes both sets of cells and their shared built mark together. Rebuilding in a new allowance time zone replaces the old spans once the new ones for that day are ready. |
| `valuation_span_cell` | Holds the ordinary valuation sums by the hourly key without the hour or folder, retaining the plan member and payer. Bounded reports that need neither folder grouping nor folder filtering can use these cells. | Migration 129 marks existing spans unbuilt without filling the new table. Reports use the hourly or live path until upkeep rebuilds the spans. |
| `valuation_run_cell` | Each row holds typed Runs counters, token sums and exact valuation inputs by hour and integer keys for the atom or ungrouped category, provider, model and attribution. Totals scan the counters in this table rather than a copy in a covering index. | The valuation pass replaces these rows. |
| `valuation_run_hour` | Each row records which atom, valuation and attribution revisions the Runs cells reflect, and whether the hour's paid cells have been built. | Runs valuation publishes these marks independently of report valuation. |
| `valuation_run_paid_cell` | Holds the current priced USD metered amounts for managed calls by UTC hour, owner, attribution and paying key, even when the key has no allowance. | Runs valuation builds this alongside the hour's figures. On upgrade, upkeep fills the paid cells without rebuilding existing figures. |
| `valuation_run_dirty_hour` | Each row queues a Runs valuation hour without changing ordinary report cells. | Changes to the inputs queue hours; successful Runs valuation removes these keys. |
| `valuation_run_day` | Each row reduces clean hourly figures in integer columns for a UTC day and owner ID, including execution, ungrouped category and population totals. A bit mask records which hours are pending valuation. | The Runs day pass replaces these rows. |
| `valuation_run_day_dirty` | Each row queues a UTC day and owner for rebuilding, with a revision fence. | queue |
| `valuation_run_hour_global` | Each row reduces a clean hour's figures for an unfiltered population. | The valuation pass replaces these rows. |
| `runs_extra` | Each row identifies the sparse detail associated with a Runs cell or rollup. Cells with only ordinary integer figures do not need a detail row. | Deleting the parent cell removes its detail group. |
| `runs_extra_money` | Each row holds an exact amount for a currency other than USD, or a USD sum too wide for one integer. | Deleted with the detail group. |
| `runs_extra_credit` | Added in schema 120. Holds the recorded paid-extras subset for a Runs detail group as exact counts and wide money sums. Only groups with paid extras have a row; the migration backfills nothing. | Deleted with the detail group. |
| `runs_extra_quantity` | Each row holds a token observation that needs an exponent, a wider sum, an uncommon role or unit, or an unknown count. | Deleted with the detail group. |
| `runs_extra_weight` | Each row holds a nonzero exact fee allocation numerator and an interned plan member for a Runs cell or rollup with multiple members. | Deleted with the detail group. |
| `runs_figure_state` | The singleton tracks changes to ledger summaries, attribution, rates, plans and key allowances that invalidate cached Runs totals. | Triggers advance its watermark, and the Runs watch sends a notice when it moves. |

Runs cells are built once an hour has ended, also between full refresher ticks.
Undated calls are built whenever they change. Runs reads the running hour and
queued hours from the ledger, and commit notices do not wait for a build.

Migration 78 marks built valuation hours for rebuild if they contain a
Colliculus call with media selectors and a cache-write or reasoning token
measurement. The rebuild applies the corrected list valuation for those tokens.
The migration leaves ledger facts and spend summaries unchanged.

The payer store's incarnation identifies one database history. THALAMUS changes
it when the database is replaced or restored, so a reader starts again at the
lowest sequence instead of skipping a newly reused sequence number. The mirror
keeps attempt identities across incarnations to prevent duplicate calls.
Schema 81 adds a partial index on `thalamus_payer_record` by harness, session
and recorded time for keep-warm rows (test: `schema_v81_indexes_existing_keep_warms`).

The attribution tuple is (alfonso, parent_alfonso, workload, project_id, workspace).
`alfonso` identifies the owning Fonso (a long-lived AI partner); `parent_alfonso`
identifies the Fonso that owns the launching subject, which can differ from the
child's owner.
Calls write the all-null tuple, represented by value id zero, only when no
publisher fact, BROCA stamp or media caller record supplies attribution. Task
remains in publisher facts but is not part of this projection because it can
be unique per run. Ordinary summary and valuation keys and summary format 6
are unchanged. Migration 58 only adds tables:
it preserves every existing row, including ordinary report caches. The summary
and valuation backlog builders fill the new projections. When an hour's ordinary
summary or valuation is stale, its pass builds both projections from one ledger
read; when it is current, the pass writes only attribution cells. Attribution
grouping and filtering use these split keys, with bounded hour reductions while
stale, leaving ordinary report rows and keys unchanged. The public attribution project dimension is
`project_id`; legacy `project` remains the ledger's recorded folder.

Scheduled full refreshes page prefrontal, basal and magic-context's
`attribution.read` and entorhinal's `placement.read`, committing each page with
its opaque cursor. Routes and event wakes use the current `prefrontal` module
ID; facts and cursors keep the stored publisher key `prefrontal-core`. A terminal
null `next` retains the request cursor; unchanged
replays open no write transaction. A publisher whose `through` is below a numbered
stored cursor came back from an older backup and is read again from the start. Refusals and missing publishers leave cursor
and health unchanged. Invalid facts, naming violations, cross-publisher subject
claims and changed bodies for known identifiers go to `set_aside_record`, whose
per-source counts appear in ledger coverage. Workload names contain lowercase
letters, digits, underscores and hyphens, at most 64 bytes; task names also allow
dot-separated components, at most 128 bytes. Missing runners are never inferred
from a harness. A runner-less session subject is set aside; a runner-less parent
keeps the fact but is separately counted and cannot supply a parent Fonso.

An attribution correction's known `supersedes` target must have the same
publisher and exact published subject; placements require the same publisher
and exact `project_id`. Otherwise the correction is set aside with reason
`supersedes_other_subject`. An unknown target keeps the correction pending;
the reference is checked when that target arrives. A later-disproved claim
remains as immutable evidence but no longer participates in resolution, is
counted in coverage, and dirties the hours it used to own.

The existing THALAMUS roots readers append OpenCode shared-store session/ref
pairs and Claude Code owner-session/host-UUID/ref pairs. Resolution looks up only
the subjects, alias components and projects a build or report asks about, through
their indexes, and remembers each answer for that build or report, so its cost
follows the distinct subjects in the hour, not the stored history. A call matches its
BROCA run, then session, then flow. A fact's own session and the shared runner
crate's `session_ref` meet the ledger session and its aliases. Reference inputs
remain exactly as published; only lookup runner labels normalise
`thalamus-harness` to `thalamus`, and host harness spellings need not agree.
Each subject's newest unsuperseded fact wins. Parent ownership comes from that
parent's own winning fact, and placement is selected at the call's occurrence
time, so a project move splits an otherwise unchanged session.

Committing facts, aliases or placements advances only `attribution_hour.revision`
for potentially affected ledger hours. Session, run and flow invalidation uses
the existing context/time indexes; placement uses the project's fact subjects
from its effective time, including a superseded placement's earlier window.
Ordinary summary and valuation revisions do not change. Stale attribution reads
reduce only their affected hours; cached reads seek the split tables' primary
keys. List values and subscription fee allocation reuse the ordinary arithmetic
and unfiltered subscription-pool day totals. If a new breakdown needs a price
timeline that the catalog must supply again, both views mark that hour's list
value and the affected plan fees as pending. The breakdown keeps the recorded
usage and its summary keys until the price arrives, so a report can identify
the affected plans without reading the calls again.

`attribution_cell` and `attribution_valuation_cell` are rowid tables. Each keeps
its logical composite primary key enforced by a unique index. Their larger
local records reduce JSON payload overflow compared with WITHOUT ROWID
indexes. These physical choices change neither key values nor payload bytes,
and do not change either ordinary cache table. A query-plan test checks that
replacing one summary hour uses its unique index, not a table scan.

## Immutability

Triggers abort the change with the trigger's name as the error. "Insert only"
in the table above means both of these exist:

- `usage_event_no_delete`, `measurement_no_update`, `measurement_no_delete`
- `chargeability_transition_no_update`, `chargeability_transition_no_delete`
- `priced_charge_no_update`, `priced_charge_no_delete`
- `adjustment_no_update`, `adjustment_no_delete`
- `statement_no_update`, `statement_no_delete`, `statement_line_no_delete`
- `match_attempt_no_update`, `match_attempt_no_delete`
- `statement_import_no_update`, `statement_import_no_delete`
- `multiplier_observation_no_update`, `multiplier_observation_no_delete`
- `account_subscription_no_delete`, `credential_subscription_no_delete`
- `step_detail_no_update`, `step_detail_no_delete`
- `attribution_fact_no_update`, `attribution_fact_no_delete`
- `placement_fact_no_update`, `placement_fact_no_delete`
- `session_alias_no_update`, `session_alias_no_delete`
- `attribution_session_ref_no_update`, `attribution_session_ref_no_delete`
- `attribution_parent_session_ref_no_update`, `attribution_parent_session_ref_no_delete`

Each of these tables also has a `BEFORE INSERT` trigger named
`<table>_insert_once`. The same protection applies to `step_feed`, whose rows
cannot be updated but can be deleted for retention.
The triggers refuse an insert that collides with an existing unique identity,
including secondary and partial unique indexes and hidden rowids. This stops
both `INSERT OR REPLACE` and `REPLACE INTO` from silently deleting the old row
and inserting new content. SQLite normally skips delete triggers for those
implicit deletions when `recursive_triggers` is off. The insert-once guards
work even for an external writer with that default setting; connections do not
need to enable recursive triggers.

A duplicate insert raises `ABORT` even with `INSERT OR IGNORE` or
`ON CONFLICT DO NOTHING`. Ledger redelivery and other idempotent writes must
look up the existing identity before inserting, as the ingest and statement
paths already do. Mutable queues, cursors, capacity observations and hourly
summary tables retain their existing conflict handling. Migration 31 adds only
triggers and does not rewrite stored rows. Tests named `<table>_refuses_replace`
exercise both replacement spellings and compare every stored column before
and after each refusal.

`usage_event_update_guard` lets exactly three columns of an event move, all
projections the ledger maintains: `pricing_generation` advances by one per
pricing act, `charge_basis` changes only together with that step (a basis
correction), and `currency` moves from null to one value once. Every
producer field, including `runner`, `auth_selection`, `resolved_credential`, `flow_ref` and BROCA's
charge-basis provenance, is write-once. `statement_line_update_guard` keeps line content
fixed while the match projection moves. `account_subscription_update_guard`
and `credential_subscription_update_guard` allow one change: closing an open
plan.

A correction to any of these tables is a new row, never an edit. Tests:
`usage_event_delete_is_refused_without_effect`,
`measurement_delete_is_refused_without_effect`,
`chargeability_transition_delete_is_refused_without_effect`,
`priced_charge_update_and_delete_are_refused_without_effect`,
`statement_content_and_history_are_immutable_without_effect`,
`storage_update_and_delete_guards_preserve_subscription_history`,
`schema_v13_provenance_columns_start_null_and_are_immutable`,
`schema_v26_adds_a_null_flow_ref_keeps_every_row_and_guards_it`,
`schema_v46_adds_a_null_resolved_credential_and_guards_it`.

`usage_event.runner` (schema 50) is nullable `TEXT`: `broca`, `thalamus` or
`colliculus` identifies the runner that ran the call; null means no runner was
recorded. A call is unmanaged only if its runner is null and its producer is
`claude-code`, `codex`, `opencode`, `opencode-v2`, `pi`, `gemini`, `goose`, `omp`
or `kimi`. This is the same split used by Runs and `spend.report`. A null runner
on a service push or a `broca` call does not make it unmanaged.
The recording reader sets the label, including `thalamus` for a local harness
session declared by Thalamus. Push ingest leaves it null. The value is
write-once, including null: later declarations or redeliveries never change
it, and a different computed runner on redelivery is not a contradiction.
Migration 50 labels historical BROCA, Thalamus-harness and Colliculus producer
rows directly. Other producers receive `thalamus` only when their producer and
session match a harness and session in `thalamus_payer_session` or
`thalamus_payer_record`, or their producer and producer reference match a
harness and non-null `step_ref` in `thalamus_payer_record`. The reference match
also covers Claude Code calls stored under an owner session instead of the
payer's native session. Matching the harness prevents a session id shared by
different harnesses from mislabelling a call. All other historical calls remain
null. Deleting payer history cannot erase a recorded label.

`usage_event.resolved_credential` (schema 46) is nullable `TEXT`, carried
verbatim from a BROCA session fact's `resolved_credential_id`: the vault
credential that paid, which can differ from the admission routing name in
`auth_selection`. Missing values remain null, never a copy of `auth_selection`.
Other producers and existing rows remain null; no rows are backfilled. Like
`auth_selection`, a stored null accepts a later value on redelivery without
changing the row. A stored value contradicted by a different or absent value
goes to `rejected_delivery`.

`usage_event.flow_ref` (schema 26) names the BROCA flow a batch call was made
in. A BROCA batch fact sets exactly one of `run_ref` and `flow_ref`: a call
made inside a run stores the run and a null `flow_ref`. Every other
event, including every event recorded before schema 26, has a null
`flow_ref`. Schema 26 added the column without rewriting any row and recreated
`usage_event_update_guard` with `flow_ref` listed beside `run_ref`. A
redelivery whose `flow_ref` differs from the stored one is a contradiction and
goes to `rejected_delivery`, like any other payload field.

`step_detail` (schema 27) holds what a harness reader keeps beside an event
for cache diagnostics: OpenCode's `finish`, Pi's `stopReason` and Codex's
`model_context_window`. It is a side table because redelivery compares every
`usage_event` field: a reader that began storing a new event field would make
every event it recorded earlier look contradicted. A row is written in the
transaction that records its event, only when a field is present. An exact
re-read may add the row an older event lacks; it never changes a row, and
the table is never part of the redelivery comparison. Claude Code and Oh My Pi
keep their stop reason in `usage_event.terminal_status`. For a Claude Code response
of several turns, migration 110's `message_entries` holds their number. Such a row
repeats the stop reason in `finish`, because a row needs that or a context window.
Schema 27 also adds
the index `usage_event_session_time` on `(session, occurred_at_ms)` for the
cache-diagnostics reads. Tests: `step_detail_refuses_update_and_delete`,
`a_redelivery_adds_missing_step_detail_but_never_changes_it`.

When an exact re-read adds detail for an already published call, the feed
consumes the queue entry as it appends the updated step and advances its
late-detail cursor. A failed append leaves the entry for retry. The underlying
`step_detail` row remains when the queue entry is deleted.

`cache_step_sequence` supplies a durable commit-order cursor for ledger events.
Migration 28 seeds existing events with `cursor = event_key`. The event insert
trigger allocates later cursors from an `AUTOINCREMENT` sequence. Migration 33
removes abandoned BROCA diagnostic storage and rebuilds the cursor table with
only event keys. It preserves every cursor and the sequence high water, even
when that high water exceeds every surviving cursor. The migration refuses
stores containing BROCA diagnostic cursor rows rather than discarding them.
A step of a chat on Model Runner is a single-share BROCA attempt with an
`attempt_id` in `broca_attempt_detail`. It has the cursor of its event. The cursor mapping is
separate from spend and survives process restarts.

`cache_read_session` and `cache_read_step` (migration 44) are a derived
projection of cache-read facts that `usage_event`, `measurement` and
`cache_step_sequence` already hold. After every commit that touches a
session, and for `usage.cache.steps` and `usage.cache.sessions`, cache
diagnostics need two facts about the session: the last step before a point
that reported a cache read (the verdict baseline), and whether a dated step
ever read a positive number of cached tokens, or did so at or below a cursor.
Read from the ledger, both walked the session's whole history when it had no
such step. `cache_read_step` holds one row per dated step with a
`cache_read` measurement of exponent 0, zero reads included, keyed by session,
time and event key, so the baseline is one backwards seek. `cache_read_session`
holds one row per producer and session with such a step, and
`first_positive_cursor` is the smallest cursor of a step whose measurement is
above zero, or NULL. The `cache_read_projection` trigger on `measurement`
insert maintains both, so a late measurement for an old event or a step with
an old time is covered. An event's producer, session and time never change and
measurements are insert-only, so no other write can change the projection.
Antigravity's steps share their producer, `thalamus-harness`, with calls that are
no steps, so their reads look up each entry's event and payer record and pass
over the others. A chat on Model Runner shares its rows with the older sums of
whole runs, which can number thousands and all come before its first attempt. Its
reads look up each entry's attempt and go from the newest entry back, so a page
costs the same whatever the chat's length, and only the page that reaches the first
attempt passes over the sums. The exception is a chat whose attempts report no cache
reads, or only zeros, after sums that did: there each page passes over those entries.
The migration backfills both tables from the ledger; on a synthetic store of
2.05 million calls with a cache read each, that took about 31 seconds. A future
migration that rebuilds `measurement` must recreate the trigger. No index is
added to `usage_event`, `measurement` or `priced_charge`. Tests:
`projection_reads_serve_exactly_what_the_ledger_walks_served`,
`the_projection_migration_backfills_what_the_trigger_maintains`,
`a_session_without_cache_reads_costs_the_same_whatever_its_history`,
`a_model_runner_page_costs_the_same_whatever_the_chats_length`.

`step_feed` (schema 29) is the live step feed. In the transaction that
records steps, astrocyte recomputes the served rows of each session that gained
or changed steps and appends the rows whose served fields differ from the newest
row stored for the same `(harness, step_ref)`. A transaction of its own would
cost as much as the ledger's, however little is in it. `feed_cursor` is
an `AUTOINCREMENT` key, so cursors grow in commit order, survive restarts and
are never reused. `row_json` is the row without its cursor and event-only
evidence; reads join the retained evidence and newest stored cause.
`step_feed_no_update` refuses updates; rows committed more than 24 hours ago
are deleted, at most 1,000 at a time, by the first commit after a minute has
passed since the last deletion, or by the next one if the batch was full. Reads
and verdicts skip expired rows that are not deleted yet. `step_feed_state` holds
the cache cursor the feed has caught up to and `pruned_through`, the newest
deleted feed cursor. A read from below the newest expired cursor is refused
`cursor_expired`. The append runs in a savepoint: if it fails, the steps still
commit, the cache cursor stays where it was, and the next commit catches up.
A transaction without a new step or a late detail leaves the row as it is.
Migration 29 starts the feed at the store's current cache cursor, so an
upgraded store does not replay its history. The first commit after a start and
the registration with the daemon appends the last day's Antigravity steps that have no row yet.
Migration 32 adds the `(harness, session, feed_cursor)` index so filtered live
reads seek directly to a session's rows rather than scanning the feed.

Migration 51 adds `step_evidence`, `step_digest` and `step_cause` without a
backfill. Step events are not replayed, so their facts must survive the feed's
one-day window and a durable row replacing a runner hint. Evidence expires
30 days from when the step first reached the feed, even if the event evidence
arrives after a file-only row. The feed's prune also considers the oldest
1,000 evidence keys and deletes expired rows in that batch, never scanning
all retained evidence to discover that nothing expired. Indexed delete/update
triggers reclaim only the old row's tool/system digest keys when their last
reference is gone. Digests are not copied into feed JSON. File-only rows keep
an empty evidence object and an unknown runner identity, preserving their first
feed cursor without inventing facts.

Migration 52 backfills ordering keys from retained evidence and each identity's
latest feed row, creating empty placeholders for feed-only identities. Rewrite
neighbours seek the `(harness, session, runner, order_ms, first_feed_cursor)`
index, where `order_ms` is request start when known and occurrence time otherwise.
Null runners compare only with other null runners. Steps a runner marks
`warm_up` (keep-warm requests it sent itself) stay in the chain like any other
step, because they refresh the cache the next step reads.
Separate indexes locate the latest earlier runner-only step, the latest earlier
cache report, and any positive cache read for the session's cache verdict.
These three witnesses span runners and use occurrence time, with equal times
resolved by the latest emission cursor. Feed insert triggers maintain the
source, occurrence time, cache flags and latest cursor even for corrections or
file replacements. Deleting the latest feed row clears its live cursor, removing
the identity from all live comparison indexes without deleting its retained
evidence. Evidence and its ordering keys share the bounded 30-day prune. If a
recent feed replacement outlives the original event evidence, that bounded
deletion restores only an empty, unknown-runner placeholder from the retained
feed rows, anchored to the latest feed commit. Its first cursor falls back to
the minimum retained feed cursor, as for a row without event evidence.

The shared `cortexkit-usage-steps` function computes rewrite causes at feed
append or replacement. It compares distinct steps in the same harness/session
and runner, warm-ups included, by request start (occurrence time when unknown),
then first feed cursor. For expiry, the newest positive cache read among the
eight latest mirrored Thalamus keep-warms in the gap between the steps in the
same harness and session substitutes its recorded time for the previous step's
finish time. Unknown runner identities compare only with other
unknown runner identities. A late insertion or replacement also rejudges the
following step. When late evidence changes a step's runner or request start,
the successor at its old comparison position is rejudged too. `step_cause`
appends only when the computed cause changes;
null records a correction to no cause. Its `no_update`, `no_delete` and
`insert_once` guards refuse editing, deletion and replacement by either the
integer primary key or its rowid alias, even with recursive triggers disabled.
Causes are kept forever after evidence and feed rows expire. Cache-history
reads join causes by `(harness, step_ref)` and never infer them from the ledger.
Tests: `rewrite_recorded_replacement_keeps_evidence_and_cause`,
`rewrite_cause_survives_evidence_and_feed_pruning`,
`rewrite_evidence_pruning_is_bounded_at_two_history_sizes`,
`rewrite_previous_step_is_scoped_to_runner_even_with_shared_host_session`,
`rewrite_late_step_recomputes_its_successor`.

`opencode_position` (schema 112) holds the place of the reader in each OpenCode
store. The user's own store has the source key `opencode` or `opencode-v2` and an
empty `store_path`. The private data folders of the sessions that thalamus-harness
runs (see the [contract](thalamus-opencode-sessions-contract.md)) share the key
`opencode-thalamus` and have their canonical folder path there. `layout` is
`opencode-1` or `opencode-2`.

- `read_rowid`: every row up to this row number was read.
- `anchors`: some of the rows that were read, as `[[row number, message ID], …]`,
  oldest first. They show whether the store still has the numbering it was read in.
- `open`: calls that were read and aren't recorded yet, as
  `{message ID: [row number, first seen]}`. They still run, or they wait for their
  payer record.
- `look_from`, `look_through`, `looked_at_ms`: the rows after the first through the
  second are read once more, a day after the time. The time is null until the store
  was read to its end once.
- `reader_version`: a position that an older version of the reader wrote keeps only
  its open calls.

The row is written as a whole in the transaction that records a page. It doesn't
depend on the source's `source_runtime` row, which is removed when the source is
switched off or its store is away. A declared folder's row is deleted once the folder
is no longer declared, because a new session always gets a new folder.

`read_watermark` holds one row per reader source. `watermark_ms` is the
start of the source's latest complete pass over every declared store minus 60
seconds, and `updated_at_ms` is that start. Both are written only in the
transaction that records the pass, after every store's own transaction has
committed. Each complete pass replaces them, so a pass after the clock was set
back lowers the watermark. A start deletes both rows, because the clock can have
gone back and forth while astrocyte was stopped, which nothing shows afterwards. While `updated_at_ms` lies
ahead of the clock the source counts as having no watermark, because new logs
can carry times that the row already covers. A full refresher tick deletes such
a row, so it can't come back when the clock has caught up. No row means no
complete pass since the start, or since the clock was set back. Excluding the
source in `harness_ingest`, or the roots file disappearing, leaves the row
unchanged. Tests: `the_watermark_is_set_only_after_the_pass_commits`,
`a_complete_pass_after_the_clock_was_set_back_replaces_the_watermark`,
`a_full_tick_deletes_marks_ahead_of_the_clock`,
`a_start_serves_no_mark_before_a_new_complete_pass`,
`the_watermark_is_none_before_the_first_complete_pass`.

## Event identity

An event's natural key is `(producer, producer_lineage, producer_ref)`.
`event_id` is the SHA-256 of the key's canonical JSON. `producer_lineage` is
optional and its absence is part of the key's shape: an absent lineage omits
the field, so it never equals an empty-string lineage. A lineage separates
reference spaces that restart (a rebuilt producer store); a producer whose
references are already stable sends none. `producer_ref` is stored verbatim.
Neither `auth_selection` nor `resolved_credential` is part of the identity.

Uniqueness is enforced through `event_id`: ingest's only writer stores the
hash of the key and never an id supplied by its caller, so `UNIQUE(event_id)`
refuses a second event with the same key. The table's
`UNIQUE(producer, producer_lineage, producer_ref)` also holds for keys with a
lineage; it does not for keys without one, because SQLite treats nulls as
distinct. Schema 25 dropped the partial index that used to duplicate that
check.

A second delivery of an existing key is compared with the stored payload. An
identical payload is an exact redelivery and changes nothing (a pushed one
adds a `redelivery_log` row; a file re-read adds none). A different payload is
written to `rejected_delivery` and the stored event stays. The charge basis is
compared with the one the producer first sent, not with a later decision or
correction. That basis comes from the call's `charge_basis_decision` row, or
otherwise from a charge written before the first `spend.basis.correct`. If a
call without a decision was corrected before it was priced, its original basis
was not kept, and only the other fields are compared. For a call recorded with
credit evidence, both flags and their presence are part of the comparison too,
after dropping marks on ineligible provider and credential pairs. A redelivery
whose credit evidence differs, whether a mark appears, disappears or changes
which flag carries true, goes to `rejected_delivery` with its `plan_credit`
object in the payload rather than correcting the call's basis. The same check
runs in BROCA's attempt comparison before ordinary event comparison. Tests:
`identity_hash_bytes_match_persisted_format`,
`schema_v25_keeps_lineage_absent_keys_unique_through_the_derived_event_id`,
`lineage_absent_and_empty_string_lineage_are_distinct_stored_events`,
`same_identity_different_payload_is_quarantined_without_overwrite`,
`read_exact_redelivery_writes_no_redelivery_log_row`,
`identical_retry_without_a_provider_is_an_exact_redelivery`,
`identical_retry_after_a_basis_correction_is_an_exact_redelivery`,
`transcript_reread_after_a_basis_correction_is_an_exact_redelivery`,
`plan_credit_ordinary_redelivery_conflicts_keep_first_evidence_and_quarantine_flags`,
`plan_credit_broca_credit_conflicts_and_exact_repeats`.

`prior_event_ref` names an earlier event of the same producer and lineage.
When the referring event's quantities agree with its target, the pair settles
chargeability; a contradicting quantity becomes `quarantine_evidence`. A
reference whose target has not arrived waits for it.

## Measurements

A measurement is `(event_id, role, unit)` with `kind`, `source` and a
quantity `quantity_units × 10^quantity_exponent` (exponent -9 to 0). Both
quantity parts are present or both are absent. An absent quantity means the
producer reported the role but no usable number; it never prices and is never
zero. Token roles are disjoint: `input`, `cache_read`, `cache_write`,
`output`, `reasoning`. How each harness's counters map onto them is in
[harness readers](harness-readers.md).

Observed measurements are never priced and are reported as `observed_only`
when they are the only measurements on an event, or in runs' unpriced counts.

## Charge basis

Migration 102 adds Vault and catalog source labels without changing any prior
decision rows. The Tracker decides the basis for a new call at intake and
records it in `usage_event.charge_basis`. It uses `resolved_credential`, falling back to
`auth_selection`, to find the paying credential in its latest successful Vault
listing. A known answer wins, even for a late call. The recorded source is
`vault:override`, `vault:plan`, `vault:method`, or `vault:unknown` if only the
source is absent or unrecognized. Each applied listing's answers are saved in
`vault_charge_basis_cache` (migration 103), and startup loads them before any
call is recorded, so calls recorded after a restart and before the Vault answers
again use the last listing's answers.

If the Vault answer or credential is absent, the Tracker looks for dated
catalog facts at the call's occurrence time. It checks the paying login's Vault
plan first (`catalog:plan:<provider>/<tier>`), then the provider and sign-in
method (`catalog:pair`). A loaded catalog with no applicable fact gives
`unknown` (`none`). If no catalog facts are loaded, the producer's basis stands
(`producer`). Without a provider or sign-in method for the catalog lookup, the
supplied basis is kept. A paying credential names a sign-in method only in the
Vault's id form `<method>:<provider>[:<label>]` with a Vault method (`apikey`,
`chatgpt`, `oauth`, `antigravity`, `gateway`), so a sign-in plugin's own value
such as `cred-1` keeps the producer's basis (`producer`), although the decision
still records its text before the first `:` as the sign-in method. An omitted
producer basis is stored as `unknown`.

Intake does not call either peer from its write transaction. Startup loads the
last good catalog copy if it can, and failed refreshes keep the last good
answers. Later changes do not re-decide or reprice existing calls, except those
whose decision was [deferred](#catalog-trust). Calls from
before the Tracker priced from its intake decision (schema version 99) keep
their stored basis even if a diagnostic decision row disagrees.

`charge_basis` is one of:

| Basis | Meaning | Pricing |
|---|---|---|
| `metered_api` | Billed per token at list price | Catalog rate; `priced` or `unpriced` |
| `subscription_included` | Covered by a subscription plan | `covered` at zero when a plan is in force at the event's instant; else `unpriced` with `no_subscription_in_force`. |
| `unknown` | No basis was established | `unpriced` with `charge_basis_unknown` |

Calls with the basis `unknown` count toward no spend limit, so
`spend.limits.status` lists those of their API keys that the Vault holds as
[`unknown_payer`](module-surface.md#status-events-and-watch).

### Catalog trust

The Model Catalog withdraws its trust when a signing key is compromised. Its
trust file, `fusiform/catalog-trust.json` in the CortexKit data folder, names the
state and an opaque id for each period of trust. The refresher reads it at most
once a second: at the start of each full tick, before pricing and the multiplier,
and on a `catalog_trust` bus event. `fusiform-protocol` owns the format and the
rule that judges copies read under an earlier id.

- **Verified, with the held id:** nothing changes.
- **Verified, with another id:** one transaction gives up every copy derived from
  the catalog and records the new id. The rate timelines, the (provider, sign-in
  method) facts and the plan facts are deleted. The Vault's saved answers are
  retired, except those with source `override`; their rows stay, because the
  person's allowance settings on those keys remain in force. In-memory copies go
  too: price windows kept by the pricing pass, and retry waits. The units that each
  provider bills stay in use until the catalog answers again, so a free amount in a
  unit that isn't billed doesn't turn into free units that don't exist. A failed read
  is logged once per provider until one succeeds. Test:
  `allowance_unit_that_is_not_billed_stays_so_until_the_catalog_answers_again`.
  Everything is read again even if the rates version did not
  move, and the Vault is asked for a new listing at once. A data reply from another period is refused, so one
  result never mixes two periods, and a paged read starts again from its first page.
- **Withdrawn:** calls are still recorded, but no catalog data is requested. The
  pricing pass leaves its queue alone, rate timelines and new multiplier days
  wait, and nothing is written as unpriced because of it. A `catalog_withdrawn`
  refusal or status reply counts at once and is saved before anything else, so
  a restart does not forget it. Only a verified state ends it, not a missing file
  or a reply from an older catalog.
- **First release pending:** the copies are dropped and pricing waits. This is not
  reported as a withdrawal. Every new computer starts like this, for a few seconds
  or until the catalog's server can be reached. Calls of that time are deferred with
  the source `catalog_trust_changed`, unless the Vault has an answer. Test:
  `calls_before_the_first_catalog_release_get_their_payer_and_price_after_it`.
- **File missing:** `catalog.status` is asked. A reply with no `trust` comes from an
  older catalog, which works as it did before. If there is no reply, or the file
  can't be decoded, trust can't be checked: work waits as during a withdrawal, but
  the reason is `catalog_trust_unreadable`.

During a wait, a Vault answer with source `override` still decides a call, since
it is the person's own setting. The Vault's other answers and the catalog's rules
don't. The call is recorded as `unknown` with the source `catalog_withdrawn` or
`catalog_trust_unreadable`, and queued in `charge_basis_deferred`. A call whose
sign-in method nothing judges keeps the producer's basis as usual.

Once trust is back, two gaps remain until everything has been read again, and
calls that fall into them are deferred with the source `catalog_trust_changed`.
While a trust id is held, its state is verified and there are no charge-basis
facts, the facts are still on their way, so the producer's basis doesn't stand;
this comes from stored values and holds after a restart. While the Vault's answer
for a credential is retired, the new catalog facts may decide the call, but if
they give no basis the call waits for the Vault's next listing. A listing that
was requested before the trust period changed does not count.

Once the catalog is usable, each full tick decides waiting calls in recording
order, for up to two seconds, with the usual inputs. Calls that only the Vault can
judge wait until it has listed in the present trust period. A known basis is applied as a
basis correction, which appends the call's first charge rows with origin
`basis_correction`; its decision row keeps the deferred source. A call that is
still unknown, has nothing billed, or was corrected by an operator meanwhile only
leaves the queue. Recorded charges are never repriced because of a withdrawal.

`spend.ledger.coverage` and the health metrics report the wait; health status does
not change. Tests: `refresher/catalog_trust_tests.rs`.

Coverage, call valuation and subscription reporting all use `match_plan` to
choose which plan covers a call. A hand plan in force on the event's account wins.
If there is no exact account
plan, a hand plan on another account wins over a Vault plan when a history row
for the event's paying credential names one ID as its `account_id` and the other
as its `person_id`, and the account ID is exactly the person ID followed by a
colon and a non-empty rest. A Claude account ID has that shape because it names
the person within an organization. A ChatGPT account ID names a shared workspace
that several people can sign in to, so its `person_id` is recorded but never
makes the workspace and a seat aliases of each other. Successive accounts on a
credential do not establish this
link on their own. Of multiple matching alias hand plans, the latest start wins,
then the smallest account ID. The paying credential is `resolved_credential`
when recorded and `auth_selection` otherwise.
An event without an account can match a credential plan but cannot inherit a
hand plan through an alias; an event with neither identifier is never covered.
Without a matching account or alias hand plan, Vault matching still prefers the
paying credential to a single unambiguous credential plan for the account. When
several plans in force on the account belong to different people of it, the one
that started first covers a call that names only the account, then the one with
the smallest credential ID.
Transcripts alone leave the basis `unknown`, because they do not say how the
call was paid for. A matching payer fact can identify the paying login before
the first write. For a Thalamus call with a non-standard applied tier, the payer
also names the catalog provider, model and requested mode. Like Model Runner
calls with no reported level, these calls use the requested mode for pricing
and list value, except that requested-only `flex` and `spot` use standard rates.
This avoids counting on a discount the provider may not have applied. Other
non-standard modes use `rate.<role>.mode.<mode>` and remain unpriced if the
matching rate is missing. The charge explanation still names the recorded mode
as `requested`, not `served`. Codex and Claude Code session files state the
[speed of their calls](harness-readers.md#the-speed-of-codex-and-claude-code-calls),
and the same rules price it; for Claude Code it is `served`. Standard calls use the base rate. A pricing act
with no `occurred_at_ms` records `undated_event`. The automatic pass skips
calls whose basis is unknown.
A call whose model name is `<base>-<mode>` and has no catalog row is priced from
the base by the [mode name rule](subscription-multiplier.md). The recorded name
does not change. `catalog_entry.mode_name` holds the base and the requested mode.
A dated read does not show aliases, so a call whose name is a current alias of
the base, or got its own row only after the call, is also priced by this rule.
A metered event is stored `unpriced` with `no_catalog_coverage` when the catalog
has no row for its model at the time of the call. The catalog says that in two
ways: it refuses the dated read of a model that it never saw, without identifying a
history boundary, and its reply is empty for a model that it learned after the
call. Both store no catalog source and no entry. Up to version 0.1.0 an empty reply
was stored as `no_rate`; now `no_rate` means that a row exists without a usable
rate or that a [credit billing rule](#schema-119-credit-marks-on-plan-sign-in-calls)
is missing. A call carried after undoing a restore may already have a currency because
it has a producer correction. If the catalog prices the call in another currency,
the pass records `no_rate` and keeps `catalog_currency_mismatch` and the recorded
currency in `catalog_entry` instead of pricing the call in the other currency.
[A price added later](#prices-the-catalog-adds-later) can count for an event without
a price only if it covers the event's time. Fusiform can extend its history
backwards, so `catalog_pre_history` requires a status read in the pricing pass
or a dated refusal that puts the event before the history start. Only
Fusiform's own history-boundary refusal counts: the `no_coverage` code, whose
stated history start is later than the event's instant. A `bad_request`, or a
refusal whose text merely mentions a history start, leaves the event queued. A
cached boundary by itself cannot finish the event. The pass checks outside the ledger
transaction and can share one `catalog.status` reread across events. If the
reread fails or spends the pass's time budget, the events stay queued. After a
successful reread, later passes use dated reads without repeating the status
request until a status poll sees a changed history start or rates version.
BROCA states a basis per fact, and callers of `spend.event.ingest` state it in
the request. An operator changes an event's basis with `spend.basis.correct`; see
[operations](operations.md).

## The priced-charge chain

Each billed measurement can have one chain of `priced_charge` rows. A row's `outcome` is
`priced` (has `currency` and `charge_nanos`), `covered` (zero, with the
plan's currency) or `unpriced` (has `unpriced_reason` and no money). The
`origin` names the act that wrote it: `pricing_pass`, `operator_reprice`,
`basis_correction`, or `unattributed` for rows written before origins were
recorded. Every row carries the event's `pricing_generation` and
`charge_basis` at the time it was written (trigger
`priced_charge_matches_event_generation_and_basis`).

A later row names the local integer `charge_key` it replaces in `supersedes`.
A scalar FK and `priced_charge_supersedes_same_measurement` insert trigger require
an existing predecessor on the same `(event_key, role, unit)`, even when FKs are
deferred. `supersedes` is unique among the rows that name one, so a chain never forks. Event digests remain
TEXT served identities and dedup keys; every child stores the local `event_key`.
Charge digests are not stored. The first charge in the sequence has `supersedes IS NULL`; the trigger
`priced_charge_insert_once` allows one such row per measurement.

**The current head is the row no other row supersedes:**

```sql
SELECT * FROM priced_charge pc
WHERE NOT EXISTS (SELECT 1 FROM priced_charge child WHERE child.supersedes = pc.charge_key)
```

`supersedes IS NULL` selects each chain's original, not its head. Every
report, the verdict and pricing read heads with `NOT EXISTS`. Tests:
`only_the_charge_nothing_supersedes_counts_toward_verdict_and_total`,
`basis_correction_supersedes_every_head_preserving_every_prior_column`,
`mixed_reprice_preserves_priced_head_and_supersedes_only_unpriced_head`.

`pricing_pending` holds calls of known basis with billed measurements that have no head,
and calls whose refusal is to be tried again.
An event is queued in the transaction that records it and dequeued in the
transaction that heads its last measurement. A periodic reconciliation
re-checks the queue against the full ledger. Its final chunk commits
`pricing_selection_state.last_queue_reconcile_completed_ms` in the same
transaction as its queue changes. Startup waits until 24 hours after that
completion; no completion, an overdue completion or a future completion starts
the check immediately. An interrupted pass leaves the last completion unchanged
and starts again from the beginning after a restart.

## Quota readings and multiplier observations

For each account or credential stream, retention keeps every quota reading
until its UTC hour has been over for more than 30 days. It then keeps the last
reading of that hour, every reading referenced by `quota_reset_period` as a
period's first reading, and every reading whose `same_key` differs from the last
one's, so thinning can't hide that a key was replaced. The refresher thins older hours in small transactions
on full ticks; a late reading inserted behind the stream's cursor is left as
is. Older quota-history buckets therefore count retained readings and show the
peak among them, and a multiplier recompute uses the same thinned history.
Recorded multiplier observations are not changed. Deleted rows free pages for
reuse within the SQLite file, but do not shrink it. Shrinking the file would
require an offline `VACUUM`, which retention does not run.

Quota history can use a finished UTC hour without folding its readings again.
It uses the stored fold only if the range includes the whole hour, and only if
the hour begins as it did when it was folded: the newest reset time seen before
it and the percentage of the reading before it are the same. Other stretches
are read from the readings in order. The first reading of the chart still uses
the existing predecessor lookup. Account series with readings by person and
the person series themselves use the raw path. An hour with more than 4,096
readings is left raw. Upkeep catches up over the last 31 days and then wakes when
another UTC hour finishes. It does not rebuild hours it has already passed if
a late reading or thinning invalidates them.

`window_sample` and `credential_window_sample` store nullable `model_scope`
(`all` or `subset`) with each new reading. After migration 68, a null value
means the reading stated no recognized scope. Readings fetched before the
migration keep null in storage. At measurement time, missing scope on pre-cut
readings and missing catalog provider can be filled from later readings. See
the [inheritance rules](subscription-multiplier.md#served-pool-coverage) for when the
same login or other logins can supply those facts. No readings are backfilled.

`multiplier_observation` retains `window_pool_key` and `window_minutes`. The
stored key is a named slot or a length-prefixed extra-window key; the report's
`pool_id` is the slot name or the raw extra-window ID. The pool columns are:

| Column | Meaning |
|---|---|
| `pool_scope` | `all`, `subset` or `unknown` on new rows; null identifies the historical lineage. |
| `catalog_provider` | The catalog provider agreed on by the pool's readings, or null when no single provider is established. It can differ from `quota_provider`. |
| `pool_models` | JSON array of `provider/model` catalog IDs in the served subset list, or null when no list applies. |
| `pool_models_at_ms` | The subset lookup's `plan.prices` instant, including when the list is missing; null for other scopes. It is the observation's `interval_end_ms`. |
| `pool_member_models` | JSON array of raw `provider/model` IDs of calls admitted to a subset via suffix removal or an alias. It can be set only when `pool_models` is set. |

`outside_hours` (migration 110) is the number of login-hours that aren't clean only
because of [calls that name nobody](subscription-multiplier.md#calls-that-name-nobody).
Every new row has it, 0 included. Null means that nobody looked for such calls.
Unmanaged calls that meet that rule still exclude their hours, but no unmanaged
call contributes quota value or plan charges. A corrected unmanaged call that
names an account or sign-in does not exclude its hour; the quota reading can
still include it, making the multiplier read low. Old peers can include named
unmanaged corrections in their `multiplier_hours` slices. The receiving computer
cannot tell those amounts apart from CortexKit usage.

An observation's unique row ID is `observation_id`; `supersedes` points to its
predecessor. A chain's head is the row no other row supersedes. Migration 68
keeps two lineages, with one original per key in each:

- Historical rows (`pool_scope IS NULL`) use `(quota_provider,
  observation_day, plan)`, with a nullable plan. An existing correction may
  have a different `window_pool_key` from its parent.
- Pool rows (`pool_scope IS NOT NULL`) use `(quota_provider, observation_day,
  plan, window_pool_key)`. The plan is required and a correction stays in the
  same pool. Recomputing a historical day starts a new pool chain rather than
  superseding a historical row. If a pool drops out of a recomputed day's set,
  a `pool_retired` row supersedes its head without deleting history.

Corrections cannot cross lineages. The checks against reusing an observation
ID or superseding the same parent twice apply across the whole table, including
under `INSERT OR REPLACE`.

`multiplier_provider_day` is append-only and keyed by `(quota_provider,
observation_day)`, with `recorded_at_ms` recording the first write. The daily
stage or a recompute writes the marker and the complete provider-day set in the
same transaction. A recompute keeps the existing marker and reconciles the set
by appending observations. An empty set still has a marker, so it can advance
that provider's `latest` report without carrying older pools forward.

## Money

A billed measurement with no current charge head and a recorded basis of
`unknown` is already unpriced with reason `charge_basis_unknown`; it is not
waiting for a price. Automatic pricing does not store a row for this decision.
A stored head always wins, including a head appended by basis correction or
operator repricing. `spend.charge.explain` reports the headless decision as a
`derived_charge` sourced from the call's recorded charge basis, with no pricing
generation or catalog metadata.

Migration 64 removes isolated `charge_basis_unknown` declines on calls whose
recorded basis is still `unknown`, and removes those calls from the pricing
queue. Charges linked to a predecessor or successor are preserved. The migration
restores the delete guard in the same transaction. It does not vacuum the store;
compaction runs separately while the module is offline.

### Catalog rate units and quantities

Token rates retain the implicit denominator of one million tokens. Their keys are
`rate.<role>` followed by zero or more distinct `<selector>.<value>` pairs, in any
order. Repeated selectors and empty segments are refused. Token roles are `input`,
`output`, `cache_read`, `cache_write`, `reasoning`, `input_audio`, `output_audio`,
`cached_input_audio`, `input_image`, `cached_input_image`, `input_video`,
`cached_input_video`, `output_image`, and `output_video`. The image and video
token roles price only at their own keys; an absent key is `no_rate`, never
another role's price. A token rate must not state `per`.
The token `above_context.<threshold>` selector tests prompt size;
its threshold must be a whole number. `mode.<name>` matches the effective
non-standard pricing mode and never falls back when that rate is missing.
`ttl` accepts only `5m`, `30m`, `1h`, `12h`, or `24h`.
Each `cache_write` measurement with unit `token_cache_<lifetime>` selects its own
`ttl.<lifetime>` row, combined with any applicable mode or context tier. Selection
matches the complete condition set regardless of pair order. A missing lifetime
row is `no_rate`, never a fallback to another lifetime or plain `rate.cache_write`.
A plain `token` write still uses the plain rate (or its effective mode). Other
token-rate selectors must match the selectors recorded by the media producer;
an unmatched selector never falls back to the base rate.
Without a stored mode, multiplier rows count `mode_unrecorded_tokens` and
`base_rate_tier_untested_tokens`. A served `rate.reasoning` billed as `rate.output`
uses the selected output rate, including mode and context tiers where supported,
unless an applicable reasoning variant states its own verdict. Without that
rule, reasoning needs its own rate; if none applies it is unpriced. Ledger
coverage and whole-event `rate_tiered` refusals precede selection.

The ledger and the list value choose the rate of a call above a context threshold
with the same code (`RateSelection` in `valuation.rs`). When the event is one
request (a harness call except the total of a Goose chat, a request from
thalamus-harness's payer store, or a BROCA attempt), each role takes the price above its
own largest exceeded threshold, with the call's mode and cache lifetime. A role
without a crossed tier keeps its base rate. A stated mode without a price for
that tier is `no_rate`, and `billed_as` rules follow the tier. The charge's
`catalog_entry.fact_key` names the tier's key, such as
`rate.input.above_context.272000`. When an event can sum up several requests, its
size says nothing about one of them: a sum below every threshold is priced at base
rates, and a sum above one is refused whole with `rate_tiered`. An event with an
unknown prompt on a tiered model is refused the same way. When a call needs a
tier and the reply holds a rate for the model that astrocyte can't read, also one
of a mode the call doesn't use, nothing is recorded and the call stays queued, as
below the threshold when its own rate can't be read. A threshold that can't be
read keeps every call of the model queued. A call that is also
inside a [price window](#price-windows) needs a rate that names both the tier and the window;
without one it is `no_rate`. Calls refused before the ledger chose tiers keep their
refusal until an operator reprices them with `spend.event.reprice`. Tests:
`the_ledger_charges_what_the_list_value_says_for_random_replies_and_calls`,
`a_prompt_above_the_threshold_is_charged_at_the_tier_and_names_its_key`,
`a_summed_event_is_charged_only_when_no_request_can_be_above_the_threshold`,
`a_tier_inside_a_price_window_needs_a_rate_for_both`,
`an_unreadable_rate_keeps_a_call_above_the_threshold_queued`,
`a_withheld_tier_that_cannot_be_read_keeps_the_call_queued`,
`an_old_tier_refusal_is_superseded_by_a_reprice_exactly_once`.
A served `rate.cache_write` billed as `rate.input` uses the selected input rate
for plain writes unless an applicable cache-write variant states its own verdict.
A tier rule must name the same-tier input key, and lifetime-tagged writes still
require a matching lifetime price.

#### Prices the catalog adds later

Each call uses the prices and price windows in force at its own time. If the
catalog later adds a price for that time, the refresher retries metered calls
that were refused because there was no row. A served row that said `unpriced`,
was withheld or lacked the requested rate is not retried automatically. A
`<base>-<mode>` name can be charged by its base; aliases, sign-in names and API
twins use their targets for list value only.

For known timelines the refresher checks the changed intervals. Newly read
timelines share one pass over dated metered calls after each batch, and migration
110 marks already cached timelines for that pass once. On that pass, a v0.1.0
`no_rate` refusal that could have come from an empty reply can also be retried if
the call's time now has a price. A successful retry supersedes the refusal, and
the spending limits and hourly summaries reflect the resulting charge. Tests:
`no_call_before_the_dated_price_is_charged_or_valued`,
`history_added_weeks_later_prices_only_its_interval_once_after_restart`,
`upgrade_retries_both_legacy_no_row_refusals_only_at_their_dated_price`.

#### Price windows

DeepSeek and Ollama Cloud charge more in certain hours. The Model Catalog serves
those prices as `rate.<role>.window.<name>`, beside dated definitions of the hours
(`time_windows`). The ledger, the list value and the subscription multiplier
decide with the same function (`place_call` in `pricing/time_window.rs`) whether
the time of a call lies in a window, from the definition in force at that time.
A call outside every window has the base price. Inside one, a role without a
window price is `no_rate`, and a window price that isn't the base price times the
definition's multiplier is `rate_uncertain`. A DeepSeek call since 16 August 2026
that no served definition covers is `rate_time_banded`: it has no price and no
list value, because the base price could be wrong.

The list value of a plan's model that the catalog prices by another provider's
public card (`quota_proxy`) follows the windows of the provider on that card, and
windows of the plan's own provider don't count.

An hour's list value is the sum of its calls' values, so a window can begin or end
inside an hour. Before migration 110, list values used the base price at all hours.
The migration has the refresher read the rates of providers with windows once
more, and storing them queues the hours with calls of these models or of models
priced by them for a new valuation. The hours are found through the summary cells,
without reading calls. Recorded charges and multiplier rows stay as they are.
Tests: `the_ledger_charges_what_the_list_value_says_for_random_replies_and_calls`,
`the_time_of_a_call_and_not_its_hour_decides_its_price_window`,
`a_holiday_and_a_day_before_the_first_window_have_the_base_value`,
`a_deepseek_call_without_a_calendar_has_no_value`,
`a_model_priced_by_another_providers_card_follows_that_cards_windows`,
`old_hours_of_a_provider_with_windows_are_valued_again_after_the_update`.

#### Unit rates

Unit rates use `rate.<role>.per_<unit>` followed by zero or more selector/value
pairs. The closed unit list is `second`, `character`, `utf8_byte` (text bytes,
as in `rate.input.per_utf8_byte`), `utf16_unit` (UTF-16 code units, as in
`rate.input.per_utf16_unit`), `image`, `megapixel` (output megapixels, as in
`rate.output_image.per_megapixel`), `video` (a generated video, as in
`rate.output_video.per_video`), `request`, and `result`
(a search engine's results, as in `rate.output.per_result`).
Request billing uses only `rate.request.per_request`. Selector names cannot repeat.
A unit measurement matches both role and unit, and every stated selector must
match the served selector set regardless of pair order. An unserved selector
leaves the measurement unpriced; it never selects the base rate. Producer-stated
media selectors are stored in `usage_event.media_facts.selectors` and copied
into each measurement's pricing plan. Pricing treats `speed_mode` as a mode
selector: `fast` selects `mode.fast`, while `standard` and `default` select the
base mode.

Every priced unit rate needs a positive `per` denominator. The `increment` and
`minimum_quantity` states on unit and token rates distinguish `unknown`,
established `none`, and a `quantum` or `minimum` quantity. A quantum rounds usage
up to its next multiple; a minimum then raises the resulting quantity if needed.
Unknown and none leave that quantity unchanged. Quantity rules use exact decimal
arithmetic, including fractional quantities such as seconds and megapixels,
before the amount is calculated as
quantity times rate divided by the denominator through the single money rounding
site.

The charge's `catalog_entry` retains `fact_key` and the original rate `value`.
For unit charges it also records `per`. For unit charges and token charges with
a stated quantum or minimum it records `increment`, `minimum_quantity`,
`raw_quantity`, and `priced_quantity`. Both quantities have `units` and `exponent`
members, representing units times ten to the exponent. This preserves the gap
between measured and billed usage, including uncertainty about rounding rules.
A sourced catalog fact override is retained under `fact_override`. The subscription multiplier
values only token measurements and ignores unit-rate facts beside token rates.

Public price lists write 0 both for "free" and for "not known", and the catalog
serves such a rate as `stated_zero`. Pricing takes it as a price of 0 when the
same reply has a token rate above zero for the model that the provider itself
published, for example a model that charges for input and states output as zero.
A borrowed rate (`inherited_from`), a rate per request or other unit, and a rate
the catalog withholds or marks uncertain don't establish that. The charge is an
ordinary `priced` row with `rate_units` 0 and `charge_nanos` 0. Its currency is the
one of the token rate above zero, because a stated zero names none, and
`catalog_entry.value` keeps the served `{"state": "stated_zero"}`. When every rate
of the model is zero or absent, the measurement stays unpriced with
`stated_zero_requires_policy`. A borrowed zero stays `rate_inherited`. Inside a
price window, a stated zero counts only when the base rate is a stated zero too;
otherwise the reply contradicts itself and the row is `rate_uncertain`. List
values and the subscription multiplier still leave every stated zero without a
rate. Tests: `a_stated_zero_beside_an_own_rate_is_an_ordinary_charge_of_zero`,
`a_stated_zero_without_an_own_rate_above_zero_stays_unpriced`,
`list_valuation_still_has_no_rate_for_a_stated_zero`.

### Monetary representation

Money is a signed 64-bit integer count of nanounits (10^-9) of the row's
currency: nanodollars for USD. Corrections are signed deltas, so a total can
be negative.

A catalog rate states its own exponent: a hand-kept row may give $30 per
million tokens as `units 30, exponent 0`. Pricing restates the rate exactly at
nano scale before using it, so `rate_units` and `rate_exponent` on a charge are
always in nanounits (`rate_exponent` 9); the served value stays in
`catalog_entry`. A measured minimum charge is restated with it. A rate finer than
one nanounit per unit cannot be held exactly and stays unpriced with
`arithmetic_out_of_range`; the subscription multiplier leaves such a rate
unpriced too. Arithmetic is checked in 128 bits. An overflow is a data error:
the measurement is stored `unpriced` with `arithmetic_out_of_range`, never
wrapped or capped. There is one rounding site, `round_nano_num` in
`crates/astrocyte-core/src/money.rs`, which rounds half to even. No
floating-point value touches money. Tests: `round_half_even_midpoints`,
`round_negative_midpoints_are_even_too`,
`overflow_is_error_never_wrap`.

`priced_charge` amounts and rates are never negative (trigger
`priced_charge_nonnegative`); signed movement lives in `adjustment`. An
adjustment's currency must equal its event's
(`adjustment_currency_matches_event`). Adjustment reasons are `write_off`,
`vendor_restatement`, `our_repricing`, `refund`, `goodwill`; origins are
`statement`, `correction_ingest`, and `operator` in the schema.

## Chargeability

An event starts `unresolved`, which has no row. One transition moves it to a
terminal state, and the schema ties each state to who may set it:

| `to_state` | `resolved_by` |
|---|---|
| `billed` | `later_record`, `statement` |
| `written_off` | `correction`, `operator` |
| `unbillable` | `operator` |

The primary key on `event_id` makes the transition happen at most once.


## Hourly summaries

Stale hours rebuild in the background without waiting for the daily audit.

Migration 34 added `summary_run_cell`, which held steps, tokens and costs by run
key, provider, model and hour for the first version of the Runs reads. Version
0.1.0 was the last to use it, and migration 110 drops it with its indexes.

Migration 90 added `summary_atom_cell`, a copy by hour of what the calls of each
run and turn recorded, with a queue and a built mark. No page read it, because
`valuation_run_cell` holds the same figures. Migration 110 drops all three and
keeps the revision in `summary_atom_hour`. It also puts the dated hours that
were not valued back into the valuation queue. A call without a provider used
to hold its hour there, although no rate could ever arrive for it.

### Execution projection for Runs v2

Model Runner run and Thalamus turn start and end bodies are committed to `run_event`
before their durable messages are acknowledged. An identical replay is a no-op.
A conflicting body is set aside; a body that cannot be fetched or verified is
retried and set aside on its fifth delivery. A set-aside event is lost to the
projection and is visible only in `set_aside_record`. Without a Thalamus turn
start event, the first linked payer call supplies the turn's start.

A run or session fact can link an atom to a job. Each execution has one
attribution, chosen field by field from the job fact, then member run facts, then
member session facts. The task filter can also match a member. Calls outside an
execution are filtered with their own attribution, as in `spend.report`.

The execution projection can be rebuilt, but `execution_key` is kept: its fixed
sort pair and current retirement state depend on which evidence was available when
the key was first listed. The projection uses integer local IDs, but cursors
still break timestamp ties by the text kind and name in `execution_local_id`.
A cursor walk never repeats a key or skips one that
existed at the start and kept matching throughout. Newly listed rows above the
cursor require a fresh first page. Status is derived at read time. An open row
counts as running for a week after its last activity.
A missing end is learned in two other ways. `run_end_learned` keeps what the last
segment of a Model Runner run says, until the end event arrives. A Thalamus turn is
over once a later turn of its chat has ended; that is looked up in `run_event`, not
stored. Tests: `execution_status_the_last_segment_ends_a_run_without_an_end`,
`broca_last_segment_of_a_run_says_how_it_ended`,
`execution_status_a_later_turn_of_the_chat_ends_one_without_an_end`.
If the Runs stream (for a lone run) or the Prefrontal job fact reader (for a job)
is no longer current, the row becomes unknown sooner.

Runs v2 combines hourly cells for the execution's atoms, so regrouping does not
rewrite ledger calls or their hourly figures. Runs valuation backfills
do not invalidate spend summaries. Runs reduces dirty, missing and partial hours
from base calls, and clean whole days can use day totals. Recorded
charges, list value and plan-fee allocation use the ledger and the same valuation
rules as `spend.report`, not client pricing.

The stored cells hold recorded prices and don't name the key that paid. The free
part of a key's monthly allowance is taken off when a read is made: it reads the
key's usage in the months concerned, works out the daily fractions as
`spend.report` does, and looks up the calls that they apply to. It isn't stored,
because every new call of a month can change the fractions of that month. A
trigger on `vault_allowance_history` advances the watermark in `runs_figure_state`,
since a changed allowance records no call. Test:
`allowance_or_zone_change_replaces_cached_totals`.
Only CortexKit calls use allowances or earn a share of plan fees. An unmanaged
call's recorded charges are still available in the unmanaged report, and Runs
shows those charges in its unmanaged group when requested.

A cell or rollup with a single fee plan member stores the dictionary ID and
exact numerator inline. The dictionary entry retains the full plan member, so
the account, credential and record interval still distinguish fee pools. When
there are multiple members, only nonzero numerators take rows in the detail
table. The other members share one dictionary entry for the set of members
with zero numerators. A covered call with no list value can still make a fee
day pending, so these members cannot be discarded.
Whole-day denominators read the nonzero plan weights in the valuation cells
for the day's hour range. A partial covering index stores the dated hour,
plan record and exact numerator. The plan record already identifies its
provider and account or credential, so the index need not store them separately.
Filtered Runs totals change only the selected numerator.

Migration 43 adds indexes so that repeated reads follow the work they serve
rather than all recorded history. The partial index `summary_hour_stale` on
`summary_hour(kind, hour_number)` holds only the hours that were not built at
their current revision or were built in a format other than 2, so run detail
finds hours that need a fresh reduction without reading every hour. A query
that names a different format cannot use the index and reads the table
instead. `statement_import_by_statement` on `statement_import(statement_id)`
lets an import count its own statement's earlier imports, which its import
ordinal needs, without reading the import log of every statement. The partial
index `account_subscription_closed_end` on `account_subscription(provider,
account_ref, effective_to_ms)`, restricted to closed versions, lets the overlap
check seek the closed versions that end after a new plan's start. The same
migration replaces the `account_subscription_no_overlap` trigger with an
equivalent condition split into an open-version test and a closed-version test,
so that each test can use an index; it refuses exactly the intervals the
previous trigger refused.

Migration 47 adds `credential_subscription`, the plan ledger for vault
credentials that have no account id, such as API keys. Its columns are those of
`account_subscription` with `credential_ref` in place of `account_ref`, and it
repeats every guard that table has for the new key: one open interval per
`(provider, credential_ref)`, the overlap trigger split into open and closed
version tests with its `credential_subscription_closed_end` index, insert-once,
an update guard that allows only closing an open plan, and no delete. The
overlap trigger is created after the insert-once trigger, so an overlapping
plan is refused as an overlap.
The migration leaves `account_subscription` and every stored row unchanged.
Test: `schema_v47_adds_an_empty_guarded_credential_ledger_and_changes_no_rows`.

Migration 93 moves Vault-owned account plans to the credential ledger without
changing their dates, prices, plan names or provenance. The prior account key
becomes the opening account label. Each moved interval must match exactly one
credential in Vault history by provider, account and plan key. Missing or
ambiguous ownership, or an overlap in the destination ledger, refuses the
migration before any changes commit. Hand plans, usage, measurements and
charges are unchanged. The store logs the number of moved intervals.

Vault plan reconciliation leaves a credential's plan unchanged while a hand
plan is in force on the current account or a Vault-stated alias. A Vault fee is
not counted when a hand plan covers the whole interval for the opening account
or a stated alias. A partial overlap does not reduce the Vault fee.

Migration 94 adds the optional `person_id` and repairs duplicate open plans.
Vault changed Claude logins' account IDs to a combined `person:organization` ID,
leaving a second open plan: a Vault plan beside the hand plan on the old account.
For this repair only, the migration checks for the old account followed by a
colon and a suffix, since the stored history predates `person_id`. It closes the
Vault plan one millisecond after its start only when an in-force hand plan on
the old account started no later. The close trigger marks valuation hours dirty,
startup logs the number closed, and hand plans are unchanged. The next Vault
listing supplies the account link so Astrocyte can check again which recorded
calls a plan covers and reprice those calls as covered. From then on the
shadowed repair interval has no fee.

Since then, the summary cells of plan-covered calls that name an account also
record the payer: `COALESCE(resolved_credential, auth_selection)`, as cells without
an account do. Without it, the subscription report can't always tell which plan
such a cell belongs to. A hand plan can be recorded under an account ID that only
the payer's Vault history links to the calls' account ID, or several of the
provider's Vault logins can have a plan. The report then reads those calls from the
ledger in every such hour.

Neither the schema nor the summary format changed, because a cell with an account
and no payer is still correct. It means that the payer wasn't recorded, and the
report applies the rule for that case. The daily audit queues the older hours in
which the report needs the payer, as described under "Independent audit". Served
answers other than the subscription report are the same as before once a queued
hour is rebuilt. Until then, `spend.report` shows that day's plan fees as pending,
never wrong.

Only `summary_cell` and the subscription report see this payer. `summary_cell_key`
includes it and `valuation_key` leaves it out; the second is derived from the
first, so a new key member reaches both. Stored valuation keys contain the whole
key, and pending plan fees are inferred from it, so both would change if they saw
the payer. Test:
`valuation_and_pending_fees_do_not_see_the_payer_of_an_accounts_calls`.

Migration 50 advances the summary format to 6 and adds
`runner` and the derived host `harness` to the spend summary cell key. Host
harness is the event's harness for `thalamus-harness` rows and its producer
otherwise; it is not another ledger column. The migration recreates only `summary_cell`,
`summary_quantity` and `summary_money`, and the stale-hour index. Hour
revisions, ledger rows and dirty triggers remain intact; old-format
hours use the ledger until the background rebuild republishes format 6.

Migration 49 advances the summary format to 5. It adds
`summary_quantity.stated_observations`, counting only measurements with a stated
quantity, beside `observations`, which still counts every measurement. Unknown
quantities contribute no units, and their observations are kept in the
scale-zero cell; the stated count distinguishes them from a measured zero.
The migration recreates only `summary_cell`, `summary_quantity` and
`summary_money`, and rebuilds the stale-hour index for format 5. It retains
hour revisions, ledger rows and dirty triggers. Old-format hours
remain unreadable as summaries until the prioritized
background rebuild republishes the whole hour at format 5. The report can
therefore serve stated lower bounds and unknown-quantity counts without a new
ledger scan for clean hours. Test:
`schema_v49_discards_ambiguous_quantity_cache_not_ledger_or_hour_metadata`.

Migration 48 advances summaries to format 4 and adds the hidden
`summary_cell.paying_credential` dimension to the cell's unique key. It interns
`COALESCE(resolved_credential, auth_selection)` only for subscription-included
events whose `account_ref` is NULL; every other event uses the dictionary's
NULL value (id 0). Metered events and plan-covered events with an account now
name their payer too. Spend-report groupings do not change. Clean subscription
cells can match credential plans exactly without reading their calls from
the ledger, unless a matching plan or billing-period boundary cuts the hour.
The migration discards only `summary_cell`, `summary_quantity` and
`summary_money` rows and recreates those tables with their keys, foreign keys
and checks. It retains hour metadata and the ledger dirty-hour triggers, and
recreates `summary_hour_stale` with
`built_revision IS NOT revision OR format_version IS NOT 4`. Old-format hours
stay on the ledger until the prioritized background rebuild publishes format 4.
Tests: `schema_v48_discards_only_old_cells_and_preserves_stale_hours_and_dirty_triggers`,
`format_three_payer_cells_are_never_served_before_rebuild`,
`credential_covered_clean_hours_reduce_zero_ledger_hours`.


Migration 24 adds derived summary tables beside the ledger; it does not delete
usage events, measurements, charge history or adjustments. It creates empty
summary storage and marks every existing UTC hour, including the undated
partition, dirty so that the refresher can build history in the background.
Reports remain exact while that work is incomplete because they can still read
the original rows.

### Grain and exact values

A summary cell is keyed by its UTC hour, producer, provider, model, account,
auth selection, charge basis, work class, project, runner, harness, event currency
and, for metered and plan-covered calls, the credential that paid. Hours use
floor division, including for timestamps before the Unix epoch. Undated events
have a separate partition rather than being assigned to the epoch or to their
recording time. The string dictionary preserves stored values without trimming,
case folding or aliasing; null has identifier zero, while an empty string has
its own positive identifier.

The cell payload records event and measurement populations, reason maps and
money sums. Quantities are kept separately by role, unit and observed decimal
exponent, with missing quantities distinguished from stated zero. These are raw
measurement quantities, not a claim that summing overlapping token roles gives
one disjoint billed-token count. Money and quantity sums use checked i128
arithmetic and are stored as decimal text, so SQLite never coerces them through
floating point. Presence counts preserve a genuine zero contribution and its
currency instead of treating it as absent. Contributions in different currencies
are never added together.

The event-priced count is determined before aggregation: an event needs at least
one billed measurement, a current head for every billed measurement, and no
blocking declined quantity. An examined, declined measurement whose stated
quantity is zero does not block that report verdict. A declined measurement
with an absent or nonzero quantity still blocks, as does any billed measurement
that has no current head.
Budget uncertainty is a separate count because its existing rule is no heads or
any unpriced head, even when the declined quantity is zero. For populations too
large to prove that SQLite's signed limb sums cannot overflow, the verdict keeps
its original SQL path and error behavior.

Work-class percentiles use exact value frequencies, not fixed bins or averages
of hourly percentiles. Only dated, complete events with a known currency enter
the sample, and their value is the sum of their current priced heads before
adjustments. The reader merges frequencies and selects the same nearest rank
as the base-row report. Signed adjustments change spend and budget consumption,
but they do not change that head-only cost distribution.

### Transactional invalidation

Event insertion, pricing-header updates, adjustment insertion and chargeability
transitions mark the affected event's original hour dirty and advance its
persistent revision in the same SQLite transaction. An adjustment is attributed
to the usage event's occurrence hour, not to the adjustment's own timestamp.
Basis corrections, explicit repricing and subscription coverage backfill use
the same header-update path, so changes to heads, currency, reasons or the
metered subtotal invalidate the old cells together. A chargeability transition
is conservatively marked even though a transition alone does not remove money
from the existing consumption reports.

There is no dirty write for each measurement or charge row. Measurements are
inserted with their new event, and every production caller of
`pricing::insert_charge` first updates the event header in
`pricing::commit_reprice_in_tx`. The existing
`priced_charge_matches_event_generation_and_basis` guard rejects a head that
does not agree with the header's generation and basis, but it does not prove
that the header changed in the same transaction. Every future charge-writing
path must preserve that header-first transaction sequence. A refused write or a
rolled-back savepoint rolls back its dirty mark as well as its facts.

### Rebuilding and reading

`SummaryMaintenance` reads at most 5,000 events per source chunk in a short read
snapshot. It keeps a fresh staged reduction across chunks only while the hour's
revision remains unchanged. Publication takes the ordered writer transaction,
checks the revision again, makes the hour's derived rows equal to the reduction
and removes the dirty key atomically. The persistent revision survives dirty-key
removal, so a later write cannot be mistaken for the revision that a builder read
earlier. No stored money, count or quantity total is maintained by applying
deltas to the previous summary.

Publication writes only the rows that differ. A late call or a correction rebuilds
an hour that has ended, and changes a handful of its hundreds of rows.
SQLite writes whole pages, so rewriting an unchanged hour would write every page
its rows are on, once in the log and again at the checkpoint. `Table::publish`
in `report/hourly/row_diff.rs` therefore reads the stored rows by their key,
deletes the keys that are gone, inserts the new ones, and updates only the
columns whose values changed. An update that named an unchanged indexed column
would rewrite that index entry too.

Every hourly and daily summary table goes through this helper: the summary,
Runs, valuation and attribution cells, and the Runs day rows. Three rules follow
from it:

- A row whose key stays the same keeps its `cell_id` or rowid. A Runs cell that
  still needs sparse details keeps its `runs_extra` group.
- The stored rows are compared but never trusted. A damaged value or an extra row
  is corrected by the next rebuild of its hour, so the daily audit described below
  can still repair an hour by marking it dirty.
- A new column must be added to its table's description, or it would never be
  written. A test compares every description with the schema.

An hour is built once it has ended. While it runs, each new call would make its
summary stale again, and every tick would read all of its calls. Reports take them
from the ledger, as for any dirty hour. Test:
`an_hour_is_built_once_it_has_ended_and_served_from_the_ledger_until_then`.

The refresher runs this work after normal ingestion, pricing and pricing-queue
reconciliation. Refresh and audit share a 1.5-second soft maintenance allowance:
at least one chunk can run, and the observed slowest chunk guides whether
another will fit. This is not a hard elapsed-time guarantee for a slow SQLite
statement. Stop checks and SQLite interruption bound shutdown work, while
persistent failures back off for an hour. A build that exceeds the 50,000-row
publication ceiling stays dirty and continues to use live aggregation rather
than publishing a partial answer.

A report reads the manifest, dirty keys, summary rows and required base rows in
one caller-owned SQLite snapshot. It uses summaries only for complete, clean
whole hours whose published revision and format match. Dirty hours, missing
summaries and hours that cross a local-calendar boundary use the original event
timestamps and base-row logic. This includes fractional timezone offsets and
daylight-saving changes. The two sources are disjoint, so no event is counted
twice. When dirty coverage is broad, or a derived value cannot be used safely,
the reader retains the original full base-row path.

A plan can start or end at any millisecond, and so can a billing period. When
one does so inside a clean hour, `spend.subscription.report` leaves out only the
summary cells of the logins it affects and reads those logins' calls in that
hour from the ledger. Every other login's cells in the hour stay in use. A login
here is what a cell can tell apart: provider, account and paying credential. The
number of calls read from the ledger therefore follows the number of plan and
billing boundaries, not the number of days. The report still reads every hour's
cells.

Some cells name an account but no payer: their hour was built before account cells
recorded it, or their calls name none. If the payer could decide which plan covers
them, the report reads all of that account's calls in the hour, whoever paid,
and uses none of the account's cells there. Reading a login's calls costs time in
proportion to their number, and no summary can avoid it. Tests:
`overlapping_logins_read_only_their_boundary_hours_from_the_ledger`,
`two_payers_of_one_account_get_a_cell_and_a_plan_each`,
`split_logins_match_the_full_ledger_over_random_plans_and_calls`,
`a_boundary_hour_reads_only_the_calls_of_the_login_it_splits`,
`split_login_calls_seek_their_hour_in_the_time_index`.

Subscription plans and costs, ingest freshness, set-aside evidence and current
capacity are still read live rather than being frozen into the cube. Rate
staleness combines the exact minimum current-head resolution time with the
request's clock. Multiplier pace, multiplier reports and recomputes, and
per-event charge explanation keep their existing paths; raw hourly token sums
cannot replace their per-event valuation rules or history reads.

### Independent audit

The audit compares fresh reductions from base rows with published summaries,
independently of the dirty queue. It walks both base and manifest hours, so it
can discover an unmarked new hour that has no summary manifest. It also compares
counts, money, quantities, exact frequencies and metadata, treating malformed
derived data as a rebuild request rather than as zero money. A mismatch in a
clean hour is marked dirty before a warning is logged, allowing later reports
to use base rows while the refresher repairs it.

An hour whose account cells name no payer is compared with the fresh cells merged
over their payers, so an hour built before account cells recorded the payer counts
as correct. If the subscription report reads such an hour's calls from the ledger
only because the payer is missing, the audit queues the hour for a rebuild. It asks
the report's own rule, `summary_needs_payer`, with the plans recorded at that
moment. A plan recorded later with a start in the past is therefore found by the
next pass. This is ordinary rebuild work: it isn't logged or counted as a mismatch,
and the hour keeps its revision, so valuations, attribution, Runs and spend-limit
totals aren't rebuilt. Calls that name no payer never queue an hour. An hour that
names payers is compared with them, so a wrong payer is repaired. Tests:
`the_audit_queues_the_hours_where_a_hand_plan_needs_the_payer`,
`the_audit_queues_only_hours_whose_plan_depends_on_the_payer`,
`the_audit_accepts_hours_without_payers_and_repairs_damaged_ones`.

The audit persists its cursor and progress statistics, and its next pass starts
a day after the previous pass completes. A pass re-reads the whole ledger, so
it runs daily rather than hourly to keep its disk reads small. A full pass can
take many ticks, so this is a daily interval between passes, not a promise to
finish the whole ledger every day. Transactional invalidation keeps normal
reports exact at every snapshot; the audit is a backstop for a missed mark and
cannot make an earlier stale reply retroactively exact.

The implementation is in `crates/astrocyte-core/src/report/hourly.rs`, and the
refresher schedules it from `crates/astrocyte-module/src/refresher.rs`. The
original reducers remain available for fallback and byte-equivalence tests.

## Spend-limit totals

`budget.verdict` answers from a published snapshot of this month's metered spend.
A pass publishes a new snapshot after every committed write that records or prices
a metered call, after a relevant settings change, and at least every 30 seconds.

The inputs of a snapshot stay in memory between passes, one entry for each hour in
`summary_hour`. Undated calls share one entry and count at the time they were
recorded. An entry holds:

- list-price sums grouped by local date, agent, project, sign-in and the
  credential whose allowance pays;
- the use of each free allowance by local date, with the individual prices and
  linked calls that a 30-day window or a reopened hold can split;
- the priced spend and earliest unresolved call of each budget request; and
- the number of dated, unresolved metered calls that have no budget link, by local
  date.

A call is unresolved while the USD amount of one of its billed measurements is not
known. An examined measurement without a price whose stated quantity is exactly
zero is worth nothing at any rate, so it leaves nothing open, as in event totals.
A missing quantity stays open, and so does a measurement that no pricing pass has
examined. The status counts only the calls of the current local month.

Hours that ended both before this month and more than 30 days ago keep only the
priced spend and earliest unresolved call of each budget request. The ledger is the
only authority for the entries.

Each pass reads all rows' `summary_hour.revision` and `attribution_hour.revision`
in the same read snapshot as the calls, and reads again only the hours where either
one moved. The first covers new calls, charges and basis corrections. The second
covers publisher facts, session aliases, BROCA stamps and media callers. A link or
owner stamp in `budget_event_link` or `budget_event_stamp` advances neither
revision, so TEMP triggers on the writer record the hour of every such insert and of
every link that retention deletes. The writer hands those hours to the next pass
after it commits. Holds and the usage other computers report are not part of an
entry; each pass applies them afresh.

A change of time zone, or of which credentials have an allowance in which unit,
discards every entry. Changing only an allowance's amount does not, because entries
hold quantities and list prices. The billed share of an allowance day is applied
once to that day's sum over all hours, so the result is rounded exactly as a scan
of the whole ledger would round it. Entries group by local date inside each hour,
so a day boundary in the middle of a UTC hour needs no special case.

`budget_hour_saved` keeps the entries between two starts. The first pass of a process
takes them over and then reads, like every pass, only the hours whose revisions
moved, that have no saved row, or whose row lacks details that the current window
needs. Hours without paid calls are never saved, and looking for their calls reads
no measurement or charge. The log line `spend limits loaded` says how many hours came
from the store and how many were read.

The budget thread saves after a pass, at most every ten minutes and at most 500 hours
in one transaction. While it runs it leaves out the undated calls and hours that ended
less than two hours ago; a graceful stop saves those too. An hour is left out of a save when its revisions
in the store differ from the ones in memory, or when a link or stamp of one of its
calls was committed that no pass has seen. Durable triggers delete the saved row of an
hour for the same writes that the TEMP triggers record. So a row whose revisions match
is always current, and a missing, old or damaged row only costs reading that hour.
Rows for another time zone or other rules of the same one, for other allowance units or
of another format are ignored, and the next save deletes them. `FORMAT` in
`budget_hours/saved.rs` must rise whenever the same calls would give an hour other
contents.

Without saved hours the first pass reads every paid call. An hour after a start, and
once a day after that, a pass also adds up the ledger with the full queries. It isn't
done more often because it reads every paid call from the disk. If the two results
differ, the full one is published, every entry is read again, a warning names
the hours that differed, and they are saved anew. In tests every pass makes this comparison and fails on a
difference.

The implementation is in `crates/astrocyte-core/src/budget_hours.rs` and
`budget_hours/saved.rs`, and
`crates/astrocyte-module/src/state/budget.rs` runs the passes. The queries that
adding up the whole ledger uses are in `budget_totals.rs`, `budget_holds/store.rs`
and `allowance/usage.rs`.

## Schema 37: media facts and acknowledged progress

Migration 37 adds nullable `usage_event.media_facts`, a JSON object containing
producer-stated `selectors` and optional `failure`. It also holds `incomplete: true`
when a media call lacks vendor end-of-call totals or a failed or cancelled job
may have cost more than the vendor reported. For failed or cancelled records,
`job` distinguishes jobs from calls and streams; older records lack this field.
The measurements are priced as given. These facts are immutable and
participate in exact-redelivery comparison. The existing update guard keeps all
its conditions; a companion guard rejects changes to the new member. Existing
rows retain NULL and are not rewritten. Pricing copies the stored selectors into
each measurement plan, removing `speed_mode` into the established mode path so
`fast` selects `mode.fast` while `standard` and `default` select the base mode.

Voice and Media omits a job's `incomplete` flag for older readers. If an otherwise
identical replay supplies it later, `media_job_incomplete` records that fact without
changing the event. An omitted flag never clears it. For voice calls, a changed
flag is still a conflict.

`media_feed_cursor` stores colliculus's committed `through_seq` and cumulative
`skipped_local` count. Sequence numbers are decimal text to preserve the feed's
unsigned 64-bit range. The cursor, local-work count, events and set-aside evidence
commit together before acknowledgement. Local counters increase only for entries
beyond the current feed cursor. The cursor survives source exclusion or absence;
removing a source's runtime row never discards committed feed progress.

`spend.ledger.coverage.skipped_local_by_source` is always a map, empty when no local
work was skipped. Both the direct and hourly coverage paths load these counters
live; they are not spend events or priced-charge rows. The migration rehearsal
runs the SQL on an empty store and on a store through schema 36 with an existing
event, verifies that no rows were rewritten, and checks both immutability guards.

## Schema 73: media feed identity

Migration 73 adds nullable `media_feed_cursor.feed_id`. The reader adopts the
first reported identity without moving existing progress. Later resets update
the id and zero the cursor in the same transaction, before reading the feed
from zero. Legacy replies leave the last known id intact.

## Schema 74: durable media acknowledgment

When a page from an identified feed needs acknowledgment, migration 74 lets
the reader commit `media_feed_cursor.pending_ack` with `through_seq` and
`feed_id`. The flag survives a restart. The reader retries only after a new
read confirms the same feed id and a head at or beyond `through_seq`. Success
clears the flag for that id and sequence; a feed reset discards it. Legacy
replies without a feed identity have no durable pending acknowledgment.

## Schema 75: upgrade recheck, late details and media valuation

Migration 75 saves the already-checked BROCA segment cursor as the ceiling for
a one-time recheck. Maintenance revisits that prefix in bounded batches with
a separate cursor, without adding its segments to `broca_segment_recheck`.
The ordinary queue still processes late attempts independently. The recheck
can disclose a missed mismatch without rewriting recorded quantities.

The migration rebuilds `step_detail_late` with `AUTOINCREMENT`, preserving
pending entries above the saved late-detail cursor and never reusing IDs when
the queue empties. It also marks built valuation hours dirty if they contain
dated Colliculus usage with stored selectors and a positive token quantity.
Rebuilding those hours refreshes valuations and attribution without changing
ordinary spend summaries or recorded charges.

## Shared accounts

A ChatGPT account ID names a workspace. Several people can be signed in to it,
each with an allowance and a paid seat of their own.

**Quota.** An account is split when one `usage.get` reply names two or more
people for it. Its readings then go to `person_window_sample`, and
`capacity_window` holds no row for it. In every other case they go to
`window_sample`, also when the reply names one person, so a series by account
always means the account as a whole. Readings of the two forms are never joined,
added or compared. A reply that doesn't list all of a provider's accounts can't
end a split; only a complete one or an entry without a person can. That also
holds for the first reply after a start: an account whose newest stored reading
is a person's counts as split until then. Within a
split account, an entry without a person and two entries for the same person are
discarded with a warning, and the other people's readings are kept.

**Who shares an account.** The Vault states two or more different people when
the sign-ins that it lists name them. A sign-in counts from its first listing
until the first listing without it (`vault_credential_absent`), so a workspace
that passes from one person to another doesn't count as shared. A history row
without a person takes the person of the same credential's next row that names
one, unless the account changed in between.

**Plans and fees.** In a shared account each person has a plan, a tier and a fee
interval. All sign-ins of one person are one seat with one fee. The first
person's running plan continues, and another person's opens at the first call
paid with one of that person's sign-ins: a call that names only the account
doesn't date it. A record without a person opens no plan. Fees also stay per
person while running plans of the account belong to different people, even if
only one of them is still signed in. A removed sign-in doesn't end its plan,
because it doesn't prove that the seat was cancelled. A hand plan on the account
ends the running plans of all its seats.

Tests: `vault_source/shared_workspace_tests.rs`, `capacity_map/tests/people.rs`
and `multiplier/pools/people_tests.rs`.

## Schema 107: quota and plans by person

Migration 107 adds `person_window_sample` and `vault_credential_absent`. It
copies `quota_reset_period` and `quota_retention_cursor` into tables whose keys
have a `person_id`, and leaves the sample tables and the calls untouched.

## Schema 108: fewer charge indexes

Migration 108 drops `priced_charge_one_chain_root`, the index that allowed one
first charge per measurement; the trigger `priced_charge_insert_once` already
refuses a second one. `priced_charge_supersedes_identity`, which allows one
successor per charge, now lists only charges that replace another one.

Some of Model Runner's run totals for xAI were stored with the reasoning still
inside their output. The migration takes it out where the total equals the output
plus the reasoning of the run's own calls, and leaves every other total as it is.

## Schema 109: keep shared spend totals

`fleet_spend_record` keeps one copy of the last saved spend totals per peer
computer. The `record` column keeps the received JSON text, including fields
only a newer Tracker understands; `received_at_ms` records when it arrived.
A refresher tick batches changes and removes old months unless a record still
matches a one-off media allowance in the current settings. A record that differs
from the saved one only in its time is saved at most once an hour, except when
the new time changes whether the record counts. When a computer's ledger file is
copied to a new computer, the new one replaces the old one from that time on. If
the old computer publishes again later, its spend counts again, also after a
restart without the hub. Test:
`budget_fleet_computer_that_returned_after_a_move_counts_after_a_restart`.
New records mark CortexKit `allowance_usage` with `managed_usage: true`. Report
and Runs fallbacks use only marked records. Live limits keep counting the last
known totals even if the record is unmarked and may include a named unmanaged
correction. This applies to records in memory and restored from disk. Missing
totals are not zero, and an upgrade does not clear a peer's saved totals.

`ledger_computer` records the local ledger's computer IDs in order, keyed by
`since_ms`. When the ledger moves, its new computer uses this history to tell
peers which earlier totals no longer count.

These tables hold copies of peer totals or bookkeeping about the local ledger,
not evidence of calls or charges. They do not change recorded spend.

## Schema 110: keep the spend-limit hours between starts

Migration 110 adds the empty tables `budget_hour_saved` and `budget_hour_saved_for`
and the triggers that delete a saved hour when a link or an owner stamp of its calls
changes. See [spend-limit totals](#spend-limit-totals). It adds the empty table
`media_entry_held`. It
also drops `summary_run_cell`, which nothing has read since version 0.1.0. It changes
no recorded call, quantity or charge. The first start after it still reads every
paid call. Test:
`budget_saved_hours_migration_110_starts_empty_and_follows_links_and_stamps`.

A call inside a Claude Code response takes the payer identities of its response,
which are known only after the attempt was linked to its turn. So migration 110
lets `thalamus_payer_call_identity` accept a row after the link while its event is
not recorded. Recording the event then queues its run and its hour. A row for an
event that is already recorded stays refused, since nothing would queue them. Test:
`migration_110_accepts_an_identity_after_the_link_until_its_event_is_recorded`.

The new empty table `fleet_unreadable_record` keeps which computers' last totals records
can't be read, so that a restart doesn't take their spending as known. Such a record
counts for 32 days. Its row stays longer, because the hub delivers the same record again
after a restart, and the digest then tells it from a new one. Test:
`budget_fleet_unreadable_record_counts_for_a_month_across_restarts`.

The new column `budget_hold.lapsed_nanos` is zero for every hold saved before. It keeps
the estimates of grants whose hold had expired unused when their request was asked
again. They reserve nothing, but the price of a call that is reported late comes off
them before it comes off what the fresh hold reserves. Test:
`migration_110_keeps_earlier_holds_with_nothing_lapsed`.

The new column `step_detail.message_entries` is empty for every call recorded
before. A start that reads the user's own transcripts again adds the row for a
response that needs one. A response recorded from a folder that thalamus-harness
declares never gets it later, because the reader skips a recorded call there. Test: `migration_110_leaves_step_details_as_they_were`.

The new column `multiplier_observation.outside_hours` is empty on every row recorded
before, because nobody looked then for calls that name neither an account nor a
sign-in. No row is changed or read. Test:
`migration_110_leaves_multiplier_observations_without_outside_hours`.

Migration 110 also clears `rate_model.catalog_version` for the names that apps give
to a subscription's sign-in, such as `openai-codex`. "No price" was stored for them
as the catalog's current answer, and the vendor's prices stand for them now. Test:
`migration_110_asks_again_for_the_prices_of_sign_in_names`.

## Schema 111: remember settled files and Goose sessions

Migration 111 adds `harness_file` and `goose_position`. The first read fills
them. No recorded call changes.

## Schema 112: read each OpenCode store once

Migration 112 adds the table `opencode_position` and fills it from what
was saved before. OpenCode 2 had a mark, up to which every row was read, and the row of
its oldest open call. It goes on from the mark, or from just before that call if it is
lower, with the marked row as its only anchor. The imported position also asks the
first read to recover quiet tools that the old mark did not track. It looks up the
lowest rowid with a creation time in the past seven days or later, using OpenCode's
creation-time index in the same read-only snapshot as the anchors and first page.
The read starts at the earlier of the usual position and one row before that row.
If no row qualifies, the start is unchanged. Without a suitable index it starts at
zero once, in ordinary pages. The first page's commit clears the marker along with
saving progress, so a restart continues where that page ended. The daily second look
is unchanged.

OpenCode 1 had only a time, which names no row, so its stores are read once more. So
are OpenCode 2 stores without a mark. Calls already recorded come back unchanged.

It then drops `declared_store_cursor`, and from
`source_runtime` the columns `open_row_floor`, `open_row_floor_id`, `sweep_mark_rowid`,
`sweep_mark_id` and `file_identity`. It changes no recorded call, quantity or charge.
Test: `migration_112_opencode_2_upgrade_keeps_the_place_in_each_store`.

## Schema 113: usage without an attempt ID

Model Runner can recover usage without the ID of the original request.
Migration 113 lets `broca_attempt_detail.attempt_id` be null. It leaves old
rows and their protections intact. The fact ID and the position of each share
still identify each call on a repeat read. Test:
`migration_113_preserves_attempt_ids_and_allows_missing_ones`.

## Schema 114: separate unmanaged calls in hourly totals

An app can run both on its own and through CortexKit in the same hour.
The Tracker stores separate attribution totals for the two sets of calls,
even when neither has a known owner. Migration 114 queues hours that contain
unmanaged calls or have no clean summary yet. This includes the undated bucket
and queues affected Runs hours for valuation. Until the new totals are ready,
reports use the recorded calls for those hours. The ledger does not change. Test:
`migration_114_advances_only_qualifying_attribution_revisions_and_queues_runs`.

## Schema 115: separate unmanaged steps in the live feed and chat history

The Tracker marks only outside steps. For each file row it looks up the recorded
call by session, time, producer and step reference, not by who owns the chat
today. Migration 115 does this once for retained rows. A trigger does it for
new rows, including corrections. Superseded rows stay hidden in both views.
`usage.speed.read` excludes marked steps, even if a runner repeats an older announcement
for the same step. Test: `step_feed_origin_migration_backfills_retained_rows_and_prunes_markers`.

`step_span` bounds each app's history reads by the first and last times recorded
for a session and origin. A late step can extend either end. The ranges can
overlap, so the reader still checks each event's runner. Test:
`step_span_upgrade_and_late_events_match_the_same_origin_bounds`.

## Schema 119: credit marks on plan sign-in calls

Migration 119 adds the sparse side table `plan_credit` and four nullable
columns on `thalamus_payer_record`. No earlier migration is edited and nothing
historical is backfilled. Upgrading a store at schema 118 leaves existing
events, measurements, charges, budget links and payer mirrors unchanged, and
`plan_credit` stays empty until an event is recorded with eligible credit
evidence. Test:
`plan_credit_migration_116_upgrade_keeps_115_counts_prices_and_stays_sparse`.

`plan_credit` is keyed by `event_key` referencing `usage_event(event_key)` and
holds `paid_credits INTEGER NOT NULL` restricted to `0` or `1` and nullable
`provider_paid_credits INTEGER` restricted to `0` or `1` when set. A table check
requires `paid_credits=1` or a non-null `provider_paid_credits`, so both flags
absent is never stored as a row. Triggers refuse update, delete and `INSERT OR
REPLACE` even when recursive triggers are off. `thalamus_payer_record` gains
`paid_credits` (null or `1`), `provider_paid_credits` (null, `0` or `1`), and
the nullable text columns `sign_in_provider` and `sign_in_method`. The mirror
keeps these facts for a later transcript join and carries them when a restore is
undone. Callers insert with explicit column lists. Tests:
`plan_credit_migration_116_is_sequential_and_creates_immutable_checked_table`,
`plan_credit_migration_116_payer_columns_allow_only_spec_values_and_no_backfill`.

Intake keeps credit evidence only when a share's normalized billed provider
matches its paying sign-in and the method is `chatgpt` for `openai` or `oauth`
for `anthropic`. A Model Runner attempt or segment can state the paying
credential's provider and method in `sign_in`, using `provider` and `auth_method`.
For each absent or empty member, the reader falls back to the paying credential's
name (`resolved_credential` falling back to `auth_selection`) if it has the form
`<method>:<provider>` or `<method>:<provider>:<label>`. A stated member wins over
a different member from the name, and sign-in providers use the same provider
alias table as payer rows. The reader ignores unknown `sign_in` members and
treats a non-object `sign_in` as absent. An unknown method is not eligible. A
missing owner, work class or budget never disqualifies an otherwise eligible mark.

For an event with eligible evidence, `record_event_with_facts_in_tx` decides its
charge basis from that evidence before and independently of any optional
`DecisionInputs`. The attempt is paid when `provider_paid_credits` is true, or
when that flag is absent and `paid_credits` is true; otherwise it is not paid. A
paid attempt is recorded as `metered_api` and an unpaid one (provider false) as
`subscription_included`. Vault answers, including a person's override, producer
subscription hints, and withdrawn or unreadable catalog trust do not outrank or
defer this decision, and the event never enters `charge_basis_deferred`. The
`charge_basis_decision` row uses source `producer`, the method for the billed
provider (`chatgpt` or `oauth`), and the producer's own charge basis verbatim as
`producer_basis`, even when that is `subscription_included` beside a true routing
mark. The evidence row, decision, event and source position commit
in the caller's one transaction. An ordinary first delivery reads no
`plan_credit` row because there is no stored event yet. Tests:
`plan_credit_decision_matrix_holds_without_inputs_against_vault_catalog_and_deferral`,
`plan_credit_first_delivery_performs_no_per_event_evidence_lookup`,
`plan_credit_commits_atomically_with_event_and_source_position_and_event_facts_unchanged`.

Redelivery does not reconsider the sign-in or change the first bill. If the
stored event has a credit evidence row, the reader compares the raw incoming
marks with the stored marks. Different or missing marks then conflict in
`rejected_delivery`. If the stored event has no credit evidence row, new marks
are ignored. Adding, dropping, or changing only `sign_in` is never a conflict.
Pushed repeats still write `redelivery_log`, and supported late step or media
detail still lands. An operator can still correct a marked
call's basis through `spend.basis.correct`; the evidence row stays and a later
exact replay keeps the corrected basis. Tests:
`plan_credit_exact_repeat_after_plan_change_and_restart_keeps_everything`,
`plan_credit_operator_correction_keeps_evidence_and_repeats_stay_exact`,
`plan_credit_never_shared_across_users_keys_plan_switches_runs_or_workers`.

A paid attempt with effective basis `metered_api` needs a credit billing rule;
an ordinary API list rate is not a substitute. The Model Catalog dates each rule
and names the provider and sign-in method that it is for. The rule must be in
force at the time of the call for the recorded billed provider and its eligible
sign-in method. Pricing trusts the evidence row and does not parse the paying
credential's name again. A rule for another sign-in, or one of a kind that this
version does not know, does not count. When the rule is missing, dated
measurements with a quantity receive `no_rate`, not zero cost. The unpriced
charge has no catalog source or resolution time. Its `catalog_entry` records
the ledger reason `missing_credit_billing` and the attempt's true markers, not
a catalog response. Measurements without a quantity still receive
`missing_quantity` after the ordinary date and basis checks. Publishing an
ordinary first list price for the model does not requeue this refusal.
If an operator changes the basis to `subscription_included`, normal plan
coverage applies; changing it back looks for the rule again and restores the
refusal while it is missing. Neither correction changes the call's original
credit evidence.

A rule that is in force takes the model's ordinary list rates at the time of the
call. The protocol library's selector (`CreditBillingWire::rate_key`) names the
rate key of each measurement, after the model's own billing rule, such as
reasoning billed as output. A rule can bill one class as another: ChatGPT credit
bills a cache write of any lifetime as input. It can also keep the base price for
a long prompt. Price windows, withheld and borrowed rates, quantity rules and
rounding are the same as for an API call, and so is the refusal of a combination
that has no price: the other measurements of the call keep their charges.
`catalog_entry` is the evidence of an ordinary charge with a `credit_billing`
member, which holds the rule's `provider_id`, `auth_method` and
`established_at_ms`, and `price_is_estimated`. That flag is true when the amount
relies on something that the vendor does not state, such as the price of a long
prompt. It says nothing about who paid.

If a part of the prompt was not counted, or the event can sum up several
requests, a rule that keeps the base price at every prompt size still prices the
counted measurements. `price_is_estimated` is then true for each class whose
rate a prompt threshold could concern. A rule that follows the thresholds refuses
such a call with `rate_tiered`, as for an API call.

The rules come with the charge-basis facts in `charge_basis_cache`, so they also
decide after a restart without the catalog. Until a complete reply with the
credit rules has been read, a paid call stays in the queue without a charge, and
the other calls are priced as usual. Facts saved by a version that did not read
the rules count as unread. A complete reply without any rule is an answer: the
call is refused as above. A call refused for want of a rule is priced again only
when an operator reprices it. A rate must cover the time of the call.
Tests: `plan_credit_rule_changes_only_the_paid_call_of_a_long_fast_prompt`,
`plan_credit_without_exceptions_follows_the_price_list_exactly`,
`plan_credit_rule_starts_and_ends_exactly_at_its_dates`,
`plan_credit_places_a_fractional_prompt_strictly_above_the_threshold`,
`plan_credit_prices_an_unknown_prompt_only_when_its_size_decides_no_price`,
`plan_credit_keeps_the_catalogs_refusals_and_rules`,
`plan_credit_does_not_price_other_units_as_tokens`,
`plan_credit_takes_the_price_of_the_calls_window`,
`plan_credit_in_force_never_takes_or_waits_for_a_first_price`,
`plan_credit_waits_for_the_first_timeline_without_holding_up_other_calls`,
`plan_credit_is_priced_by_saved_rules_after_a_bad_reply_and_a_restart`,
`plan_credit_is_not_decided_by_the_rules_of_a_withdrawn_catalog`,
`plan_credit_is_not_priced_by_a_rule_that_was_replaced_during_the_lookup`.

## Paid extras in reports

`paid_extras` describes a subset of usage already included in the enclosing
figures, not another charge or balance. A call counts once when its original
credit evidence says it was paid and its current basis is `metered_api`. Calls
with no evidence or an explicit provider false do not count. A correction away from
metered removes the call from the subset; a correction back uses the original
evidence again.

When at least one call counts, the object has all five fields:

| Field | Meaning |
|---|---|
| `nanos` | Sum of the call measurements' priced current heads, including the priced part of an incomplete call. |
| `estimated_nanos` | Part of `nanos` for which either the payer or that particular head's price is estimated. A price estimate does not affect a confirmed sibling head. |
| `calls` | Number of qualifying physical calls. |
| `estimated_calls` | Calls with an estimated payer, at least one priced head with an estimated price, or both. |
| `unpriced_calls` | Calls whose billed total is incomplete, including calls with no measurements or pending prices. A declined measurement with an exact stated zero does not itself make the call incomplete. |

The payer is estimated when the routing mark is true but the provider did not
confirm it. A price estimate comes only from the priced head's recorded
`catalog_entry.credit_billing.price_is_estimated`, not an estimate of tokens,
list value, balance or reserved spend. One call can be both estimated and
unpriced, including a routing-only paid call without a price.

Money fields use signed 64-bit integer nanos and the counts are unsigned
integers. A spend-report row or total uses its own currency; a currency-less
figure can count calls but cannot carry priced money in the subset. Runs and
spend-limit aggregates use USD and count calls whose currency is USD or absent.
A paid Runs detail item shows flags even in another currency.

`nanos` and its estimated portion use recorded charges before adjustments and
allowances. `nanos` can exceed the net total. Never subtract it from a net
total or add it again. It does not allocate subscription fees. An allowance on
an OAuth sign-in used to test this arithmetic is synthetic, not a feature the
Vault supports.

Schema 120 stores the sparse Runs aggregates in `runs_extra_credit`, keyed by
the existing Runs detail group. Ordinary and attributed spend summaries keep
the object in their existing cell payloads. Spend limits retain it with their
existing hour data and publish it alongside, not inside, ordinary fleet spend
amounts. There is no historical backfill.

The Budgets object is a known subtotal of the latest counted local and peer
records. A newer record without the object replaces the previous value;
absence does not prove there were no extras. The object never makes a scope
appear, so Overall may count a call that no other row shows. The period's own
`estimated_nanos` is still a reservation fallback for unresolved usage, not the
billed estimate inside `paid_extras`.

## Schema 121: date the live chart by its newest step

Migration 118 indexes the time of each step in `step_feed`. A late correction
to an older step does not move the chart's one-day window backwards.

## Schema 122: history ranges for Antigravity and Model Runner

Migration 119 adds ranges to `step_span` for Antigravity events and Model Runner
events with an attempt ID. Both use the CortexKit origin. Triggers extend those
ranges when an Antigravity event or an attempt detail arrives; existing app
ranges are unchanged. `usage.steps.hosts` still checks for a main Antigravity
payer record or a whole Model Runner attempt before listing either host.
Test: `step_hosts_upgrade_118_to_119_matches_a_new_store`.

## Schema 125: stored inputs for the Analytics report

Migration 125 creates the projections without reading any calls or filling any
cells. The summary pass fills finished hours and spans in the background, newest
first. Reports compare the paid-call completion marks with the current summary
and attribution revisions in the report snapshot. They read the ledger for
uncached hours, partial hours and, for allowance usage, calls without an occurrence
time. Credits still round once for each payer and local day in each report group.

A span can replace hourly cells only if it fits both the report interval and
the requested bucket without crossing that report's local midnight, every
existing hour is current, and the span accounts for the same number of calls.
If any check fails, the report reads the hours as usual. The span's cells carry
unrounded values, so the UTC fee-day weights and recorded costs do not change.

Reports by provider or model alone read the same rows, because they are far
fewer than the ordinary hourly cells, which also name folders and logins. If an
owner became known after the ordinary hours were built, those hours answer
until the owners' rows have caught up. The reply is the same either way.

## Schema 124: plans of calls recorded under a sign-in's name

Pi, Oh My Pi, OpenCode and Goose record a subscription's sign-in as a provider of
its own, such as `openai-codex`, while the Vault names the plan's vendor. A
call's plan is looked for under the recorded name first, then under the vendor's,
with the same names as for prices (`sign_in_names.rs`), and the Vault's plan starts with
the first call under any of them. Migration 124 advances
`pricing_selection_state.plan_generation`, so calls that had found no plan are
looked at once more after the update, and marks the hours that hold such calls
for a new valuation. Tests:
`a_call_under_a_sign_in_name_finds_the_plan_of_its_vendor_in_every_reader`,
`an_hour_valued_before_step_124_gets_the_plan_of_the_vendor`.

## Schema 123: proof for matching quota keys across computers

Migration 123 adds nullable `same_key` to `credential_window_sample`, without
backfilling history or adding an index. Poll and event readings can carry an
opaque value of 32 lowercase hex digits, compared exactly as received. A missing
or invalid value leaves it null and does not discard the reading. Replacement
keys do not change earlier samples. Local history still uses `credential_ref`;
the proof is used only when every accepted sample in the widened interval has
the same valid value. No display label is stored.

## Schema 128: finished quota hours

Migration 128 adds empty derived tables and insert and delete triggers. It does
not read or rewrite historical readings. The previous binary's normal version
check still refuses the newer ledger. Its reading inserts and retention deletes
would otherwise keep the new projection safe: SQLite runs the invalidation
triggers when those writes occur, and the previous binary does not use either
new table.
