# Subscription multiplier: matched account-hours

The multiplier is descriptive calibration, not a discovered provider tariff:

```
multiplier = clean API list value / subscription cost of clean quota points
subscription cost = sum(monthly plan USD * window_minutes / 43200 * points / 100)
list USD per point = clean API list USD / clean points
```

An observation day ends a trailing seven-day UTC interval at midnight. Daily
rows overlap; never add them to recover a week's consumption. List valuation
uses catalog rates, not recorded charges. The readings, calls, measurements
and vault plan history for a provider day are captured together before catalog
calls. Recompute can incorporate late inputs. The daily stage can also replace
observations after a source backlog clears. Neither changes the spend ledger.
Coverage and pricing do not come from configuration: the only Astrocyte
settings select which usage sources it reads.

With fleet sharing, each peer supplies the seven-day interval in UTC day parts.
Providers that need the same day and plan-change boundaries share the reply.
A refresher tick asks each peer for at most one missing UTC day, with a
10-second deadline. It reuses complete, caught-up replies for up to 15 minutes;
pending replies are asked for again. A peer contributes only when all parts for
the interval are available. Until then the daily stage reads only this
computer's quota readings and plans, which say what to ask for. It captures the
provider day, with its calls, when all parts are there or no longer waited for.
If that capture shows other plan-change boundaries, the day goes on collecting.
Explicit recompute requests all missing parts in
one pass, with a 45-second deadline per peer.

## Account and credential identities

Quota readings retain their original streams, keyed by quota provider, account
or credential, pool and source instant. Account aliases reported by the Vault
for the same credential contribute to one login. The calculator does not form
a reading pair across an alias switch; the delta between the streams is lost.
In an account that several people share, readings by person are a stream per
person, and all of a person's sign-ins are one login. Its name is the smallest
credential ID that the Vault ever listed for the account and person, and a
person without a listed sign-in isn't measured. A call counts for a person only
if one of that person's sign-ins paid for it; a call that names just the account
counts for nobody's plan. When the quota source changes between readings by
person and readings of the whole account, the stretches on both sides are never
paired. A stream of the whole account is left out as `merged_workspace` while the
Vault states several people for it, because its counter shows whichever person's
reading was newer. See [shared accounts](data-model.md#shared-accounts).
Readings with neither identity remain latest-only and cannot produce a
multiplier. Earlier latest-only readings cannot be reconstructed as history.

Plans come from `vault_plan_history`. A quota-reading pair counts toward a plan
only if the login holds that plan at both readings. A call counts toward a plan
only if its login held the plan when the call occurred and its current charge
basis is `subscription_included` or `unknown`. Reporting tools do not always
identify the payer. Calls marked `metered_api` never count.
This rule does not change recorded spend. A call joins its paying credential
(resolved credential first, then selected credential) or an account alias
known from Vault history. No usable login or no plan means the call counts toward
no pool. A call that names neither an account nor a sign-in still
[takes its hour](#calls-that-name-nobody) from the daily multiplier, which reads
only its time, provider and model. The pace estimate skips it entirely.
There are no producer, provider or model-prefix filters for plan attribution.
The insula quota provider's name need not match the vault or catalog provider.

Credential counters use the same reset, high-water, clean-hour, saturation
and stability rules as account counters. The historically named
`accounts_included`, `accounts_excluded` and `plan_prices` show the account
label when the Vault knows one and `credential_ref` when it does not. The fee
share counts the login once even when several streams contributed readings.

The vault reader uses only `credential.list_scoped` and `auth.watch_scoped`
under the reserved module's `list` grants on the `llm-provider`, `web-search`,
`media-provider` and `embedding-provider` categories or on exact credential IDs.
Plan tiers come only from `llm-provider` records, and it never fetches secrets. It
lists at startup, after every notice and daily as a backstop.
`unknown_method` on the watch switches to polling on full ticks only. Network
work runs outside startup and recording transactions. A notice's new listing
applies between ticks, before further calls are recorded, because how a call is
paid is decided once. The key is exactly `<provider_ids[0]>/<plan_tier>`
when exactly one provider and a tier are present. Otherwise it is unknown.
Effective time uses `plan_tier_since_ms` when it is a non-negative integer no
later than the row's `plan_tier_observed_at_ms` (when that timestamp is present).
Otherwise it uses `plan_tier_observed_at_ms`, falling back to the first observation
of a change when neither time is usable. Invalid start dates are ignored and
reported by `spend.subscription.report` in the optional `invalid_plan_tier_since`
diagnostic. Without a valid explicit start date, an unchanged plan retains its
previous effective time even if the vault re-stamps its observation. Repeated
lists with the same plan and start append nothing; an explicit date-only edit
appends a new history row without rewriting earlier evidence.

When subscription summaries cover only part of the ledger, the report seeks
the uncovered hours by occurrence time and sorts their calls in ledger order.
If the report falls back to the whole ledger, it reads it in that order directly.

For each credential, a snapshot uses the last recorded history row whose start
is before the snapshot's exclusive end. Rows replace earlier recorded evidence
from their own start onward, even when a correction moves the start backwards
across an older row's start. A future-start row does not change earlier snapshots.
The first known plan applies from the login's first recorded call. The lookup
seeks backwards in recording order and stops at the first eligible row,
skipping future-start rows if needed. Date-only edits to an open,
vault-owned ledger plan with the same key leave its fee interval unchanged.
A valid changed catalog fee for the same key starts a successor at the catalog
boundary if it follows the open interval's start. The earlier interval keeps
its fee. Plan history determines the multiplier's tier; ledger intervals
record subscription costs.

Ledger reconciliation runs once after the first successful startup list, when
a snapshot appends history or first confirms a credential-only seed without a
start date, and on a scheduled retry. Unpriced keys retry at most hourly, or
after a minute if Fusiform didn't answer; otherwise the backstop is daily. A
reconcile that failed runs again on the next full tick. Only those reconciles ask
Fusiform for prices, and only ledger changes enter a writer transaction.

A plan's fee starts at the first call that names its sign-in or account. Somebody
who signs in makes that call later. While a priced plan waits for it, each full
tick compares the calls recorded since the last one with the plan, and reconciles
when one is the plan's. Tests: `vault_plan_opens_with_its_first_call_after_the_sign_in`,
`vault_plan_opens_for_a_call_that_names_only_one_of_its_names`,
`vault_asks_again_soon_for_prices_when_the_catalog_did_not_answer`,
`vault_plan_change_is_made_up_for_after_a_failed_write`.

Diagnostics are cached between reconciles. ChatGPT mismatches refresh on a
changed snapshot or daily; their query is not part of an idle tick or an hourly price retry.

## Served pool coverage

Insula's `usage.get` supplies each window's `modelScope`. `all` covers every
call counted toward that login's plan. `subset` covers the models in the
Fusiform `plan.prices` reply's `quota_pools` list. The lookup uses the catalog
provider agreed on by the pool's readings and the pool ID. The ID is the
insula slot name or the raw extra-window ID. For example, an extra window
stored as `extra:5:Fable` has pool ID `Fable`. An extra window with no ID is
known only by its position in an array, so it cannot produce a row or compete
with other windows. Plan prices and subset lists are requested as of the UTC
midnight ending the observation day, including on recompute.

The multiplier needs Fusiform to serve dated `plan.prices`. Fusiform builds
before `c478bb11` serve them only in store mode and refuse them in models.dev
mode. The multiplier records no observations until Fusiform can serve those
requests. A dated `bad_request` pauses automatic requests across provider-days
for one minute, timed from the refusal; repeated identical refusals double the delay up
to ten minutes. A different refusal reason resets the delay and logs a new
warning; replies other than `bad_request` clear the backoff. The refusal is
shown in health metrics without changing overall health status.

A subset includes a call whose recorded `provider/model` exactly matches a
served list entry, even if `catalog.get` has no dated rate facts for it.
Otherwise membership uses the call's own catalog model ID: try an exact row,
then remove a trailing `-low` or `-high` if the row is missing, then try an
alias, then the base of a `<base>-<mode>` name (below). An unresolved model
without an exact list match belongs only to `all` pools. A `quota_proxy` price
link lets a plan's model borrow another model's list prices but does not change
its pool membership. A member with no usable rate contributes unpriced usage to
the pool's diagnostics, not an API value.
List valuation starts from the call's own provider and follows catalog
references rather than a configured provider alias.
Reasoning is priced at the selected output rate only when the served reasoning
rule says so; otherwise it needs a reasoning rate and is unpriced without one.

A harness can record one mode of a model as `<base>-<mode>`, a name that the
catalog does not have. The name is split at its last hyphen. If the base has its
own `rate.<role>` fact with `mode.<mode>`, the call uses the base's rates for
that mode at the time of the call. A role or context tier without a rate for the
mode stays unpriced. The mode is a requested one, so `flex` and `spot` use
standard rates, and a mode that the call records itself has priority. A name
with its own row or an alias never uses this rule. `-low` and `-high` are
reasoning levels, not modes. `rates.requested_mode` in a stored row gives the mode.

For each plan and distinct coverage, only the longest window with known
coverage and one consistent duration is measured. Model lists are compared
as sets. Two equally long candidates for the same coverage both get
`window_tie` rows instead of choosing one. Different coverage can overlap:
a call can count in both an all-models pool and a narrower pool. Excluding
the call's login from one pool does not exclude it from a sibling pool.

A window with no positive duration anywhere gets no row. The row uses the
newest positive duration (the larger duration at a shared instant). Named and
extra windows for the same login and pool ID share one counter and use the
named key; identical readings at the same fetched instant count only once.
Disagreeing readings at the same instant make that pool unmeasured with
`pool_reading_conflict` without suppressing other pools. Missing or differing
scopes, inconsistent durations, and missing or empty subset lists also produce
diagnostic rows instead of measurements. A subset list is treated as
missing when any reading lacks the catalog provider or the readings disagree
about it. A `plan.prices` reply without `quota_pools` leaves subset lists
missing but does not prevent measurement of `all` pools.

For a pre-migration-68 reading with no scope, use the same login's first
post-migration reading for that quota provider and pool, even if it too has no
scope. If the login has no post-migration reading for the pool, use each peer
login's first stated post-migration scope for the same quota provider, plan,
and pool. Only peers that state a value count, and they must agree. For a
missing catalog provider, use the same login's first later stated provider for
the same plan and pool. If there is none, look for unanimous providers among
the peers' first stated readings that are both later and post-migration.
A reading without a window length takes the next later stated length of the
same login and pool key; a pool that never states one isn't measured. The intake
fills the length from the period that insula names (`windowKind`) when it sends
no minutes, with a month as 30 days.
Stated values are never overwritten. Donor readings can be outside the
interval; they supply metadata only, not counter readings or additional logins
to measure. The [data model](data-model.md#quota-readings-and-multiplier-observations)
describes how readings are stored.
See the [module surface](module-surface.md) for the row members and reason codes.

## Counter periods and boundaries

Use `COALESCE(raw_used_percent, used_percent)` and sort by fetched timestamp, not
arrival order. A period ends only when `resets_at` advances by **more than ten
minutes**, capped at half the stated window length for short pools.
Codex recomputes its horizon on each read, so small timestamp changes do not
necessarily mean a new allowance. The tolerance prevents jitter from inventing
a rollover or making normal readings appear stale, while preserving genuine
weekly rollovers. Within a period count only rises above its high-water mark:
rounding dips, drops to zero and rebounds below that mark add nothing. A new
period's first observed value counts from zero, including a first reading greater than
the old period's last reading. A missing/unparseable reset horizon is not proof
of a reset and excludes the hour from calibration.
An older reset horizon arriving after a newer one (outside that same
jitter tolerance) is stale cache data: exclude that sample rather than letting
an old allowance raise the current period's high-water mark. Account diagnostics
count these as `stale_reset_readings`.

Adjacent reading increases are divided across UTC hour buckets in proportion
to elapsed time, clipping both interval boundaries. This is an explicit
constant-burn approximation between samples, not exact event attribution. The
new period's first value is located at its first reading instead. A changed
pair more than **15 minutes** apart is unknown: its hours and interpolated
points are excluded. Equal percentage endpoints in the same known period,
within reset tolerance, instead certify quiet time even across a longer gap.
Saturated quiet time remains unclean; missing reset metadata cannot certify
quiet time. The scan reads through 15 minutes after the end plus one later
candidate. If the first reading at or after midnight is stale (its reset
time is older than the current period's), the scan skips it and closes the last
hour with the next usable reading. That reading must be under the same plan and
within 15 minutes of the last usable reading before midnight. A later changed value/reset cannot certify a long tail; an
unchanged quiet pair can. Both boundaries are clipped to the requested interval.

This reflects event-driven ingestion: insula publishes on change, and the
backstop reads at most ten minutes apart (or earlier for freshness). History
deduplicates repeated **fetched instants**, not equal percentages. A backstop
returning the same cached source instant therefore creates no new sample.
Equal values at distinct fetched instants remain separate rows. Quiet periods
must not be mistaken for missing consumption just because the history is sparse.

Antigravity `vault` readings before **2026-10-20T19:08Z** are excluded because
they measured a different quota pool. This cutoff is not configurable. Later
`vault` and `oauth` readings sample the same counter, although they can be
cached for about one hour. Merge them using the same reset/high-water rules. Claude
readings have no provenance tag; source splitting cannot recover it. An unchanged-reset drop is
treated as noise, never a new allowance. This includes a reading that briefly
drops to 0 and returns to its previous percentage with an unchanged reset time.

## Matching numerator and denominator

A login-hour is clean only when fully bracketed by short or unchanged-period
quiet pairs, all bracketing readings are below 100%, reset metadata is usable,
and its covered calls have no positive unpriced quantity. One positive
unknown-price token is material: premium-model quota burn need not be
proportional to token count. Missing quantities and events with no measurements
are unknown usage, not zero tokens. Like other unpriced usage, they exclude
only the corresponding login-hour in this pool. Each such hour counts once
in `unpriced_share`; the retained clean exposure can still yield an eligible
estimate. No value is fabricated for the excluded usage.

### Calls that name nobody

An app that runs outside CortexKit, such as Claude Code in a terminal, can use the
same subscription. Its session files don't say who paid, so its calls are recorded
with an unknown payer and without an account or a sign-in. The quota readings hold
their use, but nobody can say which login it was. Their value would be missing from
the numerator while their points stay in the denominator, and the figure would read
far too low. So an hour with such a call of the pool's provider is clean for none of
the pool's logins. It counts in `unpriced_share`.

- The pool's provider is the one its readings state, or the first part of the plan
  key when they state none.
- Pi, Oh My Pi, OpenCode and Goose give a subscription's sign-in a provider name of
  its own, such as `openai-codex`. `sign_in_names.rs` translates these names, and
  Antigravity's model names, to the catalog's. A name that it doesn't know takes no
  hour.
- A pool that covers some models loses the hour only if the call's model is one of
  them, by the same rules as for other calls. The model isn't added to
  `pool_member_models`.
- A call that names an account or a sign-in without a plan, and a call marked
  `metered_api`, take no hour.
- The quota belongs to the account, so such a call on another computer takes the
  hour too. That computer sends a slice without an account, a payer or figures. An
  older Tracker there leaves such calls out, and then the row has no
  `outside_hours`.
- There is no threshold. If too few clean hours are left, the row is ineligible with
  `insufficient_clean_hours`: a missing figure is better than a wrong one.
- `fee_multiplier` doesn't change, because it never claimed to know all use.

`outside_hours` counts the login-hours that would have been clean without this rule.
An eligible row without it was measured before the rule and can read too low.
`last_eligible` still takes it until a newer one exists: without a value, AI Model
Routing counts the plan at list price, and that is further off.

Each row measures one **(quota provider, plan, pool)**. Its numerator and
denominator come from the same logins and clean hours. A call can contribute
only if its login's readings for that pool enter the denominator. The report
retains unpriced diagnostics from excluded hours even though `tokens` and
`api_nanos` describe retained hours. Readings without a vault plan do not
veto other logins' rows. If no readings qualify for any plan, the provider
day is normally recorded with no rows. When readings exist but the vault has
not supplied any plan history yet, the provider-day stays open instead. A
known plan with no resolved monthly price is
ineligible and has null ratios. Normalizing fees does not make different
plans' quota points interchangeable.

The report and bucket use each provider's newest recorded day, even when that
day contains only unmeasured rows or has no rows at all. A recompute reconciles
that day's pool set by appending rows and retiring heads for dropped pools;
it never rewrites older observations. See the [module surface](module-surface.md)
for how `latest`, `series` and `last_eligible` handle historical rows.

Vault plan reconciliation creates ledger coverage from the login's first
recorded call, using Fusiform's sourced recurring price. Changing the account
alias neither opens a new interval nor restarts its fee period.
Ledger plans retain any representable sourced currency and monthly or annual
period, including a zero price; the multiplier's USD/month pricing restrictions
remain unchanged. Decimal scales are normalized only when the amount is exact.
Tier changes bound vault-owned intervals and open successors at the change
time. If the vault states a start at or before that of the open interval, the
change counts from the listing that first showed it, because an interval can't end
before it began. Test:
`vault_plan_with_an_older_start_replaces_the_running_one_from_when_it_was_seen`.
If the old interval has ended before the new one could open, because its price or
its tier wasn't known yet, the new one starts at that end, or at the end of a
hand-recorded plan that took over in between. The first interval of another sign-in
of the same account starts no earlier than the end of the last one's. Tests:
`vault_plan_with_an_older_start_goes_on_where_the_old_one_ended`,
`vault_plan_goes_on_after_a_hand_recorded_one_ended`,
`vault_plan_of_a_second_sign_in_starts_where_the_first_ones_ended`.
A hand-recorded plan is never closed or changed. Missing prices create
no new ledger plan and remain visible, with raw provider/tier and account IDs,
in `spend.subscription.report`; a later price is picked up by the hourly retry.
If one plan cannot be changed, its ledger interval stays unchanged and other
plans still reconcile. The report lists the refusal as `reconciliation_refusals`
with `provider`, `identity`, `ledger` (`account` or `credential`) and `code`.
That report also shows hand/vault differences, disagreements between vault
records, ChatGPT credential/account mismatches and vault-read status. Existing
coverage backfill covers waiting calls; the multiplier itself never changes
recorded ledger money.

An in-force Vault plan covers a subscription call whose paying credential
matches or whose account was reported by the Vault for that credential.
The alias can be learned after the call or remain in use after the Vault
reports a new alias. A changed listing starts coverage backfill without
waiting for the daily check. Hand plans still match only an exact account.
Spend reports keep the recorded account and sign-in dimensions; fee allocation
uses the one ledger interval rather than charging for each alias. Calls with
neither identity stay uncovered. Config seeds stay skipped, with one
exception. When the vault states a seeded credential's tier with no start
date, the listing appends no history row because the plan key and start are
unchanged, so the seed remains the newest row. If the vault's latest listing
states the same plan key for that credential, reconciliation treats the seed as
vault-backed and opens the credential's first ledger plan at its first recorded
call. A seed the vault does not confirm creates nothing.

For a producer whose event is one call, the multiplier sums that call's input,
cache-read and cache-write tokens to test context thresholds. Each priced role
selects its own highest `above_context` threshold strictly below that prompt
size, considering only that role's rate rows. A tier on another role cannot
hide a lower applicable tier or force a role off its base rate. Mode and
cache-write lifetime conditions still require their complete matching rate;
they do not fall back to a less-specific condition set. An unknown prompt on a
tiered model is unpriced. Bundled events keep base rates and the existing
`base_rate_tier_untested_tokens` diagnostic because their per-call prompt sizes
are unknown. The `tiered_tokens` diagnostic remains event-level: it counts all
tokens in a per-call event whenever its prompt crosses any model threshold,
including roles priced at base or left unpriced.

A call to a provider that charges more in certain hours is valued at the price of
its own time, also when another computer sends the figures: that computer values
its calls itself before it adds them up. Days recorded before this keep their
base-rate values. See [price windows](data-model.md#price-windows).

A call made up to three days before a new model's first price is valued at that
price, as in the ledger. Days recorded before this keep the tokens as unpriced. See
[first price](data-model.md#the-first-price-of-a-new-model).

Money uses checked integer arithmetic. API list numerators are summed before
one half-even rounding of the row total. Independently displayed model lines
may differ from that total by rounding nanodollars; they are not the source of
the aggregate. Subscription/fee shares also round after aggregation.
`fee_paid_nanos` remains the recurring fee over the **whole observation
interval** for priced accounts of the plan, not the price of clean exposure.
`api_nanos` and `api_nanos_by_model` describe clean hours only, while the
ancillary `fee_multiplier` uses the pool's calls from every hour in the
observation interval. Its numerator, the API list value of those calls, is
served as `fee_api_nanos`, a total only. It's absent on rows recorded
before it was stored. Routing uses the quota multiplier based on clean hours.

## Eligibility policy

All policies are named constants in `multiplier/clean.rs` and
`multiplier/calibration.rs`; they are deliberately
not tunable configuration. Shares use all hours for the pool's priced logins
as denominator, including unobserved hours. Exclusions may overlap, so shares
need not sum to one.

| Requirement | Reason code when rejected | Rationale |
|---|---|---|
| At least 24 clean account-hours total | `insufficient_clean_hours` | Require a minimum matched sample, not a fixed coverage share. |
| At most 25% saturated account-hours | `saturation` | Capped periods select heavy-use traffic, so excluding too much can bias the estimate. Saturated exposure is censored, not free. |
| Reset metadata present throughout observed exposure | `unknown_reset` | A percentage drop alone cannot identify a period. |
| Every included plan price resolved | `unpriced_plan` | No subscription-cost denominator can be fabricated. |
| At least 20 clean points | `insufficient_points` | One point of endpoint quantization is 5% of twenty points. |
| At least 3 active UTC days | `insufficient_stability_days` | Leave-one-day-out evaluation must retain at least two training days. |
| Conditional day-block 95% interval width at most 50% of pooled USD/point | `unstable_estimate` | Limit uncertainty in the retained estimate rather than requiring a fixed coverage share. |
| Positive finite multiplier | `nonpositive_ratio` | Missing value or zero burn is not a free routing price. |
| Tracked sources fresh and drained | `source_backlog` | A successful bounded page can leave older usage pending. |

There is no clean-, gap- or unknown-share veto. Excluding hours from both
value and points reduces sample size but does not itself prove bias. The
minimum sample and measured stability now govern adequacy. `clean_hours_share`
and `gap_share` remain diagnostics, as does `unpriced_share`. Unpriced models
still exclude their hours and are never valued at zero. Saturation keeps its
25% veto: capped periods select the heaviest-use traffic, so their exclusion
can bias the retained estimate even when it is numerically stable.

### Stability and held-out-day validation

The calculation retains exact rate-times-token numerators, points and clean
hours in six-hour bins from the same captured inputs as the observation.
Each bin sums matched login-hour usage and quota points for the pool. Empty
zero/zero bins do not inflate fit metrics; zero-point bins with list value remain.

Three hundred deterministic resamples draw whole UTC-day blocks, preserving
all accounts and bins of a day together. Each draw uses a ratio of sums, not an
average of per-bin ratios. The 2.5th–97.5th percentile span divided by pooled
USD/point is the width gate. This is conditional sample uncertainty, not a
confidence guarantee covering invisible clients, selection bias or a new task
mixture. The fixed seed and resampling method are recorded with the inputs.

For validation, each UTC day is held out; the ratio of training points to list
value predicts that day's six-hour bins. RMSE, centered R² and an OLS cross-check
are reported. No held-out value trains its own coefficient. Validation uses
held-out UTC days, not the seven highly overlapping rolling-week ratios.

`stability_diagnostics` serves the recorded summary. Its immutable inputs and
summary are retained as `plan_calibration` alongside each included account's
JSON diagnostics, shared by the row's included logins. Exact numerators are
decimal strings so JSON integer limits and per-bin rounding cannot alter row money.
Legacy observations without those inputs report null stability diagnostics.

For pools that can be measured, every tracked source must have
`last_success_ms` at or after the interval end and no backlog that could affect
the interval. A known backlog always counts. During an OpenCode 2 maintenance
sweep, an interval is covered only if it ended by the start of the last
completed sweep and the reader can account for newer rows with the sweep or
the rowid tail that reads appends. The tail cannot move the cutoff past that
start because it cannot rule out changes to older rows. Once a tail has read
through the largest rowid without skipping any rowids after the last completed
sweep's verified mark, and has rechecked rows that were in flight or changed
during the sweep, it can publish that sweep's start. If any calls are still
open, it limits the cutoff to one millisecond before the earliest open call's
creation time, or withholds it if an open call has no valid creation time.
OpenCode preserves the payload's `time.created` when completing an assistant
call, and Astrocyte uses that time for its usage, so an open call that started
after the interval does not hold the day. An in-day open call can still hold
it. A tail that skips rowids between itself and the verified mark cannot
publish coverage, and an unfinished sweep does not advance it. A first read
of a store, and a replay after one of its saved rowid anchors moved, do not
inherit the cutoff of a sweep before them.
For declared stores, this backlog is tracked separately from the settlement
watermark. The next sweep picks up in-place changes made to old rows between
sweeps, but automatic repair does not revisit a day recorded without a source
backlog.
Without a recorded coverage cutoff, unknown backlog still counts. While a source
is stale or still draining, the
daily stage retries until two hours after the later of the interval end and
process start. After that deadline it may append a routing-ineligible row
with `source_backlog` so a failing source does not leave a permanent gap.
Before scanning ledger usage, each retry checks source readiness in the same
read transaction. It can still read quota counters to identify diagnostic-only
pools, which do not need usage calls and do not wait for sources to drain.
If readings exist but the first vault plan history is missing, the daily stage
defers quietly until the same two-hour deadline. Then it warns once for the
provider-day and continues checking for vault plan history within the seven-day
lookback, without marking the day complete.
While the Model Catalog's trust is withdrawn or can't be checked, the stage
computes no day and reports the reason (`catalog_withdrawn` or
`catalog_trust_unreadable`) as the multiplier's retry reason in health. Recorded
days stay as they are, and missed days are retried within the look-back.
When the sources catch up, the daily stage can append one superseding
recomputation per provider and observation day within its seven-day look-back.
A source listed in `source_backlog` must have a successful drain before that
automatic repair; removing it from `source_runtime` does not clear its backlog.
Operator recompute checks the currently tracked sources and counts two hours
from the interval end alone. The daily stage also retries while a needed model's
rate timeline is not yet cached. Sources absent from `source_runtime` are not
independently certified; this gate does not prove that traffic outside
ingestion is visible.

Rows expose `zero_measurement_events` and `missing_quantity_events`. The
historical `unattributed_event_share` field is zero on new rows because calls
without a usable login and plan are not admitted; `outside_hours` says what calls
without any login took from the row. The report derives
`unknown_quantity_measurements` from the persisted missing-quantity diagnostics;
several missing measurements in one event count separately there. Event and
measurement counts include excluded hours and apply to the pool's attributed
events. They distinguish an absent
quantity from an event with no measurements. Nonzero counts are compatible with
an eligible row when its retained sample is adequate and stable; neither counts
nor unknown-hour share are vetoes. No schema change is needed for the derived report count.

`spend.multiplier.report` serves the diagnostics. A numeric ratio alone is not
authorization: consumers must use `routing_eligible` and match the plan, pool
and model/request mixture. Pace reads the recorded coverage and rates from an
eligible, unsuperseded pool head, without contacting the catalog. It requires
`plan` or `pool` when bounded candidates are ambiguous at that selection step.
The [pace contract](module-surface.md) describes the time bound and the limit
on offline subset membership. An estimate for one workload is not a tariff
or a quota conversion for a different workload mixture.
