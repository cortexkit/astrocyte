# Configuration

Edit **Spending Tracker** in the CortexKit desktop app's Settings page. The
CortexKit daemon owns the settings file and delivers complete settings views
to Astrocyte. [The production example](prod-config/astrocyte-v2.jsonc) shows
the file format.

## Where the file lives

`<config home>/cortexkit/astrocyte.jsonc`, where the config home is
`XDG_CONFIG_HOME` if set, otherwise `~/.config` on Unix or `%APPDATA%` on Windows
(falling back to `%USERPROFILE%\AppData\Roaming`). This file holds this computer's
user settings. Astrocyte declares the path but never opens it when serving.

## Check a file before you use it

```sh
ck-astrocyte --check-config /path/to/astrocyte.jsonc
```

This makes the same check as the review of a settings change, for one file as
this computer's only settings, without opening the store, connecting to
subc or touching the network. It exits 0 when the file is valid, and when the
file does not exist (it then prints that the defaults apply without user
settings). It exits non-zero with the reason when the file cannot be read or
decoded, or when a value is refused, such as an amount outside $0–$1,000,000.
Tests: `check_config_accepts_only_the_remaining_members`,
`check_config_refuses_the_amounts_that_the_settings_review_refuses`,
`check_config_names_each_harness_ingest_refusal`.

Remove the retired `charge_basis` key before installing this version.
`--check-config` refuses a file that still contains it and names the key.
Set any pay-per-use or plan-covered overrides on the sign-ins in the Credential
Vault instead.

## When a change takes effect

Settings take effect live when the daemon delivers a view Astrocyte accepts.
If the content has changed, Astrocyte records it as a new configuration
generation. The refresher uses the new ingest selection on subsequent passes.
On startup Astrocyte uses the last stored generation, or defaults if none
exists. It does not wait for settings delivery.

If Astrocyte refuses a delivered view, it keeps its current settings and
reports the reason in health. Refusals made by the daemon before delivery are
shown in Settings and do not stop Astrocyte from serving.

Remove `poll_interval_secs` from older files. Astrocyte runs a full refresher
tick every 30 seconds; the interval is not a setting. Old Fusiform and insula
connection-path members are also refused: both peers use the daemon location
supplied by the supervisor.

## Peer connections

Astrocyte calls Fusiform and insula after the daemon accepts its startup
handshake. Pricing waits while Fusiform's catalog is unreachable. Insula serves
`usage.get` snapshots and `events_get` quota bodies. A separate reader binds the
existing durable quota consumer without creating it. Bus failures retain one
snapshot per tick; a healthy reader backs up event delivery with snapshots at
the earlier of ten minutes or the freshness horizon minus one cadence. At the
[fixed 30-second cadence](#when-a-change-takes-effect), the horizon is 120 seconds
and quiet readings are refreshed after 90 seconds. Events update
accounts between ticks and reset freshness; empty pulls do not. A gap, a new
epoch or a bad digest in the quota event stream triggers a full `usage.get`
snapshot on the next tick. Capacity is advisory and never blocks spend recording.

## Members

The root is a closed JSONC object (comments and trailing commas allowed).
Unknown and repeated members are refused. Settings not supplied by the user or
fleet layer use the defaults shown below.

### `harness_ingest`

```jsonc
"harness_ingest": { "enabled": true, "exclude": [] }
```

Which sources the refresher drains. `enabled: false` turns off the histories that
AI apps keep themselves: `claude-code`, `codex`, `opencode`, `pi`, `gemini`,
`goose`, `omp` and `kimi`. CortexKit's own calls are still read, because spending
limits count nothing without them. Otherwise each source key in `exclude` is
skipped, and calls of a skipped source don't count toward limits. Valid keys are the
`INGEST_SOURCES` list: `claude-code`, `claude-code-thalamus`, `codex`,
`opencode`, `opencode-thalamus`, `pi`, `pi-thalamus`, `thalamus-payer`,
`gemini`, `goose`, `omp`, `kimi`, `broca`, `colliculus`. A skipped source
is not read and its `source_runtime` row is removed, so it never reads as
stale. Events it already recorded stay. Refused: an unknown key and a key listed
twice. Tests:
`an_unknown_excluded_producer_is_refused_by_name`,
`with_the_apps_off_a_source_of_our_own_can_be_excluded_too`.

The `pi-thalamus` source reads THALAMUS's declared on-demand Pi sessions under
the [Pi sessions contract](thalamus-pi-sessions-contract.md). It is enabled
unless excluded. The new exclusion value adds no config member: existing
documents and stored generations remain compatible without naming it.

### `spend_limits.time_zone`

```jsonc
"spend_limits": { "time_zone": "Europe/Madrid" }
```

This optional IANA time zone sets midnight for day and month limits and media
allowances, including daylight saving changes. Set the same zone on each
computer to reset together. Without a setting, each computer uses its system
zone and falls back to UTC with a health detail if that zone is unavailable or
unrecognized. An invalid configured name is refused, leaving the previous
settings in effect. The setting applies live from the user layer, and does not
affect one-off allowances.

### `spend_limits.when_unreachable`

```jsonc
"spend_limits": { "when_unreachable": "keep_going" }
```

**When this computer can't reach the others** controls how spend limits work
without a current fleet connection. `keep_going` (the default) checks against
the last known totals for matching periods, even if those totals are stale. The
same applies to the monthly allowance usage other computers reported.
`stop` refuses new paid requests under an ordinary limit without asking for
approval unless this computer has published its totals and read the fleet
totals within the last 60 seconds and can read the other computers' records.
Another computer being offline does not by itself stop work. Requests with no
applicable limit are unchanged. A zero estimate needs no check unless it would
restore a whole-run reservation. If the computer cannot connect to the hub or
the hub is not ready to store totals, the Tracker keeps the last known totals
from other computers alongside local totals. It reports this connection problem
as degraded health only in `stop` mode. A media request covered by an
ordinary limit still follows that limit's sync policy. A media allowance without
an ordinary limit uses the last known matching totals even in `stop` mode.
The settings declaration
treats a switch to `stop` as tightening the limit, and a switch to `keep_going`
as loosening it.

### `spend_limits.media`

```jsonc
"spend_limits": {
  "media": [
    {"id":"video-review", "scope":{"overall":true}, "kind":"video", "mode":"ask"},
    {"id":"agent-allowance", "scope":{"alfonso":"example-agent"}, "kind":"all",
     "mode":{"limit":20.00, "period":"once", "since_ms":1797200000000}}
  ]
}
```

These live user settings cover media requested by a Fonso (a long-lived AI partner),
not the stack's own voice, dictation or calls. `scope` has exactly one member:
`alfonso`, `project`, `workspace` (each with its ID), or `overall: true`.
`kind` is `all`, `image`, `video`, `speech`, `transcription` or `music`.
Rule IDs and scope-target/kind pairs must be unique. Invalid settings leave
the previous configuration in effect.

The most specific matching rule decides whether to ask or try an allowance:
Fonso, project, workspace, then overall; at the same scope a specific kind
beats `all`. With no rule, ask each time. Allowances use the same USD numeric
amounts as ordinary limits ($0–$1,000,000, rounded down to cents). Day and
month use the spend limits' time zone. `once` requires `since_ms`, has no reset,
and keeps its prior spend when only the amount changes. Other periods refuse
`since_ms`. Every matching allowance and every applicable ordinary limit still
counts the request. Media allowance totals include spend from computers with
matching rules and counting windows. Changing the amount does not stop that
spend from counting; changing a one-off allowance's start does.

The daemon's fleet layer shares spend limits across computers. A value in a
computer's own settings overrides the shared value for that whole unit, even
when the local value is an empty map or list. A unit is one period for an
overall or default Fonso amount, the entire `alfonso`, `project`, `sign_in`
or `media` map or list, the time zone, or either limit policy individually.
The declared settings schema is pinned in
`crates/astrocyte-module/test-vectors/settings-declaration-v7/`.

## Served quota coverage and pricing

There are no settings for quota providers, pools, model lists, plan prices or
reasoning billing. Insula supplies the quota windows and their model scope.
Fusiform supplies plan prices and model lists for subset pools at the UTC
midnight ending the observation day. The multiplier needs Fusiform to serve
dated `plan.prices`. Fusiform builds before `c478bb11` answer these only in
store mode and refuse them in models.dev mode; until Fusiform can serve them,
the multiplier records no observations. For a `bad_request` on a dated
plan-price request, automatic retries back off from one minute up to ten
minutes, timed from the refusal. The refusal is shown in health metrics without changing overall
health status.

A subset list is keyed by the catalog provider agreed on by the pool's
readings and the pool ID, not by the quota provider's name. If the readings do
not agree on a catalog provider or there is no nonempty list for that pair,
the pool is unmeasured. Vault plan history
attributes subscription calls and quota readings by account or paying credential.
See [Subscription multiplier](subscription-multiplier.md) for coverage,
matching rules and eligibility.

Valuation starts from each call's own catalog provider, with any alias or quota
proxy the catalog serves. Pricing and valuation use the model's served
`rate.reasoning`: an explicit `billed_as rate.output` rule uses the output
rate; otherwise reasoning needs its own rate and is unpriced when none applies.
See the [data model](data-model.md#catalog-rate-units-and-quantities) for the
rate grammar and quantity rules.

Remove `subscription_multiplier` and `reasoning_billed_as_output` from the live
file. `--check-config` refuses either member by name. Older configuration
generations already stored in the database still load; the removed values
are ignored, not used as a fallback.

## Reverse a change

Restore the previous values in Settings. When the daemon delivers them,
Astrocyte records them as a new generation if they differ from the current
settings. You do not need to restart or roll back the store. Ledger rows written while
the other configuration ran stay: an excluded source's events, historical
unpriced rows (reprice them with
`spend.event.reprice`; see [operations](operations.md)), and existing
multiplier observations (recompute a day with `spend.multiplier.recompute`).
