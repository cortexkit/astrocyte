# THALAMUS payer records: who paid for each call (v1)

This is the binding contract between the thalamus-harness module, which sends
model requests for the Antigravity, Claude Code, OpenCode and Pi sessions it runs, and
astrocyte, which records their usage. Change it only by agreement of both
modules, and bump `schema_version` when an existing meaning changes.

## 1. Why it exists

Astrocyte reads the transcripts of THALAMUS-run sessions from their stores (see
the [Claude Code](thalamus-claude-code-sessions-contract.md) and
[OpenCode](thalamus-opencode-sessions-contract.md) session contracts). A
transcript says how many tokens a call used, but not which login paid, so those
calls are recorded with charge basis `unknown` and no account, and stay
unpriced.

The harness module knows the payer of every request it sends: its Claude Code
gateway picks the vault login before forwarding, and the auth plugins inside
OpenCode and Pi report each finished request to it. A few billable requests
never appear in any transcript at all, such as keep-warm requests and title
generation. Antigravity has no transcript that astrocyte can read. The payer
store is the only durable record of usage for those requests.

Live step events are not a billing record: they are published without replay,
so a missed event would be a missed call. Payer facts come through the durable
store below.

## 2. The payer store (written by the harness module)

Path: `<cortexkit data home>/thalamus-harness/payer/payer.db`, where the
cortexkit data home is resolved as in the session contracts. It is a SQLite
store in WAL mode, separate from the harness module's other stores. Exactly one
process writes it: the thalamus-harness module, which hosts both the Claude
Code gateway and the relay that receives the plugins' reports. The harness
module creates and changes it through versioned migrations, and never holds a
write transaction longer than one insert batch.

```sql
CREATE TABLE payer_meta (
  key   TEXT PRIMARY KEY,   -- 'schema_version' ('1') and 'incarnation'
  value TEXT NOT NULL
);
CREATE TABLE payer_session (
  harness         TEXT NOT NULL,   -- 'antigravity', 'claude-code', 'opencode' or 'pi'
  session         TEXT NOT NULL,   -- the host's own session id
  owner_principal TEXT,            -- who the work is for, as in the roots files
  declared_at_ms  INTEGER NOT NULL,
  PRIMARY KEY (harness, session)
);
CREATE TABLE payer_record (
  seq                  INTEGER PRIMARY KEY AUTOINCREMENT,
  attempt_id           TEXT NOT NULL UNIQUE,
  harness              TEXT NOT NULL,
  session              TEXT NOT NULL,
  request_kind         TEXT NOT NULL,
  step_ref             TEXT,
  recorded_at_ms       INTEGER NOT NULL,
  provider             TEXT NOT NULL,
  model                TEXT NOT NULL,
  charge_basis         TEXT,
  auth_selection       TEXT NOT NULL,
  account_ref          TEXT,
  outcome              TEXT,
  provider_request_id  TEXT,
  provider_response_id TEXT,
  usage_json           TEXT
);
```

- **Incarnation.** `payer_meta.incarnation` is a random id written when the
  store is created and rewritten whenever the harness module detects that an
  older copy was restored. A restored copy could otherwise hand out `seq`
  numbers below astrocyte's read position, and astrocyte would skip real rows.
- **Sessions.** The harness module inserts the `payer_session` row before it
  forwards the session's first request, so astrocyte knows which transcript
  calls to wait for. Sessions that already exist when the harness module
  starts are inserted at start, before any of their requests go out.
  `harness` uses the host name (`antigravity`, `claude-code`, `opencode`, `pi`),
  never a runner's wire name such as `opencode2`. `session` is the host's own
  session id, the one in the transcript when there is one: OpenCode's `ses_…`
  id, Pi's session id from its file name, or Claude Code's session UUID.
  `owner_principal` is the session owner the daemon attested at admission.
- **One `payer_record` row per physical request sent to the provider.** A
  request held or refused before it was sent gets no row.

### Row members

- `attempt_id`: unique and never reused. It is the identity of the row.
- `request_kind`: `main` for an ordinary request, or one of the kinds that
  never have a transcript entry with usage: `keep_warm`,
  `prime`, `resend_first_attempt`, `failed_before_row`, `title`,
  `compaction_hook`, `generate` and `fork_answer`. Any other value makes the
  row unreadable.
  - Antigravity writes `main` for planner steps, `title` for title generation
    and `compaction_hook` for compaction. Astrocyte records all three as
    row-less calls because there is no transcript. Their `step_ref` is NULL.
  - `fork_answer` is the one model request a fork on a Pi head makes. It
    writes no transcript, so its row carries the usage, under the fork's own
    session (declared in `payer_session` with the head's `owner_principal`
    before its first row) and the head's account, login and `charge_basis`.
    There is exactly one row per fork request; no `main` row is written for it.
  - OpenCode's plugin kind `primary` replies with an assistant row that has
    tokens, so it is `main`, including requests from an agent named
    `compaction`.
  - OpenCode's own compaction (`compaction_hook`) and title generation write no
    row with usage; OpenCode adds their tokens only to the session's running
    totals. `generate` is stored nowhere.
  - **This list is tied to what astrocyte reads.** If astrocyte ever records a
    source that covers a row-less kind, that kind becomes `main` first, in a new
    schema version published before astrocyte ships the reader. Otherwise the
    same request would be counted twice.
- `step_ref`: only on a `main` row that the harness module matched to its
  transcript call. It is that call's own key: the entry's `requestId` (the
  `request-id` response header) for Claude Code, the message id for OpenCode,
  and the shared `pi_step_ref` key from `cortexkit-usage-steps` for Pi. A
  Claude Code request can go out through a company's own Anthropic gateway,
  which may drop or replace the `request-id` header; Claude Code then writes
  the entry without a `requestId`. For such a request `step_ref` is the
  stream's message id (`message.id`, the same value as
  `provider_response_id`), and `provider_request_id` is NULL. Astrocyte keys
  that transcript call by its message id, so the two still meet. Anthropic
  request ids start `req_` and message ids `msg_`, so the two kinds of key never
  name the same string. A row-less row never carries a `step_ref`.
- `recorded_at_ms`: when the harness module wrote the row.
- `provider`, `model`: the provider and the model actually sent.
- `charge_basis`: `subscription_included` or `metered_api`. It is stated, never
  inferred from the login kind, because an API key can be a subscription plan
  key. NULL when unsure; any other value counts as unknown.
- `auth_selection`: the vault record id of the login used, as the vault names it.
- `account_ref`: the provider account id, when known.
- `paid_credits` and `provider_paid_credits`: optional integer columns when
  `payer_meta.schema_version` is `'1'` or `'2'`. `paid_credits` is `1` when
  routing chose purchased credit or extra usage, and NULL otherwise.
  `provider_paid_credits` is `1` for paid or `0` for not paid if the provider
  gives an explicit answer for this physical request, and NULL otherwise.
  Either column can be absent independently;
  astrocyte reads it as NULL. An invalid value makes the entire row unreadable,
  so it is set aside as missing spending, not mirrored or used to match a call.
- `sign_in_provider` and `sign_in_method` are optional nullable text columns.
  They describe the credential named by `auth_selection` when the request was
  sent. A column can be absent, NULL or empty without making the row unreadable.
  The reader detects each column independently without a schema version change.
- `outcome`: `completed`, `cut` or `failed`. On a transcript-backed `main` row with
  reported counters, `cut` and `failed` say that the row's counters are better than
  the transcript's (see the [amendment](#amendment-2026-11-15-cache-write-lifetimes-on-main-rows)).
- `provider_request_id`, `provider_response_id`: informational.
- `usage_json`: required on every row-less call, including Antigravity `main`
  calls. Transcript-backed `main` rows can use the
  [cache-write lifetime amendment](#amendment-2026-11-15-cache-write-lifetimes-on-main-rows).
  For an OpenCode 2 or Pi call using a ChatGPT sign-in, the flat
  `service_tier_applied` gives the Model Catalog mode Thalamus requested on the
  wire, not a provider-served tier. It can appear alone or beside cache-write
  lifetime counts or stopped-step estimates. Standard omits it, and SQL NULL
  is allowed. The reader treats `standard` and `default` as no mode and keeps
  any other nonempty name of up to 64 printable ASCII bytes verbatim. A
  tier-only object supplies no token counters.
  For row-less calls it is one
  JSON object in the shape of BROCA's `bill-attempts/v1` envelope usage:
  - `usage`: an object with any of `input_tokens`, `cached_input_tokens` (cache
    read), `cache_write_tokens`, `output_tokens` and `reasoning_tokens`, each a
    non-negative integer. A count the vendor didn't report is left out; absent
    never means 0. `input_tokens` excludes cache reads and writes.
  - `cache_write_5m_tokens`, `cache_write_1h_tokens`: optional, beside `usage`.
    When both are present they sum to `cache_write_tokens`.
    A lone lifetime count does not replace the total or establish one when it is absent.
  - `reasoning_included_in_output`: required whenever `reasoning_tokens` is
    present, including a reported 0.
  - `estimated`: when present, lists the estimated counters in a stopped,
    single-model request. The reader keeps those marks on the measurements.
  - A request the vendor served with more than one model carries
    `usage_by_model` instead of `usage` and the two splits: an array of
    `{model_used, usage, cache_write_5m_tokens?, cache_write_1h_tokens?}` in
    provider order, never reordered or rewritten once the row is written.
    `reasoning_included_in_output` stays beside it and applies to every entry.

  Unknown members of `usage_json` are ignored, but an unknown key inside a
  `usage` counts object makes the row unreadable, so a newly billed dimension
  is never silently dropped. So does having both `usage` and `usage_by_model`,
  or neither.

## 3. Reading (astrocyte)

Astrocyte opens the store read-only and reads rows past its saved
`(incarnation, seq)`, committing them together with its new position in its own
store. It closes the store after every read, so the harness module's deletes
never meet a held file. When the incarnation changes, astrocyte reads again
from the lowest `seq` and skips every `attempt_id` it already holds. A row
astrocyte can't read is set aside as evidence with its location and reason,
and reading continues.
The mirror keeps the first version of each attempt, including the credit marks
and sign-in details. A replay with different flags or sign-in details does not
replace it. The reader carries those details with the payer row when a restore
is undone.

- **Work class.** Every call in a session declared in `payer_session` takes
  that session's `owner_principal` as its work class, whether or not a payer
  row matched. If a roots declaration already gives the call an owner, that
  owner is kept. When both owners are present and differ, payer coverage
  counts the call once in `owner_disagreements`. Calls outside declared sessions
  are unchanged, and calls already recorded keep their original work class.
- **A matched transcript-backed `main` row** gives its call that charge basis,
  `auth_selection` and `account_ref`. A subscription call is then covered by
  its account's ledger plan, and a metered call is priced at list rates. The
  transcript stays the source of the token counts, with the cache-write
  lifetime refinement and stopped-step exception below. When a non-standard
  mode is stated, list valuation and metered pricing use the payer's provider
  and model at that mode's rates, with no fallback to standard.
- **Waiting.** The payer row and the transcript row are written separately. A
  completed transcript call in a session listed in `payer_session` waits
  up to ten minutes for its payer row, separately from any wait for transcript
  completion. If a read of
  the payer store that began after that finds none, a call with transcript
  counts is recorded with basis unknown and no account. Coverage counts those
  calls, and health does not change. A declared OpenCode 2 error reply without
  a `tokens` member cannot be recorded without payer counts. It waits in the same
  queue, but for an hour, because the row of a cut request can be written well
  after ten minutes, for example after a restart. While the store can't be read,
  for example after a new `schema_version`, or is gone after it was read before,
  the calls keep waiting and hold back the session watermark, so THALAMUS deletes
  none of their sessions. If the file is absent and the service confirms that
  Third-Party Harnesses is no longer installed, the usual ten-minute wait can
  end. A stopped or failed module still counts as installed.
  A call from a session store listed by THALAMUS in `roots.json` also waits if payer ingestion is enabled but no completed payer snapshot began after the call started.
- **A row-less row** is recorded as its own call: producer `thalamus-harness`,
  the session as lineage, `attempt_id` as the producer reference, measurements
  from `usage_json`, the payer from the row, and the session's
  `owner_principal` as work class. A row with `usage_by_model` becomes one call
  per entry instead, each with that entry's `model_used` and usage and the
  producer reference `<attempt_id>#<n>`, where `n` is the entry's 1-based
  position. When the row gives a Thalamus turn and run, the call links to that
  turn in Runs. A cut Antigravity attempt keeps the counts it reported. A failed
  attempt with an empty `usage` object is recorded without measurements, not as
  zero usage. A NULL charge basis is unknown and the call stays unpriced.
- **An unmatched transcript-backed `main` row** records nothing and is counted.
  Only the transcript can create its call; when the transcript supplies counts
  but has no match, it is recorded with basis unknown.
- **A recorded call is never rewritten.** A payer row that arrives after its
  call was recorded is ignored and counted. Two payer rows for one call with
  different payer facts are set aside by attempt ID. The transcript call is
  recorded with basis unknown if it has its own counts, or not recorded if it
  needs payer counts. Calls recorded before this contract shipped keep basis
  unknown.

Credit evidence is eligible only when the sign-in provider matches the
normalized billed provider and the method is `chatgpt` for `openai` or `oauth`
for `anthropic`. The reader uses the existing provider aliases. For each absent
or empty sign-in member, the reader uses the corresponding part of the credential
name if it has the form `<method>:<provider>` or `<method>:<provider>:<label>`.
A stated member wins over a different member from the name. If the credential
name provides neither member, both sign-in members must be stated. A missing
session owner does not drop the marks.
A provider answer overrides the routing mark in either direction. A paid
attempt is metered but cannot fall back to ordinary API rates; a provider's
not-paid answer establishes included subscription use.
When matching payer rows for one step, disagreement about eligible credit
evidence is a payer conflict; equal evidence does not require the models to
agree. A late conflicting row still counts as late and the conflicting payer
rows are still set aside, without changing the recorded call.

## 4. Deletion (the harness module)

The harness module deletes a `payer_record` row only when its session is done
and astrocyte's `watermark.get` (served under `log-read-watermark/v1`) is at or
past the row's `recorded_at_ms` plus 60 seconds. Astrocyte's watermark does not
pass a payer row until that row is committed in astrocyte's own store,
including a `main` row still waiting for its transcript call, which astrocyte
keeps itself. Before the store first appears, astrocyte counts each full pass
as a complete read of nothing. If a previously read store goes missing, its
mark no longer advances, even after uninstall: old rows may return with it.
At startup the watermark is `null` until the first complete pass. During
operation the watermark goes back, or becomes `null`, only after
the computer's clock was set back: a row written after that can carry an
earlier `recorded_at_ms` than the last watermark, although astrocyte hasn't
read it. The harness module therefore deletes by its newest answer, also when
that one is lower than the one before, and deletes nothing while it is `null`.
It uses an answer for at most 60 seconds, and never after the clock was set back
since it was read. A `payer_session` row is deleted with the session's last `payer_record`
row. The harness module never deletes an unread row on a timer.

## Amendment 2026-11-15: cache-write lifetimes on main rows

This additive amendment keeps schema version 1 and the existing row-less usage
envelope unchanged. Apart from the single-model usage envelope below, a
transcript-backed `main` row's `usage_json` is either SQL NULL, as before, or
exactly this JSON object:

```json
{"cache_write_5m_tokens": 4, "cache_write_1h_tokens": 7}
```

Both members are required non-negative integers; no other member is allowed.
THALAMUS writes the object only when the plugin reported both lifetime counts
for that same physical request. It never fills an absent part with zero and
never infers either part. A reported zero is retained. Every row for a resent
request carries that physical request's own counts.

For a newly recorded transcript call, astrocyte uses a matched `main` split only
when the two counts sum exactly to that call's own reported cache-write total.
It replaces the plain cache-write measurement with two billed measurements,
using units `token_cache_5m` and `token_cache_1h`, integer quantities and exponent
0, including a measurement for a zero part. The rule is arithmetic, regardless
of provider. Other measurements and payer attribution are unchanged. A Pi
transcript can divide its total by lifetime itself. Then the split is used only
when both parts are the same, not just their sum.

If multiple otherwise matching payer rows report a split, all reported splits
must agree before one can be used. A row with no split does not contradict a
sibling's split. Disagreeing splits, a sum or parts that differ from the
transcript's, or a transcript without a cache-write total keep the transcript's original
measurements and count the call once as `cache_split_mismatch`, exposed as
`cache_split_mismatches` in THALAMUS payer coverage. They are not errors or
set-aside records. With no split, the call is recorded exactly as before.

A `main` row of a request that failed before its provider answered can hold
`{"usage":{}}`. It counts as a row without counts (since version 0.1.1; earlier
versions set it aside). Test:
`a_failed_main_row_without_counts_names_the_payer_of_its_step`.

Except for this form and the single-model usage envelope below, any other non-NULL `usage_json` on a
transcript-backed `main` row is a contract violation:
astrocyte sets the row aside as evidence and excludes it from matching, exactly
as before. This includes missing parts, extra members and malformed values;
these rows count as set aside, not also as cache-split mismatches. The transcript
retains its original measurements under the existing payer wait and timeout
rules. Row-less calls do not refine transcript usage and keep their full usage
envelope.

Only first recording may apply a split. Already recorded calls are immutable,
including calls recorded before a split was available; a payer row arriving
after its call was recorded is counted as late and ignored as before.

When a transcript-backed `main` row supplies single-model `usage`, Astrocyte
reads the reported counters whatever its `outcome` is. If `estimated` is present,
it must be a nonempty list and every name must identify a supplied counter.
A matched row with estimates replaces the transcript measurements and marks
only the measurements that depend on the estimates. A row with reported counters
and no estimates does the same if its `outcome` is `cut` or `failed`: for a
request that did not finish, the app can have stored zeros, or the output count
that the reply began with. For any other `outcome`, a matched row without
estimates names the payer, but does not replace counts already in the
transcript; the split rule above can still refine its cache-write total. An
unknown counter, `usage_by_model` on a `main` row alongside `usage`, or
`reasoning_tokens` without `reasoning_included_in_output` sets the payer row
aside, as do missing counters named in `estimated` and an empty `estimated`
list.

A response without `stop_reason` in a THALAMUS-declared Claude Code folder can
be recorded before its file has been quiet for ten minutes. The mirrored `main`
rows must agree under the payer join for the same native session and step
reference (`requestId`, or `message.id` when there is no request ID), and a row
with outcome `cut` or `failed` must supply readable counts. The join uses those
counts, not the partial transcript counts. An absent, count-free, completed, or
conflicting row does not by itself release an incomplete response. The full pass
discovers new transcript lines; a payer-only fast pass can settle a response
that was already read, without opening the transcript. A response recorded this
way is not changed or set aside by later transcript lines or a restart. Calls
inside that response still wait for the transcript's `stop_reason` or file quiet
and use their own counts. The session is not acknowledged for deletion until
they, too, are recorded. Personal Claude Code folders keep the transcript rule.

A completed OpenCode 2 assistant message with an error but no `tokens` in a
THALAMUS-declared store needs the matched row's counts, estimated or reported.
It keeps the transcript's identity and uses that row's measurements, payer,
admission ID, mode and credit. SQL NULL, an empty `usage` object, contradictory
payer rows, an expired wait with no matching row, and an excluded payer source
all end the wait without recording a call, even as unpriced. They do not set
aside the transcript message. Contradictory payer rows still produce their own
set-aside evidence. Once dismissed, the call stays dismissed across rereads and
restarts, and a payer row that arrives afterwards is counted as late.
A stopped payer row arriving after the wait has expired and the transcript call has been recorded cannot change that call, so its cost is understated and `late_payer_rows` shows the late arrival.
