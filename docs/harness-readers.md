# Harness readers

astrocyte records the AI usage of local coding harnesses by reading the
session stores they already write. It never asks a harness to report usage and never writes a
harness's store. The parsers are in `crates/astrocyte-readers`; each
harness's store location, ledger mapping and resume rules are in its
`*_source.rs` file in `crates/astrocyte-module/src`.

## 1. How a drain works

On every full refresher tick each source is drained independently: a failure
degrades only that source's health. A source whose store is absent is not
ingested and has no `source_runtime` row. A source named in
`harness_ingest.exclude` is not read at all (see [configuration](configuration.md)).

A record that can't be read is set aside as evidence and the drain goes on, so
such a drain counts as a success. When a program changes the form of its
records, health says so instead: a source is degraded while, within the last
hour, at least 10 records were set aside for the first time and they outnumber
the calls recorded for the first time. The comparison keeps the first read of a
long history with some old broken entries from raising an alarm. A person sees,
for example: "Model Runner: 1,277 of 1,680 new records in the last hour could
not be read, so their spending is missing. Updating CortexKit usually fixes
this." The state ends when an hour has passed or when recorded calls outnumber
the unread records again, also when no drain runs.

- The counts are kept in memory only, per minute (`set_aside_watch.rs`). After a
  restart, records that were set aside before are not new. Calls recorded from
  those records after a restart don't count either.
- Set-aside records whose spending is not missing don't count: a BROCA segment or
  share that is already billed or contradicts recorded evidence, a copied Pi call
  that disagrees with the recorded one, a THALAMUS payer row's unreadable run
  link, and a Codex archive of a session that never reported usage.
- Most rows of `thalamus-payer` only say who paid for a call that a transcript
  reader records. Its unread rows are therefore compared with the payer rows read
  for the first time, not with calls.
- A record's place is part of its locator. If a program moves many files with
  known unreadable records at once, they count as new again.
- An excluded or absent source is forgotten.

Tests: `a_renamed_member_degrades_health_until_the_hour_has_passed`,
`a_long_history_with_some_broken_entries_stays_healthy`,
`an_excluded_or_absent_source_does_not_stay_degraded`,
`unread_payer_rows_degrade_health_only_when_they_outnumber_the_rows_read`.

Readers open SQLite stores read-only inside one read snapshot, and read JSONL and JSON
files with plain reads. JSONL readers resume from a byte offset that always
ends on a newline; an unterminated tail is left for the next read. Before
trusting the offset they re-hash the last 64 KiB before it with SHA-256
(`jsonl_resume.rs`; Pi keeps its own copy). A shrunk file, a changed file identity
or a changed tail makes the file be read again from the start. Events already
recorded then come back as exact redeliveries, because each event's identity
and content come from the file alone.

The Pi, Claude Code, Codex, Oh My Pi, Kimi and Gemini readers save a full pass
in batches (`read_batches.rs`). They read files in a fixed order. When about
2,000 calls are collected, one transaction commits them with their set-aside
records and the source's progress, and only then does the reader keep the resume
points of exactly those files. In a full tick, a batch without any call or
set-aside record leaves its progress to the tick, which writes the progress of
all such sources in one transaction once every source is read. Until then only
the times of their last successful reads are older. A failed write or a stop loses only its own
batch: earlier batches stay recorded, and the next drain reads the lost batch's
files again.

One session can go on for months and hold most of a history, so a long file is
read in parts. A part ends at a line boundary, after about 2,000 calls or 32 MB,
and leaves the same resume point as a file that ends there. The pass goes on
from that point, and it can pause there too. A file that was changed, cut or
replaced between two parts is treated as it is between two ticks. Until the
last part is read, the fast lane leaves the file alone. Claude Code writes several
lines for one call, so a part does not hand over calls whose newest line is
among its last 256 lines; they wait for the next part. A line that comes later
than that is compared with the recorded call, as in a file that grew. Codex
archives and Gemini JSON documents are still read whole: a compressed archive
has no place to resume at, and a document is one JSON value that Gemini CLI
writes again each time. So are the files in the
Claude Code and Pi folders that thalamus-harness declares. The reader tells
thalamus-harness when such a folder was read completely, and it can only say
that after one pass over all of the folder's files.

A pass that has worked for two seconds ends early in the middle of a long file,
or if some file was never read in this process, as after a start. The source then reports
`has_unread_history`, and the next drain continues the same pass. It skips the
files the pass already settled, including unreadable ones, whose reasons stay in
the health report until the pass ends. Until the last batch, `source_runtime`
holds the current success time and `pending_unknown=1`, so reports and the
multiplier know that calls are missing, and health stays ok. The last batch
clears the flag. Checking files that were read before is routine work: it never
ends a pass early and does not count as unread history. After a failed drain
`has_unread_history` is false, so the next ordinary tick does the retry. Between
full ticks the fast lane, described below, reads only lines appended to files
that changed recently; it commits them in one transaction.

After a start every file is read again. Codex and Gemini then read the files first
that changed after the source's last success minus a day, newest first, so today's
calls don't wait for years of history (`RecentFirst`). A source that never
succeeded keeps its usual order, and so does every pass after the first one. In
both harnesses a call's identity contains its session, so the order can't change
which session owns a call. It can decide which of two contradicting copies in one
session is recorded, so files of one session keep their order among themselves
and move together. The session is read from the start of a changed file and from
the names of the others. In Codex only live rollouts of independent
conversations move: a fork's or subagent's rollout starts with a copy of its
parent's history and keeps its place, as do archived and compressed ones without a
live twin. The other JSONL readers keep their order, because it decides who owns
a call that two sessions contain: Pi ranks its files by header time, an Oh My Pi
or Kimi fork repeats calls under a new session, and a Claude Code fork repeats
request ids that carry no session. Tests:
`a_start_reads_the_files_changed_since_the_last_success_first`,
`a_changed_file_moves_with_its_unchanged_twin`,
`only_an_independent_thread_may_be_read_early`.

Batches don't change what is recorded. Claude Code, Codex, Oh My Pi, Kimi and
Gemini compare each call only with the ledger, in file order. Pi gives a call
that several files contain to the best-ranked session: earliest header time,
then session id, then project root. It reads the headers of new files first and
then the files in that order, so the first copy to arrive already is the best
one. A header without a time comes after all others. An owner that is already
recorded never changes, even if a better-ranked copy appears later. That is also
so for a call in a file that could not be read at first: if another file holds a
copy, the call was recorded with that file's session, and it stays there.
Tests: `pi_batches_match_whole_passes` and one like it for every other reader,
`a_failed_batch_keeps_the_earlier_ones_and_the_next_pass_finishes`,
`a_pass_pauses_at_its_time_limit_only_while_history_is_unread`.

To recognise copies, Pi keeps two short digests and a shared session rank for
every call, less than 200 bytes per call. The digest covers exactly the fields
that must agree between copies; a copy that differs in one of them reaches
quarantine. The other readers' resume points also keep something for every call:
Claude Code 80 bytes, Gemini JSONL two digests, Kimi CLI each message's counts,
Kimi Code how many calls started at each time, and
Codex up to 512 recent responses per file.

A Claude Code transcript never says that a call is finished: lines of a call
follow the one with its `stop_reason`, and a compaction copies old lines much
later. So the reader takes a call as finished only once the ledger holds it.
From then on a line can only repeat or contradict the call. The reader keeps the
call's counters, times, stop reason and a digest of its texts, and compares a
late line with them exactly as with the whole call: a repeat changes nothing, a
grown counter is sent again and quarantined, and a smaller counter or another
session, folder, message or model refuses the call. A call that does not fit
the short form, such as one with a counter above 32 bits, is kept whole. Test:
`late_lines_give_the_same_result_with_short_and_whole_calls`.

Pi replaces its in-memory identity inventory for a file after a complete
reread commits, even if the file now contains no calls. A partial reread does
not discard the previous inventory. Full discovery removes files that are no
longer present and, at the end of the pass, drops identities that no remaining
file reports.

Claude Code and Codex resume snapshots share retained call and turn history.
Each read journals the previous values of keys it changes, rather than copying
all historical entries. A successful ledger transaction publishes those changes;
a failed or stopped drain explicitly restores the journal in reverse. Claude
sessions declared in thalamus-harness's `claude-code/roots.json` resolve all staged
file journals after their combined ledger transaction, before writing
acknowledgements. A file rewrite starts with fresh
history and leaves the old snapshot intact until the replacement commits.

Pi, Claude Code, Codex, Oh My Pi, Kimi and Gemini save the size, modification
time and identity of files they read to a settled end. A file with an unfinished
line, an open call or a record set aside for an unreadable format does not get
this mark. At a start, a file with matching metadata and reader version is not
opened for content. It is read from the beginning if it changes. The saved
identity leaves out the device or volume, whose number can change with a restart
of the computer. Each source has a `READER_VERSION`: raise it when a parser learns
to take something from old files, or it stays missing from every chat that was
read before. Declared Claude Code and Pi folders still use their own read marks
and acknowledgements.

Every full drain still discovers and stats every file. After one observed hour
without change, a complete file with no pending Claude calls may defer its
window check to the next occurrence of its path's five-minute phase, so at most
five minutes after its last content check. The phases spread the checks of files
that were read together. An hour avoids
backing off ordinary pauses in active sessions. After a start, a file whose own
modification time is at least an hour old, and not in the future, counts as quiet
from the first read that reaches its end; otherwise a start would check every old
transcript on every tick for an hour. Tests:
`a_file_that_was_old_at_the_start_is_quiet_from_its_first_read`,
`quiet_files_read_together_are_checked_at_different_times`. Changed size, modification
time or file identity wakes the file immediately; unknown metadata cannot
authorize deferral. Unchanged metadata never extends the five-minute bound.
Once a file change is detected, every-tick checking resumes. For files
already open in the reader, window rewrites and hidden appends are detected on
the next tick for active files or within five minutes for quiet files. A
rewrite outside the checked window may not be detected. Add
full-drain latency to these bounds. Changed payloads with existing event identities
reach quarantine rather than replacing ledger facts. Even an entirely deferred
full drain advances `source_runtime.last_success_ms`, in the transaction that the
full tick shares among the sources with nothing new. A file that
cannot be read does not hold back the others in the Pi, Claude Code, Codex, Kimi
and Oh My Pi readers: the readable files are recorded, health is degraded with that
file's reason, and the drain preserves the previous success time and sets
`pending_unknown` in the same transaction as the records it did read. A Pi file
that disappears between the listing and the read is not an error. Pi, Claude
Code and Codex keep the bad file's resume point, so the next full drain resumes
it once it can be read. An unreadable file does not get a saved end mark.
A store root, or a directory below it, that cannot be listed still fails
the whole drain, apart from the folders that Pi, Oh My Pi and Kimi have beside their
usual one (below), and so does any unreadable file in a Claude Code session folder
that thalamus-harness declared. Tests:
`unreadable_codex_file_is_reported_and_retried_while_others_record` and
`unreadable_claude_code_file_is_reported_and_retried_while_others_record`.
Stopped or rolled back drains do not save end marks. A Gemini JSON document,
the older form of its chats, is read again as a whole when its size, time or
file identity changes, and otherwise never. Goose stays on full ticks.

A full tick reads one page per SQLite store. A new store with a million calls
needs hundreds of pages, so while a source knows of history it has not read once
(`HarnessSource::has_unread_history`), the loop also drains it between ticks, one
page at a time, through the same drain path as a tick (`refresher/first_read.rs`).
An OpenCode 2 full pass continues in the same way until it ends.
After each piece it rests at least as long as the piece took, so reading uses at
most half of one core, and the fast lane and quota events keep their turn. Sources
with unread history take turns. A source whose drain failed waits for the next
full tick. When nothing is unread, the loop only checks flags in memory. A piece is meant
to last two seconds at most: OpenCode 1 reads 2,000 rows per page instead of
10,000 while history is unread, and BROCA 2,000 facts per piece. The fast lane,
described below, doesn't pull from BROCA while facts are unread: both read on from
one cursor, so it would only take the rest between two pieces. Otherwise it pulls
at most 2,000 facts. Test:
`the_fast_lane_leaves_a_producers_backlog_to_the_catch_up`. Pricing takes
turns with the sources while its last pass ended at a limit, one second at a time.

OpenCode 1's `message` table has no index on its update times, so an ordinary page
walks the table to find its rows. One walk finds everything the page needs: the
oldest message, the newest update, the page's end and its rows. Only a cursor of
another store, or a creation time that is no whole number, takes a second one. A
full pass that needs several pages walks the table only at its start and end. Its
first page lists the update time and rowid of every row still to
come, 16 bytes each, and the next pages look their rows up by rowid
(`opencode_row_list.rs`). The list stays in memory until the pass ends. A page from
it covers the same rows as an ordinary page from the same durable cursor, so
restarts, held cursors and equal update times work the same way.

A listed row that was deleted or changed since is skipped. OpenCode stores the
current time with every change, so an ordinary page reads the changed row after the
list. Three things could break that rule:

- A writer can commit a time from before it waited for its write lock. The list
  therefore leaves out rows updated within the last minute.
- A `VACUUM` or a rebuilt table can give rows other rowids. Both change SQLite's
  schema version, which drops the list.
- A copied-in session can carry old times. New rows inside the listed range drop
  the list.

The list is also dropped if the first message changed, if the file was replaced or
shrank, or if a listed row has a new update time that still lies inside the listed
range. The next page is then an ordinary one, which makes a new list. Only an ordinary page can end the pass, and only ordinary pages
collect rows without a usable update time. One gap remains, as in every reader
with an update-time cursor: if the clock is set back during the pass, a change to
a row that was already read can go unseen until the row changes again.
Tests:
`the_first_page_walks_the_table_once`,
`a_walked_page_equals_one_from_separate_queries`,
`a_page_in_the_middle_costs_the_same_in_a_table_of_any_size`,
`a_store_the_list_no_longer_describes_is_read_from_the_table`,
`v1_oracle_list_and_table_scans_record_the_same_calls`.

For OpenCode 1, routine re-reads do not count as unread: once a pass has reached
the newest row in this process, later full passes run one page per tick. Every
unfinished OpenCode 2 pass (a sweep) is drained between ticks, also one that only
repeats known history. Its pages are short, so a large store needs hundreds, and
at one page per tick a pass would take hours. While calls are in flight, the
subscription multiplier completes a UTC day only once a pass that started after
midnight has ended, and it waits two hours at most.
Tests: `an_unfinished_sweep_and_a_tail_that_is_behind_read_on_between_ticks`,
`a_restart_in_the_middle_of_a_first_read_finishes_the_history_once`.

Both OpenCode readers decide with one rule when the next full pass is due
(`refresher/full_pass_schedule.rs`). Without an index on the update times, a pass
walks the whole message table: gigabytes on a store that has been used for months.
The tails record new and completed calls without it, so the pass is a safety net,
and its interval follows its cost. The reader adds up the time that a pass spent
reading, without the rests between its pages. The next one is due after 200 times
that, and after at least an hour. A pass that reads for 18 seconds or less stays
hourly; one that reads for three minutes runs again after ten hours. A pass is
also due when the UTC day has changed since the last one began, so no store waits
longer than a day and the multiplier's day still completes. The interval is kept
in memory only, so a pass is due at every start.

A start doesn't read a store that nobody has written to since the last complete pass
(`refresher/store_picture.rs`). When a pass over the user's own store begins, the
reader notes the identity, size and modification time of the database file and of
its write-ahead log. If the pass ends with nothing left to read or in flight, the
note is saved with its cursor. A start that finds the same files counts the pass as
done without opening the store: the source gets a new success time, and OpenCode 2
also a new multiplier cutoff. From then on the tails read as after any other pass.
On Windows a store with a log is always read, since the time of a file that
OpenCode still has open need not be current there.
An ordinary pass runs if any of this is unknown or different, if a file changed less
than two seconds before the read or carries a time in the future, if the source was
left with work pending or another cursor, or if the clock was set back. OpenCode 1
checks the same again each time a pass is due, until one has read the store in this
process. Declared stores always get their pass, because their watermark depends on it.
Tests: `a_start_does_not_read_a_store_that_nobody_wrote_to`,
`a_start_reads_a_store_that_may_have_changed`,
`a_pass_that_leaves_something_open_leaves_no_picture`,
`a_picture_shows_the_log_unless_it_is_empty`,
`a_picture_of_a_linked_store_shows_its_log`,
`a_store_with_a_time_in_the_future_has_no_picture`.

A costly store still gets its pass after an hour while the last one left
something that only the next one settles. In OpenCode 2 that is:

- calls in flight that were dropped to bound memory;
- a shrink of the table that the tail could not verify;
- a listed row that was gone from its rowid, or replaced there, when the pass came
  to read it. A row whose update time moved forward changed in place, and the tail
  looks it up by message ID instead;
- a pass that ended without proving which rowids it covers, or a tail that starts
  above them.

In OpenCode 1 it is the first pass after a tail started below the newest rows
without knowing which older calls were in flight, and the day after open rows were
dropped to bound memory.

In both, a pass that ends while a call waits for its payer record can't store its
cursor. That alone is not settled sooner, since coverage and the read watermark
don't depend on the stored cursor; a start only reads more rows again. After two
days without a stored cursor, passes are hourly until one stores it.

Two kinds of change leave no trace that a tail could follow, and wait for the
next scheduled pass: a row that becomes an assistant message only after the tail
read it, and a call that finishes after more than 24 hours without a change.
Tests: `the_interval_follows_what_the_last_pass_spent_reading`,
`a_costly_pass_waits_until_the_day_changes_while_the_tail_records_calls`,
`a_long_interval_does_not_delay_the_multipliers_day`,
`an_owed_pass_stays_hourly_whatever_the_last_one_cost`,
`a_cursor_held_for_two_days_keeps_the_pass_hourly_until_it_is_stored`,
`a_row_lost_during_a_pass_keeps_the_next_one_hourly`,
`a_costly_full_pass_runs_less_often_once_nothing_is_owed`.

Between full ticks, the refresher's single writer runs a fast lane every two
seconds (`FAST_LANE_INTERVAL`). It reads OpenCode 1 and 2 rowid tails and BROCA's
`export_facts` tail. Pi, Oh My Pi, Claude Code, Codex,
Kimi and Gemini JSONL readers retain a hot set from full ticks: files modified
within the last five minutes, plus newly discovered files. A file that keeps
growing stays hot. Fast cycles walk no directories and check each hot path with
metadata only, opening it for content only when size, modification time or the
replacement hint changes. On Unix, path metadata supplies device and inode
identity. On Windows, creation time is only a replacement hint. A replacement
with equal size, modification time and creation time can be missed by a Windows
fast cycle; the next full tick keeps the real open-handle identity check.
The fast lane selects hot paths from indexed deadlines without scanning or copying the cold file cache.
Brand-new session files wait for discovery on the next 30-second full tick.
Codex archives,
Gemini JSON documents and declared OpenCode store reads stay on full ticks;
declared readers also check their payer waits in the fast lane. Full-prefix verification, quiet-file
checks, session deletion acknowledgements, pricing, quota polling, multiplier
work, audits and retention keep their existing schedules.

A fast read uses the same event mapping, identities and commit ordering as a full
drain, so later full reads deduplicate it normally. BROCA advances its durable
fact cursor with new facts; each OpenCode reader retains its own in-memory rowid cursor.
After startup or a detected store replacement, OpenCode waits for the first full tick to
compare the file identity with the one stored alongside its cursor. If only the
device number or volume serial changed, the full pass keeps its position only
if the cursor's message still exists and any saved message IDs for OpenCode 2's
oldest row to recheck and last row covered by a sweep still match at their saved
rowids in the page's read snapshot; a different inode or file index starts the
read over.
An idle fast cycle commits nothing, including when
OpenCode's initial tail seed returns only exact redeliveries. Fast reads never
advance `last_success_ms` or clear degraded health for transcript sources. Committed events refresh the
recent-steps memory through the normal post-commit path. Both lanes run on the
same refresher thread and use the same stop signal.

On Unix, both OpenCode readers and BROCA retain read-only SQLite connections
and cached statements between cycles. Unix permits unlinking an open file.
Full ticks check the path's identity and reopen after replacement; errors also
discard the connection. Every read ends its transaction before returning, so
an idle connection never pins an old WAL snapshot or blocks a checkpoint.

On Windows, all three readers close the connection and its cached statements
after every fast or full read. The bundled SQLite Windows file handler opens with
`FILE_SHARE_READ | FILE_SHARE_WRITE`, without `FILE_SHARE_DELETE`, so retaining
the handle would prevent the producer from deleting or replacing its store.
Windows idle cycles therefore reopen present stores and prepare statements per
read; the zero-opens and zero-prepares guarantee applies only on Unix. Cached
absence of the v2 marker still skips the v2 read on both operating systems.
The readers of declared OpenCode sessions close their connection after every
read on every operating system, because the harness module erases a finished
session's folder soon after it ends.

Full ticks discover OpenCode 2 by its `session_v2` marker. When the marker is
absent, the fast lane uses that cached result and makes no v2 query or connection
attempt. A newly added marker waits for the next full tick. Once discovered,
v2-only completed rows reach `usage.cache.steps` on the next fast interval without
moving the durable cursor or changing full-drain health. Both generations obey
the `opencode` ingestion configuration key.

OpenCode 2 full reads commit an open-row floor alongside the timestamp cursor,
in `source_runtime` or the declared store's `declared_store_cursor` row. The
floor normally points at the oldest tracked open call, or at the latest row
when none is open. If catch-up crosses snapshots, the floor also retains rows
that could have become assistant replies after their catch-up window was read:
those updated less than an hour before the sweep began, or since.
A partial scan below the cursor keeps the previous floor. The sweep
pages through assistant rows below the timestamp cursor at
or above that floor, including completed rows. This picks up calls that finish
behind the cursor between pages or across a restart; the ledger skips calls it
has already recorded. The floor carries the message ID at that rowid. A
pre-upgrade floor that still resolves gains an ID without replay. At the start
and on each continuation, the reader checks the floor and verified mark by
rowid. If a slot is empty or now holds a different message, an indexed lookup
checks the original ID. If the ID moved, the reader drops its cached rowids
and restarts a bounded replay of older assistant rows. If the ID was deleted,
the cursor and mark still cover the surviving rows; the sweep continues and
saves the next floor. Renumbering that moves neither surviving anchor cannot
be detected this way.

If the first message was deleted, a sweep keeps its timestamp cursor and
continues with the new first message as its lineage only when the file identity
is unchanged and its saved message anchors still resolve at their rowids.
Otherwise, a different first message resets the cursor rather than assuming a
restored store has already been read.

The sweep lists current keys and malformed timestamps together in bounded
rowid windows, seeking past gaps rather than scanning the unindexed timestamp
range for each payload page. An unchanged timestamp cursor needs no second
catch-up walk: changes at or above it remain visible on the next sweep. A sweep
can list several windows per drain, both for current keys and for catch-up,
even before it has a verified mark. It stops starting windows once the drain
has spent about three million SQLite bytecode steps (SQLite's own count of
executed instructions) and still observes the payload page limit. With a mark,
windows beyond it keep the tighter bound. A sweep that starts from a verified
mark also starts no further window or page once its read transaction is 500 ms
old. While a transaction is open, SQLite can't reset OpenCode's write-ahead log,
and the steps say little about the time that slow pages take. The first window
always runs, and a window in progress is finished. A sweep without a mark reads
history for the first time and has no time limit. Test:
`only_a_repeated_pass_ends_its_pages_by_time`. The assistant scan below the
timestamp cursor still takes only one window per drain without a verified
mark or a floor at the largest rowid.

The verified sweep mark is stored with the cursor (schema 80, see the
[data model](data-model.md)). When a sweep completes, the mark becomes the
highest row at or below the rowid high water that sweep started with: every
rowid up to it was listed by a completed sweep. The next sweep, including the
first one after a restart, uses the mark to recognize already-listed windows.
A row that a sweep sees change after listing it, such as an assistant row
that OpenCode updates when its call
ends, does not withdraw the mark: the reader looks that row up again by rowid,
like a call still in flight, and the next sweep lists it by its update time. A
stored mark survives deletion of its anchor. A move of the mark or open-row
floor invalidates both because other rowids may also have changed. A
store upgraded from an earlier schema has no mark until its first completed
sweep. Until then, a floor at the largest rowid still shows that the previous
sweep left no unread rowids.

The tail reads newly appended rows. A new tail starts no higher than the
verified mark, and still at most 2,000 rows below the largest rowid, so it
never skips a rowid between the last completed sweep's listing and the rows it
reads. Without a mark, as during the first sweep after an upgrade, it starts
2,000 rows below the largest rowid, and its reads do not count as coverage for
the multiplier until a sweep completes.

SQLite may reuse a rowid when the newest session is deleted. Before advancing,
the tail checks the message ID at its last-read rowid. It treats the boundary
as changed if it finds a different ID or if the slot is empty and the top is
at or above it. The tail resumes from the highest recent boundary or sweep
mark that still matches. If the top shrank and no anchor matches or shows reuse,
the source stays pending and the next full pass reads those rows if they are
still present.
When a rewind starts a replay, its target is the lower of the previous tail
boundary and the top in that snapshot. Later polls lower the target if the top
falls below it. The detection poll reads one forward page that can cross the
target; later replay polls cap the forward page at the target until they reach
it. Each replay poll also reads a second page in the same snapshot: the newest
rows in descending rowid order, starting at the current top rather than the
target.
SQLite assigns new rowids above the current top even when it has just shrunk.
After the forward scan reaches its target, the replay ends only when the
forward page joins the newest page without leaving an unread gap. If a gap
remains, the tail keeps coverage pending and walks forward toward the current
top, still reading both pages on each replay poll. The ledger skips calls it has
already recorded. When more than one page is appended and then deleted before
the forward scan reaches those rows, calls outside the newest page can still
be missed. A row created and deleted between polls is never seen by the tail,
whether or not a replay is active.

A change to the first message can mean the oldest session was deleted or the
store was replaced. The tail poll records the completed calls it read because
the ledger identifies them by message ID, not by rowid or store lineage. It
does not advance the tail position or its anchors, and it keeps coverage pending
for a full pass. In a declared store, saving those calls early does not stand
in for the read to the end that a newly done session or folder needs before it
can be acknowledged.

The full page that completes a sweep sets `pending_unknown` when rows still
need a recheck, including calls still in flight and rows above the sweep's
listing that the tail has not read. A tail read also records what the
multiplier gate needs, because only a full page moves the durable cursor. It
keeps the flag set while calls are still in flight, a sweep is running or left
its own pending flag set, or the tail has not covered every rowid from the
mark through the largest rowid. Once the tail has covered that range and
rechecked the tracked calls, it can publish a cutoff no later than the last
completed sweep's start and strictly before the earliest open call's usage
time. It withholds the cutoff if any open call has no valid creation time.
After a restart the reader starts with a sweep before it can establish a cutoff,
unless the store is unchanged since the last complete one.
Module health does not read `pending_unknown`. A declared store reports the
same coverage to its source's pass, independently of settlement.

Codex `.jsonl.zst` archives are immutable snapshots, not appendable streams.
After a complete read, matching metadata skips decompression, including after
a restart. A changed or replaced archive is unpacked again. Unknown metadata
never authorizes a skip.

Records a reader cannot use are counted, not guessed at. The BROCA, Claude
Code, Codex, OpenCode and Pi sources also store them as `set_aside_record`
rows (source key, locator, reason), committed together with the good events
and the resume position; Gemini CLI does the same for calls with a quantity
that cannot be stored. `spend.ledger.coverage` reports them.

Usage that a reader sees but can't turn into a call is such a row too, with its
place in the file. So the warning about missing spending counts it, whether the
quick or the full read found it, and reading the same bytes again adds no second
row. It covers:

- Codex: a running total that went down without a reset, a token count without the
  running total or the response's own usage, and usage without a thread, or without
  a turn and a position. The place is the line. If the file also has a request record
  of the response, that record is the call and no spending is missing. A total that is
  only sent again counts once, and a fork's copy of its parent's lines isn't
  reported, because the parent's file has them.
- Gemini CLI and Kimi CLI: a message that comes again with other usage, named by its
  id, and usage without an id, named by its byte offset (by its position in a JSON
  document).

Tests: `usage_that_is_no_call_is_evidence_with_its_line`,
`a_response_with_a_request_record_is_not_missing`,
`a_forks_copy_of_unread_usage_is_not_reported_again`,
`usage_that_is_no_call_is_evidence_with_its_place`,
`usage_that_codex_reports_in_a_new_form_is_evidence_whichever_read_finds_it`,
`usage_that_gemini_reports_in_a_new_form_is_evidence_whichever_read_finds_it`,
`usage_that_kimi_reports_in_a_new_form_is_evidence_whichever_read_finds_it`.

## 2. Sources

The source key is normally the `producer` stored on every event and the key used by
`harness_ingest.exclude`. OpenCode 2 keeps a separate `opencode-v2` runtime and health
row, but shares the `opencode` producer and configuration key with OpenCode 1.
Declared OpenCode sessions record producer `opencode` too, but have their own
`opencode-thalamus` runtime row, set-aside source and configuration key.
Declared Pi sessions likewise keep producer `pi` and its call identity, with
independent `pi-thalamus` health and configuration.
The `thalamus-payer` source records row-less calls as producer `thalamus-harness`.

| Source key | Harness | Store |
|---|---|---|
| `claude-code` | Claude Code | `<CLAUDE_CONFIG_DIR or ~/.claude>/projects/**/*.jsonl` |
| `codex` | Codex CLI | `<CODEX_HOME or ~/.codex>/sessions/` and `archived_sessions/`, `*.jsonl` and `*.jsonl.zst` |
| `opencode` | OpenCode | `OPENCODE_DB`, else `<XDG data home>/opencode/opencode.db`, tables `message` and `session_message` |
| `opencode-thalamus` | OpenCode sessions declared by thalamus-harness | `<path>/opencode.db` for each declared folder, both OpenCode layouts |
| `thalamus-payer` | THALAMUS payer facts and calls absent from transcripts | `<data home>/cortexkit/thalamus-harness/payer/payer.db` |
| `pi` | Pi | `PI_CODING_AGENT_SESSION_DIR`, else `sessions` in the agent folder (`PI_CODING_AGENT_DIR` or `~/.pi/agent`) and the `sessionDir` of its `settings.json`, `**/*.jsonl` |
| `pi-thalamus` | Pi sessions declared by thalamus-harness | Every `*.jsonl` under each declared private Pi session folder |
| `gemini` | Gemini CLI | `<GEMINI_CLI_HOME or ~>/.gemini/tmp/`, and `.cache/.gemini/tmp/` in the same home for its macOS sandbox, `session-*.json(l)`, files in `chats/`, and subagents' files in `chats/<session>/` |
| `goose` | Goose | `GOOSE_PATH_ROOT/data/`, else the platform data directory, `sessions/sessions.db`, tables `usage_ledger` and `sessions` |
| `omp` | Oh My Pi | `sessions/**/*.jsonl` in `~/.omp/agent`, each `~/.omp/profiles/*/agent` and, on macOS and Linux, `$XDG_DATA_HOME/omp` and each `$XDG_DATA_HOME/omp/profiles/*` |
| `kimi` | Kimi CLI | `<KIMI_SHARE_DIR or ~/.kimi>/sessions/<group>/<session>/wire.jsonl` |
| `kimi` | Kimi Code | `<KIMI_CODE_HOME or ~/.kimi-code>/sessions/<project>/<session>/agents/<agent>/wire.jsonl` |
| `broca` | broca | `<data home>/cortexkit/broca/run-index.db`, table `export_facts` |

Each source resolves its store path by these rules, implemented in
`crates/astrocyte-module/src/harness_paths.rs`:

- `~` is `HOME`, or `USERPROFILE` on Windows. The XDG data home is
  `XDG_DATA_HOME`, else `~/.local/share`, on every OS, as OpenCode itself
  resolves it.
- An override variable that is set but empty counts as unset. The module sees the
  variables of the CortexKit service, not those of the user's shell: on macOS and
  Linux a variable that is only set in `.zshrc` or `.bashrc` is missing here, and
  the source then looks in the usual folder.
- Gemini CLI writes to `.cache/.gemini` while it runs in macOS's own sandbox. In a
  Docker or Podman sandbox it writes to a folder that goes away with the container,
  so those calls can't be read. Tests:
  `production_home_override_drains_from_the_dot_gemini_layout`,
  `a_gemini_sandbox_folder_that_cannot_be_listed_costs_only_its_own_chats`.
- A relative override is refused, never joined to the working directory, and
  so is a home that cannot be resolved. The source's drain then fails with the
  reason and its health is degraded. Tests:
  `empty_overrides_fall_back_and_missing_homes_refuse`,
  `opencode_relative_xdg_refuses_instead_of_falling_back`. Oh My Pi's usual folder
  doesn't depend on `XDG_DATA_HOME`, so a relative one leaves out only the folder
  in it: the log says so once, and the rest is read (test:
  `a_relative_xdg_data_home_leaves_out_only_oh_my_pi_s_data_folder`).
- Goose's platform data directory is `<XDG data home>/goose` on Unix and
  `%APPDATA%\Block\goose\data` on Windows (test: `goose_windows_default`).
- Pi's `sessionDir` counts only when `PI_CODING_AGENT_SESSION_DIR` isn't set. It is
  looked up again on every full drain. `~` is expanded, and on Windows so are the
  drive paths of Unix shells, as Pi does. The usual folder is still read beside it,
  because it keeps the older sessions. Pi takes a relative folder from wherever it
  was started, so a relative one can't be followed, and neither is a `file:`
  address: the log says so once, and only the usual folder is read. The same holds
  for a folder that isn't Pi's alone: the home folder or one that contains it, and
  one that contains or lies in a folder of Oh My Pi's sessions or thalamus-harness's
  `pi-sessions`. Otherwise Oh My Pi's calls, which have Pi's format, would count
  twice, and the sessions thalamus-harness declares would be refused as Pi's own.
  Tests: `pi_session_dir_holds_only_pi_s_sessions`,
  `a_pi_session_dir_of_oh_my_pi_is_not_read_as_pi_s`,
  `a_named_pi_folder_that_holds_the_declared_ones_refuses_none_of_them`. Pi's settings
  inside a project can also name a `sessionDir`; they are not read, so such
  sessions aren't counted. Neither are sessions of a single start with
  `--session-dir`.
- Oh My Pi keeps the sessions of a profile (`OMP_PROFILE`) in that profile's
  folder, and on macOS and Linux moves to `$XDG_DATA_HOME/omp` when that folder
  exists. All these folders are read. Two overrides are not followed:
  `PI_CODING_AGENT_DIR`, which belongs to Pi, so that the two sources never read
  one tree, and `PI_CONFIG_DIR`, which renames `.omp`.
- A folder that lies in another one of the same source, or is a link to it, is read
  once. A session copied from one folder to another is counted once, because its
  calls keep their identity.
- Kimi CLI was archived in September 2026, and its last version installs its
  successor, Kimi Code. Both are the source `kimi`, and both folders are read. One of
  them missing is no fault; the source is absent when both are. A relative
  `KIMI_SHARE_DIR` or `KIMI_CODE_HOME` is refused for the whole source. Kimi CLI's
  folder counts as the usual one in the next point. Tests:
  `kimi_code_is_read_beside_kimi_cli_under_one_source`,
  `a_missing_folder_of_one_program_is_no_fault`,
  `a_kimi_code_folder_that_cannot_be_listed_costs_only_its_own_sessions`,
  `a_relative_kimi_code_home_is_refused_by_name`.
- Only the usual folder of Pi, Oh My Pi and Kimi can fail the drain. If another one, or a
  folder inside it, can't be listed, everything that can be listed is still read.
  The log names the folder once, health shows it like a file that can't be read, and
  the files read there before are gone on with once it can be listed again. Tests:
  `a_pi_session_dir_that_cannot_be_listed_costs_only_its_own_sessions`,
  `an_omp_folder_that_cannot_be_listed_costs_only_its_own_sessions`,
  `a_session_file_is_found_once_wherever_the_folders_lie`,
  `pi_sessions_are_read_from_the_folder_in_the_settings_too`,
  `a_relative_pi_session_dir_leaves_the_usual_folder_read`,
  `omp_profiles_and_the_xdg_folder_are_read_and_a_shared_session_counts_once`.
- The OpenCode session folders come from
  `<data home>/cortexkit/thalamus-harness/opencode-sessions/roots.json`. The
  folders may be inside `opencode-sessions/` or at the sibling
  `launch-head-<name>/data/opencode` runner-head paths. The binding rules are the
  [OpenCode sessions contract](thalamus-opencode-sessions-contract.md).
- THALAMUS's private Claude Code configs come from
  `<data home>/cortexkit/thalamus-harness/claude-code/roots.json`, under the
  [Claude Code sessions contract](thalamus-claude-code-sessions-contract.md).
  An entry's optional, nonempty `owner_session` is core's bound conversation id
  and becomes the recorded call's session, with Claude Code's own id as fallback.
  Already-recorded calls keep their original session. Payer-session membership
  and deletion acknowledgements still use Claude Code's own id.
- THALAMUS's on-demand Pi folders come from
  `<data home>/cortexkit/thalamus-harness/pi/roots.json`, under the
  [Pi sessions contract](thalamus-pi-sessions-contract.md). A declaration's
  required `owner_session` becomes the recorded call's session and keys
  `astrocyte/acks/pi.json`; its `owner_principal` becomes the work class. The
  native id comes from each file's header, including while the declaration's
  `session` is null, and is retained for the Pi payer join. A non-null session
  disagreement refuses the whole folder by name. Done folders are acknowledged
  only after their calls commit, including calls delayed by payer waits.
  Copies count as recorded only when their token quantities agree; absent
  counts are distinct from zero. When payer facts split the cache-write count
  by lifetime, the reader compares their sum with the transcript's total. The
  payer's split is also the one recorded if the transcript divides the write
  itself and both agree. Tests: `hosted_pi_calls_keep_the_payers_cache_split`,
  `hosted_pi_calls_in_an_earlier_form_are_not_set_aside`. A
  disagreement about a copy's counts is set aside by file and record and holds the folder's acknowledgement.
- For a Pi or Claude Code folder received in a move, `imported_through_bytes`
  marks the first billable byte offset: lines starting before it count as read
  for acknowledgement but do not produce calls or steps. The reader accepts a
  newly declared or larger cutoff, but sets the folder aside if a held cutoff
  shrinks or is removed. Before reading a replaced journal, the reader rechecks
  the declaration and defers the folder if it cannot confirm the cutoff.
- broca's store is read only at the default data-home path. A
  `BROCA_STATE_ROOT` elsewhere puts it where astrocyte does not look, and it
  reads as absent.

## 3. What one event is

| Source key | One event | `producer_ref` | `producer_lineage` |
|---|---|---|---|
| `thalamus-payer` | One row-less attempt, or one entry of its model fallback array | `attempt_id`, or `<attempt_id>#<1-based entry position>` | session |
| `claude-code` | One API request: the records sharing a `requestId` (or, without one, a `message.id`), folded at the per-field maximum | `requestId`, else `message.id` | none |
| `claude-code` | One call inside a response: an `advisor_message` or `compaction` entry of `usage.iterations` | `<call key>:advisor:<n>` or `<call key>:compaction:<n>`, where the call key is the response's reference and `n` counts from 1 among the entries of that type | none |
| `codex` | One advancing `token_count` record (`last_token_usage`) | `<turn id>:<n>` for the n-th response of the turn, `<turn id>:after-reset:<n>` for one recovered after a context-window reset, else `<thread id>:ordinal:<n>` | `session_meta.session_id` |
| `codex` | One otherwise unconfirmed `token_usage_record` | `<thread id>:request:response:<response id>`, else `<thread id>:request:ordinal:<n>` | `session_meta.session_id` |
| `opencode`, `opencode-thalamus` | One assistant `message` row whose tokens are final (`time.completed` or `finish` set) | `message.id` | none |
| `opencode`, `opencode-thalamus` | One v2-only assistant `session_message` row with tokens, completed or quiet for one hour | `session_message.id` | none |
| `opencode` | One `compaction` row of `session_message` with tokens that has ended: the summary OpenCode 2 asked a model for | `compaction:<session_message.id>` | none |
| `pi` | One assistant message with usage | `<namespace>:response:<responseId>`, else a composite of entry id, timestamp, provider, model and counts | none |
| `pi` | One compaction or branch summary with usage, or `usage` entry of kind `cache_warm` | `pi:operation:<entry id>` | none |
| `gemini` | One message with `tokens` | message id | `sessionId` |
| `goose` | One model request: a `usage_ledger` row, except those with `cost_source='carried_forward'` | `<session_id>:<created_timestamp>:<id>` | `session_id` |
| `goose` | One chat's accumulated usage without its `usage_ledger` rows, not one call | `sessions.id` | `sessions.id` |
| `omp` | One assistant message with usage | entry `id` | session header `id` |
| `omp` | One `model_usage` entry with usage: a call beside the chat | `omp:operation:<entry id>` | session header `id` |
| `kimi` | Kimi CLI: one `StatusUpdate` record | `payload.message_id` | session directory name |
| `kimi` | Kimi Code: one `usage.record` line with tokens | `<agent>:<time>:<n>`, with `kimi:operation:` before it if `usageScope` is there and isn't `turn` | session directory name |
| `broca` | One unmarked session or `system_one` spend fact | `fact_id` | none |
| `broca` | One share of a model attempt, or one unmeasured call if the attempt contains no shares | `model_attempt:<fact_id>:<zero-based share position>` (position 0 for an unmeasured call) | none |

Pi's call keys in the two `pi` rows above are built by
`cortexkit_usage_steps::pi_step_ref`, the function runners also use, so a
runner's live announcement of a Pi step carries the key astrocyte records.

Rules that affect what is recorded:

- OpenCode 2 is read only when `session_v2` exists; `session_message` alone is
  not a generation marker because OpenCode 1.18 also creates it. An absent marker
  leaves no `opencode-v2` runtime row. Excluding `opencode` disables both readers.
  A completed v2 row is ready immediately, even with a null finish. An incomplete
  row waits until `time_updated` is at least one hour old (`QUIET_WINDOW`), then
  records its reported tokens with a null finish. The hour avoids freezing an
  active stream while still recovering billed calls interrupted by process death.
  Completed or interrupted rows without tokens record no usage. `time.streamed`
  and `finish` alone do not settle a recent row. Output excludes reasoning, which
  is retained as a separate measurement. Agent, provider and model keep their
  producer spelling, except for the names of paid accounts below, and completed `finish` is stored in `step_detail`.
- When a chat gets long, OpenCode 2 asks a model for a summary. That call is a row
  of type `compaction`, whose `status` is `running` and then `completed` or
  `failed`. A running one is a call in flight, but unlike a reply it is never
  recorded before it ends, because its tokens arrive with the write that ends
  it. An ended one without tokens records nothing and isn't looked at again. The
  event belongs to the chat's session and has the work class `compaction`, like
  the summaries of OpenCode 1. OpenCode 1 stores a summary as an assistant
  message, so there it is an ordinary call. A failed compaction names no model;
  provider and model then stay absent and the call is unpriced. If OpenCode had
  to ask twice for one summary, the row holds the sum, and that sum decides the
  context tier the call is priced in.
  A compaction is a call beside the chat, not a step of it (see below).
  The rows of a declared store are skipped, because the payer records already
  carry its compactions (see the
  [payer-records contract](thalamus-payer-records-contract.md)).
  Two kinds of OpenCode's own calls have no row and stay uncounted: titles, and a
  summary written ahead in the background that OpenCode then discards. Their
  tokens reach only the chat's running totals.
  A store that was read before compactions were recorded keeps its cursor, so
  older ones are found only as far as a full pass still looks at them. Tests:
  `finished_compactions_are_recorded_once_under_their_own_model`,
  `a_running_compaction_is_recorded_when_it_ends`,
  `an_ended_compaction_without_tokens_is_not_looked_at_again`,
  `a_forked_compaction_is_counted_once`,
  `a_compaction_is_no_step_of_the_chat`,
  `a_declared_store_leaves_its_compactions_to_the_payer_records`,
  `an_opencode_compaction_is_priced_like_a_reply`.
- A v2 row whose ID remains in v1 `message` is owned by the v1 reader and skipped
  through a primary-key lookup. A v2 call already in the ledger under producer
  `opencode`, absent lineage and the same reference is also skipped, through its
  derived `event_id`. A recorded v2 call is final: later changes to its source
  row are ignored, not compared or quarantined. Both kinds of skip are counted
  in the drain outcome without degrading health. Tests:
  `v2_migrated_copy_with_v1_owner_produces_no_event_or_quarantine`,
  `v2_migrated_copy_after_v1_deletion_keeps_ledger_bytes`,
  `v2_interrupted_completion_is_ignored_with_a_counted_skip`.
- OpenCode 2 uses a cheap rowid tail and bounded point lookups for pending rows.
  Only the periodic full pass advances its own durable update-time cursor. Full
  passes run on startup, while backlogged, after detected replacement, and when
  the schedule described above says that one is due; they also revisit calls below the cursor from the open-row floor
  because aging alone does not update an incomplete row, and a completion can
  still leave its update time below the cursor. Rowid windows also bound the
  scan for malformed timestamps and the catch-up scan that finds rows that
  moved into an already-read timestamp range or became assistant rows. A large
  sweep reports the highest timestamp seen so far while listing keys; coverage
  remains pending and normal freshness still follows successful reads. The
  cursor stays at an inclusive replay boundary until those pages are read. If
  a catch-up point lookup can't find a listed key, the pass leaves coverage
  pending and saves the cursor at or before that key's listed update time,
  below the high water.
  The next full pass can find the moved row because update times only move
  forward. Evicted pending rows wait for a full pass.
  A call without tokens that has been quiet for an hour, such as a step whose
  tool runs for hours, has nothing to record yet. It stops counting as in flight,
  so an aborted answer doesn't hold up the multiplier's day, but full ticks look
  it up by message ID until it is 24 hours old. If it changes, it is a call in
  flight again. The list is kept in memory, bounded like the calls in flight, and
  the first pass after a start fills it again. Tests:
  `a_full_tick_records_a_call_that_finishes_after_hours_of_silence`,
  `a_sleeping_call_is_forgotten_after_a_day_or_with_its_row`.
  Idle tail SQLite
  virtual-machine work is
  independent of message history; schema probes contribute a fixed cost for a
  given schema. Neither reader adds indexes or writes to OpenCode's database.
- V2-only `project_root` is null. At OpenCode commit `68bc26b7`, the assistant
  schema has no root (`packages/schema/src/session-message.ts:213-239`). Session
  `directory` and `path` can be nested locations and change when a session moves
  (`packages/core/src/session/move.ts:74-101`,
  `packages/core/src/session/projector.ts:453-553`). They cannot safely identify
  the immutable worktree where the call happened. The v1 reader continues to use
  its own per-message root without substituting session coordinates.
- A Claude Code response is written as one record per content block, each
  carrying the whole response's usage. A later copy with a lower counter
  refuses the call instead of lowering it. A call without `stop_reason` is
  recorded once its file has not grown for ten minutes
  (`CLAUDE_CODE_QUIET_WINDOW_MS`), with a null `terminal_status`. A call
  already recorded by the retired `thalamus` gateway producer, matched on
  `vendor_request_id`, is skipped. Tests:
  `per_block_copies_of_one_call_become_one_event_at_the_per_field_max`,
  `an_interrupted_call_is_ingested_once_after_the_quiet_window_with_null_status`,
  `a_call_already_recorded_by_thalamus_is_skipped`.
- A Claude Code call is keyed by its `requestId`, the Anthropic `request-id`
  response header. A company's own Anthropic gateway may drop or replace that
  header, and Claude Code then writes the entry without a `requestId` (absent,
  null and empty all count as missing). Such an entry is keyed by its
  `message.id` when it has one and at least one non-zero usage count; the event
  then has no `vendor_request_id`, and the parse counts these records as
  `records_keyed_by_message_id`. An entry with no `requestId` whose counts are
  all zero or absent is a local notice: it is counted in
  `records_without_request_id` and records nothing. A record with nonzero
  usage but neither usable id is set aside by location; a declared folder
  cannot be acknowledged while that usage is unrecorded. Anthropic request
  ids start `req_` and message ids `msg_`, so the two
  kinds of key never collide; a transcript where they do has that call
  refused, not merged. Tests:
  `billed_record_without_request_id_is_keyed_by_its_message_id`,
  `message_id_key_equal_to_a_request_id_key_is_refused_not_merged`.
- A Claude Code response can hold calls of its own: a second model that was asked
  for advice (Claude Code's `/advisor` setting), or a summary of the conversation. Anthropic bills them,
  but the response's own counts leave them out; only `usage.iterations` has them.
  Each becomes an event with its own counts and the response's time, session and
  project. The advisor's event has the advisor's model, and a summary has the
  response's. Neither has a `vendor_request_id` or a `terminal_status`: both
  belong to the response. The rules for a call hold for it as well: it is recorded
  when the response is complete, a later line may only grow it, and a copy written
  by a compaction is no new call. A count that can't be read sets the call aside
  with its line and leaves the response alone. Entries of any other type are not
  recorded, because nothing says whether the response's counts include them. The
  drain log names each file that has some.
  Such a call counts in every report of spending, in Runs, in limits and in the
  multiplier. It is no step of the chat, so the cache page, the step feed and the
  speed figures leave it out. Tests:
  `the_calls_inside_a_response_are_recorded_beside_it_and_are_no_steps`,
  `a_call_inside_a_response_follows_the_rules_of_a_call`,
  `a_copy_written_by_a_compaction_repeats_no_call_inside_a_response`,
  `an_unreadable_call_inside_a_response_is_set_aside_with_its_place`,
  `an_unknown_shape_costs_the_response_nothing`,
  `a_response_recorded_before_only_gains_the_calls_inside_it`,
  `steps_do_not_depend_on_calls_beside_the_chat`.
- Branching a Claude Code chat (`/branch`, `/fork`, `--fork-session`) writes its
  lines again in a new file, with their `requestId`, counts and times but another
  session. The request id alone identifies a call, so nothing is counted twice. If
  a call is already recorded under another session and everything else is equal,
  it is such a copy. The reader skips it, the drain log says how many were
  skipped, and health is unaffected. The chat that is read first keeps the call;
  the other one's is then the copy, even if that chat is the original. The same
  goes for the calls inside a response. A call that differs in anything else
  contradicts the recorded one and is quarantined. In the folders that
  thalamus-harness declares, a call that is recorded at all is skipped. Tests:
  `a_branched_chat_repeats_no_call_and_leaves_the_source_healthy`,
  `a_copy_of_a_response_recorded_before_is_skipped`,
  `a_call_that_differs_in_more_than_its_session_is_no_copy`.
- Forking an OpenCode session writes its earlier messages again under a new
  session, with new ids but the same times and token counts. One provider
  response is one call, whichever copy is read first, so before recording a call
  for the first time the reader looks for the same call already recorded from
  another session. A copy matches the stored call's created time, provider
  (including the name an earlier paid-account call is stored under), model, every token count, and finish reason where both are known. It must also
  have a completed time (for a compaction, the time of its last write), and one of the two sessions must have been created
  after the call's created time: a fork's session is younger than the calls copied
  into it, while a real call never starts before its own session. OpenCode 1 and
  OpenCode 2 share one producer, so a copy is recognised across both layouts.
  Two real calls that start in the same millisecond with equal counts therefore
  both count. If the original session was deleted, the fork's own created time
  still proves the copy. If neither session is left in the store, nothing proves
  it and the call is recorded.
  A skipped copy writes no event, step detail or live-feed step. The drain log
  says how many were skipped, and health is unaffected. Copies recorded before
  this check existed stay in the ledger and re-read as exact redeliveries. The
  check covers the user's own stores only. A declared store has its owner's
  cutoff for copied history instead. The lookup is one seek in the
  `usage_event_multiplier_scope_time` index. A page brings the created times of
  its completed calls' sessions, read in the same snapshot as the calls, so a fork
  that OpenCode deletes before the page is recorded is still recognised. Only when
  a stored call matches and its session is not on the page is that session's time
  looked up in the OpenCode store, at most once per page. Tests:
  `a_forked_opencode_session_counts_each_call_once`,
  `opencode_copies_are_skipped_when_the_fork_is_deleted_after_the_read`,
  `opencode_2_copies_are_skipped_when_the_fork_is_deleted_after_the_read`,
  `a_session_outside_the_opencode_page_is_looked_up_once`,
  `a_forked_opencode_2_session_counts_each_call_once`,
  `an_opencode_2_fork_of_a_migrated_call_is_skipped`,
  `identical_opencode_calls_in_the_same_millisecond_are_both_counted`,
  `an_opencode_fork_of_a_deleted_session_is_skipped_only_while_its_own_session_remains`,
  `opencode_copies_already_recorded_stay_exact_redeliveries`,
  `the_copy_lookup_is_one_index_seek`.
- Forking or branching an Oh My Pi session copies its entries, with their ids,
  timestamps and response ids, into a new file under a new session id. Before a
  call is recorded for the first time, it is skipped if this producer already
  recorded the same provider response id at the same time under another session.
  If either copy has no response id, the entry id and every token count must be
  equal instead. Skipped copies are logged, and recorded copies are kept, as for
  OpenCode. Tests: `a_forked_omp_session_counts_each_response_once`,
  `omp_calls_at_the_same_time_with_different_ids_are_both_counted`,
  `omp_copies_already_recorded_stay_exact_redeliveries`.
- Forking a Kimi CLI session copies `wire.jsonl` lines unchanged into a new session
  directory. A call is skipped if this producer already recorded the same
  `message_id` at the same time under another session, whichever directory is
  read first. Tests: `a_forked_kimi_session_counts_each_response_once`,
  `kimi_calls_with_different_message_ids_are_both_counted`,
  `kimi_copies_already_recorded_stay_exact_redeliveries`.
- Kimi Code writes a `usage.record` line after each model request, in the file of the
  agent that made it. The line has no id. Its reference is the agent folder's name, the
  line's `time` and `n`, which counts from 1 the usage lines with that time in the
  file. A line number would change when Kimi Code repairs a damaged file, because it
  cuts the file back to its valid beginning. A line without a time, or with a count
  that can't be read, is set aside with its place in the file. A line whose counts are
  all zero is a request that failed: it records nothing, and the log says how many
  there were. Tests: `lines_with_one_time_are_numbered_across_parts_and_scopes`,
  `a_file_cut_back_to_its_valid_beginning_keeps_the_references`,
  `an_undated_line_is_set_aside_and_an_empty_one_skipped`.
- `usageScope` is `turn` for a step of the chat. Kimi Code's other calls have
  `session`, such as summaries and titles, or `prediction`, for a guess at the next
  prompt. Those are recorded, but they are no steps, and neither is a call with a
  scope that this version doesn't know: the
  step feed, the cache reads and the speed figure leave them out, as they do
  OpenCode's compactions. A line without a scope is a step. Test:
  `a_kimi_code_call_outside_a_turn_is_no_step_of_the_chat`.
- A Kimi Code call's project is the `cwd` in its session's `state.json`. Earlier
  versions called it `workDir` and kept the file in `session-meta/`; Kimi Code
  changes both only when it opens the session again. While that file is missing or can't be read, calls wait up to ten minutes from their time, as
  others wait for a payer record, and are then recorded without a project. A
  session can change its folder later. The recorded project stands, and the call read
  again is an exact redelivery (`EventPayload::restated_by`). Tests:
  `a_session_of_an_earlier_version_keeps_its_project`,
  `a_call_waits_for_its_project_only_for_a_while`,
  `the_recorded_project_of_a_kimi_code_call_stands`.
- Kimi Code says of some counts that they are its own `estimated` ones, or `partial`
  because the request ended early. They are billed like others and marked in
  `measurement_estimate`, as those of THALAMUS's stopped steps are. Test:
  `estimated_counts_are_billed_and_marked`.
- Forking a Kimi Code session copies some or all lines into the new session's file. A
  copy can have another reference, so a call is skipped if this producer already
  recorded one with the same time, provider, model and token counts under another
  session. If the original is gone, the copy is recorded. Chats that Kimi Code takes
  over from Kimi CLI have no usage lines there, so they count once. Tests:
  `a_forked_kimi_code_session_counts_each_call_once`,
  `kimi_code_calls_with_different_counts_are_both_counted`.
- A Codex subagent fork replays its parent's turns; replayed turns are
  skipped, and a moved rollout re-reads as exact redeliveries.
- A Codex archive uses the same parser and event identities as its plain twin;
  no archive suffix enters the identity. Records with the same producer, session
  lineage and producer reference but different content reach quarantine instead
  of replacing the first observation. Decoding is bounded to 1 GiB in total, 16 MiB per record and a
  64 MiB decoder window. An oversized record is discarded with set-aside evidence,
  and later records are still read. Corruption, truncation, checksum mismatch,
  trailing junk or an exceeded decoded-size limit cannot commit any usage from
  that archive; healthy files still commit. A first failure degrades the source
  without advancing `source_runtime.last_success_ms`. If the same archive fails
  again at the same size, the drain sets it aside with its location and reason;
  that failure no longer holds back `last_success_ms`.
  A change in size or file identity makes the drain try the archive again.
  Activity without supported usage produces a visible set-aside record; its
  token quantities remain unknown.
- When a Codex request exceeds the context window, Codex replaces its running
  total with zero counters. That record is a new baseline and no call. Calls
  after it are recorded as usual. A total that only goes down is no call. It is
  set aside, and the full read that finds it degrades health.
  Earlier versions dropped every call after a reset until the new total passed
  the old one, and numbered the calls from there on `<turn id>:1`, `<turn id>:2`
  and so on. Those calls keep exactly those references, so re-reading them is an
  exact redelivery. The calls that used to be dropped have a separate sequence,
  `<turn id>:after-reset:<n>`. Where Codex also wrote a request record, that
  record was already recorded and stays the only copy. Tests:
  `calls_after_a_context_window_reset_are_recorded`,
  `responses_past_the_old_total_keep_their_numbers_across_two_resets`,
  `request_records_after_a_reset_stay_the_only_copy`,
  `a_total_that_merely_goes_down_is_still_dropped`,
  `calls_dropped_after_a_codex_reset_are_added_without_touching_recorded_ones`.
- Codex request records are matched to native token counts when input and output
  agree, as do any other counters and response IDs reported by both records,
  regardless of which record appears first. A terminal event, new turn or
  subsequent request records an unconfirmed request on its own, keyed by its
  response ID, or by its line position when it has none.
  A compaction record marks the pending request; a later token count confirms it
  or settles it separately. EOF alone leaves it pending across drains, so appends
  and full replays agree. Late confirmations of settled requests are not counted
  again. These supplementary events never allocate native token-count positions.
- A Codex file can name its model only in a `world_state` record. That name
  counts until a `turn_context` names one.
- Some harnesses call a model beside the chat: for a title, a summary, an answer
  that isn't part of the conversation, or only to keep a cache alive. Such a call
  belongs to the chat's session and is paid like a reply, but it is not a step.
  Its prompt differs from the replies', so among the steps it would look as if the
  chat had lost its cache. The cache reads, the step feed, the speed figures and
  every count of steps therefore leave it out. The producer reference tells it
  apart: `compaction:*` for OpenCode 2, `pi:operation:*` for Pi,
  `omp:operation:*` for Oh My Pi, `kimi:operation:*` for Kimi Code, and
  `*:advisor:*` and `*:compaction:*` for the calls inside a Claude Code response. The list is in
  `astrocyte-core/src/side_calls.rs`. Earlier versions showed Pi's operations as
  steps. A Pi `cache_warm` entry has never counted as a use of the cache when the
  cause of a rewrite is looked for, because its transcript doesn't say when the
  request started or how long the cache lives. Tests:
  `steps_do_not_depend_on_calls_beside_the_chat`,
  `harnesses_with_side_calls_have_the_statements_for_them`,
  `billed_operations_keep_entry_keys_and_model_less_attribution`.
- Oh My Pi writes a `model_usage` entry for each call beside the chat: titles,
  `/btw`, recaps, parts of a compaction, branch summaries, small classifiers and
  cache refreshes. The entry names its own provider and model. A fork copies these
  entries too, and they are skipped by the entry id and the token counts. An entry
  whose usage can't be read is set aside under its file and id, and one without an
  id degrades health like a message without one. Earlier versions didn't read
  these entries, so a start adds the ones in the files that still exist. Tests:
  `model_usage_entries_are_calls_beside_the_chat`,
  `a_call_beside_the_omp_chat_is_an_event_but_no_step`,
  `an_omp_fork_counts_each_call_beside_the_chat_once`,
  `calls_beside_an_omp_chat_are_added_to_a_recorded_one`,
  `an_unreadable_call_beside_the_omp_chat_is_set_aside`.
- Of Pi's `usage` entries only kind `cache_warm` is counted. Extensions write the
  other kinds, such as `subagent`, for runs that have a transcript of their own.
- Pi operations use only their own model and provider, including absence. They
  never inherit the preceding assistant's model. Their reasoning remains nested
  in output, and their reported cost does not establish a charge basis. Existing
  assistant timestamps and fallback identities are unchanged; request-start
  timestamps are not adopted.
  Pi calls in declared payer sessions take the session's `owner_principal` as work class; already recorded calls are not changed on reread.
- Windows doesn't distinguish `c:\` from `C:\`, and one harness can write both:
  VS Code starts Claude Code with `c:`, a terminal with `C:`. So the ledger stores
  the drive letter of every call's `project_root` in upper case, whichever reader or
  peer it comes from. The rest of the path keeps its case. Calls recorded by
  earlier versions keep their letter and re-read as exact redeliveries, so older
  days can still show one folder as two projects (`project_root.rs`). Tests:
  `a_new_call_is_recorded_with_a_capital_drive_letter`,
  `a_call_recorded_with_a_small_drive_letter_stays_the_same_call`.
- Goose writes one `usage_ledger` row per model request since version 1.45
  (schema version 15), and each row is one event, recorded at the next full tick.
  Rows are read by `id`, 2,000 per drain. A restart continues from the saved
  position only if the row still holds the same request. A row is recorded only when its `id` is higher, or
  its time later, than that of the chat's last recorded request. So nothing is
  delivered twice, and a database that a person deleted, whose ids start at 1
  again, is still read. A row with an unreadable counter is set aside. A chat
  deleted in Goose keeps its recorded events. Tests:
  `a_restart_delivers_nothing_again_even_with_another_provider`,
  `a_replaced_database_with_ids_from_one_is_read`,
  `an_unreadable_request_is_set_aside_and_the_next_one_recorded`.
- What a Goose chat used before the ledger is one event: its `accumulated_*`
  counters minus the sum of its requests. It is recorded with the chat's first
  request, because only the requests grow from then on. A chat without a request,
  and every chat in a database without `usage_ledger`, is recorded once its
  `updated_at` is 24 hours old (`GOOSE_QUIET_WINDOW_MS`). If such a chat grows
  after that without writing requests, it is re-emitted and quarantined as a
  redelivery with a different payload; it is never summed into a second event.
  A chat created after its database got the ledger has no such event: usage that
  its requests don't explain came in with an import, and the exported chat counts
  it. A request that can't be read makes the old part unknown, because its
  counters are in the total. The old part is then left out until the request is
  repaired. Tests: `a_continued_old_chat_counts_its_old_part_once`,
  `a_damaged_request_holds_back_the_old_part_until_it_is_repaired`,
  `an_imported_chat_is_left_out_but_its_new_requests_count`,
  `a_session_is_one_event_once_its_quiet_window_has_passed`,
  `a_session_that_grows_after_being_recorded_is_quarantined_not_re_summed`.
- Earlier versions recorded a Goose chat with its requests as one total. When a
  recorded total differs from the chat's usage without its requests, the requests
  up to the time it was recorded are covered by it and left out. Test:
  `requests_inside_an_earlier_whole_total_are_left_out`.
- Goose chats whose `provider_name` is `claude-code`, `claude-acp`, `codex`,
  `codex-acp`, `gemini-cli` or `pi-acp` are not recorded. Goose runs them through
  those programs, which write their own session files, and their readers count
  them; excluding one of those readers excludes such chats too. `copilot-acp`,
  `amp-acp` and `cursor-agent` are recorded here, because nothing else reads them.
  Goose keeps only a chat's present provider, so requests from before a change of
  provider are judged by the present one if none of the chat's later requests is
  recorded yet: they can then count twice or be left out. Tests:
  `chats_another_reader_counts_are_left_out`,
  `requests_passed_over_before_a_provider_change_stay_out_after_a_restart`.
- Each tick selects Goose sessions at or beyond the last committed update time,
  including ties, and sessions with a newer row number. This finds new chats
  with old times. The reader also rechecks live or unreadable sessions by ID.
  A restart checks the saved session row still holds the same ID; if either
  saved row no longer matches, the reader starts at the beginning. Arbitrary
  later edits to closed old sessions are not checked.
  The reader never adds an index to Goose's database: without a producer-owned
  update-time index SQLite still scans timestamp metadata, but it does not decode
  every historical session's payload and model JSON on each tick.
- Declared OpenCode sessions are read from each folder in thalamus-harness's
  `roots.json`, which astrocyte re-reads on every full tick. A folder's path
  must be absolute and, after symlinks are resolved, either strictly inside
  the canonical `opencode-sessions/` folder that holds the roots file or
  exactly `<H>/launch-head-<name>/data/opencode`, where `<H>` is that folder's
  canonical parent and `<name>` is one non-empty path component. Any other
  entry is logged once and skipped while the other entries still read.
  Roots-file decoding and path resolution use `declared_roots.rs`, but only
  OpenCode sessions accept runner-head paths.
  A missing roots file means no sessions: there is no
  runtime row and no folder cursor. An unknown `version` reads nothing and
  degrades the source. An unreadable or malformed file, including one that
  names a folder twice, keeps the last good entry list and degrades the source.
- Each folder's `opencode.db` is read with the OpenCode 1 and OpenCode 2
  readers described above and under the same event rules, so a call keeps
  producer `opencode` and OpenCode's message id. The folders are read on full
  refresher ticks and, while one holds unread history or an unfinished OpenCode 2
  pass, between them, but never in the fast lane; each reader
  chooses between tail reads and full passes by the same rules as for the
  user's store. While an OpenCode 2 pass repeats known history, each of its pages
  follows a tail read, so new calls don't wait for its end (test:
  `a_declared_store_records_new_calls_while_a_pass_repeats_its_history`). Only
  `work_class` differs: it is the entry's `owner_principal`, verbatim, in
  place of the agent name. Each folder and layout keeps its own durable cursor
  in `declared_store_cursor`, while the whole source shares one
  `source_runtime` row, `opencode-thalamus`. A store without OpenCode 1's
  `message` table is read with the OpenCode 2 reader alone. In an `active`
  folder an OpenCode 2 call with tokens but no completion waits for the quiet
  hour. In a `done` folder no further write can come, so such a call is
  recorded on the next read, and that read is a full pass from each durable
  cursor, which also finds anything the tail reads could not see (a session of a
  shared store is read alone, as described below). OpenCode 1
  rows hold real token counts only once `finish` is written, so their rule is
  the same in both states. Tests:
  `declared_calls_keep_the_user_store_identity_and_carry_the_owner`,
  `an_unfinished_call_is_recorded_at_once_in_a_done_folder_and_waits_in_an_active_one`,
  `a_folder_seen_done_gets_a_full_pass_before_it_releases_the_watermark`.
- A `kind: "shared"` entry declares one of THALAMUS's shared OpenCode 2 stores:
  `<H>/opencode2-server/data/opencode` or `<H>/opencode2-worker-server/data/opencode`.
  These paths must match exactly after symlinks are resolved. Both can appear
  in the same roots file, once each. Each store keeps its own cursor and
  open-row floor. Its `sessions` items supply owner and state only for rows
  read from that store; unlisted sessions still read with no work class and
  the active-session quiet window. A session item may declare
  `imported_through_seq`, the copy's highest `session_message.seq` when it was
  made. Only assistant rows above that boundary are eligible for billing;
  sequence gaps do not change the comparison. Full and tail reads count rows
  at or below it in `skipped_imported`, on the reader page and OpenCode 2 drain
  outcome, before decoding their data or retaining open rows. These skips do
  not hold the cursor, open-row floor or watermark. The field is optional and
  does not affect folder entries or the plain `opencode-v2` source. A wrong
  type makes the roots file unreadable under its existing last-good-list
  rule. Astrocyte must support the field and be live before THALAMUS writes
  it, and THALAMUS must write the item before the copy accepts messages.
  A declaration that arrives late never undoes a call already recorded, nor
  one already held waiting for THALAMUS's payer record (who paid for it).
  See the [shared-session amendment](thalamus-opencode-sessions-contract.md#amendment-copied-history-in-a-shared-session).
  Tests: `shared_copy_cutoff_skips_history_without_holding_progress`,
  `shared_copy_cutoff_rejects_bad_values_as_unreadable_roots`,
  `v2_copied_history_is_counted_without_pinning_full_or_tail_reads`.
- After every complete pass over the declared folders and shared stores, the
  source stores one read watermark (`read_watermark`, see the
  [data model](data-model.md)) in the transaction that records the pass. The
  stored value is the pass's start minus 60 seconds. A watermark whose pass lies
  ahead of the clock, because the clock was set back, isn't served, and the next
  full tick deletes it.
  A pass is complete, and moves the watermark, only when the roots file was
  usable, every `done` folder and session was read to its end after it became
  `done`, and every
  declared store that still has its `opencode.db` was read and committed.
  A shared session that becomes `done` is read alone: all its rows, in the order
  of `seq`, through OpenCode's unique index on `(session_id, seq)`. Nothing in them
  changes any more, so reading them to the end once is enough, however large the
  store is. One page of this follows the ordinary read of each drain. It ends
  after 2,000 rows, 32 MiB of message data or 500 ms, and the next one goes on
  from there between ticks. Sessions that end meanwhile wait their turn, and until
  none is left the watermark stays where it was. These reads record calls by the
  same rules as a full pass. They move neither the cursor, the mark nor the tail,
  and they don't start a pass, hasten one or start a running one over.

  A full pass has to do this instead for a `done` folder, a store with both
  OpenCode layouts and a store without that index. The same goes for the first
  read after a start, since nobody knows what ended before it, for a store that
  was replaced by one at another path, and for sessions that still have to be read
  when the clock is set back. The pass begins at once and can take
  many ticks in a large store. What needs a pass and ends meanwhile doesn't start
  it over but shares the next one. Until that one has ended, the watermark stays at
  the start of the earlier pass, minus 60 seconds, since it covers nothing done later.
  A read with an old list, because the roots file can't be used, covers nothing.
  Of a store with both OpenCode layouts, a part that has reached its high water is
  not read again while the other part goes on. If the clock is set back during a
  pass, the pass starts over. A
  store that cannot be resolved, opened or queried for any other reason, such
  as a corrupt file, holds the watermark back and degrades the source until it
  reads; the other stores are still read. A store whose
  `opencode.db` is gone, including one erased during the pass, is skipped
  without degrading. Its cursor is deleted when the folder itself is erased or
  is no longer declared. When two entries name different paths that resolve to
  one folder, the folder is read once, for the first entry; the second entry is
  skipped, the source is degraded and the watermark is held, because the
  folder's owner is ambiguous. A record that is set aside as
  evidence counts as read. Excluding `opencode-thalamus` in `harness_ingest`
  reads nothing, removes the runtime row and leaves the watermark as it was.
  Tests: `an_ended_session_costs_the_same_in_a_store_of_any_size`,
  `a_session_that_ends_while_another_is_read_waits_and_each_row_is_read_once`,
  `a_session_that_ends_during_a_scheduled_pass_does_not_start_it_over`,
  `an_ended_session_still_takes_a_full_pass_where_reading_it_alone_proves_nothing`,
  `ended_sessions_are_recorded_like_in_a_full_pass`,
  `sessions_that_end_during_a_pass_share_the_next_one`,
  `a_session_that_ends_while_the_roots_file_is_unusable_is_not_released_unread`,
  `a_finished_opencode_1_part_is_not_read_again_for_the_same_pass`,
  `an_unreadable_folder_holds_the_watermark_and_degrades_but_others_read`,
  `erasing_a_folder_between_ticks_neither_blocks_nor_degrades`,
  `two_entries_resolving_to_one_folder_read_it_once_and_hold_the_watermark`,
  `a_set_aside_record_does_not_hold_the_watermark`,
  `excluded_sessions_are_not_read_and_runtime_is_removed`.
- A timestamp that is absent or does not parse leaves the event undated. A
  file's modification time is never used instead.
- Three readers keep a diagnostic field beside the event, in `step_detail`:
  OpenCode's `finish`, Pi's `stopReason` and Codex's
  `info.model_context_window`. Each is decoded so that a value of the wrong
  type is dropped and the record still reads exactly as before, and none is
  part of the event, so reading them changed no stored event. Tests:
  `opencode_finish_is_stored_beside_a_byte_identical_ledger`,
  `pi_stop_reason_is_stored_beside_a_byte_identical_ledger`,
  `codex_context_window_is_stored_beside_a_byte_identical_ledger`.
- BROCA writes spend facts into `export_facts`. A segment with no `kind`
  member is a session fact, recorded with its session, harness, project and
  run. A segment with `"kind": "system_one"` comes from one of BROCA's batch
  decision or extraction models. It has no session, so `session`, `harness`
  and `project_root` stay null. It carries exactly one of `run_id`, stored as
  `run_ref`, or `flow_id`, stored as `flow_ref`. Its `input_tokens` and
  `output_tokens` become `input` and `output` measurements, each only when
  reported, and any other key inside `usage` sets the row aside. Its
  charge-basis provenance (`charge_basis_mapping_version`,
  `charge_basis_overrides`) is stored as on a session fact. Both spend kinds use
  `fact_id` as `producer_ref`, so a re-read is an exact redelivery. Two facts
  captured from BROCA's real producer are pinned in
  `crates/astrocyte-module/tests/vectors/broca-system-one/` (test:
  `broca_captured_system_one_facts_are_recorded_with_their_provenance`).
- A BROCA session fact's `auth_selection` names the credential selection frozen
  at admission, which can be a routing name. Its optional
  `resolved_credential_id` is stored verbatim as `usage_event.resolved_credential`,
  the vault credential that paid. A pool call can therefore retain
  `apikey:anthropic-platform` as its admission route and
  `apikey:anthropic:acct1` as its paying credential, while pricing provider
  `anthropic`. Absence stays null, never copied from `auth_selection`. Existing
  rows are not backfilled: a re-read carrying a value over stored null is a
  no-op, while a stored value contradicted by a different or absent one is
  quarantined. Neither credential member participates in event identity.
  The pinned System One batch facts have no `resolved_credential_id`, so batch
  events leave the column null. The pool sample is pinned under
  `crates/astrocyte-module/tests/vectors/broca-pool-route/` (test:
  `broca_pool_route_records_the_paying_credential`).
- A session fact whose `usage` carries both `cache_write_5m_tokens` and
  `cache_write_1h_tokens`, summing to `cache_write_tokens`, records one
  cache-write measurement per lifetime (units `token_cache_5m` and
  `token_cache_1h`) in place of the total, so each lifetime prices at its own
  rate. Any other split keeps the total with no quantity and a source ending
  `:conflicted`; a total alone is recorded as `token`. Test:
  `a_cache_write_lifetime_split_is_recorded_per_lifetime`.
- A BROCA `model_attempt` fact describes one provider request. Each share in
  `usage_by_model` records its own call at `sent_at_ms`, using its provider,
  model and usage. A missing `sent_at_ms` means the request was never sent; the
  call uses `recorded_at_ms` instead. Even repeated shares of the same model
  stay distinct. If
  `usage_by_model` is absent, the request is recorded without measurements or
  charges. The outcome is kept verbatim and does not affect pricing. Attempt
  shares use the same credential and cache-write mapping as session facts.
  The first of these that is present selects the rate mode: `served_speed`;
  `service_tier_served`, the reply's level in the catalog's words, if the request
  has one share; the share's own `served_service_tier`. An explicit `standard`
  or `default` selects standard rates. If none is reported, pricing and list
  value use the level that was sent: `service_tier_applied`, or
  `requested_service_tier` in facts of Model Runner before 0.4.279. A fact with
  neither was sent at standard; a `service_tier_requested` alone names a level
  that was chosen but not sent. A level that was sent but not reported selects its
  own rates, except that requested-only `flex` and `spot` use standard rates so that
  spending does not assume an unconfirmed discount. Any other non-standard
  pricing mode with no matching rate stays unpriced (`no_rate`).
- A session segment with `usage_in_attempts: true` records only evidence, not a
  call. Unmarked segments, including warm segments, still record calls. BROCA
  does not mark or emit attempts for segments it previously exported unmarked.
  If either kind of call nevertheless arrives after the other has claimed the
  same segment, the later call is set aside as `segment_already_billed`. Other
  shares of that attempt keep their original positions. An unchanged attempt
  replay adds no calls; changes to the recorded calls or their details, or to
  which positions would be recorded, go to `rejected_delivery`. Producer samples are pinned
  in `crates/astrocyte-module/tests/vectors/broca-attempt-facts-1119/`.
- Neither BROCA segments nor attempt calls supply the prior cache reads used
  to judge cache changes, or enter the live step feed. BROCA's live runner
  announcements are separate; an attempt only adds its service levels to the
  announced row with the same attempt id.
- A BROCA row is set aside, with the reason, when its segment has any unknown
  `kind`, including `model_step`, or is a
  `system_one` fact that is missing a required member or
  carries both or neither of `run_id` and `flow_id`. Such a row is never
  decoded as a session fact. A non-text or non-UTF-8 SQLite payload is also set aside. The rows around it are recorded and the cursor
  moves past it. After each start, full reads try the set-aside facts once more,
  1,000 at a time, so a form that an earlier version could not decode is recorded
  as soon as this one can. The set-aside rows stay as evidence. Tests:
  `facts_that_were_set_aside_are_recorded_exactly_once`,
  `session_and_system_one_facts_in_one_store_are_both_recorded`,
  `set_aside_unknown_kind_and_malformed_system_one_rows_keep_good_rows_and_progress`.
- When an older copy of BROCA's store is put back, BROCA numbers its next facts
  below the cursor. A store of the same instance that ends before the cursor, or
  has a lower epoch, is therefore read again from its first fact, with one warning
  in the log. A fact keeps its ID, so facts read before are recorded only once. This works
  only if the reader sees the copy before it has grown past the cursor. The quick
  read every few seconds looks for a replaced file too. A copy that grows past the
  cursor between two reads, for example while Spending Tracker is stopped, isn't
  noticed: the facts it added up to the cursor are never read, and the log doesn't
  say so. A position can name another fact than before. An unreadable fact at a position that is already
  taken in `set_aside_record` gets a row under its position and fact ID. The reason
  always names the fact, so it tells two facts at one position apart. Tests:
  `a_restored_older_copy_of_the_same_store_is_read_from_its_first_fact`,
  `a_quick_read_sees_an_older_copy_before_it_grows_past_the_cursor`,
  `an_unreadable_fact_at_a_position_used_before_is_not_lost`,
  `two_facts_at_one_position_with_one_reason_are_told_apart`,
  `a_position_that_names_another_fact_after_a_restore_records_it_once`.

## 4. Token roles

The ledger stores five disjoint token roles: `input` (uncached input),
`cache_read`, `cache_write`, `output` (visible output) and `reasoning`. A
harness that reports a role gross, with another role inside it, gives the
disjoint part only by subtraction. `DerivedRole` in `sessions/roles.rs` keeps
the outcomes apart:

| Outcome | Stored as |
|---|---|
| `Measured` | A measurement with the quantity. |
| `Absent` | No measurement: the harness did not report the counter. |
| `Underivable` | A measurement with no quantity and `source` ending `:underivable`: a counter needed for the subtraction is missing, or the harness's convention was never measured. |
| `Conflicted` | A measurement with no quantity and `source` ending `:conflicted`: the subtraction would go negative. Never clamped. |

A measurement without a quantity never prices. Each measurement's `source`
names the harness field it came from, and `kind` is `billed`. Test:
`difference_keeps_absent_unknown_and_impossible_apart`.

| Source key | `input` | `cache_read` | `cache_write` | `output` | `reasoning` |
|---|---|---|---|---|---|
| `claude-code` | `input_tokens` | `cache_read_input_tokens` | 5-minute and 1-hour writes as units `token_cache_5m` and `token_cache_1h`; unsplit `cache_creation_input_tokens` as `token`; see below for a response of several turns | `output_tokens` | not reported |
| `codex` | `input_tokens - cached_input_tokens - cache_write_input_tokens`; an absent write takes nothing out | `cached_input_tokens` | `cache_write_input_tokens` | `output_tokens - reasoning_output_tokens` | `reasoning_output_tokens` |
| `opencode` | `input` | `cacheRead` | `cacheWrite` | `output` (excludes reasoning) | `reasoning` |
| `pi` | `input` | `cacheRead` | `cacheWrite`; with a `cacheWrite1h` above zero and at most as large, that part as `token_cache_1h` and the rest as `token_cache_5m` | `output - reasoning`; a record with reasoning above output is set aside | `reasoning` |
| `gemini` | `input - cached`; underivable beside non-zero tool tokens or when the parts do not sum to `total` | `cached` | not reported | `output`; underivable when the parts do not sum | `thoughts` |
| `goose`, a request | `input_tokens - cache_read_tokens - cache_write_tokens`; an absent cache counter takes nothing out | `cache_read_tokens` | `cache_write_tokens` | `output_tokens` | not reported |
| `goose`, a chat's total | `accumulated_input_tokens`; underivable beside a non-zero cache counter | `accumulated_cache_read_tokens` | `accumulated_cache_write_tokens` | `accumulated_output_tokens` | not reported |
| `omp` | `input`; underivable beside a non-zero `cacheWrite` the total does not place | `cacheRead` | `cacheWrite`; divided like Pi's by `cttl.ephemeral1h` | `output - reasoningTokens`, or gross `output` when `reasoningTokens` is absent | `reasoningTokens` |
| `kimi`, Kimi CLI | `input_other`; underivable beside a non-zero `input_cache_creation` | `input_cache_read` | `input_cache_creation` | `output`, including reasoning | not reported |
| `kimi`, Kimi Code | `inputOther`, which its source says excludes both cache counts | `inputCacheRead` | `inputCacheCreation` | `output`, including reasoning | not reported |

If the model asks for advice and then goes on, a Claude Code response has several
`message` entries in `usage.iterations`. Its total of cache writes adds them up,
but its split by lifetime is the first one's. The reader then adds up the splits
of the entries, provided that they give exactly the total, and the two
measurements name `usage.iterations` in their source. Otherwise the response's own
split counts, as for every other response. Version 0.1.0 always stored that split,
or the total without a lifetime. Reading such a call again is an exact
redelivery, and its row stays as it is. Tests:
`cache_writes_of_every_turn_keep_their_lifetime`,
`a_response_recorded_before_only_gains_the_calls_inside_it`,
`a_total_recorded_before_without_a_lifetime_is_the_same_call`,
`only_a_grown_split_from_the_parts_restates_the_first_turns_split`.

Tests: `disjoint_roles_subtract_cached_input_and_reasoning_output`,
`cached_and_written_tokens_are_both_subtracted_from_the_input`,
`five_minute_and_one_hour_cache_writes_are_separate_measurements`,
`reasoning_measurement_is_stored_as_given_not_subtracted`,
`cached_input_is_subtracted_and_thoughts_kept_apart`,
`reasoning_is_subtracted_from_output_and_cache_read_kept_apart`,
`a_status_update_is_one_call_in_disjoint_roles`,
`a_usage_record_is_one_call_with_what_the_line_says`.

A start reads every file again, so a reader that learns to read another count meets
calls that an earlier version recorded without it. Such a call is still the same
call. Its rows stay as they are, and nothing is rejected.
`astrocyte-core/src/ingest/earlier_forms.rs` lists the older forms:

- Codex calls beside a cache write, whose `input` had no quantity and a source
  ending `:underivable`. Test:
  `codex_calls_recorded_without_their_input_stay_the_same_calls`.
- Pi and Oh My Pi calls whose cache write is one plain total, although a part of
  it lives for an hour. The two parts must add up to that total. A copy in a
  forked session is recognised across the two forms as well. Tests:
  `pi_calls_recorded_with_an_undivided_cache_write_stay_the_same_calls`,
  `omp_calls_recorded_with_an_undivided_cache_write_stay_the_same_calls`,
  `an_omp_copy_of_a_call_with_an_undivided_cache_write_is_skipped`.

A cache write that lives for an hour costs more than one of five minutes, and a
part of one lifetime is never priced at another's rate. Tests:
`pi_cache_writes_are_divided_by_how_long_they_live`,
`omp_cache_writes_are_divided_by_how_long_they_live`.

## 5. Provider, model and charge basis

Harness transcripts alone record charge basis `unknown`: they do not say whether
the call was paid per token or covered by a subscription. THALAMUS payer facts
provide the exception described below. Other such
events stay unpriced with reason `charge_basis_unknown` until an operator
corrects the basis (see [operations](operations.md)). broca states a basis on
each fact. Test: `pi_event_is_unpriced_because_charge_basis_is_unknown`.

`model` is the harness's model name verbatim. `provider` is the harness's own
field where it has one (Codex `model_provider`, OpenCode `providerID`, Goose
`provider_name`, Oh My Pi and Pi `provider`). Claude Code and Gemini CLI
record none, so it is inferred from the model name by
`inferred_provider_from_model`; Pi assistant messages do the same when the record
has no provider. This includes Codestral and Devstral in the Mistral family.
Pi operations and Kimi CLI keep missing model and provider fields absent.
Kimi Code names the model by the alias in the user's configuration. In
`kimi-code/<model>` the first part stands for Kimi Code's own login, so the model is
the rest and the provider `kimi-code-plan-global`, which is the Model Catalog's name
for that plan. Any other alias is the model as it stands, with a provider inferred
from it or none. The configuration isn't read: it can change, and then an old call
would contradict its record. Test:
`an_alias_of_another_login_is_the_model_as_it_stands`.

When a subscription of a vendor is configured beside a paid key of the same vendor,
OpenCode and Pi send the paid key's calls as `anthropic-platform`, `google-platform`
or `openai-platform`. Their chats hold that name, and so do Thalamus's payer records
of such calls. The Model Catalog knows only the vendor's name, so the OpenCode and
Pi readers and the payer reader record `anthropic`, `google` or `openai` for exactly
these three. Otherwise the calls would have no price and would not count toward a
spending limit. The mirrored payer record keeps the name as it was written. Calls
recorded before the readers did so keep the other name. Reading such a call again
is an exact redelivery, not a contradiction, and a copy of it in a forked session is
still recognised. Tests:
`an_opencode_call_of_a_paid_account_is_recorded_under_the_vendor`,
`an_opencode_2_call_of_a_paid_account_is_recorded_under_the_vendor`,
`a_call_with_a_paid_key_is_recorded_under_the_vendors_name`,
`a_rowless_call_with_a_paid_key_is_recorded_under_the_vendors_name`,
`an_opencode_call_stored_under_a_paid_account_name_is_read_again_and_forked`,
`an_opencode_2_call_stored_under_a_paid_account_name_is_read_again_and_forked`,
`only_a_call_stored_under_a_paid_account_name_accepts_the_vendor`.

A subscription's sign-in can have a provider name of its own, too: Pi and Oh My Pi
call ChatGPT `openai-codex`, Goose calls it `chatgpt_codex`, and Kimi, Grok and
Antigravity have such names as well. The recorded name stays, because it says how
the app was signed in. Only list prices and quota pools look the call up under the
vendor's name, from the table in `astrocyte-core/src/sign_in_names.rs`. For
Antigravity they use only the models that the catalog marks with `antigravity-`,
because Google's API can have another price for the same model. Tests:
`a_call_under_a_sign_in_name_gets_the_vendors_price`,
`a_call_under_a_sign_in_name_is_in_the_vendors_pool`.

### The speed of Codex and Claude Code calls

A person can run Codex and Claude Code in Fast mode, which costs more. Both apps
write the speed into their session files, and the call is recorded with it. A
fast call is priced at the model's fast rates. If the model has none, the call
stays without a price (`no_rate`); it never gets the standard price instead.

- **Codex** says what was asked for. A `thread_settings_applied` record holds
  the thread's settings, among them `service_tier`. `priority` and the older name
  `fast` are the catalog's mode `fast`, and `flex` is `flex`. `default` and a
  record without the member both mean standard. Any other name is kept as it is.
  Codex writes the record near the start of a file and again when the person
  changes a setting. It holds for every following turn until the next such
  record; a `turn_context` doesn't end it. A turn that already has a response
  keeps the speed it started with, as Codex itself does. Codex never records
  which speed it got. So a Flex call is priced at standard rates, like every
  discount that was only asked for. A settings record that can't be read is set
  aside, and the earlier setting stays.
- **Claude Code** says what was served: `usage.speed` of the reply, `standard`
  or `fast`. Null or no member means that no speed was stated. The records of one
  call can differ in it. If one of them states `fast`, the call is fast. A
  `standard` call is recorded like a call that states no speed.
- A Codex fork or sub-agent starts its file with a copy of its parent's history,
  settings included. The copied settings belong to the copied calls. The fork's
  own calls use only its own settings record, and count as standard without one.
- The thread's setting is part of the state a reader resumes from. A file read
  in parts, read again from the start or read from an archive gives every call
  the same speed.
- The speed is stored only together with a new call. Calls that were recorded
  before the readers knew it keep their price: reading them again is an exact
  redelivery and writes nothing.
- In a Claude Code session that thalamus-harness hosts, the payer record and the
  transcript describe one call. The speed the transcript states decides, also when
  it is `standard`. If it states none, a speed in the payer record counts.

Tests: `a_threads_tier_holds_for_its_turns_until_the_next_setting`,
`an_archive_gives_the_same_modes_as_the_plain_file`,
`a_fork_takes_neither_its_parents_mode_nor_changes_it`,
`a_speed_stated_by_any_record_of_a_call_is_the_calls_speed`,
`codex_calls_are_charged_at_the_speed_their_thread_was_set_to`,
`codex_calls_recorded_without_a_mode_keep_their_price`,
`claude_code_calls_are_charged_at_the_speed_they_were_served`,
`claude_code_calls_recorded_without_a_mode_keep_their_price`,
`a_hosted_calls_served_speed_decides_over_its_payers_tier`.

## Colliculus media usage

The `colliculus` source is enabled by default and can be excluded through
`harness_ingest.exclude`. A bus wake or scheduled backstop opens a management route
and pages `usage.read` with a limit of 1,000. Each page commits events, evidence
set aside because it could not be accepted as valid usage, and the durable cursor
and last seen feed id in one ingest transaction before `usage.ack` is called.
For an identified feed, the same commit records an acknowledgment due. If the
acknowledgment fails or Astrocyte restarts before clearing it, the reader retries
only after `usage.read` confirms the same feed ID and a head at or beyond the
committed sequence. An untagged legacy reply can leave only a process-local
pending acknowledgment.
The media feed and event-bus readers share a staged launch identity released only after
the daemon accepts HELLO. The media route uses the SDK's separate consumer
connection and implicit identity from the process's cached launch nonce, so the
daemon attests the caller as astrocyte. The reader never falls back to a client
authenticated by the connection file alone, which would arrive as a plain local
caller that colliculus refuses: before connecting it checks that the staged module
id and launch nonce are the ones the SDK will present. The SDK retries route admission for at most ten seconds
inside a tick and preserves typed refusals when that budget ends. Refusal messages
and details are not logged because they could echo the launch credential.
The reader never waits for colliculus during boot. An uninstalled or unregistered
module has no runtime row and does not degrade health. After that answer the
reader waits one minute before asking again, doubling the wait up to ten minutes
while colliculus stays absent; colliculus keeps records until they are
acknowledged, so a late first read loses nothing. Daemon warming, reloading
and stale-route refusals defer the drain without changing health and log once per
episode. Other failures keep progress and mark the source failed for retry;
`feed_not_admitted` degrades immediately with that reason.

The `m_astrocyte_media_usage` durable wakes this drain between full ticks. While
attached and pulling, full ticks only run its ten-minute backstop; without that
durable, full-tick polling and absence backoff remain unchanged. A wake bypasses
absence backoff. The backstop also finds records too large for Colliculus's bus
publication limit. If a drain reaches its page or time limit before the feed is
empty, it schedules another drain without waiting for a fresh notice or backstop.
Bus bodies are ignored: only `usage.read` supplies evidence.

The reader decodes the published `cortexkit-role-media` 0.1.13 types. The first
`usage.read` reply carrying `feed` adopts its `id` without resetting progress from
the older protocol. After that, a different `id` or a `head_seq` below the saved
cursor means the sequence numbers have reset, even if the reply is empty. The
reader discards that page, saves the id with cursor zero, and reads again from
zero. It does not acknowledge a sequence observed only under another id or in an
untagged reply. A reply without `feed` uses the legacy sequence rules and leaves
the last seen id intact.

Each vendor record uses its `record_id` as the colliculus producer reference, without an instance
or epoch qualifier. Its one job, stream or call id is the run reference and its
principal is the work class. API-key vendor work is metered, OAuth vendor work is subscription-included,
and an absent authentication method leaves the charge basis unknown. Local work
is counted as skipped coverage and acknowledged without an event.

Billed quantities are parsed exactly into an integer coefficient and an exponent
between -9 and 0. A billed quantity prices against the same rate whatever its
source: the vendor's reply, the provider's measurement, or `request_derived`, a
count the provider computed from the request as sent, under the vendor's documented
billing rule. Observed measurements are retained but never priced. Entries
that fail the media contract's (`cortexkit-role-media`) checks on an entry or a
usage record, records whose quantities cannot
fit the store, and raw undecodable or oversize entries are set aside with a
locator and reason. On identified feeds the locator uses a digest of the
`record_id`, or of the entry payload without its sequence if no id can be read.
Re-reading a renumbered record then does not add a second evidence row. Legacy
pages still use sequence locators, which cannot be matched reliably to
renumbered records. Valid records on the same page are still recorded; the
evidence and cursor commit together before the page is acknowledged.
Invalid page structure instead fails the page without advancing or acknowledging it.

Voice and Media serves a read from the later of the requested position and the
acknowledged one, so an acknowledged entry never comes again. It never deletes an
unacknowledged entry while a Spending Tracker is installed. The reader therefore
goes on past an entry of an identified feed that it can't read, but acknowledges
only up to just before the oldest such entry (`media_entry_held`). Each start reads
the held entries once more, from the oldest one to the committed position, and
moves neither position. An entry that can be read now is recorded and released. When
none is held any more, or after 30 days, the acknowledgement catches up in one step.
A feed that starts again clears what is held. An entry that Voice and Media calls
`oversize` has no content and is never held. The set-aside rows stay as evidence.
Entries that a version before 0.1.1 set aside were acknowledged and can't be read
again. Tests: `an_unreadable_media_entry_is_read_again_by_the_next_start`,
`a_media_entry_that_stays_unreadable_holds_the_acknowledgement_for_thirty_days`,
`media_feed_identity_retains_one_evidence_row_per_redelivered_record`.

The contract admits a quantity only when it has at most nine fractional digits and
its coefficient (the digits without the point) fits a signed 64-bit integer, which
is exactly what the store can hold. So every published refused vector, including
`r-whole-fraction-edge`, is set aside as an invalid record, and the valid edges
(`r-fraction-edge`, `r-whole-edge`, `r-coefficient-edge`) are recorded exactly.
The ledger keeps its own representability guard for producers on older contract
versions, which admitted quantities the store cannot hold. No rounding or replacement zero is used.
Selectors are immutable event facts. A `speed_mode` of `fast` selects a `mode.fast`
rate suffix, while `standard` and `default` use the base mode. If a record also
states `mode`, equal values describe one condition. Different values leave every
billable measurement unpriced with `no_rate`, and its catalog evidence preserves
both conflicting values rather than silently choosing either rate. Other selectors
select exact unit-rate keys. A missing matching rate leaves the
measurement unpriced, including failed or cancelled attempts with billed work.

## THALAMUS payer facts

The binding [payer contract](thalamus-payer-records-contract.md) defines the
read-only `thalamus-payer` source. It is enabled by default and may be excluded
with `harness_ingest.exclude`. The source resolves the same absolute data home
as the declared-session readers. An absent store creates no runtime row and
changes no health. If it was read before, the log line about it is a warning, as
for Model Runner's store when the ledger has its calls. Test:
`a_store_of_cortexkit_that_disappeared_is_a_warning_once`. The reader accepts schemas 1 and 2. An unknown schema
version reads nothing and degrades the source. Every external read closes its
SQLite connection before recording any ledger rows, on every operating system.

Both refresher lanes drain payer facts before transcript readers. Full ticks
always read the store; incremental cycles first compare the size and modification
time of `payer.db` and `payer.db-wal`, opening neither when those hints are
unchanged. Reads use bounded sequence pages. The first page reads and mirrors
all session declarations, including sessions with no attempts yet; later pages
in that drain reuse the committed session snapshot instead of scanning and
mirroring it again. A changed incarnation reloads the declarations. Each page
commits its insert-once attempt mirrors with its incarnation and sequence cursor.
The incarnation identifies one database history and changes when the store is
created or restored. A change restarts at the lowest sequence, skipping attempt
identities already mirrored. THALAMUS may delete its original rows only after the committed
watermark permits it; the ledger's mirror remains available for later joins.

Antigravity has no transcript, so each payer row, including a `main` planner
step, is the record of the call. These calls use the same path as other row-less
calls: producer `thalamus-harness`, session lineage, the attempt reference, the
row's payer facts and the session owner's work class. The payer row also links
the call to its Thalamus turn in Runs. The `main` calls are also the chat's steps in
[cache diagnostics](module-surface.md#41-cache-diagnostics) and the live step feed;
the mirrored `request_kind` tells them from titles and compactions. `astrocyte-core::attempt_usage` decodes the
shared attempt envelope: absent counts stay absent, stopped-step estimates keep
their marks, lifetime cache writes retain their units, and reasoning included
in output is subtracted to keep disjoint measurements. A cut attempt keeps its
reported counts. A failed attempt with no counts records no measurements, not
zero usage. A fallback array becomes one call per model entry, in stored order,
with references `<attempt_id>#1`, `<attempt_id>#2` and so on. Each is priced using
its own model. An unreadable row is mirrored where its columns decode and set
aside with its location and reason; the next row still reads.

After each start, full reads try the set-aside rows of the mirror once more, 1,000 at
a time, so a row in a form that an earlier version didn't know becomes a call as
soon as this one can read it, also if THALAMUS has deleted it since. A row whose
columns didn't decode isn't in the mirror and stays lost. The set-aside rows stay as
evidence, and calls that were recorded meanwhile are not changed. Test:
`a_payer_row_that_was_set_aside_is_recorded_once_after_an_update`.

A completed transcript call in a mirrored payer session joins by harness and
its existing producer reference: Claude Code's `requestId` (or its message id
when the entry has no `requestId`, which THALAMUS then stores as `step_ref`),
OpenCode's message id or Pi's shared `pi_step_ref`. Only `subscription_included` and `metered_api`
are known bases; other values and NULL stay unknown. A matching row supplies
`auth_selection` and `account_ref` without guessing from the login's type.
On first recording, an exact two-part `main` cache-write split replaces the transcript's total with 5-minute and 1-hour measurements only when their sum matches that total; otherwise the original measurements remain, with mismatches counted in payer coverage (see the [contract amendment](thalamus-payer-records-contract.md#amendment-2026-11-15-cache-write-lifetimes-on-main-rows)).

A call inside a Claude Code response has no payer record of its own. It is paid by
whoever paid for the response, so it waits for the response's row and takes
`auth_selection`, `account_ref` and the charge basis from it. The row's counts,
cache split, model, speed and hold describe the response alone. If the row never
comes, both calls are recorded without a payer. Runs shows the call in the
response's run, whether the payer row or the transcript is read first. Tests:
`a_call_inside_a_hosted_response_is_paid_by_whoever_paid_for_the_response`,
`a_call_inside_a_hosted_response_without_a_payer_is_recorded_with_the_response`,
`a_call_inside_a_hosted_response_is_in_the_responses_run`.

Schema 2 adds nullable `payer_record.admission_id`, the `request_id` of the
routing `budget.verdict` that placed the hold. For both row-less calls and
joined transcript calls, the reader records that ID and links it to a matching
hold in the same transaction as the call. Once priced, the linked spend reduces
the reservation. Schema 1 has no match key; a null or unmatched ID also leaves
the call unlinked. When otherwise compatible payer rows join the same call,
their non-null IDs must agree to name a hold. Disagreeing IDs leave the call
unlinked without changing its other payer facts.

Without a matching row, the parsed call waits in the reader's bounded queue until
a payer read succeeds that began at least ten minutes after the call completed.
While the payer store can't be read, it goes on waiting, because nobody could
look. After a restart nobody has looked yet either. A store that was never there
counts as read. One that was read before and is gone doesn't: its calls wait until
it is back. If the payer source is excluded, the ten minutes alone decide. If
completion is undated or in the future,
the reader uses the persisted first observed time; a later usable completion
time does not extend the wait. Queues are checked before
new candidates on full and incremental drains, including when no file changed.
They hold at most 10,000 calls per reader. Beyond the bound, new calls record
unknown immediately, and a warning says how many. Tests:
`a_call_waits_for_its_payer_as_long_as_nobody_could_look`,
`only_a_payer_store_that_was_never_there_counts_as_read_when_it_is_missing`,
`payer_wait_queue_bound_records_overflow_unknown_and_says_how_many`.

While a call waits, the reader's durable position, its deletion acknowledgements
and the session source's watermark don't move past it, and the source counts as
having something left to read. So the multiplier's day waits too.

Only committed records remove waits. Pi keeps its parsed waits beside its
process-local resume state; restarting re-reads the files and stable event
identity prevents duplicates. The OpenCode 2 source keeps queued calls when
it reopens a database that was replaced. Declared-session readers hold deletion
acknowledgements and durable cursor progress past waiting calls. Successful
full drains still refresh source health while calls wait. Timeout and overflow
calls record unknown without a payer and count in coverage; waits do not degrade
health. A call with a session ID absent from the mirror can also wait,
subject to the reader's 10,000-call queue limit. If snapshot
waiting is enabled, the call waits while no completed payer pass started after
the call began. This wait is for a payer snapshot, not for ownership.

Conflicting payer facts for one step set both rows aside and record the call
unknown. A `payer_record` with `request_kind='main'` and no `step_ref` records
no call and increments coverage's `unmatched_main_rows`.
A payer row arriving after its call was recorded is counted and never rewrites
that event. Coverage exposes those exceptions and current per-reader wait counts.
The served THALAMUS watermark is the lower of the session source's and payer
source's committed pass watermarks, and is null until both have a complete pass,
also after the computer's clock was set back.
An absent payer store counts as an empty full pass: its watermark advances
without a runtime row or health change. Excluding `thalamus-payer` instead serves
the session watermark alone.
The payer pass advances only after every page commits, using pass start minus
60 seconds, without consulting health timestamps or waiting queues.

Tests include `thalamus_payer_rowless_records_and_mirrors_once_with_exact_payer_and_usage`,
`thalamus_payer_fallback_records_and_prices_each_model_once`,
`thalamus_payer_incarnation_reset_replays_low_sequences_without_duplicates`,
`thalamus_payer_watermark_never_passes_an_uncommitted_mirror`,
`pi_payer_wait_at_restart_replays_once_with_the_payer`, and
`payer_wait_queue_later_pass_records_once_and_timeout_uses_completion`.

## Shared bus wake scheduling

The quota reader owns the module's one credential and NATS connection. Three
independently retried durable consumers share it with quota events, runner steps
and the publishers. `m_astrocyte_media_usage` wakes the Colliculus reader;
`m_astrocyte_catalog` wakes pending Fusiform discovery and rate-era catalog
refresh, and a `catalog_trust` event on it wakes a read of the catalog's trust
file, which every full tick reads anyway; `m_astrocyte_attribution` wakes only the publisher named in the subject
(prefrontal, magic-context, basal, or entorhinal). The payer durable is not
used: the payer store remains the only payer source.

While each durable is attached and pulling, full ticks backstop media and catalog
reads every ten minutes and attribution reads every hour. Without a usable durable,
that reader retains full-tick polling. Refusing one durable neither detaches the
others nor interrupts runner steps, quota events or publication. Pricing's
per-measurement catalog reads are unaffected.
Local rate-era model discovery and timeline filling still run each full tick
against the last authoritative catalog version, so a newly ingested model does
not wait for the next status backstop. One pass looks at 2,000 recorded calls.
While its page was full, as during a first import, discovery continues between
full ticks alongside the timeline reads, without another status read.

A batch of messages schedules one coalesced read cycle. It supplies no billing or
fact evidence and proves no source complete. The attribution subject only selects
which existing `attribution.read` or `placement.read` route to open. A batch is
acknowledged only after its authoritative read, begun after that batch arrived,
commits or finds nothing new. A failed read leaves the batch unacknowledged for
redelivery. Messages arriving during a read wait for another cycle. Cursors,
source acknowledgements, commits and health decisions remain owned by the
existing readers.
