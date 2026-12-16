# Thalamus speed payer sample v1

These are synthetic requests served by a loopback model, not calls to OpenAI.
Pinned OpenCode **2.5.1** and Pi **1.10.0** ran as real Thalamus-hosted sessions on
Linux. A stand-in sign-in plugin obtained a synthetic ChatGPT account from a
stand-in router, then reported `billing` through the host's routing accessor.
Thalamus matched each report to a native reply and its real payer recorder wrote
the SQLite rows. No payer row was inserted or edited by hand. No real login, live
store, conversation, or provider traffic was used.

| Host | `payer_record.harness` | Requested | Upstream request | `usage_json` | Native reply |
| --- | --- | --- | --- | --- | --- |
| OpenCode 2 | `opencode` | `fast` | `service_tier: "priority"` | `{"service_tier_applied":"fast"}` | `opencode2-fast.json` |
| Pi | `pi` | `ultrafast` | `service_tier: "ultrafast"` | `{"service_tier_applied":"ultrafast"}` | `pi-ultrafast.json` |
| OpenCode 2 | `opencode` | `standard` | no `service_tier` | SQL NULL | `opencode2-standard.json` |

`opencode` is the payer recorder's label for OpenCode 2. All rows are completed
`main` attempts. They use provider/model `openai/gpt-6.2-sol`, `auth_selection`
`chatgpt:openai:speed-sample`, account `speed-sample-account`, and charge basis
`subscription_included`. The account and credential identifiers are fixtures.
The model was selected for the Model Catalog's `fast` and `ultrafast` entries;
Thalamus did not check pricing. Use the payer row's `openai` provider for the
catalog lookup, not `kit-codex` (the Pi stand-in's local provider name) or either
host's transcript cost estimate. The applied tier describes the request wire,
not the tier the provider served. The two OpenCode 2 runs use the same model,
auth, prompt, response text and usage, in separate native sessions.

## Replay and join

- `payer.db` is a SQLite online backup of the recorder's private store, copied
  using SQLite's backup API. It is self-contained, in rollback-journal mode, with
  no WAL/SHM sidecars. `PRAGMA integrity_check` returned `ok`.
- `rows.json` exports `payer_meta`, `payer_session`, and the three `payer_record`
  rows, in column form. `payer_record` is sorted by `seq`. `usage_json` is the
  exact SQL TEXT value (or JSON `null` for SQL NULL), not a nested object.
- **Completed `main` payer rows do not carry the full token counters by design.**
  The native host transcript is the source. The upstream sent 2,048 input tokens
  including 512 cached, and 96 output tokens. The native replies contain 1,536
  uncached input tokens, 512 cache-read tokens, zero cache-write tokens, and 96
  output tokens. Each pair can be replayed without consulting a live store.
- OpenCode 2: the transcript files export a `session_message` assistant row
  with `session_id`, `id`, `type`, `seq` and parsed `data` (omitting the scratch
  project `path`). Match `payer_record.session` to `session_id` and `step_ref`
  to `id`. Read counts from `data.tokens`, including `tokens.cache`.
- Pi: `pi-ultrafast.json` contains the journal header's `session` ID and its
  native assistant `entry`. Match `session` to `payer_record.session`. Use the
  Pi usage recorder's `pi_step_ref` derivation on the original journal entry
  (not its local `id` alone); it matches `payer_record.step_ref`. The journal
  entry's `message.responseId` also agrees with `provider_response_id`.
  Counters are in `entry.message.usage`.

## Recapture

Use the test helper `record_speed_payer_sample_` on the recording branch based
on `43164f178a9f18c2bb40ada414916c8ff716f22d`. Both tests use a fresh capture
folder for one shared payer store. Run them serially. The auth and loopback
fixtures are under `crates/thalamus-harness-module/tests/fixtures/speed-payer`.
The test-only service-tier switch is on; the production declaration is unchanged.

```sh
bash probes/opencode-linux/fetch.sh /tmp/oc2
npm ci --prefix pi-extension/thalamus
cargo build --locked -p thalamus-harness-module --features test-support --bin ck-thalamus-harness
export THALAMUS_OPENCODE2_BIN=/tmp/oc2/opencode
export PI_BIN="$PWD/pi-extension/thalamus/node_modules/.bin/pi"
export THALAMUS_TEST_HOLDER_IMAGE="$PWD/target/debug/ck-thalamus-harness"
export THALAMUS_TEST_SERVICE_TIER=1
export THALAMUS_SPEED_PAYER_SAMPLE="$(mktemp -d)"
cargo nextest run --locked -p thalamus-harness-module --features test-support \
  --lib --run-ignored only --test-threads 1 -E 'test(record_speed_payer_sample_)'
```

Open `payer/payer.db` under the capture folder read-only and use SQLite
`Connection.backup()` into a separate `payer.db`. Use `PRAGMA journal_mode=DELETE`
on the backup, and export the three tables above with `SELECT *`. Keep only
the three native reply exports, not the host scratch stores or logs. Before
sharing, verify both database integrity and the joins, and scan the backup and
transcript exports for personal data and secrets.

Verify the published bytes with `sha256sum -c SHA256SUMS` from this folder.
