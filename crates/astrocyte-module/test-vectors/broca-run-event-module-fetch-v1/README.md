# `run.event.get` module fetch samples

These are the exact JSON response-frame bodies from Model Runner's `run.event.get`,
including the `result` envelope. The test drives the real serve connection with
synthetic runs in a scratch SQLite outbox and sends the `route.bind` frames that
the daemon would stamp. It does not use a production daemon, bus, or session.

| File | Stamped caller | Stored subject (account-relative) |
| --- | --- | --- |
| `astrocyte-run-started.json` | `reserved:astrocyte` | `event.broca.run.started.v1` |
| `astrocyte-run-ended.json` | `reserved:astrocyte` | `event.broca.run.ended.v1` |
| `astrocyte-unlisted-kind.json` | `reserved:astrocyte` | `event.broca.run.paused.v1` |
| `unknown-module.json` | `reserved:not-a-reader` | `event.broca.run.started.v1` |

All four calls bind `synthetic-unrelated`, not the event owner. Both refusals
return `{"result":{"state":"absent"}}`, exactly like an unknown key. Verify
the captured files with `shasum -a 256 -c SHA256SUMS` from this directory.

Regenerate from the repository root with:

```sh
BROCA_RUN_EVENT_MODULE_SAMPLE_DIR="$PWD/.cortexkit/internal-docs/samples/run-event-module-fetch-v1" \
  nice -n 10 env CARGO_INCREMENTAL=0 cargo nextest run --locked -p broca-module-serve \
  --test run_events_bus -E 'test(run_event_get_uses_stamped_module_and_stored_subject_after_session_check)'
```

The synthetic event timestamps (and therefore the sample checksums) vary per run.
