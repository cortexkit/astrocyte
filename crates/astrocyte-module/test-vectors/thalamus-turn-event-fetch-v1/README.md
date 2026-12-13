# Thalamus turn event fetch replies (v1)

Each JSON file is the body of an actual SubC reply frame from Thalamus's control loop,
with a newline added for the sample file. The tests use a private SQLite store and a
stand-in Pi runner. They store notices encoded by the session-event publisher for a
synthetic session (`turn-event-demo`), one completed turn (`demo-turn`), and a synthetic
scope and agent (`demo-scope`, `demo-agent`). No daemon, NATS server, model, or live
session is needed. The notices have not been acknowledged by NATS, so `published_at`
is `null` in the successful replies.

The test rig sends a daemon-side `route.bind` on the control channel, then sends
`{"method":"events_get","params":{"event_key":"<key>","event_name":"<name>","version":1}}`
on the bound management route. None of the captured calls carries a scope stamp.
The module-level routes use the placeholder bind identity `{"harness":"ck","session":""}`.

| File | Route principal and bind identity | Request and reply |
|---|---|---|
| `turn-started.json` | `reserved:astrocyte`, module level | The key for `turn_started` at sequence 1. Response with the exact retained start body. |
| `turn-ended.json` | `reserved:astrocyte`, unrelated Pi identity `other-session` | The key for `turn_ended` at sequence 2. Response with the exact retained end body. |
| `unlisted-module.json` | `reserved:unlisted-test-module`, module level | The same `turn_started` key. Error identical to an unknown key. |
| `unlisted-kind.json` | `reserved:astrocyte`, module level | The same session's `idle` key (`<session_ref>:idle:3`). Error identical to an unknown key. `idle` is a v1 kind not listed for Astrocyte and is stored only to exercise the refusal. |

The response `body` member is a string containing the exact compact event JSON. Check
`digest` against the string's UTF-8 bytes, not a re-encoding of the parsed event. The
digest also matches the notice's `Ck-Content-Digest` header. The reply does not carry
the NATS notice headers as a separate map.

`SHA256SUMS` pins the four reply files, including their final newline. The tests compare
the files to freshly captured wire replies. To print those replies for review, run
from the repository root:

```sh
THALAMUS_RECORD_TURN_EVENT_FETCH=1 cargo test --locked -p thalamus-harness-module --features test-support --lib turn_event_fetch_tests -- --nocapture
```
