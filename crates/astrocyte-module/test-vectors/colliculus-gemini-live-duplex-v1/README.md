# Gemini Live Duplex call usage page for Astrocyte

`call_with_camera.json` is the exact `usage.read` reply body bytes from the
production request handler, without rewriting ids, timestamps or the reply
envelope, for the request

```json
{"method":"usage.read","params":{"after_seq":0,"limit":10}}
```

from the usage-reader principal `reserved:astrocyte`. It holds the one record of
one ended call on `google/gemini-live-duplex-1`. The fixture sets the known feed
ID `fixture-gemini-live-duplex-call` in its test store so the handler serves
reproducible bytes; live stores mint their own IDs.

The call is made the way the phone makes it through Callosum: principal
`reserved:callosum`, an invented paired phone, agent `example-agent`, on the
`gemini_live` protocol. The phone's final report carries Google's end-of-call
total with the seconds of a recorded test call, 19 without and 69 with the
camera on. The token counts are invented in the recorded shape. All account and
credential identifiers are invented; no network or real credential is used.

Every measurement is `billed` with source `vendor_reply`:

| Role | Unit | Quantity | From Google's total |
| --- | --- | --- | --- |
| `input_audio` | second | 88 | `total_audio_seconds` 19 + `total_audio_video_seconds` 69 |
| `input_video` | second | 69 | `total_audio_video_seconds` |
| `input` | token | 700 | 1,200 text input tokens less the 500 cached ones |
| `cache_read` | token | 500 | cached text tokens |
| `output` | token | 8 | text output tokens |
| `reasoning` | token | 118 | `total_thought_tokens` |

`input_video` prices as an addition to `input_audio`, so a second with the camera
on counts in both. Google's sound and picture tokens are left out: the seconds
already pay for them. Seconds can be fractions. When Google's end total never
arrives, the record has the newest running totals and `incomplete: true`, like a
Live 1 record.

Regenerate after an intentional handler change:

```sh
COLLICULUS_REGENERATE_GEMINI_LIVE_SAMPLES=1 cargo test --locked -p colliculus-module --all-features --test samples gemini_live
```

This also regenerates `samples/phone-gemini-live-v1/`. Without the environment
variable, the same tests check the exact bytes, the complete file inventory and
every SHA256SUMS entry.
