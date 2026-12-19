# GPT-Live call usage pages for Astrocyte

Each file is the exact `usage.read` reply body bytes from the production
request handler, without rewriting ids, timestamps or the reply envelope, for
the request

```json
{"method":"usage.read","params":{"after_seq":0,"limit":10}}
```

from the usage-reader principal `reserved:astrocyte`. Each page comes from its
own fresh store and holds the one record of one ended GPT-Live call. The
fixture sets the known feed ID `fixture-gpt-live-call` in its test store so the
handler serves reproducible bytes; live stores mint their own IDs.

The calls are made the way the phone makes them through Callosum: principal
`reserved:callosum`, an invented paired phone, agent `example-agent`, model
`gpt-live-1.2` on the `openai_live` protocol, served by the fake routing peer
under the provider `fixture`. The fake vendor's `session.closed` reports the
seconds each session ran. All account and credential identifiers are invented;
no network or real credential is used.

- `call_with_camera.json`: a 2 s call ended with `video_ms: 1250`. It has
  billed `input_audio` seconds from the vendor (`vendor_reply`, its
  `active_seconds`) and billed `input_video` seconds from the phone
  (`caller_reported`), and it is complete.
- `call_without_camera.json`: a 1 s call ended without `video_ms`. It has no
  `input_video`, and `incomplete: true`, since the camera may have been on.
- `call_with_standby.json`: a 3 s call whose `session.closed` reports 1.25 s
  of `paused_seconds`. This version never asks the vendor for standby, so the
  fake vendor's close is set to report it. The record carries billed
  `standby` seconds beside the 1.75 active seconds, and the call ended with
  `video_ms: 1500`.

Regenerate after an intentional handler change:

```sh
COLLICULUS_REGENERATE_GPT_LIVE_SAMPLES=1 cargo test --locked -p colliculus-module --all-features --test samples gpt_live
```

This also regenerates `samples/phone-gpt-live-v1/`. Without the environment
variable, `astrocyte_gpt_live_samples_replay_served_usage_pages` checks the
exact bytes, the complete file inventory and every SHA256SUMS entry.
