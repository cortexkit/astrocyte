# Spending Tracker media approval cards

These are complete `consent.request` bodies filed after replaying `budget.verdict`
in a local test store with a fake Approvals peer. The files under `producer/` are
the unchanged Voice and Media questions. No media engines are called. Only the
generated card IDs are replaced in the filed bodies.

| Card | Example |
| --- | --- |
| `image.card.json` | Two PNG images with dimensions |
| `video.card.json` | One four-second MP4 video |
| `speech.card.json` | One WAV clip made from four characters |
| `transcription.card.json` | A 1,250 ms recording, shown as two seconds |
| `music.card.json` | Two pieces of music |
| `allowances.card.json` | A transcript with a higher maximum that would exceed both project and overall allowances |
| `limit.card.json` | An ordinary spending limit, not a media allowance |
| `image-legacy.card.json` | An older producer's question without output facts |

The drift test checks the bytes and checksums. To export new files for review,
run the same test with `ASTROCYTE_MEDIA_WORDS_OUTPUT` set to an absolute path
to a writable directory:

```sh
cargo test --workspace --locked media_words_published_filings_match
```
