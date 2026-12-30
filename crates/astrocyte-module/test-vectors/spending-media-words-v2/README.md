# Spending Tracker media approval cards: rounded costs

This edition contains the filed card that changes from
[`spending-media-words-v1`](../spending-media-words-v1/README.md). The other
cards and the producer's request stay the same.

| Card | Example |
| --- | --- |
| `transcription.card.json` | A 1,250 ms recording, shown as two seconds, with a price of $0.00000125 shown as $0.0000013 |

Run `cargo test --workspace --locked media_words_published_filings_match` with
`ASTROCYTE_MEDIA_WORDS_OUTPUT` set to a writable directory to export the samples.
