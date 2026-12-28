# Media approval questions

These are `budget.verdict` questions sent by Voice and Media's `media` tool
handler over a local fake daemon. No media engines or external services are
called. The invented request ID replaces the randomly generated one; the rest
of each question is unchanged apart from JSON formatting.

| File | Output facts |
| --- | --- |
| `image.json` | Two 512×512 images with a PNG format |
| `video.json` | One four-second 1280×720 MP4 video |
| `speech.json` | One WAV clip from four characters of text |
| `transcription.json` | A recording 1,250 milliseconds long |
| `image-legacy.json` | No facts: the budget owner does not list `media-output-facts/v1` |

`media.output` stays present, including when the facts are provided. The facts
only affect the wording of the approval card, not the price or approval rules.

The drift test compares the formatted questions, file list and `SHA256SUMS`.
Regenerate from a writable checkout on a build server:

```sh
COLLICULUS_REGENERATE_MEDIA_OUTPUT_FACTS_SAMPLES=1 cargo test -p colliculus-module --locked --all-features media_output_facts_samples_capture_the_handler_questions
```
