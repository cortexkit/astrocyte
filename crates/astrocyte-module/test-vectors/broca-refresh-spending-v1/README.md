# A cache refresh has its own reservation

Model Runner 0.4.290, 26 December 2026. Synthetic accounts. The checksums cover the seven JSON files.

`allowed.json` is the spending question from a paid refresh. `warm-fact.json` is a usage segment
from a second fixture, which uses that question's request id as its refresh id. These are the
real serializers, not one end-to-end attempt. The synthetic price and usage are independent.
Check that the hold matches by `admission_id`, not the original turn's `run_id`.

The other files contain questions, not answers. `refused.json` meets a limit, `removed.json` and
`unavailable.json` get no permission, `legacy.json` starts with a recording without a saved
credential selection, and `unpriced.json` has no estimate. None of those five requests reached
the test provider. No request should raise an approval card.
