# Analytics reads v8

These samples add `first_recorded_ms` to served `spend.report` replies. The
requested range starts after the earliest dated call in the local ledger. The
offline peer has an earlier call, which does not contribute to the fleet date.

| Sample in `cases.json` | What it shows |
| --- | --- |
| `this` | The report includes the earliest local call outside the requested range. |
| `fleet-one-offline` | The fleet reply keeps the local date and reports the offline computer as excluded. |

Regenerate with `ASTROCYTE_EXPORT_ANALYTICS_V8_SAMPLES` set to an output
directory when running `analytics_reads_v8_samples_match_served_handlers_and_sha256sums`.
The test writes `cases.json` and `SHA256SUMS`; earlier tagged sets stay unchanged.
