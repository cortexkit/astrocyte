# Service levels on usage steps v1

Synthetic replies from `usage.steps.read` and `usage.cache.steps`. All
identities, times and counts are invented.

`service_tier_applied` is the level put on the request, left out when it was
standard or isn't known. `service_tier_served` is the level the provider stated
in its reply, left out when it stated none. Neither is ever copied from the other.

| Sample | Meaning |
| --- | --- |
| `01-announced-feed.json` | Six Model Runner steps as announced, before their usage records arrive. No level is known yet. |
| `02-recorded-feed.json` | The next page, read `after` the first reply's `through`. The four steps with a level other than standard are sent again. |
| `03-file-feed.json` | Pi steps read from their transcript on a Thalamus host. |
| `04-file-cache.json` | The same Pi steps from `usage.cache.steps`. |

Steps in the first two samples:

| `step_ref` | What happened |
| --- | --- |
| `att_retry_2` | An earlier attempt asked for fast. This retry asked for standard and was served at standard, so its row isn't sent again. |
| `att_fallback` | Another provider's attempt was refused at fast. This attempt asked for priority and was served at standard, which this provider calls `default`. |
| `att_handed_on` | The provider handed one request to a second model. The served level is the answering model's. |
| `att_other_served` | The provider stated a level the contract has no word for, so it is kept as it is. |
| `att_flex` | Asked for flex, and the provider stated no level. |
| `att_unrecorded` | No usage record arrived, so the row has no level and isn't sent again. |

Steps in the last two samples:

| `step_ref` | What happened |
| --- | --- |
| `pi:response:flex` | The first request was dropped and the step was sent again on flex. |
| `pi:response:standard` | The payer record has no level, which means standard. |
| `pi:response:unlisted` | The payer record names a level the contract doesn't list, so none is reported. |
| `pi:response:old` | No payer record exists. |

Verify the pinned bytes with `sha256sum --check SHA256SUMS`. To regenerate the
samples, set `ASTROCYTE_WRITE_STEP_SERVICE_TIER_VECTORS` to a writable output
directory, run `cargo test --workspace --locked step_service_tier_v1_served_vectors`,
and copy the generated JSON and `SHA256SUMS` here.
