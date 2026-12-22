# fusiform-protocol 0.90.0 `plan.prices` samples

Four served `plan.prices` replies from fusiform master `74785ef2c015`
(`crates/fusiform-module/fixtures/served-payloads.json`, the `response` of each
`plan.prices — …` entry), copied unchanged except for key order and
indentation. 0.90.0 adds the optional top-level `service_tier_models` and lets
`ServiceTiersWire` and `ServiceTierWire` ignore unknown members.

Astrocyte reads none of the speed-tier data; these pin that every reply still
decodes as a whole, with and without `service_tier_models`, so the vault plan
reconcile and the multiplier's plan prices keep working when fusiform serves it.

On 22 December 2026 the evidence texts of the measured plan values were
shortened with the Model Catalog's own script. Values, keys, dates and
formatting are as captured; `SHA256SUMS` pins the shortened files.
