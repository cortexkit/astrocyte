# Fireworks service levels, fusiform-protocol 0.109.0

Five real `catalog.get` replies from fusiform `58f75bc4`. The two pairing cases
have the same meaning as in the 0.108.0 samples. Three are new:

- Flex Spot: `model.variant_of` names the base and `levels: ["flex", "spot"]`.
- Spot (US): `levels: ["spot"]`, `region: "us"`.
- Spot without a base row: `model_id: null`, `levels: ["spot"]`, `region: null`.

A row with `model.variant_of` is pin-only: never pick it automatically. It never
also carries `model.mode_of`. `model_id` can be null, so test for presence.
Nothing here is live: the rule isn't in the model store yet.
