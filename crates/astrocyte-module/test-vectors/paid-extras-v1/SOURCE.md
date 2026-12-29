# Provenance

Every entry in this set was invented for Astrocyte's served-output tests. The
ledger records represent no real requests, identities, prices or providers'
rules. The replay creates only temporary local test stores. Its two computers
use fixed synthetic IDs; the peer shares are served by an in-process fake
daemon. The fixture never contacts a provider or reads another program's store.

`ledger.json` is test input, not a wire request, a ledger dump or a catalog
response. Each head with `nanos` is a synthetic priced decision. A head with
`pending` records the measurement without a decision; a head with neither is
an explicit `no_rate` refusal. Repeated roles append successive decisions for
the same measurement. Offsets are minutes from 2026-01-02 08:00:00 UTC.
