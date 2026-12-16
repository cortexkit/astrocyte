# Fleet Analytics served samples, v1

`cases.json` records requests and their complete response or error bodies from
Spending Tracker. The sample test seeds two independent synthetic ledgers, fixes
the valuation clock, and runs the real public dispatchers and peer share handler.
A stand-in daemon supplies the roster and relays the share requests; it does not
calculate figures. The share admission refusal is read over a bound route from
the real `ckdev-astrocyte` executable. Neither computer contains user data.

The first entry of each fleet reply is the asking computer (`aaaa…`), whose name
is unknown. Desktop is the second computer (`bbbb…`). The Runs `next` value is
opaque; the second request uses it exactly as returned, not a cursor made by
the fixture. Money in the replies is in nanos of the named currency.

| Case in `cases.json` | What it shows |
| --- | --- |
| `shared-vault-different-start-times` | One vault fee with two starts on the same UTC day: 750,000,000 USD nanos, split 187,500,000 and 562,500,000. |
| `this-is-the-local-reply` | Explicit `computers: "this"` is byte-equal to omitting it, even after a fleet read, with no discovery from either local request. |
| `peer-offline` | Desktop is excluded with `offline` and `away_since_ms`; the local row takes its own whole fee share. |
| `peer-older-build` | Desktop's `unknown_method` makes it `older_build`; the local row takes its own whole fee share. |
| `discovery-refused` | Connected Devices refuses discovery; the report refuses `fleet_unavailable`. |
| `fractional-fee-two-days-two-computers` | One one-cent monthly fee across two days, with opposite 1:2 weights in the two days. The two folded range rows round to 322,581 each; the fleet total is 645,161. |
| `hand-plan-conflict` | One conflict leaves 1,000,000,000 unspread, with no fee in either row. |
| `hand-plan-shadows-vault` | The vault calls take a share of the hand plan's 2,000,000,000-nano fee; there is no separate vault fee. |
| `shared-vault-starts-on-different-days` | With starts on different UTC days, the fleet allocates 750,000,000 on day one and 1,000,000,000 on day two, once per day. |
| `peer-hour-pending` | Desktop's unfetched hour defers the pool-day for both computers; the local row does not take the whole fee. |
| `quota-freshest-computer-per-series` | The shared login uses Desktop's series, including its reset, and the local-only login stays local. Both entries disclose their own latest sample time. |
| `runs-interleaved-two-page-walk-with-tie` | Six rows interleave across two pages; equal sort tuples straddle the cursor in ascending box ID order. Both pages disclose revisions and whole-range totals. |
| `runs-forwarded-detail` | A request for Desktop's `same-start` run reads only Desktop, not the local run with the same ID. |
| `share-refuses-non-computer` | A direct app route gets `not_permitted` despite submitting valid share params. |

`analytics_fleet_samples_match_served_handlers_and_sha256sums` regenerates the
replies and compares every byte, including the complete `computers` entries.
To export the handler output, set `ASTROCYTE_EXPORT_FLEET_SAMPLES` to an output
directory (relative to the crate's working directory or absolute):

```sh
ASTROCYTE_EXPORT_FLEET_SAMPLES=/path/to/output cargo test --workspace --locked analytics_fleet_samples_match_served_handlers_and_sha256sums
```

The export writes `cases.json` and `SHA256SUMS`, which covers both the cases
and this README. Once a Git tag publishes the set, leave that directory
unchanged and publish changed samples in a new versioned directory and tag.
