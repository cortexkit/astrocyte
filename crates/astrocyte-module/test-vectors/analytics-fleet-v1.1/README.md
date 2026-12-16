# Fleet Analytics served samples, v1.1

`cases.json` records complete requests and replies from the real public handlers
with synthetic computers and the valuation time fixed at 1970-01-04 UTC. A fake daemon supplies
the roster and relays peer requests; it does not calculate the replies. The
asking computer is `aaaa…` and the peer is `bbbb…`.

| Case | What it shows |
| --- | --- |
| `peer-not-shared` | The peer's share is off (`fed_not_exposed`), producing `not_shared`. |
| `peer-busy` | A `fed_busy` refusal produces `busy`. |
| `peer-timeout` | A peer that never replies is excluded after its deadline with `timeout`. |
| `peer-undecodable` | An undecodable peer reply produces `error`. |
| `peer-unknown-name` | An excluded roster entry retains its null name. |
| `runs-peer-fails-second-page` | The peer is included on page one and excluded as busy on page two, retaining its page-one name. The second request uses the returned opaque cursor. |

The earlier [v1 set](../analytics-fleet-v1/README.md) already includes an
offline peer with `away_since_ms` present, as well as an older peer that
refuses the share operation and is excluded with `older_build`.

`analytics_fleet_v1_1_samples_match_served_handlers_and_sha256sums` regenerates
the replies and compares every byte and the SHA-256 manifest. To export from
the Linux build server, set `ASTROCYTE_EXPORT_FLEET_V1_1_SAMPLES` to an output
directory relative to the crate's working directory or an absolute path:

```sh
ASTROCYTE_EXPORT_FLEET_V1_1_SAMPLES=/path/to/output cargo test --workspace --locked analytics_fleet_v1_1_samples_match_served_handlers_and_sha256sums
```

The export writes `cases.json` and `SHA256SUMS`, which covers both the cases
and this README. Once tagged, the set is frozen; publish changed samples in a
new versioned directory and tag.
