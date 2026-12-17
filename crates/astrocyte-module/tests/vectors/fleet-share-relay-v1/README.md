# Prefrontal's paired-computer relay

`cases.json` records how Connected Devices relays the `prefrontal` module's
`alfonso-coordination` share. The request and reply payloads come from
Prefrontal's `fleet-share-v1` tag (commit `a1bce574356ccc1f3f4e1708be38a43142536784`).
Those upstream samples describe Prefrontal's handler; these samples record
the relay between two real daemons with test providers standing in for Prefrontal.

- `fleet.board_item`, `fleet.waits_on`, and `fleet.workspace_read`: A's reserved
  Prefrontal calls `fed:<B fingerprint>:prefrontal`. The `bind` shows the principal,
  harness and selected federated scope attributes from the daemon's actual bind
  on B. The daemon encodes each reserved principal as a JSON object with
  `kind: "reserved"` and `module_id` (`callosum` for the caller on B,
  `prefrontal` for the origin on A). `request` is the body the provider on B
  receives, and `reply` is the body A's Prefrontal receives back. The recorder
  embeds these JSON bodies without reserializing them.
- `held_for_review` and `share_off`: B returns `fed_not_exposed` for an added
  declaration outside the fixed approval and for a normally approved query
  after the switch is turned Off.
- `peer_away_after_grace`: A returns `fed_peer_away` once B has been away beyond
  the reconnect grace. The recorder checks `error.detail.away_since_ms` against
  A's stored timestamp and substitutes `1700000000000` for reproducibility.
- `prefrontal_not_running`: B has no Prefrontal process. A has applied B's catalog
  (an unrelated provider is re-exported), but has no remote Prefrontal route.
  A's daemon returns `unknown_module` at `route.open`; no call crosses the relay.
- `excluded_from_catalog`: `operations` lists what each phone or desktop app
  actually sees under `prefrontal` in its catalog: only the test's independently
  exposed `relay.probe`, and none of the coordination share's operations.

The keys, machine IDs and machine names are synthetic and deterministic. The
recording omits unrelated daemon-assigned bind and scope identifiers.

The test builds the `ck-subc` daemon from a `subconscious` checkout beside
Callosum (see [daemon tests](../../docs/development.md)). Verify from the
Callosum repository root:

```sh
cargo test --locked -p fed-module --test it fleet_share_relay::fleet_share_relay_vectors -- --ignored --exact
```

The test compares `cases.json` byte for byte. To generate an unpublished copy,
set `UPDATE_FLEET_SHARE_RELAY_VECTORS` to an absolute output path outside the
published directory. `SHA256SUMS` pins this README and the sample. Once a tag
publishes these files, generate a new version instead of replacing them.
