# Provider route binds, version 1

`cases.json` shows what a daemon-supervised provider receives when Connected
Devices forwards a paired device's tool call. Each case contains the provider's
`route.bind` JSON bodies in arrival order and the first call's JSON body.
The case labels and outer JSON are part of the sample file, not the protocol.
The SUBC frame headers and the provider's replies are not included.

| Case | Peer session | Provider's bind |
| --- | --- | --- |
| `phone_production` | Paired phone with a verified release-build assertion | `fed-phone:` identity and `peer_build: "production"` |
| `phone_no_proof` | The same paired phone, on a new session with no assertion | `fed-phone:` identity and no `peer_build` |
| `computer` | Paired computer | `fed-computer:` identity and no `peer_build` |
| `app` | Paired desktop app | `fed-app:` identity, `peer_class: "app"` and no `peer_build` |

The provider opts into `scope-federated/v1` and `peer-build/v1`. Connected
Devices sends `identity.build_class` on its route open. The daemon does not pass
that field through: it delivers the verified phone claim to a provider only as
top-level `peer_build`, and only if the provider declares `peer-build/v1`.
All calls use a profile grant, so forwarding does not itself require a
release build. The generated examples are not an admission policy.

The harness uses synthetic peers, keys, and names. It seeds the phone's roster
with a synthetic attested public key and signs an assertion for the live Noise
handshake; Connected Devices still verifies the proof itself. The test replays
the recorded frames, before normalization, through the SDK's real `on_bind`
and call handler and checks the decoded identity, scope, and peer build.

The following bind fields are normalized; every other byte of each JSON body,
including key order and whitespace, is retained. The call body is unchanged.

- `route_channel` and `epoch`: daemon-assigned route identifiers become the
  bind's one-based index within the case. `scope.scope_epoch` is unchanged.
- `identity.harness` and `scope.attributes.federated.peer_fingerprint`: only
  the ephemeral fingerprint is replaced, with the same synthetic fingerprint
  in both phone cases and distinct ones for the computer and desktop app.
- `scope.attributes.federated.pairing_id`: only the serving incarnation is
  replaced, with `00000000-0000-4000-8000-000000000001`. The pairing counter is
  unchanged.
- `scope.ref`: the fingerprint and serving incarnation are replaced with the
  same values used in the other fields; the prefix and counter are unchanged.

From the repository root, regenerate with a real daemon build and a sibling
`subconscious` checkout:

```sh
UPDATE_PROVIDER_ROUTE_BIND_VECTORS=1 cargo test --locked -p fed-module --test it provider_route_binds::provider_route_bind_vectors -- --ignored --exact
```

Without `UPDATE_PROVIDER_ROUTE_BIND_VECTORS`, the test compares the recording
against `cases.json` byte for byte. The daemon suite in `scripts/e2e-gates.sh`
runs in compare mode. `SHA256SUMS` pins the published sample and this README.
