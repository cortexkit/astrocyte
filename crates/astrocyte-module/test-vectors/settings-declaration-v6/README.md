# Spending Tracker settings declaration (v6)

Compared with [v5](../settings-declaration-v5/README.md), the `charge_basis`
setting is gone. Overrides are set on individual sign-ins in the Credential
Vault. The spend limits and fleet-sharing marks are unchanged.

| File | Scenario |
| --- | --- |
| `schema.json` | The settings schema without `charge_basis`. |

`SHA256SUMS` pins the exact bytes. See [SOURCE.md](SOURCE.md) to regenerate them.
