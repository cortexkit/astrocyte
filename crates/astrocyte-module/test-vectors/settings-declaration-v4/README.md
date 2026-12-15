# Spending Tracker settings declaration (v4)

| File | Scenario |
| --- | --- |
| `schema.json` | The settings schema with an optional IANA time zone for spend limits and the eleven fleet-sharing marks. |

The live declaration includes the time zone but does not emit the fleet marks
until daemon 0.67.1 is installed on every computer. When fleet sharing is
enabled, a computer can override an overall or default Alfonso amount for
one period without affecting the other. A local `alfonso`, `project`, `sign_in`
or `media` value replaces the entire shared map or list, even when it is empty.

`SHA256SUMS` pins the exact bytes. See [SOURCE.md](SOURCE.md) to regenerate them.
