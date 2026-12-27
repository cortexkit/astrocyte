# First recorded request, v1

These are request and reply frame bodies from the serving handler with synthetic
usage and peer replies. `schema.json` gives the published public params and the
`first_recorded` branch of the peer params schema. `SHA256SUMS` pins both files.

| Sample | What it shows |
|---|---|
| `public_undated_only` | A call with no occurrence time does not supply a date. The result omits the date. |
| `public_negative` | The default CortexKit selection returns a negative timestamp. |
| `public_zero` | Explicitly selecting this computer and unmanaged calls returns zero. |
| `peer_null` | The peer echoes the selected origin and uses null when there is no date. |
| `peer_zero` | The peer echoes `unmanaged` and returns zero. |
| `fleet_negative` | A peer has an earlier CortexKit timestamp. Malformed, old and offline peers are excluded with reasons. |
| `fleet_zero` | The local unmanaged timestamp counts; the peer reporting null is still included. |
