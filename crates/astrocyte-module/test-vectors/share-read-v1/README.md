# Spending share v1 request vectors

`schema.json` is the published `spend.share.read` params schema. `cases.json`
contains synthetic requests checked against the schema, the share encoder (for
known versions and tags), and the admitted share handler's decoder. The Runs
list cases cover the first page, continuation before that computer emits a row,
and the figures-only continuation after its rows are exhausted.

The ignored `ops::share_read::tests::write_share_schema_artifact` test writes
the published schema so it can be compared with the checked-in artifact. Update
`SHA256SUMS` and the table below together when adding a new vector set.

| File | Purpose |
| --- | --- |
| `cases.json` | Valid and refused requests for all five parts and the Runs walk states. |
| `schema.json` | The flat v1 part alternatives published in the module manifest. |
