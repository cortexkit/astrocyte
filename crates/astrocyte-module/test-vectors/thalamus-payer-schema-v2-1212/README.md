# Payer store schema 2

`payer-records.json` is the SQLite view for Astrocyte: the `schema_version` value from
`payer_meta` and two `payer_record` rows. The migration keeps the schema-1 row,
loaded from `schema-one-row.sql`, with a null `admission_id`. The second row
names the placement admission of the hold under which the step was sent.

The sample is checked by `payer_schema_two_migrates_schema_one_and_records_the_held_row_sample`,
which creates the old store, opens it with the module's migration chain, inserts
the held row with the production writer, and reads all the columns back.
