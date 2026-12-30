# A damaged ledger

What the Spending Tracker answers while its ledger is damaged. It takes routes as
usual. The startup test `damaged_startup_not_a_database_registers_as_usual`
compares all three files with the replies of the real program.

- `request-refused.json`: the body of the error frame for every request except
  the one below. It's final for this start: only a repaired ledger and a new
  start of the Tracker end it, so asking again doesn't help.
  `detail.causes` holds the shared cause of the store library.
- `restore-here.json`: the reply to `restore.here`. A damaged ledger may hold
  spending that nobody has seen, so the restore must refuse to proceed. `folder` is an
  example absolute path to the folder containing `store.db`. The startup test
  checks it against its own data folder and compares the rest of the reply as is.
- `health.json`: the health answer. `summary` is the sentence for the person.
  `detail` is for the log. It names the step that failed and SQLite's own words,
  so it differs with the damage.
