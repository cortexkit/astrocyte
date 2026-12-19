# Insula unmetered-account samples

Both files are byte-exact copies of insula's shared `shared-insula-unmetered-v1`
sample set, whose `SHA256SUMS` has sha256
`60367f4bb085e78280db975196dd0726b927b51036d54ea3971611bc0efeea72`. Each is a
`usage.get` reply that lists an account with `usage.unmeteredPools` and no
windows. Such an entry is a serving one: it has no `errorClass`, and its provider
is in `completeProviders`. The Tracker does not decode `unmeteredPools`; it only
sees a serving entry without windows.

| File | Contents | SHA-256 |
| --- | --- | --- |
| `usage-get-unmetered.json` | the unmetered `member@example.com` beside the metered `personal@example.com` (one weekly window at 42%) | `9532d1065af56ffba2d61f7c1b81da4914dc888200d25caebd8f69182e947d0d` |
| `usage-get-unknown-charge.json` | only the unmetered `member@example.com`, with a `charge` value the Tracker does not know | `4f93164c5714ac1c521f8c6978ee50e5cdaaa5e84c856990bea0695551cef07b` |

The tests in `crates/astrocyte-module/src/quota_unmetered_tests.rs` check both
files against `SHA256SUMS` and use them to show that:

- a reply in which every account is unmetered counts as a successful read, so
  capacity stays fresh and the next snapshot is not due on every tick;
- a quota event for an unmetered account keeps the freshness detail of earlier
  reads;
- a complete reply keeps the event cursor of an account it lists without
  windows, and retires only accounts it does not list;
- the metered account beside an unmetered one is recorded exactly as it would
  be alone, and the unmetered account records nothing.
