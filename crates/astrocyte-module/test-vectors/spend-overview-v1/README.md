# Spend Overview request and reply samples, v1

`cases.json` contains `spend.overview` request and reply frame bodies from the
serving handler. All calls, paths, computers and amounts are synthetic.
`schema.json` contains the public params schema and only the `overview` branch
of the `spend.share.read` params schema. The peer reply is private to Spending
Tracker builds, may change, and is not included here. `SHA256SUMS` pins both JSON
files.

Clients must not call `spend.overview` unless the manifest advertises
`spend-overview/v1` in `capabilities.provides`.

| Sample | What it shows |
|---|---|
| `local_compare` | A daily model chart and an hourly ungrouped Compare carry original bucket bounds. The provider and Alfonso lists have no bucket timestamps; the unassigned Alfonso key is null. The previous cutoff excludes the previous window's buckets from changes, not from Compare. |
| `paid_extras` | Two calls used $0.175 in subscription credit, including one estimated at $0.05. A third has no price and counts under null currency. Only current totals show this breakdown. It is not an extra charge. |
| `empty_unmanaged` | An empty population has empty current and list rows, with neither a first date nor Compare. |
| `fleet_paths` | A paired desktop gets a path chart and whole-period currency rows from two computers. An older peer is missing from every result. |
| `null_compare` | An explicit null option is `malformed`. |
| `invalid_origin` | An origin array containing null is `invalid_filter`. |
| `split_in_lists` | Repeating the split in `lists` is `invalid_grouping`. |
| `cutoff_outside_window` | A cutoff before its window is `invalid_range`. |

To regenerate all three files from the same synthetic stores and serving routes,
run from the repository root:

```sh
cargo test --workspace --locked write_spend_overview_samples -- --ignored
```

`spend_overview_samples_match_served_frames_and_request_schemas` regenerates the
files in memory and compares them byte for byte with the checked-in copies.
