# Service Connections search usage reports

Copied byte for byte from a pre-tag set that the Plexus (Service Connections)
maintainers handed over as `plexus-search-usage-reports-v1-pretag`; it has no
published location yet. Upstream regenerates them with the
`search_budget::usage_reports::` conformance test in `crates/plexus-module`
(see `README.md`). The samples have no upstream tag or commit yet; when Plexus
tags the set, record the tag and commit here and confirm the bytes still match.

The upstream `SHA256SUMS` SHA-256 is
`ebb9ac3497f4e7ab216b25defddcaa868f3a4bdbdb913654613d1221e2053854`.
All eight request bodies and the README are copied; the manifest lists exactly
those nine files.

None of the frames carries `charge_basis`, so the Spending Tracker decides each
call's basis itself: from the vault's answer for the `auth_selection`
credential, else from the Model Catalog's (provider, sign-in method) rule, else
`unknown`. `state/budget/tests/verdict/plexus_samples/search_usage_reports.rs`
replays every frame through `spend.event.ingest`.
