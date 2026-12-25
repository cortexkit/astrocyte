# astrocyte

> **Alpha.** Spending Tracker is part of the CortexKit alpha, which is open to
> everybody. It works, but expect rough edges and changes between versions.
>
> **Install:** it comes with CortexKit. On macOS and Linux:
> `curl -fsSL https://cortexkit.io/install | bash`. On Windows, in PowerShell:
> `irm https://cortexkit.io/install/win | iex`.

astrocyte meters the AI usage on one machine. It reads the session stores of
local coding harnesses and broca's run index store directly, accepts usage pushed by peer
modules, and records each request as an immutable usage event. It prices
events in signed nanodollars against the fusiform price catalog, applies
subscriptions, and serves spend reports, statement reconciliation and a
subscription multiplier. It keeps daily and monthly spending limits across your
paired computers: modules ask `budget.verdict` before they start paid work. It
runs as a module of the CortexKit service, whose daemon is called subc.

## Repository map

| Crate | Role |
|---|---|
| `astrocyte-core` | Event identity, ingest, pricing, subscriptions, statements, reconciliation, reports and the SQLite schema. No subc dependency. |
| `astrocyte-module` | The `ck-astrocyte` binary: served operations, configuration, the refresher loop, peer clients and producer mappings; the `spend_drive` and `corpus_drive` tools. |
| `astrocyte-readers` | Parsers for coding-harness session stores and provider-name normalization. |

See the [architecture overview](ARCHITECTURE.md) and the [code map](STRUCTURE.md).

## Install

CortexKit's own setup installs astrocyte with the rest. To add it later:

```sh
ck setup astrocyte                 # installs and registers the module with subc
ck module status astrocyte --json   # checks the running module
ck upgrade                         # upgrades managed CortexKit components
```

No settings file or OS permissions are required. Change usage sources in
**Spending Tracker** in CortexKit Settings. Fusiform
is the only peer needed for pricing. Insula, the vault, Colliculus and the
attribution publishers are optional. The module declares `list` access to the
vault's `llm-provider`, `web-search`, `media-provider` and `embedding-provider`
categories in its manifest, and the vault grants it on registration. That access
lets it import subscription plan tiers, cost settings and monthly allowances. It
never reads secrets.

For a source build, use a current stable Rust toolchain:

```sh
cargo build --locked --release -p astrocyte-module --bin ck-astrocyte
```

For a development install, set `modules.astrocyte.program` in subc's config
to the absolute path to `target/release/ck-astrocyte` (`ck-astrocyte.exe` on
Windows). Subc supplies the connection file and starts the module.

## Build and test

Use a current stable Rust toolchain. Every dependency resolves from crates.io
through the committed `Cargo.lock`, so building and testing need only the
toolchain; no sibling checkout is needed:

```sh
cargo build --locked -p astrocyte-module
cargo test --workspace --locked
```

The build produces `target/debug/ck-astrocyte`, `target/debug/spend_drive` and
`target/debug/corpus_drive`. `ck-astrocyte` is supervised by subc, not a
standalone daemon; `ck-astrocyte --version` and `ck-astrocyte --check-config
<path>` run without it. The [module surface](docs/module-surface.md) lists the
operations it serves.

The full gate that CI runs is in [CONTRIBUTING.md](CONTRIBUTING.md). The
Windows clippy pass needs the `x86_64-pc-windows-gnu` target
(`rustup target add x86_64-pc-windows-gnu`).

## Release

People get exactly the files that were tested, so a release has two halves.

1. `gh workflow run release.yml --repo cortexkit/astrocyte --ref master` builds and
   signs the packages for all five targets and keeps them, checked, as the run's
   artifact `release-assets`. Install and try those.
2. `scripts/release.sh X.Y.Z` pushes the tag `vX.Y.Z` on the same commit. The tag's
   run builds nothing. It takes the files of the first run, checks them against
   the commit, and publishes them. With two sets of packages from one commit it
   stops, because nobody could tell which was tested.

To rehearse the second half, start the workflow with `-f rehearse_publishing=true`.
It does everything that a tag does up to a complete draft release, and deletes
that draft.

On macOS the program is inside `Spending Tracker.app`, because macOS shows that name
when it asks a person for a permission. The app is signed and notarized when the
credentials are available.
Each ZIP carries a target-specific `THIRD-PARTY-NOTICES.md`: next to the executable, or on
macOS in the app's `Contents/Resources`.
The workflow regenerates the notices and compares them with the copy in the
finished ZIP before it keeps the packages.

## Documentation

- [Spending Tracker](docs/module/astrocyte.md): what it does and how to use it, for people who use CortexKit.
- [Data model](docs/data-model.md): ledger tables, event identity, the priced-charge chain and money.
- [Harness readers](docs/harness-readers.md): where each harness store is found and what one event is.
- [Module surface](docs/module-surface.md): the served operations and the peer calls.
- [Money ingest](docs/money-ingest.md): caller corrections and statement attribution.
- [Configuration](docs/configuration.md): the Spending Tracker settings.
- [Operations](docs/operations.md): subscriptions, repricing, basis corrections and multiplier recomputes.
- [CONTRIBUTING.md](CONTRIBUTING.md): contribution workflow and verification.
- [SECURITY.md](SECURITY.md): private reporting and the local threat model.
- [THIRD-PARTY-NOTICES.md](THIRD-PARTY-NOTICES.md): adapted code.

## License

astrocyte is licensed under the [MIT License](LICENSE). Code adapted from other
projects keeps its own license; see [THIRD-PARTY-NOTICES.md](THIRD-PARTY-NOTICES.md).
