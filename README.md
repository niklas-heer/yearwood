# Yearwood

**The database you won't outgrow.**

Yearwood is an experimental embedded database written in Rust. The goal is to start with one local file and keep the same history as your application grows.

Imagine a ticket shop that accidentally lets one buyer take every seat. When you fix the booking rule, which other buyers would have received tickets? Yearwood explores how to answer that question by branching from an earlier version and replaying the same requests. You can compare the outcomes without changing the original sales.

[Replay the sale in your browser](https://yearwood.nheer.io/#demo). Switch between the two booking rules and step through all six requests. The [website](website/README.md) uses a recording from the CLI example below.

The [relational workload](docs/relational.md) links shows, buyers and bookings. The three-seat demo below still uses its original format. Both formats are experimental. Use disposable data only.

## Install 0.2.0

On macOS 15 or later, install the native Apple silicon or Intel build from the [Homebrew tap](https://github.com/niklas-heer/homebrew-tap#yearwood). Homebrew also supports Linux x86-64 and ARM64. The ARM64 build needs glibc 2.39 or later.

```sh
brew install niklas-heer/tap/yearwood
```

On Arch Linux x86-64, [set up the signed nheer repository](https://github.com/niklas-heer/arch-repo#quick-start) once. Install Yearwood with pacman.

```sh
sudo pacman -Syu nheer/yearwood
```

Run `yearwood --version` to check the installation. Use `yearwood` in place of `./yearwood` in the examples below.

For a manual install, download your archive and `SHA256SUMS` from [Yearwood 0.2.0](https://github.com/niklas-heer/yearwood/releases/tag/v0.2.0). Mac archives have ad hoc signatures and no Apple notarization. The GNU builds need glibc 2.39 or later. Linux x86-64 also has a static musl build. Run `shasum -a 256` on macOS or `sha256sum` on Linux with the archive filename. Compare the result with the matching entry in `SHA256SUMS`. Extract the archive and run `./yearwood --version` from its directory.

Upgrading from 0.1.0? Keep the original file and [test an export and restore](docs/migration.md) before upgrading. Upgrade every reader and writer before using new commands. Version 0.1.0 cannot read the new ordered index format, schema changes, maps or transaction checks.

To build from source, install Rust with rustup, a C compiler and CMake. The checkout pins the Rust toolchain. Run `cargo build --locked --release`. A source build places the binary in `target/release/yearwood`. The S3 transport, cluster integrations and example agent use Python.

## Try a pricing replay

```sh
./yearwood pricing shop.db refunds.html
```

Open `refunds.html` in a browser. Pick a discount to see exactly which orders would change. Then [give an agent a writable fork](docs/agent.md) to test its own edits. The report uses local data and works offline.

You can also [replay 100 million orders](docs/pricing.md) and export customer refunds. The guide includes an agent client and measurements under a 256 MB limit.

For a larger example, run `mise run showcase` from a trusted checkout with the [build tools](#development) and Python 3.11 or later. Open the printed HTML path to review 100,001 orders and download the affected customers as CSV. The [roadmap](docs/roadmap.md) covers all eight stages.

## Try the relational store

- [Recalculate a charge with Morrow and compare branches](docs/functions.md).
- [Create a table and query a secondary index](docs/tables.md) on any branch.
- [Create a shop and replay bookings](docs/relational.md) through the embedded Rust API or the JSON CLI.
- [Run a writer and local read replicas](docs/service.md) with the same executable.
- [Retry an atomic batch and wait for a second copy](docs/coordination.md).
- [Coordinate authenticated writes](docs/cluster.md) with etcd and [spread an existing history across groups](docs/cluster.md#spread-a-seeded-history-across-groups). [Try two service endpoints](docs/cluster.md#serve-a-shard-to-application-clients) for automatic client failover.
- [Update rows on separate storage groups atomically](docs/partitions.md), pin a snapshot and replay a new Morrow function across the groups.
- [Resize the logical partition count](docs/partitions.md#change-the-logical-partition-count) or [start a replica from a checkpoint](docs/cluster.md#start-a-replica-from-a-checkpoint).
- [Recover a whole cluster history](docs/cluster.md#recover-a-coordinated-history) with its branch receipts, pins and referenced objects.
- [Export and restore a history](docs/relational.md#archive-and-verify-a-history) or [back up a live writer to S3](docs/s3.md).
- [Reproduce the 100-million-request run](docs/scaling.md#relational-workload) under a 256 MB memory limit.

Use synthetic data while evaluating this release. Each file has one writer. Local replicas can lag. The loopback service defaults to plaintext. [Enable mutual TLS](docs/service.md#authenticate-connections) on shared machines. Cluster mode requires mutual TLS and uses etcd elections.

See the [design decisions](decisions/) for the reasoning behind the project.

## Replay a sale

Install [Rust with rustup](https://rustup.rs/). The checkout selects Rust 1.97.1. From the project root, run the following in a POSIX shell.

```sh
cargo build --locked
work=$(mktemp -d)
target/debug/yearwood demo "$work/show.yw" 915
target/debug/yearwood inspect "$work/show.yw" 6
target/debug/yearwood inspect "$work/show.yw" 12
```

The [original booking rule](original.mr) checks how many tickets a buyer already has. It forgets to count the group they are about to buy. The [fixed rule](fixed.mr) counts both. Rust runs each rule in Morrow with a bounded instruction budget.

With seed 915 the first six requests let one buyer take all three seats. Version 7 branches from version 1. Replaying the remaining five requests changes three decisions.

| Version | Seats per buyer, in buyer ID order |
|---|---|
| 6, original sales | `[3, 0, 0, 0]` |
| 12, after the fix | `[1, 1, 1, 0]` |

The demo refuses to overwrite a file. The native log records both rules, every request and its result, including declined sales. Reads reconstruct state from recorded results. The native reader builds an in-memory index proportional to the history.

## Storage and migration

The default build uses [redb](https://github.com/cberner/redb) for durable transactions in one local file. One process owns the file. Clone the Rust handle for multiple threads or use the [service](docs/service.md) for multiple clients. The three-seat demo keeps its independent native log. Build it alone with `cargo build --locked --no-default-features`.

Before upgrading an older SQLite database, [export its history](docs/migration.md) with the matching binary. Yearwood rebuilds the indexes when it restores the archive.

## Development

With [mise](https://mise.jdx.dev/), review `mise.toml`, then run `mise trust`, `mise install` and `mise run check`. The same checks work directly with Cargo.

```sh
cargo fmt --all -- --check
cargo check --locked --all-targets --all-features
cargo clippy --locked --all-targets --all-features -- -D warnings
cargo test --locked --no-default-features
cargo test --locked --all-features
```

Run `cargo run --locked -- sweep 1000` to simulate 1,000 repeatable scenarios with partial writes, full disks and lost replies. The simulator checks retries against a separate list of seat owners. The tests also kill a writer and reopen the file. Power loss and simultaneous writers remain outside this model.

Yearwood is [MIT licensed](LICENSE).
