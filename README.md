# Yearwood

**The database you won't outgrow.**

Yearwood is an experimental embedded database written in Rust. The goal is to start with one local file and keep the same history as your application grows.

Imagine a ticket shop that accidentally lets one buyer take every seat. When you fix the booking rule, which other buyers would have received tickets? Yearwood explores how to answer that question by branching from an earlier version and replaying the same requests. You can compare the outcomes without changing the original sales.

The [relational workload](docs/relational.md) links shows, buyers and bookings. The three-seat demo below still uses its original format. Both formats are experimental. Use disposable data only.

## Try the relational store

- [Create a table and query a secondary index](docs/tables.md) on any branch.
- [Create a shop and replay bookings](docs/relational.md) through the embedded Rust API or the JSON CLI.
- [Run a writer and local read replicas](docs/service.md) with the same executable.
- [Retry an atomic batch and wait for a second copy](docs/coordination.md).
- [Export and restore a history](docs/relational.md#archive-and-verify-a-history) or [test a local S3 backup](docs/s3.md).
- [Reproduce the 100-million-request run](docs/scaling.md#relational-workload) under a 256 MB memory limit.

Use trusted local processes and synthetic data. The server has no authentication. Reads can lag on replicas. Each file has one writer, and there is no automatic failover.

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

## Where SQLite fits

The demo uses the native log. The [paged store](src/paged.rs) uses bundled SQLite for transactions, block lookup and branch heads. It stores a four-byte seat count alongside each receipt. Startup checks the last block and reads older blocks on demand. See the [Linux scale experiment](docs/scaling.md) for a reproducible workload and memory limits.

The SQLite feature is on by default and needs a C compiler. Use `cargo build --locked --no-default-features` for the native log alone. Both formats are experimental.

[SQLite WAL](https://sqlite.org/wal.html) permits one writer at a time per file. Processes sharing the WAL must run on one host. The relational service sends committed records over loopback. Its replicas keep separate files. The original paging benchmark below remains available for comparison.

### Move a history between stores

After running the demo, use the same shell to copy both branches into SQLite and back. The last command builds and runs the native reader without SQLite.

```sh
cargo run --locked -- to-sqlite "$work/show.yw" "$work/show.db"
cargo run --locked -- to-log "$work/show.db" "$work/copy.yw"
cmp "$work/show.yw" "$work/copy.yw"
cargo run --locked --no-default-features -- inspect "$work/copy.yw" 12
```

Each transfer creates a new file and checks every version and branch head before making it visible. Import into SQLite reruns the two bundled rules and checks the results. Export to the native log copies recorded decisions. The demo log should come back byte for byte.

Use small, complete histories on a local filesystem that supports hard links. Verification builds the native index in memory. Additional rule revisions and incomplete logs are rejected. This is an offline transfer experiment. It does not keep two live stores synchronized.

## Development

With [mise](https://mise.jdx.dev/), review `mise.toml`, then run `mise trust`, `mise install` and `mise run check`. The same checks work directly with Cargo.

```sh
cargo fmt --all -- --check
cargo check --locked --all-targets --all-features
cargo clippy --locked --all-targets --all-features -- -D warnings
cargo test --locked --all-features
cargo test --locked --no-default-features
```

Run `cargo run --locked -- sweep 1000` to simulate 1,000 repeatable scenarios with partial writes, full disks and lost replies. The simulator checks retries against a separate list of seat owners. The tests also kill a writer and reopen the file. Power loss and simultaneous writers remain outside this model.

Yearwood is [MIT licensed](LICENSE).
