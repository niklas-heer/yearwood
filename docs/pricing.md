# Replay a pricing rule at scale

A shop missed its volume discount for 180 days. Each order records the customer number, charge in cents, quantity and day. The correction returns ten percent of the original charge on orders of three or more units. Round the refund down to whole cents.

Run the [pricing workload](../examples/pricing.rs) on a fresh disk path. It writes the charges, changes the function on a fork and replays the orders. It closes the file halfway through replay and resumes from disk. A separate Rust calculation checks every input and both charges, then verifies the commit chain and indexes.

```sh
cargo build --locked --release --example pricing
target/release/examples/pricing small.db 100001
```

For the large run, use a disk with 12 GB free. On Linux with a systemd user manager, run the following command from the repository root.

```sh
systemd-run --user --wait --pipe --collect \
  -p MemoryMax=256000000 -p MemorySwapMax=0 -- \
  /usr/bin/prlimit --as=256000000 -- \
  "$PWD/target/release/examples/pricing" "$PWD/orders.db" 100000000
```

## Apply a function to independent inputs

Use a `map` command for repeated integer calculations. Each column supplies one argument. The same offset across all columns identifies one input. For example, these two orders cost 500 and 750 cents before the discount.

```json
[
  {"op":"function","name":"price","source":"pub pure fn apply(cents: Int, units: Int) -> Int { if units >= 3 { cents - cents / 10 } else { cents } }"},
  {"op":"map","function":"price","columns":[[500,750],[2,3]]}
]
```

Submit this array as the commands of a [write_once batch](coordination.md). The second record holds the function revision, the original columns and `results` of `[500,675]`. Use the version and zero-based offset together to identify a decision. A trap anywhere aborts the transaction. Retry the whole batch with its original ID.

A map accepts 1 to 32 columns of equal length and 1 to 1,024 rows. Inputs and outputs together may contain up to 4,096 integers. A transaction can include 64 maps. Replay respects that bound even when a page could fit more source transactions. Upgrade all readers before using maps. Version 0.1.0 cannot decode these new commands.

The large run batches 800 decisions per map and 40 maps per transaction. It measures independent decisions. For calculations that depend on the result of a previous order, use [cell calls](functions.md).
