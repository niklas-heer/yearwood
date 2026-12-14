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

## Find every affected customer

The workload prints a replay checkpoint. Use that number in the next command. For a fresh 100-million-order run with the settings above, the checkpoint is 253129.

```sh
cargo build --locked --release
target/release/yearwood refunds orders.db 253129 price 0 refunds.html
```

Open the file locally. Search by customer number or download the filtered rows as CSV. Each customer has a link back to the data in the form of two record versions and a row offset. Read those versions with `at` and compare the entries at that offset in `results`. Amounts use integer cents. The report sums all decreases separately so a price increase cannot cancel a refund.

The report requires a finished checkpoint and a mapped function that returns charges in cents. The fourth argument after `refunds` selects the customer column, counting from zero. The report scans one checkpoint at a time. Memory grows with the number of distinct customers. It includes customer IDs and totals, so keep it private.

To let an agent repeat the experiment, run the [example client](../tools/reprice.py). It asks Yearwood for a separate branch, changes the function and resumes in pages. The operator chooses the report path. Allow another 5 GB of disk space for the second 100-million-order replay. After an interruption, pass `--resume BRANCH` with the branch number from the first line.

```sh
python3 tools/reprice.py target/release/yearwood orders.db agent.html
```

## Measurements

On one Linux host, the disk-backed example recorded 100 million synthetic orders in 54.29 seconds. Replay took 92.94 seconds including the restart. The process peaked at 50,888 KiB RSS under the 256,000,000-byte limit with swap disabled. The database took 8,589,938,688 bytes after replay.

The independent scan checked 200 million charges in 44.02 seconds. The scan and full integrity check together took 91.98 seconds. Generating the offline report took another 53.02 seconds and peaked at 77,700 KiB RSS under the same limit. The report found 60 million decreases across 100,000 customers. They totaled 61,178,002,966 cents. Original charges totaled 764,999,971,518 cents and replayed charges totaled 703,821,968,552 cents.

These timings cover batched calculations on one machine. They exclude installation, serving traffic and uploading a backup. The smaller [interactive demo](../README.md#try-a-pricing-replay) runs on ordinary typed rows.

The agent repeated the full experiment on a second branch. Replay and report generation together took 144.96 seconds, starting from the existing database. Both reports agreed on every customer amount. Ten cold CLI reads of the first batch after both replays took 12.14 ms at the median and 40.73 ms at the slowest. These times include process startup, decoding 800 results and parsing the JSON reply. Each probe started with zero cached file pages. The final integrity check covered all three histories in 59.31 seconds.

### Repeat the check on the ordered index build

A fresh run with the engine at `0696bd7` recorded 100 million orders in 43.49 seconds. Replay took 77.87 seconds, including the restart. The independent calculation checked both sets of 100 million charges in 34.79 seconds. The scan and full verification together took 72.30 seconds. The file occupied 8,589,938,688 bytes. Peak process RSS was 50,396 KiB. The cgroup limit was 256,000,000 bytes including the file cache, with swap disabled.

The report took 56.83 seconds and peaked at 77,520 KiB RSS under the same limit. All 100,000 customer rows matched a separate calculation of the original amount, corrected amount, refund and number of changed orders. The refund total was 61,178,002,966 cents.

Use `python3 -B tools/cold_pricing.py target/release/yearwood orders.db` on the closed synthetic database. The Linux probe asks the kernel to evict the file and uses `fincore` to require zero cached pages before each read. It measures process launch through parsing the first batch of 800 charges. Two sets of ten reads with the CLI at `a9c8dac` had medians of 23.98 and 21.37 ms. The slowest read took 49.35 ms. The file held the original and one replay branch. Other build and test jobs shared the host during part of the exercise.
