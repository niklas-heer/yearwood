# Retry a batch without writing it twice

Use `write_once` when two clients might edit the same branch or lose a reply. Give each new batch an unsigned 64-bit ID unique on its branch. Set `expected` to the branch head you read. Keep the entire request until you know the result.

```sh
cargo build --locked
yw=target/debug/yearwood
db="$(mktemp -d)/shop.db"
"$yw" init "$db"
batch='{"op":"write_once","branch":0,"expected":0,"id":91,"commands":[{"op":"buyer","id":9,"name":"Lee"}]}'
"$yw" run "$db" "$batch"
"$yw" run "$db" "$batch"
"$yw" run "$db" '{"op":"head","branch":0}'
```

Both calls return the same cursor, a pair containing the commit version and its 32-byte SHA-256 digest. The head stays at 2. Version 1 holds the buyer. Version 2 holds the write receipt. You can also send this JSON to the [service](service.md) or call `Database::write_once(&WriteRequest)` in Rust.

The writer checks for a receipt before comparing the head. Reusing the ID with a different expected version or different commands fails. For a new ID, a stale head fails before any command runs. Read the new state and decide whether the edit still makes sense. If the reply goes missing, retry the same request unchanged.

Each request contains 1 to 10,000 [commands](relational.md). The writer hashes the ordered, length-prefixed command encodings. It commits the changes, receipt, indexes and branch head together. The receipt adds one version even if every booking already had its own receipt. A booking ID keeps its existing meaning across forks. Batch IDs belong to one branch only. Replay skips batch receipts. Restore and replication rebuild their lookup index.

## Check a replica

`write_once` returns after the writer commits locally. To check a reader, send `{"op":"confirmed","cursor":...}` with the returned pair to a replica or call `Database::confirmed`. A replica returns false while behind. It returns true if the digest at that commit boundary matches, even after newer commits arrive. A missing boundary in a longer history or a different digest raises an error. A writer cannot confirm its own commit.

Use trusted local processes and separate files. The digest identifies a prefix of history. It cannot prove who wrote it. Upgrade every reader before using the new receipt records.

## Wait for a second copy

Start a [writer and two followers](service.md#add-a-reader-without-sharing-files) on distinct numeric loopback addresses. Use fresh files for this example. In three terminals, run one pair of commands each.

```sh
yearwood init writer.db
yearwood serve writer.db 127.0.0.1:7400

yearwood replica first.db
yearwood follow first.db 127.0.0.1:7401 127.0.0.1:7400

yearwood replica second.db
yearwood follow second.db 127.0.0.1:7402 127.0.0.1:7400
```

From a fourth terminal, submit a batch. The CLI supplies the `write_once` operation.

```sh
request='{"branch":0,"expected":0,"id":91,"commands":[{"op":"buyer","id":9,"name":"Lee"}]}'
yearwood commit 127.0.0.1:7400 127.0.0.1:7401 127.0.0.1:7402 "$request"
```

The client asks the writer to commit. It then asks both readers for confirmation until one succeeds. The writer stays free to send changes. On success, stdout contains the original `cursor` and the address of the matching reader in `confirmed_by`. You can read that version on either the writer or the confirming reader.

The writer makes the batch visible immediately. Other clients can build on it while the first client waits. If neither reader confirms within about two seconds, the CLI exits with an error and reports the committed version. A lost writer reply leaves the outcome unknown. In both cases, repeat the identical command. You can try this by stopping both followers, issuing a new batch, restarting one follower and retrying.

Only `yearwood commit` waits for a second copy. The writer remains the sole authority. This experiment provides no leader election, fencing or automatic promotion. All three files share a host and may share a disk. Losing the host can lose all three copies.

## Measure confirmation time

Build with `cargo build --locked --release` and run `python3 -B tools/commit_scale.py target/release/yearwood` with Python 3.10 or later. The [test](../tools/commit_scale.py) starts three services with temporary files. It times 20 sequential CLI calls including process startup. Between calls it checks each buyer on the confirming reader. It waits for both replicas, kills the services and verifies all three files.

Two local Linux runs measured median confirmation times of 3.05 and 3.47 ms. The slowest calls took 4.55 and 20.78 ms. The writer wakes idle followers on service writes. The client starts checking immediately, then waits 2 ms between attempts and doubles the delay up to 50 ms.

For comparison, two runs at commit `0cd5001` had medians of 131.50 and 221.74 ms. Idle followers checked the writer every 250 ms and the client checked confirmations every 50 ms. The timing includes both changes. These short runs used loopback, healthy readers and a single client.
