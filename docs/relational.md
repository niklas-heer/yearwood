# Branch a ticket shop

A branch shares every earlier decision through one version. A booking changes the number sold for a show and the number owned by that buyer at that show. A declined request keeps its receipt and leaves both counts alone.

The [Rust API](../src/relational/mod.rs) offers a small in-memory model and a persistent redb adapter. Both use the same Rust transaction planner. The redb adapter commits the records, row indexes, branch head and a SHA-256 digest together. A record carries a checksum so a historical read can reject damaged data. Opening a file checks the format and tail. It does not scan every row.

- Branch zero starts empty at version zero. Each command creates a global version. A fork's version is also its new branch ID.
- A write accepts up to 10,000 commands on one branch. The whole batch succeeds or fails together. A later command can use earlier rows in that batch. Historical reads can inspect each command after commit.
- Show and buyer IDs are unsigned 32-bit integers. Each booking needs an existing show and buyer, a positive quantity and an unsigned 64-bit request ID. A successful booking uses that ID as its key.
- Repeating a booking returns the original record. Changing its payload conflicts. A fork inherits only requests through its base. Use [write_once](coordination.md) for a retry key covering a whole batch.
- A rule command records and activates a Morrow source file on its branch. The default is [fixed.mr](../fixed.mr). The function reads owned seats, group size and free seats. It returns 0 for a sale, 1 for a full show or 2 for a buyer limit. Rust rejects overselling even if the rule approves it. Invalid inputs and VM errors abort the batch.
- Replay creates a fork, installs one replacement rule and applies up to 9,999 source commands in order. It skips source rule changes, batch receipts and fork markers. Reads use recorded decisions without executing Morrow.

The [adapter](../src/relational/disk.rs) indexes each changed row by branch, key and version. A fork writes a parent reference and metadata. No show, buyer, booking or index entries from the parent need copying. An inherited row can require a lookup per ancestor branch. Deep forks cost more to read.

Use synthetic labels. Earlier names and rule sources stay in history. You can also [define your own tables](tables.md). Each file has one writer at a time and no access controls.

## Use the CLI or a local service

Build with default features and run these commands from the project root. Each invocation of `run` prints one JSON value. Use `-` as the JSON argument to read a request from standard input, for example `yearwood run shop.db - < batch.json`. This also works for `cluster`, `partition`, `cluster-call` and `commit`. Network request limits still apply. An error goes to stderr with a nonzero exit code.

```sh
cargo build --locked
work=$(mktemp -d)
db="$work/shop.db"
yw=target/debug/yearwood
"$yw" init "$db"
"$yw" run "$db" '{"op":"write","branch":0,"commands":[{"op":"show","id":1,"title":"Night","capacity":3},{"op":"buyer","id":2,"name":"Ada"},{"op":"book","id":7,"show":1,"buyer":2,"quantity":1}]}'
"$yw" run "$db" '{"op":"view","version":3,"show":1,"buyer":2}'
"$yw" run "$db" '{"op":"fork","from":2}'
"$yw" run "$db" '{"op":"write","branch":4,"commands":[{"op":"book","id":7,"show":1,"buyer":2,"quantity":2}]}'
"$yw" run "$db" '{"op":"receipt","version":5,"id":7}'
"$yw" run "$db" '{"op":"head","branch":0}'
"$yw" run "$db" '{"op":"at","version":3}'
```

The original branch stays at version 3 with one seat sold. Branch 4 ends at version 5 with two seats sold. A missing receipt returns `null`.

A write can also include `{"op":"rule","source":"..."}`. Pass the contents of a Morrow file as a JSON string. To replay the first sale under another rule, send `{"op":"replay","from":2,"tip":3,"source":"..."}` with that source. The reply is the new branch ID.

The [local service](service.md) accepts these same JSON requests over a loopback connection.

## Archive and verify a history

```sh
"$yw" verify "$db"
"$yw" export "$db" "$work/shop.ywa"
"$yw" restore "$work/shop.ywa" "$work/copy.db"
"$yw" verify "$work/copy.db"
```

Export pins a read snapshot and checks the record checksums and commit digests. The archive carries the runtime identity, default rule and ordered commands with their recorded effects. It omits storage pages. A long export can delay page reuse while writers append records.

Restore rebuilds the indexes in a private directory on the destination filesystem. Only that private rebuild can defer disk flushes. It flushes every 128 commits, after any commit with at least 1,024 records and at the final commit. Live writes and follower acknowledgments keep their original durability. It verifies the history and branch heads before publishing a new file via a hard link. Existing destinations and legacy SQLite sidecars stop publication. A filesystem must support hard links.

`verify` also checks every derived row pointer. It can take much longer than opening the database. Neither restore nor verification runs Morrow. A digest detects accidental changes. Get archives from a trusted source, since someone who can rewrite a whole archive can also recompute its digests.

See [local S3 backup and restore](s3.md) to store and verify an archive in a local object store.

## Serve reads from another file

Create a local replica, then copy committed changes from one source. A second service can answer reads from the replica while the first one accepts writes.

```sh
"$yw" replica "$work/reader.db"
"$yw" sync "$db" "$work/reader.db"
"$yw" verify "$work/reader.db"
"$yw" serve "$work/reader.db" 127.0.0.1:0
```

Repeat `sync` after more writes. It prints the number of new records. Each pull checks the previous commit digest and applies complete batches, including forks, without running Morrow. A failed pull can leave a shorter committed prefix. Retry to resume. Run `verify` to check previously copied data.

Use one trusted source and one sync process per replica. The digest identifies a shared history prefix. It cannot authenticate a machine or distinguish two writers that share that prefix. Replicas reject application writes. They can lag, and the writer acknowledges local commits without waiting for them. There is no election, automatic failover or distributed write scaling.

See [relational scaling](scaling.md#relational-workload) for measured limits and reproduction steps.
