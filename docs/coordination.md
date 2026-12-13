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
