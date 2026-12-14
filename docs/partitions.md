# Split one table across storage groups

Use `yearwood partition` for a new database whose rows need to live on different groups. A client can update keys on several groups in one transaction. See [branching and replay](#branch-and-replay-a-whole-partitioned-table) for historical changes. Use [cluster mode](cluster.md) for a single ordered history. The two modes have separate namespaces.

Configure two groups and a directory as in [tenant placement](cluster.md#place-independent-histories-automatically). For this example use `"directory":"east"` and `"placement":["east","west"]`. Give each client its own cache directory. Clients need direct, trusted access to the configured etcd groups.

```sh
yearwood partition config.json demo cache '{"op":"create","count":2}'
yearwood partition config.json demo cache '{"op":"transact","id":1,"expected":[0,0],"commands":[{"op":"create_table","table":"accounts","schema":{"columns":{"balance":"integer"}}},{"op":"put","table":"accounts","key":"a","values":{"balance":50}},{"op":"put","table":"accounts","key":"d","values":{"balance":50}}]}'
yearwood partition config.json demo cache '{"op":"scan","table":"accounts"}'
yearwood partition config.json demo cache '{"op":"transact","id":2,"expected":[3,3],"commands":[{"op":"put","table":"accounts","key":"a","values":{"balance":40}},{"op":"put","table":"accounts","key":"d","values":{"balance":60}}]}'
yearwood partition config.json demo cache '{"op":"get","table":"accounts","key":"d"}'
```

The two keys hash to different partitions. After the first transaction each partition holds a table definition, one row and a receipt. Its version is 3. Use `{"op":"state"}` to see current placement and versions. A null tip means version zero. Supply one expected version per partition. The transaction checks every expected head, including partitions you read without changing. Publication also checks that no partition moved or received another commit during planning. This can cause retries even on disjoint writes. Reuse an ID only to retry the same request. The response maps affected partitions to their committed version and digest.

Use a [pin](#branch-and-replay-a-whole-partitioned-table) for stable reads across requests. Pass its ID as `at` on each `get` or `scan` on the same branch. For example, after pinning the accounts table at ID 3, use `{"op":"scan","table":"accounts","at":3,"limit":1}`. To continue, supply the returned `next` as `after` and keep `at` unchanged.

A scan without a pin captures all tips in one directory transaction. To continue, pass its `next` key as `after` with the original `snapshot` array. Use the complete array unchanged. The client checks individual commit digests. Mixing tokens from different scans can combine versions that never existed together.

## Move data

You can [resize the logical partition count](#change-the-logical-partition-count) from 1 to 32. You can [split the rows within each partition](#spread-existing-rows-across-groups) as the database grows. The client uses rendezvous hashing to place each partition. Change the placement list to add or drain a storage group. Keep the old credentials and endpoints available during the move. Run `yearwood partition config.json demo cache '{"op":"rebalance"}'` or enable `"auto_rebalance":true` for migration on the next state lookup. Keep placement settings consistent across clients.

The client copies and checks immutable payloads, then changes the home only if the previous home, epoch and tip still match. A competing write or move may require a retry. Each move increments the epoch. Old readers can finish on the previous group while it remains available. Check the new state and rebuild an empty cache before retiring a group. Keep the directory running.

## Spread existing rows across groups

Upgrade every client before splitting storage. To spread an existing database over two groups, put both names in `placement`. Run the following command and repeat it until `ready` is true.

```sh
yearwood partition config.json demo cache '{"op":"repartition","buckets":2,"limit":64}'
```

The command copies up to 64 commits in this invocation. Choose 1 to 32 buckets per logical partition and a limit of 1 to 1,024 commits. The reply includes `copied` and the current `state`. Set `buckets` to 1 to merge each partition back onto a single group. A regular `rebalance` keeps the current bucket count.

Each bucket holds the history for a subset of row keys. The client uses bytes 9 through 16 of the key's SHA-256 digest and takes the remainder modulo the bucket count. It assigns buckets in turn to groups ranked by rendezvous hashing. Bucket zero also stores schema changes, branch records and a manifest for each commit. The client fetches the pieces, orders them by version and verifies the original commit digest. A cold read can [load a prebuilt checkpoint](cluster.md#start-a-replica-from-a-checkpoint) and fetch only newer commits. The split adds network requests and requires access to every group holding a piece.

Writers keep using the old placement during the copy. The client saves progress every 64 commits and at the end of a page. If a writer wins the final comparison, the next invocation copies the extra commits. A busy writer can delay completion. Each logical partition switches independently. Heads, branch IDs, pins and receipts stay the same. A [coordinated backup](cluster.md#recover-a-coordinated-history) includes the complete history and leaves physical placement to the restore destination.

## What commits and what can fail

The Rust planner validates the entire request locally. It broadcasts schema commands. For put and delete, it reads the first eight SHA-256 bytes of the key as a big-endian integer. The remainder after division by the partition count selects the partition. Each affected group stores a content-addressed commit. The client checks the stored payload before asking the directory to publish all new tips, successor references and the transaction receipt in one conditional operation.

A failed comparison or interrupted upload can leave unused payloads. Old copies stay in storage. Plan for that space. If the reply is lost, retry the same transaction. An unavailable directory blocks new work. A lost storage group can prevent recovery of its rows. Back up every group and the directory. This mode stores up to 768 KiB per partition commit in etcd. Separate tenant databases still have independent transaction boundaries.

Run `python3 -B tools/test_partitions.py target/release/yearwood "$(command -v etcd)"` to exercise two three-member groups. The test races competing transfers, loses quorum, checks a historical scan, migrates a partition and recovers with its former group offline.

## Branch and replay a whole partitioned table

Use `pin` to capture a consistent cut of all local histories. Its ID shares the transaction retry namespace. The directory only publishes the pin if every tip and placement still matches. A fork has one public branch ID, even when its local version numbers differ. The following commands continue the accounts example.

```sh
yearwood partition config.json demo cache '{"op":"pin","id":3}'
yearwood partition config.json demo cache '{"op":"fork","id":4,"from":3}'
yearwood partition config.json demo cache '{"op":"head","branch":4}'
yearwood partition config.json demo cache '{"op":"scan","branch":4,"table":"accounts"}'
```

For writes on the fork, set `branch` to 4 and `expected` to the array from `head`. Branch zero remains the default. Use `head` for current versions. The tips in `state` track all branches together.

## Use a result from another partition

Install a [Morrow function](functions.md) in a transaction. The client sends its definition to every partition. A call or condition can read cells from any partition, including rows changed earlier in the transaction. A missing input, trap or failed condition cancels every write in the transaction.

Continue the example on branch 4. Set `d` to twice the balance of `a`, then use that new balance to update `a`. The two balances should be 160 and 80. Branch zero still holds 40 and 60.

```sh
yearwood partition config.json demo cache '{"op":"transact","branch":4,"id":5,"expected":[6,6],"commands":[
  {"op":"function","name":"double","source":"pub pure fn apply(n: Int) -> Int { n * 2 }"},
  {"op":"call","call":{"function":"double","args":[{"table":"accounts","key":"a","column":"balance"}],"target":{"table":"accounts","key":"d","column":"balance"}}},
  {"op":"call","call":{"function":"double","args":[{"table":"accounts","key":"d","column":"balance"}],"target":{"table":"accounts","key":"a","column":"balance"}}}
]}'
yearwood partition config.json demo cache '{"op":"scan","branch":4,"table":"accounts"}'
```

Upgrade all clients before the first remote read. Yearwood saves the cell references and the resulting rows. A transaction with a remote read also records its command order on every partition. This advances every head and limits the transaction to 9,999 commands. The 768 KiB per-partition limit still applies. The planner divides up to 64 MiB of page cache among open partitions. The cache budget excludes VM memory and pending writes.

## Replay a different function

Pin the source before and after the commands you want to recompute. Pass the two pin IDs to `start_replay` as `from` and `tip` along with an unused `id` and a replacement function. That ID names the replay branch. Use `{"op":"resume_replay","branch":8,"id":9,"limit":100}` with your branch number. Each new page needs a fresh ID. Retry a lost response with its original ID, even if another client has advanced further.

When a partition reaches a remote read, it waits for the others to finish earlier transactions. The next page recomputes the whole transaction in its original order, even if it exceeds the requested page size. The coordinator publishes each page and its receipt together. Reads and ordinary writes on the new branch stay blocked until every partition is ready. This prevents a reader seeing half a recalculation. The [test](../tools/test_partitions.py) runs two successive multiplications on two keys. It changes the factor from two to three and resumes with a fresh cache. Both amounts change from 40 to 90 on the fork.

## Change the logical partition count

Use `resize` to change how many independent histories own keys. Use [storage buckets](#spread-existing-rows-across-groups) when you only need more disk capacity. Upgrade all clients first. Finish pending replays and take a [coordinated backup](cluster.md#recover-a-coordinated-history). Choose a quiet period. Readers can continue, but a write or pin during the rebuild can force a retry.

For example, grow a two-partition database to three. Give the operation an unused request ID. Retry a lost reply with exactly the same request.

```sh
yearwood partition config.json demo cache '{"op":"resize","id":80,"count":3}'
yearwood partition config.json demo cache '{"op":"state"}'
yearwood partition config.json demo cache '{"op":"head"}'
```

The count can grow or shrink between 1 and 32. Each partition in `state` now has a `layout` string. Include that value as a top-level field in every new `transact` request, along with one expected head per partition. Read the layout before fetching the heads. A stale layout fails even if the partition count later returns to its old value. An exact retry still returns the original receipt.

Yearwood verifies each source history and builds new indexes in private files. It copies recorded results without executing Morrow and translates function revisions and fork parents. It preserves the order of dependent commands. Independent writes can change order and the new local logs use different commit boundaries. A single directory transaction switches all branches and pins together.

Branch IDs and named pins survive. Use `at` with the original pin ID. Old scan arrays, local versions and digests belong to the previous layout. Restart pagination after a resize. For a permanent reference to the original bytes, retain the backup. A restore of a resized database assigns a fresh layout.

Allow temporary disk space for both layouts. The coordinator retains retired generations and abandoned copies. Resizing reads all historical records and can revisit sibling branches. The copy restarts after interruption. Check the new state and create fresh [replica checkpoints](cluster.md#start-a-replica-from-a-checkpoint) before opening many new clients.
