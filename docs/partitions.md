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

The partition count stays fixed from 1 to 32. The client uses rendezvous hashing to place each partition. Change the placement list to add or drain a storage group. Keep the old credentials and endpoints available during the move. Run `yearwood partition config.json demo cache '{"op":"rebalance"}'` or enable `"auto_rebalance":true` for migration on the next state lookup. Keep placement settings consistent across clients.

The client copies and checks immutable payloads, then changes the home only if the previous home, epoch and tip still match. A competing write or move may require a retry. Each move increments the epoch. Old readers can finish on the previous group while it remains available. Check the new state and rebuild an empty cache before retiring a group. Keep the directory running.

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

Install a [Morrow function](functions.md) in a transaction. The client sends its definition to every partition. A call or condition can read cells from several tables on the same partition. Equal primary keys always share a partition. Yearwood rejects a cross-partition function input before publishing writes. A transaction can contain local calls on multiple partitions. A failed condition aborts the whole transaction.

Pin the source before and after the commands you want to recompute. Pass the two pin IDs to `start_replay` as `from` and `tip` along with an unused `id` and a replacement function. That ID names the replay branch. Use `{"op":"resume_replay","branch":8,"id":9,"limit":100}` with your branch number. Each new page needs a fresh ID. Retry a lost response with its original ID, even if another client has advanced further.

The coordinator publishes each page and its receipt together. Reads and ordinary writes on the new branch stay blocked until every partition is ready. This prevents a reader seeing half a recalculation. The [test](../tools/test_partitions.py) runs two successive multiplications on two keys. It changes the factor from two to three and resumes with a fresh cache. Both amounts change from 40 to 90 on the fork.
