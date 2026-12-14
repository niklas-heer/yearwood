# What Yearwood can do today

Run `mise run showcase` from the checkout. Open the report at the printed path. It lists every affected customer, the refund due and an example decision you can inspect. The database and report stay together under `scratch/`. Each run uses a new directory.

The [pricing exercise](pricing.md) covers 100,001 synthetic orders by default. The agent fixes a missing discount and runs the same inputs again on a writable fork. In the [100-million-order experiment](pricing.md#measurements), the agent's numbers matched an independent calculation for all 100,000 customers.

## Evidence for each stage

| Stage | What to try | What the check establishes |
| --- | --- | --- |
| 1. Embedded database | [Open one file](relational.md) | [Recovery tests](../tests/relational.rs) cover rollback, retries and two writers competing for the last seat. |
| 2. Time travel | [Fork a historical version](relational.md) | [Seeded histories](../tests/history.rs) check that sibling writes stay isolated. |
| 3. Scale | [Run the booking workload](scaling.md) | On one Linux host, 100 million requests fit a 256 MB memory budget. The slowest of 20 cold historical joins took 60.42 ms. |
| 4. General-purpose storage | [Create typed tables and indexes](tables.md) | [Table tests](../tests/tables.rs) check historical index results after updates and deletes. |
| 5. Beyond one file | [Back up a live service](s3.md) | [Snapshot tests](../tests/service.rs) restore a chosen prefix while newer commits remain on the writer. |
| 6. Programmable transactions | [Change a Morrow function](functions.md) | [Replay tests](../tests/functions.rs) check changes to individual decisions even when the final rows match. |
| 7. Agent tools | [Resume an agent session](agent.md) | [CLI tests](../tests/workbench.rs) check branch restrictions, recovery and customer totals. |
| 8. Distributed operation | [Place tenants and serve clients](cluster.md) | [Cluster tests](../tools/test_cluster.py) exercise leader loss, quorum loss, client failover, certificate checks and corrupt objects. |

## Test the whole path

On Linux, install the [build tools](../README.md#development), Python 3.11 or later, uv, OpenSSL 3 and etcd 3.6. Put `etcd` on your path. Allow disk space for three etcd members under `scratch/`. Run `mise run check-growth`. This [integration test](../tools/test_growth.py) uses loopback, disposable certificates and two local Moto buckets.

1. Create a shop in a single file. Replay a pricing correction with an agent. Keep its HTML report.
2. Place the shop on a shard and seed the full history. Check the original commit digest through a Yearwood service.
3. Accept another write. Kill the etcd leader and stop the first Yearwood service. Retry through the second service and check the receipt.
4. Back up the running service. Make another fork after the backup. Restore into a new local file.
5. Check the restored database. The later fork must be absent. Retry the earlier write and regenerate the report. Require the exact same receipt and report bytes.

## Go beyond the walkthrough

- [Change a schema and join older rows](tables.md#change-a-schema-and-join-older-rows). The [model test](../tests/evolution.rs) checks ordered pagination across forks and deletes.
- [Require a Morrow condition](functions.md#abort-a-batch-on-a-failed-condition) and [run agent code in a disposable copy](agent.md#run-untrusted-code-on-a-disposable-copy).
- [Restrict certificates and export service metrics](service.md#restrict-a-client-certificate). [Schedule restore drills](s3.md#automate-a-restore-drill) and recover from a damaged backup.
- [Split a table across groups](partitions.md). Race transfers, replay a price change across both groups and migrate partitions as capacity changes.
- [Check service latency under concurrent writes](service.md#measure-reads-during-writes), [measure restart time](service.md#trade-write-latency-for-crash-recovery-time) and [time the coordinator](cluster.md#measure-coordinator-requests).
- [Stream every changed decision in a checkpoint](agent.md#stream-all-changes-in-a-checkpoint). Use a [coordinated backup](cluster.md#recover-a-coordinated-history) to restore retry receipts and pinned snapshots.
- [Disconnect two Linux guests and cut power](recovery-tests.md). Check that an uncertain write has exactly one receipt after recovery.

## Deployment limits

The etcd and virtual machine checks use synthetic data on one physical host. A [two-machine replication drill](recovery-tests.md#recover-a-lost-reply-on-two-machines) also checked a Linux writer and a macOS follower. The separate [hosted backup check](s3.md#use-hetzner-object-storage) used a private Hetzner bucket. Existing independent tenant histories keep separate transaction boundaries. Partitioned tables use one shared directory for atomic publication. Back up the directory infrastructure separately.

An embedded history can seed a coordinated shard and then [spread its rows across groups](cluster.md#spread-a-seeded-history-across-groups) without changing the commit order. Partitioned tables start in a new namespace. [Resize the logical partition count](partitions.md#change-the-logical-partition-count) from 1 to 32. You can [redistribute existing rows](partitions.md#spread-existing-rows-across-groups) across storage groups while clients keep writing. Morrow calls and conditions can [read across partitions](partitions.md#use-a-result-from-another-partition). Each such transaction advances all partition heads. The [cluster guide](cluster.md#ordering-and-limits) and [partition guide](partitions.md#what-commits-and-what-can-fail) describe the separate transfer limits.

Without a certificate policy, every trusted service client can access all history. In-process compilation requires trusted code. The isolated agent can read its entire disposable copy. Use synthetic data while evaluating the development build.
