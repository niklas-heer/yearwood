# Unreleased

The development build reports 0.2.0-dev. [Run the demonstration and recovery checks](docs/roadmap.md) from source.

- Run independent Morrow calculations in column batches. Compare decisions, resume an agent experiment and export per-customer refunds.
- Export a running writer at a fixed commit. Verify backups on local S3, AWS or Hetzner. Automate restore drills and recover from a trusted catalog.
- Add typed columns and indexes on a branch. Page through ordered ranges and join historical rows. Use a Morrow condition to abort a batch.
- Restrict service clients by certificate, export Prometheus counters and run disposable agent copies in Linux namespaces.
- Read committed snapshots while the writer flushes independent branches together. Shut down cleanly on Unix or enable quick repair for crash recovery.
- Transfer large transactions to followers in pages. Use `-` to read a CLI request from standard input. Stream all changes in one replay checkpoint with `impact-stream`.
- Pin snapshots, fork, replay and publish table changes atomically across storage groups in a new partitioned database. Migrate partitions when placement changes.
- Restore a coordinated backup into a fresh scope with the original retry receipts, branch mappings and referenced objects.
- Coordinate forks and replay across clients. Place independent tenant histories, store large commits in S3 and retry through authenticated Yearwood endpoints.

The new build reads existing redb histories. Fresh files use one ordered index for equality and range queries. Older builds reject the new file tag. Use export and restore to move compatible commands between builds. Upgrade all readers before using maps, schema changes or transaction checks. Version 0.1.0 cannot decode these records. Keep an export of the original history before upgrading.

# Yearwood 0.1.0

Yearwood keeps the original decisions when you change a business rule. Fork an earlier version, replay the same inputs through Morrow and inspect the rows that changed.

## Try it

Run `./yearwood pricing shop.db refunds.html` with two new paths. Open the report locally to compare three discount policies. The 24 orders are synthetic. Each result comes from a separate writable branch.

## Included

- An embedded Rust API and a JSON CLI with typed tables, equality indexes, historical reads and retryable transactions.
- Versioned Morrow functions, checkpointed replay, row differences and an agent session that writes only to its own branch.
- An optional TLS loopback service, read replicas, verified archives and a local S3 backup experiment.
- An experimental cluster client with certificate authentication, conditional writes and independent shards backed by etcd.

## Before upgrading

The first release uses redb. Export pre-release SQLite histories with the previous CLI before restoring them with 0.1.0. The archive is the migration boundary. Keep the original file until the exports compare byte for byte.

## Limits

This is an experimental release. Test it with disposable data. One process owns each file. Tables have fixed schemas. The default local service trusts every loopback client unless you enable mutual TLS. S3 support targets local emulators. Cluster mode requires external etcd groups and stores the entire history in them. One transaction cannot span shards.
