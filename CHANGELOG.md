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
