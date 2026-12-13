+++
schema_version = 1
id = "01M9RTH2M3J4KK2B4YDCFS1M6A"
title = "Keep history portable across stores"
date = "2026-12-14"
status = "proposed"
tags = ["storage"]
+++
## Proposal

Keep version IDs, branch ancestry, rule identity, requests, outcomes and retry behavior independent of SQLite. Use SQLite for the first paged store.

## Why

A developer should be able to move history to a different engine and keep writing. [Transfer tests](../tests/transfer.rs) exercise this with two ticket rules. Treating SQLite row IDs, triggers or its write-ahead log as public interfaces would make that move harder.

## Consequences

- Keep the native log available as a reference. Run the core tests without SQLite.
- Check every version and branch head when moving data. The current verifier needs memory proportional to history.
- Measure whole-database forks on related tables before choosing a permanent format. Revisit the storage engine if one writer per file limits the target workload.
- Design replication separately. A database file alone cannot decide which machine may acknowledge a write.
