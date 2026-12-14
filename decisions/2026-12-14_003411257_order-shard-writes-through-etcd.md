+++
schema_version = 1
id = "01M9RZHA5S9VGFBQCR6BBN0Z4K"
title = "Order shard writes through etcd"
date = "2026-12-14"
status = "proposed"
tags = ["replication"]
+++

## Decision

Use one etcd transaction to compare a shard cursor and publish a complete immutable commit with the next cursor. Give each client its own redb replica.

## Why

A replica can hold a valid prefix while missing later writes. An election and a conditional update in the same consensus group keep clients from publishing conflicting successors.

## Consequences

- The shard requires a majority for writes and current reads. A lost response can be retried on another client.
- Assign independent histories to separate groups. Transactions cannot span shards.
- etcd retains the full log. Quotas and commit size limit each group.
