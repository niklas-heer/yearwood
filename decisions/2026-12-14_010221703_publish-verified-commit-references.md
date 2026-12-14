+++
schema_version = 1
id = "01M9S14X07BFMSQCKHK978XP2W"
title = "Publish verified commit references"
date = "2026-12-14"
status = "proposed"
tags = ["replication", "storage"]
related_to = ["01M9RZHA5S9VGFBQCR6BBN0Z4K"]
+++

## Decision

Allow a shard to store immutable commit bodies in S3 and order their SHA-256 references through etcd.

## Why

A batch of 51,200 charges exceeds the inline message limit. Retaining full histories in etcd also consumes the coordination quota.

## Consequences

- Read back and verify the object before publishing its reference. Verify it again before applying a commit.
- A lost comparison can strand an object. Losing a referenced object stops catch-up.
- Replicas and backups still carry complete records. Preserve both the live bucket and the coordinator keys.
