+++
schema_version = 1
id = "01M9S8FKNQZD6ZAA65ZBHH9EGT"
title = "Bootstrap from verified replica images"
date = "2026-12-14"
status = "proposed"
tags = ["cluster", "storage"]
+++

## Decision

Publish a closed replica image under its verified cursor. Install it privately and fetch later commits with the existing replication protocol.

## Why

Rebuilding indexes and fetching every old commit can dominate a cold start. A prebuilt image moves that work to the client creating the checkpoint.

## Consequences

- The client verifies the original history before publishing. New clients check chunk hashes, file digest and cursor.
- Each client still needs space for the indexed history. The directory retains compressed chunks.
- Portable archives remain the recovery format across database engine changes.
