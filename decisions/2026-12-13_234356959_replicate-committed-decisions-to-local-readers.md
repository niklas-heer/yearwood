+++
schema_version = 1
id = "01M9RWNAGZA0JNQV0WZK2A4N13"
title = "Replicate committed decisions to local readers"
date = "2026-12-13"
status = "proposed"
tags = ["replication"]
+++

## Decision

Test one writer with read-only followers that pull complete commits by version and SHA-256 digest.

## Why

Replaying application rules on every reader would make a runtime change capable of altering past decisions. Copying SQLite pages would couple followers to one storage engine.

## Consequences

- Readers rebuild row indexes from recorded outcomes and resume at commit boundaries.
- A disconnected reader can serve stale data. It cannot acknowledge application writes.
- The protocol assumes a trusted loopback source. Authentication, failover and write scaling remain open. See the [service guide](../docs/service.md).
