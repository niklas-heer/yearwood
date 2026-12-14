+++
schema_version = 1
id = "01M9RYSQMCCWFEZJNNSS8C3E7A"
title = "Replace SQLite before the first release"
date = "2026-12-14"
status = "accepted"
tags = ["storage"]
+++

## Decision

Ship the first release without SQLite. Keep the relational archive as the migration boundary and use redb for durable storage.

## Why

History, branch identity and retry receipts must survive the change of engine. One transaction can publish all records and indexes in a Rust database file.

## Consequences

- Export existing relational histories with the previous CLI. Restore into a new file and compare the archives.
- One process owns a file. Clone handles for threads or run the local service.
- The native ticket log stays independent. The SQLite experiments remain available in the pre-release revision.
