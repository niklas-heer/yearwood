+++
schema_version = 1
id = "01M9RXBTZ9KJ0S4E280VK116BW"
title = "Index typed rows by branch and version"
date = "2026-12-13"
status = "proposed"
tags = ["storage"]
+++

## Decision

Record table schemas, full rows and deletions as immutable commands. Build primary and equality indexes from those commands. Check each candidate against the latest visible row at the requested version.

## Why

A fork can share a table with its parent without copying rows. An older index entry can still point at a row whose value changed on a child branch. Rechecking the row prevents stale matches and lets restore rebuild every index from history.

## Consequences

- A table has a fixed schema and a string primary key. Declare secondary indexes when creating the table.
- A query may examine many old entries after repeated updates or deletes. Fork depth also adds index seeks.
