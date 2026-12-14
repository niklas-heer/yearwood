+++
schema_version = 1
id = "01M9S4KN6E5XKM6KBTA6RS5J9Y"
title = "Build one ordered secondary index per column in new files"
date = "2026-12-14"
status = "proposed"
tags = ["storage"]
+++

## Decision

Use one ordered index for equality and range queries from table creation. Tag the local projection separately from the commit stream. Preserve the existing projection when opening an older file.

## Why

Scanning every indexed value to answer a short range query makes performance depend on an unrelated schema change. Keeping both index encodings also adds work to every subsequent update.

## Consequences

- Older binaries reject the new local file tag. Export and restore rebuilds indexes for the receiving binary without changing the commit chain.
- Older files still scan equality postings for ranges until a schema change or a restore.
- The file verifier projects the indexes appropriate to each file.
