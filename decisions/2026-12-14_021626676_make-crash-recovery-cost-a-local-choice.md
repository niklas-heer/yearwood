+++
schema_version = 1
id = "01M9S5CHSMGXSDZWHDMFMYG2KS"
title = "Make crash recovery cost a local choice"
date = "2026-12-14"
status = "proposed"
tags = ["storage"]
+++

## Decision

Drain accepted work on Unix service shutdown. Let operators opt into saving allocator state with two-phase commits. Keep ordinary immediate commits as the default.

## Why

Rebuilding the allocator after an abrupt stop can dominate startup. Persisting allocator state increases the cost of each durable write. A clean service stop avoids the crash path.

## Consequences

- The choice belongs to the local file handle. It changes neither replay inputs nor commit digests.
- Operators can measure both modes with tools/restart.py. A forced stop still requires recovery.
- The next commit applies a changed setting.
