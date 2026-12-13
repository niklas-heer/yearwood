+++
schema_version = 1
id = "01M9RXHMTH5B0GCKCSEFT3YRBG"
title = "Check branch heads and record batch receipts"
date = "2026-12-13"
status = "proposed"
tags = ["replication", "storage"]
related_to = ["01M9RWNAGZA0JNQV0WZK2A4N13"]
+++

## Decision

Have one writer check the expected branch head and commit a branch-local receipt with the batch. Let readers confirm the resulting commit by version and digest.

## Why

Concurrent clients can act on the same state. A lost reply can also prompt a client to retry after the head moves. Checking the receipt first distinguishes that retry from a new edit based on stale data.

## Consequences

- A successful batch consumes one extra version. Replay skips receipts and restore rebuilds them.
- Readers can confirm a matching prefix after they advance. A local commit can become visible before any reader confirms it.
- The experiment assumes one trusted writer. It provides no election or automatic failover.
