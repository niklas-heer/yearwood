+++
schema_version = 1
id = "01M9S7DN4Q9QN5MQM787HKT1PN"
title = "Synchronize replay at remote reads"
date = "2026-12-14"
status = "proposed"
tags = ["cluster", "replay"]
+++

## Decision

Record command order on every partition when a Morrow call or condition reads a remote cell. Replay those transactions together.

## Why

A replacement function can change an input on another partition. Saving its old value as a literal would give a plausible but wrong answer. Each partition keeps the original cell references and the resulting rows.

## Consequences

- Local transactions keep their existing format. Readers need the new format before clients submit remote reads.
- Every partition advances at a remote read, even if it holds no affected rows. A replay may wait for other partitions to finish earlier transactions.
- A replay checkpoint and its global retry receipt publish together. Recovery applies saved rows without running Morrow.
