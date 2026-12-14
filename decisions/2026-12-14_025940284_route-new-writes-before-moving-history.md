+++
schema_version = 1
id = "01M9S7VPKWY1ZV671G9SCX0567"
title = "Route new writes before moving history"
date = "2026-12-14"
status = "proposed"
tags = ["cluster", "storage"]
related_to = ["01M9S7MYX5Y41S5KWT5FQFW2DH"]
+++

## Decision

For a single coordinated shard, capture the tip when switching new writes to the selected groups. Move earlier commits one at a time and publish each verified address with its checkpoint.

## Why

An active writer can keep extending the history faster than a background copy. Pinning the cutoff gives the operator a finite job and keeps the original commit order intact.

## Consequences

- Writers compare placement and tip together. Readers may encounter several placements while the copy runs.
- Clients must reach both sets of groups during the move. Keep the original coordinator running.
- Each address update costs a consensus transaction. Changing targets starts another pass.
