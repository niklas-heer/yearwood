+++
schema_version = 1
id = "01M9RZ396AB7MX9CPWE0M7P0XQ"
title = "Checkpoint replay on a separate branch"
date = "2026-12-14"
status = "proposed"
tags = ["replay"]
+++

## Decision

Record Morrow calls and resulting rows together. During replay, resolve inputs again and save progress at source transaction boundaries.

## Why

Recovery must preserve the original answer across code changes. A user testing a new function needs to see how its results affect later calls. Committing in pages keeps large experiments resumable.

## Consequences

- Readers, replicas and restore use recorded rows. A replay uses the selected function revision on its own branch.
- A failed page leaves earlier pages intact. Inspect the checkpoint before using a partial result.
- A single large transaction can exceed the target page size.
