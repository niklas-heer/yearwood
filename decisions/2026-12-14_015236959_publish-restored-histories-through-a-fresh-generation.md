+++
schema_version = 1
id = "01M9S40XJZXKP30ZP9W944QPT6"
title = "Publish restored histories through a fresh generation"
date = "2026-12-14"
status = "proposed"
+++

## Decision

Capture one logical namespace at a pinned coordinator revision. Stage the complete history and receipts in a private generation, then claim the empty destination with one conditional write.

## Why

Restoring application records alone loses coordinator retry identities. Publishing batches directly at the destination can expose a partial history after interruption.

## Consequences

- The target can use different storage groups and credentials.
- Recovery requires temporary space and a fresh destination.
- Interrupted attempts can retain unpublished staging data.
