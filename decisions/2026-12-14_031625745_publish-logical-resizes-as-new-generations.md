+++
schema_version = 1
id = "01M9S8TCGH7MYDYJ6XFGWC45K5"
title = "Publish logical resizes as new generations"
date = "2026-12-14"
status = "proposed"
tags = ["cluster", "storage", "replay"]
+++

## Decision

Rebuild the history for each branch from recorded facts between named pins. Publish the entire layout only if the source tips, placement and last operation still match.

## Why

A key can change owners, and a formerly local Morrow input can move away from its target. Keeping cell references and command order lets later replay read the right value.

## Consequences

- Translate pin addresses and branch mappings while keeping the original retry receipts. New writes include the layout identifier.
- Local versions and commit boundaries change. Keep a portable backup of the original history.
- Readers can continue. A concurrent pin or write can force a fresh rebuild.
