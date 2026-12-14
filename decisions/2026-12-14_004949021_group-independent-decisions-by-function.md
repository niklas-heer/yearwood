+++
schema_version = 1
id = "01M9S0DXYXHBT1JK0BB2YYP0CA"
title = "Group independent decisions by function"
date = "2026-12-14"
status = "proposed"
tags = ["replay", "storage"]
related_to = ["01M9RZ396AB7MX9CPWE0M7P0XQ"]
+++

## Decision

Record independent integer inputs and results in columns with one shared Morrow revision. Identify each decision by record version and row offset.

## Why

A separate record and index entry for each independent charge repeated the function name and row metadata. Column batches let the engine stream orders and run the same program for each one.

## Consequences

- A failed row aborts the whole batch. A retry uses one batch receipt.
- Replay splits at source commit boundaries and caps each page at 64 maps.
- Older readers need an upgrade before accepting these records. Stateful calls still use table cells.
