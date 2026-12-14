+++
schema_version = 1
id = "01M9S7MYX5Y41S5KWT5FQFW2DH"
title = "Split storage below logical histories"
date = "2026-12-14"
status = "proposed"
tags = ["cluster", "storage"]
+++

## Decision

Distribute records by row key and reconstruct each immutable commit in version order. Keep logical partition numbers and commit digests stable.

## Why

Changing a partition number would invalidate historical pins and change how replay resolves inputs. Physical storage can move independently of the order clients already rely on.

## Consequences

- A writer can append during a move. The client saves verified progress and checks the source epoch and tip before switching each partition.
- A cold reader needs all fragments of its partition. Splitting storage adds network requests and retains old copies.
- Writer limits stay the same. A larger commit still needs a different transport.
